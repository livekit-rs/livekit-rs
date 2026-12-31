use std::time::{Duration, Instant};

use crate::rtp::SeqNo;
use crate::rtp_::{ReceptionReport, extend_u32};
use crate::stats::{MediaEgressStats, RemoteIngressStats, StatsSnapshot};
use crate::util::value_history::ValueHistory;
use crate::util::{InstantExt, calculate_rtt};

use super::MidRid;

// RTPStatsSender floors negative cumulative loss from duplicate arrivals.
// Keep the wire field intact for consumers that calculate signed deltas.
fn cumulative_loss(report: &ReceptionReport) -> u32 {
    ((report.packets_lost << 8) as i32 >> 8).max(0) as u32
}

/// Holder of stats.
#[derive(Debug)]
pub(crate) struct StreamTxStats {
    /// count of bytes sent, including retransmissions
    /// <https://www.w3.org/TR/webrtc-stats/#dom-rtcsentrtpstreamstats-bytessent>
    pub bytes: u64,
    /// count of retransmitted bytes alone
    bytes_resent: u64,
    /// count of packets sent, including retransmissions
    /// <https://www.w3.org/TR/webrtc-stats/#summary>
    pub packets: u64,
    pub media_packets: u64,
    pub quality_report: Option<(Instant, u32, u32, u64, u64)>,
    /// count of retransmitted packets alone
    packets_resent: u64,
    /// count of FIR requests received
    firs: u64,
    /// count of PLI requests received
    plis: u64,
    /// count of NACKs received
    nacks: u64,
    /// round trip time
    /// Can be null in case of missing or bad reports
    rtt: Option<Duration>,
    /// losses collecter from RR (known packets, lost ratio)
    losses: Losses,
    pub(crate) repairs: RepairWindow,
    /// The last reception report for the stream, if any.
    ///
    /// The SeqNo is the extended max_seq of the reception report, extended
    /// using the last sent sequence number.
    last_rr: Option<(SeqNo, ReceptionReport)>,
    last_rr_at: Option<Instant>,

    /// `None` if `rtx_ratio_cap` is `None`.
    pub bytes_transmitted: Option<ValueHistory<u64>>,

    /// `None` if `rtx_ratio_cap` is `None`.
    pub bytes_retransmitted: Option<ValueHistory<u64>>,
}

impl StreamTxStats {
    pub fn new(enable_stats: bool) -> Self {
        Self {
            bytes: 0,
            bytes_resent: 0,
            packets: 0,
            media_packets: 0,
            quality_report: None,
            packets_resent: 0,
            firs: 0,
            plis: 0,
            nacks: 0,
            rtt: None,
            losses: Losses::new(enable_stats),
            repairs: RepairWindow::default(),
            last_rr: None,
            last_rr_at: None,
            bytes_transmitted: Some(Default::default()),
            bytes_retransmitted: Some(Default::default()),
        }
    }

    pub fn update_packet_counts(&mut self, bytes: u64, is_resend: bool) {
        self.packets += 1;
        self.bytes += bytes;
        if is_resend {
            self.bytes_resent += bytes;
            self.packets_resent += 1;
        }
    }

    pub fn increase_nacks(&mut self, count: u64) {
        self.nacks = self.nacks.saturating_add(count);
    }

    pub fn increase_plis(&mut self) {
        self.plis += 1;
    }

    pub fn increase_firs(&mut self) {
        self.firs += 1;
    }

    /// A new subscription on the same SSRC retains transport totals, but
    /// its first report cannot form a loss interval with the previous track.
    pub(super) fn reset_report_source(&mut self) {
        self.media_packets = 0;
        self.quality_report = None;
        self.repairs = RepairWindow::default();
        self.last_rr = None;
        self.last_rr_at = None;
        self.rtt = None;
        if let Losses::Enabled(samples) = &mut self.losses {
            samples.clear();
        }
    }

    /// True once a Receiver Report has arrived for this stream. LiveKit's probe
    /// padding refuses output until the remote proves it knows the SSRC.
    pub(crate) fn has_receiver_report(&self) -> bool {
        self.last_rr.is_some()
    }

    pub fn update_with_rr(&mut self, now: Instant, last_sent_seq_no: SeqNo, r: ReceptionReport) {
        let ntp_time = now.to_ntp_duration();
        let rtt = calculate_rtt(ntp_time, r.last_sr_delay, r.last_sr_time);
        self.rtt = rtt;

        // The last_sent_seq_no should be in the vicinity of the rr.max_seq.
        let ext_seq = extend_u32(Some(*last_sent_seq_no), r.max_seq).into();

        self.last_rr = Some((ext_seq, r));
        self.last_rr_at = Some(now);

        self.losses
            .push((*ext_seq, r.fraction_lost as f32 / u8::MAX as f32));
    }

    pub(crate) fn fill(
        &mut self,
        snapshot: &mut StatsSnapshot,
        midrid: MidRid,
        now: Instant,
        report_source_id: u64,
        primary_range: Option<(u64, u64)>,
    ) {
        if self.bytes == 0 {
            return;
        }

        let loss = {
            let mut value = 0_f32;
            let mut total_weight = 0_u64;

            // average known RR losses weighted by their number of packets
            for it in self.losses.iterator() {
                let [prev, next] = it else { continue };
                let weight = next.0.saturating_sub(prev.0);
                value += next.1 * weight as f32;
                total_weight += weight;
            }

            let result = value / total_weight as f32;
            result.is_finite().then_some(result)
        };

        self.losses.clear_all_but_last();

        snapshot.egress.insert(
            midrid,
            MediaEgressStats {
                mid: midrid.mid(),
                rid: midrid.rid(),
                bytes: self.bytes,
                packets: self.packets,
                primary_packets: self.media_packets,
                primary_range,
                report_source_id,
                quality_report: self.quality_report,
                last_receiver_report: self.last_rr_at,
                firs: self.firs,
                plis: self.plis,
                nacks: self.nacks,
                rtt: self.rtt,
                loss,
                repair_delta: (
                    self.repairs.repairs,
                    self.repairs.repair_loss,
                    self.repairs.rtx_span,
                    self.repairs.padding,
                ),
                delivered_repairs: self.repairs.delivered(),
                repaired_loss: self.repairs.finish(),
                timestamp: now,
                remote: self
                    .last_rr
                    .as_ref()
                    .map(|(seq_no, rr)| RemoteIngressStats {
                        jitter: rr.jitter,
                        maximum_sequence_number: *seq_no,
                        packets_lost: u64::from(cumulative_loss(rr)),
                    }),
            },
        );
    }
}

/// Helper to avoid an unbounded vec if we are not enabling stats
#[derive(Debug)]
enum Losses {
    Disabled,
    Enabled(Vec<(u64, f32)>),
}

impl Losses {
    fn new(enabled: bool) -> Self {
        if enabled {
            Self::Enabled(vec![])
        } else {
            Self::Disabled
        }
    }

    fn push(&mut self, value: (u64, f32)) {
        let Self::Enabled(losses) = self else {
            return;
        };
        losses.push(value);
    }

    fn iterator(&mut self) -> impl Iterator<Item = &[(u64, f32)]> {
        let Self::Enabled(losses) = self else {
            return [].windows(2);
        };

        // just in case we received RRs out of order
        losses.sort_by(|a, b| a.0.partial_cmp(&b.0).unwrap());

        losses.windows(2)
    }

    fn clear_all_but_last(&mut self) {
        let Self::Enabled(losses) = self else {
            return;
        };
        losses.drain(..losses.len().saturating_sub(1));
    }
}

// Match Go ReconcileRTPDeltaInfoWithRTX without changing the raw RTCP
// statistics. Only first repairs covered by an advancing RTX report count.
#[derive(Debug, Default)]
pub(crate) struct RepairWindow {
    primary: Option<(u32, u32)>,
    rtx: Option<(u32, u32)>,
    last_sent: Option<u32>,
    rtx_reported: bool,
    pending: std::collections::VecDeque<(u32, bool)>,
    padding: u64,
    expected: u64,
    lost: i64,
    repairs: u64,
    repair_loss: i64,
    rtx_span: u64,
}

impl RepairWindow {
    pub(crate) fn sent(&mut self, sequence: u32, first_repair: bool, padding: bool) {
        self.rtx.get_or_insert((sequence.wrapping_sub(1), 0));
        self.last_sent = Some(sequence);
        if first_repair || padding {
            // A delayed or absent RR must never grow the sender indefinitely.
            if self.pending.len() == 65536 {
                self.pending.pop_front();
            }
            self.pending.push_back((sequence, padding));
        }
    }

    pub(crate) fn report(&mut self, r: ReceptionReport, repair: bool) {
        // RTX has its own sequence space. Like RTPStatsSender, trust only
        // the low word and resolve it against the last packet on this SSRC.
        let reported = if repair {
            let Some(last) = self.last_sent else { return };
            let low = r.max_seq as u16;
            if let Some((prev, _)) = self.rtx
                && self.rtx_reported && prev as u16 == low
            {
                // A frozen acknowledgement can still correct cumulative loss.
                prev
            } else {
                let behind = (last as u16).wrapping_sub(low);
                if behind >= 1 << 15 {
                    return;
                }
                last.wrapping_sub(u32::from(behind))
            }
        } else {
            r.max_seq
        };
        let total = cumulative_loss(&r);
        let cursor = if repair { &mut self.rtx } else { &mut self.primary };
        let Some((seq, lost)) = *cursor else {
            *cursor = Some((reported, total));
            return;
        };
        let advance = reported.wrapping_sub(seq);
        if advance > i32::MAX as u32 || (repair && !self.rtx_reported && advance == 0) {
            return;
        }
        *cursor = Some((reported, total));
        let delta = i64::from(total) - i64::from(lost);
        if repair {
            self.rtx_reported = true;
            self.rtx_span += u64::from(advance);
            while let Some(&(sn, padding)) = self.pending.front()
                && sn.wrapping_sub(seq) <= advance
            {
                self.pending.pop_front();
                if padding {
                    self.padding += 1;
                } else {
                    self.repairs += 1;
                }
            }
            self.repair_loss += delta;
        } else {
            self.expected += u64::from(advance);
            self.lost += delta;
        }
    }

    fn delivered(&self) -> u64 {
        let lost = (self.repair_loss.max(0) as u64).min(self.rtx_span);
        self.repairs.saturating_sub(lost)
    }

    fn finish(&mut self) -> Option<f32> {
        let recovered = self.delivered();
        let expected = std::mem::take(&mut self.expected);
        let lost = std::mem::take(&mut self.lost);
        let repairs = std::mem::take(&mut self.repairs);
        self.repair_loss = 0;
        self.rtx_span = 0;
        let padding = std::mem::take(&mut self.padding);
        if expected == 0 || repairs == 0 {
            return None;
        }
        let lost = (lost.max(0) as u64).min(expected);
        Some(lost.saturating_sub(recovered) as f32 / (expected + padding) as f32)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn rr(max_seq: u32, packets_lost: u32) -> ReceptionReport {
        ReceptionReport {
            ssrc: 42.into(),
            fraction_lost: 0,
            packets_lost,
            max_seq,
            jitter: 0,
            last_sr_time: 0,
            last_sr_delay: 0,
        }
    }

    #[test]
    fn remote_ingress_loss_floors_negative_signed_24_bit_reports() {
        let now = Instant::now();
        let mid = MidRid("video".into(), None);
        let mut stats = StreamTxStats::new(true);
        stats.bytes = 100;
        for (wire, expected) in [
            (0xff_ffff, 0),
            (0x80_0000, 0),
            (0, 0),
            (7, 7),
            (0x7f_ffff, 0x7f_ffff),
        ] {
            stats.update_with_rr(now, 65537.into(), rr(65537, wire));
            let mut snapshot = StatsSnapshot::new(now);
            stats.fill(&mut snapshot, mid, now, 1, None);
            let remote = snapshot.egress[&mid].remote.as_ref().unwrap();
            assert_eq!(remote.packets_lost, expected, "wire={wire:#x}");
        }
    }

    #[test]
    fn only_covered_rtx_probes_count_as_padding() {
        let mut w = RepairWindow::default();
        w.sent(65534, false, true);
        w.sent(65535, true, false);
        w.sent(65536, false, false); // repeated NACK
        w.sent(65537, false, true);
        w.report(rr(0, 0), true);
        assert_eq!((w.repairs, w.padding), (1, 1));
        w.finish();
        w.report(rr(1, 0), true);
        assert_eq!((w.repairs, w.padding), (0, 1));
    }

    #[test]
    fn late_repairs_correct_cumulative_loss_even_without_advancing_sequence() {
        for last in [103, 104] {
            let mut w = RepairWindow::default();
            w.report(rr(10, 0), false);
            w.report(rr(110, 5), false);
            for i in 100..=last {
                w.sent(i, true, false);
            }
            w.report(rr(103, 2), true);
            w.report(rr(last, 0), true);
            assert_eq!(w.finish(), Some((104 - last) as f32 / 100.0));
        }
    }

    #[test]
    fn repair_reports_resolve_receiver_cycles_against_sent_rtx() {
        for start in [65534u32, u32::MAX - 1] {
            let mut w = RepairWindow::default();
            w.report(rr(10, 0), false);
            w.report(rr(110, 5), false);
            for i in 0..4 {
                w.sent(start.wrapping_add(i), true, false);
            }
            w.report(rr(0xcafe_0002, 0), true); // not sent yet
            assert_eq!(w.repairs, 0);
            w.report(rr(0xcafe_0001, 1), true);
            assert_eq!(w.finish(), Some(0.02));
            // A frozen low word cannot acknowledge a later cycle.
            w.sent(start.wrapping_add(65539), true, false);
            w.report(rr(1, 1), true);
            assert_eq!(w.repairs, 0);
        }
    }

    #[test]
    fn reported_repairs_discount_only_unique_delivered_media() {
        // Go ReconcileRTPDeltaInfoWithRTX with one repeat and one padding packet.
        for (lost, sent, dropped, remaining) in [(6, 5, 1, 3), (1, 5, 1, 0), (6, 2, 2, 6)] {
            let mut w = RepairWindow::default();
            w.report(rr(10, 0), false);
            w.report(rr(110, lost), false);
            let start = u32::MAX - 1;
            for i in 0..=sent {
                w.sent(start.wrapping_add(i), i > 0 && i < sent, false);
            }
            let end = start.wrapping_add(sent);
            w.report(rr(end.wrapping_add(1), 0), true); // unsent
            w.report(rr(end, dropped), true);
            w.report(rr(end, dropped), true);
            assert_eq!(w.finish(), Some(remaining as f32 / 100.0));
            w.report(rr(210, lost + 4), false);
            w.report(rr(start, 0), true); // stale
            assert_eq!(w.finish(), None);
        }
    }
}
