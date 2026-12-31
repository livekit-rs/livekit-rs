//! Output-side observations for receiver/interceptor policy. Never a capacity estimate.
use crate::rtp_::Mid;
use crate::streams::rtx_cache_buf::EvictingBuffer;
use std::time::{Duration, Instant};

/// Actual locally emitted RTP counters for one negotiated sender.
#[derive(Clone, Copy, Debug)]
pub struct RemoteFeedbackStats {
    /// Negotiated media identity. The application must still select its video tracks.
    pub mid: Mid,
    /// Audio startup silence is metered as padding but never probes video bandwidth.
    pub is_audio: bool,
    /// Actual primary SSRC of this local sender.
    pub ssrc: u32,
    /// Negotiated retransmission SSRC, when configured.
    pub rtx_ssrc: Option<u32>,
    /// Local sender reset generation, preventing counter/sequence aliasing.
    pub generation: u64,
    /// Cumulative primary non-padding packets (wrapping like Go uint32).
    pub packets_primary: u32,
    /// Go RTPStatsSender packet estimate excluding padding, used only for NACK ratios.
    pub packets_seen: u32,
    /// Requested sequence numbers before duplicate, layer and RTX budget checks.
    pub packet_nacks: u32,
    /// Subset rejected while awaiting a keyframe after PLI.
    pub throttled_nacks: u32,
    /// NACKs admitted to a publisher buffer read after layer and budget checks.
    pub nack_acks: u32,
    /// Subset of admitted reads for which the source packet was unavailable.
    pub nack_misses: u32,
    /// Cumulative accepted repeat packet-NACK requests, not RTCP message count.
    pub repeated_nacks: u32,
    /// Actual output primary RTP bytes, including RTP header, excluding SRTP tag.
    pub bytes_primary: u64,
    /// FlexFEC repair packets on the paired SSRC, outside primary NACK history.
    pub packets_fec: u64,
    /// Plain repair RTP bytes including extensions, excluding SRTP protection.
    pub bytes_fec: u64,
    /// Actual output non-padding RTX RTP bytes, including RTP header/OSN.
    pub bytes_rtx: u64,
    /// Actual output non-padding RTX packet count.
    pub packets_rtx: u64,
    /// Subset of RTX packets sent for a probe rather than a NACK.
    pub packets_probe_rtx: u64,
    /// Plain RTP bytes in that subset, including the original sequence prefix.
    pub bytes_probe_rtx: u64,
    /// Actual output padding RTP bytes, excluding SRTP tag.
    pub bytes_padding: u64,
    /// Actual output padding packets.
    pub packets_padding: u64,
    /// Last actual local RTP output; None until output exists.
    pub last_output_at: Option<Instant>,
    /// Last padding or probe replay, excluding ordinary media and NACK repairs.
    pub last_padding_at: Option<Instant>,
}
#[derive(Debug)]
struct Entry {
    last_nack: Option<Instant>,
    count: u8,
}
// DownTrack's primary RTPStatsSender retains 8192 wire sequence slots,
// independent of the repair cache and its padding-compressed positions.
#[derive(Debug, Default)]
struct PrimaryWindow {
    head: Option<u64>,
    start: u64,
    lost: u64,
    padding: u64,
    bits: Option<Box<[u64; 128]>>,
}

impl PrimaryWindow {
    fn observe(&mut self, seq: u64, padding: bool) {
        const SIZE: u64 = 8192;
        if self.head.is_none() {
            if padding {
                return;
            }
            self.start = seq;
        }
        let head = self.head.get_or_insert(seq);
        let in_order = seq > *head || self.bits.is_none();
        if seq < self.start {
            if padding {
                return;
            }
            // RTPStatsSender.Update expands the start before looking up
            // the missing slot. The loss counter is unsigned on both paths.
            self.lost = self.lost.wrapping_add(self.start - seq - 1);
            self.start = seq;
        }
        let bits = self.bits.get_or_insert_with(|| Box::new([0; 128]));
        if seq > *head {
            self.lost = self.lost.wrapping_add(seq - *head - 1);
            if seq - *head >= SIZE {
                bits.fill(0);
            } else {
                for skipped in *head + 1..=seq {
                    bits[(skipped % SIZE / 64) as usize] &= !(1 << (skipped % 64));
                }
            }
            *head = seq;
        } else if *head - seq >= SIZE {
            return;
        }
        let word = &mut bits[(seq % SIZE / 64) as usize];
        let mask = 1 << (seq % 64);
        if *word & mask != 0 {
            return;
        }
        *word |= mask;
        if !in_order {
            self.lost = self.lost.wrapping_sub(1);
        }
        self.padding += u64::from(padding);
    }

    fn seen_minus_padding(&self) -> u32 {
        // GetPacketsSeenMinusPadding uses an inclusive range even before
        // the first media packet. It clamps lost and padding independently.
        let expected = (self.head.unwrap_or_default() - self.start).wrapping_add(1);
        expected.saturating_sub(self.lost).saturating_sub(self.padding) as u32
    }
}

#[derive(Debug)]
pub(crate) struct RemoteFeedbackMeter {
    pub stats: RemoteFeedbackStats,
    primary: PrimaryWindow,
    pub(crate) epoch: Option<Instant>,
    sent: EvictingBuffer<Entry>,
}
impl RemoteFeedbackStats {
    pub(crate) fn empty(mid: Mid) -> Self {
        Self {
            mid,
            is_audio: false,
            ssrc: 0,
            rtx_ssrc: None,
            generation: 0,
            packets_primary: 0,
            packets_seen: PrimaryWindow::default().seen_minus_padding(),
            packet_nacks: 0,
            throttled_nacks: 0,
            nack_acks: 0,
            nack_misses: 0,
            repeated_nacks: 0,
            bytes_primary: 0,
            packets_fec: 0,
            bytes_fec: 0,
            bytes_rtx: 0,
            packets_rtx: 0,
            packets_probe_rtx: 0,
            bytes_probe_rtx: 0,
            bytes_padding: 0,
            packets_padding: 0,
            last_output_at: None,
            last_padding_at: None,
        }
    }
}

impl RemoteFeedbackMeter {
    pub fn new(mid: Mid, capacity: usize) -> Self {
        Self {
            stats: RemoteFeedbackStats::empty(mid),
            primary: PrimaryWindow::default(),
            epoch: None,
            sent: EvictingBuffer::new(10, Duration::MAX, capacity.max(1)),
        }
    }
    pub fn reset_history(&mut self, capacity: usize) {
        // Go sequencer.flush clears packet history but preserves startTime.
        if self.sent.max_size() == capacity.max(1) {
            self.sent.clear();
        } else {
            self.sent = EvictingBuffer::new(10, Duration::MAX, capacity.max(1));
        }
    }

    #[cfg(test)]
    fn sent(&mut self, seq: u64, bytes: usize, primary: bool, padding: bool, now: Instant) {
        self.sent_at_position(seq, seq, bytes, primary, padding, now);
    }

    pub(crate) fn observe_primary_slot(&mut self, wire_seq: u64, padding: bool) {
        self.primary.observe(wire_seq, padding);
        self.stats.packets_seen = self.primary.seen_minus_padding();
    }

    pub fn sent_at_position(
        &mut self,
        wire_seq: u64,
        seq: u64,
        bytes: usize,
        primary: bool,
        padding: bool,
        now: Instant,
    ) {
        if primary {
            self.observe_primary_slot(wire_seq, padding);
        }
        self.stats.last_output_at = Some(now);
        if padding {
            self.stats.last_padding_at = Some(now);
            self.stats.bytes_padding += bytes as u64;
            self.stats.packets_padding += 1;
        } else if primary {
            self.epoch.get_or_insert(now);
            self.stats.packets_primary = self.stats.packets_primary.wrapping_add(1);
            self.stats.bytes_primary += bytes as u64;
            // Go sequencer.push replaces the whole slot when a new primary
            // takes the same extended position. Retransmissions never enter
            // this branch, even when they reuse the primary SSRC.
            self.sent.push(
                seq,
                now,
                Entry {
                    last_nack: None,
                    count: 0,
                },
            );
        } else {
            self.stats.bytes_rtx += bytes as u64;
            self.stats.packets_rtx += 1;
        }
    }
    // Reserve a sequencer slot and report whether this is a repeat.
    // Only count repeats once the sender has admitted them to the RTX budget.
    pub fn reserve_nack(
        &mut self,
        seq: u64,
        rtt: Duration,
        source_at: Instant,
        now: Instant,
    ) -> Option<bool> {
        let entry = self.sent.get_mut(seq)?;
        let previous = entry.last_nack.unwrap_or(source_at);
        if entry.count >= 3 || now < previous {
            return None;
        }
        // Go sequencer.getRefTime truncates each timestamp before subtraction.
        // Standalone senders without a bind time fall back to first primary output.
        let epoch = self.epoch?;
        let tick = |at: Instant| {
            if at >= epoch {
                (at - epoch).as_millis() as u32
            } else {
                // A packet can have been queued before the first output.
                0u32.wrapping_sub((epoch - at).as_millis() as u32)
            }
        };
        let minimum_ms = 100_u128.min(rtt.as_millis().saturating_mul(2)) as u32;
        if tick(now).wrapping_sub(tick(previous)) <= minimum_ms {
            return None;
        }
        entry.count += 1;
        entry.last_nack = Some(now);
        Some(entry.count > 1)
    }

    // Go DownTrack.retransmitPackets counts the attempt even on a source miss.
    pub fn record_nack_read(&mut self, readable: bool, repeated: bool) {
        self.stats.nack_acks = self.stats.nack_acks.wrapping_add(1);
        if !readable {
            self.stats.nack_misses = self.stats.nack_misses.wrapping_add(1);
        } else if repeated {
            self.stats.repeated_nacks = self.stats.repeated_nacks.wrapping_add(1);
        }
    }

    // Go sequencer.unmarkNacked preserves the duplicate window. Do not refund
    // a newer reservation if this packet waited in the pacing queue.
    pub fn unmark_capped(&mut self, seq: u64, queued_at: Instant) {
        if let Some(entry) = self.sent.get_mut(seq) {
            if entry.last_nack == Some(queued_at) {
                entry.count = entry.count.saturating_sub(1);
            }
        }
    }

    #[cfg(test)]
    fn nack(&mut self, seq: u64, rtt: Duration, source_at: Instant, now: Instant) {
        if let Some(repeated) = self.reserve_nack(seq, rtt, source_at, now) {
            self.record_nack_read(true, repeated);
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn capped_requests_skip_source_reads_and_missing_repeats_do_not_count_as_served() {
        let now = Instant::now();
        let mut m = RemoteFeedbackMeter::new(Mid::new(), 2);
        m.sent(7, 100, true, false, now);
        for i in 1..=4 {
            let at = now + Duration::from_millis(101 * i);
            let repeated = m.reserve_nack(7, Duration::from_millis(70), now, at).unwrap();
            if i == 1 {
                m.unmark_capped(7, at);
            } else {
                m.record_nack_read(i != 3, repeated);
            }
        }
        assert_eq!(m.stats.nack_acks, 3);
        assert_eq!(m.stats.nack_misses, 1);
        assert_eq!(m.stats.repeated_nacks, 1);
    }

    #[test]
    fn nack_denominator_matches_sender_start_reordering_and_padding() {
        // Go RTPStatsSender.GetPacketsSeenMinusPadding after each Update.
        // Negative sequence numbers denote padding-only packets.
        let cases: &[(&[i32], &[u32])] = &[
            (&[100, 98, 99, 101, 102], &[1, 3, 0, 0, 0]),
            (&[100, 99, 101, 102], &[1, 0, 0, 0]),
            (&[100, 101, -99, 99, 102], &[1, 2, 2, 0, 0]),
            (&[-99, 100, 101, 102, 102, 104, 103], &[1, 1, 2, 3, 3, 4, 5]),
            (&[100, 102, -101, 101, 103], &[1, 2, 2, 2, 3]),
            (&[100, 8292, 100, 8293], &[1, 2, 2, 3]),
        ];
        let now = Instant::now();
        for &(input, expected) in cases {
            let mut meter = RemoteFeedbackMeter::new(Mid::new(), 4);
            let mut totals = Vec::new();
            for &seq in input {
                meter.sent(u64::from(seq.unsigned_abs()), 100, true, seq < 0, now);
                totals.push(meter.stats.packets_seen);
            }
            assert_eq!(totals, expected, "{input:?}");
            assert_eq!(meter.stats.packets_primary as usize, input.iter().filter(|&&s| s > 0).count());
        }
    }

    #[test]
    fn nack_denominator_uses_wire_history_independent_of_repair_slots() {
        let now = Instant::now();
        let mut m = RemoteFeedbackMeter::new(Mid::new(), 1);
        for seq in [65535, 65537, 65536, 65535] {
            m.sent(seq, 100, true, false, now);
        }
        assert_eq!(m.stats.packets_seen, 3);
        assert_eq!(m.stats.packets_primary, 4);
        assert_eq!(m.stats.bytes_primary, 400);
        m.sent(65538, 50, true, true, now);
        m.sent(65538, 100, true, false, now);
        m.sent(65539, 100, false, false, now);
        assert_eq!(m.stats.packets_seen, 3);
        m.sent(65537 + 8192, 100, true, false, now);
        m.sent(65537, 100, true, false, now);
        assert_eq!(m.stats.packets_seen, 4);
    }

    #[test]
    fn nack_gate_compares_sequencer_ticks_across_millisecond_and_u32_wrap() {
        let start = Instant::now();
        let mut m = RemoteFeedbackMeter::new(Mid::new(), 4);
        m.sent(1, 100, true, false, start);
        let rtt = Duration::from_millis(70);
        for (seq, offset) in [(2, 0), (3, u32::MAX as u64 - 50)] {
            let base = start + Duration::from_millis(offset);
            let at = |us| base + Duration::from_micros(us);
            let source = at(900);
            m.sent(seq, 100, true, false, source);
            assert_eq!(m.reserve_nack(seq, rtt, source, at(100_999)), None);
            assert_eq!(m.reserve_nack(seq, rtt, source, at(101_800)), Some(false));
            assert_eq!(m.reserve_nack(seq, rtt, source, at(201_999)), None);
            assert_eq!(m.reserve_nack(seq, rtt, source, at(202_100)), Some(true));
        }
    }

    #[test]
    fn replaced_primary_gets_new_retry_slots_but_rtx_does_not() {
        let start = Instant::now();
        let mut meter = RemoteFeedbackMeter::new(Mid::new(), 8);
        let rtt = Duration::from_millis(70);
        for offset in [0, 500] {
            let source = start + Duration::from_millis(offset);
            meter.sent(100, 120, true, false, source);
            for (i, expected) in [Some(false), Some(true), Some(true), None].into_iter().enumerate() {
                let now = source + Duration::from_millis(110 * (i as u64 + 1));
                assert_eq!(meter.reserve_nack(100, rtt, source, now), expected);
                if expected.is_some() {
                    meter.sent(100, 120, false, false, now);
                }
            }
        }
        assert_eq!(meter.stats.packets_seen, 1);
    }

    #[test]
    fn repeated_packet_not_message_counter_strict_boundary_and_bounded_generation() {
        let now = Instant::now();
        let mid = Mid::new();
        let mut m = RemoteFeedbackMeter::new(mid, 2);
        m.sent(65535, 100, true, false, now);
        for ms in [100, 101, 201, 202, 303, 404] {
            m.nack(
                65535,
                Duration::from_millis(70),
                now,
                now + Duration::from_millis(ms),
            );
        }
        assert_eq!(m.stats.repeated_nacks, 2); // first accepted101; repeat202,303; max3.
        m.sent(65536, 100, true, false, now);
        m.sent(65537, 100, true, false, now);
        m.nack(65535, Duration::ZERO, now, now + Duration::from_secs(2));
        assert_eq!(m.stats.repeated_nacks, 2); // evicted, never resurrected.
        assert!(!m.sent.contains(65535));
        assert!(m.sent.contains(65536) && m.sent.contains(65537));
    }
    #[test]
    fn actual_primary_rtx_padding_are_separate_and_wrapping_is_source_semantic() {
        let now = Instant::now();
        let mut m = RemoteFeedbackMeter::new(Mid::new(), 2);
        m.stats.packets_primary = u32::MAX;
        m.stats.repeated_nacks = u32::MAX;
        m.sent(1, 100, true, false, now);
        m.sent(2, 110, false, false, now);
        m.sent(3, 80, false, true, now);
        assert_eq!(m.stats.packets_primary, 0);
        assert_eq!(m.stats.bytes_primary, 100);
        assert_eq!(m.stats.bytes_rtx, 110);
        assert_eq!(m.stats.bytes_padding, 80);
        m.nack(1, Duration::ZERO, now, now + Duration::from_millis(1));
        m.nack(1, Duration::ZERO, now, now + Duration::from_millis(2));
        assert_eq!(m.stats.repeated_nacks, 0);
    }
}
