use std::collections::BTreeSet;
use std::time::Instant;

use crate::rtp_::{Nack, ReceptionReport, SeqNo};

use super::register_nack::NackRegister;

// RTPStatsReceiver.cHistorySize. This tracks outstanding media holes only.
// The NACK queue and the repair transport keep their shorter windows.
const HISTORY: u64 = 8192;

#[derive(Debug)]
pub struct ReceiverRegister {
    nack: NackRegister,
    publisher_holes: Option<Box<[u64; (HISTORY / 64) as usize]>>,

    // RED can close a media hole before Go Buffer sees the wire packet.
    // Keep only those outstanding originals within RTPStats history.
    red_pending: BTreeSet<SeqNo>,

    /// First sequence number received
    first: Option<SeqNo>,

    /// Number of packets received
    count: u64,

    /// Previously received time point.
    time_point_prior: Option<TimePoint>,

    /// Expected at last reception report generation.
    expected_prior: i64,

    /// Received (repairs charged as lost) at last reception report generation.
    received_prior: i64,

    /// Received as counted on the wire at last reception report generation.
    received_prior_wire: i64,

    /// Packets counted in `count` that filled a sequence number already reported lost and were
    /// charged as a repair. They keep counting as lost in the reception report.
    repaired: u64,

    /// Whether the packet of the last [`ReceiverRegister::update`] filled such a hole.
    hole_fill: bool,

    /// Loss fraction of the last report calculated without the repair charge.
    telemetry_fraction_lost: u8,

    /// Interarrival jitter in **microseconds**.
    ///
    /// RTCP carries jitter in **RTP timestamp units** so use
    /// [`ReceiverRegister::jitter_in_rtp_ts`] for the wire value.
    jitter: f32,
}

#[derive(Debug, Clone, Copy)]
struct TimePoint {
    arrival: Instant,
    rtp_time: u32,
    clock_rate: u32,
}

impl TimePoint {
    fn is_same(&self, other: TimePoint) -> bool {
        self.rtp_time == other.rtp_time
    }

    fn delta(&self, other: TimePoint) -> f32 {
        // See
        // https://www.rfc-editor.org/rfc/rfc3550#appendix-A.8
        //
        // rdur is often i 90kHz (for video) or 48kHz (for audio). we need
        // a time unit of Duration, that is likely to give us an increase between
        // 1 in rdur. milliseconds is thus "too coarse"

        // wrapping_sub to handle RTP time rollover
        let rtp_diff = self.rtp_time.wrapping_sub(other.rtp_time) as i32;
        let rdur = rtp_diff as f32 * 1_000_000.0 / self.clock_rate as f32;

        let tdur = (self.arrival - other.arrival).as_micros() as f32;

        let d = (tdur - rdur).abs();

        trace!("Timepoint delta: {}", d);

        d
    }
}

impl ReceiverRegister {
    pub fn new(max_seq_no: Option<SeqNo>) -> Self {
        ReceiverRegister {
            nack: NackRegister::new(max_seq_no),
            publisher_holes: None,
            red_pending: BTreeSet::new(),
            first: None,
            count: 0,
            time_point_prior: None,
            expected_prior: 0,
            received_prior: 0,
            received_prior_wire: 0,
            repaired: 0,
            hole_fill: false,
            telemetry_fraction_lost: 0,
            jitter: 0.0,
        }
    }

    pub fn enable_publisher_history(&mut self) {
        self.publisher_holes.get_or_insert_with(|| Box::new([0; (HISTORY / 64) as usize]));
    }

    pub fn forget_publisher_history(&mut self) {
        self.publisher_holes = None;
        self.red_pending.clear();
    }

    fn publisher_hole(&self, seq: SeqNo) -> bool {
        let (Some(bits), Some(high)) = (&self.publisher_holes, self.max_seq()) else {
            return false;
        };
        let slot = *seq % HISTORY;
        seq < high && *high - *seq < HISTORY
            && bits[(slot / 64) as usize] & (1 << (slot % 64)) != 0
    }

    pub fn accepts(&self, seq: SeqNo) -> bool {
        self.nack.accepts(seq) || self.publisher_hole(seq)
    }

    fn record_sequence(&mut self, seq: SeqNo) -> bool {
        let high = self.max_seq();
        let filled = self.publisher_hole(seq);
        let fresh = self.nack.update(seq);
        if let (Some(bits), Some(high)) = (&mut self.publisher_holes, high) {
            if seq > high {
                // Clear stale generations by overwriting each newly covered
                // slot. Bound work even for a large sequence discontinuity.
                if *seq - *high >= HISTORY {
                    bits.fill(u64::MAX);
                } else {
                    let mut missing = *high + 1;
                    while missing < *seq {
                        let bit = missing % 64;
                        let width = (64 - bit).min(*seq - missing);
                        let mask = u64::MAX >> (64 - width);
                        bits[((missing % HISTORY) / 64) as usize] |= mask << bit;
                        missing += width;
                    }
                }
            }
            if seq >= high || filled {
                let slot = *seq % HISTORY;
                bits[(slot / 64) as usize] &= !(1 << (slot % 64));
            }
        }
        fresh || filled
    }

    /// Mark `seq` as present without counting it as received: it was rebuilt from redundancy
    /// (RFC 2198 RED) rather than arriving on the wire. It will no longer be NACKed or accepted
    /// as new, while `count` (and thus the reception report loss) still reflects wire loss.
    pub fn mark_recovered(&mut self, seq: SeqNo) {
        if self.publisher_hole(seq) {
            self.red_pending.insert(seq);
        }
        self.record_sequence(seq);
    }

    pub fn update(&mut self, seq: SeqNo, arrival: Instant, rtp_time: u32, clock_rate: u32) -> bool {
        if self.first.is_none() {
            self.first = Some(seq);
        }

        let new = self.record_sequence(seq);

        // Only a sequence number below the highest one was ever reported lost. A packet that
        // extends the top fills nothing, however late it was asked for.
        self.hole_fill = new && self.max_seq() != Some(seq);

        // Credit a late original exactly once in the wire report. Keep
        // returning false for the media register to avoid another delivery.
        if !self.red_pending.is_empty() {
            let high = *self.max_seq().unwrap_or(seq);
            while self.red_pending.first().is_some_and(|old| high.saturating_sub(**old) >= HISTORY) {
                self.red_pending.pop_first();
            }
        }
        if new || self.red_pending.remove(&seq) {
            self.count += 1;
        }

        self.update_time(arrival, rtp_time, clock_rate);

        new
    }

    /// Whether the packet of the last [`ReceiverRegister::update`] filled a sequence number that
    /// was already inside the reported range, as opposed to extending it.
    pub fn filled_hole(&self) -> bool {
        self.hole_fill
    }

    /// Charge the packet of the last [`ReceiverRegister::update`] as a repair that filled a
    /// reported loss: it still counts as received for jitter and NACK purposes, but the reception
    /// report keeps it lost. Like the reference's `UpdateRepaired`, the register does not decide
    /// which arrivals are charged; the caller checks [`ReceiverRegister::filled_hole`] and whether
    /// the stream negotiated FlexFEC.
    pub fn charge_repair_as_loss(&mut self) {
        self.repaired += 1;
    }

    /// Loss fraction of the last report as the wire counted it, i.e. with repairs credited.
    pub fn telemetry_fraction_lost(&self) -> u8 {
        self.telemetry_fraction_lost
    }

    /// Generates a NACK report
    pub fn nack_report(&mut self) -> Option<impl Iterator<Item = Nack>> {
        self.nack.nack_reports()
    }

    /// Create a new reception report.
    ///
    /// This modifies the state since fraction_lost is calculated
    /// since the last call to this function.
    ///
    /// Packets charged by [`ReceiverRegister::charge_repair_as_loss`] count as lost here. The
    /// uncharged fraction is available through [`ReceiverRegister::telemetry_fraction_lost`].
    pub fn reception_report(&mut self) -> Option<ReceptionReport> {
        let first = self.first?;
        let last = self.max_seq()?;

        let expected = expected(first, last);
        let received = self.count.saturating_sub(self.repaired) as i64;

        let expected_interval = expected - self.expected_prior;
        self.expected_prior = expected;

        let received_interval = received - self.received_prior;
        self.received_prior = received;

        let received_wire = self.count as i64;
        self.telemetry_fraction_lost =
            Self::fraction_lost(expected_interval, received_wire - self.received_prior_wire);
        self.received_prior_wire = received_wire;

        Some(ReceptionReport {
            ssrc: 0.into(),
            fraction_lost: Self::fraction_lost(expected_interval, received_interval),
            packets_lost: packets_lost(expected, received),
            max_seq: (*last % ((u32::MAX as u64) + 1_u64)) as u32,
            jitter: self.jitter_in_rtp_ts(),
            last_sr_time: 0,
            last_sr_delay: 0,
        })
    }

    /// LiveKit snapshots advance even when GetRtcpReceptionReport suppresses
    /// a zero-length or oversized interval. The wire sequence is the start of
    /// the next snapshot, and cumulative loss occupies all 24 unsigned bits.
    pub fn publisher_reception_report(&mut self) -> Option<ReceptionReport> {
        let prior = self.expected_prior;
        let mut report = self.reception_report()?;
        if !(1..=65_536).contains(&(self.expected_prior - prior)) {
            return None;
        }
        report.max_seq = report.max_seq.wrapping_add(1);
        report.packets_lost = (self.expected_prior - self.received_prior).clamp(0, 0xff_ffff) as u32;
        Some(report)
    }

    pub fn max_seq(&self) -> Option<SeqNo> {
        self.nack.max_seq()
    }

    pub fn clear(&mut self, max_seq_no: Option<SeqNo>) {
        self.nack = NackRegister::new(max_seq_no);
        self.forget_publisher_history();
        self.count = 0;
        self.first = None;
        self.time_point_prior = None;
        self.expected_prior = 0;
        self.received_prior = 0;
        self.received_prior_wire = 0;
        self.repaired = 0;
        self.hole_fill = false;
        self.telemetry_fraction_lost = 0;
        self.jitter = 0.0;
    }

    fn update_time(&mut self, arrival: Instant, rtp_time: u32, clock_rate: u32) {
        let tp = TimePoint {
            arrival,
            rtp_time,
            clock_rate,
        };

        if let Some(prior) = self.time_point_prior {
            if tp.is_same(prior) {
                // rtp_time didn't move forward. this is quite normal
                // when multiple rtp packets are needed for one keyframe.

                // https://www.cs.columbia.edu/~hgs/rtp/faq.html#jitter
                //
                // If several packets, say, within a video frame, bear the
                // same timestamp, it is advisable to only use the first
                // packet in a frame to compute the jitter. (This issue may
                // be addressed in a future version of the specification.)
                // Jitter is computed in timestamp units. For example, for
                // an audio stream sampled at 8,000 Hz, the arrival time
                // measured with the local clock is converted by multiplying
                // the seconds by 8,000.
                //
                // Steve Casner wrote:
                //
                // For encodings such as MPEG that transmit data in a
                // different order than it was sampled, this adds noise
                // into the jitter calculation. I have heard handwavy
                // arguments that this factor can be calculated out given
                // that you know the shape of the noise, but my math
                // isn't strong enough for that.
                //
                // In many of the cases that we care about, the jitter
                // introduced by MPEG will be small enough that when the
                // network jitter is of the same order we don't have a
                // problem anyway.
                //
                // There is another problem for video in that all of the
                // packets of a frame have the same timestamp because the
                // whole frame is sampled at once. However, the
                // dispersion in time of those packets really is all part
                // of the network transfer process that the receiver must
                // accommodate with its buffer.
                //
                // It has been suggested that jitter be calculated only
                // on the first packet of a video frame, or only on "I"
                // frames for MPEG. However, that may color the results
                // also because those packets may see transit delays
                // different than the following packets see.
                //
                // The main point to remember is that the primary
                // function of the RTP timestamp is to represent the
                // inherent notion of real time associated with the
                // media. It also turns out to be useful for the jitter
                // measure, but that is a secondary function.
                //
                // The jitter value is not expected to be useful as an
                // absolute value. It is more useful as a means of
                // comparing the reception quality at two receiver or
                // comparing the reception quality 5 minutes ago to now.

                return;
            }

            // update jitter.
            let d = tp.delta(prior);

            self.jitter += (1.0 / 16.0) * (d - self.jitter);
        }

        self.time_point_prior = Some(tp);
    }

    // Calculations from here
    // https://www.rfc-editor.org/rfc/rfc3550#appendix-A.3

    /// Fraction lost over one report interval, given the expected and received deltas of that
    /// interval. Both reception report calibers use it: the report itself and the telemetry value.
    ///
    /// A receive-side fill can make the interval gain more packets than it gains expectations. The
    /// reference SFU reports that as no loss and caps the fraction at the top of the field
    /// (`rtpstats_receiver.go:759-766`), so neither a negative nor an over-full fraction wraps.
    fn fraction_lost(expected_interval: i64, received_interval: i64) -> u8 {
        let lost_interval = (expected_interval - received_interval).max(0);

        let lost = if expected_interval == 0 || lost_interval == 0 {
            0
        } else {
            ((lost_interval << 8) / expected_interval).min(255)
        } as u8;

        trace!("Reception fraction lost: {}", lost);

        lost
    }

    /// Jitter in RTP timestamp units.
    fn jitter_in_rtp_ts(&self) -> u32 {
        let Some(sample_rate) = self.time_point_prior.map(|tp| tp.clock_rate) else {
            return 0;
        };
        (self.jitter / 1_000_000.0 * sample_rate as f32).round() as u32
    }
}

/// Absolute number of lost packets.
fn packets_lost(expected: i64, received: i64) -> u32 {
    // Since this signed number is carried in 24 bits, it should be clamped
    // at 0x7fffff for positive loss or 0x800000 for negative loss rather
    // than wrapping around.
    let lost_t = expected - received;
    if lost_t > 0x7fffff {
        0x7fffff_u32
    } else if lost_t < -0x7fffff {
        0x8000000_u32
    } else {
        lost_t as u32
    }
}

fn expected(first: SeqNo, last: SeqNo) -> i64 {
    let delta = (*last - *first) as i64;
    delta.saturating_add(1)
}

#[cfg(test)]
mod test {
    use std::time::{Duration, Instant};

    use crate::streams::register::{ReceiverRegister, expected, packets_lost};

    #[test]
    fn jitter_at_0() {
        let mut r = ReceiverRegister::new(None);

        // 100 fps in clock rate 90kHz => 90_000/100 = 900 per frame
        // 1/100 * 1_000_000 = 10_000 microseconds per frame.

        let start = Instant::now();
        let dur = Duration::from_micros(10_000);

        r.update_time(start + 4 * dur, 1234 + 4 * 900, 90_000);
        r.update_time(start + 5 * dur, 1234 + 5 * 900, 90_000);
        r.update_time(start + 6 * dur, 1234 + 6 * 900, 90_000);
        r.update_time(start + 7 * dur, 1234 + 7 * 900, 90_000);
        assert_eq!(r.jitter, 0.0);
    }

    #[test]
    fn jitter_at_20() {
        let mut r = ReceiverRegister::new(None);

        // 100 fps in clock rate 90kHz => 90_000/100 = 900 per frame
        // 1/100 * 1_000_000 = 10_000 microseconds per frame.

        let start = Instant::now();
        let dur = Duration::from_micros(10_000);
        let off = Duration::from_micros(10);

        for i in 4..1000 {
            let arrival = if i % 2 == 0 {
                start + (i * dur).checked_sub(off).unwrap()
            } else {
                start + i * dur + off
            };
            r.update((i as u64).into(), arrival, 1234 + i * 900, 90_000);
        }

        // jitter should converge on 20.0
        assert!(
            (20.0 - r.jitter).abs() < 0.01,
            "Expected jitter to converge at 20.0, jitter was: {}",
            r.jitter
        );

        // jitter is also present in reception report
        let report = r.reception_report().expect("some report");
        // 90kHz is 11.1us ticks, so 20us jitter is 1.8 tick which equals 2
        // after rounding to int.
        assert_eq!(report.jitter, 2);
        assert_eq!(report.jitter, r.jitter_in_rtp_ts());
    }

    #[test]
    fn expected_received_loss() {
        let first = 14.into();
        let last = 17.into();
        let expected = expected(first, last);
        assert_eq!(expected, 4);
        // none of 4 was lost
        assert_eq!(packets_lost(expected, 4), 0);
        // one of 4 was lost:329
        assert_eq!(packets_lost(expected, 3), 1);
    }

    #[test]
    fn red_wire_credit_expires_at_the_publisher_history_boundary() {
        let now = Instant::now();
        let mut r = ReceiverRegister::new(None);
        r.enable_publisher_history();
        for seq in [65_534u64, 65_537] {
            assert!(r.update(seq.into(), now, 0, 48_000));
        }
        r.mark_recovered(65_535.into());
        r.mark_recovered(65_536.into());
        assert!(r.update((65_535 + super::HISTORY).into(), now, 0, 48_000));
        for sn in [65_535u64, 65_536, 65_536] {
            assert!(!r.update(sn.into(), now, 0, 48_000));
        }
        assert_eq!(r.count, 4);
        assert!(r.red_pending.is_empty());
    }

    #[test]
    fn late_rtx_history_wraps_without_reopening_stale_holes() {
        let now = Instant::now();
        let mut r = ReceiverRegister::new(None);
        r.enable_publisher_history();
        for seq in [65_534u64, 65_536, 65_535 + 8191] {
            assert!(r.update(seq.into(), now, 0, 90_000));
        }
        assert!(r.accepts(65_535.into()));
        assert!(r.update(65_535.into(), now, 0, 90_000));
        assert!(!r.accepts(65_535.into()));
        assert!(!r.update(65_535.into(), now, 0, 90_000));
        assert!(r.update(90_000.into(), now, 0, 90_000));
        assert!(!r.accepts(81_808.into()));
        assert!(!r.update(81_808.into(), now, 0, 90_000));
        assert!(r.accepts(81_809.into()));
        r.mark_recovered(81_809.into());
        assert!(!r.accepts(81_809.into()));
        assert!(!r.accepts(90_000.into()));
        assert!(r.accepts(85_000.into()));
        r.forget_publisher_history();
        assert!(!r.accepts(85_000.into()));
    }

    #[test]
    fn publisher_report_consumes_large_spans_and_wraps_next_sequence() {
        let mut r = ReceiverRegister::new(None);
        let now = Instant::now();
        let mut sample = |seq: u64| {
            r.update(seq.into(), now, 0, 90_000);
            r.publisher_reception_report()
        };
        let end = u64::from(u32::MAX);
        assert!(sample(end - 65_536).is_some());
        assert_eq!(sample(end).unwrap().max_seq, 0);
        assert!(sample(end + 65_537).is_none());
        let next = sample(end + 65_539).unwrap();
        assert_eq!(next.fraction_lost, 128);
        assert_eq!(next.packets_lost, 65_535 + 65_536 + 1);
        assert!(sample(end + 0x100_0000).is_none());
        assert!(sample(end + 0x200_0000).is_none());
        assert_eq!(sample(end + 0x200_0001).unwrap().packets_lost, 0xff_ffff);
    }

    #[test]
    fn expected_overflow() {
        let last = 0x7fff_ffff_ffff_ffff_u64.into();
        let first = 0_u64.into();
        let expected = expected(first, last);
        assert_eq!(expected, i64::MAX);
    }

    #[test]
    fn receiver_report() {
        let mut r = ReceiverRegister::new(None);
        let now = Instant::now();
        let rtp_time = 0;

        // 50 % lost
        for i in 10..14 {
            r.update((i as u64).into(), now, rtp_time, 90_000);
        }
        r.update(19.into(), now, rtp_time, 90_000);

        let report = r.reception_report().expect("some report");
        assert_eq!(128, report.fraction_lost);
        assert_eq!(5, report.packets_lost);
        assert_eq!(19, report.max_seq);
        assert_eq!(0, report.jitter);
    }

    fn arrive(r: &mut ReceiverRegister, seq: u64, now: Instant) -> bool {
        r.update(seq.into(), now, (seq as u32) * 3000, 90_000)
    }

    #[test]
    fn charged_repair_stays_lost_in_the_report() {
        // One hole, filled by a repair. Identical arrivals, charged vs not: the report keeps the
        // loss when the charge applies and clears it otherwise.
        let now = Instant::now();

        let run = |charge: bool| {
            let mut r = ReceiverRegister::new(None);
            for seq in 10..15 {
                arrive(&mut r, seq, now);
            }
            for seq in 16..21 {
                arrive(&mut r, seq, now);
            }
            let open = r.reception_report().expect("report").packets_lost;
            let new = arrive(&mut r, 15, now);
            assert!(new && r.filled_hole());
            if charge {
                r.charge_repair_as_loss();
            }
            for seq in 21..25 {
                arrive(&mut r, seq, now);
            }
            (open, r.reception_report().expect("report").packets_lost)
        };

        assert_eq!((1, 1), run(true), "a charged fill stays lost");
        assert_eq!((1, 0), run(false), "an uncharged fill clears the loss");
    }

    #[test]
    fn two_charged_repairs_charge_once_each() {
        let now = Instant::now();
        let mut r = ReceiverRegister::new(None);
        for seq in 10..15 {
            arrive(&mut r, seq, now);
        }
        for seq in 17..21 {
            arrive(&mut r, seq, now);
        }
        assert_eq!(2, r.reception_report().expect("report").packets_lost);

        assert!(arrive(&mut r, 15, now));
        r.charge_repair_as_loss();
        assert!(arrive(&mut r, 16, now));
        r.charge_repair_as_loss();

        // Re-delivering either sequence number is a duplicate: not new, so a caller following the
        // reference has nothing to charge (buffer_base.go:919 requires a filled loss).
        assert!(!arrive(&mut r, 15, now));
        assert!(!r.filled_hole());

        for seq in 21..25 {
            arrive(&mut r, seq, now);
        }
        assert_eq!(2, r.reception_report().expect("report").packets_lost);
    }

    #[test]
    fn repair_at_the_head_is_not_a_hole_fill() {
        // Sequence numbers past the highest one were never reported lost, so a repair of them
        // cannot be charged. This is the shape of an RTX that arrives before the loss is known.
        let now = Instant::now();
        let mut r = ReceiverRegister::new(None);
        for seq in 10..15 {
            arrive(&mut r, seq, now);
        }
        assert!(arrive(&mut r, 15, now));
        assert!(
            !r.filled_hole(),
            "15 extends the top, so no reported loss was filled"
        );

        let report = r.reception_report().expect("report");
        assert_eq!(0, report.packets_lost);
        assert_eq!(15, report.max_seq);
    }

    #[test]
    fn telemetry_fraction_keeps_the_loss_after_repair() {
        // The report charges the repair, the telemetry value does not: a hole (15) plus a jump
        // (21..24 missing) after a charged fill of 10 wire packets out of 11 expectations.
        let now = Instant::now();
        let mut r = ReceiverRegister::new(None);
        for seq in 10..15 {
            arrive(&mut r, seq, now);
        }
        for seq in 16..21 {
            arrive(&mut r, seq, now);
        }
        let first = r.reception_report().expect("report");
        assert_eq!(1, first.packets_lost);
        assert_eq!(23, first.fraction_lost);
        assert_eq!(
            23,
            r.telemetry_fraction_lost(),
            "no repair yet, both calibers agree"
        );

        assert!(arrive(&mut r, 15, now));
        r.charge_repair_as_loss();
        assert!(arrive(&mut r, 25, now));

        let second = r.reception_report().expect("report");
        // Interval: 5 expected, 1 charged / 2 uncharged received.
        assert_eq!(204, second.fraction_lost);
        assert_eq!(153, r.telemetry_fraction_lost());
        assert_eq!(5, second.packets_lost);
    }

    #[test]
    fn late_fills_do_not_wrap_the_fraction() {
        // Two recoveries that arrive without moving the top make the interval receive more packets
        // than it expects. The reference reports no loss there rather than overflowing the field.
        let now = Instant::now();
        let mut r = ReceiverRegister::new(None);
        for seq in 10..15 {
            arrive(&mut r, seq, now);
        }
        arrive(&mut r, 17, now);
        let first = r.reception_report().expect("report");
        assert_eq!(2, first.packets_lost);
        assert_eq!(64, first.fraction_lost);

        arrive(&mut r, 15, now);
        arrive(&mut r, 16, now);
        for seq in 18..21 {
            arrive(&mut r, seq, now);
        }
        let second = r.reception_report().expect("report");
        assert_eq!(0, second.packets_lost);
        assert_eq!(0, second.fraction_lost);
        assert_eq!(0, r.telemetry_fraction_lost());
    }

    #[test]
    fn the_fraction_helper_clamps_both_ends_of_the_field() {
        // Both arms of the clamp are load-bearing: an interval that received more than it expected
        // (late fills) would otherwise wrap into a large fraction, and a wholly lost interval
        // computes 256 for an 8-bit field. The reference floors the loss rate at zero and caps it
        // at 1.0 (`rtpstats_receiver.go:781-784`).
        assert_eq!(42, ReceiverRegister::fraction_lost(6, 5));
        assert_eq!(
            0,
            ReceiverRegister::fraction_lost(3, 4),
            "over-filled interval"
        );
        assert_eq!(0, ReceiverRegister::fraction_lost(0, 0), "idle interval");
        assert_eq!(
            255,
            ReceiverRegister::fraction_lost(5, 0),
            "wholly lost interval"
        );
        assert_eq!(
            255,
            ReceiverRegister::fraction_lost(3, -1),
            "charged past the top"
        );
    }

    #[test]
    fn clear_drops_the_repair_charge() {
        let now = Instant::now();
        let mut r = ReceiverRegister::new(None);
        for seq in 10..15 {
            arrive(&mut r, seq, now);
        }
        arrive(&mut r, 17, now);
        r.reception_report().expect("report");
        arrive(&mut r, 16, now);
        r.charge_repair_as_loss();
        r.clear(None);

        arrive(&mut r, 40, now);
        arrive(&mut r, 42, now);
        let report = r.reception_report().expect("report");
        assert_eq!(1, report.packets_lost, "counting restarts after the reset");
        assert_eq!(42, report.max_seq);
    }

    #[test]
    fn simple_jitter_computation() {
        // SimpleJitterComputation from receive_statistics_unittest.cc
        const MS_PER_PACKET: u64 = 20;
        const CODEC_SAMPLE_RATE: u32 = 48_000;
        const SAMPLES_PER_PACKET: u32 = MS_PER_PACKET as u32 * CODEC_SAMPLE_RATE / 1_000;
        const LATE_ARRIVAL_DELTA_MS: u64 = 100;
        const LATE_DELTA_SAMPLES: u32 = LATE_ARRIVAL_DELTA_MS as u32 * CODEC_SAMPLE_RATE / 1_000;

        let mut clock = Instant::now();
        let mut r = ReceiverRegister::new(None);

        r.update_time(clock, 0, CODEC_SAMPLE_RATE);
        clock += Duration::from_millis(MS_PER_PACKET + LATE_ARRIVAL_DELTA_MS);
        r.update_time(clock, SAMPLES_PER_PACKET, CODEC_SAMPLE_RATE);

        assert_eq!(r.jitter_in_rtp_ts(), LATE_DELTA_SAMPLES / 16);
    }

    #[test]
    fn all_packets_have_same_frequency() {
        // AllPacketsHaveSamePayloadTypeFrequency from receive_statistics_unittest.cc
        let mut clock = Instant::now();
        let mut r = ReceiverRegister::new(None);

        r.update_time(clock, 1, 8_000);
        clock += Duration::from_millis(50);
        r.update_time(clock, 1 + 160, 8_000);
        clock += Duration::from_millis(50);
        r.update_time(clock, 1 + 160 + 160, 8_000);

        // packet1: no jitter calculation
        // packet2: jitter = 0[jitter] + (abs(50[receive time ms] *
        //          8[frequency KHz] - 160[timestamp diff]) * 16 - 0[jitter] + 8)
        //          / 16 = 240
        // packet3: jitter = 240[jitter] + (abs(50[receive time ms] *
        //          8[frequency KHz] - 160[timestamp diff]) * 16 - 240[jitter] + 8)
        //          / 16 = 465
        // final jitter: 465 / 16 = 29
        assert_eq!(r.jitter_in_rtp_ts(), 29);
    }

    #[test]
    fn jitter_rtp_timestamp_rollover() {
        // Same as jitter_same_frequency_three_packets but the timestamps are
        // anchored so the u32 boundary falls between packets 1 and 2.

        let rtp_time_1 = u32::MAX - 79;
        let rtp_time_2 = rtp_time_1.wrapping_add(160);
        let rtp_time_3 = rtp_time_2.wrapping_add(160);

        let mut clock = Instant::now();
        let mut r = ReceiverRegister::new(None);

        r.update_time(clock, rtp_time_1, 8_000);
        clock += Duration::from_millis(50);
        r.update_time(clock, rtp_time_2, 8_000);
        clock += Duration::from_millis(50);
        r.update_time(clock, rtp_time_3, 8_000);

        // Same result as jitter_same_frequency_three_packets.
        assert_eq!(r.jitter_in_rtp_ts(), 29);
    }

    /// Field extractors for the sealed Go corpus. The producer is `go encoding/json` over one flat
    /// row struct, so a key is always followed by one scalar and row objects never nest.
    fn json_string(hay: &str, key: &str) -> Option<String> {
        let pat = format!("\"{key}\":\"");
        let at = hay.find(&pat)? + pat.len();
        let end = hay[at..].find('"')?;
        Some(hay[at..at + end].to_string())
    }

    fn json_number(hay: &str, key: &str) -> Option<i64> {
        let pat = format!("\"{key}\":");
        let at = hay.find(&pat)? + pat.len();
        let rest = &hay[at..];
        let end = rest
            .find(|c: char| !(c == '-' || c.is_ascii_digit()))
            .unwrap_or(rest.len());
        rest[..end].parse().ok()
    }

    fn json_bool(hay: &str, key: &str) -> Option<bool> {
        let pat = format!("\"{key}\":");
        let at = hay.find(&pat)? + pat.len();
        if hay[at..].starts_with("true") {
            Some(true)
        } else if hay[at..].starts_with("false") {
            Some(false)
        } else {
            None
        }
    }

    /// Replays the sealed v1.14.1 reception-report corpus (`tests/oracles/rr-repair-charge`)
    /// through this register and grades every row that the reference actually put on the wire.
    ///
    /// Each corpus line is one arrival plan under one FlexFEC negotiation state. The plan is fed
    /// with the reference's own arrival spacing and timestamps, a repair token charges the register
    /// exactly where `session.rs` charges it, and the report is taken after every arrival (plus the
    /// closing sample) so the interval ladder advances on the same cadence the reference resets its
    /// snapshot. Check both suppressed intervals and the next sequence on
    /// emitted reports, including the jitter of authenticated media arrivals.
    #[test]
    fn the_sealed_go_reception_report_corpus_replays_on_the_wire_ladder() {
        let path = concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../tests/oracles/rr-repair-charge/vectors.jsonl"
        );
        let text = std::fs::read_to_string(path).expect("committed Go oracle corpus");
        let clock_rate = 90_000u32;
        let start = Instant::now();
        let mut graded = 0usize;
        let mut suppressed = 0usize;
        let mut lines = 0usize;

        for line in text.lines().filter(|l| !l.trim().is_empty()) {
            let scenario = json_string(line, "scenario").expect("scenario");
            let fec = json_bool(line, "flexfec_negotiated").expect("flexfec_negotiated");
            let plan = json_string(line, "plan").expect("plan");
            let head = line
                .find("\"rows\":[")
                .expect("the producer emits its rows array")
                + 8;
            let rows: Vec<&str> = line[head..].split("},{").collect();
            let tokens: Vec<&str> = plan.split(',').collect();
            assert_eq!(
                rows.len(),
                tokens.len() + 1,
                "{scenario}: one sample per arrival plus the closing sample"
            );

            use crate::rtp_::{Frequency, MidRid, Rtcp, RtpHeader};
            let mut stream = crate::streams::StreamRx::new(
                101.into(), MidRid("v".into(), None), false, Duration::from_secs(2),
            ).with_publisher_nack(true);
            stream.ensure_media_register(false);
            for (i, row) in rows.iter().enumerate() {
                let label = json_string(row, "label").expect("label");
                let now = start + Duration::from_millis(33 * i as u64);
                if i < tokens.len() {
                    let seq: u16 = tokens[i][1..]
                        .parse()
                        .unwrap_or_else(|_| panic!("{} is a sequence token", tokens[i]));
                    let is_rtx = tokens[i].starts_with('r');
                    let timestamp = u32::from(seq) * 3000;
                    let admission = stream.receive_traffic.receive(
                        100, crate::format::Codec::Vp8, 96.into(), is_rtx, false,
                        u64::from(seq), is_rtx.then_some(seq), true, timestamp, clock_rate, false, now,
                    );
                    if let Some(flow) = admission.flow().filter(|_| !admission.duplicated()) {
                        stream.set_admitted_timestamp(flow.timestamp);
                        let receipt = stream.update_register(
                            now, &RtpHeader { timestamp, ..Default::default() },
                            Frequency::NINETY_KHZ, false, flow.seq.into(),
                        );
                        if is_rtx && receipt.hole_fill && fec {
                            stream.charge_repair_as_loss();
                        }
                    }
                }
                let mut packets = std::collections::VecDeque::new();
                stream.create_rr_and_update(now, 999.into(), &mut packets);
                let report = packets.iter().find_map(|packet| match packet {
                    Rtcp::ReceiverReport(rr) => Some(rr.reports[0]),
                    _ => None,
                });
                if !json_bool(row, "has_rr").expect("has_rr") {
                    assert!(report.is_none(), "{scenario}/{label}: unexpected report");
                    suppressed += 1;
                    continue;
                }
                let report = report.expect("Go emitted a report");
                assert_eq!(
                    report.jitter,
                    json_number(row, "jitter").expect("jitter") as u32,
                    "{scenario}/{label}: jitter in RTP ticks"
                );
                assert_eq!(
                    report.max_seq,
                    json_number(row, "last_sequence_number").expect("last_sequence_number") as u32,
                    "{scenario}/{label}: next snapshot sequence"
                );
                assert_eq!(
                    report.fraction_lost,
                    json_number(row, "fraction_lost").expect("fraction_lost") as u8,
                    "{scenario}/{label} (flexfec={fec}): interval fraction"
                );
                assert_eq!(
                    report.packets_lost,
                    json_number(row, "total_lost").expect("total_lost") as u32,
                    "{scenario}/{label} (flexfec={fec}): cumulative loss"
                );
                graded += 1;
            }
            lines += 1;
        }

        assert_eq!(
            lines, 22,
            "two negotiation states over all eleven plans"
        );
        assert_eq!(
            graded, 580,
            "every row the reference put on the wire is graded against the ladder"
        );
        assert_eq!(
            suppressed, 44,
            "all empty intervals suppress their reports"
        );
    }
}
