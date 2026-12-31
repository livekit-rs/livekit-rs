//! DownTrack playout delay, in milliseconds until RTP extension serialization.
use std::time::Instant;

#[derive(Debug)]
pub(crate) struct Playout {
    min: u32,
    max: u32,
    current: u32,
    screen: bool,
    sent_at: Option<Instant>,
    first_seq: Option<u16>,
    acked: bool,
    highest: Option<u64>,
    start: u64,
    initial_window: bool,
    // Go DownTrack keeps 8192 primary sequence slots. Allocate only on a gap.
    gaps: Option<Box<[u64; 128]>>,
    expected: u64,
    padding: u64,
    nacks: u64,
}

impl Playout {
    pub(crate) fn new((min, max): (u32, u32), screen: bool) -> Self {
        let max = if max == 0 && min > 0 {
            10000
        } else {
            max.min(40950)
        };
        Self {
            min,
            max,
            current: min,
            screen,
            sent_at: None,
            first_seq: None,
            acked: false,
            highest: None,
            start: 0,
            initial_window: true,
            gaps: None,
            expected: 0,
            padding: 0,
            nacks: 0,
        }
    }

    #[cfg(test)]
    fn extension(&mut self, seq: u16, now: Instant) -> Option<(u32, u32)> {
        let delay = self.queue_extension(seq);
        self.timestamp_queue(now);
        delay
    }

    // write_rtp has a media clock, not the pacer's monotonic clock. Use
    // the same first timeout that timestamps the newly queued packets.
    pub(crate) fn timestamp_queue(&mut self, now: Instant) {
        if self.first_seq.is_some() && self.sent_at.is_none() {
            self.sent_at = Some(now);
        }
    }

    pub(crate) fn queue_extension(&mut self, seq: u16) -> Option<(u32, u32)> {
        if self.acked {
            return None;
        }
        if self.first_seq.is_none() {
            self.first_seq = Some(seq);
            self.sent_at = None;
        }
        // Go narrows currentDelay in createExtDataLocked before the RTP
        // extension clamps it. Keep the full value for subsequent jitter updates.
        Some((u32::from(self.current as u16).min(40950), self.max))
    }

    // Go seeds the statistics snapshot, while the new controller still
    // sends its configured initial delay and waits for a fresh ACK.
    pub(crate) fn seed_snapshot(&mut self, old: Self) {
        if self.screen || old.screen {
            return;
        }
        self.highest = old.highest;
        self.start = old.start;
        self.initial_window = old.initial_window;
        self.gaps = old.gaps;
        self.expected = old.expected;
        self.padding = old.padding;
        self.nacks = old.nacks;
    }

    pub(crate) fn restart(&mut self) {
        *self = Self::new((self.min, self.max), self.screen);
    }

    // RTPStatsSender.DeltaInfoSender measures sequence progress, including
    // gaps but excluding padding. Late repairs never advance the high water mark.
    pub(crate) fn sent(&mut self, seq: u64, padding: bool) {
        if self.screen || (padding && self.highest.is_none()) {
            return;
        }
        let advance = self.highest.map_or(1, |last| seq.saturating_sub(last));
        const HISTORY: u64 = 8192;
        let word = |sn: u64| ((sn % HISTORY) / 64) as usize;
        let bit = |sn: u64| 1u64 << (sn % 64);
        if let Some(highest) = self.highest
            && seq < self.start
        {
            // RTPStatsSender adjusts snapshots still based at extStartSN.
            // Later reports start at the previous high water mark plus one.
            if padding {
                return;
            }
            let old_start = self.start;
            self.start = seq;
            if self.initial_window {
                self.expected = self.expected.saturating_add(old_start - seq);
            }
            // Keep only slots still inside the sender history. A later
            // padding packet can fill one of the newly exposed gaps.
            let oldest = highest.saturating_sub(HISTORY - 1);
            let first_gap = (seq + 1).max(oldest);
            if first_gap < old_start {
                let gaps = self.gaps.get_or_insert_with(|| Box::new([0; 128]));
                for missing in first_gap..old_start {
                    gaps[word(missing)] |= bit(missing);
                }
            }
            return;
        }
        if self.highest.is_none() {
            self.start = seq;
        }
        if advance == 0 {
            // A late packet consumes a missing slot once. Only padding
            // changes the denominator, even if media was retransmitted.
            if self.highest.is_some_and(|last| last - seq < HISTORY)
                && let Some(gaps) = &mut self.gaps
                && gaps[word(seq)] & bit(seq) != 0
            {
                gaps[word(seq)] &= !bit(seq);
                self.padding += u64::from(padding);
            }
            return;
        }
        if advance > 1 {
            let gaps = self.gaps.get_or_insert_with(|| Box::new([0; 128]));
            if advance >= HISTORY {
                gaps.fill(u64::MAX);
            } else {
                for missing in (seq - advance + 1)..seq {
                    gaps[word(missing)] |= bit(missing);
                }
            }
        }
        if let Some(gaps) = &mut self.gaps {
            gaps[word(seq)] &= !bit(seq);
        }
        self.highest = Some(seq);
        self.expected = self.expected.saturating_add(advance);
        self.padding += u64::from(padding);
    }

    pub(crate) fn nack(&mut self, count: u64) {
        self.nacks = self.nacks.saturating_add(count);
    }

    pub(crate) fn report(&mut self, seq: u16, jitter: u32, now: Instant) {
        // Feedback may arrive before the first timeout after a write.
        self.timestamp_queue(now);
        if self
            .first_seq
            .is_some_and(|first| seq.wrapping_sub(first) < 0x8000)
        {
            self.acked = true;
        }
        if self.screen {
            return;
        }
        // DeltaInfoSender has no snapshot before the first media packet.
        // Early reports still update jitter, but leave accumulated NACKs
        // for the initial snapshot. Once started, even idle reports reset it.
        let percent = if self.highest.is_none() {
            0
        } else {
            self.initial_window = false;
            let expected = std::mem::take(&mut self.expected);
            let packets = expected.saturating_sub(std::mem::take(&mut self.padding));
            let nacks = std::mem::take(&mut self.nacks);
            if expected > 65536 {
                0
            } else {
                nacks.saturating_mul(100).checked_div(packets).unwrap_or(0)
            }
        };
        // LiveKit video uses a 90 kHz RTP clock. Convert to whole ms first.
        let target = u64::from(jitter.wrapping_mul(1000) / 90000) * 10
            + percent.saturating_sub(60).saturating_mul(2);
        // Before the first extension Go measures from the zero time, so the
        // first jitter sample gets the full slew limit but cannot acknowledge it.
        let limit = self.sent_at.map_or(80, |at| {
            (now.saturating_duration_since(at).as_secs_f64() * 80.0).min(80.0) as u32
        });
        let next = (target.min(u32::MAX as u64) as u32)
            .clamp(
                self.current.saturating_sub(limit),
                self.current.saturating_add(limit),
            )
            .max(self.min)
            .min(self.max);
        if next != self.current {
            self.current = next;
            // Go keeps sendingAtTime until the next RTP extension goes out.
            // Another RR can adjust the delay, but cannot acknowledge it yet.
            self.first_seq = None;
            self.acked = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    #[test]
    fn initial_delay_uses_go_uint16_conversion_before_wire_clamp() {
        let now = Instant::now();
        for (configured, expected) in [
            (100, 100),
            (40951, 40950),
            (65535, 40950),
            (65536, 0),
            (65636, 100),
            (131322, 250),
        ] {
            let mut p = Playout::new((configured, 70000), false);
            assert_eq!(p.extension(1, now), Some((expected, 40950)));
        }
    }

    #[test]
    fn early_report_adjusts_camera_delay_without_acknowledging_the_first_extension() {
        let now = Instant::now();
        for (screen, expected) in [(false, 180), (true, 100)] {
            let mut p = Playout::new((100, 500), screen);
            p.report(7, 4050, now);
            assert_eq!(p.extension(8, now), Some((expected, 500)));
            p.report(8, 4050, now);
            assert_eq!(p.extension(9, now), None);
        }
    }

    #[test]
    fn reports_between_frames_keep_adapting_without_acknowledging_unsent_delay() {
        let t = Instant::now();
        let mut p = Playout::new((100, 500), false);
        assert_eq!(p.extension(7, t), Some((100, 500)));
        let later = t + Duration::from_millis(1010);
        p.report(7, 4050, later);
        p.report(7, 4050, later);
        assert_eq!(p.extension(8, later), Some((260, 500)));
        p.report(7, 4050, later);
        assert_eq!(p.extension(9, later), Some((260, 500)));
        p.report(8, 4050, later);
        assert_eq!(p.extension(10, later), None);
        p.restart();
        assert_eq!(p.extension(11, later), Some((100, 500)));
    }

    #[test]
    fn nack_ratio_uses_expected_media_positions_across_sequence_gaps() {
        let t = Instant::now();
        let later = t + Duration::from_millis(1010);
        for (first, expected) in [(7, None), (9, Some((80, 500)))] {
            let mut p = Playout::new((10, 500), false);
            for seq in [first, 10] {
                p.extension(seq, t);
                p.sent(u64::from(seq), false);
            }
            p.nack(2);
            p.report(10, 0, later);
            assert_eq!(p.extension(11, later), expected);
        }
    }

    #[test]
    fn reports_consume_nacks_only_after_sender_initialization() {
        let start = Instant::now();
        for started in [false, true] {
            let mut p = Playout::new((10, 500), false);
            if started {
                p.sent(99, false);
                p.report(99, 0, start);
            }
            p.nack(3);
            p.report(99, 0, start);
            p.sent(100, false);
            p.report(100, 0, start + Duration::from_secs(1));
            assert_eq!(p.current, if started { 10 } else { 90 });
        }
    }

    #[test]
    fn earlier_media_extends_only_the_initial_sender_snapshot() {
        let start = Instant::now();
        let later = start + Duration::from_secs(1);
        for first in [10, 65536] {
            let mut p = Playout::new((10, 500), false);
            p.extension(first as u16, start);
            p.sent(first, false);
            p.sent(first - 5, true); // padding cannot move the start
            p.sent(first - 3, false);
            p.sent(first - 3, false);
            p.nack(2);
            assert_eq!(p.expected, 4);
            p.report(first as u16, 0, later);
            assert_eq!(p.current, 10); // 2/4 is below the 60% threshold

            p.sent(first - 6, false);
            p.sent(first + 1, false);
            p.nack(1);
            p.report((first + 1) as u16, 0, later);
            assert_eq!(p.current, 80); // next snapshot counts only new progress
        }
    }

    #[test]
    fn padding_can_fill_a_gap_exposed_by_an_earlier_start() {
        let mut p = Playout::new((10, 500), false);
        p.sent(10, false);
        p.sent(7, false);
        p.sent(8, true);
        p.sent(8, true);
        p.nack(2);
        p.report(10, 0, Instant::now());
        assert_eq!(p.current, 12); // 2/3 gives 66%, adding 12ms
    }

    #[test]
    fn late_slot_padding_excludes_only_a_real_gap_from_playout_rate() {
        let start = Instant::now();
        for (late, delay) in [
            (None, 12),
            (Some((65535, true)), 80),
            (Some((65534, true)), 12),
            (Some((65535, false)), 12),
        ] {
            let mut p = Playout::new((10, 500), false);
            p.extension(65534, start);
            p.sent(65534, false);
            p.sent(65536, false);
            if let Some((seq, padding)) = late {
                p.sent(seq, padding);
                p.sent(seq, true); // duplicate must not change the denominator
            }
            p.nack(2);
            p.report(0, 0, start + Duration::from_secs(2));
            assert_eq!(p.current, delay, "{late:?}");
        }
    }

    #[test]
    fn padding_and_late_packets_do_not_dilute_nacks_at_wrap() {
        let t = Instant::now();
        let mut p = Playout::new((10, 500), false);
        p.extension(65534, t);
        p.sent(65534, false);
        p.sent(65535, true);
        p.sent(65536, false);
        p.sent(65534, false);
        p.nack(2);
        let later = t + Duration::from_secs(1);
        p.report(0, 0, later);
        assert_eq!(p.extension(1, later), Some((80, 500)));
    }

    #[test]
    fn playout_ack_wrap_slew_and_screen_share() {
        let t = Instant::now();
        let mut p = Playout::new((100, 120), false);
        assert_eq!(p.extension(65535, t), Some((100, 120)));
        p.report(65534, 0, t);
        assert_eq!(p.extension(0, t), Some((100, 120)));
        p.report(0, 0, t);
        assert_eq!(p.extension(1, t), None);
        let later = t + Duration::from_millis(200);
        p.report(1, 4500, later);
        assert_eq!(p.extension(2, later), Some((116, 120)));
        p.report(2, 4500, later + Duration::from_secs(1));
        assert_eq!(
            p.extension(3, later + Duration::from_secs(1)),
            Some((120, 120))
        );
        for screen in [false, true] {
            let mut p = Playout::new((10, 0), screen);
            assert_eq!(p.extension(7, t), Some((10, 10000)));
            p.sent(7, false);
            p.nack(1);
            p.report(7, 0, later);
            assert_eq!(p.extension(8, later), (!screen).then_some((26, 10000)));
        }
    }
}
