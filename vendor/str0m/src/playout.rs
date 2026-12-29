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
    packets: u64,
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
            packets: 0,
            nacks: 0,
        }
    }

    pub(crate) fn extension(&mut self, seq: u16, now: Instant) -> Option<(u32, u32)> {
        self.packets += 1;
        if self.acked {
            return None;
        }
        if self.first_seq.is_none() {
            self.first_seq = Some(seq);
            self.sent_at = Some(now);
        }
        Some((self.current.min(40950), self.max))
    }

    pub(crate) fn restart(&mut self) {
        *self = Self::new((self.min, self.max), self.screen);
    }

    pub(crate) fn nack(&mut self, count: u64) {
        self.nacks = self.nacks.saturating_add(count);
    }

    pub(crate) fn report(&mut self, seq: u16, jitter: u32, now: Instant) {
        let Some(at) = self.sent_at else { return };
        if self
            .first_seq
            .is_some_and(|first| seq.wrapping_sub(first) < 0x8000)
        {
            self.acked = true;
        }
        if self.screen {
            return;
        }
        let percent = self
            .nacks
            .saturating_mul(100)
            .checked_div(self.packets)
            .unwrap_or(0);
        self.nacks = 0;
        self.packets = 0;
        // LiveKit video uses a 90 kHz RTP clock. Convert to whole ms first.
        let target = u64::from(jitter.wrapping_mul(1000) / 90000) * 10
            + percent.saturating_sub(60).saturating_mul(2);
        let limit = (now.saturating_duration_since(at).as_secs_f64() * 80.0).min(80.0) as u32;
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
            p.nack(1);
            p.report(7, 0, later);
            assert_eq!(p.extension(8, later), (!screen).then_some((26, 10000)));
        }
    }
}
