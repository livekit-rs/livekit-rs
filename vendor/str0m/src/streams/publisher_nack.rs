//! Per-source loss history matching mediatransportutil/pkg/nack.
use crate::rtp_::{NackEntry, ReportBlock};
use std::collections::VecDeque;
use std::time::{Duration, Instant};

#[derive(Debug)]
struct Missing {
    seq: u16,
    born: Instant,
    last: Instant,
    tries: u8,
}

#[derive(Debug)]
pub(crate) struct Queue {
    missing: VecDeque<Missing>,
    highest: Option<u64>,
    last_rr: u32,
    rtt_ms: u32,
}

impl Default for Queue {
    fn default() -> Self {
        Self {
            missing: VecDeque::new(),
            highest: None,
            last_rr: 0,
            rtt_ms: 70,
        }
    }
}

impl Queue {
    pub fn received(&mut self, seq: u64, now: Instant) {
        self.remove(seq as u16);
        if let Some(high) = self.highest {
            if seq <= high {
                return;
            }
            for lost in (high + 1).max(seq.saturating_sub(100))..seq {
                if self.missing.len() == 100 {
                    self.missing.pop_front();
                }
                self.missing.push_back(Missing {
                    seq: lost as u16,
                    born: now,
                    last: now,
                    tries: 0,
                });
            }
        }
        self.highest = Some(seq);
    }

    pub fn remove(&mut self, seq: u16) {
        if let Some(i) = self.missing.iter().position(|m| m.seq == seq) {
            self.missing.remove(i);
        }
    }

    // MediaTrack.AddReceiver consumes only the first newer item per XR.
    pub fn report(&mut self, blocks: &[ReportBlock], now: u32) -> Option<Duration> {
        for block in blocks {
            let ReportBlock::Dlrr(dlrr) = block else {
                continue;
            };
            for item in &dlrr.items {
                if item.last_rr_time <= self.last_rr {
                    continue;
                }
                self.last_rr = item.last_rr_time;
                let ticks = now
                    .wrapping_sub(self.last_rr)
                    .wrapping_sub(item.last_rr_delay);
                let ms = (u64::from(ticks) * 1000).div_ceil(65536);
                if ms == 0 {
                    return None;
                }
                self.smooth(ms);
                return Some(Duration::from_millis(ms));
            }
        }
        None
    }

    // A withdrawn layer has no recoverable gaps across its absence.
    // Keep the measured RTT and XR watermark on the retained transport.
    pub fn clear_gaps(&mut self) {
        self.missing.clear();
        self.highest = None;
    }

    pub fn restart_source(&mut self) {
        // Go recreates the NACK queue, but lastRR belongs to the RTCP
        // reader, which survives a detected restart on the same SSRC.
        *self = Self {
            last_rr: self.last_rr,
            ..Self::default()
        };
    }

    pub fn has_xr(&self) -> bool {
        self.last_rr != 0
    }

    pub fn participant_rtt(&mut self, ms: u32) {
        if ms != 0 && !self.has_xr() {
            self.smooth(ms.into());
        }
    }

    fn smooth(&mut self, ms: u64) {
        self.rtt_ms = ((3 * ms + u64::from(self.rtt_ms)) / 4) as u32;
    }

    fn due(m: &Missing, rtt: u32) -> Instant {
        let ms = if m.tries == 0 {
            20
        } else {
            ((f64::from(rtt) * 1.25_f64.powi(i32::from(m.tries) - 1)) as u64).clamp(20, 400)
        };
        m.last + Duration::from_millis(ms)
    }

    pub fn deadline(&self) -> Option<Instant> {
        self.missing.iter().map(|m| Self::due(m, self.rtt_ms)).min()
    }

    pub fn pairs(&mut self, now: Instant) -> Vec<NackEntry> {
        let mut pairs: Vec<NackEntry> = Vec::new();
        self.missing.retain_mut(|m| {
            if now.saturating_duration_since(m.born) > Duration::from_secs(120) {
                return false;
            }
            if now < Self::due(m, self.rtt_ms) {
                return true;
            }
            m.last = now;
            m.tries += 1;
            if let Some(pair) = pairs.last_mut()
                && let delta @ 1..=16 = m.seq.wrapping_sub(pair.pid)
            {
                pair.blp |= 1 << (delta - 1);
            } else {
                pairs.push(NackEntry { pid: m.seq, blp: 0 });
            }
            m.tries < 5
        });
        pairs
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::rtp_::{Dlrr, DlrrItem};
    #[test]
    fn publisher_nack_uses_xr_and_independent_deadlines() {
        let mut q = Queue::default();
        let start = Instant::now();
        let at = |ms| start + Duration::from_millis(ms);
        q.received(65534, start);
        q.received(65538, start);
        q.received(65536, at(10));
        assert!(q.pairs(at(19)).is_empty());
        let first = q.pairs(at(20));
        assert_eq!((first[0].pid, first[0].blp), (65535, 2));
        let blocks = [ReportBlock::Dlrr(Dlrr {
            items: vec![DlrrItem {
                ssrc: 999.into(),
                last_rr_time: 100,
                last_rr_delay: 7,
            }],
        })];
        assert_eq!(
            q.report(&blocks, 107 + 8192),
            Some(Duration::from_millis(125))
        );
        assert_eq!(q.report(&blocks, 107 + 16384), None);
        q.remove(65535);
        for deadline in [131, 269, 442, 658] {
            assert_eq!(q.deadline(), Some(at(deadline)));
            assert_eq!(q.pairs(at(deadline))[0].pid, 1);
        }
        assert!(q.deadline().is_none());
    }
}
