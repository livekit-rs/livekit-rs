// SPDX-FileCopyrightText: 2026 The Pion community <https://pion.ly>
// SPDX-License-Identifier: MIT
//! Pion feedback adapter with bounded TWCC status and sent history.
use super::{Ack, MS, Timestamp};
use std::collections::{HashMap, VecDeque};
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Chunk {
    Run { symbol: u8, length: u16 },
    Vector(Vec<u8>),
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FeedbackError {
    InvalidFeedback,
    Closed,
    Wire(&'static str),
}
/// Source report block: SSRC, base sequence, (received, offset, ECN) metrics.
pub type Rfc8888Block = (u32, u16, Vec<(bool, u16, u8)>);
/// Exact source 250-key sent history (update moves existing key to MRU).
pub struct Adapter {
    reference: Option<i64>,
    history: HashMap<(u32, u16), Ack>,
    order: VecDeque<(u32, u16)>,
}
impl Default for Adapter {
    fn default() -> Self {
        Self::new()
    }
}
impl Adapter {
    pub fn new() -> Self {
        Self {
            reference: None,
            history: HashMap::new(),
            order: VecDeque::new(),
        }
    }
    pub fn sent(&mut self, ack: Ack) {
        let key = (ack.ssrc, ack.sequence);
        if self.history.insert(key, ack).is_some() {
            self.order.retain(|v| *v != key)
        }
        self.order.push_front(key);
        if self.order.len() > 250 {
            self.history.remove(&self.order.pop_back().unwrap());
        }
    }
    /// Ref is the exact 24-bit TWCC value; deltas are actual signed microseconds.
    /// For complete chunks without wire padding. Use twcc_report for parsed feedback.
    pub fn twcc(
        &self,
        base: u16,
        reference: u32,
        chunks: &[Chunk],
        deltas_us: &[i64],
    ) -> Result<Vec<Ack>, FeedbackError> {
        self.unpack(base, i64::from(reference), usize::MAX, chunks, deltas_us)
    }

    pub fn twcc_report(&mut self, report: &super::TwccReport) -> Result<Vec<Ack>, FeedbackError> {
        // Use the nearest epoch across the 24-bit reference-time wrap. An
        // empty or malformed report cannot advance the reference clock.
        let raw = i64::from(report.reference & 0xffffff);
        let reference = self.reference.map_or(raw, |previous| {
            previous + ((raw - previous + (1 << 23)) & 0xffffff) - (1 << 23)
        });
        let acks = self.unpack(
            report.base,
            reference,
            usize::from(report.status_count),
            &report.chunks,
            &report.deltas_us,
        )?;
        if report.status_count != 0 {
            self.reference = Some(reference);
        }
        Ok(acks)
    }

    fn unpack(
        &self,
        mut index: u16,
        reference: i64,
        mut remaining: usize,
        chunks: &[Chunk],
        deltas_us: &[i64],
    ) -> Result<Vec<Ack>, FeedbackError> {
        let mut time = i128::from(reference) * 64 * i128::from(MS);
        let mut deltas = deltas_us.iter();
        let mut out = Vec::new();
        for chunk in chunks {
            if remaining == 0 {
                break;
            }
            let length = match chunk {
                Chunk::Run { length, .. } => usize::from(*length),
                Chunk::Vector(v) => v.len(),
            }
            .min(remaining);
            remaining -= length;
            for i in 0..length {
                let symbol = match chunk {
                    Chunk::Run { symbol, .. } => *symbol,
                    Chunk::Vector(v) => v[i],
                };
                // Deltas advance the wire clock even for evicted packets.
                let arrival = if matches!(symbol, 1 | 2) {
                    let delta = deltas.next().ok_or(FeedbackError::InvalidFeedback)?;
                    time += i128::from(*delta) * 1000;
                    (time != 0).then_some(time)
                } else {
                    None
                };
                if let Some(&ack) = self.history.get(&(0, index)) {
                    out.push(Ack { arrival, ..ack });
                }
                index = index.wrapping_add(1);
            }
        }
        Ok(out)
    }
    /// RFC8888 arrival offset units are 1/1024s, truncated like source conversion.
    /// Reference timestamp has already been converted from actual compact NTP.
    pub fn rfc8888(&self, reference_ns: Timestamp, blocks: &[Rfc8888Block]) -> Vec<Ack> {
        let mut out = Vec::new();
        for (ssrc, base, metrics) in blocks {
            for (i, (received, offset, ecn)) in metrics.iter().enumerate() {
                if let Some(mut ack) = self
                    .history
                    .get(&(*ssrc, base.wrapping_add(i as u16)))
                    .copied()
                {
                    if *received {
                        let delta =
                            super::go_int(f64::from(*offset) / 1024.0 * super::SECOND as f64);
                        ack.arrival = Some(reference_ns - i128::from(delta));
                        ack.ecn = *ecn
                    }
                    out.push(ack)
                }
            }
        }
        out
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unmatched_status_consumes_delta_without_fabricating_an_ack() {
        let mut a = Adapter::new();
        a.sent(Ack {
            sequence: 2,
            departure: Some(1),
            size: 1200,
            ..Ack::default()
        });
        let out = a
            .twcc(1, 2, &[Chunk::Vector(vec![1, 1, 0])], &[250, 500])
            .unwrap();
        assert_eq!(out.len(), 1);
        assert_eq!(out[0].sequence, 2);
        assert_eq!(out[0].arrival, Some(i128::from(128 * MS + 750_000)));
    }
    #[test]
    fn twcc_padded_vectors_and_reference_wrap_follow_the_wire_count() {
        let mut a = Adapter::new();
        for sequence in [u16::MAX, 0] {
            a.sent(Ack {
                sequence,
                ..Ack::default()
            });
        }
        for chunk in [0xbfff_u16, 0xdfff] {
            let mut wire = [
                0x8f, 205, 0, 5, 0, 0, 0, 55, 0, 0, 0, 44, 255, 255, 0, 1, 255, 255, 255, 0, 0, 0,
                1, 0,
            ];
            wire[20..22].copy_from_slice(&chunk.to_be_bytes());
            let mut report = super::super::parse_twcc(&wire).unwrap();
            assert_eq!(report.deltas_us, [250]);
            let first = a.twcc_report(&report).unwrap();
            assert_eq!(first.len(), 1);
            assert_eq!(first[0].sequence, u16::MAX);
            let reference = a.reference;
            report.reference = 10;
            report.deltas_us.clear();
            assert_eq!(a.twcc_report(&report), Err(FeedbackError::InvalidFeedback));
            assert_eq!(a.reference, reference);
            report.base = 0;
            report.reference = 0;
            report.deltas_us.push(250);
            let next = a.twcc_report(&report).unwrap();
            assert_eq!(next.len(), 1);
            assert_eq!(next[0].sequence, 0);
            assert_eq!(
                next[0].arrival.unwrap() - first[0].arrival.unwrap(),
                64_000_000
            );
            report.chunks = vec![Chunk::Run {
                symbol: 3,
                length: 1,
            }];
            report.deltas_us.clear();
            let untimed = a.twcc_report(&report).unwrap();
            assert_eq!(untimed.len(), 1);
            assert_eq!(untimed[0].arrival, None);
        }
    }

    #[test]
    fn history_wrap_replacement_eviction_and_bad_delta_are_real_source_paths() {
        let mut a = Adapter::new();
        for i in 0..251 {
            a.sent(Ack {
                sequence: i,
                departure: Some(i128::from(i)),
                ..Ack::default()
            })
        }
        assert_eq!(a.history.len(), 250);
        assert!(!a.history.contains_key(&(0, 0)));
        assert_eq!(
            a.twcc(
                250,
                0,
                &[Chunk::Run {
                    symbol: 1,
                    length: 1
                }],
                &[]
            ),
            Err(FeedbackError::InvalidFeedback)
        );
    }
}
