// Copyright 2026 livekit-rs contributors. Apache-2.0.
//! Per-stream FlexFEC-03 receive state: what the [`crate::flexfec`] decoder reads media from,
//! and how a stream's state is rebuilt on a source restart (SPEC-0079 U1d).
//!
//! Go keeps this state inside the track's `BufferBase`: the decoder is a field of the buffer
//! (`pkg/sfu/buffer/buffer_base.go:1063-1071`), reads protected media out of the same buffer's
//! packet bucket (`:1086-1101`) and is dropped and rebuilt when the publisher restarts the source
//! (`:1077-1085`). The Rust media engine has no per-SSRC packet bucket of its own — str0m owns
//! reception — so this module holds the *subset* of that state the decoder needs, fed by the
//! authenticated plaintext str0m reports through [`str0m::FecInput`].
//!
//! [`crate::flexfec`] deliberately stays free of str0m types, so the wiring lives here.

use std::collections::{BTreeMap, VecDeque};

use str0m::FecInput;

use crate::flexfec::{FecStats, FlexFecDecoder, MediaPacketLookup, split_recovered};

// BufferBase starts with one video allocation before the first rate estimate.
const INITIAL_MEDIA_PACKETS: usize = 300;
// A Go RTP bucket slot includes the uint16 packet length.
const MAX_BUFFERED_RTP_BYTES: usize = 1500 - 2;

/// What a declared pair says about its protected stream, resolved from the offer's media section.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct FecFlowCfg {
    /// The repair SSRC, i.e. the decoder's `fecSSRC` (`decoder.go:119-131`).
    pub(crate) repair: u32,
    /// The protected media SSRC, i.e. the decoder's `protectedSSRC`.
    pub(crate) media: u32,
    /// Go: `fecPayloadType` (`buffer_base.go:359-365`). str0m applies this gate when it routes an
    /// arrival to the repair stream, mirroring `buffer_base.go:1162-1165`.
    pub(crate) payload_type: u8,
    /// Go: `fecMutableExtIDs` (`buffer_base.go:392-393`, accumulated over the negotiated
    /// extension map at `:368-395`).
    pub(crate) mutable_ext_ids: Vec<u8>,
}

/// The complete wire packets of the media stream, ordered by extended publisher sequence.
///
/// A sequence number is only readable once its packet has actually arrived, and an RTX-repaired
/// hole never enters the store at all — str0m reports media arrivals only, never the un-RTX'd
/// form. That is the same exclusion Go applies through `isRTXRepairedLocked`
/// (`buffer_base.go:1086-1101`, `:1968-1974`, marked at `:1949-1961` and gating the media feed at
/// `:826-833`), for the same reason: a retransmission carries the
/// RTX packet's header, which is not the header FlexFEC protected.
#[derive(Debug, Default)]
struct MediaStore {
    packets: BTreeMap<u64, Vec<u8>>,
    head: Option<u64>,
    capacity: usize,
    bucket_head: u64,
    // Start, end and cumulative number of excluded padding packets.
    padding: VecDeque<(u64, u64, u64)>,
    retired: Option<(u64, u64)>,
}

impl MediaStore {
    fn extend(&self, seq: u16) -> Option<u64> {
        let Some(head) = self.head else { return Some(u64::from(seq)) };
        head.checked_add_signed(i64::from(seq.wrapping_sub(head as u16) as i16))
    }

    fn ordinal(&self, sn: u64) -> Option<u64> {
        if self.retired.is_some_and(|(end, _)| sn <= end) {
            return None;
        }
        let skipped = match self.padding.iter().rev().find(|&&(start, _, _)| start <= sn) {
            Some(&(_, end, _)) if sn <= end => return None,
            Some(&(_, _, count)) => count,
            None => self.retired.map_or(0, |(_, count)| count),
        };
        sn.checked_sub(skipped)
    }

    fn insert(&mut self, seq: u16, wire: Vec<u8>) {
        self.observe(seq, Some(wire));
    }

    fn observe(&mut self, seq: u16, wire: Option<Vec<u8>>) {
        let Some(sn) = self.extend(seq) else { return };
        if self.head.is_none_or(|head| sn > head) {
            self.head = Some(sn);
            if wire.is_none() {
                // RangeMap holds 100 closed ranges plus the current open one.
                if let Some((_, end, count)) = self.padding.back_mut()
                    && *end + 1 == sn
                {
                    *end = sn;
                    *count += 1;
                } else {
                    let count = self.padding.back().map_or(1, |run| run.2 + 1);
                    self.padding.push_back((sn, sn, count));
                    if self.padding.len() > 100 {
                        let (_, end, count) = self.padding.pop_front().unwrap();
                        self.retired = Some((end, count));
                    }
                }
            }
        }
        // Oversized arrivals still advance publisher sequence tracking and
        // reach DecodeFEC, but never advance the bucket or count as padding.
        if let Some(raw) = wire
            && raw.len() <= MAX_BUFFERED_RTP_BYTES
            && let Some(index) = self.ordinal(sn)
        {
            self.bucket_head = self.bucket_head.max(index);
            self.packets.entry(sn).or_insert(raw);
        }
        self.prune();
    }

    fn observe_rtx(&mut self, seq: u16) {
        let Some(sn) = self.extend(seq) else { return };
        self.head = Some(self.head.map_or(sn, |head| head.max(sn)));
        if let Some(index) = self.ordinal(sn) {
            self.bucket_head = self.bucket_head.max(index);
        }
        self.prune();
    }

    fn prune(&mut self) {
        // Only inserted packets advance the bucket. A gap followed by padding
        // can leave the publisher head ahead of the last occupied slot.
        let capacity = self.capacity.max(INITIAL_MEDIA_PACKETS) as u64;
        let head = self.head.unwrap();
        while let Some((&old, _)) = self.packets.first_key_value() {
            if head - old < 0x8000
                && self.ordinal(old).is_some_and(|index| self.bucket_head - index < capacity)
            {
                break;
            }
            self.packets.pop_first();
        }
    }
}

impl MediaPacketLookup for MediaStore {
    fn lookup(&mut self, seq: u16, dst: &mut [u8]) -> Option<usize> {
        let raw = self.packets.get(&self.extend(seq)?)?;
        if raw.len() > dst.len() {
            return None;
        }
        let n = raw.len();
        dst[..n].copy_from_slice(raw);
        Some(n)
    }
}

/// One protected stream's decoder, its media store, and the counters Go reads off the pair.
pub(crate) struct FecFlow {
    cfg: FecFlowCfg,
    decoder: FlexFecDecoder,
    media: MediaStore,
}

impl FecFlow {
    /// Go: `NewDecoder` + `SetMutableExtensionIDs`, reached through
    /// `maybeCreateFECDecoderLocked` as soon as the pair is declared and the buffer knows its
    /// repair SSRC and payload type (`buffer_base.go:1053-1071`, and again from `Bind` at
    /// `buffer.go:456-457`).
    pub(crate) fn new(cfg: FecFlowCfg) -> Self {
        let decoder =
            FlexFecDecoder::new(cfg.repair, cfg.media, cfg.mutable_ext_ids.iter().copied());
        Self {
            cfg,
            decoder,
            media: MediaStore::default(),
        }
    }

    pub(crate) fn set_media_capacity(&mut self, capacity: usize) {
        self.media.capacity = capacity;
    }

    pub(crate) fn cfg(&self) -> &FecFlowCfg {
        &self.cfg
    }

    /// Accepted FEC reconstructions are exact media, unlike RTX. Keep them available
    /// for later repair groups without feeding the decoder or counting a new arrival
    /// (Go BufferBase.feedFECLocked and getFECMediaPacketLocked).
    pub(crate) fn retain_recovered(&mut self, wire: Vec<u8>) {
        let seq = u16::from_be_bytes([wire[2], wire[3]]);
        self.media.insert(seq, wire);
    }

    /// Feed one authenticated arrival to the decoder and return the wire bytes of every media
    /// packet it reconstructed, in the order Go would marshal them.
    ///
    /// Go wraps the same step in `feedFECLocked` (`buffer_base.go:1185-1222`): media arrivals go
    /// into the bucket *before* the decoder sees them (`:820-834`), because a media packet can
    /// complete a
    /// repair window that was retained earlier, and the counter deltas of exactly this feed are
    /// accumulated for `rtpStats.UpdateFEC` and `prometheus.RecordFECUpstream`.
    pub(crate) fn ingest(&mut self, input: &FecInput, totals: &mut FecStats) -> Vec<Vec<u8>> {
        if let FecInput::Rtx { seq, padding_only, .. } = input {
            // Go stores the rewritten RTP but excludes it from DecodeFEC and lookup.
            // In-order empty repairs remove a sequence from the bucket space.
            // Late ones fill a hole without shifting subsequent packets.
            if *padding_only {
                self.media.observe(*seq, None);
            } else {
                self.media.observe_rtx(*seq);
            }
            return Vec::new();
        }
        if let FecInput::Reset { .. } = input {
            // Go drops the decoder and runs creation again, which keeps the negotiated payload
            // type and mutable ids but discards every retained repair packet.
            let cfg = self.cfg.clone();
            let capacity = self.media.capacity;
            *self = Self::new(cfg);
            self.media.capacity = capacity;
            return Vec::new();
        }
        let wire = input.wire();
        let (header, payload) = match split_recovered(wire) {
            Ok(split) => split,
            // str0m only forwards packets whose own header parses, so this cannot happen for a
            // real arrival; a short buffer is not fed to the decoder, matching Go's
            // `rtp.Packet.Unmarshal` failure path.
            Err(_) => return Vec::new(),
        };
        // split_recovered preserves the full wire body. Pion excludes RTP
        // padding from Payload, while the XOR lookup needs the original bytes.
        let payload = if wire[0] & 0x20 != 0 {
            let Some(&pad) = payload.last() else {
                return Vec::new();
            };
            if pad == 0 || usize::from(pad) > payload.len() {
                return Vec::new();
            }
            &payload[..payload.len() - usize::from(pad)]
        } else {
            payload.as_slice()
        };
        // Buffer skips padding-only repair traffic before decoding. Primary
        // padding still advances the sequence mapping below.
        if matches!(input, FecInput::Repair { .. }) && wire[0] & 0x20 != 0 && payload.is_empty() {
            return Vec::new();
        }
        if matches!(input, FecInput::Media { .. }) {
            let seq = u16::from_be_bytes([wire[2], wire[3]]);
            // Late padding fills an existing hole without renumbering
            // packets already admitted after it.
            let late = self
                .media
                .head
                .is_some_and(|head| seq.wrapping_sub(head as u16) >= 0x8000);
            self.media
                .observe(seq, (late || !payload.is_empty()).then(|| wire.to_vec()));
        }
        let before = self.decoder.stats();
        let recovered = self.decoder.decode_fec(&header, payload, &mut self.media);
        let after = self.decoder.stats();
        totals.fec_packets_received += after.fec_packets_received - before.fec_packets_received;
        totals.fec_bytes_received += after.fec_bytes_received - before.fec_bytes_received;
        totals.fec_packets_discarded += after.fec_packets_discarded - before.fec_packets_discarded;
        totals.packets_recovered += after.packets_recovered - before.packets_recovered;
        recovered.iter().map(|r| r.wire()).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn media_packet(seq: u16, payload: &[u8]) -> Vec<u8> {
        let mut raw = vec![
            0x80,
            0x60,
            (seq >> 8) as u8,
            seq as u8,
            0,
            0,
            0,
            1,
            0,
            0,
            0,
            99,
        ];
        raw.extend_from_slice(payload);
        raw
    }

    fn flow() -> FecFlow {
        FecFlow::new(FecFlowCfg {
            repair: 1000,
            media: 99,
            payload_type: 119,
            mutable_ext_ids: vec![3],
        })
    }

    #[test]
    fn sparse_sequence_window_expires_across_wrap_and_accepts_late_holes() {
        let mut store = MediaStore::default();
        let first = 65530u16;
        let head = first.wrapping_add(INITIAL_MEDIA_PACKETS as u16);
        store.insert(first, media_packet(first, b"old"));
        store.insert(head, media_packet(head, b"new"));
        assert!(store.lookup(first, &mut [0; 1500]).is_none());
        store.insert(first, media_packet(first, b"late"));
        assert!(store.lookup(first, &mut [0; 1500]).is_none());
        store.insert(first + 1, media_packet(first + 1, b"hole"));
        assert!(store.lookup(first + 1, &mut [0; 1500]).is_some());
        store.insert(head + 1, media_packet(head + 1, b"next"));
        assert!(store.lookup(first + 1, &mut [0; 1500]).is_none());
    }

    #[test]
    fn media_store_keeps_the_first_copy_of_a_sequence_number() {
        let mut store = MediaStore::default();
        for seq in 0..(INITIAL_MEDIA_PACKETS as u16 + 5) {
            store.insert(seq, media_packet(seq, b"x"));
        }
        assert_eq!(
            store.packets.len(),
            INITIAL_MEDIA_PACKETS,
            "the store grew past the bucket-equivalent bound"
        );
        assert!(
            store.lookup(4, &mut [0u8; 1500]).is_none(),
            "the oldest arrival survived"
        );
        assert!(
            store
                .lookup(INITIAL_MEDIA_PACKETS as u16 + 4, &mut [0u8; 1500])
                .is_some(),
            "the newest arrival is missing"
        );
        let before = store.packets.len();
        store.insert(9, media_packet(9, b"y"));
        assert_eq!(
            store.packets.len(),
            before,
            "a re-fed sequence number was counted twice"
        );
        assert_eq!(store.packets.get(&9), Some(&media_packet(9, b"x")));
    }

    #[test]
    fn reset_rebuilds_the_flow_without_dropping_its_config() {
        let cfg = FecFlowCfg {
            repair: 1000,
            media: 99,
            payload_type: 119,
            mutable_ext_ids: vec![3],
        };
        let mut f = FecFlow::new(cfg.clone());
        let mut totals = FecStats::default();
        // A repair packet is retained by the decoder; the reset must forget it and keep the pair.
        let raw = {
            let mut r = vec![
                0x80, 0x77, 0x00, 0x01, 0, 0, 0, 1, 0, 0, 3, 232, 0x00, 0x01, 0x00, 0x00, 0x00,
                0x00, 0x80, 0x00,
            ];
            r.extend_from_slice(&[0u8; 8]);
            r
        };
        f.ingest(
            &FecInput::Repair {
                ssrc: 99u32.into(),
                wire: raw,
            },
            &mut totals,
        );
        assert_eq!(totals.fec_packets_received, 1);
        f.ingest(&FecInput::Reset { ssrc: 99u32.into() }, &mut totals);
        assert_eq!(f.cfg(), &cfg, "the pair config changed on reset");
        assert_eq!(
            f.decoder.stats(),
            FecStats::default(),
            "retained repair state survived the source restart"
        );
        assert_eq!(totals.fec_packets_received, 1, "a reset moved the counters");
    }

    #[test]
    fn recovery_uses_the_publisher_bucket_and_bounded_padding_map() {
        for capacity in [300, 600] {
            let mut f = flow();
            f.set_media_capacity(capacity);
            let store = &mut f.media;
            let mut dst = [0; 1500];
            store.insert(100, media_packet(100, b"first"));
            store.insert(400, media_packet(400, b"next"));
            assert_eq!(store.lookup(100, &mut dst).is_some(), capacity == 600);
            store.capacity = 600;
            assert_eq!(store.lookup(100, &mut dst).is_some(), capacity == 600);
            store.insert(100, media_packet(100, b"late"));
            assert!(store.lookup(100, &mut dst).is_some());
            for seq in (401..601).step_by(2) {
                store.observe(seq, None);
                store.insert(seq + 1, media_packet(seq + 1, b"x"));
            }
            assert!(store.lookup(400, &mut dst).is_some());
            store.observe(601, None);
            store.insert(400, media_packet(400, b"expired"));
            assert!(store.lookup(400, &mut dst).is_none());
            assert!(store.lookup(402, &mut dst).is_some());
        }
    }

    #[test]
    fn rtx_moves_the_bucket_without_supplying_xor_input() {
        let mut f = flow();
        let mut totals = FecStats::default();
        f.media.insert(100, media_packet(100, b"first"));
        for seq in [399, 400] {
            let input = FecInput::Rtx { ssrc: 99u32.into(), seq, padding_only: false };
            assert!(f.ingest(&input, &mut totals).is_empty());
            let mut dst = [0; 1500];
            assert_eq!(f.media.lookup(100, &mut dst).is_some(), seq == 399);
            assert!(f.media.lookup(seq, &mut dst).is_none());
        }
    }

    #[test]
    fn empty_rtx_only_shifts_the_bucket_when_in_order() {
        let mut f = flow();
        let mut totals = FecStats::default();
        f.media.insert(100, media_packet(100, b"first"));
        let empty = |seq| FecInput::Rtx {
            ssrc: 99u32.into(),
            seq,
            padding_only: true,
        };
        f.ingest(&empty(101), &mut totals);
        f.media.insert(400, media_packet(400, b"next"));
        assert_eq!(f.media.bucket_head, 399);
        assert!(f.media.packets.contains_key(&100));
        f.ingest(&empty(399), &mut totals);
        f.media.insert(401, media_packet(401, b"last"));
        assert_eq!(f.media.bucket_head, 400);
        assert!(!f.media.packets.contains_key(&100));
    }

    #[test]
    fn oversized_media_advances_publisher_without_evicting_fec_history() {
        let mut f = flow();
        let mut totals = FecStats::default();
        for (seq, len) in [(100, 1498), (400, 1499), (401, 1500)] {
            f.ingest(
                &FecInput::Media {
                    ssrc: 99u32.into(),
                    wire: media_packet(seq, &vec![1; len - 12]),
                },
                &mut totals,
            );
        }
        let mut dst = [0; 1500];
        assert_eq!(f.media.head, Some(401));
        assert_eq!(f.media.lookup(100, &mut dst), Some(1498));
        assert_eq!(f.media.lookup(400, &mut dst), None);
        assert_eq!(f.media.lookup(401, &mut dst), None);
        assert_eq!(f.media.ordinal(401), Some(401));
        f.media.insert(402, media_packet(402, b"next"));
        assert_eq!(f.media.lookup(100, &mut dst), None);
    }

    #[test]
    fn primary_padding_does_not_displace_media_or_hide_a_late_hole() {
        let mut f = flow();
        let mut totals = FecStats::default();
        let mut send = |seq, pad| {
            let mut wire = media_packet(seq, &[1]);
            if pad {
                wire[0] |= 0x20;
            }
            f.ingest(
                &FecInput::Media {
                    ssrc: 99u32.into(),
                    wire,
                },
                &mut totals,
            );
        };
        send(40, false);
        for seq in 42..550 {
            send(seq, true);
        }
        send(550, false);
        send(41, false);
        send(552, false);
        send(551, true);
        assert!(f.media.packets.contains_key(&551));
        assert!(f.media.packets.contains_key(&40));
        assert!(f.media.packets.contains_key(&41));
        assert_eq!(f.media.packets.len(), 5);
    }

    #[test]
    fn repair_payload_accounting_excludes_padding_and_rejects_invalid_lengths() {
        let mut f = flow();
        let mut totals = FecStats::default();
        for pad in [3, 0, 19, 20] {
            let mut wire = media_packet(12, &[0; 19]);
            wire[0] |= 0x20;
            wire[1] = 119;
            wire[8..12].copy_from_slice(&1000u32.to_be_bytes());
            *wire.last_mut().unwrap() = pad;
            f.ingest(
                &FecInput::Repair {
                    ssrc: 99u32.into(),
                    wire,
                },
                &mut totals,
            );
        }
        assert_eq!(totals.fec_packets_received, 1);
        assert_eq!(totals.fec_bytes_received, 16);
    }

    #[test]
    fn an_unparsable_buffer_is_not_fed_and_moves_nothing() {
        let mut f = flow();
        let mut totals = FecStats::default();
        let out = f.ingest(
            &FecInput::Media {
                ssrc: 99u32.into(),
                wire: vec![0x80, 0x60],
            },
            &mut totals,
        );
        assert!(out.is_empty());
        assert_eq!(totals, FecStats::default());
    }
}
