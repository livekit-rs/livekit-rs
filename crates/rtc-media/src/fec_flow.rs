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

use std::collections::{HashMap, VecDeque};

use str0m::FecInput;

use crate::flexfec::{FecStats, FlexFecDecoder, MediaPacketLookup, split_recovered};

/// Media packets retained per protected stream for the recovery XOR. Go's bucket capacity is the
/// configured `PacketBufferSize`, which defaults to 500 for video
/// (`pkg/rtc/config.go:83-89` -> `Receiver.PacketBufferSizeVideo` -> `room.go:300` ->
/// `buffer.NewBuffer`). The decoder itself never looks further back than its retained repair
/// windows (100 packets, `decoder.go:60`), so this bound is never the limiting factor.
const MAX_TRACKED_MEDIA_PACKETS: usize = 500;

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

/// The complete wire packets of the media stream, in arrival order, oldest dropped first.
///
/// A sequence number is only readable once its packet has actually arrived, and an RTX-repaired
/// hole never enters the store at all — str0m reports media arrivals only, never the un-RTX'd
/// form. That is the same exclusion Go applies through `isRTXRepairedLocked`
/// (`buffer_base.go:1086-1101`, `:1968-1974`, marked at `:1949-1961` and gating the media feed at
/// `:826-833`), for the same reason: a retransmission carries the
/// RTX packet's header, which is not the header FlexFEC protected.
#[derive(Debug, Default)]
struct MediaStore {
    packets: HashMap<u16, Vec<u8>>,
    head: Option<u16>,
    // Publisher sequence numbers in bucket order, including unfilled holes.
    slots: VecDeque<u16>,
}

impl MediaStore {
    fn insert(&mut self, seq: u16, wire: Vec<u8>) {
        self.observe(seq, Some(wire));
    }

    fn observe(&mut self, seq: u16, wire: Option<Vec<u8>>) {
        const WINDOW: u16 = MAX_TRACKED_MEDIA_PACKETS as u16;
        let advance = self.head.map_or(WINDOW, |head| seq.wrapping_sub(head));
        if advance == 0 || advance >= 0x8000 {
            // A late fill must belong to a slot that has not expired or
            // been excluded as in-order padding.
            if let Some(raw) = wire
                && self.slots.contains(&seq)
            {
                self.packets.entry(seq).or_insert(raw);
            }
            return;
        }
        self.head = Some(seq);
        // Keep the raw sequence space for FlexFEC masks, but skip in-order
        // padding just like BufferBase.snRangeMap. Missing packets still count.
        let skip = u16::from(wire.is_none());
        for offset in (skip..advance.min(WINDOW + skip)).rev() {
            if self.slots.len() == MAX_TRACKED_MEDIA_PACKETS
                && let Some(old) = self.slots.pop_front()
            {
                self.packets.remove(&old);
            }
            self.slots.push_back(seq.wrapping_sub(offset));
        }
        // A long padding burst can advance the publisher past half a cycle
        // without advancing the bucket. Never alias a previous cycle.
        while self
            .slots
            .front()
            .is_some_and(|old| seq.wrapping_sub(*old) >= 0x8000)
        {
            if let Some(old) = self.slots.pop_front() {
                self.packets.remove(&old);
            }
        }
        if let Some(raw) = wire {
            self.packets.insert(seq, raw);
        }
    }
}

impl MediaPacketLookup for MediaStore {
    fn lookup(&mut self, seq: u16, dst: &mut [u8]) -> Option<usize> {
        let raw = self.packets.get(&seq)?;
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
        if let FecInput::Reset { .. } = input {
            // Go drops the decoder and runs creation again, which keeps the negotiated payload
            // type and mutable ids but discards every retained repair packet.
            let cfg = self.cfg.clone();
            *self = Self::new(cfg);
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
                .is_some_and(|head| seq.wrapping_sub(head) >= 0x8000);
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
        let head = first.wrapping_add(MAX_TRACKED_MEDIA_PACKETS as u16);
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
        for seq in 0..(MAX_TRACKED_MEDIA_PACKETS as u16 + 5) {
            store.insert(seq, media_packet(seq, b"x"));
        }
        assert_eq!(
            store.packets.len(),
            MAX_TRACKED_MEDIA_PACKETS,
            "the store grew past the bucket-equivalent bound"
        );
        assert!(
            store.lookup(4, &mut [0u8; 1500]).is_none(),
            "the oldest arrival survived"
        );
        assert!(
            store
                .lookup(MAX_TRACKED_MEDIA_PACKETS as u16 + 4, &mut [0u8; 1500])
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
