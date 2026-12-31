// Copyright 2026 livekit-rs contributors. Apache-2.0.

//! LiveKit upstream FlexFEC-03 repair-stream seam.
//!
//! LiveKit Server v1.14.1 pairs a repair stream with the media stream it protects
//! (`pkg/rtc/transport.go:3716-3745` -> `BufferFactory.SetFECPair`, applied in
//! `pkg/sfu/buffer/factory.go:165-180`). In pion the repair stream is a real buffer that
//! receives SRTP and transport-wide feedback but is never bound to a track
//! (`pkg/sfu/buffer/buffer.go:441-465`), and every packet on it is redirected into the
//! primary buffer's decoder (`pkg/sfu/buffer/buffer.go:210-221`).
//!
//! str0m has no such stream: an inbound RTP packet whose SSRC is neither a main nor an RTX
//! SSRC of a negotiated m-line is dropped before SRTP is consulted
//! (`Session::mid_and_ssrc_for_header`). The decoder itself therefore lives above this crate,
//! in the media engine, which needs three things from the SRTP boundary:
//!
//! 1. the declared pairs, including the repair payload type that Go gates on
//!    (`pkg/sfu/buffer/buffer_base.go:1162-1166`);
//! 2. the *authenticated plaintext* of repair packets and of the protected media packets,
//!    since FlexFEC XORs wire bytes from the fixed 12-byte RTP header boundary
//!    (`pkg/sfu/flexfec/decoder.go:447-461`);
//! 3. an entry point for recovered media packets that rejoins the normal receive pipeline
//!    without pretending the datagram was received on the wire.
//!
//! This module holds (1) and the queue for (2). Recovered packets are committed by
//! `Session::inject_fec_recovered`.

use std::collections::{HashMap, HashSet, VecDeque};

use crate::media::Mid;
use crate::rtp_::{Pt, Ssrc};

/// A declared FlexFEC-03 repair flow: `repair ssrc -> protected media ssrc` plus the payload
/// type the publisher sends the repairs with. Mirrors the pair `BufferFactory.SetFECPair`
/// records (`pkg/sfu/buffer/factory.go:243-256`) and the payload type the buffer resolves from
/// the negotiated codec list (`pkg/sfu/buffer/buffer_base.go:360-365`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FecPair {
    /// The SSRC the publisher sends FlexFEC-03 repair packets on.
    pub repair: Ssrc,
    /// The media SSRC those repairs protect.
    pub media: Ssrc,
    /// The negotiated flexfec-03 payload type, which Go requires on every repair packet.
    pub payload_type: Pt,
}

/// One authenticated packet, or a restart, that the FlexFEC state machine above the agent
/// must see. `wire` is the full plaintext RTP packet: fixed header, CSRC list, extension block
/// and payload including padding, exactly the bytes the publisher's encoder protected.
#[derive(Debug, Clone)]
pub enum FecInput {
    /// Arrived on the declared repair stream and matched its payload type.
    Repair {
        /// The protected media SSRC this repair stream belongs to.
        ssrc: Ssrc,
        /// Plaintext bytes of the repair packet.
        wire: Vec<u8>,
    },
    /// Arrived on a protected media stream. Go feeds media arrivals to the decoder too,
    /// because a media packet can complete a repair window retained earlier
    /// (`pkg/sfu/buffer/buffer_base.go:826-834`). RTX-repaired sequence numbers are excluded
    /// there, and they are excluded here by never being labelled `Media`.
    Media {
        /// The protected media SSRC.
        ssrc: Ssrc,
        /// Plaintext bytes of the media packet, including padding.
        wire: Vec<u8>,
    },
    /// A retransmission updates sequence mapping without supplying XOR bytes.
    Rtx {
        /// Protected media stream.
        ssrc: Ssrc,
        /// Original sequence number, not the outer RTX counter.
        seq: u16,
        /// The repaired packet carries only an original sequence number.
        padding_only: bool,
    },
    /// The protected source restarted, so repair packets retained against the previous
    /// sequence space must be dropped (`recreateFECDecoderLocked`,
    /// `pkg/sfu/buffer/buffer_base.go:1077-1085`).
    Reset {
        /// The media SSRC whose sequence space was left.
        ssrc: Ssrc,
    },
}

impl FecInput {
    /// The protected media SSRC this input concerns.
    pub fn ssrc(&self) -> Ssrc {
        match self {
            FecInput::Repair { ssrc, .. }
            | FecInput::Media { ssrc, .. }
            | FecInput::Rtx { ssrc, .. }
            | FecInput::Reset { ssrc } => *ssrc,
        }
    }

    /// The authenticated plaintext for a `Repair`/`Media` input. A `Reset` or `Rtx` carries no packet.
    pub fn wire(&self) -> &[u8] {
        match self {
            FecInput::Repair { wire, .. } | FecInput::Media { wire, .. } => wire,
            FecInput::Rtx { .. } | FecInput::Reset { .. } => &[],
        }
    }
}

#[derive(Debug, Default)]
pub struct FecIngress {
    pairs: HashMap<Ssrc, FecPair>,
    protected: HashSet<Ssrc>,
    pub(crate) negotiated_mids: Option<HashSet<Mid>>,
    inputs: VecDeque<(FecInput, Option<usize>)>,
}

impl FecIngress {
    /// Declare (or re-declare) a repair flow. Re-declaring the same repair SSRC replaces the
    /// pair, matching `fecPair[fec] = base` in Go (`pkg/sfu/buffer/factory.go:243-248`).
    pub fn declare(&mut self, pair: FecPair) {
        if self.pairs.get(&pair.repair) == Some(&pair) {
            return;
        }
        // A changed payload type also starts a new decoder window. Retire
        // queued inputs before the same SSRC can be routed to its replacement.
        self.remove(pair.repair);
        self.protected.insert(pair.media);
        self.pairs.insert(pair.repair, pair);
    }

    pub(crate) fn remove(&mut self, repair: Ssrc) {
        let Some(old) = self.pairs.remove(&repair) else {
            return;
        };
        if self.pairs.values().any(|other| other.media == old.media) {
            // Other repair streams still use this media and its reset markers.
            // Repair inputs are keyed by media, so check the RTP sender too.
            self.inputs.retain(|(input, _)| !matches!(input,
                FecInput::Repair { ssrc, wire }
                    if *ssrc == old.media && crate::fec_egress::wire_ssrc(wire) == Some(repair)
            ));
        } else {
            self.protected.remove(&old.media);
            self.inputs.retain(|(input, _)| input.ssrc() != old.media);
        }
    }

    /// The pair whose repair SSRC is `ssrc`, provided the packet carries the declared repair
    /// payload type. Go rejects a different payload type on the paired stream and leaves the
    /// packet unhandled (`pkg/sfu/buffer/buffer_base.go:1162-1166`).
    pub fn repair_pair(&self, ssrc: Ssrc, payload_type: Pt) -> Option<&FecPair> {
        self.pairs
            .get(&ssrc)
            .filter(|p| p.payload_type == payload_type)
    }

    /// Whether `ssrc` is a media stream protected by a declared repair stream.
    pub fn protects(&self, ssrc: Ssrc) -> bool {
        self.protected.contains(&ssrc)
    }

    // BufferBase binds the FlexFEC codec to the primary receiver. A repair
    // pair can survive a renegotiation that drops the codec on that MID.
    pub(crate) fn accepts_mid(&self, mid: Option<Mid>) -> bool {
        self.negotiated_mids.as_ref().is_none_or(|mids| {
            mid.is_some_and(|mid| mids.contains(&mid))
        })
    }

    /// The media stream a repair stream protects.
    pub fn media_of(&self, repair: Ssrc) -> Option<Ssrc> {
        self.pairs.get(&repair).map(|p| p.media)
    }

    /// Discard queued packets from the old receiver before resetting the
    /// decoder. The negotiated mapping can survive an SSRC restart.
    pub(crate) fn retire_receiver(&mut self, ssrc: Ssrc) {
        if self.protects(ssrc) {
            self.inputs.retain(|(input, _)| input.ssrc() != ssrc);
            self.push(FecInput::Reset { ssrc });
        }
    }

    pub fn push(&mut self, input: FecInput) {
        self.inputs.push_back((input, None));
    }

    pub(crate) fn push_rtx(&mut self, ssrc: Ssrc, seq: u16, padding_only: bool, capacity: usize) {
        self.inputs.push_back((FecInput::Rtx { ssrc, seq, padding_only }, Some(capacity)));
    }

    pub(crate) fn push_media(&mut self, ssrc: Ssrc, wire: Vec<u8>, capacity: usize) {
        self.inputs.push_back((FecInput::Media { ssrc, wire }, Some(capacity)));
    }

    /// Drain everything collected since the last call. The engine owns the decoder, so the
    /// queue only has to survive one input/poll cycle.
    pub fn take(&mut self) -> Vec<FecInput> {
        self.inputs.drain(..).map(|(input, _)| input).collect()
    }

    pub(crate) fn take_with_capacity(&mut self) -> Vec<(FecInput, Option<usize>)> {
        self.inputs.drain(..).collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(repair: u32, media: u32, pt: u8) -> FecPair {
        FecPair {
            repair: Ssrc::from(repair),
            media: Ssrc::from(media),
            payload_type: Pt::from(pt),
        }
    }

    #[test]
    fn moving_one_repair_keeps_the_other_media_feed_until_the_last_pair_moves() {
        let mut f = FecIngress::default();
        f.declare(pair(200, 100, 119));
        f.declare(pair(201, 100, 119));
        f.declare(pair(200, 101, 119));
        assert!(f.protects(100u32.into()));
        assert_eq!(f.media_of(201u32.into()), Some(100u32.into()));
        f.declare(pair(201, 101, 119));
        assert!(!f.protects(100u32.into()));
        assert!(f.protects(101u32.into()));
    }

    /// A repair SSRC re-declared onto another media stream is the last declaration in Go
    /// (`fecPair[fec] = base`, `pkg/sfu/buffer/factory.go:243-248`), and the stream it used to
    /// protect stops being fed: Go routes the repair buffer to one primary, so the old buffer's
    /// decoder never sees another packet.
    #[test]
    fn redeclaring_a_repair_ssrc_moves_the_protection_and_latches_the_pair() {
        let mut f = FecIngress::default();
        f.declare(pair(200, 100, 119));
        f.declare(pair(200, 101, 53));
        assert_eq!(f.media_of(Ssrc::from(200u32)), Some(Ssrc::from(101u32)));
        assert!(!f.protects(Ssrc::from(100u32)), "the old stream survived");
        assert!(f.protects(Ssrc::from(101u32)));
        assert_eq!(
            f.repair_pair(Ssrc::from(200u32), Pt::from(119u8)),
            None,
            "the superseded payload type must not admit the repair"
        );
        assert!(f.take().is_empty());
    }

    /// Go rejects a repair packet whose type differs from the negotiated one and leaves it
    /// unhandled (`pkg/sfu/buffer/buffer_base.go:1162-1165`).
    #[test]
    fn only_the_negotiated_repair_payload_type_is_admitted() {
        let mut f = FecIngress::default();
        f.declare(pair(200, 100, 119));
        assert_eq!(
            f.repair_pair(Ssrc::from(200u32), Pt::from(119u8)),
            Some(&pair(200, 100, 119))
        );
        assert_eq!(f.repair_pair(Ssrc::from(200u32), Pt::from(120u8)), None);
        assert_eq!(f.repair_pair(Ssrc::from(100u32), Pt::from(119u8)), None);
    }

    #[test]
    fn inputs_are_handed_out_in_arrival_order_and_drained_once() {
        let mut f = FecIngress::default();
        f.declare(pair(200, 100, 119));
        f.push(FecInput::Media {
            ssrc: Ssrc::from(100u32),
            wire: vec![0x80, 0x60, 0, 1],
        });
        f.push(FecInput::Repair {
            ssrc: Ssrc::from(100u32),
            wire: vec![0x80, 0x77, 0, 2],
        });
        let drained = f.take();
        assert_eq!(drained.len(), 2);
        assert_eq!(drained[0].ssrc(), Ssrc::from(100u32));
        assert_eq!(drained[0].wire(), &[0x80, 0x60, 0, 1]);
        assert_eq!(drained[1].wire(), &[0x80, 0x77, 0, 2]);
        assert!(f.take().is_empty(), "a drained input was handed out twice");
        assert!(
            FecInput::Reset {
                ssrc: Ssrc::from(100u32)
            }
            .wire()
            .is_empty()
        );
    }
}
