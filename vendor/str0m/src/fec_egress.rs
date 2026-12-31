// Copyright 2026 livekit-rs contributors. Apache-2.0.

//! LiveKit downstream FlexFEC-03 repair-stream egress seam.
//!
//! LiveKit Server v1.14.1 protects every primary media packet it hands to the wire: the pacer
//! writes the media packet, then asks the track's FlexFEC encoder for the repair packets of the
//! block that just completed and sends them on the paired repair SSRC through the *same* writer
//! (`pkg/sfu/pacer/base.go:84-136`). Before encoding it zeroes abs-send-time and the transport-wide
//! sequence number of the media header, because libwebrtc generates FEC before the sender fills
//! those in, and it re-adds both extension entries to each repair packet so the header lengths of
//! a block agree (`base.go:92-124`).
//!
//! str0m has no outbound seam for a second SSRC on an existing m-line: `Session::poll_packet_on`
//! only ever writes packets that a negotiated send stream produced, and the SRTP context is keyed
//! by the caller's extended sequence number rather than by SSRC. The encoder itself therefore lives
//! above this crate, in the media engine, which needs three things from the send path:
//!
//! 1. the declared pairs, so only a protected stream's primary media is offered to the encoder;
//! 2. the *cleartext wire* of each outbound primary media packet in send order, since FlexFEC
//!    XORs bytes from the fixed 12-byte RTP header boundary and must see the packet as written;
//! 3. an entry point for complete repair packets that are protected with the repair stream's own
//!    sequence space, get a real transport-wide sequence number like any other sender-side packet,
//!    and leave as their own datagrams.
//!
//! A repair packet is built by the engine, so this module does not invent header bytes: it only
//! stamps the transport-wide value into the extension entry the engine reserved, which is what the
//! send-side interceptor does for media in Go.

use std::collections::{HashMap, HashSet, VecDeque};
use std::time::Instant;

use crate::rtp_::{Mid, MidRid, Pt, Ssrc};

/// A declared downlink FlexFEC-03 flow: the media stream the engine sends, the repair stream its
/// encoder writes on, and the negotiated extension id the sender stamps repairs with. Mirrors the
/// pair the transport registers for a buffer (`pkg/rtc/transport.go:3716-3745` ->
/// `BufferFactory.SetFECPair`) together with the per-packet extension ids the pacer reads from the
/// sender config (`pkg/sfu/pacer/base.go:96-124`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FecSendPair {
    /// The media SSRC whose outbound packets are protected.
    pub media: Ssrc,
    /// The SSRC the repair packets are sent on.
    pub repair: Ssrc,
    /// The negotiated flexfec-03 payload type carried by the repair packets.
    pub payload_type: Pt,
    /// The negotiated transport-wide-cc extension id on the media m-line, or 0 when the sender
    /// does not use transport-wide congestion control there. Go uses 0 the same way: an
    /// un-negotiated extension is not written into the packet at all.
    pub twcc_ext_id: u8,
}

/// One outbound primary media packet that the sender-side encoder must protect. `wire` is the
/// cleartext RTP packet exactly as it went out: fixed header, CSRC list, extension block and
/// payload. A padding packet and a retransmission are never offered, matching the `!p.IsRTX`
/// condition in `pkg/sfu/pacer/base.go:92`.
#[derive(Debug, Clone)]
pub struct FecSendSample {
    /// Key-frame hint carried locally with the outgoing packet.
    pub key_frame: bool,
    /// The protected media SSRC.
    pub ssrc: Ssrc,
    /// RTP sequence number assigned by the sender.
    pub seq: u16,
    /// Cleartext bytes of the media packet.
    pub wire: Vec<u8>,
}

impl FecSendSample {
    /// The RTP payload of the sample, i.e. the bytes after the header.
    pub fn payload(&self) -> &[u8] {
        let hlen = header_len(&self.wire).unwrap_or(self.wire.len());
        self.wire.get(hlen..).unwrap_or(&[])
    }
}

/// Repairs emitted for a primary sender during one pacer batch.
#[derive(Debug)]
pub struct FecRepairSent {
    /// Protected primary SSRC.
    pub media: Ssrc,
    /// Number of emitted repairs.
    pub packets: usize,
    /// Payload bytes excluding RTP headers.
    pub payload_bytes: usize,
    /// Complete RTP bytes before SRTP protection.
    pub rtp_bytes: usize,
}

#[derive(Debug, Default)]
pub struct FecEgress {
    pairs: HashMap<Ssrc, FecSendPair>,
    samples: VecDeque<FecSendSample>,
    repairs: VecDeque<Vec<u8>>,
    pub(crate) sent: Vec<FecRepairSent>,
    pub(crate) pending_write: Option<(Instant, MidRid, usize, FecRepairSent)>,
    /// Repair SSRC -> (last short sequence number, rolled-over count), which is the per-SSRC
    /// extended sequence number space a pion writer keeps for the stream that sends the repairs.
    seq_state: HashMap<Ssrc, (u16, u64)>,
    /// Media SSRC -> the send queue its last protected packet was written from.
    routes: HashMap<Ssrc, MidRid>,
    /// Media SSRCs whose reception-report counters the engine wants even while no repair pair is
    /// declared, i.e. the streams that have a FlexFEC send flow that is merely not protecting yet.
    report_interest: HashSet<Ssrc>,
}

impl FecEgress {
    /// Declare (or re-declare) the repair flow for a media stream. Re-declaring the same media
    /// SSRC replaces the pair, so a rebinding moves the repair stream the way Go replaces the
    /// encoder when a downtrack rebinds (`pkg/sfu/downtrack.go:2559-2603`).
    pub fn declare(&mut self, pair: FecSendPair) {
        // Queued bytes already carry the encoder's PT and timing extension
        // layout. A retained SSRC alone cannot make that layout reusable.
        if self.pair_for(pair.media).is_some_and(|old| *old != pair) {
            self.clear(pair.media);
        }
        // A repair SSRC has a single pacer route. Retire the previous
        // owner before installing a new one, preserving the rollover index.
        if let Some(previous) = self.pair_by_repair(pair.repair)
            && previous.media != pair.media
        {
            self.clear(previous.media);
        }
        self.pairs.insert(pair.media, pair);
    }

    /// The pair declared for `media`, if any.
    pub(crate) fn pair_for(&self, media: Ssrc) -> Option<&FecSendPair> {
        self.pairs.get(&media)
    }

    /// Stop protecting a media stream and discard everything still queued for it: a peer that
    /// rebinded or closed the downtrack cannot recover from a repair whose media it no longer has.
    /// Go replaces the encoder when a downtrack rebinds (`pkg/sfu/downtrack.go:2559-2603`).
    pub fn clear(&mut self, media: Ssrc) {
        let Some(pair) = self.pairs.remove(&media) else {
            return;
        };
        // Pion tracks rollover per SSRC for the SRTP session. The encoder resumes
        // its sequence after a pause, so the index must survive a rebind as well.
        self.routes.remove(&media);
        self.samples.retain(|s| s.ssrc != media);
        self.repairs.retain(|w| wire_ssrc(w) != Some(pair.repair));
    }

    /// Whether outbound packets on `ssrc` have to be offered to an encoder.
    pub fn protects(&self, ssrc: Ssrc) -> bool {
        self.pairs.contains_key(&ssrc)
    }

    /// Queue one outbound primary media packet for the engine, remembering which send queue it came
    /// out of so the repairs that follow are charged to the same pacer budget.
    pub fn push_media(&mut self, sample: FecSendSample, route: MidRid) {
        self.routes.insert(sample.ssrc, route);
        self.samples.push_back(sample);
    }

    /// The send queue the last protected media packet on `media` came from.
    pub(crate) fn route_for(&self, media: Ssrc) -> Option<MidRid> {
        self.routes.get(&media).copied()
    }

    /// The pair whose repair stream is `repair`.
    pub fn pair_by_repair(&self, repair: Ssrc) -> Option<&FecSendPair> {
        self.pairs.values().find(|p| p.repair == repair)
    }

    /// Hand out every media sample since the last call, in send order. The engine encodes them and
    /// returns the repairs before the next drain, so the repair queue is bounded by one polling
    /// round rather than by the whole media queue.
    pub fn take(&mut self) -> Vec<FecSendSample> {
        self.samples.drain(..).collect()
    }

    /// Queue repair packets, each a complete cleartext RTP packet, for the next polls.
    pub fn push_repairs(&mut self, repairs: Vec<Vec<u8>>) {
        // An encoder can return its batch after the binding changed.
        for wire in repairs {
            let Some(offset) = header_len(&wire) else { continue };
            let payload = &wire[offset..];
            // FlexFEC-03 stores the protected SSRC after the recovery
            // fields and SSRC count. An old encoder can share both PT
            // and repair SSRC with the new binding.
            if payload.len() < 20 || payload[8] != 1 {
                continue;
            }
            let media = u32::from_be_bytes([payload[12], payload[13], payload[14], payload[15]]);
            if let Some(pair) = self.pair_for(media.into())
                && wire[8..12] == pair.repair.to_be_bytes()
                && *pair.payload_type == (wire[1] & 0x7f)
            {
                self.repairs.push_back(wire);
            }
        }
    }

    /// Whether a repair packet is waiting to be written.
    pub fn has_repair(&self) -> bool {
        !self.repairs.is_empty()
    }

    /// Ask for the reception-report counters of `media` (or stop asking). Go's `DownTrack` owns
    /// `fecLoss` for as long as the track lives and feeds it from every report of the media SSRC
    /// whether or not protection is currently on (`pkg/sfu/downtrack.go:2203`,
    /// `pkg/sfu/flexfec/encoder.go:78-81`), so a flow that exists but is not protecting still
    /// has a loss history to resume from.
    pub fn watch_reports(&mut self, media: Ssrc, on: bool) {
        if on {
            self.report_interest.insert(media);
        } else {
            self.report_interest.remove(&media);
        }
    }

    /// Whether any report counter has a consumer.
    pub(crate) fn has_report_consumer(&self) -> bool {
        !self.pairs.is_empty() || !self.report_interest.is_empty()
    }

    /// Whether the counters of a report block on `ssrc` should be collected: the block either
    /// belongs to a protected stream or to one the engine watches.
    pub(crate) fn wants_reports(&self, ssrc: Ssrc) -> bool {
        self.pairs.contains_key(&ssrc) || self.report_interest.contains(&ssrc)
    }

    /// Pop the next repair packet wire.
    pub fn pop_repair(&mut self) -> Option<Vec<u8>> {
        self.repairs.pop_front()
    }

    /// The SRTP index (pion's extended sequence number) for `seq` on the repair stream `ssrc`,
    /// rolling the over-count forward on a 16-bit wrap. The encoder numbers the repair stream
    /// itself from its own seed, so the stream's index space starts at the first packet seen.
    pub fn ext_seq_for(&mut self, ssrc: Ssrc, seq: u16) -> u64 {
        let (last, roc) = self.seq_state.entry(ssrc).or_insert((seq, 0));
        if seq < *last {
            *roc += 1;
        }
        *last = seq;
        *roc * 65_536 + u64::from(seq)
    }
}

/// One reception report block of a protected sender, with the cumulative counters an adaptive
/// protection algorithm reads. Go feeds *every* block of a report to the aggregator
/// (`pkg/sfu/downtrack.go:2193-2205`), not the per-SSRC maximum that the loss telemetry collapses,
/// so this is a separate observation from `ReceiverReportLoss`.
#[derive(Debug, Clone, Copy)]
pub struct ReceiverReportCounters {
    /// The negotiated media section of the sender.
    pub mid: Mid,
    /// The protected media SSRC the block refers to (never an RTX stream).
    pub ssrc: Ssrc,
    /// pion `ReceptionReport.LastSequenceNumber`: the 32-bit extended highest sequence number.
    pub extended_highest: u32,
    /// pion `ReceptionReport.TotalLost`: the raw 24-bit cumulative loss counter.
    pub cumulative_lost: u32,
    /// Latest matched RTT for this primary sender, zero until measured.
    pub rtt_ms: u32,
    /// When the authenticated RTCP datagram carrying the block arrived.
    pub received_at: Instant,
}

/// Offsets of a wire packet: where the extension block header starts and where the payload starts.
/// `None` when the bytes are too short or are not RTP.
fn header_offsets(wire: &[u8]) -> Option<(usize, usize)> {
    let first = *wire.first()?;
    if first >> 6 != 2 {
        return None;
    }
    let ext_start = 12 + usize::from(first & 0x0f) * 4;
    if wire.len() < ext_start {
        return None;
    }
    if first & 0x10 == 0 {
        return Some((ext_start, ext_start));
    }
    let w = wire.get(ext_start + 2..ext_start + 4)?;
    let words = u16::from_be_bytes([w[0], w[1]]);
    let hlen = ext_start + 4 + usize::from(words) * 4;
    if wire.len() < hlen {
        return None;
    }
    Some((ext_start, hlen))
}

/// The SSRC a wire packet carries, or `None` when the bytes are not a parseable RTP header.
pub(crate) fn wire_ssrc(wire: &[u8]) -> Option<Ssrc> {
    let w = wire.get(8..12)?;
    header_len(wire)?;
    Some(Ssrc::from(u32::from_be_bytes([w[0], w[1], w[2], w[3]])))
}

/// The length of the RTP header of a wire packet: the fixed 12 bytes, the CSRC list and, when the
/// extension bit is set, the extension block. `None` when the bytes are too short to say.
pub(crate) fn header_len(wire: &[u8]) -> Option<usize> {
    header_offsets(wire).map(|(_, hlen)| hlen)
}

/// Write `value` into the one- or two-byte header extension with the given id, in place, and
/// report whether the entry was there with exactly that length. This is the send-side twin of the
/// clearing the receive path does (`pkg/sfu/flexfec/decoder.go:343-361`): the entry itself is the
/// engine's business, the value is the sender's. A header whose bytes move would no longer XOR
/// against the media the repair protects, so a mismatch is refused rather than rewritten.
pub(crate) fn set_extension_value(wire: &mut [u8], id: u8, value: &[u8]) -> bool {
    if id == 0 || id == 15 {
        return false;
    }
    let Some((ext_start, hlen)) = header_offsets(wire) else {
        return false;
    };
    if wire[0] & 0x10 == 0 {
        return false;
    }
    let profile = u16::from_be_bytes([wire[ext_start], wire[ext_start + 1]]);
    let words = u16::from_be_bytes([wire[ext_start + 2], wire[ext_start + 3]]);
    let block = ext_start + 4..ext_start + 4 + usize::from(words) * 4;
    let two_byte = profile == 0x1000 || profile == 0xabac;
    debug_assert_eq!(block.end, hlen);
    let mut at = block.start;
    while at < block.end {
        let (eid, len, value_at) = if two_byte {
            let Some(&eid) = wire.get(at) else {
                return false;
            };
            let Some(&l) = wire.get(at + 1) else {
                return false;
            };
            (eid, usize::from(l) + 1, at + 2)
        } else {
            let Some(&b) = wire.get(at) else { return false };
            (b >> 4, usize::from(b & 0x0f) + 1, at + 1)
        };
        if eid == 0 {
            at += 1;
            continue;
        }
        if value_at + len > block.end {
            return false;
        }
        if eid == id {
            if len != value.len() {
                return false;
            }
            wire[value_at..value_at + len].copy_from_slice(value);
            return true;
        }
        at = value_at + len;
    }
    false
}

/// Local key-frame metadata for the repair encoder. Never serialized on RTP.
#[derive(Debug, Clone, Copy)]
pub struct FecKeyFrame;

#[cfg(test)]
mod tests {
    use super::*;

    fn pair(media: u32, repair: u32, pt: u8) -> FecSendPair {
        FecSendPair {
            media: Ssrc::from(media),
            repair: Ssrc::from(repair),
            payload_type: Pt::from(pt),
            twcc_ext_id: 3,
        }
    }

    fn route(mid: &str) -> MidRid {
        MidRid(Mid::from(mid), None)
    }

    fn sample(ssrc: u32, seq: u16) -> FecSendSample {
        FecSendSample {
            key_frame: false,
            ssrc: Ssrc::from(ssrc),
            seq,
            wire: vec![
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
                2,
                0xaa,
            ],
        }
    }

    /// A repair-shaped wire packet: an extension block carrying the reserved id 3 with a two-byte
    /// zero value, so the sender has somewhere to stamp the transport-wide sequence number.
    fn repair_on(media: u32, ssrc: u32, seq: u16) -> Vec<u8> {
        let mut w = vec![
            0b1001_0000,
            119,
            (seq >> 8) as u8,
            seq as u8,
            0,
            0x14,
            0xc8,
            0,
            (ssrc >> 24) as u8,
            (ssrc >> 16) as u8,
            (ssrc >> 8) as u8,
            ssrc as u8,
            0xbe,
            0xde,
            0,
            1,
            0x31,
            0,
            0,
            0,
        ];
        // FlexFEC-03, one protected SSRC and a short mask covering two packets.
        w.extend_from_slice(&[0, 0, 0, 0, 0, 0, 0, 0, 1, 0, 0, 0]);
        w.extend_from_slice(&media.to_be_bytes());
        w.extend_from_slice(&[0, 0, 0xe0, 0]);
        w.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
        w
    }

    /// A wire packet carrying `id` with a two-byte value, in the one-byte (RFC 8285) or the
    /// two-byte extension form, plus one more extension so the walker has to skip past it.
    fn repair_wire(id: u8, seq: u16, two_byte: bool) -> Vec<u8> {
        let mut w = vec![
            0b1001_0000,
            96,
            (seq >> 8) as u8,
            seq as u8,
            0,
            0,
            0x30,
            0x39,
            0,
            0,
            0,
            1,
        ];
        let (profile, block): ([u8; 2], Vec<u8>) = if two_byte {
            ([0x10, 0x00], vec![id, 1, 0x11, 0x22])
        } else {
            (
                [0xbe, 0xde],
                vec![0x20, 0x40, (id << 4) | 1, 0x11, 0x22, 0, 0, 0],
            )
        };
        w.extend_from_slice(&profile);
        w.extend_from_slice(&(block.len() as u16 / 4).to_be_bytes());
        w.extend_from_slice(&block);
        w.extend_from_slice(&[0xde, 0xad, 0xbe, 0xef]);
        w
    }

    #[test]
    fn repair_rollover_follows_the_ssrc_across_protection_changes() {
        let mut e = FecEgress::default();
        let repair = Ssrc::from(200u32);
        e.declare(pair(100, 200, 119));
        assert_eq!(e.ext_seq_for(repair, 65_535), 65_535);
        e.clear(100u32.into());
        e.declare(pair(100, 200, 119));
        assert_eq!(e.ext_seq_for(repair, 0), 65_536);
        e.declare(pair(100, 200, 53));
        assert_eq!(e.ext_seq_for(repair, 1), 65_537);
        let mut queued = repair_on(100, 200, 2);
        queued[1] = 53;
        e.push_repairs(vec![queued]);
        assert!(e.has_repair());
        e.declare(pair(100, 201, 53));
        assert!(!e.has_repair());
        assert_eq!(e.ext_seq_for(201u32.into(), 2), 2);
        e.declare(pair(100, 200, 119));
        assert_eq!(e.ext_seq_for(repair, 3), 65_539);
    }

    #[test]
    fn rebinding_the_same_repair_ssrc_retires_old_payloads_and_extension_slots() {
        let original = pair(100, 200, 119);
        for changed in [
            pair(100, 200, 53),
            FecSendPair { twcc_ext_id: 5, ..original },
        ] {
            let mut e = FecEgress::default();
            e.declare(original);
            e.push_media(sample(100, 7), route("v"));
            e.push_repairs(vec![repair_on(100, 200, 3)]);
            e.declare(original);
            assert!(e.has_repair());
            e.declare(changed);
            assert!(!e.has_repair());
            assert!(e.take().is_empty());
            assert!(e.route_for(original.media).is_none());
            assert_eq!(e.pair_for(original.media), Some(&changed));
        }
    }

    #[test]
    fn repair_handoff_keeps_only_the_current_protected_source() {
        let mut e = FecEgress::default();
        e.declare(pair(100, 200, 119));
        e.push_media(sample(100, 7), route("old"));
        e.push_repairs(vec![repair_on(100, 200, 1)]);
        e.declare(pair(101, 200, 119));
        assert!(!e.protects(100u32.into()));
        assert!(e.take().is_empty());
        assert!(e.route_for(100u32.into()).is_none());
        assert!(!e.has_repair());
        let live = repair_on(101, 200, 3);
        e.push_repairs(vec![repair_on(100, 200, 2), live.clone()]);
        assert_eq!(e.pop_repair(), Some(live));
        assert!(!e.has_repair());
    }

    #[test]
    fn delayed_repair_must_match_the_live_payload_type() {
        let mut e = FecEgress::default();
        e.declare(pair(100, 200, 53));
        let mut live = repair_on(100, 200, 4);
        live[1] = 0x80 | 53;
        e.push_repairs(vec![repair_on(100, 200, 3), repair_on(101, 201, 3), live.clone()]);
        assert_eq!(e.pop_repair(), Some(live));
        assert!(!e.has_repair());
    }

    #[test]
    fn media_samples_and_repairs_are_handed_over_in_order_once() {
        let mut e = FecEgress::default();
        e.declare(pair(100, 200, 119));
        e.push_media(sample(100, 7), route("v"));
        assert_eq!(e.route_for(Ssrc::from(100u32)), Some(route("v")));
        let taken = e.take();
        assert_eq!(taken.len(), 1);
        assert_eq!(taken[0].seq, 7);
        assert_eq!(taken[0].payload(), &[0xaa]);
        assert!(e.take().is_empty(), "a sample was handed out twice");
        e.push_repairs(vec![repair_on(100, 200, 1), repair_on(100, 200, 2)]);
        assert!(e.has_repair());
        assert_eq!(e.pop_repair(), Some(repair_on(100, 200, 1)));
        assert_eq!(e.pop_repair(), Some(repair_on(100, 200, 2)));
        assert!(!e.has_repair());
    }

    /// Clearing a pair discards whatever is still queued for it: a subscriber that rebinded the
    /// downtrack cannot use a repair whose media it never received, and the samples it already
    /// handed out would only protect a block that will never complete.
    #[test]
    fn clearing_a_pair_discards_its_queued_packets() {
        let mut e = FecEgress::default();
        e.declare(pair(100, 200, 119));
        e.declare(pair(101, 201, 119));
        e.push_media(sample(100, 7), route("v0"));
        e.push_media(sample(101, 9), route("v1"));
        e.push_repairs(vec![repair_on(100, 200, 3), repair_on(101, 201, 4)]);
        e.clear(Ssrc::from(100u32));
        assert!(!e.protects(Ssrc::from(100u32)));
        assert!(
            e.protects(Ssrc::from(101u32)),
            "the other stream stays protected"
        );
        let taken = e.take();
        assert_eq!(taken.len(), 1, "only the live stream's media is offered");
        assert_eq!(taken[0].ssrc, Ssrc::from(101u32));
        assert_eq!(
            wire_ssrc(&e.pop_repair().unwrap()),
            Some(Ssrc::from(201u32)),
            "the dead repair stream was dropped"
        );
        assert!(!e.has_repair());
        assert_eq!(e.route_for(Ssrc::from(100u32)), None);
        assert!(e.pair_by_repair(Ssrc::from(200u32)).is_none());
    }

    /// The engine reserves the extension entry, the sender fills the value. A wrong id, a wrong
    /// length or a packet with no extension block must be refused rather than shift bytes around.
    #[test]
    fn a_reserved_extension_value_is_written_in_place_in_both_forms() {
        let mut one = repair_wire(3, 1, false);
        let hlen = header_len(&one).unwrap();
        assert_eq!(hlen, 24, "12 fixed + 4 block header + 8 block");
        assert!(set_extension_value(&mut one, 3, &[0x12, 0x34]));
        assert_eq!(&one[hlen - 5..hlen - 3], &[0x12, 0x34]);
        assert!(!set_extension_value(&mut one, 0, &[0, 0]), "id 0 is absent");
        assert!(
            !set_extension_value(&mut one, 9, &[0, 0]),
            "an unreserved id"
        );
        assert!(
            !set_extension_value(&mut one, 3, &[0, 0, 0]),
            "a wrong length"
        );
        assert_eq!(header_len(&one).unwrap(), hlen, "the header moved");
        assert_eq!(&one[hlen..], &[0xde, 0xad, 0xbe, 0xef], "the payload moved");

        let mut two = repair_wire(6, 1, true);
        let two_hlen = header_len(&two).unwrap();
        assert_eq!(
            two_hlen, 20,
            "the two-byte form carries the same entry in one word"
        );
        assert!(set_extension_value(&mut two, 6, &[0xab, 0xcd]));
        assert_eq!(&two[two_hlen - 2..two_hlen], &[0xab, 0xcd]);
        assert!(
            !set_extension_value(&mut two, 3, &[0, 0]),
            "only the reserved id"
        );
        assert_eq!(&two[two_hlen..], &[0xde, 0xad, 0xbe, 0xef]);

        let mut plain = vec![0x80, 0x60, 0, 1, 0, 0, 0, 1, 0, 0, 0, 2, 0x11];
        assert_eq!(header_len(&plain).unwrap(), 12, "no extension block");
        assert!(
            !set_extension_value(&mut plain, 3, &[0, 0]),
            "no extension block"
        );
        assert!(header_len(&[0x40, 0x60]).is_none(), "a non-RTP first byte");
    }
}
