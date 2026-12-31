use std::time::Instant;

use crate::format::{CodecSpec, Vp9PacketizerMode};
use crate::media::ToPayload;
use crate::rtp::vla::VideoLayersAllocation;
use crate::rtp_::{ExtensionValues, Frequency, Pt, SeqNo};
use crate::streams::{RtpWrite, StreamTx};

use super::PacketError;
use super::red::RedSender;
use super::{CodecPacketizer, Packetizer};

/// Turns frames into RTP packets.
///
/// The payloader is deliberately codec- and feature-agnostic: it packetizes via its
/// [`CodecPacketizer`] and emits [`OutgoingPacket`]s through a [`PacketSink`]. All codec-specific
/// behaviour (marker/nackable policy, DONL) lives on the packetizer, and RFC 2198 RED wrapping is
/// applied by the sink (see [`RedSink`]), owned a level up in `Media`.
#[derive(Debug)]
pub struct Payloader {
    pack: CodecPacketizer,
    clock_rate: Frequency,
}

/// A packet ready to hand to a [`PacketSink`]: the RTP fields plus the primary payload as an owned
/// `Vec`. The payload is only wrapped into an `Arc` once, when the sink builds the [`RtpWrite`], so
/// a RED sink can transform the bytes first without an extra allocation.
pub(crate) struct OutgoingPacket {
    pub pt: Pt,
    pub seq_no: SeqNo,
    pub rtp_time: u32,
    pub wallclock: Instant,
    pub source_at: Instant,
    pub marker: bool,
    pub nackable: bool,
    pub ext_vals: ExtensionValues,
    pub payload: Vec<u8>,
}

/// Where a [`Payloader`] sends its packetized output. Implemented by [`StreamTx`] (plain) and
/// [`RedSink`] (RFC 2198 wrapping), so the payloader stays unaware of both the concrete stream and
/// RED. Dispatch is static: [`Payloader::push_sample`] is monomorphised per sink, so the plain
/// path carries no RED branch at all.
pub(crate) trait PacketSink {
    /// The next sequence number to assign on the underlying stream.
    fn next_seq_no(&mut self) -> SeqNo;
    /// The most recently written packet payload on the underlying stream, for marker decisions.
    fn last_packet(&self) -> Option<&[u8]>;
    /// Emit a packet.
    fn send(&mut self, packet: OutgoingPacket);
}

// Split only the source RTP packet that exceeds the subscriber budget.
// A fragment of a FU can start/end a NAL only if the source FU did.
fn split_h26x(payload: &[u8], hevc: bool, mtu: usize, out: &mut Vec<Vec<u8>>) -> Option<()> {
    let first = *payload.first()?;
    if payload.len() <= mtu {
        out.push(payload.to_vec());
        return Some(());
    }
    let kind = if hevc { (first >> 1) & 63 } else { first & 31 };
    let header_len = if hevc { 2 } else { 1 };
    let body = payload.get(header_len..)?;
    if matches!((hevc, kind), (false, 24) | (true, 48)) {
        let mut units = body;
        while !units.is_empty() {
            let [hi, lo, rest @ ..] = units else { return None };
            let size = usize::from(u16::from_be_bytes([*hi, *lo]));
            let unit = rest.get(..size)?;
            // Aggregation packets contain only complete, non-nested NALs.
            if size < header_len {
                return None;
            }
            let nested = if hevc { (unit[0] >> 1) & 63 >= 48 } else { unit[0] & 31 >= 24 };
            if nested {
                return None;
            }
            split_h26x(unit, hevc, mtu, out)?;
            units = &rest[size..];
        }
        return Some(());
    }
    let (indicator, flags, bytes) = match (hevc, kind) {
        (false, 28) | (true, 49) => (first, *body.first()?, &body[1..]),
        (false, 1..=23) => ((first & 0xe0) | 28, kind | 0xc0, body),
        (true, 0..=47) => ((first & 0x81) | (49 << 1), kind | 0xc0, body),
        _ => return None,
    };
    if mtu <= header_len + 1 || bytes.is_empty() {
        return None;
    }
    let pieces = bytes.chunks(mtu - header_len - 1);
    let count = pieces.len();
    for (i, piece) in pieces.enumerate() {
        let mut packet = Vec::with_capacity(header_len + 1 + piece.len());
        packet.push(indicator);
        if hevc {
            packet.push(payload[1]);
        }
        let start = if i == 0 { flags & 0x80 } else { 0 };
        let end = if i + 1 == count { flags & 0x40 } else { 0 };
        packet.push((flags & 0x3f) | start | end);
        packet.extend_from_slice(piece);
        out.push(packet);
    }
    Some(())
}

// RFC 7798 section 4.4. DONL is present on a single NAL or the
// starting FU only. An AP stores subsequent decode numbers as DOND.
fn split_h265_donl(payload: &[u8], mtu: usize, out: &mut Vec<Vec<u8>>) -> Option<()> {
    let [first, second, rest @ ..] = payload else { return None };
    let kind = (first >> 1) & 63;
    if payload.len() <= mtu || (kind == 49 && *rest.first()? & 0x80 == 0) {
        return split_h26x(payload, true, mtu, out);
    }
    if kind == 48 {
        let [hi, lo, data @ ..] = rest else { return None };
        let mut units = data;
        let mut don = u16::from_be_bytes([*hi, *lo]);
        loop {
            let [hi, lo, body @ ..] = units else { return None };
            let size = usize::from(u16::from_be_bytes([*hi, *lo]));
            let unit = body.get(..size)?;
            if size < 2 || (unit[0] >> 1) & 63 >= 48 {
                return None;
            }
            let mut single = Vec::with_capacity(size + 2);
            single.extend_from_slice(&unit[..2]);
            single.extend_from_slice(&don.to_be_bytes());
            single.extend_from_slice(&unit[2..]);
            split_h265_donl(&single, mtu, out)?;
            let Some((&delta, tail)) = body[size..].split_first() else { break };
            don = don.wrapping_add(u16::from(delta) + 1);
            units = tail;
        }
        return Some(());
    }
    let (flags, body) = match kind {
        0..=47 => (kind | 0xc0, rest),
        49 => (*rest.first()?, &rest[1..]),
        _ => return None,
    };
    if mtu <= 5 {
        return None;
    }
    let indicator = (first & 0x81) | (49 << 1);
    let mut start = vec![indicator, *second, flags & !0x40];
    start.extend_from_slice(body.get(..mtu - 3)?);
    out.push(start);
    let mut tail = vec![indicator, *second, flags & !0x80];
    tail.extend_from_slice(&body[mtu - 3..]);
    split_h26x(&tail, true, mtu, out)
}

// Convert only the decoding-order fields when the two peers negotiated
// different H.265 layouts. Keep AP boundaries and FU start/end flags.
fn convert_h265_order(payload: &[u8], next: &mut Option<u16>) -> Option<Vec<u8>> {
    let [first, _, rest @ ..] = payload else { return None };
    let kind = (first >> 1) & 63;
    let prefix = match kind {
        0..=48 => 2,
        49 if *rest.first()? & 0x80 == 0 => return Some(payload.to_vec()),
        49 => 3,
        _ => return None,
    };
    let mut packet = Vec::with_capacity(payload.len() + 2);
    packet.extend_from_slice(&payload[..prefix]);
    let mut body = &payload[prefix..];
    if let Some(number) = next {
        packet.extend_from_slice(&number.to_be_bytes());
        *number = number.wrapping_add(1);
    } else {
        body = body.get(2..)?;
    }
    if kind != 48 {
        packet.extend_from_slice(body);
        return Some(packet);
    }
    // Without DONL, input units are in decoding order, so every DOND is zero.
    loop {
        let [hi, lo, ..] = body else { return None };
        let len = usize::from(u16::from_be_bytes([*hi, *lo]));
        if len < 2 {
            return None;
        }
        packet.extend_from_slice(body.get(..2 + len)?);
        body = &body[2 + len..];
        if body.is_empty() {
            return Some(packet);
        }
        if let Some(number) = next {
            packet.push(0);
            *number = number.wrapping_add(1);
        } else {
            body = body.get(1..)?;
        }
    }
}

impl Payloader {
    pub(crate) fn new(spec: CodecSpec, vp9_mode: Vp9PacketizerMode) -> Self {
        let mut pack = CodecPacketizer::new(spec.codec, vp9_mode);
        // The packetizer applies its own codec-specific configuration (e.g. DONL); the payloader
        // never names concrete packetizer variants.
        pack.configure_for(&spec);

        Payloader {
            pack,
            clock_rate: spec.rtp_clock_rate(),
        }
    }

    pub(crate) fn push_sample<S: PacketSink>(
        &mut self,
        to_payload: ToPayload,
        mtu: usize,
        sink: &mut S,
    ) -> Result<(), PacketError> {
        let ToPayload {
            pt,
            wallclock,
            rtp_time,
            data,
            start_of_talk_spurt,
            mut ext_vals,
            ..
        } = to_payload;

        let h26x = ext_vals.user_values.get::<crate::media::H26xForwarding>().is_some();
        if h26x {
            ext_vals.user_values.remove::<crate::media::H26xForwarding>();
        }

        let original = ext_vals.user_values.get::<crate::media::H26xFragments>()
            .filter(|_| h26x)
            .cloned();
        if h26x {
            ext_vals.user_values.remove::<crate::media::H26xFragments>();
        }
        let fragments = ext_vals.user_values.get::<crate::media::Vp8Fragments>();
        let mut sources = Vec::new();
        let preserved = original.as_ref().and_then(|parts| {
            let mut packets = Vec::with_capacity(parts.packets.len());
            let hevc = matches!(self.pack, CodecPacketizer::H265(_));
            let cursor = match &mut self.pack {
                CodecPacketizer::H265(p) => Some(p.donl_cursor()),
                _ => None,
            };
            let mut next = cursor.as_deref().copied().flatten();
            for (index, part) in parts.packets.iter().enumerate() {
                let converted;
                let payload = if hevc && parts.donl != next.is_some() {
                    converted = convert_h265_order(&part.payload, &mut next)?;
                    converted.as_slice()
                } else {
                    part.payload.as_ref()
                };
                if next.is_some() {
                    split_h265_donl(payload, mtu, &mut packets)?;
                } else {
                    split_h26x(payload, hevc, mtu, &mut packets)?;
                }
                sources.resize(packets.len(), (part.received, parts.packets.len() - 1 - index));
            }
            // A failed split falls back to the frame packetizer. It must
            // start at the original DON, without consuming any numbers twice.
            if let Some(cursor) = cursor {
                *cursor = next;
            }
            Some(packets)
        });
        if preserved.is_none() {
            sources.clear();
        }
        let mut forwarding_vp9 = false;
        let chunks = if let (crate::packet::CodecPacketizer::Vp9(packetizer), Some(hint)) = (
            &mut self.pack,
            ext_vals.user_values.get::<crate::media::Vp9Forwarding>(),
        ) {
            forwarding_vp9 = true;
            packetizer.packetize_fragments(
                mtu, data.as_ref(), *hint,
                ext_vals.user_values.get::<crate::media::Vp9Fragments>(),
                &mut sources,
            )?
        } else if let (crate::packet::CodecPacketizer::Vp8(packetizer), Some(hint)) = (
            &mut self.pack,
            ext_vals.user_values.get::<crate::media::Vp8Forwarding>(),
        ) {
            packetizer.packetize_forwarding(
                mtu,
                data.as_ref(),
                *hint,
                fragments,
                &mut sources,
            )?
        } else if let Some(packets) = preserved {
            packets
        } else if h26x {
            match &mut self.pack {
                CodecPacketizer::H264(p) => p.packetize_units(mtu, data.as_ref(), true)?,
                CodecPacketizer::H265(p) => p.packetize_units(mtu, data.as_ref(), true)?,
                other => other.packetize(mtu, data.as_ref())?,
            }
        } else {
            self.pack.packetize(mtu, data.as_ref())?
        };
        let len = chunks.len();

        for (idx, data) in chunks.into_iter().enumerate() {
            let last = idx == len - 1;
            let first = idx == 0;

            let previous_data = sink.last_packet();
            let source = original.as_ref().and_then(|parts| {
                sources.get(idx).map(|&(_, distance)| &parts.packets[parts.packets.len() - 1 - distance])
            });
            let marker = if let Some(part) = source {
                part.marker && (last || sources[idx + 1].1 != sources[idx].1)
            } else {
                self.pack.is_marker(data.as_slice(), previous_data, last)
                    || (self.pack.marks_talkspurt() && start_of_talk_spurt)
            };

            let seq_no = sink.next_seq_no();

            let mut nackable = self.pack.nackable();

            let mut pkt_ext_vals = ext_vals.clone();
            // FlexFEC latches key status from the parameter set onward.
            // Never backdate the frame flag to earlier packets such as SEI.
            if source.is_some_and(|part| {
                !part.key_frame || (!first && sources[idx - 1].1 == sources[idx].1)
            }) {
                pkt_ext_vals.user_values.remove::<crate::FecKeyFrame>();
            }
            let mut source_at = wallclock;
            if !first {
                crate::media::CaptureStamp::apply(None, &mut pkt_ext_vals);
            }
            if let Some(&(received, distance)) = sources.get(idx) {
                // A frame's merged capture time can belong to its last packet.
                // Preserve each source extension on its first outgoing piece only.
                if first || sources[idx - 1].1 != distance {
                    let capture = if let Some(part) = source {
                        part.capture
                    } else if forwarding_vp9 {
                        ext_vals.user_values.get::<crate::media::Vp9Fragments>()
                            .and_then(|layout| layout.0.iter().rev().nth(distance))
                            .and_then(|part| part.capture)
                    } else {
                        fragments.and_then(|layout| layout.0.iter().rev().nth(distance))
                            .and_then(|part| part.capture)
                    };
                    crate::media::CaptureStamp::apply(capture, &mut pkt_ext_vals);
                }
                source_at = received;
                pkt_ext_vals.user_values.remove::<crate::media::Vp8Fragments>();
                if distance != 0 {
                    if let Some(tail) = ext_vals.user_values.get::<crate::streams::SourceWindow>() {
                        pkt_ext_vals.user_values.set(tail.earlier(distance));
                    }
                }
            }
            if forwarding_vp9 {
                // packetize_forwarding writes a two-byte picture ID followed
                // by the layer byte. Each fragment carries its own SID.
                pkt_ext_vals.rtx_source_spatial = (data[3] >> 1) & 7;
                if let Some(keys) = ext_vals.user_values.get::<crate::media::Vp9KeyLayers>() {
                    if data[0] & 0x08 == 0 || keys.0 & (1 << pkt_ext_vals.rtx_source_spatial) == 0 {
                        pkt_ext_vals.user_values.remove::<crate::FecKeyFrame>();
                    }
                    pkt_ext_vals.user_values.remove::<crate::media::Vp9KeyLayers>();
                }
                // B marks the first fragment of this spatial component.
                // A selected subset may omit the publisher's first component.
                pkt_ext_vals.user_values.remove::<crate::media::Vp9Fragments>();
                if sources.is_empty()
                    && let Some(captures) = ext_vals.user_values.get::<crate::media::Vp9CaptureTimes>()
                {
                    let capture = if data[0] & 0x08 != 0 {
                        captures.0[usize::from(pkt_ext_vals.rtx_source_spatial)]
                    } else {
                        None
                    };
                    crate::media::CaptureStamp::apply(capture, &mut pkt_ext_vals);
                }
                pkt_ext_vals.user_values.remove::<crate::media::Vp9CaptureTimes>();
                if pkt_ext_vals.rtx_base_only && pkt_ext_vals.rtx_source_spatial != 0 {
                    nackable = false;
                }
            }
            if !pkt_ext_vals.user_values.is_empty() {
                pkt_ext_vals
                    .user_values
                    .set(crate::rtp_::FramePacketization { first, last });
            }

            if !first {
                pkt_ext_vals.user_values.remove::<VideoLayersAllocation>();
            }

            if !last {
                pkt_ext_vals.video_orientation = None;
                pkt_ext_vals.video_content_type = None;
                pkt_ext_vals.video_timing = None;
            }

            let rtp_time_u32 = rtp_time.rebase(self.clock_rate).numer() as u32;

            sink.send(OutgoingPacket {
                pt,
                seq_no,
                rtp_time: rtp_time_u32,
                wallclock,
                source_at,
                marker,
                nackable,
                ext_vals: pkt_ext_vals,
                payload: data,
            });
        }

        Ok(())
    }
}

/// The plain sink: writes each packet straight to the stream on its own payload type.
impl PacketSink for StreamTx {
    fn next_seq_no(&mut self) -> SeqNo {
        StreamTx::next_seq_no(self)
    }

    fn last_packet(&self) -> Option<&[u8]> {
        StreamTx::last_packet(self)
    }

    fn send(&mut self, packet: OutgoingPacket) {
        self.write_rtp(
            RtpWrite::new(
                packet.pt,
                packet.seq_no,
                packet.rtp_time,
                packet.wallclock,
                packet.payload,
            )
            .source_at(packet.source_at)
            .marker(packet.marker)
            .ext_vals(packet.ext_vals)
            .nackable(packet.nackable),
        );
    }
}

/// Decorates a [`StreamTx`] so a [`Payloader`]'s output is wrapped in RFC 2198 RED and sent on the
/// RED payload type. Holds only borrows: the [`RedSender`] state (history, distances) is owned by
/// `Media`, and the same primary SSRC, sequence number, marker and extensions are preserved.
pub(crate) struct RedSink<'a> {
    stream: &'a mut StreamTx,
    red: &'a mut RedSender,
    /// Full aligned MTU; the RED payload (primary + redundancy) is shed to fit within this.
    budget: usize,
}

impl<'a> RedSink<'a> {
    pub(crate) fn new(stream: &'a mut StreamTx, red: &'a mut RedSender, budget: usize) -> Self {
        RedSink {
            stream,
            red,
            budget,
        }
    }
}

impl PacketSink for RedSink<'_> {
    fn next_seq_no(&mut self) -> SeqNo {
        StreamTx::next_seq_no(self.stream)
    }

    fn last_packet(&self) -> Option<&[u8]> {
        StreamTx::last_packet(self.stream)
    }

    fn send(&mut self, packet: OutgoingPacket) {
        // Wrap the primary Vec before it becomes an Arc, so RED adds no extra allocation. Go's
        // `RedReceiver.ForwardRTP` writes a wrapped packet on the RED PT and a frame too large for
        // a redundant block on the primary PT, so the payload type follows the wrap result here too
        // — everything else on the packet is preserved either way.
        let seq_no = packet.seq_no;
        let wrapped = self.red.wrap(packet.payload, seq_no, packet.rtp_time, self.budget);
        let pt = wrapped.pt(self.red.red_pt(), self.red.primary_pt());
        self.stream.write_rtp(
            RtpWrite::new(
                pt,
                seq_no,
                packet.rtp_time,
                packet.wallclock,
                wrapped.into_payload(),
            )
            .source_at(packet.source_at)
            .marker(packet.marker)
            .ext_vals(packet.ext_vals)
            .nackable(packet.nackable),
        );
    }
}

#[cfg(test)]
mod frame_custom_tests {
    use super::*;
    use crate::format::{Codec, FormatParams};
    use crate::rtp_::{FramePacketization, MediaTime};
    #[derive(Default)]
    struct Sink(Vec<OutgoingPacket>);
    impl PacketSink for Sink {
        fn next_seq_no(&mut self) -> SeqNo {
            SeqNo::from(self.0.len() as u64 + 1)
        }
        fn last_packet(&self) -> Option<&[u8]> {
            self.0.last().map(|packet| packet.payload.as_slice())
        }
        fn send(&mut self, packet: OutgoingPacket) {
            self.0.push(packet);
        }
    }
    #[test]
    fn h26x_donl_preserves_source_order_across_mtu_split() {
        let spec = CodecSpec {
            codec: Codec::H265,
            clock_rate: Frequency::NINETY_KHZ,
            channels: None,
            format: FormatParams { sprop_max_don_diff: Some(32), ..Default::default() },
        };
        let mut payloader = Payloader::new(spec, Vp9PacketizerMode::default());
        let mut sink = Sink::default();
        let now = Instant::now();
        let mut values = ExtensionValues::default();
        values.user_values.set(crate::media::H26xForwarding);
        let parts = [crate::media::H26xFragment {
            payload: [38, 1, 0x12, 0x34, 1, 2, 3, 4, 5, 6].into(),
            received: now,
            capture: None,
            marker: true,
            key_frame: false,
        }];
        values.user_values.set(crate::media::H26xFragments { packets: parts.into(), donl: true });
        let sample = || ToPayload {
            pt: Pt::new_with_value(96),
            rid: None,
            wallclock: now,
            rtp_time: MediaTime::from_millis(10),
            not_before: None,
            start_of_talk_spurt: false,
            source_sequence: None,
            sequence_gap: 0,
            dropped_slot: None,
            data: vec![0, 0, 0, 1, 38, 1, 1, 2, 3, 4, 5, 6].into(),
            ext_vals: values.clone(),
        };
        payloader.push_sample(sample(), 7, &mut sink).unwrap();
        assert_eq!(sink.0.len(), 2);
        assert_eq!(sink.0[0].payload, [98, 1, 0x93, 0x12, 0x34, 1, 2]);
        assert_eq!(sink.0[1].payload, [98, 1, 0x53, 3, 4, 5, 6]);
        assert!(!sink.0[0].marker && sink.0[1].marker);

        // A subscriber without DONL must not decode the order as NAL data.
        let mut plain = Payloader::new(CodecSpec {
            format: FormatParams::default(),
            ..spec
        }, Vp9PacketizerMode::default());
        sink.0.clear();
        plain.push_sample(sample(), 1200, &mut sink).unwrap();
        assert_eq!(sink.0.len(), 1);
        assert_eq!(sink.0[0].payload, [38, 1, 1, 2, 3, 4, 5, 6]);
    }

    #[test]
    fn h26x_donl_conversion_preserves_ap_fu_boundaries_and_source_times() {
        let plain: &[&[u8]] = &[
            &[96, 1, 0, 3, 66, 1, 9, 0, 3, 68, 1, 8],
            &[98, 1, 0x93, 1, 2],
            &[98, 1, 0x53, 3, 4],
            &[2, 1, 5],
        ];
        let ordered: &[&[u8]] = &[
            &[96, 1, 0, 0, 0, 3, 66, 1, 9, 0, 0, 3, 68, 1, 8],
            &[98, 1, 0x93, 0, 2, 1, 2],
            &[98, 1, 0x53, 3, 4],
            &[2, 1, 0, 3, 5],
        ];
        for (input, expected, donl) in [(plain, ordered, true), (ordered, plain, false)] {
            let spec = CodecSpec {
                codec: Codec::H265,
                clock_rate: Frequency::NINETY_KHZ,
                channels: None,
                format: FormatParams {
                    sprop_max_don_diff: donl.then_some(32),
                    ..Default::default()
                },
            };
            let mut payloader = Payloader::new(spec, Vp9PacketizerMode::default());
            let mut sink = Sink::default();
            let now = Instant::now();
            let arrival = |i| now + std::time::Duration::from_millis(i as u64);
            let parts = input.iter().enumerate().map(|(i, &payload)| crate::media::H26xFragment {
                payload: payload.into(),
                received: arrival(i),
                capture: None,
                marker: i == 3,
                key_frame: i == 0,
            }).collect::<Vec<_>>();
            let mut values = ExtensionValues::default();
            values.user_values.set(crate::media::H26xForwarding);
            values.user_values.set(crate::FecKeyFrame);
            values.user_values.set(crate::media::H26xFragments { packets: parts.into(), donl: !donl });
            payloader.push_sample(ToPayload {
                pt: Pt::new_with_value(96),
                rid: None,
                wallclock: now,
                rtp_time: MediaTime::from_millis(10),
                not_before: None,
                start_of_talk_spurt: false,
                source_sequence: None,
                sequence_gap: 0,
                dropped_slot: None,
                data: vec![0,0,0,1,66,1,9, 0,0,0,1,68,1,8, 0,0,0,1,38,1,1,2,3,4, 0,0,0,1,2,1,5].into(),
                ext_vals: values,
            }, 1200, &mut sink).unwrap();
            assert_eq!(sink.0.len(), expected.len());
            for (i, packet) in sink.0.iter().enumerate() {
                assert_eq!(packet.payload, expected[i]);
                assert_eq!(packet.source_at, arrival(i));
                assert_eq!(packet.marker, i == 3);
                assert_eq!(packet.ext_vals.user_values.get::<crate::FecKeyFrame>().is_some(), i == 0);
            }
        }
    }

    #[test]
    fn h26x_donl_ap_wraps_and_continuations_omit_donl() {
        let mut out = Vec::new();
        let ap = [96, 1, 255, 255, 0, 3, 66, 1, 9, 1, 0, 3, 68, 1, 8];
        super::split_h265_donl(&ap, 7, &mut out).unwrap();
        assert_eq!(out, [[66, 1, 255, 255, 9], [68, 1, 0, 1, 8]]);
        out.clear();
        super::split_h265_donl(&[98, 1, 0x93, 0, 7, 1, 2, 3, 4], 7, &mut out).unwrap();
        assert_eq!(out[0], [98, 1, 0x93, 0, 7, 1, 2]);
        assert_eq!(out[1], [98, 1, 19, 3, 4]);
        out.clear();
        super::split_h265_donl(&[98, 1, 0x53, 5, 6, 7, 8, 9], 7, &mut out).unwrap();
        assert_eq!(out[0], [98, 1, 19, 5, 6, 7, 8]);
        assert_eq!(out[1], [98, 1, 0x53, 9]);
    }

    #[test]
    fn h26x_mtu_split_preserves_fu_edges_and_aggregate_units() {
        let mut out = Vec::new();
        super::split_h26x(&[0x7c, 0x85, 1, 2, 3, 4], false, 4, &mut out).unwrap();
        assert_eq!(out, [[0x7c, 0x85, 1, 2], [0x7c, 5, 3, 4]]);
        out.clear();
        super::split_h26x(&[98, 1, 0x53, 1, 2, 3, 4], true, 5, &mut out).unwrap();
        assert_eq!(out, [[98, 1, 19, 1, 2], [98, 1, 0x53, 3, 4]]);
        out.clear();
        super::split_h26x(&[24, 0, 2, 103, 1, 0, 2, 104, 2], false, 6, &mut out).unwrap();
        assert_eq!(out, [[103, 1], [104, 2]]);
        out.clear();
        super::split_h26x(&[96, 1, 0, 2, 66, 1, 0, 2, 68, 1], true, 6, &mut out).unwrap();
        assert_eq!(out, [[66, 1], [68, 1]]);
    }

    #[test]
    fn h26x_fec_starts_at_parameter_set_not_preceding_sei() {
        for (codec, units) in [
            (Codec::H264, [0x06, 0x67, 0x65]),
            (Codec::H265, [0x4e, 0x42, 0x26]),
        ] {
            let spec = CodecSpec {
                codec,
                clock_rate: Frequency::NINETY_KHZ,
                channels: None,
                format: FormatParams::default(),
            };
            let mut payloader = Payloader::new(spec, Vp9PacketizerMode::default());
            let mut sink = Sink::default();
            let now = Instant::now();
            for (mtu, expected) in [
                (1200, &[false, true, false][..]),
                (7, &[false, true, false, false][..]),
            ] {
                sink.0.clear();
                let parts = units.map(|unit| crate::media::H26xFragment {
                    payload: if unit == units[2] {
                        [unit, 1, 2, 3, 4, 5, 6, 7, 8, 9].into()
                    } else {
                        [unit, 1, 2].into()
                    },
                    received: now + std::time::Duration::from_millis(unit.into()),
                    capture: None,
                    marker: unit == units[2],
                    key_frame: unit == units[1],
                });
                let data: Vec<_> = parts.iter().flat_map(|part| {
                    [0, 0, 0, 1].into_iter().chain(part.payload.iter().copied())
                }).collect();
                let mut values = ExtensionValues::default();
                values.user_values.set(crate::media::H26xForwarding);
                values.user_values.set(crate::media::H26xFragments { packets: parts.into(), donl: false });
                values.user_values.set(crate::FecKeyFrame);
                payloader.push_sample(ToPayload {
                    pt: Pt::new_with_value(96),
                    rid: None,
                    wallclock: now,
                    rtp_time: MediaTime::from_millis(10),
                    not_before: None,
                    start_of_talk_spurt: false,
                    source_sequence: None,
                    sequence_gap: 0,
                    dropped_slot: None,
                    data: data.into(),
                    ext_vals: values,
                }, mtu, &mut sink).unwrap();
                let flags: Vec<_> = sink.0.iter().map(|packet| {
                    packet.ext_vals.user_values.get::<crate::FecKeyFrame>().is_some()
                }).collect();
                assert_eq!(flags, expected, "{codec:?} mtu={mtu}");
                for (i, packet) in sink.0.iter().enumerate() {
                    assert!(packet.payload.len() <= mtu);
                    assert_eq!(packet.marker, i + 1 == expected.len());
                    assert_eq!(packet.source_at, now + std::time::Duration::from_millis(units[i.min(2)].into()));
                }
            }
        }
    }

    #[test]
    fn h26x_forwarding_keeps_standalone_parameter_sets_on_their_own_timestamp() {
        for (codec, units) in [
            (Codec::H264, [0x67, 0x68, 0x65]),
            (Codec::H265, [0x42, 0x44, 0x26]),
        ] {
            let spec = CodecSpec {
                codec,
                clock_rate: Frequency::NINETY_KHZ,
                channels: None,
                format: FormatParams::default(),
            };
            let mut payloader = Payloader::new(spec, Vp9PacketizerMode::default());
            let mut sink = Sink::default();
            for (i, unit) in units.into_iter().enumerate() {
                let mut values = ExtensionValues::default();
                values.user_values.set(crate::media::H26xForwarding);
                payloader.push_sample(ToPayload {
                    pt: Pt::new_with_value(96),
                    rid: None,
                    wallclock: Instant::now(),
                    rtp_time: MediaTime::from_millis(10 + i as u64),
                    not_before: None,
                    start_of_talk_spurt: false,
                    source_sequence: None,
                    sequence_gap: 0,
                    dropped_slot: None,
                    data: vec![0, 0, 0, 1, unit, 1, 2].into(),
                    ext_vals: values,
                }, 1200, &mut sink).unwrap();
                assert_eq!(sink.0.len(), i + 1, "{codec:?}");
                assert_eq!(sink.0[i].payload, [unit, 1, 2]);
                assert_eq!(sink.0[i].rtp_time, 900 + i as u32 * 90);
                assert!(sink.0[i].marker);
            }
        }
    }

    #[test]
    fn vp9_forwarding_tags_each_fragment_with_its_rtx_layer() {
        let spec = CodecSpec {
            codec: Codec::Vp9,
            clock_rate: Frequency::NINETY_KHZ,
            channels: None,
            format: FormatParams::default(),
        };
        let mut payloader = Payloader::new(spec, Vp9PacketizerMode::default());
        let mut values = ExtensionValues::default();
        values.user_values.set(crate::media::Vp9Forwarding {
            source_picture_id: 0,
            picture_bits: 0,
            flexible: [false; 3],
            predicted: [false; 3],
            reference_diffs: [[0; 3]; 3],
            ends: [Some(5), Some(10), Some(15)],
            temporal: 0,
            switching_up: [false; 3],
            dependent: [false, true, true],
            target_spatial: 2,
            complete: true,
            keyframe: true,
        });
        for base_only in [false, true] {
            values.rtx_base_only = base_only;
            let mut sink = Sink::default();
            payloader
                .push_sample(
                    ToPayload {
                        pt: Pt::new_with_value(96),
                        rid: None,
                        wallclock: Instant::now(),
                        rtp_time: MediaTime::from_millis(1),
                        not_before: None,
                        start_of_talk_spurt: false,
                        source_sequence: None,
                        sequence_gap: 0,
                        dropped_slot: None,
                        // At MTU 9 each non-flexible layer needs two packets.
                        data: vec![
                            0x80, 0, 0, 0, 0, 0x81, 0, 0, 0, 0, 0x82, 0, 0, 0, 0,
                            0xc2, 5, 5, 5, 0xc2,
                        ].into(),
                        ext_vals: values.clone(),
                    },
                    9,
                    &mut sink,
                )
                .unwrap();
            let layers: Vec<_> = sink
                .0
                .iter()
                .map(|p| p.ext_vals.rtx_source_spatial)
                .collect();
            assert_eq!(sink.0.iter().map(|p| p.payload.len()).collect::<Vec<_>>(), [9, 7, 9, 6, 9, 6]);
            assert_eq!(layers, [0, 0, 1, 1, 2, 2]);
            for packet in &sink.0 {
                assert_eq!(
                    packet.nackable,
                    !base_only || packet.ext_vals.rtx_source_spatial == 0
                );
            }
        }
    }

    #[test]
    fn vp8_capture_time_stays_on_the_source_fragment_after_an_mtu_split() {
        use crate::packet::{CodecDepacketizer, DepacketizingBuffer, RtpMeta};
        use crate::rtp_::{AbsCaptureTime, RtpHeader};

        let now = Instant::now();
        let capture = |offset| AbsCaptureTime {
            capture_time: std::time::SystemTime::now(),
            clock_offset: Some(offset),
        };
        let middle = capture(-17);
        let tail = capture(23);
        let mut rx = DepacketizingBuffer::new(CodecDepacketizer::Vp8(Default::default()), 30);
        for (seq, stamp, bytes) in [
            (1u64, None, [0x10, 0, 1, 2]),
            (2, Some(middle), [0, 3, 4, 5]),
            (3, Some(tail), [0, 6, 7, 8]),
        ] {
            let meta = RtpMeta {
                vp9_dependency: None,
                received: now,
                seq_no: seq.into(),
                time: MediaTime::from_90khz(100),
                last_sender_info: None,
                header: RtpHeader {
                    marker: seq == 3,
                    sequence_number: seq as u16,
                    timestamp: 100,
                    ext_vals: ExtensionValues {
                        abs_capture_time: stamp,
                        ..Default::default()
                    },
                    ..Default::default()
                },
            };
            rx.push(meta, bytes);
        }
        let frame = rx.pop(now, None).unwrap().unwrap();
        let mut tx = Payloader::new(CodecSpec {
            codec: Codec::Vp8,
            clock_rate: Frequency::NINETY_KHZ,
            channels: None,
            format: FormatParams::default(),
        }, Vp9PacketizerMode::default());
        let mut sink = Sink::default();
        tx.push_sample(ToPayload {
            pt: Pt::new_with_value(96),
            rid: None,
            wallclock: now,
            rtp_time: frame.time,
            not_before: None,
            start_of_talk_spurt: false,
            source_sequence: None,
            sequence_gap: 0,
            dropped_slot: None,
            ext_vals: frame.ext_vals(),
            data: frame.data.into(),
        }, 3, &mut sink).unwrap();
        let stamps: Vec<_> = sink.0.iter().map(|p| p.ext_vals.abs_capture_time).collect();
        assert_eq!(stamps, [None, None, Some(middle), None, Some(tail), None]);
    }

    #[test]
    fn vp8_forwarding_fragments_keep_ids_sync_and_mtu() {
        let spec = CodecSpec {
            codec: Codec::Vp8,
            clock_rate: Frequency::NINETY_KHZ,
            channels: None,
            format: FormatParams::default(),
        };
        let mut payloader = Payloader::new(spec, Vp9PacketizerMode::default());
        let mut values = ExtensionValues::default();
        values.user_values.set(crate::media::Vp8Forwarding {
            discardable: true,
            picture_id: Some(0x123),
            tl0: Some(42),
            temporal: Some((2, true)),
            key_index: Some(3),
        });
        let mut sink = Sink::default();
        payloader
            .push_sample(
                ToPayload {
                    pt: Pt::new_with_value(96),
                    rid: None,
                    wallclock: Instant::now(),
                    rtp_time: MediaTime::from_millis(1),
                    not_before: None,
                    start_of_talk_spurt: false,
                    source_sequence: None,
                    sequence_gap: 0,
                    dropped_slot: None,
                    data: vec![1, 2, 3, 4, 5].into(),
                    ext_vals: values,
                },
                9,
                &mut sink,
            )
            .unwrap();
        assert_eq!(sink.0.len(), 2);
        assert_eq!(
            sink.0[0].payload,
            [0xb0, 0xf0, 0x81, 0x23, 42, 0xa3, 1, 2, 3]
        );
        assert_eq!(sink.0[1].payload, [0xa0, 0xf0, 0x81, 0x23, 42, 0xa3, 4, 5]);
        assert!(!sink.0[0].marker && sink.0[1].marker);
    }

    #[test]
    fn frame_custom_packetization_context_matches_real_fragment_boundaries() {
        let spec = CodecSpec {
            codec: Codec::Vp8,
            clock_rate: Frequency::NINETY_KHZ,
            channels: None,
            format: FormatParams::default(),
        };
        let mut payloader = Payloader::new(spec, Vp9PacketizerMode::default());
        let mut values = ExtensionValues::default();
        values.user_values.set(42u32);
        let mut sink = Sink::default();
        payloader
            .push_sample(
                ToPayload {
                    pt: Pt::new_with_value(96),
                    rid: None,
                    wallclock: Instant::now(),
                    rtp_time: MediaTime::from_millis(1),
                    not_before: None,
                    start_of_talk_spurt: false,
                    source_sequence: None,
                    sequence_gap: 0,
                    dropped_slot: None,
                    data: vec![0; 3500].into(),
                    ext_vals: values,
                },
                1200,
                &mut sink,
            )
            .unwrap();
        assert!(sink.0.len() >= 3);
        for (index, packet) in sink.0.iter().enumerate() {
            let context = packet
                .ext_vals
                .user_values
                .get::<FramePacketization>()
                .unwrap();
            assert_eq!(context.first, index == 0);
            assert_eq!(context.last, index + 1 == sink.0.len());
            assert_eq!(packet.ext_vals.user_values.get::<u32>(), Some(&42));
        }
    }
}
