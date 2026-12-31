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

        // Keep source packet boundaries for retransmission. Fall back to
        // packetizing the entire frame if any source packet exceeds the MTU.
        let original = ext_vals.user_values.get::<crate::media::H26xFragments>()
            .filter(|parts| h26x && parts.0.iter().all(|p| !p.payload.is_empty() && p.payload.len() <= mtu))
            .cloned();
        if h26x {
            ext_vals.user_values.remove::<crate::media::H26xFragments>();
        }
        let fragments = ext_vals.user_values.get::<crate::media::Vp8Fragments>();
        let mut sources = Vec::new();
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
        } else if let Some(parts) = &original {
            parts.0.iter().enumerate().map(|(index, part)| {
                sources.push((part.received, parts.0.len() - 1 - index));
                part.payload.to_vec()
            }).collect()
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
            let marker = if let Some(parts) = &original {
                parts.0[idx].marker
            } else {
                self.pack.is_marker(data.as_slice(), previous_data, last)
                    || (self.pack.marks_talkspurt() && start_of_talk_spurt)
            };

            let seq_no = sink.next_seq_no();

            let mut nackable = self.pack.nackable();

            let mut pkt_ext_vals = ext_vals.clone();
            // FlexFEC latches key status from the parameter set onward.
            // Never backdate the frame flag to earlier packets such as SEI.
            if original.as_ref().is_some_and(|parts| !parts.0[idx].key_frame) {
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
                    let capture = if let Some(parts) = &original {
                        parts.0[idx].capture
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
            let parts = units.map(|unit| crate::media::H26xFragment {
                payload: [unit, 1, 2].into(),
                received: now,
                capture: None,
                marker: unit == units[2],
                key_frame: unit == units[1],
            });
            let mut values = ExtensionValues::default();
            values.user_values.set(crate::media::H26xForwarding);
            values.user_values.set(crate::media::H26xFragments(parts.into()));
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
                data: units.into_iter().flat_map(|u| [0, 0, 0, 1, u, 1, 2]).collect::<Vec<_>>().into(),
                ext_vals: values,
            }, 1200, &mut sink).unwrap();
            let flags: Vec<_> = sink.0.iter().map(|packet| {
                packet.ext_vals.user_values.get::<crate::FecKeyFrame>().is_some()
            }).collect();
            assert_eq!(flags, [false, true, false], "{codec:?}");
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
            ends: [Some(2), Some(4), Some(6)],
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
                        data: vec![0x80, 0, 0x81, 0, 0x82, 0, 0xc2, 2, 2, 2, 0xc2].into(),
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
