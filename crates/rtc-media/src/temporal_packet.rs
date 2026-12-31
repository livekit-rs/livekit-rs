//! Actual authenticated RTP -> fixed Go BufferBase frame-rate consumer. Each
//! independent encoding has its own parser/calculator lifetime; SVC retains all
//! spatial calculators inside its single receiving buffer.
use crate::{
    av1,
    engine::MediaEngine,
    temporal_rate::{Dd, Hevc, Vpx},
};
use rtc_core::ids::TransportId;
use str0m::{format::Codec, media::MediaPacket};
/// FrameRateCalculatorVP8 consumes the wire PictureID, including on continuation
/// packets. Reject a truncated descriptor or missing media byte like codec.VP8.
fn vp8_header(payload: &[u8]) -> Option<(u16, usize)> {
    let fields = vp8_packet_fields(payload)?;
    Some((fields.picture?, usize::from(fields.temporal)))
}

#[derive(Clone, Copy)]
pub(crate) struct Vp8Fields<'a> {
    picture: Option<u16>,
    pub temporal: u8,
    pub sync: bool,
    body: &'a [u8],
    start: bool,
}

impl Vp8Fields<'_> {
    // codec.VP8.Unmarshal uses S and the first media bit for packet-level
    // decisions. Frame reassembly separately requires the first partition.
    pub fn keyframe(&self) -> bool {
        self.start && self.body[0] & 1 == 0
    }

    pub fn dimensions(&self) -> Option<(u32, u32)> {
        crate::video_dimensions::vp8(self.keyframe(), self.body)
    }
}

pub(crate) fn vp8_packet_fields(payload: &[u8]) -> Option<Vp8Fields<'_>> {
    let (&first, rest) = payload.split_first()?;
    let start = first & 0x10 != 0;
    if first & 0x80 == 0 {
        return (!rest.is_empty()).then_some(Vp8Fields {
            picture: None, temporal: 0, sync: false, body: rest, start,
        });
    }
    let (&flags, mut rest) = rest.split_first()?;
    if flags & 0x60 == 0x40 {
        return None;
    }
    let mut picture = None;
    if flags & 0x80 != 0 {
        let (&pid, tail) = rest.split_first()?;
        rest = tail;
        picture = Some(if pid & 0x80 != 0 {
            let (&low, tail) = rest.split_first()?;
            rest = tail;
            u16::from_be_bytes([pid & 0x7f, low])
        } else {
            u16::from(pid)
        });
    }
    if flags & 0x40 != 0 {
        rest = rest.get(1..)?;
    }
    let mut temporal = 0;
    let mut sync = false;
    if flags & 0x30 != 0 {
        let (&tk, tail) = rest.split_first()?;
        rest = tail;
        if flags & 0x20 != 0 {
            temporal = tk >> 6;
            sync = start && tk & 0x20 != 0;
        }
    }
    (!rest.is_empty()).then_some(Vp8Fields { picture, temporal, sync, body: rest, start })
}

fn vp9_header(payload: &[u8]) -> Option<(u16, usize, usize)> {
    let flags = *payload.first()?;
    if flags & 0x80 == 0 {
        return None;
    }
    let byte = *payload.get(1)?;
    let picture = if byte & 0x80 != 0 {
        (u16::from(byte & 0x7f) << 8) | u16::from(*payload.get(2)?)
    } else {
        u16::from(byte)
    };
    let (spatial, temporal) = crate::dd_fallback::vp9_layer(payload)?;
    Some((picture, spatial, temporal))
}
// HEVC carries nuh_temporal_id_plus1 in the payload header.
pub(crate) fn hevc_temporal(payload: &[u8]) -> Option<u8> {
    (payload.get(1)? & 7).checked_sub(1).filter(|&t| t < 4)
}

struct Encoding {
    source: Option<u64>,
    dd_allowed: bool,
    using_dd: bool,
    calculated: bool,
    hevc: Option<Box<Hevc>>,
    vpx: [Vpx; 3],
    dd: Dd,
    parser: av1::RateParser,
}
impl Default for Encoding {
    fn default() -> Self {
        Self {
            source: None,
            dd_allowed: true,
            using_dd: true,
            calculated: false,
            hevc: None,
            vpx: Default::default(),
            dd: Default::default(),
            parser: Default::default(),
        }
    }
}
#[derive(Default)]
pub(crate) struct Receivers {
    encodings: [Encoding; 3],
    per_encoding: bool,
}
/// One received RTP packet as the temporal-rate observers see it: the DD parser
/// needs sequence plus header extensions, the VP9 calculator needs the picture
/// identifier in the payload, and both need the RTP timestamp.
pub(crate) struct PacketObs<'a> {
    clock: u32,
    paused: bool,
    pub(crate) sequence: u64,
    pub(crate) timestamp: u32,
    pub(crate) payload: &'a [u8],
    pub(crate) values: &'a str0m::rtp::ExtensionValues,
}
impl Receivers {
    pub(crate) fn remap_buffers(&mut self, from: [Option<usize>; 3]) {
        crate::layers::remap_buffers(&mut self.encodings, from);
    }

    // BufferBase recreates a negotiated DD calculator even after VP8/VP9
    // fell back to payload headers. Payload-only calculators survive the
    // restart, with the completion notification armed again.
    pub(crate) fn restart_source(&mut self, old: u64, new: u64, negotiated: bool) {
        for encoding in &mut self.encodings {
            if encoding.source != Some(old) {
                continue;
            }
            if encoding.using_dd || (negotiated && encoding.hevc.is_none()) {
                *encoding = Encoding::default();
            } else {
                encoding.source = Some(new);
                encoding.calculated = false;
            }
        }
    }

    pub(crate) fn per_encoding(&self) -> bool {
        self.per_encoding
    }
    pub(crate) fn rates(&self, spatial: usize) -> [f32; 4] {
        let (slot, inside) = if self.per_encoding {
            (spatial, 0)
        } else {
            (0, spatial)
        };
        let Some(encoding) = self.encodings.get(slot) else {
            return [0.0; 4];
        };
        if let Some(hevc) = &encoding.hevc {
            return if inside == 0 { hevc.rates } else { [0.0; 4] };
        }
        if encoding.using_dd {
            encoding.dd.rates(inside)
        } else {
            encoding.vpx.get(inside).map_or([0.0; 4], Vpx::rates)
        }
    }
    pub(crate) fn observe(
        &mut self,
        source: u64,
        slot: usize,
        per_encoding: bool,
        codec: Codec,
        packet: PacketObs<'_>,
    ) {
        let PacketObs {
            clock,
            paused,
            sequence,
            timestamp,
            payload,
            values,
        } = packet;
        if payload.is_empty() {
            return;
        } // RTP padding never disables an active DD parser.
        if slot >= 3 {
            return;
        }
        self.per_encoding = per_encoding;
        let encoding = &mut self.encodings[if per_encoding { slot } else { 0 }];
        // This identity denotes the actual authenticated native receiver lifetime,
        // not a sortable generation: SDP may pre-create a receiver before another
        // slot first becomes active. Native retirement removes its pending event.
        if encoding.source != Some(source) {
            *encoding = Encoding {
                source: Some(source),
                ..Default::default()
            };
        }
        // Like BufferBase.doFpsCalc, pause only sampling. Descriptor templates
        // received while muted are still needed by later frames.
        let sample = !paused && !encoding.calculated;
        if codec == Codec::H265 {
            if sample && let Some(temporal) = hevc_temporal(payload) {
                encoding.using_dd = false;
                encoding.calculated = encoding.hevc.get_or_insert_with(Default::default)
                    .observe(sequence as u16, timestamp, usize::from(temporal), clock);
            }
            return;
        }
        if encoding.dd_allowed {
            if values.user_values.get::<av1::RawDescriptor>().is_some() {
                encoding.using_dd = true;
                let Some(packet) = encoding.parser.parse(values, sequence) else {
                    return;
                };
                if let Some((spatial, temporal)) = packet.maximum {
                    encoding.dd.max_layer(spatial, temporal);
                }
                if sample {
                    // BufferBase parses DD first, then validates VP8 even with DD.
                    // VP8 has one spatial layer per encoding and uses the DD TID.
                    let spatial = if codec == Codec::Vp8 {
                        if str0m::rtp::Vp8Descriptor::parse(payload).is_err() {
                            return;
                        }
                        0
                    } else {
                        packet.spatial
                    };
                    encoding.dd.observe(
                        packet.frame,
                        spatial,
                        packet.temporal,
                        timestamp,
                        &packet.diffs,
                        clock,
                    );
                    encoding.calculated = encoding.dd.completed();
                }
                return;
            }
            if matches!(codec, Codec::Vp8 | Codec::Vp9) {
                // Fixed processVideoPacket disables DD only on extension-not-found. A
                // malformed present descriptor returns an error and leaves this parser live.
                encoding.dd_allowed = false;
                encoding.using_dd = false;
                encoding.vpx = Default::default();
                // Do not clear BufferBase.frameRateCalculated: original replacement after
                // completion leaves the new payload calculators cold until source restart.
            } else {
                return;
            }
        }
        if codec == Codec::Vp8 && sample {
            if let Some((picture, temporal)) = vp8_header(payload) {
                encoding.vpx[0].observe(picture, temporal, timestamp, clock);
            }
            encoding.calculated = encoding.vpx[0].completed();
        } else if codec == Codec::Vp9 && sample {
            // After restart, completed calculators need no new picture ID to report rates.
            if let Some((picture, spatial, temporal)) = vp9_header(payload)
                && let Some(rate) = encoding.vpx.get_mut(spatial)
            {
                rate.observe(picture, temporal, timestamp, clock);
            }
            encoding.calculated = encoding.vpx.iter().all(Vpx::completed);
        }
    }
    #[cfg(test)]
    pub(crate) fn test_source_ids(&self) -> [Option<u64>; 3] {
        self.encodings.each_ref().map(|encoding| encoding.source)
    }
    #[cfg(test)]
    pub(crate) fn test_using_dd(&self, slot: usize) -> bool {
        self.encodings[slot].using_dd
    }
    #[cfg(test)]
    pub(crate) fn observe_vp9_test_source(
        &mut self,
        spatial: usize,
        frame: u16,
        temporal: usize,
        timestamp: u32,
    ) {
        let e = &mut self.encodings[0];
        e.using_dd = false;
        e.dd_allowed = false;
        e.vpx[spatial].observe(frame, temporal, timestamp, 90000);
    }
}
impl MediaEngine {
    pub(crate) fn observe_temporal_packet(
        &mut self,
        tid: TransportId,
        data: &MediaPacket,
        now: std::time::Instant,
    ) {
        // Padding carries no codec observation. Original Buffer drops it before
        // codec-change and FPS parser consumers, even if its wire PT differs.
        if data.packet.payload.is_empty() {
            return;
        }

        let Some(&ui) = self.up_by_mid.get(&(tid, data.mid)) else {
            return;
        };
        let Some(up) = self.ups.get_mut(ui) else {
            return;
        };
        let per_encoding = up.rate_is_per_encoding(data.rid);
        let slot = if per_encoding {
            up.spatial_for_rid(data.rid).clamp(0, 2) as usize
        } else {
            0
        };
        let index = if per_encoding { slot } else { 0 };
        let encoding = &up.source_rates.encodings[index];
        let completed = encoding.source == Some(data.source_id) && encoding.calculated;
        up.source_rates.observe(
            data.source_id,
            slot,
            per_encoding,
            data.params.spec().codec,
            PacketObs {
                clock: data.params.spec().clock_rate.get(),
                paused: up.muted,
                sequence: *data.packet.seq_no,
                timestamp: data.packet.time.numer() as u32,
                payload: &data.packet.payload,
                values: &data.packet.header.ext_vals,
            },
        );
        // MediaTrack's OnFpsChanged revisits subscriptions made before the
        // receiver had enough pictures to measure the temporal layers.
        if !completed && up.source_rates.encodings[index].calculated {
            // The FPS estimate uses the RTP clock, but settings take effect
            // when the receiver completes the calculation, after any queue delay.
            self.on_receiver_fps_changed(ui, now);
        }
    }

    pub(crate) fn on_receiver_fps_changed(&mut self, ui: usize, now: std::time::Instant) {
        if let Some(up) = self.ups.get(ui) {
            Self::refresh_publication_limits(up, &mut self.downs, now)
                .apply(self, ui, now, false);
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn vp8_keyframe_uses_validated_partition_start_and_media_bit() {
        for (packet, expected) in [
            (&[0x11, 0][..], Some(true)),
            (&[0x91, 0xf0, 0x81, 2, 9, 0x20, 0][..], Some(true)),
            (&[0x91, 0x20, 0x60, 1][..], Some(false)),
            (&[0x81, 0x20, 0x60, 0][..], Some(false)),
            (&[0x90, 0x40, 9, 0][..], None),
            (&[0x90, 0x80, 0x81, 2][..], None),
            (&[0x10, 0][..], Some(true)),
        ] {
            assert_eq!(vp8_packet_fields(packet).map(|f| f.keyframe()), expected);
        }
    }

    #[test]
    fn vp8_dimensions_require_a_keyframe_start_after_the_extended_header() {
        let mut wire = [0x90, 0xf0, 0x81, 2, 9, 0x20, 0, 0, 0, 0x9d, 1, 0x2a, 128, 2, 104, 1];
        let size = |packet: &[u8]| vp8_packet_fields(packet)?.dimensions();
        assert_eq!(size(&wire), Some((640, 360)));
        assert_eq!(size(&wire[..15]), None);
        wire[6] = 1;
        assert_eq!(size(&wire), None);
        wire[6] = 0;
        wire[0] = 0x80;
        assert_eq!(size(&wire), None);
    }

    #[test]
    fn vp8_rate_requires_a_picture_id_and_a_complete_descriptor() {
        assert_eq!(vp8_header(&[0x80, 0x80, 7, 1]), Some((7, 0)));
        assert_eq!(
            vp8_header(&[0x90, 0xf0, 0x81, 2, 9, 0xa1, 1]),
            Some((258, 2))
        );
        assert_eq!(vp8_header(&[0x90, 0xc0, 7, 1, 1]), None);
        assert_eq!(vp8_header(&[0x90, 0xa0, 7, 0]), None);
        assert_eq!(vp8_header(&[0x90, 0x20, 0, 1]), None);
    }

    #[test]
    fn original_vp9_header_uses_wire_picture_and_actual_temporal_spatial() {
        assert_eq!(
            vp9_header(&[0xa0, 0x81, 0x23, 0x64, 0, 1]),
            Some((0x123, 2, 3))
        );
        assert_eq!(vp9_header(&[0x80, 7, 1]), Some((7, 0, 0)));
        assert_eq!(vp9_header(&[0x80, 7]), None);
        assert_eq!(vp9_header(&[0xa0, 7, 0xe0, 0, 1]), None);
        assert_eq!(vp9_header(&[0xa0, 0x81]), None);
        assert_eq!(vp9_header(&[0x20, 0]), None);
    }
}

#[cfg(test)]
mod receiver_domain_tests {
    use super::*;
    fn dd(frame: u16, attached: bool) -> str0m::rtp::ExtensionValues {
        let mut bits = Vec::new();
        let mut write = |value: u32, width: usize| {
            for shift in (0..width).rev() {
                bits.push(((value >> shift) & 1) as u8)
            }
        };
        write(3, 2);
        write(u32::from(!attached), 6);
        write(u32::from(frame), 16);
        if attached {
            write(1, 1);
            write(0, 4);
            write(0, 6);
            write(0, 5);
            write(0, 2);
            write(3, 2);
            write(2, 2);
            write(3, 2);
            write(0, 1);
            write(1, 1);
            write(0, 4);
            write(0, 1);
            write(0, 1);
            write(0, 1);
        }
        let mut raw = vec![0; bits.len().div_ceil(8)];
        for (i, bit) in bits.into_iter().enumerate() {
            raw[i / 8] |= bit << (7 - i % 8)
        }
        let mut values = str0m::rtp::ExtensionValues::default();
        values.user_values.set(av1::RawDescriptor(raw.into()));
        values
    }
    fn payload(frame: u8) -> [u8; 5] {
        [0xac, frame, 0, frame, 0x80]
    }
    fn obs<'a>(
        sequence: u64,
        timestamp: u32,
        payload: &'a [u8],
        values: &'a str0m::rtp::ExtensionValues,
    ) -> PacketObs<'a> {
        PacketObs {
            clock: 90_000,
            paused: false,
            sequence,
            timestamp,
            payload,
            values,
        }
    }
    #[test]
    fn hevc_rates_follow_the_rtp_clock() {
        let values = Default::default();
        for (clock, expected) in [(48_000, 30.0), (90_000, 56.25)] {
            let mut receivers = Receivers::default();
            for frame in 1..=61u32 {
                let mut packet = obs(u64::from(frame), frame * 1600, &[0x02, 1, 0x80], &values);
                packet.clock = clock;
                receivers.observe(7, 0, false, Codec::H265, packet);
            }
            assert_eq!(receivers.rates(0)[0], expected);
        }
    }

    #[test]
    fn vp8_dd_rejects_truncated_media_but_retains_the_template() {
        let mut receivers = Receivers::default();
        for frame in 0..24u16 {
            let values = dd(100 + frame, frame == 0);
            let payload: &[u8] = if frame < 12 { &[0x10] } else { &[0x10, 1] };
            let packet = obs(
                1000 + u64::from(frame),
                3000 + u32::from(frame) * 6000,
                payload,
                &values,
            );
            receivers.observe(7, 0, true, Codec::Vp8, packet);
            if frame == 11 {
                assert_eq!(receivers.rates(0), [0.0; 4]);
            }
        }
        assert_eq!(receivers.rates(0), [17.142857, 0.0, 0.0, 0.0]);
    }

    #[test]
    fn mute_pauses_sampling_but_keeps_the_descriptor_template() {
        let mut receivers = Receivers::default();
        for frame in 0..24u16 {
            let values = dd(100 + frame, frame == 0);
            let mut packet = obs(
                1000 + u64::from(frame),
                3000 + u32::from(frame) * 6000,
                &[0x40],
                &values,
            );
            packet.paused = frame < 12;
            receivers.observe(10, 0, false, Codec::Vp9, packet);
            if frame == 11 {
                assert_eq!(receivers.rates(0), [0.0; 4]);
            }
        }
        assert!(receivers.rates(0)[0] > 0.0);
    }

    #[test]
    fn h265_zero_temporal_id_plus_one_breaks_the_frame_run() {
        let mut receivers = Receivers::default();
        let values = Default::default();
        for frame in 0..=60u32 {
            let payload = [0x02, u8::from(frame != 23), 0x80];
            if frame == 23 {
                assert_eq!(hevc_temporal(&payload), None);
            }
            let packet = obs(u64::from(frame), frame * 3000, &payload, &values);
            receivers.observe(7, 0, false, Codec::H265, packet);
        }
        assert_eq!(receivers.rates(0), [0.0; 4]);
        for frame in 61..=84u32 {
            let packet = obs(u64::from(frame), frame * 3000, &[0x02, 1, 0x80], &values);
            receivers.observe(7, 0, false, Codec::H265, packet);
        }
        assert_eq!(receivers.rates(0), [30.0, 0.0, 0.0, 0.0]);
    }

    #[test]
    fn h265_rate_waits_for_contiguous_frames_and_resets_per_source() {
        let mut receivers = Receivers::default();
        let values = Default::default();
        let send = |rx: &mut Receivers, source, frame: u32, fragment: u64| {
            let seq = 65500 + u64::from(frame) * 2 + fragment;
            let ts = (u32::MAX - 90000).wrapping_add(frame * 3000);
            let payload = [0x62, 1 + (frame % 2) as u8, if fragment == 0 { 0x93 } else { 0x53 }];
            rx.observe(source, 1, true, Codec::H265, obs(seq, ts, &payload, &values));
        };
        for frame in 0..=60 {
            send(&mut receivers, 7, frame, 0);
            if frame != 23 {
                send(&mut receivers, 7, frame, 1);
            }
        }
        assert_eq!(receivers.rates(1), [0.0; 4]);
        send(&mut receivers, 7, 23, 1);
        assert_eq!(receivers.rates(1), [15.0, 30.0, 0.0, 0.0]);
        assert_eq!(receivers.rates(0), [0.0; 4]);
        send(&mut receivers, 8, 61, 0);
        assert_eq!(receivers.rates(1), [0.0; 4]);
    }

    #[test]
    fn valid_vp9_dd_precedes_missing_picture_id_and_malformed_present_does_not_disable_it() {
        let mut receivers = Receivers::default();
        let mut malformed = str0m::rtp::ExtensionValues::default();
        assert!(!str0m::rtp::ExtensionSerializer::parse_value(
            &av1::Serializer,
            &[0x80, 0],
            &mut malformed
        ));
        receivers.observe(
            10,
            0,
            false,
            Codec::Vp9,
            obs(999, 3000, &payload(0), &malformed),
        );
        assert!(receivers.encodings[0].dd_allowed);
        for frame in 0..12u16 {
            receivers.observe(
                10,
                0,
                false,
                Codec::Vp9,
                obs(
                    1000 + u64::from(frame),
                    3000 + u32::from(frame) * 6000,
                    &[0x40],
                    &dd(100 + frame, frame == 0),
                ),
            )
        }
        assert!(receivers.encodings[0].using_dd);
        assert!(
            receivers.rates(0)[0] > 0.0,
            "real DD metadata measures frames even though payload has no VP9 picture identifier"
        );
        assert_eq!(
            receivers.encodings[0].vpx[0].rates(),
            [0.0; 4],
            "payload calculator was never substituted"
        );
        let measured = receivers.rates(0);
        receivers.observe(
            10,
            0,
            false,
            Codec::Vp9,
            obs(2000, 100000, &[], &Default::default()),
        );
        assert_eq!(receivers.rates(0), measured, "padding cannot turn DD off");
    }
    #[test]
    fn declared_layout_selects_the_receiver_buffer_for_fps_samples() {
        use rtc_core::model::{TrackCodec, VideoLayerMode};
        let now = std::time::Instant::now();
        let mut up = crate::uptrack::svc_tests::track(now);
        up.spec.codecs.push(TrackCodec {
            mime_type: up.mime.clone(),
            layer_mode: VideoLayerMode::from_i32(99),
            ..Default::default()
        });
        up.sdp_rids = vec!["q".into(), "h".into(), "f".into()];
        up.rebuild_layers(now);
        for frame in 0..64u16 {
            for (rid, step) in [("q", 18000), ("h", 6000), ("f", 3000)] {
                let rid = Some(rid.into());
                let slot = up.spatial_for_rid(rid) as usize;
                let per_encoding = up.rate_is_per_encoding(rid);
                up.source_rates.observe(
                    100 + slot as u64,
                    slot,
                    per_encoding,
                    Codec::Vp9,
                    obs(
                        u64::from(frame),
                        u32::from(frame) * step,
                        &payload(frame as u8),
                        &Default::default(),
                    ),
                );
            }
        }
        assert_eq!([0, 1, 2].map(|s| up.temporal_rates(s)[0]), [5.0, 15.0, 30.0]);
        assert_eq!(up.svc_temporal_cap_for_spatial(1, 15), 0);
        for mime in ["video/VP9", "video/AV1", "video/VP8", "video/H265"] {
            up.mime = mime.into();
            up.spec.codecs[0].mime_type = up.mime.clone();
            up.spec.codecs[0].layer_mode = VideoLayerMode::MultipleSpatialLayersPerStream;
            assert!(!up.rate_is_per_encoding(Some("f".into())));
            up.spec.codecs[0].layer_mode = VideoLayerMode::OneSpatialLayerPerStream;
            assert!(up.rate_is_per_encoding(Some("f".into())));
        }
    }

    #[test]
    fn rid_expansion_moves_buffer_history_but_requires_fresh_activity() {
        let now = std::time::Instant::now();
        let mut up = crate::uptrack::svc_tests::track(now);
        up.renegotiate_receiver(vec!["q".into(), "f".into()], false, now);
        for frame in 0..64u8 {
            for (slot, step) in [6000, 3000].into_iter().enumerate() {
                up.source_rates.observe(
                    10 + slot as u64,
                    slot,
                    true,
                    Codec::Vp9,
                    obs(1 + u64::from(frame), 3000 + u32::from(frame) * step,
                        &payload(frame), &Default::default()),
                );
            }
        }
        assert_eq!(up.temporal_rates(1)[0], 30.0);
        let report = str0m::rtp::rtcp::SenderInfo {
            ssrc: 43.into(),
            ntp_time: std::time::UNIX_EPOCH + std::time::Duration::from_secs(10),
            rtp_time: str0m::media::MediaTime::from_90khz(9000),
            sender_packet_count: 64,
            sender_octet_count: 6400,
        };
        up.publisher_reports[1] = Some((report, now));
        up.one_dd.observe_frame_source(1, 43, Some(report));
        up.observe_layer_count(0, 7, now);
        up.observe_layer_count(1, 7, now);
        assert_eq!(up.available(now), [true, true, false]);
        // Adding h keeps q at S0 but replaces f at S1.
        up.renegotiate_receiver(vec!["q".into(), "h".into(), "f".into()], false, now);
        assert_eq!(up.temporal_rates(2)[0], 30.0);
        assert_eq!(up.temporal_rates(1), [0.0; 4]);
        assert_eq!(up.temporal_rates(0)[0], 15.0);
        assert_eq!(up.source_rates.test_source_ids(), [Some(10), None, Some(11)]);
        assert_eq!(up.publisher_reports[1], None);
        assert_eq!(up.publisher_reports[2], Some((report, now)));
        assert_eq!(up.one_dd.get_report(1), None);
        assert_eq!(up.one_dd.get_report(2), Some(report));
        assert_eq!(up.available(now), [true, false, false]);
        // Polling the moved f stream must not replay its previous packets.
        up.observe_layer_count(2, 7, now);
        assert_eq!(up.available(now), [true, false, false]);
        // Even the same cumulative count belongs to a different encoding.
        up.observe_layer_count(1, 7, now);
        assert_eq!(up.available(now), [true, true, false]);
        up.observe_layer_count(2, 8, now);
        assert_eq!(up.available(now), [true; 3]);
        up.reset_stream_trackers();
        up.observe_stream_count(2, (42, 8), now);
        assert_eq!(up.available(now), [false, false, true]);
    }

    #[test]
    fn three_independent_rid_domains_keep_rates_when_a_precreated_receiver_replaces_one_slot() {
        let mut receivers = Receivers::default();
        for frame in 0..64u16 {
            for (slot, step) in [18000, 6000, 3000].into_iter().enumerate() {
                receivers.observe(
                    100 + slot as u64,
                    slot,
                    true,
                    Codec::Vp9,
                    obs(
                        1000 + u64::from(frame),
                        3000 + u32::from(frame) * step,
                        &payload(frame as u8),
                        &Default::default(),
                    ),
                )
            }
        }
        assert_eq!(receivers.rates(0), [5.0, 0.0, 0.0, 0.0]);
        assert_eq!(receivers.rates(1), [15.0, 0.0, 0.0, 0.0]);
        assert_eq!(receivers.rates(2), [30.0, 0.0, 0.0, 0.0]);
        for frame in 0..64u16 {
            receivers.observe(
                50,
                0,
                true,
                Codec::Vp9,
                obs(
                    2000 + u64::from(frame),
                    3000 + u32::from(frame) * 1500,
                    &payload(frame as u8),
                    &Default::default(),
                ),
            )
        }
        assert_eq!(
            receivers.rates(0),
            [60.0, 0.0, 0.0, 0.0],
            "a fresh actual receiver may have a numerically older pre-created identity"
        );
        assert_eq!(receivers.rates(1), [15.0, 0.0, 0.0, 0.0]);
        assert_eq!(receivers.rates(2), [30.0, 0.0, 0.0, 0.0]);
    }
    #[test]
    fn vp9_restart_reannounces_completed_rates_without_a_picture_id() {
        let values = Default::default();
        for layers in [2u8, 3] {
            let mut rx = Receivers::default();
            for frame in 0..24u8 {
                for spatial in 0..layers {
                    let data = [0xac, frame, spatial << 1, frame, 0x80];
                    let seq = 1000 + u64::from(frame * layers + spatial);
                    let ts = 3000 + u32::from(frame) * 6000;
                    rx.observe(10, 0, false, Codec::Vp9, obs(seq, ts, &data, &values));
                }
            }
            assert_eq!(rx.encodings[0].calculated, layers == 3);
            rx.restart_source(10, 11, false);
            assert!(!rx.encodings[0].calculated);
            let data = [0x0c, 0x80];
            for paused in [true, false] {
                let mut packet = obs(1, 3000, &data, &values);
                packet.paused = paused;
                rx.observe(11, 0, false, Codec::Vp9, packet);
                assert_eq!(rx.encodings[0].calculated, !paused && layers == 3);
                assert_eq!(rx.rates(0)[0], 15.0);
            }
        }
    }

    #[test]
    fn payload_rate_restart_uses_negotiation_even_after_dd_fallback() {
        let values = Default::default();
        for codec in [Codec::Vp8, Codec::Vp9, Codec::H265] {
            for negotiated in [true, false] {
                let mut rx = Receivers::default();
                let send = |rx: &mut Receivers, source, step: u32| {
                    for n in 0..72u8 {
                        let vp8 = [0x90, 0x80, n, 1];
                        let vp9 = payload(n);
                        let data: &[u8] = match codec {
                            Codec::Vp8 => &vp8,
                            Codec::Vp9 => &vp9,
                            _ => &[2, 1, 0x80],
                        };
                        let packet = obs(1000 + u64::from(n), 3000 + u32::from(n) * step, data, &values);
                        rx.observe(source, 0, true, codec, packet);
                    }
                };
                send(&mut rx, 10, 6000);
                assert_eq!(rx.rates(0)[0], 15.0);
                rx.restart_source(10, 11, negotiated);
                let reset = negotiated && codec != Codec::H265;
                assert_eq!(rx.rates(0)[0], if reset { 0.0 } else { 15.0 });
                send(&mut rx, 11, 3000);
                assert_eq!(rx.rates(0)[0], if reset { 30.0 } else { 15.0 });
            }
        }
    }

    #[test]
    fn dd_restart_clears_rates_before_media_and_preserves_other_sources() {
        let mut receivers = Receivers::default();
        let sample = |rx: &mut Receivers, source, slot, interval| {
            for frame in 0..12u16 {
                let values = dd(100 + frame, frame == 0);
                let packet = obs(
                    1000 + u64::from(frame),
                    3000 + u32::from(frame) * interval,
                    &[0x40],
                    &values,
                );
                rx.observe(source, slot, true, Codec::Av1, packet);
            }
        };
        sample(&mut receivers, 10, 0, 6000u32);
        sample(&mut receivers, 11, 1, 3000u32);
        let sibling = receivers.rates(1);
        assert!(sibling[0] > 0.0);
        assert_eq!(receivers.rates(0)[0], 17.142857);
        receivers.restart_source(10, 12, true);
        assert_eq!(receivers.rates(0), [0.0; 4]);
        assert_eq!(receivers.rates(1), sibling);
        sample(&mut receivers, 12, 0, 3000u32);
        receivers.restart_source(10, 12, true);
        assert_eq!(receivers.rates(0), sibling);
    }

    #[test]
    fn completed_dd_to_payload_replacement_retains_original_buffer_completion_gate() {
        let mut receivers = Receivers::default();
        for frame in 0..12u16 {
            receivers.observe(
                10,
                0,
                false,
                Codec::Vp9,
                obs(
                    1000 + u64::from(frame),
                    3000 + u32::from(frame) * 6000,
                    &[0x40],
                    &dd(100 + frame, frame == 0),
                ),
            )
        }
        assert!(receivers.encodings[0].calculated);
        for frame in 12..76u16 {
            receivers.observe(
                10,
                0,
                false,
                Codec::Vp9,
                obs(
                    1000 + u64::from(frame),
                    3000 + u32::from(frame) * 6000,
                    &payload(frame as u8),
                    &Default::default(),
                ),
            )
        }
        assert!(!receivers.encodings[0].using_dd);
        assert_eq!(
            receivers.rates(0),
            [0.0; 4],
            "fixed BufferBase swaps calculators but does not reset frameRateCalculated on DD disappearance"
        );
        receivers.observe(
            10,
            0,
            false,
            Codec::Vp9,
            obs(3000, 500000, &[0x40], &dd(200, true)),
        );
        assert!(
            !receivers.encodings[0].dd_allowed,
            "later extension does not reenable a disabled parser before source restart"
        );
    }
}
