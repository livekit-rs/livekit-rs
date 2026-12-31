// Copyright 2026 livekit-rs contributors. Apache-2.0.
// Keyframe semantics follow pinned mediatransportutil pkg/codec/keyframe.go;
// its AV1 routine credits Juliusz Chroboczek and the Galene SFU.
//! Fixed Go Buffer parser lifetime and per-DownTrack DD selector retirement.
//! Missing descriptors and malformed present descriptors are different inputs.
use crate::{engine::MediaEngine, forward_timing::ForwardingAdmissions};
use rtc_core::{ids::TransportId, media_api::MediaEvent, model::StreamState};
use std::time::Instant;
use str0m::{format::Codec, media::MediaPacket, rtp::RtpWrite};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum Input {
    Padding,
    Descriptor,
    Missing,
}
#[derive(Default)]
pub(crate) struct Source {
    identity: Option<u64>,
    engaged: bool,
    vp9_disabled: bool,
    sequences: PaddingSequences,
}
// Fixed Buffer.snRangeMap excludes only in-order padding source slots. Its
// 100 closed ranges plus one open range retain late unknown holes exactly.
#[derive(Default)]
struct PaddingSequences {
    ranges: std::collections::VecDeque<PaddingRange>,
}
struct PaddingRange {
    start: u64,
    end: Option<u64>,
    offset: u64,
}
impl PaddingSequences {
    fn exclude(&mut self, sequence: u64) -> Option<()> {
        if self.ranges.is_empty() {
            self.ranges.push_back(PaddingRange {
                start: 0,
                end: None,
                offset: 0,
            });
        }
        let open = self.ranges.back_mut()?;
        if open.start > sequence {
            return None;
        }
        let new_offset = open.offset.wrapping_add(1);
        if open.start == sequence {
            open.start = sequence.wrapping_add(1);
            open.offset = new_offset;
            return Some(());
        }
        open.end = Some(sequence.wrapping_sub(1));
        self.ranges.push_back(PaddingRange {
            start: sequence.wrapping_add(1),
            end: None,
            offset: new_offset,
        });
        while self.ranges.len() > 101 {
            self.ranges.pop_front();
        }
        Some(())
    }
    fn translate(&self, sequence: u64) -> Option<u64> {
        if self.ranges.is_empty() {
            return Some(sequence);
        }
        let open = self.ranges.back()?;
        if sequence >= open.start {
            return Some(sequence.wrapping_sub(open.offset));
        }
        self.ranges
            .iter()
            .rev()
            .find(|range| sequence >= range.start && range.end.is_some_and(|end| sequence <= end))
            .map(|range| sequence.wrapping_sub(range.offset))
    }
}
impl Source {
    pub(crate) fn filtered_sequence(&self, sequence: u64) -> Option<u64> {
        self.sequences.translate(sequence)
    }

    pub(crate) fn normalize_sequence(
        &mut self,
        source: u64,
        sequence: u64,
        padding: bool,
        out_of_order: bool,
    ) -> Option<u64> {
        if self.identity != Some(source) {
            *self = Self {
                identity: Some(source),
                ..Default::default()
            };
        }
        if padding && !out_of_order {
            self.sequences.exclude(sequence)?;
            return None;
        }
        self.sequences.translate(sequence)
    }
    pub(crate) fn engaged(&self) -> bool {
        self.engaged
    }
    pub(crate) fn uses_vp9_payload(&self) -> bool {
        self.vp9_disabled
    }
    pub(crate) fn observe(
        &mut self,
        source: u64,
        codec: Codec,
        configured: bool,
        present: bool,
        nonempty: bool,
    ) -> Input {
        if self.identity != Some(source) {
            *self = Self {
                identity: Some(source),
                ..Default::default()
            };
        }
        if !nonempty {
            return Input::Padding;
        }
        self.engaged |= configured || codec == Codec::Av1;
        if codec == Codec::Vp9 && self.vp9_disabled {
            return Input::Missing;
        }
        if configured && present {
            return Input::Descriptor;
        }
        if configured && codec == Codec::Vp9 {
            self.vp9_disabled = true;
        }
        Input::Missing
    }
}
#[derive(Default)]
pub(crate) struct Selector {
    identity: Option<(u64, Codec)>,
    pub(crate) disabled: bool,
}
impl Selector {
    pub(crate) fn sync(&mut self, source: u64, codec: Codec, configured: bool) {
        if self.identity != Some((source, codec)) {
            self.identity = Some((source, codec));
            self.disabled = !configured;
        }
    }
}
/// The dependency-descriptor pipeline a received packet entered: which codec's
/// descriptors to parse and whether DD feedback is negotiated on its transport.
#[derive(Clone, Copy, Debug)]
pub(crate) struct DdPipeline {
    pub(crate) codec: Codec,
    pub(crate) negotiated: bool,
}

#[derive(Clone, Copy, Debug)]
pub(crate) struct Payload<'a> {
    resolutions: &'a [u8],
    pub(crate) spatial: i32,
    pub(crate) temporal: u8,
    key: bool,
    flags: u8,
    switching_up: bool,
}
impl Payload<'_> {
    fn relevant_drop(&self, codec: Codec, trigger: bool, was_active: bool, current: i32) -> bool {
        // The first missing descriptor is still judged by the DD selector.
        if trigger {
            return was_active;
        }
        match codec {
            // VP9.Select returns before setting IsRelevant while waiting for
            // a keyframe. Once locked, filtered SVC packets share the SSRC.
            Codec::Vp9 => was_active || current >= 0,
            // Simulcast.Select ignores other encodings. A selected layer held
            // by PauseOnDowngrade still goes through RTPMunger.
            Codec::Av1 => current >= 0 && self.spatial == current,
            _ => false,
        }
    }


    pub(crate) fn keyframe_sizes<'a>(
        &self,
        sizes: &'a mut [(u32, u32); 3],
    ) -> Option<&'a [(u32, u32)]> {
        let count = self.resolutions.len() / 4;
        if !self.key || count == 0 || count > sizes.len() {
            return None;
        }
        for (size, row) in sizes.iter_mut().zip(self.resolutions.chunks_exact(4)) {
            *size = (
                u32::from(u16::from_be_bytes([row[0], row[1]])),
                u32::from(u16::from_be_bytes([row[2], row[3]])),
            );
        }
        Some(&sizes[..count])
    }
}

fn skip(data: &[u8], index: &mut usize, n: usize) -> Option<()> {
    *index = index.checked_add(n)?;
    (*index <= data.len()).then_some(())
}
fn byte(data: &[u8], index: &mut usize) -> Option<u8> {
    let v = *data.get(*index)?;
    *index += 1;
    Some(v)
}
// VP9 descriptor length validation; selector decisions remain in the
// existing fixed-Go spatial-first VP9 consumer. Source bytes are never changed.
pub(crate) fn vp9(data: &[u8]) -> Option<Payload<'_>> {
    // Without a dependency descriptor the payload supplies the SFU layer.
    vp9_payload(data).filter(|p| {
        p.spatial <= crate::layers::MAX_SPATIAL
            && i32::from(p.temporal) <= crate::layers::MAX_TEMPORAL
    })
}

fn vp9_payload(data: &[u8]) -> Option<Payload<'_>> {
    let flags = *data.first()?;
    let mut i = 1;
    if flags & 0x80 != 0 {
        let pid = byte(data, &mut i)?;
        if pid & 0x80 != 0 {
            skip(data, &mut i, 1)?;
        }
    }
    let mut spatial = 0;
    let mut temporal = 0;
    let mut switching_up = false;
    if flags & 0x20 != 0 {
        let layer = byte(data, &mut i)?;
        spatial = i32::from((layer >> 1) & 7);
        temporal = layer >> 5;
        switching_up = layer & 0x10 != 0;
        if flags & 0x10 == 0 {
            skip(data, &mut i, 1)?;
        }
    }
    if flags & 0x50 == 0x50 {
        let mut done = false;
        for _ in 0..3 {
            if byte(data, &mut i)? & 1 == 0 {
                done = true;
                break;
            }
        }
        if !done {
            return None;
        }
    }
    let mut resolutions = &data[..0];
    if flags & 2 != 0 {
        let ss = byte(data, &mut i)?;
        if ss & 0x10 != 0 {
            let start = i;
            skip(data, &mut i, 4 * (usize::from(ss >> 5) + 1))?;
            resolutions = &data[start..i];
        }
        if ss & 8 != 0 {
            let n = byte(data, &mut i)?;
            for _ in 0..n {
                let group = byte(data, &mut i)?;
                skip(data, &mut i, usize::from((group >> 2) & 3))?;
            }
        }
    }
    // Pion VP9Packet.Unmarshal accepts spatial IDs 0..4 and all three TID bits.
    if spatial >= 5 || i >= data.len() {
        return None;
    }
    let body = &data[i..];
    let beginning = flags & 8 != 0;
    let key = beginning
        && body.first().is_some_and(|b| {
            b & 0xc0 == 0x80
                && if (b >> 4) & 3 != 3 {
                    b & 0x0c == 0
                } else {
                    b & 6 == 0
                }
        });
    Some(Payload {
        resolutions,
        spatial,
        temporal,
        key,
        flags,
        switching_up,
    })
}
// Match mediatransportutil/codec/keyframe.go for BufferBase's seeder.
// Decoder random access (IDR) and reception of parameter sets are distinct.
pub(crate) fn h264_seed(payload: &[u8]) -> bool {
    let Some((&header, rest)) = payload.split_first() else { return false };
    let kind = header & 31;
    match kind {
        7 => true,
        28 | 29 => rest.first().is_some_and(|fu| fu & 0x9f == 0x87),
        24..=27 => {
            let offset = match kind {
                26 => 3,
                27 => 4,
                _ => 0,
            };
            let mut units = if kind == 24 { rest } else { rest.get(2..).unwrap_or_default() };
            while let [hi, lo, body @ ..] = units {
                let size = usize::from(u16::from_be_bytes([*hi, *lo]));
                if size <= offset || size > body.len() {
                    return false;
                }
                if body[offset] & 31 == 7 {
                    return true;
                }
                units = &body[size..];
            }
            false
        }
        _ => false,
    }
}

pub(crate) fn h265_seed(payload: &[u8]) -> bool {
    let [first, _, rest @ ..] = payload else { return false };
    let parameter = |byte: &u8| matches!((byte >> 1) & 63, 33 | 34);
    match (first >> 1) & 63 {
        48 => {
            let mut units = rest;
            while let [hi, lo, body @ ..] = units {
                if body.first().is_some_and(parameter) {
                    return true;
                }
                let size = usize::from(u16::from_be_bytes([*hi, *lo]));
                let Some(tail) = body.get(size..) else { return false };
                units = tail;
            }
            false
        }
        // Upstream applies the same NAL type mask to the FU header.
        49 => rest.first().is_some_and(parameter),
        _ => parameter(first),
    }
}

pub(crate) fn vp9_key(data: &[u8]) -> bool {
    // With DD, BufferBase takes the layer from DD and only inspects the
    // VP9 payload for a keyframe. Its TID/SID never index the SFU ladder.
    vp9_payload(data).is_some_and(|payload| payload.key)
}

pub(crate) fn vp9_layer(data: &[u8]) -> Option<(usize, usize)> {
    vp9(data).map(|p| (p.spatial as usize, usize::from(p.temporal)))
}

// Fixed mediatransportutil codec.IsAV1KeyFrame: N alone is insufficient. The
// packet must contain the sequence header and a KEY_FRAME frame/header OBU.
pub(crate) fn av1_key(data: &[u8]) -> bool {
    if data.len() < 2 || data[0] & 0x88 != 8 {
        return false;
    }
    let w = usize::from((data[0] >> 4) & 3);
    let mut offset = 1;
    let mut index = 0;
    loop {
        let Some(tail) = data.get(offset..) else {
            return false;
        };
        let (obu, len, truncated) = if w == index + 1 {
            (tail, tail.len(), false)
        } else {
            let mut pos = 0;
            let mut length = 0usize;
            let mut complete = false;
            while pos < 4 {
                let Some(&v) = tail.get(pos) else {
                    return false;
                };
                length |= usize::from(v & 127) << (pos * 7);
                pos += 1;
                if v & 128 == 0 {
                    complete = true;
                    break;
                }
            }
            if !complete {
                return false;
            }
            if let Some(end) = pos.checked_add(length).filter(|end| *end <= tail.len()) {
                (&tail[pos..end], end, false)
            } else {
                (&tail[pos..], tail.len(), true)
            }
        };
        let Some(&head) = obu.first() else {
            return false;
        };
        let kind = (head >> 3) & 7;
        if index == 0 {
            if kind != 1 {
                return false;
            }
        } else if kind == 3 || kind == 6 {
            return obu.get(1).is_some_and(|b| b & 0xe0 == 0);
        }
        if truncated || index >= w {
            return false;
        }
        offset += len;
        index += 1;
    }
}
impl MediaEngine {
    pub(crate) fn on_dd_payload_packet(
        &mut self,
        tid: TransportId,
        data: &MediaPacket,
        now: Instant,
        pipeline: DdPipeline,
        missing: bool,
        dd_layer: Option<(i32, u8)>,
    ) {
        let DdPipeline {
            codec,
            negotiated: configured,
        } = pipeline;
        let dequeued = Instant::now();
        let Some(&ui) = self.up_by_mid.get(&(tid, data.mid)) else {
            return;
        };
        let bitrate = self.ups.get(ui).map_or(0, |up| up.source_bitrate(data.rid));
        let source_window = self.transports.get_mut(&tid).and_then(|t| {
            t.rtc.direct_api().stream_rx_by_mid(data.mid, data.rid)
                .map(|stream| {
                    stream.video_source_window(self.cfg.rtc.packet_buffer_size_video, bitrate, *data.packet.seq_no)
                })
        });
        let packet = &data.packet;
        let blank = packet.payload.is_empty();
        // With DD still parsed by its Buffer, original VP9.Select receives a
        // nil VP9 payload header. A retired selector cannot invent that header
        // just because the raw wire payload is available to this engine.
        if codec == Codec::Vp9 && !missing {
            return;
        }
        let mut info = if blank {
            Payload {
                resolutions: &[],
                spatial: 0,
                temporal: 0,
                key: false,
                flags: 0,
                switching_up: false,
            }
        } else {
            match codec {
                Codec::Vp9 => {
                    let Some(v) = vp9(&packet.payload) else {
                        return;
                    };
                    v
                }
                Codec::Av1 => Payload {
                    resolutions: &[],
                    spatial: 0,
                    temporal: 0,
                    key: av1_key(&packet.payload),
                    flags: 0,
                    switching_up: false,
                },
                _ => return,
            }
        };
        let observation = packet.forwarding_observation().map(|mut v| {
            let layer = dd_layer.unwrap_or((info.spatial, info.temporal));
            v.spatial = Some(layer.0 as u8);
            v.temporal = Some(layer.1);
            v
        });
        let mut admissions = ForwardingAdmissions::new(observation.as_slice());
        let mut limits = crate::forward::LayerChanges::default();
        let mut changed = false;
        let mut want_pli = [false; 3];
        {
            let Self {
                ups,
                downs,
                transports,
                events,
                dirty,
                cfg,
                io,
                ..
            } = self;
            let Some(up) = ups.get_mut(ui) else {
                return;
            };
            if missing && !blank {
                let ssrc_spatial = up.spatial_for_rid(data.rid);
                let ssrc_changed = up.observe_layer_ssrc(ssrc_spatial, *packet.header.ssrc, 0);
                let first_start = !up.started;
                if first_start {
                    up.started = true;
                }
                if first_start || ssrc_changed {
                    events.push(MediaEvent::TrackMediaStarted {
                        participant: up.publisher.clone(),
                        transport: tid,
                        track_sid: up.sid.clone(),
                        mime_type: up.mime.clone(),
                        layers: up.layers.clone(),
                    });
                }
                if codec == Codec::Vp9 {
                    up.svc = true;
                    up.observe_vp9_packet_layer(info.spatial, now);
                    // Without DD, BufferBase reads the VP9 scalability structure
                    // on keyframes before the subscriber selects this packet.
                    if let Some(sizes) = info.keyframe_sizes(&mut [(0, 0); 3]) {
                        let multiple = crate::video_dimensions::multiple_spatial_layers(
                            &up.spec.codecs, &up.mime,
                        );
                        limits = Self::observe_video_sizes(
                            up, downs, events, info.spatial, multiple,
                            sizes,
                            transports.get(&tid).is_some_and(|t| t.spec.one_shot), now,
                        );
                    }
                } else {
                    up.observe_missing_av1_dd();
                    // Once SVC starts the SSRC counter covers every layer.
                    // Count descriptor-free S0 directly instead of polling it.
                    if up.ordinary_av1_base() && up.svc && !up.muted && !up.frame_tracking_eligible() {
                        up.observe_packet_delta(0, 1, now);
                    }
                }
                // ReceiverBase charges the full logical RTP packet for either codec.
                up.on_frame(
                    info.spatial,
                    None,
                    usize::from(info.temporal),
                    data.logical_rtp_bytes,
                    now,
                );
            }
            if up.muted {
                limits.apply(self, ui, now, false);
                return;
            }
            let available = up.available(now);
            let configured_layers = up.configured_layers();
            let max_layer = up.spatial_for_rid(data.rid);
            if codec == Codec::Av1 {
                info.spatial = max_layer;
            }
            let base_buffer_only = up.base_buffer_only();
            for &di in &up.subscribers {
                let Some(d) = downs.get_mut(di) else {
                    continue;
                };
                if !crate::forward::downtrack_writable(d, transports) {
                    continue;
                }
                d.dd_fallback.sync(data.source_id, codec, configured);
                if !missing && !d.dd_fallback.disabled {
                    continue;
                }
                if blank && codec == Codec::Vp9 && d.dd_fallback.disabled {
                    continue;
                }

                let (Some(target), Some(mid)) = (d.transport, d.mid) else {
                    continue;
                };
                if d.refresh_up_target(available, configured_layers, up)
                    && let Some(t) = transports.get_mut(&target)
                {
                    d.sync_selector_state(t, mid);
                }
                if d.target < 0 {
                    continue;
                }
                let Some(t) = transports.get_mut(&target) else {
                    continue;
                };
                if !t.usable() || !t.can_send(mid) {
                    continue;
                }
                let out_pt = {
                    let Some(w) = t.rtc.writer(mid) else {
                        continue;
                    };
                    if blank {
                        d.last_pt
                            .map(|(_, pt)| pt)
                            .filter(|pt| {
                                w.payload_params().any(|params| {
                                    params.pt() == *pt && params.spec().codec == codec
                                })
                            })
                            .or_else(|| {
                                w.payload_params()
                                    .find(|params| params.spec().codec == codec)
                                    .map(|params| params.pt())
                            })
                    } else {
                        w.match_params(data.params)
                            .filter(|pt| w.payload_params().any(|params| params.pt() == *pt))
                    }
                };
                let Some(out_pt) = out_pt else {
                    continue;
                };
                let trigger = missing && !d.dd_fallback.disabled;
                if trigger {
                    d.dd_fallback.disabled = true;
                }
                if !d.accepts_packet_order(data.received_out_of_order) {
                    continue;
                }
                let Some(source) = d.plan_svc_source(
                    *packet.header.ssrc,
                    packet.time,
                    (!up.one_dd_incomplete_sr()).then_some(packet.header.timestamp),
                    packet.timestamp,
                ) else {
                    continue;
                };
                let before = (d.current, d.forwarded_temporal_cap());
                let was_active = d.current >= 0;
                let max_temporal = d.forwarded_temporal_limit(up);
                let mut marker = packet.header.marker;
                let selected = if trigger {
                    false
                } else {
                    match codec {
                        Codec::Vp9 => {
                            let (forward, end) = d.on_vp9_packet(
                                info.spatial,
                                info.temporal,
                                info.key,
                                max_temporal,
                                info.flags,
                                info.switching_up,
                            );
                            marker |= end;
                            forward
                        }
                        Codec::Av1 => matches!(
                            d.on_frame(info.spatial, info.key, now),
                            crate::downtrack::Forward::Send { .. }
                        ),
                        _ => false,
                    }
                };
                changed |= before != (d.current, d.forwarded_temporal_cap());
                if d.take_layer_pli(now) {
                    want_pli[d.target.clamp(0, 2) as usize] = true;
                }
                // Irrelevant packets must not advance the output clock or
                // reserve padding in a different layer's sequence space.
                if !selected && !info.relevant_drop(codec, trigger, was_active, d.current) {
                    continue;
                }
                let mut direct = t.rtc.direct_api();
                let Some(stream) = direct.stream_tx_by_mid(mid, None) else {
                    continue;
                };
                stream.set_rtx_max_spatial(d.rtx_max_spatial());
                let starting = d.av1_packet_sequences.needs_fallback_start(selected, was_active);
                if selected {
                    d.commit_svc_source(source, *packet.seq_no, || {
                        *stream.next_source_seq_no(*packet.seq_no)
                    });
                }
                let late = d.av1_packet_sequences.is_late(*packet.seq_no);
                let Some(slot) = d.av1_packet_sequences.translate(*packet.seq_no, selected) else {
                    continue;
                };
                let time = d.out_original_packet_time(packet.time, packet.timestamp, late);
                // The sender-side FlexFEC encoder needs the frame flag of each packet it protects;
                // the stream borrow owns the transport until the writes are done, so the timestamp is
                // recorded here and handed over below (`pkg/sfu/downtrack.go:1140`).
                let mut forwarded_media = false;
                match slot {
                    crate::av1::PacketSlot::Media(sequence) if selected => {
                        let mut extensions = packet.header.ext_vals.clone();
                        if info.key {
                            extensions.user_values.set(str0m::FecKeyFrame);
                        }
                        if d.spec.strip_packet_trailer {
                            extensions.user_values.set(crate::packet_trailer::filter(codec));
                        }
                        if let Some(window) = &source_window {
                            extensions.user_values.set(window.clone());
                        }
                        extensions.rtx_source_spatial = if up.svc {
                            dd_layer.map_or(info.spatial, |layer| layer.0)
                        } else {
                            max_layer
                        }
                        .max(0) as u8;
                        let nackable = extensions.rtx_source_spatial == 0 || !base_buffer_only;
                        extensions.mid = None;
                        extensions.rid = None;
                        extensions.rid_repair = None;
                        extensions.transport_cc = None;
                        extensions.abs_send_time = None;
                        extensions.user_values.remove::<crate::av1::RawDescriptor>();
                        extensions
                            .user_values
                            .remove::<crate::av1::OutPacketDescriptor>();
                        extensions.play_delay_min = None;
                        extensions.play_delay_max = None;
                        if let Some((min, max)) = t.spec.effective_playout_delay(cfg.playout_delay)
                        {
                            extensions.play_delay_min =
                                Some(str0m::media::MediaTime::from_millis(u64::from(min)));
                            extensions.play_delay_max =
                                Some(str0m::media::MediaTime::from_millis(u64::from(max)));
                        }
                        if !blank {
                            d.media_sent(data.params.pt(), out_pt);
                            if !late {
                                let ssrc = *packet.header.ssrc;
                                stream.set_publisher_clock(ssrc, packet.time, time, up.publisher_report(ssrc));
                            }
                        }
                        stream.write_rtp(
                            RtpWrite::new(
                                out_pt,
                                sequence.into(),
                                time.numer() as u32,
                                packet.timestamp,
                                packet.payload.clone(),
                            )
                            .marker(marker)
                            .ext_vals(extensions)
                            .csrc(&packet.header.csrc[..packet.header.csrc_count])
                            .nackable(nackable),
                        );
                        if codec == Codec::Av1 && !blank {
                            // Go switches to Null.SelectTemporal after DD loss.
                            // Commit the target on admitted media, never on
                            // the missing-DD trigger or a padded sequence gap.
                            d.commit_unfiltered_temporal(max_temporal);
                            changed |= before.1 != max_temporal;
                        }
                        if info.key {
                            // Go DownTrack.WriteRTP: a forwarded keyframe packet ends
                            // the FlagStopRTXOnPLI throttle.
                            if stream.nack_throttled() {
                                tracing::debug!(
                                    path = "dd_fallback.rs",
                                    "keyframe packet forwarded: NACK throttle cleared"
                                );
                            }
                            stream.set_nack_throttled(false);
                        }
                        if before != (d.current, d.forwarded_temporal_cap()) {
                            d.on_forwarded_switch(now, &mut want_pli);
                        }
                        let layer = dd_layer.unwrap_or((info.spatial, info.temporal));
                        d.observe_reference_layer(layer.0);
                        admissions.accepted(layer.0, layer.1, layer.0);
                        forwarded_media = true;
                        d.first_payload(now, events);
                        if starting {
                            d.notify_stream_state(StreamState::Active, events);
                        }
                    }
                    crate::av1::PacketSlot::Padding(sequence) => {
                        stream.write_rtp(RtpWrite::padding_only(
                            out_pt,
                            sequence.into(),
                            time.numer() as u32,
                            packet.timestamp,
                        ).marker(!trigger && marker))
                    }
                    _ => {}
                }
                if forwarded_media {
                    t.note_fec_layer(mid, d.current);
                }
                if !dirty.contains(&target) {
                    dirty.push(target);
                }
            }
            crate::forward::request_layer_plis(
                transports, up, want_pli, &cfg.rtc.pli_throttle, io, dirty, now,
            );
        }
        self.record_forwarding_cohort(&admissions, Instant::now(), dequeued);
        limits.apply(self, ui, now, changed);
    }
}
#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn h26x_seed_parameter_sets_follow_wire_packetization() {
        assert!(h264_seed(&[0x67]));
        assert!(h264_seed(&[24, 0, 1, 0x68, 0, 1, 0x67]));
        assert!(h264_seed(&[26, 0, 0, 0, 4, 0, 0, 0, 0x67]));
        assert!(!h264_seed(&[24, 0, 2, 0x67]));
        assert!(!h264_seed(&[28, 7]));
        assert!(h265_seed(&[96, 1, 0, 2, 64, 1, 0, 2, 66, 1]));
        assert!(h265_seed(&[98, 1, 0x44]));
        assert!(!h265_seed(&[98, 1, 0x93]));
        assert!(!h265_seed(&[96, 1, 0, 4, 64]));
    }

    #[test]
    fn buffer_and_selector_latches_preserve_padding_malformed_and_real_source_lifetimes() {
        let mut source = Source::default();
        assert!(matches!(
            source.observe(8, Codec::Vp9, true, true, true),
            Input::Descriptor
        ));
        assert!(matches!(
            source.observe(8, Codec::Vp9, true, false, false),
            Input::Padding
        ));
        assert!(matches!(
            source.observe(8, Codec::Vp9, true, true, true),
            Input::Descriptor
        ));
        assert!(matches!(
            source.observe(8, Codec::Vp9, true, false, true),
            Input::Missing
        ));
        assert!(matches!(
            source.observe(8, Codec::Vp9, true, true, true),
            Input::Missing
        ));
        assert!(
            matches!(
                source.observe(2, Codec::Vp9, true, true, true),
                Input::Descriptor
            ),
            "numerically older pre-created source is a distinct actual receiver"
        );
        let mut mode = Selector::default();
        mode.sync(8, Codec::Av1, true);
        mode.disabled = true;
        mode.sync(8, Codec::Av1, true);
        assert!(mode.disabled);
        mode.sync(2, Codec::Av1, true);
        assert!(!mode.disabled);
    }
    #[test]
    fn buffer_source_sequence_ranges_exclude_padding_but_preserve_unknown_late_holes() {
        let mut source = Source::default();
        assert_eq!(source.normalize_sequence(9, 1000, false, false), Some(1000));
        assert_eq!(source.normalize_sequence(9, 1002, true, false), None);
        assert_eq!(source.normalize_sequence(9, 1003, false, false), Some(1002));
        assert_eq!(
            source.normalize_sequence(9, 1001, false, true),
            Some(1001),
            "unknown preceding gap retains its earlier source offset"
        );
        assert_eq!(
            source.normalize_sequence(9, 1002, false, true),
            None,
            "a removed padding source slot cannot become media later"
        );
        assert_eq!(source.normalize_sequence(9, 1004, true, false), None);
        assert_eq!(source.normalize_sequence(9, 1005, false, false), Some(1003));
        assert_eq!(
            source.normalize_sequence(3, 1000, false, false),
            Some(1000),
            "actual new source, even a smaller pre-created ID, resets offsets"
        );
        for sequence in (1002..1500).step_by(2) {
            assert_eq!(source.normalize_sequence(3, sequence, true, false), None);
        }
        assert_eq!(
            source.sequences.ranges.len(),
            101,
            "exact100 closed plus1 open bounded range retention"
        );
        assert_eq!(
            source.normalize_sequence(3, 1000, false, true),
            None,
            "discarded old adjustment ranges cannot alias current source offsets"
        );
    }

    #[test]
    fn fallback_unrelated_packets_do_not_pad_a_gap_after_pause() {
        let predicted = vp9(&[0x4c, 0x84]).unwrap();
        assert!(!predicted.key);
        for (codec, active, current) in [(Codec::Vp9, false, -1), (Codec::Av1, true, 1)] {
            let mut seq = crate::av1::PacketSequences::default();
            seq.reset(10, 100);
            seq.translate(10, true).unwrap();
            let slot = predicted.relevant_drop(codec, false, active, current)
                .then(|| seq.translate(13, false)).flatten();
            assert!(slot.is_none(), "{codec:?}");
            assert!(seq.has_gap(13));
        }
        assert!(predicted.relevant_drop(Codec::Vp9, false, true, 1));
        assert!(predicted.relevant_drop(Codec::Av1, false, true, 0));
        assert!(predicted.relevant_drop(Codec::Av1, true, true, 1));
        assert!(!predicted.relevant_drop(Codec::Vp9, true, false, -1));
    }

    #[test]
    fn vp9_dd_keyframe_detection_is_independent_of_the_payload_layer_cap() {
        for layer in [3 << 1, 4 << 1, 4 << 5, 7 << 5] {
            let packet = [0x3c, layer, 0x80, 0];
            assert!(vp9_key(&packet));
            assert!(vp9_layer(&packet).is_none());
        }
        assert!(!vp9_key(&[0x3c, 5 << 1, 0x80, 0]));
        assert!(!vp9_key(&[0x3c, 4 << 5]));
        assert!(!vp9_key(&[0x3c, 4 << 5, 0x84]));
    }

    #[test]
    fn vp9_rejects_empty_frames_and_unsupported_layers() {
        assert!(vp9_layer(&[0x28, 3 << 5, 0, 1]).is_some());
        assert!(vp9_layer(&[0x08]).is_none());
        assert!(vp9_layer(&[0x28, 7 << 5, 0, 1]).is_none());
        assert!(vp9_layer(&[0x28, 3 << 1, 0, 1]).is_none());
        assert!(vp9_layer(&[0xbc, 0x81, 1, 0]).is_none());
    }

    #[test]
    fn codec_keyframe_requires_actual_body_and_av1_sequence_and_frame_obus() {
        assert!(vp9(&[0xbc, 0x81, 1, 0, 0x80, 0]).unwrap().key);
        assert!(!vp9(&[0xbc, 0x81, 1, 0, 0x34, 0]).unwrap().key);
        assert!(vp9(&[0xbc, 0x81]).is_none());
        assert!(av1_key(&[0x28, 1, 8, 0x18, 0]));
        assert!(!av1_key(&[0x18, 0x34, 0]));
        assert!(!av1_key(&[0x28, 1, 8, 0x18, 0x80]));
    }
}
