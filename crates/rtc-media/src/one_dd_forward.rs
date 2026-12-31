//! Original packet forwarding for independent ONE/RID encodings.
use crate::{
    av1::{OutPacketDescriptor, PacketParsed, PacketReceiver, PacketSlot},
    dd_fallback::{DdPipeline, Input, Source},
    engine::MediaEngine,
    forward_timing::ForwardingAdmissions,
};
use rtc_core::{ids::TransportId, media_api::MediaEvent, model::StreamState};
use std::time::Instant;
use str0m::{
    format::Codec,
    media::MediaPacket,
    rtp::{RtpWrite, rtcp::SenderInfo},
};

#[derive(Default)]
struct Encoding {
    identity: u64,
    ssrc: u32,
    source: Source,
    parser: PacketReceiver,
    report: Option<SenderInfo>,
}

#[derive(Default)]
pub(crate) struct Sources {
    encodings: [Option<Box<Encoding>>; 3],
    frame_source_id: [Option<u64>; 3],
    frame_ssrc: [Option<u32>; 3],
    frame_reports: [Option<SenderInfo>; 3],
}

// Frame assembly may complete after a newer RTCP event was already processed.
fn update_report(slot: &mut Option<SenderInfo>, report: SenderInfo) {
    if slot.as_ref().is_none_or(|last| !report.is_older_than(last)) {
        *slot = Some(report);
    }
}

impl Sources {
    pub(crate) fn remap_buffers(&mut self, from: [Option<usize>; 3]) {
        crate::layers::remap_buffers(&mut self.encodings, from);
        crate::layers::remap_buffers(&mut self.frame_source_id, from);
        crate::layers::remap_buffers(&mut self.frame_ssrc, from);
        crate::layers::remap_buffers(&mut self.frame_reports, from);
    }

    pub(crate) fn frame_packet_cost_owned(&self, layer: usize) -> bool {
        self.frame_source_id[layer].is_some()
    }

    pub(crate) fn bind_frame_source(&mut self, layer: usize, data: &MediaPacket) {
        if self.frame_source_id[layer] != Some(data.source_id) {
            if self.frame_source_id[layer].is_some() {
                self.frame_reports[layer] = None;
            }
            self.frame_source_id[layer] = Some(data.source_id);
        }
        self.observe_frame_source(layer, *data.packet.header.ssrc, data.packet.last_sender_info);
    }

    pub(crate) fn clear_layer_reports(&mut self, layer: usize) {
        self.frame_reports[layer] = None;
        if self.frame_source_id[layer].is_none() {
            self.frame_ssrc[layer] = None;
        }
        if let Some(encoding) = &mut self.encodings[layer] {
            encoding.report = None;
        }
    }

    pub(crate) fn restart_frame_source(&mut self, ssrc: u32) {
        // H26x frame events carry no source generation. Invalidate the
        // matching clock before dispatching frames that reuse the same SSRC.
        for (layer, source) in self.frame_ssrc.iter_mut().enumerate() {
            if *source == Some(ssrc) {
                *source = None;
                self.frame_reports[layer] = None;
                self.frame_source_id[layer] = None;
            }
        }
    }

    pub fn engaged(&self, layer: usize) -> bool {
        self.encodings.get(layer).is_some_and(Option::is_some)
    }

    pub(crate) fn observe_frame_source(
        &mut self,
        layer: usize,
        ssrc: u32,
        report: Option<SenderInfo>,
    ) {
        if self.frame_ssrc[layer] != Some(ssrc) {
            self.frame_ssrc[layer] = Some(ssrc);
            self.frame_reports[layer] = None;
        }
        if let Some(sr) = report.filter(|sr| *sr.ssrc == ssrc) {
            update_report(&mut self.frame_reports[layer], sr);
        }
    }

    pub fn report(&mut self, layer: usize, report: SenderInfo) {
        // Feedback may precede the first assembled frame. Retain its clock
        // without claiming packet ownership or creating a DD parser.
        if self.encodings.get(layer).is_some_and(Option::is_none)
            && self.frame_ssrc[layer].is_none()
        {
            self.frame_ssrc[layer] = Some(*report.ssrc);
        }
        if self.frame_ssrc.get(layer) == Some(&Some(*report.ssrc)) {
            update_report(&mut self.frame_reports[layer], report);
        }
        if let Some(encoding) = self.encodings.get_mut(layer).and_then(Option::as_mut)
            && encoding.ssrc == *report.ssrc
        {
            update_report(&mut encoding.report, report);
        }
    }

    pub(crate) fn source_ssrc(&self, layer: usize) -> Option<u32> {
        match self.encodings.get(layer)? {
            Some(encoding) => Some(encoding.ssrc),
            None => self.frame_ssrc[layer],
        }
    }

    pub(crate) fn get_report(&self, layer: i32) -> Option<SenderInfo> {
        let layer = usize::try_from(layer).ok()?;
        match self.encodings.get(layer)? {
            Some(encoding) => encoding.report,
            None => self.frame_reports[layer],
        }
        // Keep report arrival independent of whether it can align two RIDs.
        .filter(SenderInfo::has_ntp_timestamp)
    }

    fn observe(
        &mut self,
        layer: usize,
        data: &MediaPacket,
        pipeline: DdPipeline,
        now: Instant,
        restart: bool,
        seed: &mut bool,
    ) -> Option<(u64, Option<PacketParsed>)> {
        let DdPipeline {
            codec,
            negotiated: configured,
        } = pipeline;
        let slot = self.encodings.get_mut(layer)?;
        let ssrc = *data.packet.header.ssrc;
        if slot
            .as_ref()
            .is_none_or(|encoding| encoding.identity != data.source_id || encoding.ssrc != ssrc)
        {
            let report = if slot.is_none() && self.frame_source_id[layer].is_none() {
                self.frame_ssrc[layer] = None;
                self.frame_reports[layer].take().filter(|sr| *sr.ssrc == ssrc)
            } else {
                None
            };
            *slot = Some(Box::new(Encoding {
                report,
                identity: data.source_id,
                ssrc,
                ..Encoding::default()
            }));
        }
        let encoding = slot.as_mut()?;
        if let Some(report) = data
            .packet
            .last_sender_info
            .filter(|report| *report.ssrc == ssrc)
        {
            update_report(&mut encoding.report, report);
        }
        let packet = &data.packet;
        let sequence = encoding.source.normalize_sequence(
            data.source_id,
            *packet.seq_no,
            packet.payload.is_empty(),
            data.received_out_of_order,
        )?;
        let input = encoding.source.observe(
            data.source_id,
            codec,
            configured,
            packet
                .header
                .ext_vals
                .user_values
                .get::<crate::av1::RawDescriptor>()
                .is_some(),
            !packet.payload.is_empty(),
        );
        let parsed = if input == Input::Descriptor {
            Some(encoding.parser.parse_with_recovery(
                &packet.header.ext_vals,
                sequence,
                Some((&encoding.source, *packet.seq_no)),
                now,
                restart,
                seed,
            )?)
        } else {
            None
        };
        Some((sequence, parsed))
    }
}

pub(crate) fn reference_timestamp(input: u32, reference: SenderInfo, target: SenderInfo) -> u32 {
    let nanos = match reference.ntp_time.duration_since(target.ntp_time) {
        Ok(duration) => duration.as_nanos() as i128,
        Err(error) => -(error.duration().as_nanos() as i128),
    };
    let delta = nanos * i128::from(reference.rtp_time.frequency().get()) / 1_000_000_000;
    input.wrapping_add(
        (reference.rtp_time.numer() as u32)
            .wrapping_sub((target.rtp_time.numer() as u32).wrapping_add(delta as u32)),
    )
}

impl MediaEngine {
    pub(crate) fn on_vp8_dd_packet(&mut self, tid: TransportId, data: &MediaPacket, now: Instant) {
        let Some(&ui) = self.up_by_mid.get(&(tid, data.mid)) else {
            return;
        };
        let negotiated = self.dependency_descriptor_negotiated(tid, data.mid);
        let available = !self.codec_receiver_unavailable(ui);
        let Some(up) = self.ups.get_mut(ui) else {
            return;
        };
        let layer = up.tracker_spatial(data.rid) as usize;
        let payload = &data.packet.payload;
        if payload.is_empty() {
            if !up.one_dd.engaged(layer) {
                return;
            }
        } else {
            // Missing DD retires descriptor selection for this encoding's lifetime.
            if !negotiated
                || data
                    .packet
                    .header
                    .ext_vals
                    .user_values
                    .get::<crate::av1::RawDescriptor>()
                    .is_none()
                || up.one_dd.frame_source_id[layer] == Some(data.source_id)
            {
                let mut limits = None;
                // Count received fragments even when reassembly never completes.
                if available
                    && let Some(fields) = crate::temporal_packet::vp8_packet_fields(payload)
                {
                    // A valid fragment is sufficient even if loss prevents
                    // reassembly. Padding never reaches this branch.
                    if !up.muted && (negotiated || up.one_dd.engaged(layer)) {
                        for &di in &up.subscribers {
                            if let Some(down) = self.downs.get_mut(di)
                                && crate::forward::downtrack_writable(down, &self.transports)
                            {
                                down.one_dd.disable_descriptor();
                            }
                        }
                    }
                    up.record_bitrate_bytes(
                        layer as i32,
                        usize::from(fields.temporal),
                        data.logical_rtp_bytes,
                        now,
                    );
                    // The keyframe header is complete before its final fragment.
                    if let Some(size) = fields.dimensions() {
                        limits = Some(Self::observe_video_sizes(
                            up, &mut self.downs, &mut self.events, layer as i32, false, &[size],
                            self.transports.get(&tid).is_some_and(|t| t.spec.one_shot), now,
                        ));
                    }
                }
                // Ordinary VP8 frames still require per-RID sender clocks.
                up.one_dd.encodings[layer] = None;
                up.one_dd.bind_frame_source(layer, data);
                if let Some(limits) = limits {
                    limits.apply(self, ui, now, false);
                }
                return;
            }
            if !self.codec_receiver_started(ui, "video/VP8", now)
                || self.codec_receiver_unavailable(ui)
            {
                return;
            }
            self.select_codec_receivers(ui, now);
        }
        self.on_one_dd_packet(
            ui,
            tid,
            layer,
            data,
            DdPipeline {
                codec: Codec::Vp8,
                negotiated,
            },
            now,
        );
    }

    pub(crate) fn on_one_dd_packet(
        &mut self,
        ui: usize,
        tid: TransportId,
        layer: usize,
        data: &MediaPacket,
        pipeline: DdPipeline,
        now: Instant,
    ) {
        let DdPipeline {
            codec,
            negotiated: configured,
        } = pipeline;
        let dequeued = Instant::now();
        let bitrate = self.ups.get(ui).map_or(0, |up| up.source_bitrate(data.rid));
        let source_window = self.transports.get_mut(&tid).and_then(|t| {
            t.rtc.direct_api().stream_rx_by_mid(data.mid, data.rid)
                .map(|stream| {
                    stream.video_source_window(self.cfg.rtc.packet_buffer_size_video, bitrate, *data.packet.seq_no)
                })
        });
        let packet = &data.packet;
        let blank = packet.payload.is_empty();
        let vp8_fields = if codec == Codec::Vp8 && !blank {
            crate::temporal_packet::vp8_packet_fields(&packet.payload)
        } else {
            None
        };
        let key = match codec {
            Codec::Vp8 => vp8_fields.is_some_and(|fields| fields.keyframe()),
            Codec::Vp9 => crate::dd_fallback::vp9_key(&packet.payload),
            Codec::Av1 => crate::dd_fallback::av1_key(&packet.payload),
            _ => false,
        };
        let one_shot = self
            .transports
            .get(&tid)
            .is_some_and(|transport| transport.spec.one_shot);
        // The arrival counter already includes this packet; observe it before
        // availability is used, as Go's receiver does per packet.
        let arrivals = self.transports.get_mut(&tid).and_then(|t| {
            t.rtc
                .direct_api()
                .stream_rx_by_mid(data.mid, data.rid)
                .map(|stream| (*stream.ssrc(), stream.media_packets_received()))
        });
        let Some(up) = self.ups.get_mut(ui) else {
            return;
        };
        if let Some(count) = arrivals.filter(|_| up.packet_tracking_eligible()) {
            let spatial = up.tracker_spatial(data.rid);
            up.observe_stream_count(spatial, count, now);
        }
        let mut seed = false;
        let observed = up.one_dd.observe(
            layer,
            data,
            pipeline,
            now,
            self.cfg.rtc.enable_rtp_stream_restart_detection,
            &mut seed,
        );
        if seed {
            up.seed_after_dd_restart(data.rid, now);
        }
        let Some((sequence, parsed)) = observed else {
            return;
        };
        let spatial = layer as i32;
        // VP9 simulcast falls back to unfiltered forwarding without DD, but
        // BufferBase still passes the payload TID to the bitrate tracker.
        let temporal = match &parsed {
            Some(descriptor) => descriptor.temporal(),
            None if !blank && codec == Codec::Vp9 => {
                let Some((_, tid)) = crate::dd_fallback::vp9_layer(&packet.payload) else {
                    return;
                };
                tid as u8
            }
            None => 0,
        };
        let vp8 = if codec == Codec::Vp8 && !blank {
            let Ok(header) = str0m::rtp::Vp8Descriptor::parse(&packet.payload) else {
                return;
            };
            Some(header)
        } else {
            None
        };
        let mut limits = crate::forward::LayerChanges::default();
        let mut changed = false;
        if !blank {
            let ssrc_spatial = up.spatial_for_rid(data.rid);
            let ssrc_changed = up.observe_layer_ssrc(ssrc_spatial, *data.packet.header.ssrc, 0);
            let first_start = !up.started;
            if first_start {
                up.started = true;
            }
            if first_start || ssrc_changed {
                self.events.push(MediaEvent::TrackMediaStarted {
                    participant: up.publisher.clone(),
                    transport: tid,
                    track_sid: up.sid.clone(),
                    mime_type: up.mime.clone(),
                    layers: up.layers.clone(),
                });
            }
            if let Some(sizes) = parsed.as_ref().and_then(PacketParsed::resolutions) {
                limits = Self::observe_video_sizes(
                    up,
                    &mut self.downs,
                    &mut self.events,
                    spatial,
                    false,
                    sizes,
                    one_shot,
                    now,
                );
            }
            // The independent Go tracker charges the complete logical RTP packet.
            up.on_frame(
                spatial,
                data.rid,
                usize::from(temporal),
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
        let incomplete = up.one_dd_incomplete_sr();
        let observation = packet.forwarding_observation().map(|mut sample| {
            sample.spatial = Some(layer as u8);
            sample.temporal = Some(temporal);
            sample
        });
        let mut admissions = ForwardingAdmissions::new(observation.as_slice());
        let mut want_pli = [false; 3];
        for &di in &up.subscribers {
            let Some(down) = self.downs.get_mut(di) else {
                continue;
            };
            if !crate::forward::downtrack_writable(down, &self.transports) {
                continue;
            }
            let (Some(target), Some(mid)) = (down.transport, down.mid) else {
                continue;
            };
            let Some(transport) = self.transports.get_mut(&target) else {
                continue;
            };
            if !transport.usable() || !transport.can_send(mid) {
                continue;
            }
            if down.refresh_up_target(available, configured_layers, up) {
                down.sync_selector_state(transport, mid);
            }
            // A ONE/RID selector retires DD on the current nonempty missing
            // packet and still evaluates that packet using outer Simulcast.
            down.one_dd.observe_payload(blank, configured && parsed.is_some());
            // The forwarder chooses the payload munger before spatial filtering.
            let vp8_header = vp8.as_ref().filter(|header| {
                !down.one_dd.disabled && parsed.is_some() && down.one_dd.use_vp8_munger(header)
            });
            let chosen = down.one_dd_spatial(spatial, key, now);
            if chosen != Some(spatial) || !configured_layers[spatial.clamp(0, 2) as usize] {
                if down.take_layer_pli(now) {
                    want_pli[down.target.clamp(0, 2) as usize] = true;
                }
                continue;
            }
            let source_changed = down.one_dd.source != Some(data.source_id);
            let resumed = down.current < 0;
            if !down.accepts_packet_order(data.received_out_of_order)
                || (source_changed && down.one_dd.source.is_some() && !key)
            {
                continue;
            }
            let out_pt = {
                let Some(writer) = transport.rtc.writer(mid) else {
                    continue;
                };
                if blank {
                    down.last_pt.map(|(_, pt)| pt).filter(|pt| {
                        writer
                            .payload_params()
                            .any(|params| params.pt() == *pt && params.spec().codec == codec)
                    })
                } else {
                    writer
                        .match_params(data.params)
                        .filter(|pt| writer.payload_params().any(|params| params.pt() == *pt))
                }
            };
            let Some(out_pt) = out_pt else {
                continue;
            };
            let mut direct = transport.rtc.direct_api();
            let Some(stream) = direct.stream_tx_by_mid(mid, None) else {
                continue;
            };
            if (source_changed || resumed) && down.one_dd.reference.is_some() {
                let mapped = if incomplete {
                    None
                } else {
                    let reference = down.one_dd.reference.unwrap_or(spatial);
                    let Some(timestamp) = down.map_layer_timestamp(
                        &up.one_dd,
                        packet.header.timestamp,
                        reference,
                        spatial,
                    ) else {
                        continue;
                    };
                    Some(timestamp)
                };
                if resumed {
                    down.resume_packet_clock(packet.time, mapped, packet.timestamp);
                } else if !down.rebase_one_dd_clock(packet.time, mapped) {
                    continue;
                }
            }
            if source_changed || resumed || !down.av1_packet_sequences.is_initialized() {
                down.av1_packet_sequences
                    .reset(sequence, *stream.next_source_seq_no(sequence));
                down.one_dd.start_source(data.source_id, spatial);
                if codec == Codec::Vp8 {
                    down.start_vp8_dd(*packet.header.ssrc);
                }
            }
            let cap = down.forwarded_temporal_limit(up);
            let previous_temporal = down.one_dd.temporal;
            if down.current != spatial && key {
                let tid = parsed.as_ref().map(PacketParsed::temporal)
                    .or_else(|| vp8_fields.map(|fields| fields.temporal))
                    .unwrap_or(temporal);
                down.seed_simulcast_temporal(down.current, spatial, tid);
            }
            let late = down.av1_packet_sequences.is_late(sequence);
            let mut rewritten = None;
            let selected = if let (Some(header), Some(parsed)) = (vp8_header, &parsed)
            {
                let layer = down.one_dd.select_temporal(
                    parsed,
                    cap,
                    key,
                    data.received_out_of_order,
                    packet.header.marker,
                );
                rewritten = down.vp8_dd_payload(
                    &packet.payload,
                    header,
                    Some(temporal),
                    temporal <= layer,
                    down.av1_packet_sequences.has_gap(sequence),
                    late,
                );
                rewritten.as_ref().map(|_| layer)
            } else if down.one_dd.disabled && let Some(header) = vp8.as_ref() {
                // Another RID retired DD for this subscriber. This receiver
                // still delivers original packets, so use their VP8 S/Y bits
                // and keep rewriting identifiers across filtered pictures.
                let Some(fields) = vp8_fields else {
                    continue;
                };
                // The subscriber may have stopped forwarding DD while this
                // upstream encoding still provides the authoritative TID.
                let descriptor_tid = parsed.as_ref().map(PacketParsed::temporal);
                let tid = descriptor_tid.unwrap_or(fields.temporal);
                let layer = down.select_vp8_packet(tid, fields.sync, key, cap, packet.header.marker);
                rewritten = down.vp8_dd_payload(
                    &packet.payload,
                    header,
                    descriptor_tid,
                    tid <= layer,
                    down.av1_packet_sequences.has_gap(sequence),
                    late,
                );
                rewritten.as_ref().map(|_| layer)
            } else if !down.one_dd.disabled {
                match &parsed {
                    Some(parsed) => down.one_dd.select(
                        parsed,
                        cap,
                        key,
                        data.received_out_of_order,
                        packet.header.marker,
                    ),
                    None => Some(0),
                }
            } else {
                Some(0)
            };
            // Filter before sequence translation: a contiguous drop must
            // not advance the switch clock, but a gap still needs padding.
            let selected = selected.filter(|_| !down.hold_for_downgrade(spatial));
            // A filtered marker can still finish a temporal downgrade.
            changed |= previous_temporal != down.one_dd.temporal;
            let Some(slot) = down
                .av1_packet_sequences
                .translate(sequence, selected.is_some())
            else {
                continue;
            };
            let time = down.out_original_packet_time(packet.time, packet.timestamp, late);
            // The sender-side FlexFEC encoder needs the frame flag of each packet it protects; the
            // stream borrow owns the transport until the writes are done, so it is recorded here and
            // handed over below (`pkg/sfu/downtrack.go:1140`).
            let mut forwarded_media = false;
            match slot {
                PacketSlot::Media(sequence) if !blank => {
                    let Some(output_temporal) = selected else {
                        continue;
                    };
                    let mut extensions = packet.header.ext_vals.clone();
                    if key {
                        extensions.user_values.set(str0m::FecKeyFrame);
                    }
                    if down.spec.strip_packet_trailer {
                        let filter = match parsed.as_ref() {
                            Some(dd) => crate::packet_trailer::layer_filter(dd.last_packet()),
                            None => crate::packet_trailer::filter(codec),
                        };
                        extensions.user_values.set(filter);
                    }
                    if let Some(window) = &source_window {
                        extensions.user_values.set(window.clone());
                    }
                    extensions.rtx_source_spatial = layer as u8;
                    extensions.mid = None;
                    extensions.rid = None;
                    extensions.rid_repair = None;
                    extensions.transport_cc = None;
                    extensions.abs_send_time = None;
                    extensions.user_values.remove::<crate::av1::RawDescriptor>();
                    extensions.user_values.remove::<OutPacketDescriptor>();
                    if let Some(descriptor) = parsed
                        .as_ref()
                        .filter(|_| !down.one_dd.disabled)
                        .and_then(|parsed| {
                            down.one_dd
                                .descriptor(data.source_id, parsed, output_temporal)
                        })
                    {
                        extensions.user_values.set(descriptor);
                    }
                    extensions.play_delay_min = None;
                    extensions.play_delay_max = None;
                    if let Some((min, max)) = transport
                        .spec
                        .effective_playout_delay(self.cfg.playout_delay)
                    {
                        extensions.play_delay_min =
                            Some(str0m::media::MediaTime::from_millis(u64::from(min)));
                        extensions.play_delay_max =
                            Some(str0m::media::MediaTime::from_millis(u64::from(max)));
                    }
                    down.media_sent(data.params.pt(), out_pt);
                    if !late {
                        let ssrc = *packet.header.ssrc;
                        stream.set_publisher_clock(ssrc, packet.time, time, up.publisher_report(ssrc));
                    }
                    stream.write_rtp(
                        RtpWrite::new(
                            out_pt,
                            sequence.into(),
                            time.numer() as u32,
                            packet.timestamp,
                            rewritten.unwrap_or_else(|| packet.payload.clone()),
                        )
                        .marker(packet.header.marker)
                        .ext_vals(extensions)
                        .csrc(&packet.header.csrc[..packet.header.csrc_count])
                        .nackable(true),
                    );
                    if key {
                        // Go DownTrack.WriteRTP: a forwarded keyframe packet ends
                        // the FlagStopRTXOnPLI throttle.
                        if stream.nack_throttled() {
                            tracing::debug!(
                                path = "one_dd_forward.rs",
                                "keyframe packet forwarded: NACK throttle cleared"
                            );
                        }
                        stream.set_nack_throttled(false);
                    }
                    let previous = (down.current, down.forwarded_temporal_cap());
                    down.observe_reference_layer(spatial);
                    down.commit_one_dd_selection(spatial, cap, now);
                    if previous.0 != down.current {
                        down.on_forwarded_switch(now, &mut want_pli);
                    }
                    stream.set_rtx_max_spatial(down.rtx_max_spatial());
                    changed |= previous != (down.current, down.forwarded_temporal_cap());
                    admissions.accepted(spatial, temporal, spatial);
                    forwarded_media = true;
                    down.first_payload(now, &mut self.events);
                    if resumed {
                        down.notify_stream_state(StreamState::Active, &mut self.events);
                    }
                }
                PacketSlot::Media(sequence) | PacketSlot::Padding(sequence) => {
                    stream.write_rtp(RtpWrite::padding_only(
                        out_pt,
                        sequence.into(),
                        time.numer() as u32,
                        packet.timestamp,
                    ).marker(packet.header.marker))
                }
            }
            if forwarded_media {
                transport.note_fec_layer(mid, down.current);
            }
            if !self.dirty.contains(&target) {
                self.dirty.push(target);
            }
        }
        crate::forward::request_layer_plis(
            &mut self.transports,
            up,
            want_pli,
            &self.cfg.rtc.pli_throttle,
            &mut self.io,
            &mut self.dirty,
            now,
        );
        self.record_forwarding_cohort(&admissions, Instant::now(), dequeued);
        limits.apply(self, ui, now, changed);
    }
}
