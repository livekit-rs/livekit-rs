//! Authenticated AV1 / DD-enabled SVC VP9 original-packet forwarding. DD frame IDs, dependency edges,
//! RTP boundaries and recoverable SN holes survive independently of assembly.
use crate::{
    av1::{OutPacketDescriptor, PacketSlot},
    codecs,
    engine::MediaEngine,
    forward_timing::ForwardingAdmissions,
};
use rtc_core::{ids::TransportId, media_api::MediaEvent, model::StreamState};
use std::time::Instant;
use str0m::{
    format::Codec,
    media::{MediaPacket, Mid},
    rtp::RtpWrite,
};
impl MediaEngine {
    pub(crate) fn dependency_descriptor_negotiated(&self, tid: TransportId, mid: Mid) -> bool {
        self.transports
            .get(&tid)
            .and_then(|transport| transport.rtc.media(mid))
            .is_some_and(|media| {
                media.receiver_dependency_descriptor_id().is_some()
                    || media.remote_extmap().iter().any(|(_, ext)| {
                        matches!(ext, str0m::rtp::Extension::UnknownUri(uri, _) if uri == crate::av1::URI)
                    })
            })
    }

    pub(crate) fn on_av1_packet(&mut self, tid: TransportId, mut data: MediaPacket, now: Instant) {
        let dequeued = Instant::now();
        let Some(&ui) = self.up_by_mid.get(&(tid, data.mid)) else {
            return;
        };
        let blank = data.packet.payload.is_empty();
        let codec = if blank {
            self.ups
                .get(ui)
                .and_then(|up| {
                    if up.mime.eq_ignore_ascii_case("video/VP9") {
                        Some(Codec::Vp9)
                    } else if up.mime.eq_ignore_ascii_case("video/AV1") {
                        Some(Codec::Av1)
                    } else {
                        None
                    }
                })
                .unwrap_or(data.params.spec().codec)
        } else {
            data.params.spec().codec
        };
        if !matches!(codec, Codec::Av1 | Codec::Vp9) {
            return;
        }
        let configured = self.dependency_descriptor_negotiated(tid, data.mid);
        let pipeline = crate::dd_fallback::DdPipeline {
            codec,
            negotiated: configured,
        };
        let mime = codecs::mime_of(codec);
        // Non-DD-negotiated VP9 retains its established frame consumer. A
        // matching source which already entered DD processing owns its fallback.
        if codec == Codec::Vp9
            && !configured
            && !self.ups.get(ui).is_some_and(|up| {
                up.mime.eq_ignore_ascii_case(mime)
                    && (up.dd_source.engaged()
                        || up
                            .one_dd_layer(mime, data.rid)
                            .is_some_and(|layer| up.one_dd.engaged(layer)))
            })
        {
            // Ordinary VP9 continues to forward complete frames, while its
            // bitrate follows authenticated packet arrival independently.
            if !blank
                && let Some(info) = crate::dd_fallback::vp9(&data.packet.payload)
                && !self.codec_receiver_unavailable(ui)
                && let Some(up) = self.ups.get_mut(ui)
            {
                let layer = if data.rid.is_none() && up.vp9_spatial_packets() {
                    up.observe_vp9_packet_layer(info.spatial, now);
                    info.spatial
                } else if (data.rid.is_some() || data.packet.payload[0] & 0x20 == 0)
                    && let Some(layer) = up.ordinary_vp9_bitrate_layer(data.rid)
                {
                    layer
                } else {
                    return;
                };
                up.record_bitrate_bytes(
                    layer,
                    usize::from(info.temporal),
                    data.logical_rtp_bytes,
                    now,
                );
                // The first fragment contains the scalability structure even
                // when loss prevents the depacketizer from emitting a frame.
                if let Some(sizes) = info.keyframe_sizes(&mut [(0, 0); 3]) {
                    let multiple = crate::video_dimensions::multiple_spatial_layers(
                        &up.spec.codecs, &up.mime,
                    );
                    Self::observe_video_sizes(
                        up, &mut self.downs, &mut self.events, layer, multiple, sizes,
                        self.transports.get(&tid).is_some_and(|t| t.spec.one_shot), now,
                    ).apply(self, ui, now, false);
                }
            }
            return;
        }
        if (!blank && !self.codec_receiver_started(ui, mime, now))
            || self.codec_receiver_unavailable(ui)
        {
            return;
        }
        if !blank {
            self.select_codec_receivers(ui, now);
        }
        if let Some(layer) = self.ups.get(ui).and_then(|up| {
            up.one_dd_layer(mime, data.rid).filter(|&layer| {
                configured || (up.mime.eq_ignore_ascii_case(mime) && up.one_dd.engaged(layer))
            })
        }) {
            if let Some(up) = self.ups.get_mut(ui)
                && !blank
                && !up.mime.eq_ignore_ascii_case(mime)
            {
                up.set_mime(mime, now);
            }
            self.on_one_dd_packet(ui, tid, layer, &data, pipeline, now);
            return;
        }
        let source_sn = *data.packet.seq_no;
        // Buffer source-SN normalization occurs before DD parsing, independently
        // of each subscriber RTPMunger and without touching native SRTP/ROC state.
        {
            let Some(up) = self.ups.get_mut(ui) else {
                return;
            };
            if !blank && !up.mime.eq_ignore_ascii_case(mime) {
                up.set_mime(mime, now);
            }
            if !up.uses_av1_original_packets(data.rid) {
                return;
            }
            let Some(sequence) = up.dd_source.normalize_sequence(
                data.source_id,
                *data.packet.seq_no,
                data.packet.payload.is_empty(),
                data.received_out_of_order,
            ) else {
                return;
            };
            data.packet.seq_no = sequence.into();
            data.packet.header.sequence_number = sequence as u16;
        }
        let bitrate = self.ups.get(ui).map_or(0, |up| up.source_bitrate(data.rid));
        let source_window = self.transports.get_mut(&tid).and_then(|t| {
            t.rtc.direct_api().stream_rx_by_mid(data.mid, data.rid)
                .map(|stream| {
                    stream.video_source_window(self.cfg.rtc.packet_buffer_size_video, bitrate, source_sn)
                })
        });
        let packet = &data.packet;
        let (parsed, input) = {
            let Some(up) = self.ups.get_mut(ui) else {
                return;
            };
            if !blank && !up.mime.eq_ignore_ascii_case(mime) {
                up.set_mime(mime, now);
            }
            if !up.uses_av1_original_packets(data.rid) {
                return;
            }
            let input = up.dd_source.observe(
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
            let parsed = match input {
                crate::dd_fallback::Input::Descriptor => {
                    let mut seed = false;
                    let parsed = up.av1_packets.parse_with_recovery(
                        &packet.header.ext_vals,
                        *packet.seq_no,
                        Some((&up.dd_source, source_sn)),
                        now,
                        self.cfg.rtc.enable_rtp_stream_restart_detection,
                        &mut seed,
                    );
                    if seed {
                        up.seed_after_dd_restart(data.rid, now);
                    }
                    let Some(value) = parsed else { return };
                    Some(value)
                }
                _ => None,
            };
            (parsed, input)
        };
        if input == crate::dd_fallback::Input::Padding {
            // Only a genuine out-of-order, nonduplicate initialized padding
            // packet survives Buffer's queue boundary. It has no DD but must
            // not disable the VP9 Buffer parser itself.
            if data.received_out_of_order {
                self.on_dd_payload_packet(tid, &data, now, pipeline, true, None);
            }
            return;
        }
        let Some(parsed) = parsed else {
            self.on_dd_payload_packet(tid, &data, now, pipeline, true, None);
            return;
        };
        let observation = packet.forwarding_observation().map(|mut p| {
            p.spatial = Some(parsed.spatial());
            p.temporal = Some(parsed.temporal());
            p
        });
        let mut admissions = ForwardingAdmissions::new(observation.as_slice());
        let mut limits = crate::forward::LayerChanges::default();
        let mut changed = false;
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
            let ssrc_spatial = up.spatial_for_rid(data.rid);
            let ssrc_changed = up.observe_layer_ssrc(ssrc_spatial, *data.packet.header.ssrc, 0);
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
            if let Some(sizes) = parsed.resolutions() {
                let multiple =
                    crate::video_dimensions::multiple_spatial_layers(&up.spec.codecs, &up.mime);
                limits = Self::observe_video_sizes(
                    up,
                    downs,
                    events,
                    i32::from(parsed.spatial()),
                    multiple,
                    sizes,
                    transports.get(&tid).is_some_and(|t| t.spec.one_shot),
                    now,
                );
            }
            let before_active_dd = up.active_dd_layers();
            let independent = up.independent_dd_trackers()
                || (up.ordinary_av1_base() && parsed.spatial() == 0);
            let before_packet = if independent || up.ordinary_av1_base() {
                Some(up.available(now))
            } else {
                before_active_dd.or_else(|| up.unrecognized_vp9_layer_mode().then(|| up.available(now)))
            };
            up.on_av1_packet(
                &parsed,
                packet.time,
                packet.payload.len(),
                data.logical_rtp_bytes,
                now,
            );
            if up.muted {
                limits.apply(self, ui, now, false);
                return;
            }
            if independent {
                let layer = usize::from(parsed.spatial());
                if up.frame_tracking_eligible() {
                    up.observe_layer_frame(layer, packet.header.marker, packet.header.timestamp, now);
                } else if layer < 3 {
                    up.observe_packet_delta(layer, 1, now);
                }
            }
            let dd_layers_changed = before_active_dd != up.active_dd_layers()
                || (independent && before_packet != Some(up.available(now)));
            let available = up.available(now);
            let configured_layers = up.configured_layers();
            let mut want_pli = [false; 3];
            let base_buffer_only = up.base_buffer_only();
            for &di in &up.subscribers {
                let Some(d) = downs.get_mut(di) else {
                    continue;
                };
                // Go posts allocateTrack after observing the boundary packet.
                // Batch with settings changes, preserving unrelated grants.
                if dd_layers_changed && d.negotiated && let Some(tid) = d.transport {
                    limits.source_layer_changed(tid, di);
                }
                if !crate::forward::downtrack_writable(d, transports) {
                    continue;
                }
                d.dd_fallback.sync(data.source_id, codec, configured);
                if d.dd_fallback.disabled {
                    continue;
                }

                let (Some(target), Some(mid)) = (d.transport, d.mid) else {
                    continue;
                };
                // Go broadcasts before the per-layer tracker sees this packet.
                // A live subscription uses the earlier availability, then may
                // target the newly observed layer for subsequent packets.
                let selection_availability = before_packet
                    .filter(|previous| d.current >= 0 && previous[d.current as usize])
                    .unwrap_or(available);
                if d.refresh_up_target(selection_availability, configured_layers, up)
                    && let Some(t) = transports.get_mut(&target)
                {
                    d.sync_selector_state(t, mid);
                }
                if d.target < 0 {
                    continue;
                }
                let max_temporal = d.forwarded_temporal_limit(up);
                // Before a target has received its first frame, do not turn a
                // high subscription into S0/S1 merely because those independent
                // packets arrived earlier in this same SVC picture. Original DD
                // selection uses its requested target, then checks this packet's
                // DTI; actual availability still controls an already live target.
                let target_spatial = if up.svc {
                    if d.current < 0 {
                        d.effective_max()
                    } else {
                        d.target
                    }
                } else {
                    2
                };
                let Some(t) = transports.get_mut(&target) else {
                    continue;
                };
                if !t.usable() || !t.can_send(mid) {
                    continue;
                }
                let out_pt = {
                    let Some(writer) = t.rtc.writer(mid) else {
                        continue;
                    };
                    writer
                        .match_params(data.params)
                        .filter(|pt| writer.payload_params().any(|p| p.pt() == *pt))
                };
                let Some(out_pt) = out_pt else {
                    continue;
                };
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
                let selection = d.av1_packet_selector.select(
                    &parsed,
                    target_spatial,
                    max_temporal,
                    packet.header.marker,
                    d.current,
                    packet.time.numer(),
                );
                let selection = selection.filter(|s| {
                    !up.svc || !d.hold_for_downgrade(i32::from(s.spatial))
                });
                if selection_availability != available
                    && d.refresh_up_target(available, configured_layers, up)
                {
                    d.sync_selector_state(t, mid);
                }
                let resuming = d.current < 0;
                if selection.is_none() {
                    if d.take_layer_pli(now) {
                        want_pli[d.target.clamp(0, 2) as usize] = true;
                    }
                    d.update_dd_lock_timer(now);
                }
                if selection.is_none() && resuming {
                    continue;
                }
                let mut direct = t.rtc.direct_api();
                let Some(stream) = direct.stream_tx_by_mid(mid, None) else {
                    continue;
                };
                if selection.is_some() {
                    d.commit_svc_source(source, *packet.seq_no, || {
                        *stream.next_source_seq_no(*packet.seq_no)
                    });
                }
                let late = d.av1_packet_sequences.is_late(*packet.seq_no);
                let Some(slot) = d
                    .av1_packet_sequences
                    .translate(*packet.seq_no, selection.is_some())
                else {
                    continue;
                };
                let rtp_time = d.out_original_packet_time(packet.time, packet.timestamp, late);
                // The sender-side FlexFEC encoder needs the frame flag of each packet it protects;
                // the stream borrow owns the transport until the writes are done, so the frame is
                // recorded here and handed over below (`pkg/sfu/downtrack.go:1140`).
                let mut forwarded_media = false;
                match (slot, selection) {
                    (PacketSlot::Media(sequence), Some(selection)) => {
                        let keyframe = match codec {
                            Codec::Vp9 => crate::dd_fallback::vp9_key(&packet.payload),
                            Codec::Av1 => crate::dd_fallback::av1_key(&packet.payload),
                            _ => false,
                        };
                        let mut exts = packet.header.ext_vals.clone();
                        if keyframe {
                            exts.user_values.set(str0m::FecKeyFrame);
                        }
                        if d.spec.strip_packet_trailer {
                            exts.user_values.set(crate::packet_trailer::layer_filter(parsed.last_packet()));
                        }
                        if let Some(window) = &source_window {
                            exts.user_values.set(window.clone());
                        }
                        // Cache the packet's layer, not the selected decode target:
                        // a high target also forwards packets from lower layers.
                        exts.rtx_source_spatial = if up.svc {
                            parsed.spatial()
                        } else {
                            up.tracker_spatial(data.rid) as u8
                        };
                        let nackable = exts.rtx_source_spatial == 0 || !base_buffer_only;
                        exts.mid = None;
                        exts.rid = None;
                        exts.rid_repair = None;
                        exts.transport_cc = None;
                        exts.abs_send_time = None;
                        exts.user_values.remove::<crate::av1::RawDescriptor>();
                        exts.user_values
                            .set(OutPacketDescriptor(selection.descriptor));
                        exts.play_delay_min = None;
                        exts.play_delay_max = None;
                        if let Some((min, max)) = t.spec.effective_playout_delay(cfg.playout_delay)
                        {
                            exts.play_delay_min =
                                Some(str0m::media::MediaTime::from_millis(u64::from(min)));
                            exts.play_delay_max =
                                Some(str0m::media::MediaTime::from_millis(u64::from(max)));
                        }
                        d.media_sent(data.params.pt(), out_pt);
                        if !late {
                            let ssrc = *packet.header.ssrc;
                            stream.set_publisher_clock(ssrc, packet.time, rtp_time, up.publisher_report(ssrc));
                        }
                        stream.write_rtp(
                            RtpWrite::new(
                                out_pt,
                                sequence.into(),
                                rtp_time.numer() as u32,
                                packet.timestamp,
                                packet.payload.clone(),
                            )
                            .marker(selection.marker)
                            .ext_vals(exts)
                            .csrc(&packet.header.csrc[..packet.header.csrc_count])
                            .nackable(nackable),
                        );
                        forwarded_media = true;
                        if keyframe {
                            // Go DownTrack.WriteRTP: a forwarded keyframe packet ends
                            // the FlagStopRTXOnPLI throttle.
                            if stream.nack_throttled() {
                                tracing::debug!(
                                    path = "av1_packet_forward.rs",
                                    "keyframe packet forwarded: NACK throttle cleared"
                                );
                            }
                            stream.set_nack_throttled(false);
                        }
                        d.observe_reference_layer(i32::from(parsed.spatial()));
                        let before = (d.current, d.forwarded_temporal_cap());
                        d.commit_av1_packet_selection(
                            if up.svc {
                                i32::from(selection.spatial)
                            } else {
                                0
                            },
                            selection.temporal,
                            max_temporal,
                        );
                        if before != (d.current, d.forwarded_temporal_cap()) {
                            d.on_forwarded_switch(now, &mut want_pli);
                        } else {
                            d.update_dd_lock_timer(now);
                        }
                        stream.set_rtx_max_spatial(d.rtx_max_spatial());
                        changed |= before != (d.current, d.forwarded_temporal_cap());
                        admissions.accepted(
                            i32::from(parsed.spatial()),
                            parsed.temporal(),
                            i32::from(parsed.spatial()),
                        );
                        d.first_payload(now, events);
                        if resuming {
                            d.notify_stream_state(StreamState::Active, events);
                        }
                    }
                    (PacketSlot::Padding(sequence), _) => {
                        stream.write_rtp(RtpWrite::padding_only(
                            out_pt,
                            sequence.into(),
                            rtp_time.numer() as u32,
                            packet.timestamp,
                        ));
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
        // AV1's Buffer may resume parsing valid descriptors while an existing
        // downtrack intentionally remains on its unfiltered payload selector.
        self.on_dd_payload_packet(
            tid,
            &data,
            now,
            pipeline,
            false,
            Some((i32::from(parsed.spatial()), parsed.temporal())),
        );
    }
}
