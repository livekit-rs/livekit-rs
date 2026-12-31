//! Media engine → room events.

use std::time::Instant;

use super::*;
use crate::events::EngineEvent;
use crate::media_api::MediaEvent;
use crate::session::SdpType;

fn video_layers<'a>(track: &'a TrackInfo, mime: &str) -> &'a [VideoLayer] {
    track.codecs.iter()
        .find(|c| c.mime_type.eq_ignore_ascii_case(mime))
        .map(|c| c.layers.as_slice())
        .filter(|layers| !layers.is_empty())
        .unwrap_or(&track.layers)
}

impl Room {
    pub fn handle_media_event(&mut self, event: MediaEvent, now: Instant) {
        match event {
            MediaEvent::IceTcpConnectTimedOut {
                participant,
                transport,
                recovery_epoch,
            } => {
                if !self.participants.get(&participant).is_some_and(|p| {
                    p.media_recovery_epoch == recovery_epoch && p.has_transport(transport)
                }) {
                    return;
                }
                self.fallback_tcp_timed_out(&participant, transport, now);
                self.transport_failed(&participant, transport, now);
            }
            MediaEvent::IcePath {
                transport,
                connection,
                first_connected,
            } => self.ice_path(transport, connection, first_connected),
            MediaEvent::ReceiverLoss {
                recovery_epoch,
                transport,
                track,
                fraction_lost,
                received_at,
            } => {
                if self
                    .participants
                    .values()
                    .any(|p| p.has_transport(transport) && p.media_recovery_epoch == recovery_epoch)
                {
                    self.receiver_loss(transport, &track, fraction_lost, received_at);
                }
            }
            MediaEvent::SubscriberRtt {
                transport,
                track,
                rtt_ms,
                received_at,
            } => {
                self.subscriber_rtt(transport, &track, rtt_ms, received_at);
            }
            MediaEvent::DataFanoutCompleted { .. } => {}
            MediaEvent::DataWriteAdmission {
                request,
                to,
                kind,
                payload,
                expected_transport,
            } => self.admit_api_data_write(request, to, kind, payload, expected_transport),
            MediaEvent::JoiningReliableReplayed {
                participant,
                transport,
            } => self.joining_reliable_replayed(&participant, transport),
            MediaEvent::PrimaryTransportEstablished {
                participant,
                transport,
            } => {
                self.primary_transport_established(&participant, transport);
            }
            MediaEvent::SubscriptionRemoved {
                subscriber,
                track_sid,
            } => self.subscription_removed(&subscriber, &track_sid, now),
            MediaEvent::DataSendError {
                participant,
                transport,
            } => {
                if self.policy.reconnect_on_data_channel_error
                    && self
                        .participants
                        .get(&participant)
                        .is_some_and(|p| p.has_transport(transport) && !p.is_disconnected())
                {
                    self.full_reconnect(&participant, now);
                }
            }
            MediaEvent::MaxAvailableLayerChanged {
                participant,
                transport,
                track_sid,
                mime_type,
                spatial,
            } => {
                let Some(p) = self.participants.get(&participant)
                    .filter(|p| !p.is_disconnected() && p.publish_transport() == transport)
                else {
                    return;
                };
                let Some(track) = p.published(&track_sid).or_else(|| {
                    p.deferred_publications.iter().map(|d| &d.info).find(|t| t.sid == track_sid)
                }) else {
                    return;
                };
                if track.kind != TrackKind::Video {
                    return;
                }
                let layers = video_layers(track, &mime_type);
                let quality = layers.iter()
                    .find(|l| spatial >= 0 && l.spatial_layer == spatial)
                    .map_or(VideoQuality::Off, |l| l.quality);
                let (width, height) = layers.iter()
                    .find(|l| quality != VideoQuality::Off && l.quality == quality)
                    .map_or((0, 0), |l| (l.width, l.height));
                self.effects.push(Effect::MaxLayerChanged(crate::events::MaxLayerEvent {
                    room_sid: self.info.sid.clone(),
                    room_name: self.info.name.clone(),
                    participant,
                    track: track_sid,
                    quality,
                    width,
                    height,
                }));
            }
            MediaEvent::TrackVideoSizeChanged {
                participant,
                transport,
                track_sid,
                mime_type,
                sizes,
            } => self.track_video_size_changed(&participant, transport, &track_sid, &mime_type, &sizes),
            MediaEvent::RemoteDescriptionRejected {
                participant,
                id,
                message,
            } => {
                if self
                    .participants
                    .get(&participant)
                    .is_some_and(|p| p.capabilities.one_shot)
                {
                    self.signal(
                        &participant,
                        SignalEvent::RequestResponse {
                            token: id,
                            request_id: id,
                            outcome: crate::session::RequestOutcome::UnclassifiedError,
                            message,
                        },
                    );
                }
            }
            MediaEvent::SubscriptionPrepared {
                subscriber,
                track_sid,
            } => {
                if let Some(sub) = self
                    .participants
                    .get_mut(&subscriber)
                    .filter(|p| p.info.permission.can_subscribe)
                    .and_then(|p| p.subscriptions.get_mut(&track_sid))
                    && sub.requested
                {
                    sub.desired_since = None;
                    if sub.resume_attempt(&mut self.lifecycle, now) {
                        // Only startAttemptAfterUserError restarts the bind clock on success.
                        if let Some(watch) = self.subscription_monitors
                            .get_mut(&(subscriber.clone(), track_sid.clone()))
                        {
                            watch.started = now;
                        }
                        self.effects.push(Effect::subscription(
                            &self.info, &subscriber, &track_sid, crate::events::SubscriptionChange::Requested,
                        ));
                    }
                    // addSubscriber succeeded. Go resets numAttempts here,
                    // even when permission is revoked before the SDP bind.
                    sub.attempt_reported = false;
                    sub.prepared = true;
                    if let (Some(pacer), Some(delays)) =
                        (&self.subscribe_pacer, sub.pace_delays.take())
                    {
                        pacer.record(delays);
                    }
                    if !sub.synchronous_setup
                        && let Some(publisher) = self.track_owner.get(&track_sid).cloned()
                    {
                        self.mark_route(&subscriber, &publisher, &track_sid);
                    }
                }
            }
            MediaEvent::LocalDescription {
                participant,
                kind,
                mut sdp,
                trickle_only,
                id,
                mid_to_track_id,
                ..
            } => {
                if trickle_only {
                    sdp = sdp
                        .split_inclusive('\n')
                        .filter(|line| {
                            !line.starts_with("a=candidate:")
                                && line.trim_end_matches(['\r', '\n']) != "a=end-of-candidates"
                        })
                        .collect();
                }
                let ev = match kind {
                    SdpType::Offer => SignalEvent::Offer {
                        sdp,
                        id,
                        mid_to_track_id,
                    },
                    SdpType::Answer => SignalEvent::Answer {
                        sdp,
                        id,
                        mid_to_track_id,
                    },
                };
                self.signal(&participant, ev);
            }
            MediaEvent::LocalCandidate {
                participant,
                target,
                candidate,
                last,
            } => {
                self.signal(
                    &participant,
                    SignalEvent::Trickle {
                        candidate,
                        target,
                        last,
                    },
                );
            }
            MediaEvent::MediaSectionsRequirement {
                participant,
                audios,
                videos,
            } => {
                self.signal(
                    &participant,
                    SignalEvent::MediaSectionsRequirement { audios, videos },
                );
            }
            MediaEvent::PublicationRtpRegistered {
                participant,
                transport,
                track_sid,
                mime_type,
                payload_type,
                receiver_layers,
            } => {
                let Some(p) = self
                    .participants
                    .get(&participant)
                    .filter(|p| !p.is_disconnected() && p.publish_transport() == transport)
                else {
                    return;
                };
                // Validate the exact live publication before mutating deferred
                // metadata. A canceled SID cannot fall back to another track.
                let Some(track) = p
                    .info
                    .tracks
                    .iter()
                    .find(|t| t.sid == track_sid)
                    .or_else(|| {
                        p.deferred_publications
                            .iter()
                            .find(|d| d.info.sid == track_sid)
                            .map(|d| &d.info)
                    })
                else {
                    return;
                };
                if !track.kind.accepts_media_mime(&mime_type)
                    || (track.kind == TrackKind::Video
                        && p.capabilities.video_publication_requires_rtp
                        && payload_type == 0)
                {
                    return;
                }
                let one_shot = p.capabilities.one_shot;
                let kind = track.kind;
                if receiver_layers
                    .as_ref()
                    .is_some_and(|layers| kind != TrackKind::Video || layers.is_empty())
                {
                    return;
                }
                if undeclared_video_codec(track, &mime_type) {
                    self.release_unknown_codec(&participant, &track_sid, &mime_type, now);
                    return;
                }
                // An authenticated packet identifies a receiver without negotiated RIDs
                // even when SDP supplied no SSRC and the first frame is incomplete.
                let receiver_layers = receiver_layers.or_else(|| {
                    p.deferred_publications
                        .iter()
                        .any(|d| {
                            if d.info.sid != track_sid || !d.needs_rtp {
                                return false;
                            }
                            let mid = track.codecs.iter()
                                .find(|c| c.mime_type.eq_ignore_ascii_case(&mime_type) && !c.mid.is_empty())
                                .map_or(&track.mid, |c| &c.mid);
                            !d.rid_snapshot_mids.contains(mid)
                        })
                        .then(Vec::new)
                });
                if let Some(layers) = receiver_layers {
                    let deferred = self.participants.get_mut(&participant).and_then(|p| {
                        p.deferred_publications
                            .iter_mut()
                            .find(|d| d.info.sid == track_sid)
                    });
                    if let Some(deferred) = deferred {
                        update_receiver_metadata(&mut deferred.info, &mime_type, layers, one_shot);
                        // An SDP receiver belongs in the join snapshot. An early packet
                        // can enrich its metadata but must not announce it before DTLS.
                        if !deferred.needs_rtp {
                            deferred.sdp_registered = true;
                            return;
                        }
                        // Publish only after the observer/webhook snapshot is complete.
                        self.release_deferred_publications(&participant, Some(&track_sid), now);
                    } else {
                        self.track_media_started(&track_sid, mime_type, layers, now);
                    }
                } else if kind == TrackKind::Audio {
                    // An audio publication has no observed-RID snapshot, so the authenticated first
                    // packet is the only event that can carry its identity. The mime that event names is
                    // the publication's receiver codec, not the packet's payload type: Go wraps the
                    // track in `sfu.NewTrackRemoteFromSdp` (`participant.go:2405-2425`) and stamps the
                    // wrapper's codec together with the single codec entry the AddTrack request left
                    // unnamed (`ti.MimeType = track.Codec().MimeType` and
                    // `ti.Codecs[0].MimeType = …`, participant.go:3525-3529). The visibility gate is
                    // untouched, so this revises metadata only.
                    if p.info.tracks.iter().any(|t| t.sid == track_sid) {
                        self.track_media_started(&track_sid, mime_type.clone(), Vec::new(), now);
                    } else {
                        // A publication still waiting for its gate is stamped where it lives, so the
                        // frame that releases it cannot name the primary codec of its chain instead.
                        if let Some(deferred) =
                            self.participants.get_mut(&participant).and_then(|p| {
                                p.deferred_publications
                                    .iter_mut()
                                    .find(|d| d.info.sid == track_sid)
                            })
                        {
                            update_receiver_metadata(&mut deferred.info, &mime_type, Vec::new(), false);
                        }
                        return;
                    }
                } else if !p.info.tracks.iter().any(|t| t.sid == track_sid) {
                    // A RID publication still needs its layer snapshot.
                    return;
                }
                self.publication_observed(&participant, &track_sid, now);
            }
            MediaEvent::RemoteMediaRefreshed(media) => {
                if let Some(p) = self.participants.get_mut(&media.participant)
                    && p.publish_transport() == media.transport
                    && let Some(waiting) = p.parked_media.iter_mut().find(|old| {
                        old.transport == media.transport && old.mid == media.mid
                    })
                {
                    *waiting = media;
                }
            }
            MediaEvent::RemoteSectionInactive {
                participant,
                transport,
                mid,
            } => {
                if let Some(p) = self.participants.get_mut(&participant) {
                    p.parked_media.retain(|m| m.transport != transport || m.mid != mid);
                }
            }
            MediaEvent::PublisherCodecAlias { participant, transport, track_sid, cid, sdp_cid } => {
                if let Some(p) = self.participants.get_mut(&participant)
                    && !p.is_disconnected()
                    && p.publish_transport() == transport
                    && !sdp_cid.is_empty()
                    && !p.is_released_cid(&sdp_cid)
                    && let Some(track) = p.info.tracks.iter_mut()
                        .chain(p.pending.iter_mut().map(|pending| &mut pending.info))
                        // A backup may already be bound when a later offer
                        // supplies the primary alias, before DTLS or first RTP.
                        .chain(p.deferred_publications.iter_mut().map(|d| &mut d.info))
                        .find(|track| track.sid == track_sid)
                    && let Some(codec) = track.codecs.iter_mut().find(|c| c.cid == cid)
                    && codec.sdp_cid.is_empty()
                {
                    let kind = track.kind;
                    codec.sdp_cid = sdp_cid;
                    // A later offer may resolve an already announced MID.
                    // Retry only this alias, leaving unrelated receivers parked.
                    let ready: Vec<_> = p.parked_media.extract_if(.., |media| {
                        media.transport == transport
                            && media.kind == kind
                            && media.msid_track_id == codec.sdp_cid
                    }).collect();
                    for media in ready {
                        self.remote_media_added(media, now);
                    }
                }
            }
            MediaEvent::PublisherRidsChanged { participant, transport, track_sid, mid, rids } => {
                if let Some(p) = self.participants.get_mut(&participant)
                    && !p.is_disconnected()
                    && p.publish_transport() == transport
                    && let Some((track, snapshot_required)) = p.info.tracks.iter_mut()
                        .map(|t| (t, None))
                        .chain(p.deferred_publications.iter_mut().map(|d| {
                            (&mut d.info, Some(&mut d.rid_snapshot_mids))
                        }))
                        .find(|(t, _)| t.sid == track_sid && t.kind == TrackKind::Video)
                {
                    // Initial publication derives track layers from SDP. Later
                    // Go UpdateCodecRids only rewrites the selected codec.
                    if let Some(mids) = snapshot_required
                        && !mid.is_empty()
                        && (track.mid == mid || track.codecs.iter().any(|c| c.mid == mid))
                    {
                        if rids.is_empty() {
                            mids.remove(&mid);
                        } else {
                            mids.insert(mid.clone());
                        }
                        if track.mid == mid {
                            super::publish::apply_track_rids(track, 0, Some(&rids));
                        }
                    }
                    if let Some(codec) = track.codecs.iter_mut().find(|c| c.mid == mid) {
                        super::publish::apply_sdp_rids(&mut codec.layers, &rids);
                    }
                }
            }
            MediaEvent::RemoteMediaAdded(media) => self.remote_media_added(media, now),
            MediaEvent::LayerRepairBound {
                participant,
                transport,
                track_sid,
                primary,
                repair,
                rid,
            } => {
                // MediaTrackReceiver.setLayerRtxInfo updates both views internally.
                // Do not bump the participant version or signal a new publication.
                // RTX can arrive while the SDP receiver is still waiting for DTLS.
                if let Some(p) = self.participants.get_mut(&participant)
                    && !p.is_disconnected()
                    && p.publish_transport() == transport
                    && let Some(track) = p.info.tracks.iter_mut()
                        .chain(p.deferred_publications.iter_mut().map(|d| &mut d.info))
                        .find(|t| t.sid == track_sid && t.kind == TrackKind::Video)
                {
                    if let Some(layer) = track.codecs.iter_mut()
                        .flat_map(|codec| &mut codec.layers)
                        .find(|layer| layer.ssrc == primary)
                    {
                        layer.bind_repair(primary, repair, &rid);
                    }
                    if let Some(layer) = track.layers.iter_mut().find(|layer| layer.ssrc == primary) {
                        layer.bind_repair(primary, repair, &rid);
                    }
                }
            }
            MediaEvent::TrackMediaStarted {
                participant,
                transport,
                track_sid,
                mime_type,
                layers,
            } => {
                // A completed frame can outlive the publisher transport. Validate
                // its source before it can release a pending SID or update a live one.
                let Some(p) = self.participants.get_mut(&participant)
                    .filter(|p| !p.is_disconnected() && p.publish_transport() == transport)
                else {
                    return;
                };
                let one_shot = p.capabilities.one_shot;
                // A depacketized Opus frame cannot rename an audio/RED receiver.
                let frame_mime = |info: &TrackInfo, mime_type: String| {
                    if info.kind == TrackKind::Audio && !info.mime_type.is_empty()
                        && !info.mime_type.eq_ignore_ascii_case(&mime_type)
                    {
                        String::new()
                    } else {
                        mime_type
                    }
                };
                if let Some(deferred) = p.deferred_publications.iter_mut()
                    .find(|d| d.info.sid == track_sid)
                {
                    if !deferred.info.kind.accepts_media_mime(&mime_type) {
                        return;
                    }
                    let owner = participant;
                    let mime_type = frame_mime(&deferred.info, mime_type);
                    if undeclared_video_codec(&deferred.info, &mime_type) {
                        self.release_unknown_codec(&owner, &track_sid, &mime_type, now);
                        return;
                    }
                    update_receiver_metadata(&mut deferred.info, &mime_type, layers, one_shot);
                    // A complete frame may also precede the transport notification.
                    if deferred.needs_rtp {
                        self.release_deferred_publications(&owner, Some(&track_sid), now);
                    }
                    return;
                }
                if let Some(track) = p.published(&track_sid)
                    && track.kind.accepts_media_mime(&mime_type)
                {
                    let mime_type = frame_mime(track, mime_type);
                    self.track_media_started(&track_sid, mime_type, layers, now);
                }
            }
            MediaEvent::RemoteMediaStopped {
                transport,
                participant,
                track_sid,
            } => {
                // A late close from a retired publisher must not cancel the
                // replacement's pending publication or unpublish its live SID.
                if !self.participants.get(&participant)
                    .is_some_and(|p| p.publish_transport() == transport)
                {
                    return;
                }
                if !self.cancel_deferred_publication(&participant, &track_sid, now) {
                    self.unpublish_track(&participant, &track_sid, false, TrackClose::Announce, now);
                }
            }
            MediaEvent::TransportEstablished {
                participant,
                transport,
            } => {
                if let Some(p) = self.participants.get_mut(&participant)
                    && p.has_transport(transport)
                {
                    p.established_transports.insert(transport);
                }
            }
            MediaEvent::TransportConnected {
                participant,
                transport,
            } => {
                self.transport_connected(&participant, transport, now);
            }
            MediaEvent::TransportFailed {
                participant,
                transport,
                recovery_epoch,
            } => {
                if !self.participants.get(&participant).is_some_and(|p| {
                    p.media_recovery_epoch == recovery_epoch && p.has_transport(transport)
                }) {
                    return;
                }
                self.fallback_transport_failed(&participant, transport, now);
                self.transport_failed(&participant, transport, now);
            }
            MediaEvent::DataReceived {
                participant,
                kind,
                label,
                payload,
            } => {
                self.data_received_at(&participant, kind, &label, &payload, now);
            }
            MediaEvent::SubscriptionBound {
                subscriber,
                track_sid,
                ..
            } => {
                self.subscription_bound(&subscriber, &track_sid, now);
            }
            MediaEvent::SubscriptionStreamStarted { subscriber, track_sid, elapsed } => {
                if self.participants.get(&subscriber)
                    .and_then(|p| p.subscriptions.get(&track_sid))
                    .is_some_and(|s| s.requested && !s.closing)
                    && let Some(&kind) = self.track_kinds.get(&track_sid)
                {
                    if let Some(track) = self.track_owner.get(&track_sid)
                        .and_then(|owner| self.participants.get(owner))
                        .and_then(|p| p.published(&track_sid))
                    {
                        let p = &self.participants[&subscriber];
                        self.lifecycle.record_stream_time(
                            "subscribe-stream-start", track, p.client.sdk, p.info.kind, 1, elapsed,
                        );
                    }
                    self.lifecycle.record_pubsub_time("subscribe-stream-start", kind, true, elapsed);
                }
            }
            MediaEvent::SubscriptionFailed {
                subscriber,
                track_sid,
                error,
            } => {
                self.subscription_failed(&subscriber, &track_sid, error, now);
            }
            MediaEvent::StreamState {
                subscriber,
                publisher,
                track_sid,
                state,
            } => {
                self.signal(
                    &subscriber,
                    SignalEvent::StreamState(vec![StreamStateInfo {
                        participant_sid: publisher,
                        track_sid,
                        state,
                    }]),
                );
            }
            MediaEvent::SubscribedQuality {
                publisher,
                track_sid,
                codecs,
            } => {
                // Fixed Go applies both gates inside the publisher participant,
                // before it builds the message: the dynacast switch returns at
                // `participant.go:2906` and an empty demand returns at `:2910`.
                if !codecs.is_empty()
                    && self
                        .participants
                        .get(&publisher)
                        .is_some_and(|p| !p.disable_dynacast)
                {
                    let p = &self.participants[&publisher];
                    let receiver = p.published(&track_sid).or_else(|| {
                        p.deferred_publications.iter().map(|d| &d.info).find(|t| t.sid == track_sid)
                    });
                    if let Some(track) = receiver.filter(|t| t.kind == TrackKind::Video) {
                        for codec in &codecs {
                            // The signaling adapter uses short names. Go analytics uses
                            // the full MIME and a sparse track with top-level dimensions.
                            let name = codec.codec.rsplit('/').next().unwrap_or_default();
                            let mime = format!("video/{}", name.to_ascii_uppercase());
                            let quality = codec.qualities.iter()
                                .filter(|q| q.enabled)
                                .map(|q| q.quality)
                                .max()
                                .unwrap_or(VideoQuality::Off);
                            let (width, height) = video_layers(track, &mime).iter()
                                .find(|layer| layer.quality == quality)
                                .map_or((0, 0), |layer| (layer.width, layer.height));
                            let event = crate::events::MaxLayerEvent {
                                room_sid: self.info.sid.clone(),
                                room_name: self.info.name.clone(),
                                participant: publisher.clone(),
                                track: track_sid.clone(),
                                quality,
                                width,
                                height,
                            };
                            self.effects.push(Effect::MaxSubscribedQuality { event, mime });
                        }
                    }
                    self.signal(
                        &publisher,
                        SignalEvent::SubscribedQuality { track_sid, codecs },
                    );
                }
            }
            MediaEvent::SubscribedAudioCodec {
                publisher,
                track_sid,
                codecs,
            } => {
                // The audio callback is the same pair of returns
                // (`participant.go:2959` and `:2963`), not a filter inside the
                // manager that measured the demand.
                if !codecs.is_empty()
                    && self
                        .participants
                        .get(&publisher)
                        .is_some_and(|p| !p.disable_dynacast)
                {
                    self.signal(
                        &publisher,
                        SignalEvent::SubscribedAudioCodec { track_sid, codecs },
                    );
                }
            }
            MediaEvent::AudioLevels(levels) => self.handle_audio_levels(levels),
            MediaEvent::MicrophoneLevel { track_sid, level } => {
                if self.track_owner.contains_key(&track_sid) {
                    self.microphone_levels.insert(track_sid, level);
                }
            }
            MediaEvent::Quality(samples) => self.handle_quality(samples),
            MediaEvent::TrackQualityChanged(sample) => self.cache_track_quality(sample),
            MediaEvent::NegotiationFailed {
                participant,
                recovery_epoch,
            } => {
                if self
                    .participants
                    .get(&participant)
                    .is_some_and(|p| p.media_recovery_epoch == recovery_epoch)
                {
                    self.full_reconnect(&participant, now);
                }
            }
        }
    }

    fn track_media_started(
        &mut self,
        track_sid: &TrackSid,
        mime_type: String,
        layers: Vec<VideoLayer>,
        now: Instant,
    ) {
        let Some(owner) = self.track_owner.get(track_sid).cloned() else {
            return;
        };
        let changed = {
            let Some(p) = self.participants.get_mut(&owner) else {
                return;
            };
            let one_shot = p.capabilities.one_shot;
            let Some(track) = p.published_mut(track_sid) else {
                return;
            };
            if undeclared_video_codec(track, &mime_type) {
                return;
            }
            let changed = update_receiver_metadata(track, &mime_type, layers, one_shot);
            if changed {
                p.mark_dirty();
            }
            changed
        };
        if changed {
            self.broadcast_participant(&owner, false, false, now);
        }
    }

    fn transport_connected(&mut self, sid: &ParticipantSid, transport: TransportId, now: Instant) {
        let became_active = {
            let Some(p) = self.participants.get_mut(sid) else {
                return;
            };
            if !p.has_transport(transport) {
                return;
            }
            // Connected is a stronger PC!=New fact, including for alternate
            // engine implementations; native Checking has its earlier producer.
            p.established_transports.insert(transport);
            if p.transports.iter().any(|(id, role)| {
                *id == transport
                    && matches!(
                        role,
                        crate::media_api::PcRole::Publisher | crate::media_api::PcRole::Single
                    )
            }) && self.publisher_connected.insert(sid.clone())
            {
                p.publisher_first_connected_at.get_or_insert(now);
                for ((owner, _), watch) in &mut self.publication_monitors {
                    if owner == sid {
                        watch.connected(now);
                    }
                }
            }
            p.fallback.connected(transport, now);
            // A late connection (including the other PC) is not a resume.
            // Keep the first failure deadline until the ICE restart in join.rs.
            if transport != p.primary || p.ever_active {
                false
            } else {
                p.ever_active = true;
                p.active_at = Some(now);
                p.set_state(ParticipantState::Active)
            }
        };
        self.downtracks_connected(sid, transport);
        if !became_active {
            self.release_deferred_publications(sid, None, now);
            return;
        }
        self.lifecycle.participant_rtc_active += 1;
        // `rtc_success` is the first primary-transport connection of a session,
        // recorded independently of `rtc_active`: a later resume re-activation
        // increments `rtc_active` without ever reaching this branch, so it does
        // not produce a second success, and this is not an alias of the active gauge.
        if let Some(p) = self.participants.get(sid) {
            self.lifecycle.record_start(
                &p.client,
                p.rtc_warp,
                now.saturating_duration_since(p.session_started_at),
            );
            // Upstream labels the activation with the participant's own warp bit and
            // an empty `sdk` (`room.go:1314` passes `p.IsWarpEnabled()` into
            // `IncrementParticipantRtcActive(1, isWarp)`).
            *self
                .lifecycle
                .rtc_labels
                .active
                .entry(p.rtc_warp)
                .or_default() += 1;
            *self
                .lifecycle
                .rtc_labels
                .success
                .entry((p.client.sdk, p.rtc_warp))
                .or_default() += 1;
        }
        // Go makes an SDP-declared section part of the participant at its OnTrack moment —
        // this same transport-connected turn for a WHIP receiver — and sends the notice from the
        // goroutine spawned there (`participant.go:3730` vs `:3574-3605`). So the join payload, which
        // Go marshals from the published set (`room.go:1237-1271` -> `ToProtoWithVersion`), carries
        // those sections even when no RTP has gone out, while their `track_published` notices stay
        // below the join. Promote here, announce where the release used to publish.
        let promoted = self.promote_ready_deferred_publications(sid, now);
        self.broadcast_participant(sid, false, true, now);
        let info = match self.participants.get_mut(sid) {
            Some(p) => p.snapshot(),
            None => return,
        };
        // Go announces a join from the room it has *published*, not the room it reads: the ACTIVE branch
        // of `Room.onStateChange` hands `r.ToProto()` to `Telemetry.ParticipantActive`
        // (`room.go:1264-1266`), and that call is the only producer of the `participant_joined` webhook
        // (`pkg/telemetry/events.go:120-127`) -- the `Telemetry.ParticipantJoined` that runs beside the
        // join request (`roommanager.go:612`, read at `:315`) builds an analytics event instead
        // (`events.go:101-106`). `ToProto()` is the proxy's cached message (`room.go:324-326`,
        // `protoproxy.go:86-90`), and `Join` marks it dirty without `immediate` for anyone who is not a
        // recorder (`room.go:485-489`, `protoproxy.go:62-80`), so a member reaching ACTIVE inside the
        // interval is announced against a snapshot that predates them.
        let room = self.published_room();
        self.event(EngineEvent::ParticipantJoined {
            room,
            participant: info,
        });
        self.subscribe_to_existing(sid, now);
        self.announce_promoted_publications(sid, promoted, now);
        self.release_deferred_publications(sid, None, now);
    }

    // As in onAnyTransportFailed, only notify and arm cleanup here. The
    // failure, TCP timeout and receiver-loss paths each select fallback once.
    pub(super) fn transport_failed(
        &mut self,
        sid: &ParticipantSid,
        transport: TransportId,
        now: Instant,
    ) {
        if self
            .participants
            .get(sid)
            .is_some_and(|p| p.capabilities.one_shot && p.has_transport(transport))
        {
            self.remove_participant(sid, DisconnectReason::ConnectionTimeout, false, now);
            return;
        }
        let notify = {
            let Some(p) = self.participants.get_mut(sid) else {
                return;
            };
            if !p.has_transport(transport) || p.transport_failed_at.is_some() {
                return;
            }
            // Any failed transport starts the resume flow (participant.go:2792-2813).
            p.transport_failed_at = Some(now);
            p.signal_connected
        };
        if notify {
            self.send_leave(
                sid,
                DisconnectReason::ConnectionTimeout,
                LeaveAction::Resume,
            );
            self.effects.push(Effect::CloseSignal { to: sid.clone() });
        }
    }
}

fn undeclared_video_codec(track: &TrackInfo, mime_type: &str) -> bool {
    track.kind == TrackKind::Video
        && !mime_type.is_empty()
        && !track.codecs.is_empty()
        && !(track.codecs.len() == 1 && track.codecs[0].mime_type.is_empty())
        && !track
            .codecs
            .iter()
            .any(|codec| codec.mime_type.eq_ignore_ascii_case(mime_type))
}

// Go assigns TrackInfo.Version once on publication. Receiver observations
// enrich the same publication, even when a backup codec binds later.
fn update_receiver_metadata(
    track: &mut TrackInfo,
    mime_type: &str,
    mut layers: Vec<VideoLayer>,
    one_shot: bool,
) -> bool {
    let mut changed = false;
    let codec_index = track
        .codecs
        .iter()
        .position(|codec| codec.mime_type.eq_ignore_ascii_case(mime_type))
        .unwrap_or(0);
    // Go keeps receiver bindings by codec and quality. A delayed frame
    // snapshot may predate the SDP mapping or a separate RTX notification.
    let previous = track.codecs.get(codec_index)
        .map_or(&track.layers, |codec| &codec.layers);
    for layer in &mut layers {
        let Some(old) = previous.iter().find(|old| old.quality == layer.quality) else {
            continue;
        };
        if (one_shot || track.source == TrackSource::ScreenShare)
            && (old.width != 0 || old.height != 0)
        {
            layer.width = old.width;
            layer.height = old.height;
        }
        // UpdateCodecRids may have applied a newer offer since the frame
        // was queued. Match Go UpdateTrackInfo by retaining its nonempty RID.
        if !old.rid.is_empty() && old.rid != layer.rid {
            layer.rid.clone_from(&old.rid);
        }
        if old.ssrc != 0 {
            // Never attach a different source's repair stream to this primary.
            if old.ssrc != layer.ssrc || old.repair_ssrc != 0 {
                layer.repair_ssrc = old.repair_ssrc;
            }
            layer.ssrc = old.ssrc;
        } else if layer.ssrc != 0
            && track.codecs.get(codec_index).is_some_and(|codec| {
                codec.layer_mode != VideoLayerMode::MultipleSpatialLayersPerStream
            })
            && previous.iter().any(|other| {
                other.ssrc == layer.ssrc && other.spatial_layer != layer.spatial_layer
            })
        {
            // A repeated simulcast source cannot bind a second spatial layer.
            layer.ssrc = 0;
            layer.repair_ssrc = 0;
        }
    }
    // A backup receiver must not replace the primary TrackInfo metadata.
    if codec_index == 0 && !mime_type.is_empty() && track.mime_type != mime_type {
        track.mime_type = mime_type.to_owned();
        changed = true;
    }
    if let Some(codec) = track.codecs.get_mut(codec_index) {
        // Go MaybeSetSimulcast latches once the primary receiver has two
        // upstream tracks. Legacy AddTrack may declare only common layers.
        if !track.simulcast
            && track.kind == TrackKind::Video
            && codec_index == 0
            && codec.layer_mode != VideoLayerMode::MultipleSpatialLayersPerStream
            && let Some(first) = layers.iter().find(|layer| layer.ssrc != 0)
            && layers.iter().any(|layer| {
                layer.ssrc != 0
                    && layer.ssrc != first.ssrc
                    && layer.spatial_layer != first.spatial_layer
            })
        {
            track.simulcast = true;
            changed = true;
        }
        if !mime_type.is_empty() && codec.mime_type != mime_type {
            codec.mime_type = mime_type.to_owned();
            changed = true;
        }
        if !layers.is_empty() && codec.layers != layers {
            codec.layers = layers.to_vec();
            changed = true;
        }
    }
    if codec_index == 0 && !layers.is_empty() && track.layers != layers {
        track.layers = layers;
        changed = true;
    }
    changed
}

impl Room {
    /// Fixed MediaTrackReceiver.UpdateVideoSize: strict maximum-width pairing,
    /// update only matching codec layers and preserve unknown/zero layer entries.
    fn track_video_size_changed(
        &mut self,
        participant: &ParticipantSid,
        transport: TransportId,
        sid: &TrackSid,
        mime: &str,
        sizes: &[(u32, u32)],
    ) {
        if sizes.len() > 3 {
            return;
        }
        let Some(p) = self.participants.get_mut(participant)
            .filter(|p| !p.is_disconnected() && p.publish_transport() == transport)
        else {
            return;
        };
        // A bound receiver may report its only size change before DTLS.
        // Check the same publisher and transport for both publication states.
        let one_shot = p.capabilities.one_shot;
        if let Some(track) = p.info.tracks.iter_mut()
            .chain(p.deferred_publications.iter_mut().map(|d| &mut d.info))
            .find(|track| track.sid == *sid)
            && track.kind == TrackKind::Video
            && (one_shot || track.source == TrackSource::ScreenShare)
            // UpdateVideoSize requires a receiver for this exact codec.
            && track.kind.accepts_media_mime(mime)
            && track.codecs.iter().any(|codec| {
                !codec.mid.is_empty() && codec.mime_type.eq_ignore_ascii_case(mime)
            })
            && track.apply_observed_video_sizes(mime, sizes)
        {
            // Receiver observations affect layer selection without broadcasting.
            self.refresh_video_spec(participant, sid, true);
        }
    }
}
