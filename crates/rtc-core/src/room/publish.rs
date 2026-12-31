//! Publishing: AddTrack → TrackPublished, media matching, unpublish, mute
//! (signaling.md §4, sfu-media.md §1.2, §7).

use std::time::Instant;

use super::participant::PendingTrack;
use super::*;
use crate::events::EngineEvent;
use crate::media_api::{MediaCommand, PublishedTrackSpec, RemoteMedia};
use crate::session::{AddTrack, RequestOutcome};

impl Room {
    pub(super) fn add_track(&mut self, sid: &ParticipantSid, req: AddTrack, now: Instant) {
        self.add_track_with_info(sid, req, now, None);
    }
    fn record_publish_request(&mut self, sid: &ParticipantSid, info: &TrackInfo) {
        let event = crate::events::TrackPublishRequestEvent {
            room_sid: self.info.sid.clone(),
            room_name: self.info.name.clone(),
            participant: sid.clone(),
            identity: self.participants[sid].info.identity.clone(),
            track: info.clone(),
        };
        self.effects.push(Effect::TrackPublishRequested(event));
    }

    fn add_track_with_info(
        &mut self,
        sid: &ParticipantSid,
        mut req: AddTrack,
        now: Instant,
        queued_info: Option<(TrackInfo, Instant)>,
    ) {
        let supports_rr = match self.participants.get(sid) {
            Some(p) => p.capabilities.request_response,
            None => return,
        };
        let token = req.token;
        let reject = |room: &mut Room, outcome: RequestOutcome, message: String| {
            if supports_rr {
                room.signal(
                    sid,
                    SignalEvent::RequestResponse {
                        token,
                        request_id: 0,
                        outcome,
                        message,
                    },
                );
            }
        };
        // `validAddTrackRequest` (`participant.go:5233-5247`) runs before anything else the
        // source does with an AddTrack: the description outlives the request, so it is bounded
        // ahead of the grant, the type and every pending-slot decision.
        if !valid_add_track_request(&req) {
            return reject(
                self,
                RequestOutcome::InvalidRequest,
                "track description exceeds limits".to_string(),
            );
        }
        // A source this server cannot name is bounded before it authorises anything, and the
        // bounded value is what the publication keeps (`participant.go:1496-1499`).
        req.source = bound_track_source(req.source);
        let allowed = self
            .participants
            .get(sid)
            .is_some_and(|p| p.grants.video.can_publish_source(req.source));
        // Only a new AddTrack needs admission. Go wakes an already accepted
        // replacement when the old CID closes, then checks the current grant
        // in onMediaTrack before the new receiver may bind.
        if queued_info.is_none() && !allowed {
            return reject(self, RequestOutcome::NotAllowed, String::new());
        }
        if !matches!(req.kind, TrackKind::Audio | TrackKind::Video) {
            return reject(self, RequestOutcome::UnsupportedType, String::new());
        }
        if !valid_track_source_kind(req.source, req.kind) {
            return reject(
                self,
                RequestOutcome::InvalidRequest,
                format!(
                    "track source {} does not match kind {}",
                    track_source_name(req.source),
                    req.kind.prom_label()
                ),
            );
        }
        if !valid_video_layers(&req) {
            return reject(self, RequestOutcome::InvalidRequest, String::new());
        }
        // `clearServerOwnedFields` (`participant.go:3379-3386`): a client declares which quality
        // it means, never which spatial index, RID or SSRC that quality has. Both the pending
        // declaration and the codec-update path below take the cleared layers, as upstream does.
        clear_server_owned_layers(&mut req);

        // The SDK first declares available codecs, then assigns a CID when a
        // subscriber asks it to publish one (Go UpdateCodecInfo).
        if let Some(existing) = req.sid.clone() {
            let updated = {
                let Some(p) = self.participants.get_mut(sid) else {
                    return;
                };
                match p.published_mut(&existing) {
                    Some(track) => {
                        for c in &req.simulcast_codecs {
                            let name = normalized_codec_name(&c.codec);
                            if let Some(codec) = track.codecs.iter_mut().find(|codec| {
                                codec.mime_type.split_once('/')
                                    .and_then(|(_, subtype)| normalized_codec_name(subtype)) == name
                            }) {
                                codec.cid.clone_from(&c.cid);
                                if !c.layers.is_empty() {
                                    codec.layers.clone_from(&c.layers);
                                    // UpdateCodecInfo derives default RIDs from the
                                    // qualities present, retaining client layer order.
                                    apply_sdp_rids(&mut codec.layers, &[]);
                                    for layer in &mut codec.layers {
                                        layer.rid = ["q", "h", "f"][layer.spatial_layer as usize].into();
                                    }
                                }
                            }
                        }
                        let t = track.clone();
                        p.mark_dirty();
                        Some(t)
                    }
                    None => None,
                }
            };
            match updated {
                Some(track) => {
                    let spec = published_spec(&track, &req.cid);
                    let transport = self.participants.get(sid).map(|p| p.publish_transport());
                    if let Some(transport) = transport {
                        self.media(MediaCommand::ExpectTrack {
                            transport,
                            track: spec.clone(),
                        });
                        self.media(MediaCommand::UpdatePublishedTrack { track: spec });
                    }
                    self.signal(
                        sid,
                        SignalEvent::TrackPublished {
                            cid: req.cid.clone(),
                            track,
                        },
                    );
                    self.retry_parked_media(sid, now);
                }
                // The source answers this branch with a bare reason: no message text
                // (participant.go:3076-3086).
                None => reject(self, RequestOutcome::NotFound, String::new()),
            }
            return;
        }

        // The source decides the pending-slot cap first, and frees the slots a stalled publisher is
        // holding before it refuses (`addPendingTrack`, participant.go:3094-3100). A client can abandon
        // a publish without any signal the server acts on; both engines default
        // `reconnect_on_publication_error` to false, so without the reclaim a participant that reaches
        // the cap is locked out of publishing for the rest of the peer connection.
        // Promotion consumes the slot already reserved by the queued CID.
        let new_attempt = queued_info.is_none();
        let created_at = queued_info.as_ref().map_or(now, |(_, start)| *start);
        let queued_info = queued_info.map(|(info, _)| info);
        if new_attempt {
            let pending_count = self.reclaim_at_pending_cap(sid, now);
            if pending_count >= MAX_PENDING_TRACKS {
                return reject(
                    self,
                    RequestOutcome::LimitExceeded,
                    format!(
                        "too many pending tracks, rejecting new track, numPendingTracks: {pending_count}"
                    ),
                );
            }
        }

        // A newly authorized AddTrack starts a fresh publication lifecycle. Its
        // cid may have been remembered when an earlier request was cancelled.
        if new_attempt && let Some(p) = self.participants.get_mut(sid) {
            let before = p.released_cids.len();
            p.released_cids.retain(|group| {
                !group.contains(&req.cid)
                    && !req
                        .simulcast_codecs
                        .iter()
                        .any(|codec| group.contains(&codec.cid))
            });
            if p.released_cids.len() != before {
                self.sync_released_track_cids(sid);
            }
        }
        let p = &self.participants[sid];
        let pending = p
            .pending
            .iter()
            .chain(
                p.deferred_publications
                    .iter()
                    .map(|d| &d.pending),
            )
            .find(|t| t.request.cid == req.cid);
        if pending.is_some()
            || (new_attempt && p.queued.contains_key(&req.cid))
            || p.info.tracks.iter().any(|t| track_has_cid(t, &req.cid))
        {
            let queue = p.queued.get(&req.cid);
            let created_at = pending
                .or_else(|| queue?.front())
                .map_or(created_at, |t| t.created_at);
            // Go keeps up to three pending trackInfos per CID. An open
            // publication is no longer pending, but its replacements are.
            let group = queue.map_or(0, |q| q.len()) + usize::from(pending.is_some());
            if group >= MAX_QUEUED_PER_CID {
                return reject(
                    self,
                    RequestOutcome::LimitExceeded,
                    format!(
                        "too many pending queued tracks, rejecting new track, numPendingTracksQueued: {group}"
                    ),
                );
            }
            if new_attempt {
                self.lifecycle.publish_outcome(req.kind, "attempt", 1);
            }
            // ParticipantImpl.setTrackID shares a SID across a pending
            // group. A published track alone starts a fresh replacement group.
            let info = queued_info.unwrap_or_else(|| {
                let shared_sid = pending
                    .map(|t| t.info.sid.clone())
                    .or_else(|| queue?.front().map(|t| t.info.sid.clone()));
                self.build_track_info(
                    &req,
                    shared_sid,
                    p.capabilities.incomplete_rtcp_sender_reports,
                    p.codec_restrictions,
                )
            });
            // Go registers even a queued AddTrack with the supervisor.
            if new_attempt {
                self.publication_pending(sid, &info.sid, info.muted, now);
                self.record_publish_request(sid, &info);
            }
            self.participants
                .get_mut(sid)
                .expect("checked")
                .queued
                .entry(req.cid.clone())
                .or_default()
                .push_back(PendingTrack { request: req, info, created_at });
            return reject(self, RequestOutcome::Queued, String::new());
        }

        if new_attempt {
            self.lifecycle.publish_outcome(req.kind, "attempt", 1);
        }
        let incomplete_sr = self
            .participants
            .get(sid)
            .expect("checked")
            .capabilities
            .incomplete_rtcp_sender_reports;
        let info = queued_info.unwrap_or_else(|| {
            self.build_track_info(
                &req,
                None,
                incomplete_sr,
                self.participants[sid].codec_restrictions,
            )
        });
        // A queued declaration already emitted its request at admission.
        if new_attempt {
            self.record_publish_request(sid, &info);
        }
        let spec = published_spec(&info, &req.cid);
        let transport = {
            let p = self.participants.get_mut(sid).expect("checked");
            p.pending.push(PendingTrack {
                created_at,
                request: req.clone(),
                info: info.clone(),
            });
            p.publish_transport()
        };
        // Promotion must not reset a replacement's original timeout.
        if new_attempt
            || !self
                .publication_monitors
                .contains_key(&(sid.clone(), info.sid.clone()))
        {
            self.publication_pending(sid, &info.sid, info.muted, now);
        }
        self.signal(
            sid,
            SignalEvent::TrackPublished {
                cid: req.cid.clone(),
                track: info,
            },
        );
        self.media(MediaCommand::ExpectTrack {
            transport,
            track: spec,
        });

        if new_attempt {
            self.retry_parked_media(sid, now);
        }
    }

    // Go retries pending receivers after acknowledging both new tracks and
    // existing-SID codec updates. New arrivals may still need a later CID.
    fn retry_parked_media(&mut self, sid: &ParticipantSid, now: Instant) {
        let parked: Vec<RemoteMedia> = match self.participants.get_mut(sid) {
            Some(p) => std::mem::take(&mut p.parked_media),
            None => Vec::new(),
        };
        for media in parked {
            self.remote_media_added(media, now);
        }
    }

    fn build_track_info(
        &self,
        req: &AddTrack,
        reserved_sid: Option<TrackSid>,
        incomplete_sr: bool,
        rules: crate::client_codecs::CodecRestrictions,
    ) -> TrackInfo {
        let mut layers = req.layers.clone();
        layers.sort_by_key(|l| l.quality);
        let single_layer_mode = if incomplete_sr {
            VideoLayerMode::OneSpatialLayerPerStreamIncompleteRtcpSr
        } else {
            VideoLayerMode::OneSpatialLayerPerStream
        };

        let mut codecs = Vec::new();
        if req.simulcast_codecs.is_empty() {
            codecs.push(TrackCodec {
                mime_type: String::new(),
                mid: String::new(),
                cid: req.cid.clone(),
                sdp_cid: String::new(),
                layers: layers.clone(),
                layer_mode: single_layer_mode,
            });
        } else {
            let prefix = if req.kind == TrackKind::Audio {
                "audio/"
            } else {
                "video/"
            };
            for c in &req.simulcast_codecs {
                let mut mime = if c.codec.starts_with(prefix) {
                    c.codec.clone()
                } else {
                    format!("{prefix}{}", c.codec)
                };
                if !rules.can_publish(&mime) || !self.codec_enabled(&mime) {
                    mime = self.fallback_codec(req.kind, rules);
                }
                if codecs.iter().any(|tc: &TrackCodec| tc.mime_type == mime) {
                    continue;
                }
                let svc = is_svc(&mime);
                let codec_name = mime
                    .split_once('/')
                    .and_then(|(_, name)| normalized_codec_name(name));
                let mut codec_layers = req
                    .simulcast_codecs
                    .iter()
                    .find(|codec| normalized_codec_name(&codec.codec) == codec_name)
                    .filter(|codec| !codec.layers.is_empty())
                    .map_or(&req.layers, |codec| &codec.layers)
                    .clone();
                codec_layers.sort_by_key(|layer| layer.quality);
                codecs.push(TrackCodec {
                    mime_type: mime,
                    mid: String::new(),
                    cid: c.cid.clone(),
                    sdp_cid: String::new(),
                    layers: codec_layers,
                    layer_mode: if req.kind == TrackKind::Audio
                        || c.layer_mode != VideoLayerMode::Unused
                    {
                        c.layer_mode
                    } else if svc {
                        VideoLayerMode::MultipleSpatialLayersPerStream
                    } else {
                        single_layer_mode
                    },
                });
            }
        }
        let simulcast = !req.simulcast_codecs.is_empty()
            && codecs.first().is_some_and(|codec| {
                codec.layer_mode != VideoLayerMode::MultipleSpatialLayersPerStream
                    && codec.layers.len() > 1
            });

        // Fixed Go utils.DedupeSlice sorts signed enum values before compacting.
        let mut audio_features = req.audio_features.clone();
        audio_features.sort_by_key(|feature| feature.as_i32());
        audio_features.dedup();
        let mut packet_trailer_features = req.packet_trailer_features.clone();
        packet_trailer_features.sort();
        packet_trailer_features.dedup();
        if req.stereo && !audio_features.contains(&AudioFeature::Stereo) {
            audio_features.push(AudioFeature::Stereo);
        }
        if req.disable_dtx && !audio_features.contains(&AudioFeature::NoDtx) {
            audio_features.push(AudioFeature::NoDtx);
        }
        let stream = if req.stream.is_empty() {
            match req.source {
                TrackSource::Camera | TrackSource::Microphone => "camera".to_string(),
                TrackSource::ScreenShare | TrackSource::ScreenShareAudio => "screen".to_string(),
                TrackSource::Unknown | TrackSource::Unrecognized(_) => "unknown".to_string(),
            }
        } else {
            req.stream.clone()
        };
        let backup_codec_policy = if req.kind == TrackKind::Audio
            && req.backup_codec_policy != BackupCodecPolicy::Regression
        {
            BackupCodecPolicy::Simulcast
        } else {
            req.backup_codec_policy
        };

        TrackInfo {
            sid: reserved_sid.unwrap_or_else(|| self.track_sid_for(req)),
            kind: req.kind,
            name: req.name.clone(),
            muted: req.muted,
            width: req.width,
            height: req.height,
            simulcast,
            source: req.source,
            layers,
            mime_type: String::new(),
            mid: String::new(),
            codecs,
            disable_red: req.disable_red,
            disable_dtx: req.disable_dtx,
            stereo: req.stereo,
            encryption: req.encryption,
            stream,
            version: TimedVersion::now(),
            audio_features,
            packet_trailer_features,
            backup_codec_policy,
        }
    }

    /// `TR_` + kind (`V`/`A`) + source (`C`/`M`/`S`/`s`) + 12 random chars.
    fn track_sid_for(&self, req: &AddTrack) -> TrackSid {
        let kind = match req.kind {
            TrackKind::Video => "V",
            _ => "A",
        };
        let source = match req.source {
            TrackSource::Camera => "C",
            TrackSource::Microphone => "M",
            TrackSource::ScreenShare => "S",
            TrackSource::ScreenShareAudio => "s",
            TrackSource::Unknown | TrackSource::Unrecognized(_) => "",
        };
        TrackSid(crate::ids::new_sid(&format!(
            "{}{kind}{source}",
            crate::ids::TRACK_PREFIX
        )))
    }

    fn codec_enabled(&self, mime: &str) -> bool {
        self.info
            .enabled_codecs
            .iter()
            .any(|c| c.fmtp_line.is_empty() && normalized_mime(&c.mime) == normalized_mime(mime))
    }

    fn fallback_codec(
        &self,
        kind: TrackKind,
        rules: crate::client_codecs::CodecRestrictions,
    ) -> String {
        if kind == TrackKind::Audio {
            return self
                .info
                .enabled_codecs
                .iter()
                .find(|c| c.mime.starts_with("audio/"))
                .map_or_else(|| "audio/opus".into(), |c| c.mime.clone());
        }
        let candidates = self.info.enabled_codecs.iter().filter(|c| {
            rules.can_publish(&c.mime)
                && c.mime.starts_with("video/")
                && !matches!(normalized_mime(&c.mime), Some("rtx" | "flexfec-03"))
        });
        // Go prepends each VP8, then appends H264 before the remaining codecs.
        candidates
            .clone()
            .rev()
            .find(|c| normalized_mime(&c.mime) == Some("vp8"))
            .or_else(|| {
                candidates
                    .clone()
                    .find(|c| normalized_mime(&c.mime) == Some("h264"))
            })
            .or_else(|| candidates.into_iter().next())
            .map_or_else(|| "video/VP8".into(), |c| c.mime.clone())
    }

    /// Match remote media to a pending track (signaling.md §4.1).
    pub(super) fn remote_media_added(&mut self, media: RemoteMedia, now: Instant) {
        let sid = media.participant.clone();
        let Some(p) = self.participants.get_mut(&sid) else {
            return;
        };
        if p.is_disconnected() || p.publish_transport() != media.transport {
            return;
        }
        // BindTrack needs a resolved section. Leave the declaration available
        // for the subsequent notification carrying the receiver's MID.
        if media.mid.is_empty() {
            return;
        }
        // An SDP section may still be waiting for the first RTP codec.
        if !media.mime_type.is_empty() && !media.kind.accepts_media_mime(&media.mime_type) {
            return;
        }
        // Go resolves an open publication before consulting cancelled pending
        // IDs. A SID-based backup update can explicitly reuse one of those IDs.
        let cid = &media.msid_track_id;
        let released = p.is_released_cid(cid);
        let owner = p.info.tracks.iter_mut().find_map(|track| {
            let index = track_codec_index(track, cid)?;
            Some((track, index, None))
        }).or_else(|| {
            // Both m-lines can arrive before DTLS or the first RTP packet.
            // Attach an explicitly declared sibling to the same SID without
            // exposing the publication or consuming a different AddTrack.
            if released || p.pending.iter().any(|pending| pending.request.cid == *cid) {
                return None;
            }
            p.deferred_publications.iter_mut().find_map(|d| {
                let index = track_codec_index(&d.info, cid)?;
                if !d.info.codecs[index].mid.is_empty()
                    || d.info.codecs.iter().any(|c| c.mid == media.mid)
                {
                    return None;
                }
                Some((&mut d.info, index, Some(&mut d.rid_snapshot_mids)))
            })
        });
        if let Some((track, codec_index, pending_mids)) = owner {
            if track.kind != media.kind || !p.grants.video.can_publish_source(track.source) {
                return;
            }
            let visible = pending_mids.is_none();
            if let Some(mids) = pending_mids
                && media.kind == TrackKind::Video && !media.rids.is_empty()
            {
                mids.insert(media.mid.clone());
            }
            let codec = &mut track.codecs[codec_index];
            codec.mid = media.mid.clone();
            // The owner lookup already matched the signal CID or SDP alias.
            // Rebinding by signal CID must not overwrite an existing alias.
            if codec.mime_type.is_empty() || codec.mime_type.eq_ignore_ascii_case(&media.mime_type)
            {
                codec.mime_type = media.mime_type.clone();
            }
            apply_sdp_rids(&mut codec.layers, &media.rids);
            // SetupReceiver assigns track-wide identity only to priority zero.
            // A backup can already be bound when the primary MID arrives.
            if codec_index == 0 {
                track.mid.clone_from(&codec.mid);
                track.mime_type.clone_from(&codec.mime_type);
                if !codec.layers.is_empty() {
                    track.layers.clone_from(&codec.layers);
                }
            }
            apply_sdp_receiver_ssrc(track, codec_index, media.receiver_ssrc);
            // A second receiver belongs to the existing publication version.
            let info = track.clone();
            if visible {
                p.mark_dirty();
            }
            // Go onMediaTrack reports an existing publication once its
            // primary receiver is present. Only the primary sets the track MID.
            let notify = visible && p.ready && !info.mid.is_empty();
            let primary_cid = info
                .codecs
                .first()
                .map(|codec| codec.cid.as_str())
                .unwrap_or("");
            let spec = published_spec(&info, primary_cid);
            self.media(MediaCommand::ExpectTrack {
                transport: media.transport,
                track: spec.clone(),
            });
            self.media(MediaCommand::BindTrack {
                transport: media.transport,
                mid: media.mid,
                track_sid: info.sid.clone(),
            });
            self.media(MediaCommand::UpdatePublishedTrack { track: spec });
            if notify {
                self.broadcast_participant(&sid, false, false, now);
            }
            return;
        }
        if released {
            return;
        }
        let matched = {
            // Go getPendingTrack resolves the signal CID, then codec CID,
            // before checking kind. Only an unknown ID may fall back by kind.
            // Queued or already bound declarations still reserve their IDs.
            let signal = p.pending.iter().position(|t| t.request.cid == *cid);
            let reserved = || {
                p.deferred_publications
                    .iter()
                    .map(|d| (&d.pending.request.cid, &d.info))
                    .chain(
                        p.queued
                            .iter()
                            .filter_map(|(key, queue)| queue.front().map(|t| (key, &t.info))),
                    )
            };
            let codec_matches = |info: &TrackInfo| track_has_cid(info, cid);
            let idx = if signal.is_some() || reserved().any(|(key, _)| key == cid) {
                signal
            } else {
                let codec = p.pending.iter().position(|t| codec_matches(&t.info));
                if codec.is_some() || reserved().any(|(_, info)| codec_matches(info)) {
                    codec
                } else {
                    p.pending.iter().position(|t| t.info.kind == media.kind)
                }
            }
            .filter(|&i| p.pending[i].info.kind == media.kind);
            match idx {
                Some(i) => Some(p.pending.remove(i)),
                None => {
                    // Bound unmatched SDP announcements as well as AddTrack
                    // requests; renegotiation must not grow this buffer forever.
                    if p.parked_media.len() < MAX_PENDING_TRACKS
                        && !p.parked_media.iter().any(|parked| {
                            parked.transport == media.transport && parked.mid == media.mid
                        })
                    {
                        p.parked_media.push(media.clone());
                    }
                    None
                }
            }
        };
        let Some(pending) = matched else { return };
        // Authorization is checked again when media becomes a publication, not
        // only when AddTrack was accepted before an admin permission update.
        if !self
            .participants
            .get(&sid)
            .is_some_and(|p| p.grants.video.can_publish_source(pending.info.source))
        {
            self.release_pending_track(&sid, pending, now);
            return;
        }

        let original = pending.clone();
        let mut info = pending.info;
        if !media.mime_type.is_empty() {
            info.mime_type = media.mime_type.clone();
        }
        // A browser-generated stream ID can arrive before the SDP alias.
        // Match the declared codec priority before assigning the new alias.
        let codec_index = track_codec_index(&info, &media.msid_track_id)
            .or_else(|| {
                info.codecs.iter().position(|codec| {
                    !media.mime_type.is_empty()
                        && codec.mime_type.eq_ignore_ascii_case(&media.mime_type)
                })
            })
            .unwrap_or(0);
        if codec_index == 0 {
            info.mid.clone_from(&media.mid);
        }
        if let Some(first) = info.codecs.get_mut(codec_index) {
            first.mid = media.mid.clone();
            if first.mime_type.is_empty() || first.mime_type.eq_ignore_ascii_case(&media.mime_type)
            {
                first.mime_type = media.mime_type.clone();
            }
            if media.msid_track_id != first.cid {
                first.sdp_cid = media.msid_track_id.clone();
            }
        }
        // Go seeds pending video with Q/H/F and only the primary section
        // replaces that mapping. A backup may publish before the primary.
        if codec_index != 0 && info.kind == TrackKind::Video {
            apply_track_rids(&mut info, codec_index, None);
        } else {
            apply_track_rids(&mut info, codec_index, Some(&media.rids));
        }
        if let Some(first) = info.codecs.get_mut(codec_index) {
            apply_sdp_rids(&mut first.layers, &media.rids);
        }
        apply_sdp_receiver_ssrc(&mut info, codec_index, media.receiver_ssrc);
        info.version.advance();

        self.media(MediaCommand::BindTrack {
            transport: media.transport,
            mid: media.mid.clone(),
            track_sid: info.sid.clone(),
        });
        self.media(MediaCommand::UpdatePublishedTrack {
            track: published_spec(&info, &pending.request.cid),
        });
        let track_sid = info.sid.clone();
        // Go video clients determine the codec from RTP even for an SDP receiver.
        let sdp_receiver =
            media.registration == crate::media_api::PublicationRegistration::SdpReceiver;
        let needs_rtp = !sdp_receiver
            || (info.kind == TrackKind::Video
                && self.participants[&sid]
                    .capabilities
                    .video_publication_requires_rtp);
        let sdp_registered = !needs_rtp && !media.mime_type.is_empty();
        if let Some(p) = self.participants.get_mut(&sid) {
            p.deferred_publications
                .push(crate::room::participant::DeferredPublication {
                    pending: original,
                    info,
                    rid_snapshot_mids: if media.kind == TrackKind::Video && !media.rids.is_empty() {
                        [media.mid].into()
                    } else {
                        Default::default()
                    },
                    sdp_registered,
                    needs_rtp,
                });
        }
        if !needs_rtp && self.publisher_connected.contains(&sid) {
            self.release_deferred_publications(&sid, Some(&track_sid), now);
        }
    }

    /// Validate once the receiver fires, so a replacement queued during negotiation
    /// can still protect a shared SID. Go video and RID receivers use RTP instead.
    fn accept_sdp_codec(
        &mut self,
        sid: &ParticipantSid,
        d: crate::room::participant::DeferredPublication,
        now: Instant,
    ) -> Option<crate::room::participant::DeferredPublication> {
        if d.sdp_registered
            && d.info.kind == TrackKind::Video
            && self.should_release_codec(sid, &d, &d.info.mime_type)
        {
            self.reject_codec(sid, d, now);
            return None;
        }
        Some(d)
    }

    /// Make the deferred publications whose fixed Go OnTrack moment has come visible in the
    /// participant record, without announcing them. The caller emitting its own notice between the
    /// two halves — the join event at transport-connected, whose payload Go builds from the same
    /// published set — gets the offer-declared sections while their `track_published` notices still
    /// follow. Returns what became visible, in declaration order, for
    /// `announce_promoted_publications`.
    pub(super) fn promote_ready_deferred_publications(
        &mut self,
        sid: &ParticipantSid,
        now: Instant,
    ) -> Vec<crate::room::participant::DeferredPublication> {
        let connected = self.publisher_connected.contains(sid);
        let ready = {
            let Some(p) = self.participants.get_mut(sid) else {
                return Vec::new();
            };
            if p.is_disconnected() {
                return Vec::new();
            }
            let (ready, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut p.deferred_publications)
                .into_iter()
                .partition(|d| connected && !d.needs_rtp);
            p.deferred_publications = waiting;
            ready
        };
        ready
            .into_iter()
            .filter_map(|d| {
                let d = self.accept_sdp_codec(sid, d, now)?;
                self.record_publication(sid, &d.info, &d.pending, now, None)
                    .then_some(d)
            })
            .collect()
    }

    /// The notices for `promote_ready_deferred_publications`, held apart from the promotion so the
    /// caller can place them after its own event.
    pub(super) fn announce_promoted_publications(
        &mut self,
        sid: &ParticipantSid,
        promoted: Vec<crate::room::participant::DeferredPublication>,
        now: Instant,
    ) {
        for d in promoted {
            let track_sid = d.info.sid.clone();
            self.announce_publication(sid, d.info, now);
            if d.sdp_registered {
                self.publication_observed(sid, &track_sid, now);
            }
        }
    }

    /// Publish deferred publications whose fixed Go OnTrack moment has come: all SDP receivers once
    /// the publisher transport is connected (`first_rtp: None`), or the one track whose first RTP
    /// arrived (`first_rtp: Some(track)`).
    pub(super) fn release_deferred_publications(
        &mut self,
        sid: &ParticipantSid,
        first_rtp: Option<&TrackSid>,
        now: Instant,
    ) {
        let connected = self.publisher_connected.contains(sid);
        let ready = {
            let Some(p) = self.participants.get_mut(sid) else {
                return;
            };
            if p.is_disconnected() {
                return;
            }
            let (ready, waiting): (Vec<_>, Vec<_>) = std::mem::take(&mut p.deferred_publications)
                .into_iter()
                .partition(|d| match first_rtp {
                    Some(track) => d.info.sid == *track,
                    None => connected && !d.needs_rtp,
                });
            p.deferred_publications = waiting;
            ready
        };
        for d in ready {
            let Some(d) = self.accept_sdp_codec(sid, d, now) else {
                continue;
            };
            let track_sid = d.info.sid.clone();
            self.publish(sid, d.info, &d.pending, now);
            if d.sdp_registered {
                self.publication_observed(sid, &track_sid, now);
            }
        }
    }

    /// The client stopped a section whose publication never became visible: release it like a
    /// pending track (no TrackUnpublished webhook, it was never published). Returns whether it
    /// was deferred.
    pub(super) fn cancel_deferred_publication(
        &mut self,
        sid: &ParticipantSid,
        track_sid: &TrackSid,
        now: Instant,
    ) -> bool {
        let pending = {
            let Some(p) = self.participants.get_mut(sid) else {
                return false;
            };
            let Some(pos) = p
                .deferred_publications
                .iter()
                .position(|d| d.info.sid == *track_sid)
            else {
                return false;
            };
            let mut deferred = p.deferred_publications.remove(pos);
            // The original declaration predates browser-assigned SDP aliases.
            deferred.pending.info = deferred.info;
            deferred.pending
        };
        self.release_pending_track(sid, pending, now);
        true
    }

    /// The cap-time reclaim of `addPendingTrack` (participant.go:3094-3100): when the pending slots
    /// are full, every declaration whose publication the supervisor reports as timed out is released
    /// first, so an abandoned publish costs the participant its slot for 30s rather than forever.
    /// Returns the pending count afterwards, which is what the refusal's message reports.
    fn reclaim_at_pending_cap(&mut self, sid: &ParticipantSid, now: Instant) -> usize {
        let count = |p: &super::participant::Participant| {
            // Go counts keys in pendingTracks. A queued replacement behind
            // a live track owns a slot even before it can be announced.
            p.pending
                .iter()
                .map(|t| &t.request.cid)
                .chain(
                    p.deferred_publications
                        .iter()
                        .map(|d| &d.pending.request.cid),
                )
                .chain(
                    p.queued
                        .iter()
                        .filter_map(|(cid, q)| (!q.is_empty()).then_some(cid)),
                )
                .collect::<std::collections::HashSet<_>>()
                .len()
        };
        let pending_count = self.participants.get(sid).map_or(0, count);
        if pending_count < MAX_PENDING_TRACKS {
            return pending_count;
        }
        let timed_out = self.timed_out_publications(sid, now);
        if timed_out.is_empty() {
            return pending_count;
        }
        let released = match self.participants.get_mut(sid) {
            Some(p) => {
                let mut held = Vec::with_capacity(p.pending.len());
                let mut released = Vec::new();
                for pending in std::mem::take(&mut p.pending) {
                    if timed_out.contains(&pending.info.sid) {
                        // The queued siblings of a released cid carry the same SID in the source, so
                        // releasing the group drops them with it and none of them is ever answered.
                        released.push(pending);
                    } else {
                        held.push(pending);
                    }
                }
                p.pending = held;
                let (expired, waiting) =
                    std::mem::take(&mut p.deferred_publications)
                        .into_iter()
                        .partition::<Vec<_>, _>(|d| timed_out.contains(&d.info.sid));
                p.deferred_publications = waiting;
                for mut d in expired {
                    d.pending.info.codecs = d.info.codecs;
                    released.push(d.pending);
                }
                // A replacement queued behind an open publication can have
                // its own SID without an entry in pending or deferred.
                for queue in p.queued.values_mut() {
                    if let Some(first) = queue.front()
                        && timed_out.contains(&first.info.sid)
                        && !released.iter().any(|t| t.info.sid == first.info.sid)
                    {
                        released.push(queue.pop_front().expect("checked"));
                    }
                }
                released
            }
            None => return 0,
        };
        for pending in released {
            self.release_pending_track(sid, pending, now);
        }
        self.participants.get(sid).map_or(0, count)
    }

    fn should_release_codec(
        &self,
        sid: &ParticipantSid,
        d: &crate::room::participant::DeferredPublication,
        mime: &str,
    ) -> bool {
        let p = &self.participants[sid];
        let codecs = &d.pending.info.codecs;
        if codecs.is_empty()
            || (codecs.len() == 1 && codecs[0].mime_type.is_empty())
            || codecs
                .iter()
                .any(|c| normalized_mime(&c.mime_type) == normalized_mime(mime))
            || p.queued
                .get(&d.pending.request.cid)
                .is_some_and(|q| !q.is_empty())
        {
            return false;
        }
        true
    }

    pub(super) fn release_unknown_codec(
        &mut self,
        sid: &ParticipantSid,
        track_sid: &TrackSid,
        mime: &str,
        now: Instant,
    ) -> bool {
        let Some(p) = self.participants.get(sid) else {
            return false;
        };
        let Some(index) = p
            .deferred_publications
            .iter()
            .position(|d| d.needs_rtp && d.info.sid == *track_sid)
        else {
            return false;
        };
        let d = &p.deferred_publications[index];
        if !self.should_release_codec(sid, d, mime) {
            return false;
        }
        let p = self.participants.get_mut(sid).unwrap();
        let d = p.deferred_publications.remove(index);
        self.reject_codec(sid, d, now);
        true
    }

    fn reject_codec(
        &mut self,
        sid: &ParticipantSid,
        mut d: crate::room::participant::DeferredPublication,
        now: Instant,
    ) {
        // Include the negotiated WebRTC CID in the release group. Later RIDs
        // must not consume another pending declaration via kind fallback.
        d.pending.info.codecs = d.info.codecs;
        self.lifecycle.publish_outcome(d.info.kind, "failure", 1);
        self.lifecycle.record_pubsub_time(
            "publish", d.info.kind, false, now.saturating_duration_since(d.pending.created_at),
        );
        self.release_pending_track(sid, d.pending, now);
    }

    // Send the bounded room snapshot so alias removal and eviction also
    // take effect before the media engine handles the next offer.
    fn sync_released_track_cids(&mut self, sid: &ParticipantSid) {
        if let Some(p) = self.participants.get(sid) {
            self.media(MediaCommand::SetReleasedTrackCids {
                transport: p.publish_transport(),
                cids: p.released_cids.iter().flatten().cloned().collect(),
            });
        }
    }

    /// Cancel an acknowledged publication whose media has not arrived yet.
    /// There is no TrackUnpublished webhook because it never became published.
    pub(super) fn release_pending_track(
        &mut self,
        sid: &ParticipantSid,
        pending: PendingTrack,
        now: Instant,
    ) {
        self.publication_cancelled(sid, &pending.info.sid);
        let supports_unpublish = match self.participants.get_mut(sid) {
            Some(p) => {
                let mut cids = vec![pending.request.cid.clone()];
                for codec in &pending.info.codecs {
                    cids.push(codec.cid.clone());
                    cids.push(codec.sdp_cid.clone());
                }
                // Like releasePendingTrackLocked, retire all declarations
                // sharing this SID as one group, including queued codec IDs.
                p.queued.retain(|cid, queue| {
                    queue.retain(|queued| {
                        let info = &queued.info;
                        if info.sid != pending.info.sid {
                            return true;
                        }
                        cids.push(cid.clone());
                        for codec in &info.codecs {
                            cids.push(codec.cid.clone());
                            cids.push(codec.sdp_cid.clone());
                        }
                        false
                    });
                    !queue.is_empty()
                });
                p.remember_released_cids(cids);
                let released = &p.released_cids;
                p.parked_media.retain(|m| {
                    !released
                        .iter()
                        .any(|group| group.contains(&m.msid_track_id))
                });
                p.capabilities.unpublish
            }
            None => return,
        };
        self.sync_released_track_cids(sid);
        self.media(MediaCommand::UnpublishTrack {
            track_sid: pending.info.sid.clone(),
        });
        if supports_unpublish {
            self.signal(
                sid,
                SignalEvent::TrackUnpublished {
                    track_sid: pending.info.sid,
                },
            );
        } else {
            self.signal(
                sid,
                SignalEvent::Mute {
                    track_sid: pending.info.sid,
                    muted: true,
                },
            );
        }
        let next = self.participants.get_mut(sid).and_then(|p| {
            p.queued
                .get_mut(&pending.request.cid)
                .and_then(|q| q.pop_front())
        });
        if let Some(next) = next {
            self.add_track_with_info(sid, next.request, now, Some((next.info, next.created_at)));
            self.retry_parked_media(sid, now);
        }
    }

    // A deferred SDP track was registered before activation. Its publisher
    // flag travels with the activation row, without a separate active update.
    pub(super) fn mark_publisher(&mut self, sid: &ParticipantSid, active_at: Option<Instant>) {
        // Go setIsPublisher immediately announces the transition for active
        // participants. The handler then dirties the next snapshot separately.
        if let Some(p) = self.participants.get_mut(sid)
            && !p.info.is_publisher
        {
            p.info.is_publisher = true;
            p.mark_dirty();
            if let Some(now) = active_at.filter(|_| p.is_active()) {
                self.broadcast_participant(sid, true, false, now);
            }
        }
        if let Some(p) = self.participants.get_mut(sid) {
            p.mark_dirty();
        }
    }

    fn publish(&mut self, sid: &ParticipantSid, track: TrackInfo, pending: &PendingTrack, now: Instant) {
        if !self.record_publication(sid, &track, pending, now, Some(now)) {
            return;
        }
        self.announce_publication(sid, track, now);
    }

    /// The synchronous half of a publication in fixed Go: `UpTrackManager.AddPublishedTrack`
    /// (`participant.go:3730`) makes the track part of the participant, and the publisher flag
    /// follows it. Returns false when the participant is gone and nothing was recorded.
    fn record_publication(
        &mut self,
        sid: &ParticipantSid,
        track: &TrackInfo,
        pending: &PendingTrack,
        now: Instant,
        active_at: Option<Instant>,
    ) -> bool {
        {
            let Some(p) = self.participants.get_mut(sid) else {
                return false;
            };
            let signal_cid = &pending.request.cid;
            // PublisherFirstConnectedAt excludes initial transport setup, but
            // reconnecting later must not hide an already running attempt.
            let start = p.publisher_first_connected_at
                .map_or(pending.created_at, |at| at.max(pending.created_at));
            self.lifecycle.record_stream_time(
                "publish", &track, p.client.sdk, p.info.kind, 1, now.saturating_duration_since(start),
            );
            self.lifecycle.record_pubsub_time(
                "publish", track.kind, true, now.saturating_duration_since(start),
            );
            // Go advances createdAt when the head publishes, not when its
            // successor is eventually announced by the unpublish callback.
            if let Some(queue) = p.queued.get_mut(signal_cid) {
                for sibling in queue {
                    sibling.created_at = now;
                }
            }
            p.published_signal_cids.insert(track.sid.clone(), signal_cid.clone());
            p.info.tracks.push(track.clone());
        }
        self.mark_publisher(sid, active_at);
        if track.muted {
            self.media(MediaCommand::SetPublisherMuted {
                track_sid: track.sid.clone(),
                muted: true,
            });
        }
        self.track_owner.insert(track.sid.clone(), sid.clone());
        self.track_kinds.insert(track.sid.clone(), track.kind);
        self.published_kinds.observe(track.kind);
        // Go counts a trailer track only for a video kind with a non-empty label set
        // (`prometheus/rooms.go:236-245`), so anything else holds no child.
        let mask = if track.kind == TrackKind::Video {
            crate::model::packet_trailer_feature_mask(&track.packet_trailer_features)
        } else {
            0
        };
        if mask == 0 {
            self.track_features.remove(&track.sid);
        } else {
            self.track_features.insert(track.sid.clone(), mask);
        }
        true
    }

    /// The notice half, which fixed Go runs from the goroutine it spawns at the same moment
    /// (`participant.go:3574-3605`): the room update, the `track_published` engine event, and the
    /// subscriptions this track makes possible.
    fn announce_publication(&mut self, sid: &ParticipantSid, track: TrackInfo, now: Instant) {
        let track_sid = track.sid.clone();
        self.lifecycle.publish_outcome(track.kind, "success", 1);
        // Skip the separate self update, preserving the shared publisher window.
        self.broadcast_participant(sid, false, true, now);
        self.mark_room_dirty(false, now);

        let participant = match self.participants.get_mut(sid) {
            Some(p) => p.snapshot(),
            None => return,
        };
        let room = self.webhook_room();
        self.event(EngineEvent::TrackPublished {
            room,
            participant: webhook_participant(&participant),
            track,
        });

        // Active auto-subscribers pick the new track up.
        let subscribers: Vec<ParticipantSid> = self
            .participants
            .iter()
            .filter(|(s, p)| *s != sid && p.is_active() && p.auto_subscribe)
            .map(|(s, _)| s.clone())
            .collect();
        for subscriber in subscribers {
            self.subscribe(&subscriber, &track_sid, now);
        }
        // Explicit subscriptions requested before the track existed.
        let waiting: Vec<ParticipantSid> = self
            .participants
            .iter()
            .filter(|(s, p)| {
                *s != sid
                    && p.subscriptions
                        .get(&track_sid)
                        .is_some_and(|sub| !sub.requested)
            })
            .map(|(s, _)| s.clone())
            .collect();
        for subscriber in waiting {
            self.resolve_subscription(&subscriber, &track_sid, now);
        }
    }

    /// Remove a published track. `server_initiated` tells the publisher with
    /// TrackUnpublished (v>6) or a server mute (older clients). `route` says which of upstream's
    /// unpublish routes this is: on both closing routes the publisher's own track list shrinks
    /// unannounced and the departure row carries it, and on `Evicted` the room-store read is skipped
    /// too, because Go's hook never reached the room (`TrackClose`).
    pub(super) fn unpublish_track(
        &mut self,
        sid: &ParticipantSid,
        track_sid: &TrackSid,
        server_initiated: bool,
        route: TrackClose,
        now: Instant,
    ) {
        let (track, signal_cid, supports_unpublish) = {
            let Some(p) = self.participants.get_mut(sid) else {
                return;
            };
            let Some(pos) = p.info.tracks.iter().position(|t| &t.sid == track_sid) else {
                return;
            };
            let track = p.info.tracks.remove(pos);
            p.track_scores.remove(&crate::media_api::QualityTrack::Published(track_sid.clone()));
            // Source keeps publisher identity sticky after normal unpublish.
            // SetPermission is the explicit path that may recompute it false.
            p.track_subscribed_sent.remove(track_sid);
            p.mark_dirty();
            (track, p.published_signal_cids.remove(track_sid), p.capabilities.unpublish)
        };
        self.publication_cleared(sid, track_sid, now);
        self.track_owner.remove(track_sid);
        self.microphone_levels.remove(track_sid);
        self.track_kinds.remove(track_sid);
        self.track_features.remove(track_sid);
        let mut released = Vec::new();
        for (subscriber, p) in &mut self.participants {
            if let Some(sub) = p.subscriptions.get_mut(track_sid) {
                if sub.bound && route != TrackClose::SimulatedResume {
                    self.effects.push(Effect::subscription(
                        &self.info, subscriber, track_sid,
                        crate::events::SubscriptionChange::Unsubscribed(track.kind),
                    ));
                }
                // Go decrements the subscribed count in handleSubscribedTrackClose.
                // A request without a downtrack will never receive that callback.
                let draining = sub.closing || sub.prepared || sub.bound;
                if sub.requested || draining {
                    released.push((subscriber.clone(), draining));
                }
                if draining {
                    sub.closing = true;
                    sub.retired_kind = Some(track.kind);
                }
                if draining || sub.observing_source {
                    self.subscription_monitors
                        .remove(&(subscriber.clone(), track_sid.clone()));
                }
                if sub.observing_source {
                    if sub.desired && !sub.event_reported {
                        self.lifecycle.track_subscribe_cancels += 1;
                    }
                    // Source removal ends the request even if admission was still pending.
                    // The regular cleanup pass respects settings retention and close acknowledgements.
                    sub.observing_source = false;
                    sub.desired = false;
                    sub.desired_since = None;
                }
                sub.requested = false;
                sub.bound = false;
                sub.prepared = false;
            }
        }
        // Expected resume skips the decoder flush for every subscriber.
        // On normal close, only exempt egress clients detach before the flush.
        let resuming = route == TrackClose::SimulatedResume;
        if !resuming && track.kind == TrackKind::Video {
            for (subscriber, _) in &released {
                if self.disable_blank_video(subscriber) {
                    self.media(MediaCommand::Unsubscribe {
                        subscriber: subscriber.clone(),
                        track_sid: track_sid.clone(),
                        disable_blank_video: true,
                    });
                }
            }
        }
        let track_id = track_sid.clone();
        self.media(if resuming {
            MediaCommand::UnpublishTrackForResume { track_sid: track_id }
        } else {
            MediaCommand::UnpublishTrack { track_sid: track_id }
        });
        for (subscriber, draining) in released {
            self.unmark_route(&subscriber, track_sid);
            if !draining {
                self.retry_capacity_waiters(&subscriber, track.kind, now);
            }
        }
        // The media timer stops when the last microphone disappears, so
        // there may be no subsequent level snapshot to clear the speaker.
        if route == TrackClose::Announce
            && track.source == TrackSource::Microphone
            && !self.has_microphone(sid)
            && self.speakers.remove(sid).is_some()
        {
            self.send_speaker_changes(vec![SpeakerInfo {
                sid: sid.clone(),
                level: 0.0,
                active: false,
            }]);
        }
        if server_initiated {
            if supports_unpublish {
                self.signal(
                    sid,
                    SignalEvent::TrackUnpublished {
                        track_sid: track_sid.clone(),
                    },
                );
            } else {
                self.signal(
                    sid,
                    SignalEvent::Mute {
                        track_sid: track_sid.clone(),
                        muted: true,
                    },
                );
            }
        }
        // Go's `onTrackUnpublished` announces the removed track only while the participant is still
        // open (`room.go:1213-1221`); a closing publisher's track list shrinks silently and the
        // departure row is the only announcement the room sees. Its `onParticipantChanged` on the
        // next line is *not* guarded by `IsClosed`, so the room-store view still loses the track --
        // but it is guarded by the listener, which a room-driven removal has already cleared, so on
        // the `Evicted` route no read happens at all and this mark is spent by the departure row.
        match route {
            TrackClose::Announce => self.broadcast_participant(sid, false, true, now),
            TrackClose::Closing | TrackClose::SimulatedResume => self.remember_participant_change(sid),
            TrackClose::Evicted => {}
        }
        self.mark_room_dirty(false, now);

        // The Go close hook suppresses unpublish telemetry when a resume
        // is expected. Participant teardown already discarded queued tracks.
        if route == TrackClose::SimulatedResume {
            return;
        }

        // Go's telemetry hook carries `p.ID()`, `p.Identity()` and `mt.ToProto()` only
        // (`participant.go:4111-4117`): it never reads the participant proto, so it must not consume
        // the version flag. On the two announcing routes the read above already cleared it.
        let participant = match self.participants.get_mut(sid) {
            Some(p) if route == TrackClose::Evicted => p.info.clone(),
            Some(p) => p.snapshot(),
            None => return,
        };
        let room = self.webhook_room();
        // Go wakes one replacement per signal or SDP CID, but an older
        // receiver closing must not release a CID held by a newer track.
        let mut replacements = Vec::new();
        if let Some(p) = self.participants.get_mut(sid) {
            p.queued.retain(|cid, queue| {
                if (signal_cid.as_ref() == Some(cid) || track_has_cid(&track, cid))
                    && !participant
                        .tracks
                        .iter()
                        .any(|open| track_has_cid(open, cid))
                    && let Some(next) = queue.pop_front()
                {
                    replacements.push(next);
                }
                !queue.is_empty()
            });
        }
        self.event(EngineEvent::TrackUnpublished {
            room,
            participant: webhook_participant(&participant),
            track,
        });

        for next in replacements {
            self.add_track_with_info(sid, next.request, now, Some((next.info, next.created_at)));
        }
        // One close can free several codec and SDP aliases. Register every
        // replacement before kind fallback can claim a sibling's receiver.
        self.retry_parked_media(sid, now);
    }

    /// Publisher or admin mute. Returns the updated track, `None` when unknown.
    pub(super) fn set_track_muted(
        &mut self,
        sid: &ParticipantSid,
        track_sid: &TrackSid,
        muted: bool,
        now: Instant,
    ) -> Option<TrackInfo> {
        let (published, changed, telemetry_changed, info) = {
            let p = self.participants.get_mut(sid)?;
            // Go dirties the next participant snapshot even on a miss or
            // repeated mute. The publication's own version stays unchanged.
            p.mark_dirty();
            // ExpectTrack already cached the head, and BindTrack may have
            // installed a receiver waiting for DTLS or RTP. A queued sibling
            // alone has no media state of its own.
            let head_changed = p.pending.iter().map(|t| &t.info)
                .chain(p.deferred_publications.iter().map(|d| &d.info))
                .any(|info| &info.sid == track_sid && info.muted != muted);
            let mut declaration_changed = false;
            let mut pending = None;
            for (req, info) in p.pending_declarations_mut() {
                if &info.sid == track_sid {
                    declaration_changed |= info.muted != muted;
                    req.muted = muted;
                    info.muted = muted;
                    pending.get_or_insert_with(|| info.clone());
                }
            }
            if let Some(track) = p.published_mut(track_sid) {
                let changed = track.muted != muted;
                track.muted = muted;
                (true, changed, changed || declaration_changed, track.clone())
            } else {
                (false, head_changed, declaration_changed, pending?)
            }
        };
        if let Some(watch) = self
            .publication_monitors
            .get_mut(&(sid.clone(), track_sid.clone()))
        {
            watch.muted(muted, now);
        }
        // Unmuting forces a dynacast refresh even when already unmuted.
        if changed || (published && !muted) {
            self.media(MediaCommand::SetPublisherMuted {
                track_sid: track_sid.clone(),
                muted,
            });
        }
        if published && changed {
            self.broadcast_participant(sid, true, false, now);
        }
        // A queued sibling can change independently of the current receiver.
        // Go emits one event per request and prefers the published snapshot.
        if telemetry_changed {
            let event = crate::events::TrackMuteEvent {
                room_sid: self.info.sid.clone(),
                room_name: self.info.name.clone(),
                participant: sid.clone(),
                track: info.clone(),
            };
            self.effects.push(Effect::TrackMuteChanged(event));
        }
        Some(info)
    }

    fn record_receiver_update(&mut self, sid: &ParticipantSid, track: TrackInfo) {
        let event = crate::events::TrackSnapshotEvent {
            room_sid: self.info.sid.clone(),
            room_name: self.info.name.clone(),
            participant: sid.clone(),
            track,
        };
        self.effects.push(Effect::TrackPublishedUpdate(event));
    }

    pub(super) fn update_audio_track(
        &mut self,
        sid: &ParticipantSid,
        track_sid: &TrackSid,
        mut features: Vec<AudioFeature>,
        now: Instant,
    ) -> bool {
        // Go DedupeSlice sorts/compacts in place. Compact clears the old tail
        // to enum zero, and UpdateAudioTrack then ranges the ORIGINAL-length
        // update.Features slice. Any removed duplicate therefore also sets
        // TF_STEREO, even when zero is absent from the compacted metadata.
        let original_len = features.len();
        features.sort_by_key(|feature| feature.as_i32());
        features.dedup();
        let mut opus_stereo = features.contains(&AudioFeature::Stereo);
        let stereo = opus_stereo || features.len() < original_len;
        let mut receiver_update = None;
        let mut opus_update = None;
        let published;
        let disable_dtx = features.contains(&AudioFeature::NoDtx);
        {
            let Some(p) = self.participants.get_mut(sid) else {
                return false;
            };
            let live_audio = p
                .published(track_sid)
                .is_some_and(|t| t.kind == TrackKind::Audio);
            // A bound receiver can still be waiting for its first RTP or DTLS.
            // Queued declarations sharing its SID are not receiver updates.
            let deferred_changed = p.deferred_publications.iter().any(|d| {
                let t = &d.info;
                &t.sid == track_sid && t.kind == TrackKind::Audio
                    && (t.audio_features != features || t.stereo != stereo || t.disable_dtx != disable_dtx)
            });
            let mut matched = false;
            {
                let mut pending = p
                    .pending_declarations_mut()
                    .map(|(_, info)| info)
                    .filter(|info| &info.sid == track_sid && info.kind == TrackKind::Audio)
                    .peekable();
                while let Some(info) = pending.next() {
                    let len = features.len();
                    // Go reuses the backing slice for each matching declaration.
                    // The next sort brings the compacted zero tail into the first
                    // declaration's view, whose length stays fixed.
                    if !matched
                        && stereo
                        && !opus_stereo
                        && (live_audio || pending.peek().is_some())
                    {
                        features.push(AudioFeature::Stereo);
                        features.sort_by_key(|feature| feature.as_i32());
                        opus_stereo = true;
                    }
                    if !matched && !live_audio && info.audio_features != features[..len] {
                        opus_update = Some(opus_options(&features[..len]));
                    }
                    info.audio_features.clear();
                    info.audio_features.extend_from_slice(&features[..len]);
                    info.stereo = stereo;
                    info.disable_dtx = disable_dtx;
                    matched = true;
                }
            }
            if let Some(track) = p.published_mut(track_sid) {
                // Receiver ignores published non-AUDIO and proto-equal updates.
                // UpdatePublishedAudioTrack still invokes its outer callback.
                if track.kind == TrackKind::Audio
                    && (track.audio_features != features
                        || track.stereo != stereo
                        || track.disable_dtx != disable_dtx)
                {
                    opus_update = Some(opus_options(&features));
                    track.stereo = stereo;
                    track.disable_dtx = disable_dtx;
                    track.audio_features = features;
                    receiver_update = Some(track.clone());
                    // Source UpdateAudioTrack does not rewrite TrackInfo.Version.
                }
                p.mark_dirty();
                published = true;
            } else if matched {
                if deferred_changed {
                    receiver_update = p.deferred_publications.iter()
                        .find(|d| &d.info.sid == track_sid)
                        .map(|d| d.info.clone());
                }
                published = false;
            } else {
                return false;
            }
        }
        if let Some(track) = receiver_update {
            self.record_receiver_update(sid, track);
        }
        if let Some((stereo, disable_dtx)) = opus_update {
            self.media(MediaCommand::UpdateOpusOptions {
                track_sid: track_sid.clone(),
                stereo,
                disable_dtx,
            });
        }
        if !published {
            return true;
        }
        // This callback is unconditional for an existing published track, even
        // when its receiver made no mutation (same fields or non-AUDIO kind).
        self.broadcast_participant(sid, false, false, now);
        true
    }

    pub(super) fn update_video_track(
        &mut self,
        sid: &ParticipantSid,
        track_sid: &TrackSid,
        width: u32,
        height: u32,
        now: Instant,
    ) -> bool {
        let Some(p) = self.participants.get_mut(sid) else {
            return false;
        };
        let mut matched = false;
        let mut changed = false;
        let deferred_changed = p.deferred_publications.iter().any(|d| {
            &d.info.sid == track_sid && d.info.kind == TrackKind::Video
                && (d.info.width, d.info.height) != (width, height)
        });
        for (_, info) in p.pending_declarations_mut() {
            if &info.sid == track_sid && info.kind == TrackKind::Video {
                changed |= (info.width, info.height) != (width, height);
                info.width = width;
                info.height = height;
                matched = true;
            }
        }
        let published = if let Some(track) = p.published_mut(track_sid) {
            // Only a change to the live receiver should refresh subscriber
            // limits. A queued successor can share this publication's SID.
            changed = track.kind == TrackKind::Video
                && (track.width, track.height) != (width, height);
            if changed {
                track.width = width;
                track.height = height;
            }
            p.mark_dirty();
            true
        } else if matched {
            false
        } else {
            return false;
        };
        if changed {
            self.refresh_video_spec(sid, track_sid, published || deferred_changed);
        }
        if published {
            self.broadcast_participant(sid, false, false, now);
        }
        true
    }

    // A receiver can already be bound while its announcement waits for RTP
    // or DTLS. Preserve the original signal CID across codec changes.
    pub(super) fn refresh_video_spec(
        &mut self,
        sid: &ParticipantSid,
        track_sid: &TrackSid,
        receiver_changed: bool,
    ) {
        let p = &self.participants[sid];
        let mut snapshot = None;
        let track = if let Some(info) = p.published(track_sid) {
            snapshot = receiver_changed.then(|| info.clone());
            let cid = p.published_signal_cids.get(track_sid)
                .map(String::as_str)
                .or_else(|| info.codecs.first().map(|codec| codec.cid.as_str()))
                .unwrap_or_default();
            published_spec(info, cid)
        } else if let Some(d) = p.deferred_publications.iter().find(|d| &d.info.sid == track_sid) {
            snapshot = receiver_changed.then(|| d.info.clone());
            published_spec(&d.info, &d.pending.request.cid)
        } else if let Some(head) = p.pending.iter().find(|t| {
            &t.info.sid == track_sid && t.info.kind == TrackKind::Video
        }) {
            // BindTrack consumes the spec cached by ExpectTrack before the
            // receiver is registered. Only the current declaration owns it.
            published_spec(&head.info, &head.request.cid)
        } else {
            return;
        };
        if let Some(info) = snapshot {
            self.record_receiver_update(sid, info);
        }
        self.media(MediaCommand::UpdatePublishedTrack { track });
    }

    /// Room as carried by track webhooks: minimal unless configured otherwise.
    fn webhook_room(&self) -> RoomInfo {
        // The full-room branch is the snapshot, not the room. Go reaches it through
        // `eventRoom()` -> `room.ToProto()` (`room.go:2045-2054`), and `ToProto` is `protoProxy.Get()` -- a clone of
        // the message its worker last published (`utils/protoproxy.go:86-90`), which nothing recomputes at read
        // time. Deriving `info()` here instead put the live room in a `track_published` body, so a publication
        // answered inside the five-second cadence reported the member and the publisher flag that snapshot had not
        // been published yet: `numParticipants`/`numPublishers` present as `1`/`1` where the baseline's protojson
        // omitted both defaults.
        if self.policy.enable_full_room_in_webhooks {
            return self.published_room();
        }
        self.info.identity_only()
    }
}

/// Reduction applied to the participant of track engine events: the public
/// `track_published`/`track_unpublished` payload is `{sid, identity}` only, so
/// transient room state is dropped here. `kind` is kept because consumers
/// inside the process need it: the auto-track EGRESS exclusion and the
/// dependent-participant agent guard both read the publisher's kind, and the
/// webhook encoder still emits only `{sid, identity}`.
fn webhook_participant(p: &ParticipantInfo) -> ParticipantInfo {
    ParticipantInfo {
        sid: p.sid.clone(),
        identity: p.identity.clone(),
        name: String::new(),
        state: ParticipantState::Joining,
        tracks: Vec::new(),
        data_tracks: Vec::new(),
        metadata: String::new(),
        attributes: Default::default(),
        joined_at_ms: 0,
        version: 0,
        permission_present: p.permission_present,
        permission: p.permission.clone(),
        region: String::new(),
        is_publisher: false,
        kind: p.kind,
        kind_details: Vec::new(),
        disconnect_reason: DisconnectReason::Unknown,
        client_protocol: 0,
        capabilities: Vec::new(),
    }
}

// Go rewrites Opus fmtp from the selected declaration's AudioFeatures.
// Legacy flags can disagree after compacting a shared update slice.
fn opus_options(features: &[AudioFeature]) -> (bool, bool) {
    (
        features.contains(&AudioFeature::Stereo),
        features.contains(&AudioFeature::NoDtx),
    )
}

pub(super) fn published_spec(track: &TrackInfo, cid: &str) -> PublishedTrackSpec {
    let (stereo, disable_dtx) = opus_options(&track.audio_features);
    PublishedTrackSpec {
        dimensions: (track.width, track.height),
        backup_codec_policy: track.backup_codec_policy,
        sid: track.sid.clone(),
        kind: track.kind,
        source: track.source,
        cid: cid.to_string(),
        layers: track.layers.clone(),
        codecs: track.codecs.clone(),
        stereo,
        disable_dtx,
        disable_red: track.disable_red,
        encrypted: track.encryption != EncryptionType::None,
        muted: track.muted,
    }
}

/// `validAddTrackRequest` (`participant.go:5233-5247`). The encoded description is the
/// caller's measurement; every other clause is a shape bound the engine can see.
fn valid_add_track_request(req: &AddTrack) -> bool {
    let bounded = |text: &str| text.len() <= MAX_TRACK_IDENTIFIER_BYTES;
    req.description_size <= MAX_TRACK_DESCRIPTION_BYTES
        && bounded(&req.cid)
        && bounded(&req.name)
        && req.sid.as_ref().is_none_or(|sid| bounded(&sid.0))
        && bounded(&req.stream)
        && req.layers.len() <= MAX_VIDEO_LAYERS
        && req.simulcast_codecs.len() <= MAX_SIMULCAST_CODECS
        && req.simulcast_codecs.iter().all(|codec| {
            bounded(&codec.cid) && bounded(&codec.codec) && codec.layers.len() <= MAX_VIDEO_LAYERS
        })
}

/// The exclusive source bound of `MaxTrackSource` (`participant.go:1478`): a value this server
/// does not name still passes through while it is plausibly a newer client's source.
fn bound_track_source(source: TrackSource) -> TrackSource {
    if (0..MAX_TRACK_SOURCE).contains(&source.as_i32()) {
        source
    } else {
        TrackSource::Unknown
    }
}

/// Go formats the refusal with `%s` on the two proto enums, i.e. the generated `String()`,
/// whose protoc-gen-go fallback for a value outside the enum is its decimal.
fn track_source_name(source: TrackSource) -> String {
    match source {
        TrackSource::Unknown => "UNKNOWN".to_string(),
        TrackSource::Camera => "CAMERA".to_string(),
        TrackSource::Microphone => "MICROPHONE".to_string(),
        TrackSource::ScreenShare => "SCREEN_SHARE".to_string(),
        TrackSource::ScreenShareAudio => "SCREEN_SHARE_AUDIO".to_string(),
        TrackSource::Unrecognized(_) => source.as_i32().to_string(),
    }
}

/// `validTrackSourceKind` (`participant.go:5264-5273`): an audio-naming source publishes audio,
/// a video-naming source publishes video, and every other source — including one this server
/// does not name — matches any kind.
fn valid_track_source_kind(source: TrackSource, kind: TrackKind) -> bool {
    match source {
        TrackSource::Microphone | TrackSource::ScreenShareAudio => kind == TrackKind::Audio,
        TrackSource::Camera | TrackSource::ScreenShare => kind == TrackKind::Video,
        _ => true,
    }
}

/// `buffer.ValidVideoLayers` (`pkg/sfu/buffer/videolayerutils.go:43-71`). Layers are indexed by
/// quality, so a repeated quality would push a later layer past `HIGH`, and a layer mode outside
/// the enum names no layout at all.
fn valid_video_layers(req: &AddTrack) -> bool {
    fn layers(layers: &[VideoLayer]) -> bool {
        let mut seen = [false; MAX_VIDEO_LAYERS];
        for layer in layers {
            let Some(index) = layer.quality.spatial_index() else {
                return false;
            };
            if seen[index] {
                return false;
            }
            seen[index] = true;
        }
        true
    }
    layers(&req.layers)
        && req.simulcast_codecs.iter().all(|codec| {
            layers(&codec.layers) && !matches!(codec.layer_mode, VideoLayerMode::Unrecognized(_))
        })
}

/// `clearServerOwnedFields` (`participant.go:3379-3386`), applied to the request before it is
/// retained: the four fields belong to the media that arrives, not to the declaration.
fn clear_server_owned_layers(req: &mut AddTrack) {
    fn clear(layers: &mut [VideoLayer]) {
        for layer in layers {
            layer.spatial_layer = 0;
            layer.rid.clear();
            layer.ssrc = 0;
            layer.repair_ssrc = 0;
        }
    }
    clear(&mut req.layers);
    for codec in &mut req.simulcast_codecs {
        clear(&mut codec.layers);
    }
}

fn track_has_cid(track: &TrackInfo, cid: &str) -> bool {
    track_codec_index(track, cid).is_some()
}

fn track_codec_index(track: &TrackInfo, cid: &str) -> Option<usize> {
    if cid.is_empty() {
        return None;
    }
    track.codecs.iter().position(|c| c.cid == cid || c.sdp_cid == cid)
}

fn normalized_codec_name(codec: &str) -> Option<&'static str> {
    [
        "h264",
        "h265",
        "opus",
        "red",
        "vp8",
        "vp9",
        "av1",
        "g722",
        "pcmu",
        "pcma",
        "rtx",
        "flexfec",
        "ulpfec",
        "flexfec-03",
    ]
    .into_iter()
    .find(|name| {
        // Go's EqualFold also maps long s to the ASCII s in Opus.
        codec
            .chars()
            .map(|c| {
                if c == 'ſ' {
                    's'
                } else {
                    c.to_ascii_lowercase()
                }
            })
            .eq(name.chars())
    })
}

fn normalized_mime(mime: &str) -> Option<&'static str> {
    let (prefix, codec) = mime.split_once('/')?;
    let codec = normalized_codec_name(codec)?;
    let expected_prefix = match codec {
        "opus" | "red" | "g722" | "pcmu" | "pcma" => "audio",
        _ => "video",
    };
    prefix
        .eq_ignore_ascii_case(expected_prefix)
        .then_some(codec)
}

fn is_svc(mime: &str) -> bool {
    let m = mime.to_ascii_lowercase();
    m == "video/vp9" || m == "video/av1"
}

/// The offered `a=ssrc-group:FID` partner is deliberately absent: Go binds only the
/// primary SSRC here (`SetLayerSsrcsForRid(mimeType, track.RID(), ssrc, 0)`,
/// mediatrack.go:565), and the sole repair writer needs an actual RID
/// (`setLayerRtxInfo`, mediatrackreceiver.go:732-737 with rtx.go:104-109).
fn apply_sdp_receiver_ssrc(track: &mut TrackInfo, codec_index: usize, receiver_ssrc: Option<u32>) {
    let Some(ssrc) = receiver_ssrc else {
        return;
    };
    if track.kind != TrackKind::Video {
        return;
    }
    let Some(codec) = track.codecs.get_mut(codec_index) else {
        return;
    };
    if let Some(layer) = codec
        .layers
        .iter_mut()
        .find(|layer| layer.spatial_layer == 0)
        && layer.ssrc == 0
    {
        layer.ssrc = ssrc;
    }
    if codec_index == 0 {
        track.layers = codec.layers.clone();
    }
}

// Go derives spatial indices from the receiving codec, even when writing
// the common layer rows. Only an empty codec layout uses the common rows.
pub(super) fn apply_track_rids(track: &mut TrackInfo, index: usize, rids: Option<&[String]>) {
    let layout = track.codecs.get(index)
        .filter(|c| !c.layers.is_empty())
        .map_or(&track.layers, |c| &c.layers);
    let present = layer_presence(layout);
    apply_rid_space(&mut track.layers, present, rids);
}

pub(super) fn apply_sdp_rids(layers: &mut [VideoLayer], rids: &[String]) {
    apply_rid_space(layers, layer_presence(layers), Some(rids));
}

fn layer_presence(layers: &[VideoLayer]) -> [bool; 3] {
    let mut present = [false; 3];
    for layer in layers {
        if let Some(index) = layer.quality.spatial_index() {
            present[index] = true;
        }
    }
    present
}

fn apply_rid_space(layers: &mut [VideoLayer], present: [bool; 3], rids: Option<&[String]>) {
    if layers.is_empty() {
        return;
    }
    let negotiated = rids.map(crate::model::rid_space_from_sdp);
    let space = negotiated.as_ref()
        .map_or(crate::model::RIDS_QHF, |s| s.each_ref().map(String::as_str));
    let highest = present.iter().filter(|value| **value).count().saturating_sub(1);
    // Codec updates retain request order. Spatial indices count lower
    // qualities actually present, independently of the order of the rows.
    for layer in layers {
        let Some(index) = layer.quality.spatial_index() else {
            layer.spatial_layer = -1;
            layer.rid.clear();
            continue;
        };
        let spatial = present[..index].iter().filter(|value| **value).count().min(highest);
        layer.spatial_layer = spatial as i32;
        space[spatial].clone_into(&mut layer.rid);
    }
}
