//! Join, resume and participant removal (signaling.md §2, §8, §11).

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::time::Instant;

use super::*;
use crate::events::EngineEvent;
use crate::media_api::{MediaCommand, PcRole, TransportSpec};
use crate::session::{JoinError, JoinInfo, JoinParams, ReconnectInfo, SessionRequest};

/// `participant_signal.go:317-322`: the replay row is a stub — `Sid`, `Identity`, the `Version` this
/// recipient was sent, and `State` forced to DISCONNECTED. Go leaves every other field at its zero value,
/// which is why a row the client saw with tracks comes back without them.
fn disconnected_stub(sid: &ParticipantSid, seen: &UpdateInfo) -> ParticipantInfo {
    ParticipantInfo {
        sid: sid.clone(),
        identity: seen.identity.clone(),
        name: String::new(),
        state: ParticipantState::Disconnected,
        tracks: Vec::new(),
        data_tracks: Vec::new(),
        metadata: String::new(),
        attributes: Default::default(),
        joined_at_ms: 0,
        version: seen.version,
        permission_present: false,
        permission: Default::default(),
        region: String::new(),
        is_publisher: false,
        kind: Default::default(),
        kind_details: Vec::new(),
        disconnect_reason: Default::default(),
        client_protocol: 0,
        capabilities: Vec::new(),
    }
}

/// Result of a successful join.
#[derive(Clone, Debug)]
pub struct Joined {
    pub client: crate::session::ClientMeta,
    pub one_shot: bool,
    pub sid: ParticipantSid,
    pub generation: SessionGeneration,
    pub resumed: bool,
    /// Generation of a session that was replaced (resume) and must be closed.
    pub replaced_generation: Option<SessionGeneration>,
}

impl Room {
    pub fn join(&mut self, params: JoinParams, now: Instant) -> Result<Joined, JoinError> {
        self.join_with_session_start(params, now, now)
    }
    /// Owner service admission time precedes potentially slow allocation; it is
    /// distinct from actor execution time used by media/state-machine deadlines.
    pub fn join_with_session_start(
        &mut self,
        params: JoinParams,
        now: Instant,
        session_started_at: Instant,
    ) -> Result<Joined, JoinError> {
        if self.closed {
            return Err(JoinError::RoomClosed);
        }

        if let Some(existing) = self.sid_by_identity(&params.identity) {
            if params.reconnect {
                let joined = self.resume(&existing, params, now)?;
                // RoomManager counts every successful ResumeParticipant return,
                // including simulated signal closure before the first response.
                // Reuse the session's warp label without counting a new connection.
                let warp = self.participants[&existing].rtc_warp;
                self.lifecycle.participant_rtc_active += 1;
                *self.lifecycle.rtc_labels.active.entry(warp).or_default() += 1;
                return Ok(joined);
            }
            self.remove_participant(&existing, DisconnectReason::DuplicateIdentity, true, now);
        } else if params.reconnect {
            return Err(JoinError::ReconnectStateMismatch);
        }

        let permission = params.grants.video.to_permission();
        // Go gates capacity on the same grants-only `IsDependent` it uses everywhere else
        // (`pkg/rtc/room.go:458-468`, `pkg/rtc/participant.go:613-621`): a one-shot-signalling
        // publisher is neither excused from the check nor invisible to the count.
        let dependent = matches!(
            params.grants.kind,
            ParticipantKind::Agent | ParticipantKind::Egress
        ) || permission.agent
            || permission.recorder;
        if !dependent && self.info.max_participants > 0 {
            let count = self
                .participants
                .values()
                .filter(|p| !p.is_grant_dependent())
                .count();
            if count >= self.info.max_participants as usize {
                return Err(JoinError::MaxParticipants);
            }
        }

        let sid = ParticipantSid::generate();
        // Go TransportManager shares the publisher PC for one-shot sessions
        // even when the join did not opt into single-PC fast start.
        let shared_transport = params.single_pc || params.capabilities.one_shot;
        let subscriber_primary =
            !shared_transport && params.capabilities.subscriber_primary && permission.can_subscribe;
        let allow_pause = params
            .subscriber_allow_pause
            .unwrap_or(self.policy.allow_pause);
        let ice_lite =
            self.policy.use_ice_lite && !params.disable_ice_lite && params.capabilities.ice_lite;
        let supports_red = params.capabilities.audio_red;
        // Pion initiates DTLS for unknown and ESP32 publishers (clientinfo.go).
        let answer_dtls_role_server = !matches!(
            params.client.sdk,
            crate::session::SdkKind::Unknown | crate::session::SdkKind::Esp32
        );

        let mut transports = Vec::new();

        let primary = if shared_transport {
            let t = TransportId::next();
            transports.push((t, PcRole::Single));
            t
        } else {
            let publisher = TransportId::next();
            let subscriber = TransportId::next();
            transports.push((publisher, PcRole::Publisher));
            transports.push((subscriber, PcRole::Subscriber));
            if subscriber_primary {
                subscriber
            } else {
                publisher
            }
        };

        let info = ParticipantInfo {
            sid: sid.clone(),
            identity: params.identity.clone(),
            name: params.name.clone(),
            state: ParticipantState::Joining,
            tracks: Vec::new(),
            data_tracks: Vec::new(),
            metadata: params.metadata.clone(),
            attributes: params.attributes.clone(),
            joined_at_ms: crate::util::unix_ms(),
            version: 0,
            permission_present: true,
            permission,
            region: self.policy.region.clone(),
            is_publisher: false,
            kind: params.grants.kind,
            kind_details: params.grants.kind_details.clone(),
            disconnect_reason: DisconnectReason::Unknown,
            client_protocol: params.client.client_protocol,
            capabilities: params.client.capabilities.clone(),
        };

        let codec_restrictions = crate::client_codecs::CodecRestrictions::for_client(&params.client);
        let participant = Participant {
            codec_restrictions,
            info,
            dirty: false,
            grants: params.grants.clone(),
            client: params.client.clone(),
            capabilities: params.capabilities,
            auto_subscribe: params.auto_subscribe,
            auto_subscribe_data_track: params.auto_subscribe_data_track,
            data_subscriptions: BTreeMap::new(),
            // Go seeds each session in [0, 255] and increments before allocation.
            next_data_handle: {
                let mut seed = [0u8; 1];
                crate::util::fill_random(&mut seed);
                u16::from(seed[0])
            },
            data_track_demand: BTreeMap::new(),
            data_blobs: Vec::new(),
            adaptive_stream: params.adaptive_stream,
            disable_dynacast: false,
            transports: transports.clone(),
            primary,
            established_transports: HashSet::new(),
            pending: Vec::new(),
            published_signal_cids: HashMap::new(),
            queued: HashMap::new(),
            released_cids: VecDeque::new(),
            parked_media: Vec::new(),
            deferred_publications: Vec::new(),
            subscription_permission: None,
            subscribed_routes: HashMap::new(),
            subscriptions: BTreeMap::new(),
            pending_unsubscribes: HashSet::new(),
            deferred_subscriptions: BTreeMap::new(),
            next_subscription_reconcile: now + Duration::from_secs(3),
            dynacast_resend: None,
            track_settings: HashMap::new(),
            update_cache: Default::default(),
            ready: false,
            queued_updates: Vec::new(),
            generation: SessionGeneration::default(),
            signal_connected: true,
            signal_closed_at: None,
            track_subscribed_sent: HashSet::new(),
            last_reliable_seq: 0,
            joining_reliable: VecDeque::new(),
            joining_first_sequences: HashMap::new(),
            joining_reliable_bytes: 0,
            joining_reliable_dropped: 0,
            joining_unsequenced_replay_count: 0,
            can_write_reliable: false,
            joining_replay_in_progress: false,
            ever_active: false,
            downtracks_connected: false,
            active_at: None,
            rtc_warp: self.policy.enable_warp && !params.capabilities.one_shot,
            session_started_at,
            connected_at: now,
            publisher_first_connected_at: None,
            join_deadline: now + JOIN_VERIFY_TIMEOUT,
            transport_failed_at: None,
            media_recovery_epoch: 0,
            signal_rtt_ms: 0,
            fallback: crate::transport_fallback::TransportFallback::new(
                self.policy.transport_fallback.resolve(
                    self.policy
                        .transport_fallback
                        .cached(&self.key, &params.identity, now),
                    params.candidate_protocol,
                ),
                now,
            ),
            candidate_protocol: params.candidate_protocol,
            media_rtt: super::media_rtt::MediaRtt::new(now),
            track_scores: HashMap::new(),
            last_probe: None,
        };

        // Go `room.go:470`: `firstJoinedAt` is gated on the grant rule only, so the first
        // fixed-source publisher puts the room on its `departure_timeout` clock just like an SDK
        // publisher. Treating a one-shot session as dependent here left the room on the
        // `empty_timeout` clock instead, which retires it far later (or never).
        if !participant.is_grant_dependent() && self.joined_at_s == 0 {
            self.joined_at_s = crate::util::unix_s();
        }
        // Go `room.go:485-490`: the first recorder to arrive flips the room's
        // `active_recording` sticky-on flag. Go reads the value it serves back through
        // `protoProxy.Get()` (`room.go:324-326`), and that cache is refreshed by the proxy's own
        // worker (`protoproxy.go:158-159`), whose `updateProto` needs the room lock that `Join`
        // holds all the way through `createJoinResponseLocked` (`room.go:449`, `:506`). So the
        // joiner's own response carries the pre-flip value by construction, and the flip reaches
        // it on the immediate RoomUpdate that every other subscriber gets. Rust lands the same
        // answer for the same reason: the flag is written to the record here, but the snapshot the
        // response reads below is only rebuilt at `mark_room_dirty` after it has been sent.
        let recorder_flipped = participant.is_recorder() && !self.info.active_recording;
        if recorder_flipped {
            self.info.active_recording = true;
        }
        self.by_identity
            .insert(params.identity.clone(), sid.clone());
        self.participants.insert(sid.clone(), participant);

        for (id, role) in &transports {
            let spec = TransportSpec {
                ice_preference: self.participants[&sid].fallback.preference,
                one_shot: params.capabilities.one_shot,
                id: *id,
                participant: sid.clone(),
                role: *role,
                ice_lite,
                server_data_channels: (*role == PcRole::Subscriber && subscriber_primary)
                    || (*role == PcRole::Single
                        && params.client.protocol > 17
                        && !params.capabilities.one_shot),
                enable_data_tracks: self.policy.enable_data_tracks,
                primary: *id == primary,
                client_supports_red: supports_red,
                fire_track_by_rtp: params.capabilities.video_publication_requires_rtp,
                codec_restrictions,
                codec_switch_requires_renegotiation: params
                    .capabilities
                    .codec_switch_requires_renegotiation,
                disable_playout_delay: self.sync_streams
                    && params.capabilities.disable_playout_delay_for_sync,
                allow_pause,
                answer_dtls_role_server,
                trims_publisher_answer_codecs: params.capabilities.ignores_answer_codec_order,
            };
            self.media(MediaCommand::CreateTransport(spec));
        }

        self.apply_ice_preference(&sid, false, now);

        // JoinResponse is the first message; it shows our own state as JOINING.
        let others = self.visible_others(&sid, now);
        let enabled_publish_codecs = self.enabled_publish_codecs(codec_restrictions);
        // Go's `Room: r.ToProto()` (`room.go:1051`) is the proxy's published message, so the
        // joiner is counted only once the room has actually been published with it in. The
        // participant list beside it is live (`:1052-1057`): the asymmetry is the oracle's.
        let room = self.published_room();
        let sif_trailer = self.sif_trailer.clone();
        let (me, can_publish) = {
            let p = self.participants.get_mut(&sid).expect("just inserted");
            (p.snapshot(), p.info.permission.can_publish)
        };
        let join = JoinInfo {
            ice_preference: self.participants[&sid].fallback.preference,
            room,
            participant: me,
            other_participants: others,
            subscriber_primary,
            sif_trailer,
            enabled_publish_codecs,
            fast_publish: can_publish
                && self.participants[&sid].fallback.preference
                    == crate::transport_fallback::IcePreference::Any,
            ping_interval_s: PING_INTERVAL_S,
            ping_timeout_s: PING_TIMEOUT_S,
        };
        self.signal(&sid, SignalEvent::Join(Box::new(join)));

        // Now ready: JOINING → JOINED, then the queued updates.
        let claims = {
            let p = self.participants.get_mut(&sid).expect("present");
            p.set_state(ParticipantState::Joined);
            p.ready = true;
            crate::session::SignalClaimsSnapshot::new(p.snapshot(), &p.grants)
        };
        self.flush_queued_updates(&sid, now);
        self.broadcast_participant(&sid, false, true, now);
        self.mark_room_dirty(recorder_flipped, now);

        // Subscribe to existing tracks before the first subscriber offer (fast
        // start, v>7) or for single PC; otherwise this happens at ACTIVE.
        let fast_start = params.single_pc || (subscriber_primary && params.capabilities.fast_start);
        if fast_start {
            self.subscribe_to_existing(&sid, now);
        }

        // /rtc/v1: tracks from JoinRequest, then the publisher offer.
        for add in params.add_tracks {
            self.handle_request(
                &sid,
                SessionGeneration::default(),
                SessionRequest::AddTrack(add),
                now,
            );
        }
        if let Some((sdp, id)) = params.publisher_offer {
            self.handle_request(
                &sid,
                SessionGeneration::default(),
                SessionRequest::Offer { sdp, id },
                now,
            );
        }

        // Session start: adapter mints the first refresh token.
        self.signal(&sid, SignalEvent::ClaimsChanged(Box::new(claims)));

        self.lifecycle.participant_rtc_connected += 1;
        // `rtc_connected` is the session-start telemetry-worker creation event, so its
        // `warp` label is empty upstream regardless of the resolved media warp.
        *self
            .lifecycle
            .rtc_labels
            .connected
            .entry(params.client.sdk)
            .or_default() += 1;
        Ok(Joined {
            sid,
            generation: SessionGeneration::default(),
            resumed: false,
            client: params.client,
            one_shot: params.capabilities.one_shot,
            replaced_generation: None,
        })
    }

    fn resume(
        &mut self,
        sid: &ParticipantSid,
        params: JoinParams,
        now: Instant,
    ) -> Result<Joined, JoinError> {
        let (old_generation, last_signal_at, capabilities, drop_signal) = {
            let Some(p) = self.participants.get_mut(sid) else {
                return Err(JoinError::ReconnectStateMismatch);
            };
            if p.is_disconnected() {
                return Err(JoinError::ReconnectStateMismatch);
            }
            let old = p.generation;
            p.generation = p.generation.bump();
            let identity = &p.info.identity;
            // Swap the signal session, but leave ICE and queued updates untouched
            // when Go would close the new sink before writing any response.
            if let Some((until, left)) = self.disconnect_before_resume.remove(identity)
                && now < until
            {
                if left > 1 {
                    self.disconnect_before_resume
                        .insert(identity.clone(), (until, left - 1));
                }
                p.signal_connected = false;
                self.effects.push(Effect::CloseSignal { to: sid.clone() });
                return Ok(Joined {
                    sid: sid.clone(),
                    generation: p.generation,
                    resumed: true,
                    client: p.client.clone(),
                    one_shot: p.capabilities.one_shot,
                    replaced_generation: Some(old),
                });
            }
            p.media_recovery_epoch = p
                .media_recovery_epoch
                .checked_add(1)
                .expect("media recovery epoch exhausted");
            p.ready = false;
            p.signal_connected = true;
            p.signal_closed_at = None;
            p.transport_failed_at = None;
            // ResumeParticipant swaps the signal source and sink on the existing
            // participant. Its SDK, protocol and negotiated capabilities stay fixed.
            let drop_signal = self
                .disconnect_after_resume
                .remove(identity)
                .is_some_and(|until| now < until);
            (old, p.fallback.last_signal, p.capabilities, drop_signal)
        };

        self.media(MediaCommand::BeginTransportRecovery {
            participant: sid.clone(),
            recovery_epoch: self.participants[sid].media_recovery_epoch,
        });

        let failing_role_exists = self.participants.get(sid).is_some_and(|p| {
            p.transports
                .iter()
                .any(|(_, role)| match params.reconnect_reason {
                    2 => matches!(role, PcRole::Publisher | PcRole::Single),
                    3 => *role == PcRole::Subscriber,
                    _ => false,
                })
        });
        if failing_role_exists {
            let changed = {
                let p = self.participants.get_mut(sid).expect("resume participant");
                let transport = if params.reconnect_reason == 2 {
                    p.publish_transport()
                } else {
                    p.transport(PcRole::Subscriber).expect("validated role")
                };
                p.fallback
                    .client_reconnect(
                        &self.policy.transport_fallback,
                        transport,
                        p.signal_connected,
                        p.capabilities.one_shot,
                        p.capabilities.ice_tcp,
                        now,
                    )
                    .is_some()
            };
            if changed {
                self.apply_ice_preference(sid, true, now);
            }
            self.media(MediaCommand::ArmShortConnectionReset {
                participant: sid.clone(),
            });
        }
        // Room.ResumeParticipant resolves ICE after HandleClientReconnect so the
        // response includes any fallback learned from this very failure.
        let cached_preference = self
            .participants
            .get(sid)
            .map(|p| {
                let policy = &self.policy.transport_fallback;
                let requested = policy.supported(params.candidate_protocol);
                policy.resolve(
                    policy.cached(&self.key, &p.info.identity, now),
                    crate::transport_fallback::FallbackPolicy::resume_preference(
                        requested,
                        p.candidate_protocol,
                    ),
                )
            })
            .unwrap_or_default();
        self.participants
            .get_mut(sid)
            .expect("resume participant")
            .fallback
            .resume(cached_preference, now);
        // Explicit client preferences do not populate the learned fallback cache.
        self.apply_ice_preference(sid, false, now);

        // `participant_signal.go:213-216`: a client that cannot decode an unknown response gets no
        // ReconnectResponse at all, and the function returns into the flush -- so the disconnected replay
        // below is skipped too. Readiness and the held updates are unaffected; the flush is what opens the
        // connection when no message does.
        let reconnect_refused = capabilities.suppress_reconnect_response;
        if !reconnect_refused {
            let last_message_seq = self
                .participants
                .get(sid)
                .map(|p| p.last_reliable_seq)
                .unwrap_or(0);
            self.signal(
                sid,
                SignalEvent::Reconnect(ReconnectInfo {
                    last_message_seq,
                    ice_preference: cached_preference,
                    room: self.info.name.clone(),
                    identity: self.participants[sid].info.identity.clone(),
                }),
            );
        }
        if let Some(p) = self.participants.get_mut(sid) {
            p.ready = true;
        }
        // Resume replays publisher demand and queued updates. Existing data
        // subscriptions keep their handles until a route actually changes.
        self.flush_queued_updates(sid, now);

        // v>8: participants that disconnected while the signal was down.
        if !reconnect_refused && capabilities.disconnected_update {
            // Go participant_signal.go:294-305. Buffered requests can advance
            // last_signal even though the client has stopped receiving Pongs.
            let look_back = now
                .saturating_duration_since(last_signal_at)
                .saturating_add(Duration::from_secs(3))
                .max(
                    params
                        .last_pong_age()
                        .map(|age| age.saturating_add(Duration::from_secs(1)))
                        .unwrap_or_default(),
                );
            let gone: Vec<ParticipantInfo> = self.participants.get(sid)
                .into_iter()
                .flat_map(|p| p.update_cache.iter_mru())
                .filter(|(_, seen)| seen.state == ParticipantState::Disconnected
                    && now.saturating_duration_since(seen.updated_at) <= look_back)
                .map(|(key, seen)| disconnected_stub(key, seen))
                .collect();
            if !gone.is_empty() {
                self.signal(sid, SignalEvent::ParticipantUpdate(gone));
            }
        }

        // GetOtherParticipantInfo(nil, ...) includes self only when visible.
        let all = self
            .participants
            .values_mut()
            .filter(|p| !p.is_hidden())
            .map(|p| p.snapshot())
            .collect();
        self.send_participant_updates(sid, all, now);
        // `Room.ResumeParticipant` sends `p.SendRoomUpdate(r.ToProto())` (`room.go:599`), which is
        // the proxy's published message (`room.go:324-326`, `protoproxy.go:86-90`), not a fresh
        // derive: nothing in the resume path marks the proxy dirty, so a change that only queued
        // since the last changed push is absent. The peer list just above is live (`:594-597`),
        // which is the same asymmetry the join response has (`:1051-1057`).
        let room = self.published_room();
        self.signal(sid, SignalEvent::RoomUpdate(room));

        // Dual PC: the server restarts ICE on the subscriber transport. Single PC:
        // the client sends an ICE-restart offer.
        let subscriber_transport = self
            .participants
            .get(sid)
            .and_then(|p| p.transport(PcRole::Subscriber));
        if !capabilities.one_shot {
            if let Some(t) = subscriber_transport {
                self.media(MediaCommand::IceRestart { transport: t });
            } else {
                self.media(MediaCommand::RestartPublishedTracks {
                    participant: sid.clone(),
                });
            }
        }

        if drop_signal {
            self.participants.get_mut(sid).unwrap().signal_connected = false;
            self.effects.push(Effect::CloseSignal { to: sid.clone() });
        }

        let claims = self.participants.get_mut(sid).map(|p| {
            crate::session::SignalClaimsSnapshot::new(p.snapshot(), &p.grants)
        });
        if let Some(claims) = claims {
            self.signal(sid, SignalEvent::ClaimsChanged(Box::new(claims)));
        }

        let generation = self
            .participants
            .get(sid)
            .map(|p| p.generation)
            .unwrap_or_default();
        Ok(Joined {
            sid: sid.clone(),
            generation,
            resumed: true,
            client: self.participants[sid].client.clone(),
            one_shot: capabilities.one_shot,
            replaced_generation: Some(old_generation),
        })
    }

    /// Signal connection closed without a leave (signaling.md §8).
    pub fn signal_closed(
        &mut self,
        sid: &ParticipantSid,
        generation: SessionGeneration,
        now: Instant,
    ) {
        let close_now = {
            let Some(p) = self.participants.get_mut(sid) else {
                return;
            };
            if p.generation != generation {
                return; // stale socket of a replaced session
            }
            p.signal_connected = false;
            p.signal_closed_at = Some(now);
            !p.fallback.has_ice_connection_history()
        };
        if close_now {
            self.remove_participant(sid, DisconnectReason::SignalClose, false, now);
        }
    }

    /// Others visible to `sid` (excludes hidden participants and self).
    pub(super) fn visible_others(&mut self, sid: &ParticipantSid, now: Instant) -> Vec<ParticipantInfo> {
        let mut out = Vec::new();
        for (other, p) in self.participants.iter_mut() {
            if other == sid || p.is_hidden() || p.is_disconnected() {
                continue;
            }
            out.push(p.snapshot());
        }
        if let Some(me) = self.participants.get_mut(sid) {
            for info in &out {
                me.update_cache.insert(
                    info.sid.clone(),
                    UpdateInfo {
                        identity: info.identity.clone(),
                        version: info.version,
                        state: info.state,
                        updated_at: now,
                    },
                );
            }
        }
        out
    }

    /// Remove a participant from the room.
    pub(crate) fn remove_participant(
        &mut self,
        sid: &ParticipantSid,
        reason: DisconnectReason,
        send_leave: bool,
        now: Instant,
    ) {
        if !self.participants.contains_key(sid) {
            return;
        }
        if let Some(p) = self.participants.get(sid) {
            // Upstream reads one predicate (`IsConnectionCanceled`) for two decisions:
            // the RTC outcome child (`participant.go:1652-1658`) and the pending-publish
            // accounting (`participant.go:1712`). Rust keeps its historically broader
            // gate for the publish side so those counts do not move, and applies
            // upstream's own list to the outcome side only.
            let publish_canceled = matches!(
                reason,
                DisconnectReason::ClientInitiated
                    | DisconnectReason::DuplicateIdentity
                    | DisconnectReason::RoomClosed
                    | DisconnectReason::RoomDeleted
                    | DisconnectReason::ServerShutdown
                    | DisconnectReason::Migration
            ) || (reason == DisconnectReason::SignalClose
                && now.saturating_duration_since(p.session_started_at) < Duration::from_secs(3));
            // `participant.go:1661-1670`: RoomDeleted and ServerShutdown are absent
            // from that whitelist, and the join-deadline close is Go's `JoinTimeout`
            // (`room.go:524`) rather than `JoinFailed` (`roommanager.go:593`), which
            // Rust already counts at the manager (`manager.rs:905-920`).
            let state_canceled = matches!(
                reason,
                DisconnectReason::ClientInitiated
                    | DisconnectReason::DuplicateIdentity
                    | DisconnectReason::RoomClosed
                    | DisconnectReason::Migration
            ) || (reason == DisconnectReason::SignalClose
                && now.saturating_duration_since(p.session_started_at) < Duration::from_secs(3));
            // A secondary ICE connection does not imply primary activation.
            if let Some(active) = p.active_at {
                self.lifecycle.record_duration(
                    p.client.protocol,
                    now.saturating_duration_since(active),
                );
            } else if !state_canceled {
                self.lifecycle.record_start(
                    &p.client,
                    p.rtc_warp,
                    now.saturating_duration_since(p.session_started_at),
                );
            }
            // A session that connected ICE records neither outcome (`p.HasICEConnected()`
            // returns before the branch), and the member is out of the map by the end of
            // this function, so a repeat close cannot emit a second child.
            if !p.fallback.has_ice_connection_history() {
                if state_canceled {
                    self.lifecycle.participant_rtc_canceled += 1;
                    *self
                        .lifecycle
                        .rtc_labels
                        .canceled
                        .entry((p.client.sdk, p.rtc_warp))
                        .or_default()
                        += 1;
                } else {
                    *self
                        .lifecycle
                        .rtc_labels
                        .failure
                        .entry((p.client.sdk, p.rtc_warp))
                        .or_default()
                        += 1;
                }
            }
            let outcome = if publish_canceled {
                "cancel"
            } else {
                "failure"
            };
            let pending = p.pending.iter().chain(
                p.deferred_publications
                    .iter()
                    .map(|d| &d.pending),
            );
            // A canceled publication contributes no duration. A failed close
            // charges each declaration, including siblings waiting on the same CID.
            if !publish_canceled {
                for attempt in pending.clone().chain(p.queued.values().flatten()) {
                    self.lifecycle.record_stream_time(
                        "publish", &attempt.info, p.client.sdk, p.info.kind, 1,
                        now.saturating_duration_since(attempt.created_at),
                    );
                    self.lifecycle.record_pubsub_time(
                        "publish",
                        attempt.info.kind,
                        false,
                        now.saturating_duration_since(attempt.created_at),
                    );
                }
            }
            for pending in pending.clone() {
                self.lifecycle
                    .publish_outcome(pending.info.kind, outcome, 1);
            }
            for (cid, queue) in &p.queued {
                // Go attributes the whole CID group to its first declaration.
                let kind = pending
                    .clone()
                    .find(|t| t.request.cid == *cid)
                    .map(|t| t.info.kind)
                    .or_else(|| queue.front().map(|t| t.request.kind));
                if let Some(kind) = kind
                    && !queue.is_empty()
                {
                    self.lifecycle
                        .publish_outcome(kind, outcome, queue.len() as u64);
                }
            }
            self.lifecycle.track_subscribe_cancels += p
                .subscriptions
                .values()
                .filter(|s| s.desired && !s.event_reported)
                .count() as u64;
        }
        self.publication_monitors
            .retain(|(participant, _), _| participant != sid);
        self.subscription_monitors
            .retain(|(participant, _), _| participant != sid);
        self.publisher_connected.remove(sid);
        if send_leave {
            self.send_leave(sid, reason, LeaveAction::Disconnect);
        }
        self.effects.push(Effect::CloseSignal { to: sid.clone() });
        // Unpublishing normally starts the next queued AddTrack for that cid.
        // A participant being removed must never start another publication.
        if let Some(p) = self.participants.get_mut(sid) {
            p.queued.clear();
            p.pending.clear();
            p.parked_media.clear();
        }

        // Unpublish everything it published (subscribers lose their down tracks).
        let published: Vec<TrackSid> = self
            .participants
            .get(sid)
            .map(|p| p.info.tracks.iter().map(|t| t.sid.clone()).collect())
            .unwrap_or_default();
        // The baseline unpublishes *after* the member is out of `r.participants` (`room.go:1428`, then
        // `:1469-1476`) and none of its track handlers marks the proxy (`:1171-1180`), so the only mark its
        // teardown makes is the one at `:1457`, taken over a roster the leaver is already out of. Rust
        // unpublishes first, because the announcements read the participant out of the map. The marks those
        // unpublishes take are spent on a message that cannot move: `Room::info()` derives the published room
        // from two counts (`mod.rs:311-327`), a track teardown changes neither while `is_publisher` stays
        // sticky (`publish.rs:882-883`), so `refresh_room_update` finds the rebuild equal to the cache and
        // publishes nothing (`mod.rs:581-583`). What the departure does decide is the order of the two
        // statements at the end of this function.
        let route = match reason {
            DisconnectReason::ClientInitiated
            | DisconnectReason::ParticipantRemoved
            | DisconnectReason::DuplicateIdentity
            | DisconnectReason::JoinFailure => TrackClose::Evicted,
            _ => TrackClose::Closing,
        };
        for track in &published {
            self.unpublish_track(sid, track, false, route, now);
        }
        self.remove_published_data_tracks(sid, route, now);
        // Drop its own subscriptions from the forwarding graph.
        self.media(MediaCommand::RemoveParticipant(sid.clone()));

        let Some(mut p) = self.participants.remove(sid) else {
            return;
        };
        for (track, sub) in &p.subscriptions {
            if sub.bound && let Some(&kind) = self.track_kinds.get(track) {
                self.effects.push(Effect::subscription(
                    &self.info, sid, track, crate::events::SubscriptionChange::Unsubscribed(kind),
                ));
            }
        }
        // A departing subscriber is unbound from every data track it held a handle for
        // (`participant.go:4980-4982`, `subscriptionmanager.go:175` -- and unbound the same way whether
        // or not it is expected to resume), so each of those publishers starts its pause countdown now.
        // With the member out of the map, that is exactly what the sweep sees.
        self.refresh_data_demand(now);
        if self.by_identity.get(&p.info.identity) == Some(sid) {
            self.by_identity.remove(&p.info.identity);
        }
        if self.stored_participants.remove(&p.info.identity).is_some() {
            self.participant_store_revision = self.participant_store_revision.wrapping_add(1);
        }
        self.speakers.remove(sid);
        self.simulated_speaker_clears.retain(|(_, id)| id != sid);
        self.left_at_s = crate::util::unix_s();

        // Go `room.go:1441-1455`: only a departing recorder makes the room re-read
        // itself, and that rescan sees the participants left after the removal. Nothing
        // else ever clears the flag -- not a grant downgrade, not a plain departure.
        let mut recording_changed = false;
        if p.is_recorder() {
            let active = self.participants.values().any(|q| q.is_recorder());
            if self.info.active_recording != active {
                self.info.active_recording = active;
                recording_changed = true;
            }
        }

        p.set_state(ParticipantState::Disconnected);
        p.info.disconnect_reason = reason;
        p.mark_dirty();
        let gone = p.snapshot();

        // Go's departure row is an ordinary `broadcastParticipantState` (`room.go:1564`, and the
        // DISCONNECTED push at `:1291` that gets there first), so it goes through the same
        // push-and-dequeue decision as any other row: only a publisher's departs immediately, and the
        // stamp for the identity is deleted either way (`:1642`).
        self.publisher_updates_sent_at.remove(&p.info.identity);
        if !p.is_hidden() {
            self.broadcast_departure(&gone, now);
        }

        // Go builds both departure notices from one read: the participant's close callback takes
        // `proto := room.ToProto()` (`roommanager.go:621`) and hands that same object to
        // `Telemetry.ParticipantLeft` (`:623`), which picks `participant_connection_aborted` or
        // `participant_leave` from the telemetry worker beside it (`pkg/telemetry/events.go:214-220`).
        // `ToProto()` is the proxy's published message (`room.go:324-326`, `protoproxy.go:86-90`) and
        // never a fresh derive, so the notice is only ever as current as the last publish.
        //
        // Which publish that is follows from the order of two steps. `RemoveParticipant` deletes the
        // member (`room.go:1428`) before it marks the proxy (`:1457`), and MarkDirty either queues a
        // refresh (`protoproxy.go:73-78`, when `immediate || time.Since(refreshedAt) > refreshInterval`)
        // or sets `dirty` and returns (`:64`). The read at `roommanager.go:621` then comes after a
        // `roomStore.DeleteParticipant` round trip (`:616`), which is the step that lets the proxy's own
        // worker land that refresh (`protoproxy.go:158-159`) before the clone. So a departure whose mark
        // takes the refresh branch is announced from a roster the leaver is already out of, and one
        // inside the window from the publish that preceded it. Reading before marking answers with the
        // earlier publish in both cases, which is the divergence the webhook leg measured. Rust refreshes
        // inside `mark_room_dirty` (`mod.rs:565-572`) instead of on a second task, so marking first and
        // reading after it settles the same observable ordering without a race: the marks the track
        // teardown above takes cannot intervene to move the cadence, because a track event leaves both
        // derived counts where they were, and a departure inside the window still stands on the last
        // publish.
        self.mark_room_dirty(recording_changed, now);
        let room = self.published_room();
        let event = if p.ever_active {
            EngineEvent::ParticipantLeft {
                room,
                participant: gone,
                reason,
            }
        } else {
            EngineEvent::ParticipantConnectionAborted {
                room,
                participant: gone,
                reason,
            }
        };
        self.event(event);
    }
}
