//! Client request dispatch (signaling.md §12.1).

use std::time::{Duration, Instant};

use super::*;
use crate::media_api::{MediaCommand, PcRole};
use crate::session::{RequestOutcome, SdpType, SessionRequest, SignalTarget, Simulate, SyncState};

/// The `UpdateParticipantMetadata` fields, in the order the fixed chain applies them
/// (participant.go:757-765). Each accepted setter emits its own participant broadcast and its own
/// claims refresh, so the fan-out is per field rather than per request.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum IdentityField {
    Name,
    Metadata,
    Attributes,
}

impl IdentityField {
    pub(super) const ORDER: [Self; 3] = [Self::Name, Self::Metadata, Self::Attributes];
}

/// The requested values, borrowed so every setter pass touches only its own field.
pub(super) struct IdentityPatch<'a> {
    pub name: &'a str,
    pub metadata: &'a str,
    pub attributes: &'a std::collections::BTreeMap<String, String>,
}

impl Room {
    /// Route both immediate and asynchronously resolved ICE candidates.
    pub fn candidate_transport(
        &self,
        sid: &ParticipantSid,
        target: SignalTarget,
    ) -> Option<crate::ids::TransportId> {
        self.participants.get(sid).and_then(|p| match target {
            SignalTarget::Publisher => Some(p.publish_transport()),
            SignalTarget::Subscriber => p.transport(PcRole::Subscriber),
        })
    }

    /// Check the resulting attributes as in Go mergedAttributes, without cloning
    /// the map. A missing patch leaves unrelated metadata updates unaffected.
    pub(super) fn patched_attribute_sizes(
        &self,
        sid: &ParticipantSid,
        patch: &std::collections::BTreeMap<String, String>,
    ) -> (usize, usize) {
        if patch.is_empty() {
            return (0, 0);
        }
        let retained = self
            .participants
            .get(sid)
            .into_iter()
            .flat_map(|p| p.info.attributes.iter())
            .filter(|(key, _)| !patch.contains_key(*key));
        let updated = patch.iter().filter(|(_, value)| !value.is_empty());
        crate::config::split_attributes_size(
            retained.chain(updated).map(|(k, v)| (k.as_str(), v.as_str())),
        )
    }


    pub fn handle_request(
        &mut self,
        sid: &ParticipantSid,
        generation: SessionGeneration,
        req: SessionRequest,
        now: Instant,
    ) {
        match self.participants.get(sid) {
            Some(p) if p.generation == generation && !p.is_disconnected() => {}
            _ => return, // stale or unknown session
        }
        if let Some(p) = self.participants.get_mut(sid) {
            p.fallback.signal(now);
        }
        match req {
            SessionRequest::PrepareOneShotOffer { sdp, id } => {
                if let Some(p) = self
                    .participants
                    .get(sid)
                    .filter(|p| p.capabilities.one_shot)
                {
                    self.media(MediaCommand::PrepareOneShotOffer {
                        transport: p.publish_transport(),
                        sdp,
                        id,
                    });
                }
            }
            SessionRequest::FinalizeOneShotAnswer { id } => {
                if let Some(p) = self
                    .participants
                    .get(sid)
                    .filter(|p| p.capabilities.one_shot)
                {
                    self.media(MediaCommand::FinalizeOneShotAnswer {
                        transport: p.publish_transport(),
                        id,
                    });
                }
            }
            SessionRequest::Offer { sdp, id } => {
                let transport = self.participants.get(sid).map(|p| p.publish_transport());
                if let Some(transport) = transport {
                    self.media(MediaCommand::RemoteDescription {
                        transport,
                        kind: SdpType::Offer,
                        sdp,
                        id,
                    });
                }
            }
            SessionRequest::Answer { sdp, id } => {
                // Go `HandleAnswer` (`participant.go:1431-1434`) stamps the signaling RTT with the
                // join-to-answer cost *before* the description reaches the transport manager, and it
                // does so whatever the description contains: the parse error is dropped at `:1418`, so
                // an unparsable or missing subscriber transport still rewrites the value.
                if let Some(p) = self.participants.get(sid) {
                    let cost = now.saturating_duration_since(p.connected_at).as_millis() as u32;
                    self.update_signaling_rtt(sid, cost);
                }
                let transport = self
                    .participants
                    .get(sid)
                    .and_then(|p| p.transport(PcRole::Subscriber));
                match transport {
                    Some(transport) => self.media(MediaCommand::RemoteDescription {
                        transport,
                        kind: SdpType::Answer,
                        sdp,
                        id,
                    }),
                    None => {
                        tracing::warn!(participant = %sid, "answer without subscriber transport ignored")
                    }
                }
            }
            SessionRequest::Trickle {
                candidate,
                target,
                last: _,
            } => {
                let transport = self.candidate_transport(sid, target);
                if let Some(transport) = transport {
                    self.media(MediaCommand::RemoteCandidate {
                        transport,
                        candidate,
                    });
                }
            }
            SessionRequest::AddTrack(add) => self.add_track(sid, add, now),
            SessionRequest::PublishDataTrack(request) => self.publish_data_track(sid, request, now),
            SessionRequest::StoreDataBlob { request_id, blob } => {
                self.store_data_blob(sid, request_id, blob)
            }
            SessionRequest::GetDataBlob {
                request_id,
                participant_identity,
                key,
            } => self.get_data_blob(sid, request_id, participant_identity, key),
            SessionRequest::UnpublishDataTrack { token, pub_handle } => self.unpublish_data_track(
                sid,
                DataUnpub::Request { token },
                pub_handle,
                TrackClose::Announce,
                now,
            ),
            SessionRequest::DataSubscription(updates) => {
                self.update_data_subscriptions(sid, updates, now)
            }
            SessionRequest::Mute {
                token,
                sid: track,
                muted,
            } => {
                if self.set_track_muted(sid, &track, muted, now).is_none() {
                    // The fixed handler builds the NOT_FOUND reply with only `Reason` and the cloned
                    // request set, so the answer carries no `Message` text.
                    self.request_response(sid, token, 0, RequestOutcome::NotFound, "");
                }
            }
            SessionRequest::Subscription {
                track_sids,
                subscribe,
            } => {
                for t in track_sids {
                    if subscribe {
                        self.subscribe(sid, &t, now);
                    } else {
                        self.unsubscribe(sid, &t, now);
                    }
                }
            }
            SessionRequest::TrackSettings {
                track_sids,
                settings,
            } => {
                self.update_track_settings(sid, track_sids, settings, now);
            }
            SessionRequest::Leave { reason } => {
                // Upstream echoes the leave back, then removes the participant.
                self.remove_participant(sid, reason, true, now);
            }
            SessionRequest::SubscriptionPermission(perm) => {
                self.set_subscription_permission(sid, perm, now)
            }
            SessionRequest::SyncState(state) => self.sync_state(sid, state, now),
            SessionRequest::Simulate(sim) => self.simulate(sid, sim, now),
            SessionRequest::UpdateMetadata {
                token,
                request_id,
                name,
                metadata,
                attributes,
            } => {
                self.update_own_metadata(sid, token, request_id, name, metadata, attributes, now);
            }
            SessionRequest::UpdateAudioTrack {
                token,
                sid: track,
                features,
            } => {
                if !self.update_audio_track(sid, &track, features, now) {
                    self.request_response(sid, token, 0, RequestOutcome::NotFound, "");
                }
            }
            SessionRequest::UpdateVideoTrack {
                token,
                sid: track,
                width,
                height,
            } => {
                if !self.update_video_track(sid, &track, width, height, now) {
                    self.request_response(sid, token, 0, RequestOutcome::NotFound, "");
                }
            }
            SessionRequest::SignalActivity => {} // owner freshness was updated after the generation fence
            SessionRequest::SignalRtt(rtt) => self.update_signaling_rtt(sid, rtt),
            SessionRequest::Unsupported {
                token,
                request_id,
                what,
            } => {
                // Explicit refusal so the client never waits for an answer (C15).
                self.request_response_always(
                    sid,
                    token,
                    request_id,
                    RequestOutcome::NotAllowed,
                    &format!("{what} not enabled"),
                );
            }
        }
    }

    /// Go `TransportManager.UpdateSignalingRTT` (`transportmanager.go:1090-1099`): one store on the
    /// manager plus `SetSignalingRTT` on every live PC, so the join-time ladder, the loss-driven gate
    /// and each transport's TCP ICE timer all read the same last writer.
    fn update_signaling_rtt(&mut self, sid: &ParticipantSid, rtt_ms: u32) {
        if let Some(p) = self.participants.get_mut(sid) {
            p.signal_rtt_ms = rtt_ms;
            p.fallback.signal_rtt(rtt_ms);
        }
        self.media(MediaCommand::SetSignalingRtt {
            participant: sid.clone(),
            rtt_ms,
        });
    }

    /// Error responses: only for clients that support RequestResponse.
    pub(super) fn request_response(
        &mut self,
        sid: &ParticipantSid,
        token: u32,
        request_id: u32,
        outcome: RequestOutcome,
        message: &str,
    ) {
        let ok = self.participants.get(sid).is_some_and(|p| {
            p.capabilities.request_response
                && (outcome != RequestOutcome::Ok || p.capabilities.non_error_signal_response)
        });
        if ok {
            self.signal(
                sid,
                SignalEvent::RequestResponse {
                    token,
                    request_id,
                    outcome,
                    message: message.to_string(),
                },
            );
        }
    }

    fn request_response_always(
        &mut self,
        sid: &ParticipantSid,
        token: u32,
        request_id: u32,
        outcome: RequestOutcome,
        message: &str,
    ) {
        if self
            .participants
            .get(sid)
            .is_some_and(|p| p.capabilities.request_response)
        {
            self.signal(
                sid,
                SignalEvent::RequestResponse {
                    token,
                    request_id,
                    outcome,
                    message: message.to_string(),
                },
            );
        }
    }

    /// `update_metadata` (participant.go:709-768).
    #[allow(clippy::too_many_arguments)]
    fn update_own_metadata(
        &mut self,
        sid: &ParticipantSid,
        token: u32,
        request_id: u32,
        name: String,
        metadata: String,
        attributes: std::collections::BTreeMap<String, String>,
        now: Instant,
    ) {
        let allowed = self
            .participants
            .get(sid)
            .is_some_and(|p| p.info.permission.can_update_metadata);
        if !allowed {
            return self.request_response_always(
                sid,
                token,
                request_id,
                RequestOutcome::NotAllowed,
                "does not have permission to update own metadata",
            );
        }
        let policy = self.policy.clone();
        let limits = policy.as_ref();
        if !crate::config::signed_byte_length_allowed(
            limits.max_participant_name_length,
            name.len(),
        ) {
            return self.request_response_always(
                sid,
                token,
                request_id,
                RequestOutcome::LimitExceeded,
                "exceeds name length limit",
            );
        }
        if limits.max_metadata_size.is_some_and(|m| metadata.len() > m) {
            return self.request_response_always(
                sid,
                token,
                request_id,
                RequestOutcome::LimitExceeded,
                "exceeds metadata size limit",
            );
        }
        let (general_size, lk_size) = self.patched_attribute_sizes(sid, &attributes);
        if limits.max_attributes_size.is_some_and(|m| general_size > m) {
            return self.request_response_always(
                sid,
                token,
                request_id,
                RequestOutcome::LimitExceeded,
                "exceeds attributes size limit",
            );
        }
        if limits.max_lk_attributes_size.is_some_and(|m| lk_size > m) {
            return self.request_response_always(
                sid,
                token,
                request_id,
                RequestOutcome::LimitExceeded,
                "exceeds lk. attributes size limit",
            );
        }
        let patch = IdentityPatch {
            name: &name,
            metadata: &metadata,
            attributes: &attributes,
        };
        for field in IdentityField::ORDER {
            if !self.apply_identity_field(sid, field, &patch) {
                continue;
            }
            // `OnParticipantUpdate` → room.onParticipantUpdate broadcasts with immediate=true, and
            // `onClaimsChanged` mints the refreshed token for exactly the state applied so far.
            self.broadcast_participant(sid, true, false, now);
            if let Some(p) = self.participants.get_mut(sid) {
                let claims =
                    crate::session::SignalClaimsSnapshot::new(p.snapshot(), &p.grants);
                self.signal(sid, SignalEvent::ClaimsChanged(Box::new(claims)));
            }
        }
        self.request_response(sid, token, request_id, RequestOutcome::Ok, "");
    }

    /// One setter of the fixed chain: apply just this field and report whether it fired its
    /// `OnParticipantUpdate` + `onClaimsChanged` pair. An empty name/metadata never reaches the
    /// setter (the guard is in `UpdateMetadata`), and `SetAttributes` early-returns only on an empty
    /// map, so same-value writes and deletes of absent keys still count as accepted.
    pub(super) fn apply_identity_field(
        &mut self,
        sid: &ParticipantSid,
        field: IdentityField,
        patch: &IdentityPatch,
    ) -> bool {
        let Some(p) = self.participants.get_mut(sid) else {
            return false;
        };
        let accepted = match field {
            IdentityField::Name => {
                if patch.name.is_empty() || p.info.name == patch.name {
                    false
                } else {
                    p.info.name = patch.name.to_string();
                    true
                }
            }
            IdentityField::Metadata => {
                if patch.metadata.is_empty() || p.info.metadata == patch.metadata {
                    false
                } else {
                    p.info.metadata = patch.metadata.to_string();
                    true
                }
            }
            IdentityField::Attributes => {
                for (k, v) in patch.attributes {
                    if v.is_empty() {
                        p.info.attributes.remove(k);
                    } else {
                        p.info.attributes.insert(k.clone(), v.clone());
                    }
                }
                !patch.attributes.is_empty()
            }
        };
        if accepted {
            p.mark_dirty();
        }
        accepted
    }

    /// SyncState after resume (signaling.md §11.1 step 8).
    fn sync_state(&mut self, sid: &ParticipantSid, state: SyncState, now: Instant) {
        let Some(p) = self.participants.get(sid) else {
            return;
        };
        // Go GetPendingTrack checks the first declaration for each CID.
        // SDP binding moves a declaration out of pending here, before the
        // receiver actually fires. A queued replacement can also be the head.
        let missing = state.publish_tracks.iter().any(|t| {
            p.published(t).is_none()
                && !p.pending.iter().any(|pt| &pt.info.sid == t)
                && !p.deferred_publications.iter().any(|d| &d.info.sid == t)
                && !p
                    .queued
                    .values()
                    .any(|q| q.front().is_some_and(|pt| &pt.info.sid == t))
        });
        let data_missing = state
            .publish_data_tracks
            .iter()
            .any(|track| !p.info.data_tracks.iter().any(|t| &t.sid == track));
        if missing || data_missing {
            return self.full_reconnect(sid, now);
        }
        if !state.track_sids_disabled.is_empty() {
            let settings = TrackSettings {
                disabled: true,
                // Go synthesizes UpdateTrackSettings{Disabled: true} with zero wire quality.
                quality: VideoQuality::Low,
                ..Default::default()
            };
            self.update_track_settings(sid, state.track_sids_disabled, settings, now);
        }
        for t in state.subscription_track_sids {
            if state.subscribe {
                self.subscribe(sid, &t, now);
            } else {
                self.unsubscribe(sid, &t, now);
            }
        }
    }

    /// Leave RECONNECT/STATE_MISMATCH and close the session (signaling.md §8).
    pub(super) fn full_reconnect(&mut self, sid: &ParticipantSid, now: Instant) {
        self.send_leave(sid, DisconnectReason::StateMismatch, LeaveAction::Reconnect);
        self.remove_participant(sid, DisconnectReason::StateMismatch, false, now);
    }

    fn simulate(&mut self, sid: &ParticipantSid, sim: Simulate, now: Instant) {
        match sim {
            Simulate::ServerLeave => {
                self.remove_participant(sid, DisconnectReason::ServerShutdown, true, now);
            }
            // Fixed Go room.onSimulateScenario: participant.Close(sendLeave=false, …,
            // isExpectedToResume=true). The participant is closed without a leave, so the
            // client's resume finds no session and performs a full reconnect (new SID), and
            // other participants see it leave and rejoin. Reasons follow ToDisconnectReason:
            // SimulateNodeFailure → SERVER_SHUTDOWN, SimulateMigration → MIGRATION.
            Simulate::NodeFailure => {
                self.close_participant(
                    sid, DisconnectReason::ServerShutdown, false, TrackClose::SimulatedResume, now,
                );
            }
            Simulate::Migration => {
                self.close_participant(
                    sid, DisconnectReason::Migration, false, TrackClose::SimulatedResume, now,
                );
            }
            Simulate::DisconnectSignalOnResume | Simulate::DisconnectSignalOnResumeNoMessages => {
                if let Some(p) = self.participants.get(sid) {
                    let identity = p.info.identity.clone();
                    let until = now + Duration::from_secs(5);
                    if matches!(sim, Simulate::DisconnectSignalOnResumeNoMessages) {
                        self.disconnect_before_resume.insert(identity, (until, 3));
                    } else {
                        self.disconnect_after_resume.insert(identity, until);
                    }
                }
            }
            Simulate::SubscriberBandwidth(bps) => {
                self.media(MediaCommand::SetBandwidthOverride {
                    participant: sid.clone(),
                    bps: bps.max(0) as u64,
                });
            }
            // Fixed Go: send an active speaker (level 0.9) now and the inactive update after
            // the requested seconds. The room's audio-level speaker state is not touched.
            Simulate::SpeakerUpdate { seconds } => {
                // Go permits one timer per SID. A repeat must not extend it.
                if !(1..=60).contains(&seconds)
                    || self.simulated_speaker_clears.iter().any(|(_, id)| id == sid)
                {
                    return;
                }
                self.send_speaker_changes(vec![SpeakerInfo {
                    sid: sid.clone(),
                    level: 0.9,
                    active: true,
                }]);
                let delay = Duration::from_secs(seconds as u64);
                self.simulated_speaker_clears
                    .push((now + delay, sid.clone()));
            }
            // Go v1.14.1 `SimulateICEFallback` (`participant.go:1998-2025`, called by
            // `room.go:1041-1046`): restart ICE with the requested preference, then report it *as a learned
            // fallback* so the rejoin inherits it -- but only for a transport this node actually offers.
            // TCP needs the mux listener, TLS needs TURN, and UDP/NONE or an out-of-enum value falls through
            // `default: return` so it cannot erase a fallback the client really learned. The report follows
            // the restart, so a gated value still reconfigures this session.
            Simulate::SwitchCandidateProtocol(kind) => {
                let preference = match kind {
                    1 => crate::transport_fallback::IcePreference::Tcp,
                    2 => crate::transport_fallback::IcePreference::Tls,
                    _ => crate::transport_fallback::IcePreference::Any,
                };
                let subscriber = match self.participants.get_mut(sid) {
                    Some(p) if !p.capabilities.one_shot => {
                        p.fallback.resume(preference, now);
                        p.transport(PcRole::Subscriber)
                    }
                    _ => return,
                };
                let offered = preference != crate::transport_fallback::IcePreference::Any
                    && self.policy.transport_fallback.supported(preference) == preference;
                self.apply_ice_preference(sid, offered, now);
                if let Some(t) = subscriber {
                    self.media(MediaCommand::IceRestart { transport: t });
                }
            }
            Simulate::LeaveRequestFullReconnect => {} // ignored upstream too
        }
    }
}
