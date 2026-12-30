//! Server API operations on a room (api-auth-webhook.md §2.4).

use std::collections::BTreeMap;
use std::time::Instant;

use super::requests::{IdentityField, IdentityPatch};
use super::*;
use crate::media_api::DataKind;
use crate::permission::ParticipantPermission;
use crate::session::RequestOutcome;

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum OpError {
    /// Owner-side metadata validation rejected an existing participant update.
    /// Upstream types these refusals InvalidArgument regardless of entry point: the plain
    /// `fmt.Errorf` from `pkg/rtc/participant.go:105` is converted back with
    /// `psrpc.NewError(psrpc.InvalidArgument, err)` at `pkg/service/roommanager.go:917-923`.
    #[error("{0}")]
    MetadataLimit(&'static str),
    #[error("{0}")]
    NotFound(&'static str),
    #[error("{0}")]
    FailedPrecondition(&'static str),
}

const PARTICIPANT_NOT_FOUND: &str = "participant does not exist";

impl Room {
    /// Changes only on writes to this room's stored participant view.
    pub fn participant_store_revision(&self) -> u64 {
        self.participant_store_revision
    }

    /// Owner-local OSS participant-store view. Reads do not refresh the snapshot.
    pub fn list_participants_stored(&self) -> Vec<ParticipantInfo> {
        self.stored_participants.values().cloned().collect()
    }

    /// Snapshot taken at the last participant-change callback-equivalent boundary.
    pub fn get_participant_stored(&self, identity: &Identity) -> Result<ParticipantInfo, OpError> {
        self.stored_participants
            .get(identity)
            .cloned()
            .ok_or(OpError::NotFound(PARTICIPANT_NOT_FOUND))
    }

    // OSS roommanager.OnParticipantChanged stores ToProto after real state/track/
    // metadata changes. Private video-size events deliberately never call this.
    pub(super) fn remember_participant_change(&mut self, sid: &ParticipantSid) {
        let Some(p) = self.participants.get_mut(sid) else {
            return;
        };
        if !p.is_disconnected() {
            let info = p.snapshot();
            self.stored_participants.insert(info.identity.clone(), info);
            self.participant_store_revision = self.participant_store_revision.wrapping_add(1);
        }
    }

    /// Go launchTargetAgents checks IsDependent before ToProto. Reading
    /// a skipped participant would consume its pending version increment.
    pub fn agent_dispatch_targets(&mut self) -> Vec<ParticipantInfo> {
        self.participants
            .values_mut()
            .filter(|p| !p.is_grant_dependent())
            .map(|p| p.snapshot())
            .collect()
    }

    pub fn list_participants(&mut self) -> Vec<ParticipantInfo> {
        self.participants
            .values_mut()
            .map(|p| p.snapshot())
            .collect()
    }

    /// Signal state of the exact participant generation, for owner-side
    /// termination cleanup that must not act on a resumed signal session.
    pub fn participant_signal_state(
        &self,
        sid: &ParticipantSid,
    ) -> Option<(SessionGeneration, bool)> {
        self.participants
            .get(sid)
            .map(|p| (p.generation, p.signal_connected))
    }

    pub fn get_participant(&mut self, identity: &Identity) -> Result<ParticipantInfo, OpError> {
        let sid = self
            .sid_by_identity(identity)
            .ok_or(OpError::NotFound(PARTICIPANT_NOT_FOUND))?;
        self.participants
            .get_mut(&sid)
            .map(|p| p.snapshot())
            .ok_or(OpError::NotFound(PARTICIPANT_NOT_FOUND))
    }

    pub fn api_remove_participant(
        &mut self,
        identity: &Identity,
        now: Instant,
    ) -> Result<(), OpError> {
        let sid = self
            .sid_by_identity(identity)
            .ok_or(OpError::NotFound(PARTICIPANT_NOT_FOUND))?;
        self.remove_participant(&sid, DisconnectReason::ParticipantRemoved, true, now);
        Ok(())
    }

    /// Admin mute: signals `mute` to the publisher then applies it. Unknown track
    /// returns `Ok(None)` like upstream.
    pub fn api_mute_track(
        &mut self,
        identity: &Identity,
        track: &TrackSid,
        muted: bool,
        now: Instant,
    ) -> Result<Option<TrackInfo>, OpError> {
        let sid = self
            .sid_by_identity(identity)
            .ok_or(OpError::NotFound(PARTICIPANT_NOT_FOUND))?;
        if !muted && !self.policy.enable_remote_unmute {
            return Err(OpError::FailedPrecondition("remote unmute not enabled"));
        }
        // The admin command is sent even if publication has not arrived (or the
        // track has already retired). Upstream SetTrackMuted signals first and
        // independently returns the optional published/pending TrackInfo.
        self.signal(
            &sid,
            SignalEvent::Mute {
                track_sid: track.clone(),
                muted,
            },
        );
        Ok(self.set_track_muted(&sid, track, muted, now))
    }

    pub fn api_update_participant(
        &mut self,
        identity: &Identity,
        name: &str,
        metadata: &str,
        attributes: &BTreeMap<String, String>,
        permission: Option<ParticipantPermission>,
        now: Instant,
    ) -> Result<ParticipantInfo, OpError> {
        let sid = self
            .sid_by_identity(identity)
            .ok_or(OpError::NotFound(PARTICIPANT_NOT_FOUND))?;
        // roommanager.UpdateParticipant resolves the participant first, then
        // calls UpdateMetadata(fromAdmin=true), before changing permission.
        let (general_size, lk_size) = self.patched_attribute_sizes(&sid, attributes);
        let rejected = if !crate::config::signed_byte_length_allowed(
            self.policy.max_participant_name_length,
            name.len(),
        ) {
            Some(("name length exceeds limits", "exceeds name length limit"))
        } else if self
            .policy
            .max_metadata_size
            .is_some_and(|max| metadata.len() > max)
        {
            Some((
                "metadata size exceeds limits",
                "exceeds metadata size limit",
            ))
        } else if self
            .policy
            .max_attributes_size
            .is_some_and(|max| general_size > max)
        {
            Some((
                "attributes size exceeds limits",
                "exceeds attributes size limit",
            ))
        } else if self
            .policy
            .max_lk_attributes_size
            .is_some_and(|max| lk_size > max)
        {
            Some((
                "attributes size exceeds limits: lk. attributes",
                "exceeds lk. attributes size limit",
            ))
        } else {
            None
        };
        if let Some((cause, message)) = rejected {
            // Source sends an error RequestResponse even for admin/request_id0.
            if self
                .participants
                .get(&sid)
                .is_some_and(|p| p.capabilities.request_response)
            {
                self.signal(
                    &sid,
                    SignalEvent::OwnedMetadataRequestResponse {
                        request: Box::new(crate::session::MetadataRequestEcho {
                            request_id: 0,
                            name: name.to_owned(),
                            metadata: metadata.to_owned(),
                            attributes: attributes.clone(),
                        }),
                        outcome: RequestOutcome::LimitExceeded,
                        message: message.to_owned(),
                    },
                );
            }
            return Err(OpError::MetadataLimit(cause));
        }
        // Each accepted setter in `UpdateMetadata` runs its own `OnParticipantUpdate` +
        // `onClaimsChanged` (participant.go:757-765 with :786-790, :811-815, :846-850), so the admin
        // entry fans out per field exactly like the client request path does.
        let patch = IdentityPatch {
            name,
            metadata,
            attributes,
        };
        for field in IdentityField::ORDER {
            if !self.apply_identity_field(&sid, field, &patch) {
                continue;
            }
            self.broadcast_participant(&sid, true, false, now);
            if let Some(p) = self.participants.get_mut(&sid) {
                let claims =
                    crate::session::SignalClaimsSnapshot::new(p.snapshot(), &p.grants);
                self.signal(&sid, SignalEvent::ClaimsChanged(Box::new(claims)));
            }
        }
        let mut permission_applied = false;
        let mut publisher_next = None;

        if let Some(new_perm) = permission {
            let old_perm = self
                .participants
                .get(&sid)
                .map(|p| p.info.permission.clone())
                .ok_or(OpError::NotFound(PARTICIPANT_NOT_FOUND))?;
            if old_perm != new_perm {
                permission_applied = true;
                if let Some(p) = self.participants.get_mut(&sid) {
                    // Grants are stored explicitly once the server rewrote them.
                    p.grants.video.can_publish = Some(new_perm.can_publish);
                    p.grants.video.can_subscribe = Some(new_perm.can_subscribe);
                    p.grants.video.can_publish_data = Some(new_perm.can_publish_data);
                    p.grants.video.can_publish_sources = new_perm
                        .can_publish_sources
                        .iter()
                        .map(|s| crate::permission::canonical_source(*s).into_owned())
                        .collect();
                    p.grants.video.can_update_own_metadata = Some(new_perm.can_update_metadata);
                    p.grants.video.hidden = new_perm.hidden;
                    p.grants.video.recorder = new_perm.recorder;
                    p.grants.video.agent = new_perm.agent;
                    p.grants.video.can_subscribe_metrics = Some(new_perm.can_subscribe_metrics);
                    p.grants.video.can_manage_agent_session =
                        Some(new_perm.can_manage_agent_session);
                    p.grants.video.can_receive_sensitive_data = new_perm.sensitive_data_claim();
                    // Fixed Participant.ToProto reads the authoritative grant's
                    // projection. A newly materialized raw numeric source name
                    // is not an enum NAME and projects back to UNKNOWN here.
                    p.info.permission = p.grants.video.to_permission();
                    // `SetPermission` computes the publisher identity independently of current
                    // publications (`participant.go:961`) but stores it only at `:992`, after the media
                    // (`:965-970`), subscription (`:971-983`) and data-handle (`:985-989`) loops. Every
                    // broadcast those loops raise therefore still carries the flag the publish set
                    // (`participant_data.go:137`), which is what picks their throttle class at
                    // `room.go:1631`. PC.IsEstablished means !=New, including
                    // checking/failed/disconnected states.
                    publisher_next = Some(
                        new_perm.can_publish
                            && p.transports.iter().any(|(id, role)| {
                                matches!(
                                    role,
                                    crate::media_api::PcRole::Publisher
                                        | crate::media_api::PcRole::Single
                                ) && p.established_transports.contains(id)
                            }),
                    );
                    p.mark_dirty();
                }
                // Cancel pending requests before removing active publications:
                // unpublish can release the next queued AddTrack for that cid.
                let revoked_pending = if let Some(p) = self.participants.get_mut(&sid) {
                    let (allowed, mut revoked): (Vec<_>, Vec<_>) = std::mem::take(&mut p.pending)
                        .into_iter()
                        .partition(|pending| new_perm.can_publish_source(pending.info.source));
                    p.pending = allowed;
                    // A negotiated receiver may still be waiting for DTLS or first RTP.
                    // Retire it before either event can announce the revoked source.
                    let (allowed, denied): (Vec<_>, Vec<_>) =
                        std::mem::take(&mut p.deferred_publications)
                            .into_iter()
                            .partition(|d| new_perm.can_publish_source(d.info.source));
                    p.deferred_publications = allowed;
                    revoked.extend(denied.into_iter().map(|mut d| {
                        // Include negotiated SDP aliases in the late-media filter.
                        d.pending.info = d.info;
                        d.pending
                    }));
                    revoked
                } else {
                    Vec::new()
                };
                for pending in revoked_pending {
                    self.release_pending_track(&sid, pending, now);
                }
                // Release whole pending SID groups first so their queued codec
                // aliases are remembered when late media arrives. Then prune
                // denied replacements behind surviving or active publications.
                if let Some(p) = self.participants.get_mut(&sid) {
                    let mut retired = std::collections::BTreeMap::new();
                    p.queued.retain(|_, queued| {
                        queued.retain(|pending| {
                            let (request, info) = (&pending.request, &pending.info);
                            let allowed = new_perm.can_publish_source(request.source);
                            if !allowed {
                                let aliases = retired.entry(info.sid.clone()).or_insert_with(Vec::new);
                                for codec in &info.codecs {
                                    aliases.push(codec.cid.clone());
                                    aliases.push(codec.sdp_cid.clone());
                                }
                            }
                            if !allowed
                                && let Some(watch) = self
                                    .publication_monitors
                                    .get_mut(&(sid.clone(), info.sid.clone()))
                            {
                                watch.cancel_queued();
                            }
                            allowed
                        });
                        !queued.is_empty()
                    });
                    if !retired.is_empty() {
                        self.retire_replacement_aliases(&sid, retired.into_values());
                    }
                }
                // Unpublish tracks whose source is no longer allowed.
                let revoked: Vec<TrackSid> = self
                    .participants
                    .get(&sid)
                    .map(|p| {
                        p.info
                            .tracks
                            .iter()
                            .filter(|t| !new_perm.can_publish_source(t.source))
                            .map(|t| t.sid.clone())
                            .collect()
                    })
                    .unwrap_or_default();
                for t in revoked {
                    self.unpublish_track(&sid, &t, true, TrackClose::Announce, now);
                }
                if !new_perm.can_subscribe {
                    self.revoke_all_subscriptions(&sid, now);
                } else {
                    // Go SetPermission calls ReconcileAll even when CanSubscribe
                    // stays true. A new recorder grant can unblock a denied track.
                    let requested: Vec<_> = self.participants[&sid]
                        .subscriptions
                        .iter()
                        .filter(|(_, sub)| sub.desired && !sub.requested && !sub.closing)
                        .map(|(track, _)| track.clone())
                        .collect();
                    for track in requested {
                        self.resolve_subscription(&sid, &track, now);
                    }
                }
            }
        }

        if permission_applied {
            // `SetPermission` owns this work (participant.go:890-919) and answers with one further
            // broadcast + claims pair, so an identity-only update never touches data tracks or
            // subscriptions, and a permission equal to the resolved grants produces no pair at all.
            if self
                .participants
                .get(&sid)
                .is_some_and(|p| !p.info.permission.can_publish_data)
            {
                self.remove_published_data_tracks(&sid, TrackClose::Announce, now);
            }
            self.reconcile_data_subscriptions(&sid, now);
            if let Some(publisher) = publisher_next {
                // `participant.go:991-992`: the recomputed flag lands here, after every loop that
                // broadcasts, and before the `OnParticipantUpdate` fan-out below.
                if let Some(p) = self.participants.get_mut(&sid) {
                    p.info.is_publisher = publisher;
                }
            }
            self.broadcast_participant(&sid, true, false, now);
            if let Some(p) = self.participants.get_mut(&sid) {
                let claims =
                    crate::session::SignalClaimsSnapshot::new(p.snapshot(), &p.grants);
                self.signal(&sid, SignalEvent::ClaimsChanged(Box::new(claims)));
            }
            // `SetPermission` fans out `OnParticipantUpdate`, and the room's listener is what marks the
            // proxy (`room.go:2140` → `:1271` with `MarkDirty(false)`), so a rewritten permission reaches
            // the stored record and the client push on the room's own cadence. `false` because Go's site
            // is not the immediate one: `api_update_metadata` below is the `MarkDirty(true)` shape, and
            // `refresh_room_update` re-anchors the window from the last changed push.
            self.mark_room_dirty(false, now);
        }
        self.participants
            .get_mut(&sid)
            .map(|p| p.snapshot())
            .ok_or(OpError::NotFound(PARTICIPANT_NOT_FOUND))
    }

    /// Go RoomManager.refreshToken runs after SetPermission even when the
    /// supplied permissions were identical. Do not mutate or rebroadcast state.
    pub fn refresh_participant_token(&mut self, identity: &Identity) {
        if let Some(sid) = self.sid_by_identity(identity)
            && let Some(p) = self.participants.get_mut(&sid)
        {
            let claims =
                crate::session::SignalClaimsSnapshot::new(p.snapshot(), &p.grants);
            self.signal(&sid, SignalEvent::ClaimsChanged(Box::new(claims)));
        }
    }

    pub fn api_update_subscriptions(
        &mut self,
        identity: &Identity,
        track_sids: &[TrackSid],
        subscribe: bool,
        now: Instant,
    ) -> Result<(), OpError> {
        let sid = self
            .sid_by_identity(identity)
            .ok_or(OpError::NotFound(PARTICIPANT_NOT_FOUND))?;
        for t in track_sids {
            if subscribe {
                self.subscribe(&sid, t, now);
            } else {
                self.unsubscribe(&sid, t, now);
            }
        }
        Ok(())
    }

    /// `SendData` from the server API: no sender, delivered to targeted or all.
    pub fn api_send_data(
        &mut self,
        kind: DataKind,
        payload: Vec<u8>,
        destination_identities: &[Identity],
        destination_sids: &[ParticipantSid],
    ) {
        self.route_data(
            None,
            kind,
            payload,
            destination_identities,
            destination_sids,
            0,
        );
    }

    /// Capture source destination inventory, then admit each operation when its
    /// actual fanout worker starts. Eligibility must not be frozen before an
    /// earlier serial/blocked recipient yields back to the live room owner.
    pub fn api_send_data_tracked(
        &mut self,
        id: u64,
        kind: DataKind,
        payload: Vec<u8>,
        identities: &[Identity],
        sids: &[ParticipantSid],
        nonce: &[u8],
    ) {
        // room.go:2339-2341: a repeated nonce is dropped before any recipient
        // write; the API call itself still completes successfully.
        if !self.admit_nonce(nonce) {
            self.media(crate::media_api::MediaCommand::SendDataFanout {
                id,
                writes: Vec::new(),
            });
            return;
        }
        let targeted = !identities.is_empty() || !sids.is_empty();
        let writes = self
            .participants
            .iter()
            .filter(|(_, p)| {
                !p.is_disconnected()
                    && (!targeted
                        || identities.contains(&p.info.identity)
                        || sids.contains(&p.info.sid))
            })
            .map(|(sid, p)| crate::media_api::DataWrite {
                to: sid.clone(),
                kind,
                payload: payload.clone(),
                expected_transport: Some(p.primary),
            })
            .collect();
        self.media(crate::media_api::MediaCommand::SendDataFanout { id, writes });
    }

    pub(super) fn admit_api_data_write(
        &mut self,
        request: u64,
        to: ParticipantSid,
        kind: DataKind,
        payload: Vec<u8>,
        expected_transport: Option<TransportId>,
    ) {
        let write = if let Some(p) = self.participants.get_mut(&to) {
            if p.is_disconnected() || expected_transport.is_some_and(|tid| p.primary != tid) {
                false
            } else if kind != DataKind::Reliable {
                p.is_active()
            } else if !p.can_write_reliable && !p.joining_replay_in_progress {
                p.hold_server_message(payload.into());
                false
            } else {
                p.is_active()
            }
        } else {
            false
        };
        self.media(crate::media_api::MediaCommand::DataWriteAdmitted { request, write });
    }

    /// Empty metadata is allowed and clears it.
    pub fn api_update_metadata(&mut self, metadata: String, now: Instant) -> RoomInfo {
        if self.info.metadata != metadata {
            self.info.metadata = metadata;
            self.info.version.advance();
        }
        // Go `Room.SetMetadata` marks the proxy dirty with immediate=true (`room.go:845-852`),
        // which is the refresh itself rather than a wait for the next tick.
        self.mark_room_dirty(true, now);
        self.info()
    }

    pub fn participant_exists(&self, identity: &Identity) -> bool {
        self.by_identity.contains_key(identity)
    }
}
