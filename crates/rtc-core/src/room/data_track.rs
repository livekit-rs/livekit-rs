//! Data-track lifecycle and raw-channel routing, matching pinned participant_data_track.go.
use std::collections::BTreeMap;
use std::time::Instant;

use super::participant::{DataDemand, DataSubscription};
use super::*;
use crate::session::{DataTrackSubscriptionUpdate, PublishDataTrack, RequestOutcome};

fn valid_data_track_handle(handle: u32) -> bool {
    handle > 0 && handle <= u16::MAX as u32
}

impl Participant {
    fn data_subscription_entry(
        &mut self,
        track: TrackSid,
        now: Instant,
    ) -> Option<&mut DataSubscription> {
        if !self.data_subscriptions.contains_key(&track) && !self.can_create_subscription(&track) {
            return None;
        }
        Some(self.data_subscriptions.entry(track).or_insert(DataSubscription {
            desired_since: now,
            keep_until: None,
            observing_source: false,
            reported_allowed: None,
            handle: None,
            target_fps: None,
        }))
    }

    fn auto_subscribe_data(&mut self, track: TrackSid, now: Instant) {
        // Go calls SubscribeToDataTrack without replacing subscription options.
        if let Some(sub) = self.data_subscription_entry(track, now) {
            sub.keep_until = None;
            sub.desired_since = now;
        }
    }
}

impl Room {
    pub(super) fn publish_data_track(
        &mut self,
        sid: &ParticipantSid,
        request: PublishDataTrack,
        now: Instant,
    ) {
        let Some(p) = self.participants.get(sid) else {
            return;
        };
        let error = if !p.info.permission.can_publish_data || !self.policy.enable_data_tracks {
            Some((
                RequestOutcome::NotAllowed,
                "does not have permission to publish data",
            ))
        } else if !valid_data_track_handle(request.pub_handle) {
            Some((
                RequestOutcome::InvalidHandle,
                "handle should be > 0 AND < 65536",
            ))
        } else if request.name.is_empty() || request.name.len() > 256 {
            Some((
                RequestOutcome::InvalidName,
                "name should not be empty and should not exceed 256 characters",
            ))
        } else if request.description_size > MAX_DATA_TRACK_DESCRIPTION_BYTES
            || request
                .schema
                .as_ref()
                .is_some_and(|schema| schema.name.len() > MAX_TRACK_IDENTIFIER_BYTES)
        {
            Some((
                RequestOutcome::InvalidRequest,
                "data track description exceeds limits",
            ))
        } else if !self.valid_data_encoding(request.frame_encoding.as_ref())
            || !self.valid_data_encoding(request.schema.as_ref().and_then(|s| s.encoding.as_ref()))
        {
            Some((
                RequestOutcome::InvalidRequest,
                "encoding identifier is empty or exceeds the maximum length",
            ))
        } else {
            // Upstream `participant_data_track.go:95-122` rejects duplicates (handle, then
            // name within one track) before `updatatrackmanager.go:78` consults
            // `CanAddDataTrack` (`max == 0 || n < max`), so duplicates outrank the cap and
            // the cap's response message is the manager caller's "cannot publish data track".
            let duplicate = p.info.data_tracks.iter().find_map(|track| {
                if track.pub_handle == request.pub_handle {
                    Some((
                        RequestOutcome::DuplicateHandle,
                        "a data track with same handle already exists",
                    ))
                } else if track.name == request.name {
                    Some((
                        RequestOutcome::DuplicateName,
                        "a data track with same name already exists",
                    ))
                } else {
                    None
                }
            });
            let count = p.info.data_tracks.len() as i64;
            let over_limit = self.policy.max_data_tracks_per_participant != 0
                && count >= self.policy.max_data_tracks_per_participant;
            duplicate.or(over_limit.then_some((
                RequestOutcome::LimitExceeded,
                "cannot publish data track",
            )))
        };
        if let Some((outcome, message)) = error {
            self.request_response(sid, request.token, 0, outcome, message);
            return;
        }
        let info = DataTrackInfo {
            sid: TrackSid(crate::ids::new_sid("DTR_")),
            pub_handle: request.pub_handle,
            name: request.name,
            encryption: request.encryption,
            frame_encoding: request.frame_encoding,
            schema: request.schema,
        };
        if let Some(p) = self.participants.get_mut(sid) {
            p.info.data_tracks.push(info.clone());
        }
        // AddPublishedDataTrack notifies the room before the publish response.
        self.broadcast_participant(sid, false, true, now);
        self.signal(sid, SignalEvent::DataTrackPublished(info.clone()));
        self.start_data_demand(sid, &info.sid, info.pub_handle);

        self.mark_publisher(sid, Some(now));
        self.mark_room_dirty(false, now);
        for (other, p) in &mut self.participants {
            if other != sid && p.is_active() && p.auto_subscribe_data_track {
                p.auto_subscribe_data(info.sid.clone(), now);
            }
        }
        self.reconcile_published_data(sid, std::slice::from_ref(&info.sid), now);
    }

    fn valid_data_encoding(&self, encoding: Option<&DataTrackEncoding>) -> bool {
        match encoding {
            Some(DataTrackEncoding::Custom(value)) => {
                !value.is_empty()
                    && (self.policy.max_data_track_custom_encoding_length == 0
                        || i64::try_from(value.len()).is_ok_and(|length| {
                            length <= self.policy.max_data_track_custom_encoding_length
                        }))
            }
            _ => true,
        }
    }

    pub(super) fn unpublish_data_track(
        &mut self,
        sid: &ParticipantSid,
        unpub: DataUnpub,
        pub_handle: u32,
        route: TrackClose,
        now: Instant,
    ) {
        let request = matches!(unpub, DataUnpub::Request { .. });
        // `HandleUnpublishDataTrackRequest` validates *before* it narrows: `:177` refuses a handle
        // outside `isValidDataTrackHandle`'s domain and only `:189` looks it up. Narrowing first
        // makes an out-of-domain value alias a live track, so `65537` would destroy the track
        // legitimately published under `1`. The manager route holds the track object already
        // (`participant.go:985-989`), so it never consults the predicate.
        if let DataUnpub::Request { token } = unpub
            && !valid_data_track_handle(pub_handle)
        {
            self.request_response(
                sid,
                token,
                0,
                RequestOutcome::InvalidHandle,
                "handle should be > 0 AND < 65536",
            );
            return;
        }
        let handle = pub_handle;
        let info = self
            .participants
            .get(sid)
            .and_then(|p| p.info.data_tracks.iter().find(|t| t.pub_handle == handle))
            .cloned();
        let Some(info) = info else {
            if let DataUnpub::Request { token } = unpub {
                self.request_response(sid, token, 0, RequestOutcome::NotFound, "");
            }
            return;
        };
        if let Some(p) = self.participants.get_mut(sid) {
            p.info.data_tracks.retain(|t| t.sid != info.sid);
            // `DataTrack.Close()` (`datatrack.go:91-104`) only stops the off-timer and breaks the fuse:
            // a handle that disappears mid-demand never reports `false`, because the publisher has no
            // track left to stop sending for.
            p.data_track_demand.remove(&info.sid);
            // Only the request handler marks (`participant_data_track.go:205`). `SetPermission`
            // marks once for the whole grant (`participant.go:954`) and the manager route marks
            // nothing, so a revoke costs one version however many handles it drops.
        }
        let affected: Vec<_> = self
            .participants
            .iter_mut()
            .filter_map(|(subscriber, p)| {
                let sub = p.data_subscriptions.get(&info.sid)?;
                // CanSubscribe is checked before the Go resolver attaches a
                // removal observer. An unresolved request still awaits its source.
                if !sub.observing_source {
                    return None;
                }
                let bound = sub.handle.is_some();
                p.data_subscriptions.remove(&info.sid);
                Some((subscriber.clone(), bound))
            })
            .collect();
        for (subscriber, bound) in affected {
            // handleDataDownTrackClose and subscription cleanup each publish
            // the remaining map. A denied subscription has no close callback.
            if bound {
                self.unmark_route(&subscriber, &info.sid);
                self.send_data_handles(&subscriber);
            }
            self.send_data_handles(&subscriber);
        }
        // `onDataTrackUnpublished` broadcasts with `skipSource` (`room.go:1263`), and upstream guards
        // that call with `!p.IsClosed()` (`room.go:1262`): a publisher being removed never
        // announces the handle-by-handle shrink, its departure row is the room's only row. The
        // participant-change callback two lines later is *not* guarded by `IsClosed`, so the room-store
        // view still drops the handle -- but it *is* reached through the participant listener, which a
        // room-driven removal has already cleared (`room.go:1555`), so on `Evicted` no read happens.
        match route {
            TrackClose::Announce => self.broadcast_participant(sid, false, true, now),
            TrackClose::Closing | TrackClose::SimulatedResume => self.remember_participant_change(sid),
            TrackClose::Evicted => {}
        }
        self.mark_room_dirty(false, now);
        // Go notifies the room synchronously before acknowledging the request
        // and marking the next participant snapshot dirty.
        if request {
            self.signal(sid, SignalEvent::DataTrackUnpublished(info));
            if let Some(p) = self.participants.get_mut(sid) {
                p.mark_dirty();
            }
        }
    }

    pub(super) fn remove_published_data_tracks(
        &mut self,
        sid: &ParticipantSid,
        route: TrackClose,
        now: Instant,
    ) {
        let handles: Vec<_> = self
            .participants
            .get(sid)
            .map(|p| p.info.data_tracks.iter().map(|t| t.pub_handle).collect())
            .unwrap_or_default();
        for handle in handles {
            self.unpublish_data_track(sid, DataUnpub::Manager, handle, route, now);
        }
    }

    pub(super) fn subscribe_existing_data_tracks(&mut self, sid: &ParticipantSid, now: Instant) {
        if !self
            .participants
            .get(sid)
            .is_some_and(|p| p.auto_subscribe_data_track)
        {
            return;
        }
        let tracks: Vec<_> = self
            .participants
            .iter()
            .filter(|(publisher, _)| *publisher != sid)
            .flat_map(|(_, p)| p.info.data_tracks.iter().map(|t| t.sid.clone()))
            .collect();
        let mut candidates = Vec::new();
        if let Some(p) = self.participants.get_mut(sid) {
            for track in tracks {
                p.auto_subscribe_data(track.clone(), now);
                if p.data_subscriptions.contains_key(&track) {
                    candidates.push((sid.clone(), track));
                }
            }
        }
        self.reconcile_data_routes(candidates, None, now);
    }

    pub(super) fn update_data_subscriptions(
        &mut self,
        sid: &ParticipantSid,
        updates: Vec<DataTrackSubscriptionUpdate>,
        now: Instant,
    ) {
        let Some(p) = self.participants.get_mut(sid) else {
            return;
        };
        // Go queues explicit updates by track ID in request order. A batch
        // must not retry another subscriber or expire unrelated requests.
        let mut touched = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for update in &updates {
            let Some(sub) = p.data_subscription_entry(update.track_sid.clone(), now) else {
                continue;
            };
            if seen.insert(&update.track_sid) {
                touched.push(&update.track_sid);
            }
            if update.subscribe {
                sub.keep_until = None;
                sub.target_fps = update.target_fps;
                sub.desired_since = now;
            } else {
                // Room.onUpdateDataSubscriptions clears options even when there
                // was no route. keepForSubscribe holds the entry for one minute.
                sub.target_fps = None;
                sub.keep_until = Some(now + std::time::Duration::from_secs(60));
            }
        }
        // A later update in this batch can cancel an unsubscribe. Preserve
        // the live route until the final desired state is known.
        let mut requested = Vec::new();
        let mut closed = Vec::new();
        for track in touched {
            let Some(sub) = p.data_subscriptions.get_mut(track) else {
                continue;
            };
            if sub.keep_until.is_none() {
                requested.push((sid.clone(), track.clone()));
            } else {
                sub.observing_source = false;
                if sub.handle.take().is_some() {
                    closed.push(track);
                }
            }
        }
        if !closed.is_empty() {
            for track in &closed {
                self.unmark_route(sid, track);
                if let Some(publisher) = self.data_publisher(track) {
                    self.update_data_demand(&publisher, track, now);
                }
            }
            // Go sends a snapshot per close, excluding every undesired track.
            let handles = self.data_handles(sid);
            for _ in 1..closed.len() {
                self.signal(sid, SignalEvent::DataTrackSubscriberHandles(handles.clone()));
            }
            self.signal(sid, SignalEvent::DataTrackSubscriberHandles(handles));
        }
        self.reconcile_data_routes(requested, None, now);
    }

    pub(super) fn reconcile_data_subscriptions(&mut self, sid: &ParticipantSid, now: Instant) {
        let Some(p) = self.participants.get(sid) else {
            return;
        };
        let candidates = p
            .data_subscriptions
            .iter()
            .filter(|(_, sub)| sub.keep_until.is_none())
            .map(|(track, _)| (sid.clone(), track.clone()))
            .collect();
        self.reconcile_data_routes(candidates, None, now);
    }

    // Go notifies observers by track ID. The publisher is already known, so
    // these events need neither a room-wide retry nor a publisher lookup.
    pub(super) fn reconcile_published_data(
        &mut self,
        publisher: &ParticipantSid,
        tracks: &[TrackSid],
        now: Instant,
    ) {
        // Go revokes existing downtracks before Room notifies waiting
        // subscribers. Never announce a new handle alongside a revoked one.
        let mut bound = Vec::new();
        let mut waiting = Vec::new();
        for track in tracks {
            for (sid, p) in &self.participants {
                let Some(sub) = p.data_subscriptions.get(track) else { continue };
                if sub.keep_until.is_some() {
                    continue;
                }
                let routes = if sub.handle.is_some() { &mut bound } else { &mut waiting };
                routes.push((sid.clone(), track.clone()));
            }
        }
        self.reconcile_data_routes(bound, Some(publisher), now);
        self.reconcile_data_routes(waiting, Some(publisher), now);
    }

    fn reconcile_data_routes(
        &mut self,
        candidates: Vec<(ParticipantSid, TrackSid)>,
        source: Option<&ParticipantSid>,
        now: Instant,
    ) {
        for (subscriber, track) in candidates {
            // Resolve the track before considering the recorder exemption. A
            // pending subscription has no downtrack and must not consume a handle.
            let publisher = source.cloned().or_else(|| self.data_publisher(&track));
            // A grant change triggers a lookup before the next periodic pass.
            // Only a missing source can expire a desired subscription.
            if publisher.is_none()
                && let Some(p) = self.participants.get_mut(&subscriber)
                && p.data_subscriptions.get(&track).is_some_and(|sub| {
                    sub.missing_expired(p.info.permission.can_subscribe, now)
                })
            {
                p.data_subscriptions.remove(&track);
                self.send_data_handles(&subscriber);
                continue;
            }
            // Go reports the first resolved permission (including an initial denial)
            // and changes only. A missing track or a disabled subscriber has no result.
            let permission = publisher.as_ref().and_then(|sid| {
                let sp = self.participants.get(&subscriber)?;
                let pp = self.participants.get(sid)?;
                // Only automatic subscriptions exclude the publisher. Explicit
                // requests use the same permission checks as any other subscriber.
                if !sp.info.permission.can_subscribe
                    || sp.is_disconnected() || pp.is_disconnected()
                {
                    return None;
                }
                Some(sp.is_recorder() || pp.allows_subscriber(&track, &sp.info.identity))
            });
            let Some(sub) = self.participants.get_mut(&subscriber)
                .and_then(|p| p.data_subscriptions.get_mut(&track))
            else {
                continue;
            };
            let bound = sub.handle.is_some();
            let mut after_close = None;
            if let (Some(allowed), Some(publisher_sid)) = (permission, publisher.as_ref()) {
                sub.observing_source = true;
                if sub.reported_allowed != Some(allowed) {
                    if allowed {
                        sub.desired_since = now;
                    }
                    sub.reported_allowed = Some(allowed);
                    let update = SignalEvent::SubscriptionPermissionUpdate {
                        participant_sid: publisher_sid.clone(),
                        track_sid: track.clone(),
                        allowed,
                    };
                    // Go closes a revoked downtrack and sends its handle map
                    // before the queued resolver reports the new denial.
                    if bound && !allowed {
                        after_close = Some(update);
                    } else {
                        self.signal(&subscriber, update);
                    }
                }
            }
            let allowed = permission == Some(true);
            if bound == allowed {
                continue;
            }
            let Some(p) = self.participants.get_mut(&subscriber) else {
                continue;
            };
            let Some(sub) = p.data_subscriptions.get_mut(&track) else {
                continue;
            };
            if allowed {
                // Never recycle a session handle, including across resumes.
                let Some(handle) = p.next_data_handle.checked_add(1) else {
                    continue;
                };
                p.next_data_handle = handle;
                sub.handle = Some(handle);
            } else {
                // Go recordAttempt(true) clears the failure count. The first
                // failed retry after close starts a fresh lookup window.
                sub.desired_since = now;
                sub.handle = None;
                sub.observing_source = permission.is_some();
                self.unmark_route(&subscriber, &track);
            }

            if let Some(publisher) = publisher {
                self.update_data_demand(&publisher, &track, now);
                if allowed {
                    self.mark_route(&subscriber, &publisher, &track);
                }
            }
            // Go reports the current map after each successful subscribe and
            // each DataDownTrack close, even when one grant changes many tracks.
            self.send_data_handles(&subscriber);
            if let Some(update) = after_close {
                self.signal(&subscriber, update);
            }
        }
    }

    /// Go `DataTrack.wantsDataLocked` (`datatrack.go:239-241`) minus `subscriberNodeEnables`, which has
    /// no production writer in the pinned source: `NotifySubscriptionNode` is reached only from
    /// `mediatrack.go:216` for media and from tests for data, so no data track ever moves it there.
    /// No activity gate belongs here either -- the reference reports demand for a subscriber that never
    /// reached ACTIVE, because `subscribedTracks` records the binding, not the state.
    pub(super) fn data_track_wants(&self, track: &TrackSid) -> bool {
        self.participants.values().any(|p| {
            !p.is_disconnected()
                && p.data_subscriptions
                    .get(track)
                    .is_some_and(|s| s.handle.is_some())
        })
    }

    /// Go `DataTrack.reportDemandLocked` (`:295-307`): the recorded value moves first, then the frame is
    /// handed to the participant's `OpsQueue`. A repeat of the last value is a frame, not a no-op --
    /// that is what `ResendDemand` relies on.
    pub(super) fn report_data_demand(
        &mut self,
        publisher: &ParticipantSid,
        track: &TrackSid,
        has_subscribers: bool,
    ) {
        let Some(handle) = self
            .participants
            .get_mut(publisher)
            .and_then(|p| p.data_track_demand.get_mut(track))
            .map(|demand| {
                demand.reported = has_subscribers;
                demand.pub_handle
            })
        else {
            return;
        };
        self.signal(
            publisher,
            SignalEvent::DataTrackDemand {
                pub_handle: handle,
                has_subscribers,
            },
        );
    }

    /// Go `DataTrack.StartDemandUpdates` (`:205-211`): arm reporting for a handle and make the first
    /// report whatever demand currently is.
    fn start_data_demand(&mut self, publisher: &ParticipantSid, track: &TrackSid, pub_handle: u32) {
        let wants = self.data_track_wants(track);
        if let Some(p) = self.participants.get_mut(publisher) {
            p.data_track_demand.insert(
                track.clone(),
                DataDemand {
                    pub_handle,
                    reported: wants,
                    off_at: None,
                },
            );
        }
        self.report_data_demand(publisher, track, wants);
    }

    /// Go `DataTrack.updateDemandLocked` (`:243-265`), and because it is idempotent per track
    /// (`:250`, `:256`) the whole published set is re-read after any change to the binding graph rather
    /// than threaded through each caller.
    fn update_data_demand(&mut self, publisher: &ParticipantSid, track: &TrackSid, now: Instant) {
        let Some((reported, off_armed)) = self
            .participants
            .get(publisher)
            .and_then(|p| p.data_track_demand.get(track))
            .map(|demand| (demand.reported, demand.off_at.is_some()))
        else {
            return;
        };
        if self.data_track_wants(track) {
            // `:249` stops the countdown whether or not a report follows.
            if let Some(p) = self.participants.get_mut(publisher)
                && let Some(demand) = p.data_track_demand.get_mut(track)
            {
                demand.off_at = None;
            }
            if !reported {
                self.report_data_demand(publisher, track, true);
            }
            return;
        }
        // `:256` -- only a track that is *currently believed watched* and not already counting down
        // gets a pause delay, so a run of unbinds cannot stretch it.
        if !reported || off_armed {
            return;
        }
        let pause = self.policy.dynacast_pause_delay;
        if pause.is_zero() {
            self.report_data_demand(publisher, track, false);
        } else if let Some(p) = self.participants.get_mut(publisher)
            && let Some(demand) = p.data_track_demand.get_mut(track)
        {
            demand.off_at = Some(now + pause);
        }
    }

    pub(super) fn refresh_data_demand(&mut self, now: Instant) {
        let published: Vec<_> = self
            .participants
            .iter()
            .flat_map(|(publisher, p)| {
                p.data_track_demand
                    .keys()
                    .map(|track| (publisher.clone(), track.clone()))
                    .collect::<Vec<_>>()
            })
            .collect();
        for (publisher, track) in published {
            self.update_data_demand(&publisher, &track, now);
        }
    }

    /// Go `UpDataTrackManager.ResendDataTrackDemand` (`updatatrackmanager.go:181-186`), run from both
    /// connection-open seams (`participant_signal.go:257`, `:270`): every published track repeats its
    /// last report, which the window where the signal was down may have dropped.
    pub(super) fn resend_data_demand(&mut self, publisher: &ParticipantSid) {
        let last: Vec<_> = self
            .participants
            .get(publisher)
            .map(|p| {
                p.data_track_demand
                    .iter()
                    .map(|(track, demand)| (track.clone(), demand.reported))
                    .collect()
            })
            .unwrap_or_default();
        for (track, reported) in last {
            self.report_data_demand(publisher, &track, reported);
        }
    }

    fn data_handles(&self, sid: &ParticipantSid) -> BTreeMap<u32, DataTrackHandleInfo> {
        let mut handles = BTreeMap::new();
        if let Some(p) = self.participants.get(sid) {
            for (track, sub) in &p.data_subscriptions {
                let Some(handle) = sub.handle else { continue };
                // mark_route installs the publisher before the first handle
                // snapshot. Avoid scanning every room publication per handle.
                if let Some(publisher) = p.subscribed_routes.get(track)
                    .and_then(|sid| self.participants.get(sid))
                {
                    handles.insert(
                        handle as u32,
                        DataTrackHandleInfo {
                            publisher_identity: publisher.info.identity.clone(),
                            publisher_sid: publisher.info.sid.clone(),
                            track_sid: track.clone(),
                        },
                    );
                }
            }
        }
        handles
    }

    pub(super) fn send_data_handles(&mut self, sid: &ParticipantSid) {
        self.signal(sid, SignalEvent::DataTrackSubscriberHandles(self.data_handles(sid)));
    }

    pub(super) fn data_track_received(&mut self, sid: &ParticipantSid, payload: &[u8]) {
        let Some(packet) = DataTrackPacket::parse(payload) else {
            return;
        };
        let handle = u16::from_be_bytes([packet.header[2], packet.header[3]]) as u32;
        let Some(publisher) = self
            .participants
            .get(sid)
            .filter(|p| !p.is_disconnected() && p.info.permission.can_publish_data)
        else {
            return;
        };
        let Some(track) = publisher
            .info
            .data_tracks
            .iter()
            .find(|t| t.pub_handle == handle)
            .map(|t| t.sid.clone())
        else {
            return;
        };
        // Go DataTrack.HandlePacket accounts the original wire size once,
        // after handle lookup and before any subscriber-specific rewrites.
        self.data_bytes_in = self.data_bytes_in.wrapping_add(payload.len() as u64);
        self.data_packets_in = self.data_packets_in.wrapping_add(1);
        let recipients: Vec<_> = self
            .participants
            .iter()
            .filter(|(_, p)| {
                // A fast-start binding can precede ACTIVE. DataDownTrack sends
                // as soon as bound and lets the transport check channel readiness.
                !p.is_disconnected()
                    && p.info.permission.can_subscribe
                    // Membership of a Go DataTrack's subscribedTracks is what gates
                    // forwarding, and an exempt subscriber is never revoked from it.
                    && (p.is_recorder()
                        || publisher.allows_subscriber(&track, &p.info.identity))
            })
            .filter_map(|(subscriber, p)| {
                p.data_subscriptions
                    .get(&track)
                    .and_then(|s| s.handle)
                    .map(|handle| (subscriber.clone(), handle))
            })
            .collect();
        for (to, handle) in recipients {
            self.media(MediaCommand::SendDataTrack {
                to,
                payload: packet.forward(handle),
            });
        }
    }
}

/// Parse once before fan-out. Go DataDownTrack rewrites the handle and marshals
/// a fresh header, so reserved bits and publisher padding never reach subscribers.
struct DataTrackPacket<'a> {
    header: &'a [u8],
    extensions: Option<&'a [u8]>,
    body: &'a [u8],
}

impl<'a> DataTrackPacket<'a> {
    fn parse(packet: &'a [u8]) -> Option<Self> {
        let header = packet.get(..12)?;
        if header[0] & 4 == 0 {
            return Some(Self { header, extensions: None, body: &packet[12..] });
        }
        let words = u16::from_be_bytes(packet.get(12..14)?.try_into().ok()?) as usize + 1;
        let end = 12 + words * 4;
        let block = packet.get(14..end)?;
        let mut seen = [false; 256];
        let mut at = 0;
        while at < block.len() {
            let id = block[at] as usize;
            if id == 0 {
                break;
            }
            if seen[id] {
                return None;
            }
            seen[id] = true;
            at += 2 + *block.get(at + 1)? as usize;
        }
        Some(Self {
            header,
            extensions: Some(block.get(..at)?),
            body: &packet[end..],
        })
    }

    fn forward(&self, handle: u16) -> Vec<u8> {
        let words = self.extensions.map_or(0, |ext| (2 + ext.len()).div_ceil(4));
        let mut out = Vec::with_capacity(12 + words * 4 + self.body.len());
        out.extend_from_slice(&[self.header[0] & 0xfc, 0]);
        out.extend_from_slice(&handle.to_be_bytes());
        out.extend_from_slice(&self.header[4..]);
        if let Some(ext) = self.extensions {
            out.extend_from_slice(&((words - 1) as u16).to_be_bytes());
            out.extend_from_slice(ext);
            out.resize(12 + words * 4, 0);
        }
        out.extend_from_slice(self.body);
        out
    }
}
