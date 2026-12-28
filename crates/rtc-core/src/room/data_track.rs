//! Data-track lifecycle and raw-channel routing, matching pinned participant_data_track.go.
use std::collections::BTreeMap;
use std::time::Instant;

use super::participant::{DataDemand, DataSubscription};
use super::*;
use crate::session::{DataTrackSubscriptionUpdate, PublishDataTrack, RequestOutcome};

fn valid_data_track_handle(handle: u32) -> bool {
    handle > 0 && handle <= u16::MAX as u32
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
        self.signal(sid, SignalEvent::DataTrackPublished(info.clone()));
        // Upstream calls `StartDemandUpdates()` (`participant_data_track.go:170`) between the field-27
        // answer and the publisher marking, and that method reports unconditionally
        // (`datatrack.go:205-211`), so the first frame a publisher sees for a fresh handle says
        // "no subscribers" even though nobody has been able to subscribe yet.
        self.start_data_demand(sid, &info.sid, info.pub_handle);
        self.broadcast_participant(sid, false, true, now);
        // Upstream `participant_data_track.go:157-171` marks only after `AddPublishedDataTrack` has
        // run the room broadcast, so that broadcast snapshots a participant that is not yet flagged:
        // the row is deferred (`shouldSend` needs `pi.IsPublisher`, `room.go:2526`) and the bump the
        // marking arms is spent by the *next* read, which is why a lone publish reaches the batch
        // cache holding the previous version and `is_publisher=false`.
        if let Some(p) = self.participants.get_mut(sid) {
            p.info.is_publisher = true;
            p.mark_dirty();
        }
        self.mark_room_dirty(false, now);
        let subscribers: Vec<_> = self
            .participants
            .iter()
            .filter(|(other, p)| {
                *other != sid
                    && p.is_active()
                    && p.auto_subscribe_data_track
                    && !p.data_subscriptions.contains_key(&info.sid)
            })
            .map(|(other, _)| other.clone())
            .collect();
        for subscriber in subscribers {
            self.update_data_subscriptions(
                &subscriber,
                vec![DataTrackSubscriptionUpdate {
                    track_sid: info.sid.clone(),
                    subscribe: true,
                    target_fps: None,
                }],
                now,
            );
        }
        self.reconcile_data_subscriptions(now);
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
            if request {
                p.mark_dirty();
            }
        }
        if request {
            self.signal(sid, SignalEvent::DataTrackUnpublished(info.clone()));
        }
        let affected: Vec<_> = self
            .participants
            .iter_mut()
            .filter_map(|(subscriber, p)| {
                let sub = p.data_subscriptions.get(&info.sid)?;
                if sub.keep_until.is_some() {
                    return None;
                }
                p.data_subscriptions.remove(&info.sid);
                Some(subscriber.clone())
            })
            .collect();
        for subscriber in affected {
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
            TrackClose::Closing => self.remember_participant_change(sid),
            TrackClose::Evicted => {}
        }
        self.mark_room_dirty(false, now);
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
        let existing = self
            .participants
            .get(sid)
            .map(|p| {
                p.data_subscriptions
                    .keys()
                    .cloned()
                    .collect::<std::collections::HashSet<_>>()
            })
            .unwrap_or_default();
        let tracks: Vec<_> = self
            .participants
            .iter()
            .filter(|(publisher, _)| *publisher != sid)
            .flat_map(|(_, p)| p.info.data_tracks.iter().map(|t| t.sid.clone()))
            .filter(|track| !existing.contains(track))
            .collect();
        self.update_data_subscriptions(
            sid,
            tracks
                .into_iter()
                .map(|track_sid| DataTrackSubscriptionUpdate {
                    track_sid,
                    subscribe: true,
                    target_fps: None,
                })
                .collect(),
            now,
        );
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
        let mut removed = false;
        for update in updates {
            if !p.data_subscriptions.contains_key(&update.track_sid)
                && !p.can_create_subscription(&update.track_sid)
            {
                continue;
            }
            let sub = p.data_subscriptions.entry(update.track_sid).or_insert(DataSubscription {
                desired_since: now,
                keep_until: None,
                reported_allowed: None,
                handle: None,
                target_fps: None,
            });
            if update.subscribe {
                sub.keep_until = None;
                sub.target_fps = update.target_fps;
                sub.desired_since = now;
            } else {
                // Room.onUpdateDataSubscriptions clears options even when there
                // was no route. keepForSubscribe holds the entry for one minute.
                removed |= sub.handle.take().is_some();
                sub.target_fps = None;
                sub.keep_until = Some(now + std::time::Duration::from_secs(60));
            }
        }
        self.reconcile_data_subscriptions(now);
        if removed {
            self.send_data_handles(sid);
        }
    }

    pub(super) fn reconcile_data_subscriptions(&mut self, now: Instant) {
        let candidates: Vec<_> = self
            .participants
            .iter()
            .flat_map(|(subscriber, p)| {
                p.data_subscriptions
                    .iter()
                    .filter(|(_, sub)| sub.keep_until.is_none())
                    .map(|(track, _)| (subscriber.clone(), track.clone()))
                    .collect::<Vec<_>>()
            })
            .collect();
        let mut changed = Vec::new();
        for (subscriber, track) in candidates {
            // Resolve the track before considering the recorder exemption. A
            // pending subscription has no downtrack and must not consume a handle.
            let publisher = self.data_publisher(&track);
            // Go reports the first resolved permission (including an initial denial)
            // and changes only. A missing track or a disabled subscriber has no result.
            let permission = publisher.as_ref().and_then(|sid| {
                let sp = self.participants.get(&subscriber)?;
                let pp = self.participants.get(sid)?;
                if sid == &subscriber || !sp.info.permission.can_subscribe
                    || sp.is_disconnected() || pp.is_disconnected()
                {
                    return None;
                }
                Some(sp.is_recorder() || pp.allows_subscriber(&track, &subscriber, &sp.info.identity))
            });
            if let (Some(allowed), Some(publisher_sid)) = (permission, publisher.as_ref())
                && let Some(sub) = self.participants.get_mut(&subscriber)
                    .and_then(|p| p.data_subscriptions.get_mut(&track))
                && sub.reported_allowed != Some(allowed)
            {
                if allowed {
                    sub.desired_since = now;
                }
                sub.reported_allowed = Some(allowed);
                self.signal(
                    &subscriber,
                    SignalEvent::SubscriptionPermissionUpdate {
                        participant_sid: publisher_sid.clone(),
                        track_sid: track.clone(),
                        allowed,
                    },
                );
            }
            let allowed = permission == Some(true);
            // `subscribeDataTrack` ends with the same `markSubscribedTo` the media path does
            // (`subscriptionmanager.go:1290`), so a data handle that is a subscriber's first route
            // to this publisher fires the room's subscribe-time quality probe too. Read the state
            // before the handle exists.
            let first_to_publisher = publisher
                .as_ref()
                .is_some_and(|publisher| !self.subscribes_to_participant(&subscriber, publisher));
            let mut probe = None;
            if let Some(p) = self.participants.get_mut(&subscriber) {
                let bound = p
                    .data_subscriptions
                    .get(&track)
                    .and_then(|s| s.handle)
                    .is_some();
                if allowed && !bound {
                    // Handles are unique for the entire session, including resumes.
                    // Exhaustion leaves the subscription unbound and existing routes intact.
                    let Some(handle) = p.next_data_handle.checked_add(1) else {
                        continue;
                    };
                    p.next_data_handle = handle;
                    if let Some(s) = p.data_subscriptions.get_mut(&track) {
                        s.handle = Some(handle);
                    }
                    if first_to_publisher {
                        probe = publisher;
                    }
                    changed.push(subscriber.clone());
                } else if !allowed && bound {
                    if let Some(s) = p.data_subscriptions.get_mut(&track) {
                        s.handle = None;
                    }
                    changed.push(subscriber.clone());
                }
            }
            if let Some(publisher) = probe {
                self.subscribe_probe(&subscriber, &publisher);
            }
        }
        changed.sort();
        changed.dedup();
        // Go reports demand from inside `AddSubscriber`/`RemoveSubscriber`
        // (`subscriptionmanager.go:1259`, `:1278`, `:1284`, `:1304`), which run before the subscriber's
        // handle frame goes out (`notifyDataTrackSubscriberHandles`, `:176`) -- measured on the
        // reference as the demand frame leading the handle frame by a fraction of a millisecond.
        self.refresh_data_demand(now);
        for subscriber in changed {
            self.send_data_handles(&subscriber);
        }
    }

    /// Go `DataTrack.wantsDataLocked` (`datatrack.go:239-241`) minus `subscriberNodeEnables`, which has
    /// no production writer in the pinned source: `NotifySubscriptionNode` is reached only from
    /// `mediatrack.go:216` for media and from tests for data, so no data track ever moves it there.
    /// No activity gate belongs here either -- the reference reports demand for a subscriber that never
    /// reached ACTIVE, because `subscribedTracks` records the binding, not the state.
    pub(super) fn data_track_wants(&self, publisher: &ParticipantSid, track: &TrackSid) -> bool {
        self.participants.iter().any(|(subscriber, p)| {
            subscriber != publisher
                && !p.is_disconnected()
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
        let wants = self.data_track_wants(publisher, track);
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
        if self.data_track_wants(publisher, track) {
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

    pub(super) fn send_data_handles(&mut self, sid: &ParticipantSid) {
        let mut handles = BTreeMap::new();
        if let Some(p) = self.participants.get(sid) {
            for (track, sub) in &p.data_subscriptions {
                let Some(handle) = sub.handle else { continue };
                if let Some((_, publisher)) = self
                    .participants
                    .iter()
                    .find(|(_, pp)| pp.info.data_tracks.iter().any(|t| &t.sid == track))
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
        self.signal(sid, SignalEvent::DataTrackSubscriberHandles(handles));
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
        let recipients: Vec<_> = self
            .participants
            .iter()
            .filter(|(subscriber, p)| {
                *subscriber != sid
                    && p.is_active()
                    && p.info.permission.can_subscribe
                    // Membership of a Go DataTrack's subscribedTracks is what gates
                    // forwarding, and an exempt subscriber is never revoked from it.
                    && (p.is_recorder()
                        || publisher.allows_subscriber(&track, subscriber, &p.info.identity))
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
