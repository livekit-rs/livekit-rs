//! Subscriptions, subscription permissions and track settings (signaling.md §5).

use std::time::Instant;

use super::*;
use crate::media_api::{DownTrackSpec, MediaCommand};
use crate::session::SubscriptionError;

use crate::events::{SubscriptionChange, SubscriptionEvent};

impl participant::Participant {
    /// Settings share the subscription budget. A grant triggers Go ReconcileAll
    /// between periodic passes, but must resolve desired data tracks before
    /// deciding whether their missing-source deadline applies.
    fn cleanup_subscription_entries(
        &mut self,
        now: Instant,
        expire_missing: impl Fn(&participant::DataSubscription, bool) -> bool,
    ) -> usize {
        let before = self.data_subscriptions.len();
        let can_subscribe = self.info.permission.can_subscribe;
        self.data_subscriptions.retain(|_, sub| match sub.keep_until {
            Some(until) => now < until,
            None => !expire_missing(sub, can_subscribe),
        });
        self.subscriptions.retain(|track, sub| {
            if sub.desired || sub.closing || sub.requested
                || sub.keep_until.is_some_and(|until| now < until)
            {
                return true;
            }
            self.track_settings.remove(track);
            false
        });
        before - self.data_subscriptions.len()
    }
}

impl Effect {
    pub(super) fn subscription(
        room: &RoomInfo,
        subscriber: &ParticipantSid,
        track_sid: &TrackSid,
        change: SubscriptionChange,
    ) -> Self {
        Self::Subscription(SubscriptionEvent {
            room_sid: room.sid.clone(),
            room_name: room.name.clone(),
            subscriber: subscriber.clone(),
            track_sid: track_sid.clone(),
            change,
        })
    }
}

impl participant::Subscription {
    pub(super) fn record_failure(
        &mut self,
        counters: &mut LifecycleCounters,
        reason: &'static str,
        user: bool,
    ) -> bool {
        if self.outcome_recorded {
            return false;
        }
        self.outcome_recorded = true;
        self.event_reported = true;
        self.retry_after_user_error = user;
        *counters
            .subscribe_failures
            .entry((reason, user))
            .or_default() += 1;
        true
    }

    pub(super) fn resume_attempt(&mut self, counters: &mut LifecycleCounters, now: Instant) -> bool {
        if std::mem::take(&mut self.retry_after_user_error) {
            self.subscribe_at = Some(now);
            self.outcome_recorded = false;
            counters.track_subscribe_attempts += 1;
            return true;
        }
        false
    }
}

impl Room {
    fn record_subscription_wait(
        &mut self,
        sid: &ParticipantSid,
        track: &TrackSid,
        now: Instant,
        reason: &'static str,
    ) {
        if let Some(p) = self.participants.get_mut(sid)
            && let Some(sub) = p.subscriptions.get_mut(track)
            && sub.desired_since.is_some_and(|start| {
                now.saturating_duration_since(start) > error_supervision::SUBSCRIPTION_WAIT
            })
        {
            if sub.record_failure(&mut self.lifecycle, reason, true) {
                self.effects.push(Effect::subscription(
                    &self.info, sid, track, SubscriptionChange::Failed(reason),
                ));
            }
        }
    }

    /// Subscribe to all tracks of others (auto-subscribe at join/ACTIVE).
    pub(super) fn subscribe_to_existing(&mut self, sid: &ParticipantSid, now: Instant) {
        let wants = self
            .participants
            .get(sid)
            .is_some_and(|p| p.auto_subscribe);
        if wants {
            let tracks: Vec<TrackSid> = self
                .track_owner
                .iter()
                .filter(|(_, owner)| *owner != sid)
                .map(|(t, _)| t.clone())
                .collect();
            for track in tracks {
                self.subscribe(sid, &track, now);
            }
        }
        self.subscribe_existing_data_tracks(sid, now);
    }

    fn media_publisher(&self, track: &TrackSid) -> Option<&ParticipantSid> {
        self.track_owner.get(track).filter(|owner| {
            self.participants
                .get(*owner)
                .is_some_and(|p| p.published(track).is_some())
        })
    }

    fn media_permission(
        &self,
        publisher: &ParticipantSid,
        track: &TrackSid,
        subscriber: &ParticipantSid,
        identity: &Identity,
    ) -> bool {
        self.is_exempt_from_track_permissions(subscriber)
            || self
                .participants
                .get(publisher)
                .is_some_and(|p| p.allows_subscriber(track, identity))
    }

    /// Interactive requests retain intent for retries. One-shot signalling must
    /// pass all synchronous admission checks before mutating even a cached entry.
    pub(super) fn subscribe(&mut self, sid: &ParticipantSid, track_sid: &TrackSid, now: Instant) {
        let Some(subscriber) = self.participants.get(sid) else {
            return;
        };
        let synchronous = subscriber.capabilities.one_shot;
        if synchronous {
            let Some(owner) = self.media_publisher(track_sid) else {
                return;
            };
            if !subscriber.info.permission.can_subscribe
                || !self.media_permission(owner, track_sid, sid, &subscriber.info.identity)
                || !self.within_subscription_limits(sid, track_sid)
            {
                return;
            }
        }
        if let Some(p) = self.participants.get_mut(sid) {
            if !p.subscriptions.contains_key(track_sid) && !p.can_create_subscription(track_sid) {
                return;
            }
            // Go setDesired(true) resets the start even for repeated explicit requests.
            let entry = p.subscriptions.entry(track_sid.clone()).or_default();
            if !entry.desired {
                entry.attempt_reported = false;
                // Go eventSent belongs to the retained subscription, not each
                // intent. Only cleanup and a fresh entry reset it.
            }
            if synchronous {
                // subscribeSynchronous records permission without an initial signal.
                entry.reported_allowed = Some(true);
            }
            entry.desired = true;
            entry.keep_until = None;
            entry.subscribe_at = Some(now);
            if !entry.requested || (!entry.prepared && !entry.bound) {
                entry.desired_since = Some(now);
            }
            // A repeated SubscribeToTrack renews a pending bind without
            // allocating another downtrack or recording another attempt.
            if !entry.bound
                && let Some(watch) = self
                    .subscription_monitors
                    .get_mut(&(sid.clone(), track_sid.clone()))
            {
                watch.started = now;
                watch.notified_at = None;
            }
        }
        self.try_subscription(sid, track_sid, now, synchronous);
    }

    /// Go `Room.IsParticipantExemptFromTrackPermissionsRestrictions`
    /// (`pkg/rtc/room.go:2207-2211`): egress/recorder participants are not gated by the
    /// publisher's subscription permission list. An unknown participant is not exempt.
    pub(super) fn is_exempt_from_track_permissions(&self, sid: &ParticipantSid) -> bool {
        self.participants.get(sid).is_some_and(|p| p.is_recorder())
    }

    pub(super) fn resolve_subscription(
        &mut self,
        sid: &ParticipantSid,
        track_sid: &TrackSid,
        now: Instant,
    ) {
        // Go uses the normal asynchronous path for retries, even when the
        // initial request went through subscribeSynchronous.
        self.try_subscription(sid, track_sid, now, false);
    }

    fn try_subscription(
        &mut self,
        sid: &ParticipantSid,
        track_sid: &TrackSid,
        now: Instant,
        synchronous: bool,
    ) {
        // Let pending removals flush blank frames before negotiating another
        // downtrack. Like Go, bound the wait by the new request's age.
        if let Some(p) = self.participants.get_mut(sid) {
            p.deferred_subscriptions.remove(track_sid);
            if !synchronous
                && !p.pending_unsubscribes.is_empty()
                && let Some(sub) = p.subscriptions.get(track_sid)
                && sub.desired && !sub.requested && !sub.closing
                && let Some(start) = sub.desired_since
                && now < start + Duration::from_secs(1)
            {
                let retry = (now + Duration::from_millis(200)).min(start + Duration::from_secs(1));
                p.deferred_subscriptions.insert(track_sid.clone(), retry);
                self.next_subscription_retry =
                    Some(self.next_subscription_retry.map_or(retry, |at| at.min(retry)));
                return;
            }
        }
        let mut sync_retry_start = None;
        if let Some(sub) = self
            .participants
            .get_mut(sid)
            .and_then(|p| p.subscriptions.get_mut(track_sid))
            && sub.desired
            && !sub.closing
            && !sub.requested
            && !sub.attempt_reported
        {
            if !synchronous {
                // subscribeSynchronous bypasses recordAttempt. A successful first
                // worker retry keeps setDesired's bind clock. If it fails, the
                // next retry uses the worker's first lookup time instead.
                if sub.synchronous_setup
                    && !sub.outcome_recorded
                    && sub.reported_allowed == Some(true)
                {
                    sync_retry_start = sub.desired_since;
                }
                // Go restarts both clocks when reconciliation admits a new
                // attempt after an outcome, excluding the old teardown wait.
                if sub.outcome_recorded {
                    sub.desired_since = Some(now);
                }
                self.lifecycle.track_subscribe_attempts += 1;
                self.effects.push(Effect::subscription(
                    &self.info, sid, track_sid, SubscriptionChange::Requested,
                ));
            }
            sub.subscribe_at = Some(sub.desired_since.unwrap_or(now));
            // Go recordAttempt(false) starts the resolver timeout at the
            // first lookup, after pending removals. Keep subscribe_at for
            // latency and never extend this window on automatic retries.
            if !synchronous {
                sub.desired_since = Some(now);
            }
            sub.attempt_reported = !synchronous;
            sub.outcome_recorded = false;
            sub.retry_after_user_error = false;
        }
        let (subscriber_identity, can_subscribe, already, desired_since) =
            match self.participants.get_mut(sid) {
                Some(p) => {
                    let Some(entry) = p.subscriptions.get_mut(track_sid) else {
                        return;
                    };
                    entry.waiting_for_capacity = false;
                    if !entry.desired || entry.closing {
                        return;
                    }
                    (
                        p.info.identity.clone(),
                        p.info.permission.can_subscribe,
                        entry.requested,
                        entry.desired_since,
                    )
                }
                None => return,
            };
        if already {
            return;
        }
        if !can_subscribe {
            self.record_subscription_wait(
                sid,
                track_sid,
                now,
                "participant is not given permission to subscribe to tracks",
            );
            return;
        }
        let publisher = self.media_publisher(track_sid).cloned();
        let Some(publisher) = publisher else {
            self.missing_subscription_source(sid, track_sid, desired_since, now);
            return;
        };
        // Even a capacity-limited subscription observes removal of the source.
        let has_capacity = self.within_subscription_limits(sid, track_sid);
        if !synchronous
            && let Some(p) = self.participants.get_mut(sid)
            && let Some(sub) = p.subscriptions.get_mut(track_sid)
        {
            sub.observing_source = true;
            sub.waiting_for_capacity = !has_capacity;
        }

        // Go retries capacity failures silently, before reporting publisher permission.
        if !has_capacity {
            self.record_subscription_wait(
                sid,
                track_sid,
                now,
                "participant has exceeded its subscription limit",
            );
            return;
        }

        // Go `IsParticipantExemptFromTrackPermissionsRestrictions` (room.go:2207-2211) is
        // OR-ed into `res.HasPermission` by both resolvers (room.go:734, :758): an
        // egress/recorder subscriber bypasses the publisher's list because auto-egress has
        // no way to know it. Capacity and `can_subscribe` still apply.
        let allowed = self.media_permission(&publisher, track_sid, sid, &subscriber_identity);
        self.report_permission(sid, &publisher, track_sid, allowed, now);
        if !allowed {
            self.record_subscription_wait(
                sid,
                track_sid,
                now,
                "participant is not allowed to subscribe to this track",
            );
            return;
        }

        // The subscriber must know the publisher's latest info first.
        let publisher_info = match self.participants.get_mut(&publisher) {
            Some(pp) => pp.snapshot(),
            None => return,
        };
        let seen = self
            .participants
            .get_mut(sid)
            .and_then(|p| p.update_cache.get(&publisher).map(|seen| seen.version));
        if seen.is_none_or(|v| v < publisher_info.version) {
            self.send_participant_updates(sid, vec![publisher_info.clone()], now);
        }

        let Some(track) = publisher_info
            .tracks
            .iter()
            .find(|t| &t.sid == track_sid)
            .cloned()
        else {
            return;
        };
        let spec = {
            let p = self.participants.get(sid).expect("checked");
            let settings = p.track_settings.get(track_sid).cloned().unwrap_or_else(|| {
                if p.adaptive_stream && track.kind == TrackKind::Video {
                    TrackSettings {
                        quality: VideoQuality::Low,
                        ..Default::default()
                    }
                } else {
                    TrackSettings::default()
                }
            });
            DownTrackSpec {
                strip_packet_trailer: !track.packet_trailer_features.is_empty()
                    && !p.client.packet_trailer,
                subscriber: sid.clone(),
                publisher: publisher.clone(),
                track_sid: track_sid.clone(),
                stream_id: self.stream_id_for(p, &publisher, &track),
                settings,
                adaptive_stream: p.adaptive_stream,
            }
        };
        let Some(sub) = self.participants.get_mut(sid)
            .and_then(|p| p.subscriptions.get_mut(track_sid))
        else {
            return;
        };
        // Reserve before media setup, even when it fails. Only a new
        // downtrack emits SubscriptionPrepared and records the sample.
        sub.pace_delays = if track.kind == TrackKind::Video && !synchronous {
            self.subscribe_pacer.as_ref().map(|pacer| pacer.take(now))
        } else {
            None
        };
        sub.synchronous_setup = synchronous;
        sub.requested = true;
        let started = *sub.desired_since.get_or_insert(now);
        self.subscription_monitors
            .entry((sid.clone(), track_sid.clone()))
            .or_insert(error_supervision::SubscriptionMonitor {
                started: sync_retry_start.unwrap_or(started),
                failed: None,
                notified_at: None,
            });
        self.media(MediaCommand::Subscribe(spec));
    }

    /// A subscribe request can schedule a retry between room ticks.
    pub fn subscription_retry_deadline(&self) -> Option<Instant> {
        self.next_subscription_retry
    }

    pub(super) fn cleanup_on_subscription_grant(&mut self, sid: &ParticipantSid, now: Instant) {
        let Some(p) = self.participants.get_mut(sid) else { return };
        if p.is_disconnected() {
            return;
        }
        // reconcile_data_subscriptions checks for a publisher after the grant.
        let removed = p.cleanup_subscription_entries(now, |_, _| false);
        for _ in 0..removed {
            self.send_data_handles(sid);
        }
    }

    /// Fixed subscriptionmanager.reconcileWorker: retry the current resolver cause,
    /// and only abandon missing tracks after strictly more than one minute.
    pub(super) fn reconcile_missing_subscriptions(&mut self, now: Instant) {
        let mut retry = Vec::new();
        let mut expired_data = Vec::new();
        // Rebuild the minimum from outstanding and newly rescheduled requests.
        self.next_subscription_retry = None;
        for (sid, participant) in &mut self.participants {
            if now < participant.next_subscription_reconcile {
                if !participant.is_disconnected() && !participant.deferred_subscriptions.is_empty() {
                    for (track, due) in &participant.deferred_subscriptions {
                        if now >= *due {
                            retry.push((sid.clone(), track.clone()));
                        } else {
                            self.next_subscription_retry =
                                Some(self.next_subscription_retry.map_or(*due, |at| at.min(*due)));
                        }
                    }
                }
                continue;
            }
            participant.deferred_subscriptions.clear();
            let elapsed = now.saturating_duration_since(participant.next_subscription_reconcile);
            participant.next_subscription_reconcile +=
                Duration::from_secs((elapsed.as_secs() / 3 + 1) * 3);
            if participant.info.state == ParticipantState::Disconnected {
                continue;
            }
            let removed = participant.cleanup_subscription_entries(now, |sub, can_subscribe| {
                sub.missing_expired(can_subscribe, now)
            });
            if removed > 0 {
                expired_data.push((sid.clone(), removed));
            }
            // One-shot admission rejects missing tracks before storing intent.
            // Once admitted, Go's periodic worker retries receiver setup too.
            for (track, sub) in &participant.subscriptions {
                if !sub.requested && sub.desired_since.is_some() {
                    retry.push((sid.clone(), track.clone()));
                }
            }
        }
        // Go emits a handle snapshot for every cleaned-up subscription.
        // Expired entries have no live handle, so the snapshots are identical.
        for (sid, removed) in expired_data {
            for _ in 0..removed {
                self.send_data_handles(&sid);
            }
        }
        for (sid, track) in retry {
            // Resolver preserves source order: CanSubscribe before track existence,
            // track existence before publisher permission and subscription limits.
            self.resolve_subscription(&sid, &track, now);
        }
    }

    pub(super) fn disable_blank_video(&self, sid: &ParticipantSid) -> bool {
        self.participants.get(sid).is_some_and(|p| {
            p.info.kind == ParticipantKind::Egress && p.capabilities.video_publication_requires_rtp
        })
    }

    pub(super) fn unsubscribe(&mut self, sid: &ParticipantSid, track_sid: &TrackSid, now: Instant) {
        self.subscription_monitors
            .remove(&(sid.clone(), track_sid.clone()));
        let (was_requested, one_shot, changed) = match self.participants.get_mut(sid) {
            Some(p) => {
                let Some(sub) = p.subscriptions.get_mut(track_sid) else {
                    return;
                };
                // Go UnsubscribeFromTrack clears desired before isCanceled.
                // Only unsubscribeSynchronous counts the still-pending intent.
                if p.capabilities.one_shot && sub.desired && !sub.event_reported {
                    self.lifecycle.track_subscribe_cancels += 1;
                }
                if sub.bound && let Some(&kind) = self.track_kinds.get(track_sid) {
                    self.effects.push(Effect::subscription(
                        &self.info, sid, track_sid, SubscriptionChange::Unsubscribed(kind),
                    ));
                }
                let requested = sub.requested;
                let changed = sub.desired;
                sub.desired = false;
                sub.desired_since = None;
                sub.requested = false;
                sub.bound = false;
                sub.prepared = false;
                sub.closing |= requested;
                p.deferred_subscriptions.remove(track_sid);
                if requested && !p.capabilities.one_shot {
                    p.pending_unsubscribes.insert(track_sid.clone());
                }
                (requested, p.capabilities.one_shot, changed)
            }
            None => return,
        };
        if !one_shot && !changed {
            return;
        }
        if was_requested {
            self.media(MediaCommand::Unsubscribe {
                disable_blank_video: self.disable_blank_video(sid),
                subscriber: sid.clone(),
                track_sid: track_sid.clone(),
            });
        }
        // Fixed unsubscribeSynchronous removes the whole entry immediately.
        if one_shot {
            self.unmark_route(sid, track_sid);
            if let Some(p) = self.participants.get_mut(sid) {
                p.subscriptions.remove(track_sid);
                p.track_settings.remove(track_sid);
            }
        } else {
            self.cleanup_subscription(sid, track_sid, now);
        }
    }

    fn cleanup_subscription(&mut self, sid: &ParticipantSid, track_sid: &TrackSid, now: Instant) {
        if let Some(p) = self.participants.get_mut(sid) {
            let cleanup = p.subscriptions.get(track_sid).is_some_and(|sub| {
                !sub.desired
                    && !sub.requested
                    && !sub.closing
                    && sub.keep_until.is_none_or(|until| now >= until)
            });
            if cleanup {
                p.subscriptions.remove(track_sid);
                p.track_settings.remove(track_sid);
            }
        }
    }

    pub(super) fn subscription_removed(
        &mut self,
        sid: &ParticipantSid,
        track_sid: &TrackSid,
        now: Instant,
    ) {
        let Some(p) = self.participants.get_mut(sid) else {
            return;
        };
        p.pending_unsubscribes.remove(track_sid);
        let Some(sub) = p.subscriptions.get_mut(track_sid).filter(|sub| sub.closing) else {
            return;
        };
        // Go addSubscriber deletes the entry in the synchronous OnClose
        // callback. A one-shot peer may instead have an asynchronous downtrack
        // after a receiver retry, in which case the periodic worker owns it.
        let kind = sub.retired_kind.take().or_else(|| self.track_kinds.get(track_sid).copied());
        let synchronous = sub.synchronous_setup;
        let desired = sub.desired;
        let one_shot = p.capabilities.one_shot;
        sub.closing = false;
        if synchronous {
            p.subscriptions.remove(track_sid);
            p.track_settings.remove(track_sid);
        }
        self.unmark_route(sid, track_sid);
        if !synchronous {
            if !desired {
                self.cleanup_subscription(sid, track_sid, now);
            } else if !one_shot {
                self.resolve_subscription(sid, track_sid, now);
            }
        }
        if let Some(kind) = kind {
            self.retry_capacity_waiters(sid, kind, now);
        }
    }

    /// First resolution always reports; afterwards only changes (§5).
    fn report_permission(
        &mut self,
        sid: &ParticipantSid,
        publisher: &ParticipantSid,
        track_sid: &TrackSid,
        allowed: bool,
        now: Instant,
    ) {
        let changed = match self.participants.get_mut(sid) {
            Some(p) => {
                let Some(sub) = p.subscriptions.get_mut(track_sid) else {
                    return;
                };
                let changed = sub.reported_allowed != Some(allowed);
                // Go setHasPermission starts a fresh lookup window on a grant.
                // Unchanged permission on subsequent retries must not extend it.
                if changed && allowed {
                    sub.subscribe_at = Some(now);
                    sub.desired_since = Some(now);
                }
                sub.reported_allowed = Some(allowed);
                changed
            }
            None => false,
        };
        if changed {
            self.signal(
                sid,
                SignalEvent::SubscriptionPermissionUpdate {
                    participant_sid: publisher.clone(),
                    track_sid: track_sid.clone(),
                    allowed,
                },
            );
        }
    }

    fn subscription_limit(&self, kind: TrackKind) -> Option<u32> {
        match kind {
            TrackKind::Video => self.policy.subscription_limit_video,
            TrackKind::Audio => self.policy.subscription_limit_audio,
            _ => None,
        }
        .filter(|&limit| limit > 0)
    }

    fn within_subscription_limits(&self, sid: &ParticipantSid, track_sid: &TrackSid) -> bool {
        let Some(&kind) = self.track_kinds.get(track_sid) else {
            return true;
        };
        let Some(limit) = self.subscription_limit(kind) else {
            return true;
        };
        let Some(p) = self.participants.get(sid) else {
            return false;
        };
        // A closing downtrack occupies its slot until the media layer confirms removal.
        let count = p
            .subscriptions
            .iter()
            .filter(|(id, sub)| {
                (sub.requested || sub.closing)
                    && sub.retired_kind.as_ref().or_else(|| self.track_kinds.get(*id)) == Some(&kind)
            })
            .count();
        count < limit as usize
    }

    pub(super) fn retry_capacity_waiters(
        &mut self,
        sid: &ParticipantSid,
        kind: TrackKind,
        now: Instant,
    ) {
        self.retry_pending_subscriptions(sid, kind, now, false);
    }

    fn retry_pending_subscriptions(
        &mut self,
        sid: &ParticipantSid,
        kind: TrackKind,
        now: Instant,
        only_capacity_waiters: bool,
    ) {
        if self.subscription_limit(kind).is_none() {
            return;
        }
        let Some(p) = self.participants.get(sid) else {
            return;
        };
        if p.capabilities.one_shot || p.is_disconnected() || !p.info.permission.can_subscribe {
            return;
        }
        let pending: Vec<_> = p
            .subscriptions
            .iter()
            .filter(|(id, sub)| {
                sub.desired
                    && (!only_capacity_waiters || sub.waiting_for_capacity)
                    && !sub.requested
                    && !sub.closing
                    && self.track_kinds.get(*id) == Some(&kind)
            })
            .map(|(id, _)| id.clone())
            .collect();
        for id in pending {
            self.resolve_subscription(sid, &id, now);
            if self.participants[sid]
                .subscriptions
                .get(&id)
                .is_some_and(|s| s.requested)
            {
                break;
            }
        }
    }

    /// Publisher replaced its subscription permission: revoke or grant.
    pub(super) fn set_subscription_permission(
        &mut self,
        publisher: &ParticipantSid,
        perm: SubscriptionPermission,
        now: Instant,
    ) {
        let permissions = if perm.all_participants {
            None
        } else {
            let mut resolved = HashMap::new();
            for rule in perm.track_permissions {
                let explicit = rule.participant_identity.as_ref().filter(|id| !id.0.is_empty());
                let sid = rule.participant_sid.as_ref().filter(|sid| !sid.0.is_empty());
                let live = sid.and_then(|sid| {
                    let participant = self.participants.get(sid);
                    if participant.is_none() {
                        tracing::warn!(%publisher, %sid, "unknown subscriber in permission update");
                    }
                    participant.map(|p| &p.info.identity)
                });
                let identity = match (explicit, live) {
                    (Some(expected), Some(actual)) if expected != actual => {
                        tracing::error!(%publisher, %expected, %actual, "participant identity mismatch");
                        expected.clone()
                    }
                    (Some(id), _) | (None, Some(id)) => id.clone(),
                    (None, None) if sid.is_some() => continue,
                    (None, None) => {
                        tracing::warn!(%publisher, "subscription permission requires identity or SID");
                        return;
                    }
                };
                // Go keeps only the last rule for each resolved identity.
                resolved.insert(identity, rule);
            }
            Some(resolved)
        };
        let Some(p) = self.participants.get_mut(publisher) else {
            return;
        };
        p.subscription_permission = permissions;
        let tracks: Vec<_> = p.info.tracks.iter().map(|t| t.sid.clone()).collect();

        let subscribers: Vec<(ParticipantSid, Identity)> = self
            .participants
            .iter()
            .map(|(s, p)| (s.clone(), p.info.identity.clone()))
            .collect();
        for track in tracks {
            for (sub_sid, sub_identity) in &subscribers {
                let wants = self
                    .participants
                    .get(sub_sid)
                    .and_then(|p| p.subscriptions.get(&track))
                    .map(|s| (s.requested, s.desired && s.observing_source && !s.closing));
                let Some((requested, watching)) = wants else { continue };
                // RevokeDisallowedSubscribers skips exempt subscribers outright
                // (mediatrackreceiver.go:625), so a recorder is neither torn down nor
                // reported to.
                let allowed = self.media_permission(publisher, &track, sub_sid, sub_identity);
                // A publisher-denied subscription has no active bind attempt. A later
                // grant creates a fresh monitor, as source setHasPermission(true) does.
                if !allowed && !requested {
                    self.subscription_monitors
                        .remove(&(sub_sid.clone(), track.clone()));
                }
                if requested && !allowed {
                    self.revoke_subscription(sub_sid, &track, now);
                    self.report_permission(sub_sid, publisher, &track, false, now);
                } else if !requested && (allowed || watching) {
                    // Go notifies source observers on denial too. A waiting
                    // receiver still needs its changed permission signalled.
                    self.resolve_subscription(sub_sid, &track, now);
                }
            }
        }
        if let Some(p) = self.participants.get(publisher) {
            let tracks: Vec<_> = p.info.data_tracks.iter().map(|t| t.sid.clone()).collect();
            self.reconcile_published_data(publisher, &tracks, now);
        }
    }

    /// Re-evaluate everything a participant can no longer subscribe to.
    pub(super) fn revoke_all_subscriptions(&mut self, sid: &ParticipantSid, now: Instant) {
        let tracks: Vec<TrackSid> = match self.participants.get(sid) {
            Some(p) => p
                .subscriptions
                .iter()
                .filter(|(_, s)| s.requested)
                .map(|(t, _)| t.clone())
                .collect(),
            None => return,
        };
        for track in tracks {
            self.revoke_subscription(sid, &track, now);
        }
    }

    fn revoke_subscription(&mut self, sid: &ParticipantSid, track: &TrackSid, now: Instant) {
        let Some(sub) = self
            .participants
            .get_mut(sid)
            .and_then(|p| p.subscriptions.get_mut(track))
        else {
            return;
        };
        if sub.bound && let Some(&kind) = self.track_kinds.get(track) {
            self.effects.push(Effect::subscription(
                &self.info, sid, track, SubscriptionChange::Unsubscribed(kind),
            ));
        }
        // Preserve intent, but keep the slot occupied until SubscriptionRemoved.
        // A rapid regrant must not bind the old downtrack to a new attempt.
        sub.requested = false;
        sub.closing = true;
        sub.bound = false;
        sub.prepared = false;
        sub.pace_delays = None;
        sub.desired_since = Some(now);
        self.subscription_monitors
            .remove(&(sid.clone(), track.clone()));
        self.media(MediaCommand::Unsubscribe {
            disable_blank_video: self.disable_blank_video(sid),
            subscriber: sid.clone(),
            track_sid: track.clone(),
        });
    }

    pub(super) fn update_track_settings(
        &mut self,
        sid: &ParticipantSid,
        track_sids: Vec<TrackSid>,
        settings: TrackSettings,
        now: Instant,
    ) {
        let mut to_media = Vec::new();
        if let Some(p) = self.participants.get_mut(sid) {
            for t in track_sids {
                if !p.subscriptions.contains_key(&t) && !p.can_create_subscription(&t) {
                    continue;
                }
                let sub = p.subscriptions.entry(t.clone()).or_default();
                if !sub.desired {
                    sub.keep_until = Some(now + Duration::from_secs(60));
                }
                let mut merged = settings.clone();
                if merged.fec.is_none() {
                    // Go merges the optional FEC field with the settings it cached for this track
                    // before storing the update, so an update that omits it keeps the previous
                    // protection (`pkg/rtc/subscribedtrack_fec.go:22-33`).
                    merged.fec = p.track_settings.get(&t).and_then(|s| s.fec);
                }
                p.track_settings.insert(t.clone(), merged.clone());
                if p.subscriptions
                    .get(&t)
                    .is_some_and(|s| s.requested || s.closing)
                {
                    to_media.push((t, merged));
                }
            }
        }
        for (t, settings) in to_media {
            self.media(MediaCommand::UpdateTrackSettings {
                subscriber: sid.clone(),
                track_sid: t,
                settings,
            });
        }
    }

    /// Media bound the down track: TrackSubscribed to the publisher once.
    pub(super) fn subscription_bound(&mut self, subscriber: &ParticipantSid, track_sid: &TrackSid, now: Instant) {
        let publisher = self.track_owner.get(track_sid).cloned();
        let mut timing = None;
        let (notify_on_bind, mark_on_bind, report) = match self.participants.get_mut(subscriber) {
            Some(p) => {
                let Some(s) = p.subscriptions.get_mut(track_sid) else {
                    return;
                };
                if !s.requested || !p.info.permission.can_subscribe {
                    return;
                }
                s.desired_since = None;
                if s.resume_attempt(&mut self.lifecycle, now) {
                    self.effects.push(Effect::subscription(
                        &self.info, subscriber, track_sid, SubscriptionChange::Requested,
                    ));
                }
                // A late bind still has latency, even after a timeout consumed its outcome.
                if !s.bound && let Some(start) = s.subscribe_at {
                    s.successful_binds = s.successful_binds.saturating_add(1);
                    timing = Some((p.client.sdk, p.info.kind, s.successful_binds, start));
                }
                if !s.outcome_recorded
                    && let Some(kind) = self.track_kinds.get(track_sid)
                    && let Some(start) = s.subscribe_at.take()
                {
                    self.lifecycle.record_pubsub_time(
                        "subscribe", *kind, true, now.saturating_duration_since(start),
                    );
                }
                s.outcome_recorded = true;
                if !s.bound {
                    self.lifecycle.track_subscribe_success += 1;
                }
                // Go eventSent covers both errors and successful bindings.
                let report = !std::mem::replace(&mut s.event_reported, true);
                // Fixed recordAttempt(true) resets the retry attempt counter;
                // a later real rebind may start another subscription attempt.
                s.attempt_reported = false;
                // A bind may arrive before preparation. Only asynchronous
                // AddSubscriber joins the publisher notification set.
                let mark = !s.synchronous_setup && !s.prepared && !s.bound;
                let first_bind = !s.bound;
                s.bound = true;
                (first_bind && p.downtracks_connected && !p.is_hidden(), mark, report)
            }
            None => return,
        };
        let Some(publisher) = publisher else {
            return;
        };
        if let Some((sdk, kind, count, start)) = timing
            && let Some(track) = self.participants.get(&publisher).and_then(|p| p.published(track_sid))
        {
            self.lifecycle.record_stream_time(
                "subscribe", track, sdk, kind, count, now.saturating_duration_since(start),
            );
        }
        if report
            && let Some(owner) = self.participants.get(&publisher)
            && let Some(track) = owner.published(track_sid)
        {
            self.effects.push(Effect::subscription(
                &self.info, subscriber, track_sid,
                SubscriptionChange::Bound {
                    publisher: publisher.clone(),
                    identity: owner.info.identity.clone(),
                    track: Box::new(track.clone()),
                },
            ));
        }
        if mark_on_bind {
            self.mark_route(subscriber, &publisher, track_sid);
        }
        if notify_on_bind {
            self.notify_track_subscribed(&publisher, track_sid);
        }
    }

    /// Go DownTrack.OnBindAndConnected can run in either event order.
    /// Inspect live bindings so a revoked or closed track cannot notify later.
    pub(super) fn downtracks_connected(&mut self, sid: &ParticipantSid, transport: TransportId) {
        use crate::media_api::PcRole;

        let Some(p) = self.participants.get_mut(sid) else { return };
        if p.downtracks_connected {
            return;
        }
        let receiving = if p.capabilities.one_shot {
            p.publish_transport()
        } else {
            p.transport(PcRole::Subscriber).unwrap_or(p.primary)
        };
        if transport != receiving {
            return;
        }
        p.downtracks_connected = true;
        if p.is_hidden() || !p.info.permission.can_subscribe {
            return;
        }
        let bound: Vec<_> = p.subscriptions.iter()
            .filter(|(_, s)| s.bound && s.requested && !s.closing)
            .map(|(track, _)| track.clone())
            .collect();
        for track in bound {
            if let Some(owner) = self.track_owner.get(&track).cloned() {
                self.notify_track_subscribed(&owner, &track);
            }
        }
    }

    fn notify_track_subscribed(&mut self, publisher: &ParticipantSid, track_sid: &TrackSid) {
        let notify = match self.participants.get_mut(publisher) {
            Some(pp) => {
                pp.capabilities.request_response
                    && pp.track_subscribed_sent.insert(track_sid.clone())
            }
            None => false,
        };
        if notify {
            self.signal(
                publisher,
                SignalEvent::TrackSubscribed {
                    track_sid: track_sid.clone(),
                },
            );
        }
    }

    fn missing_subscription_source(
        &mut self,
        sid: &ParticipantSid,
        track_sid: &TrackSid,
        desired_since: Option<Instant>,
        now: Instant,
    ) {
        if desired_since.is_some_and(|start| {
            now.saturating_duration_since(start) > Duration::from_secs(60)
        }) {
            // The resolver reports a terminal missing-source failure. Go
            // eventSent is set before retirement, so this is not a cancel.
            if let Some(sub) = self
                .participants
                .get_mut(sid)
                .and_then(|p| p.subscriptions.get_mut(track_sid))
            {
                let reason = "track cannot be found";
                if sub.record_failure(&mut self.lifecycle, reason, true) {
                    self.effects.push(Effect::subscription(
                        &self.info, sid, track_sid, SubscriptionChange::Failed(reason),
                    ));
                }
            }
            self.unsubscribe(sid, track_sid, now);
            self.signal(
                sid,
                SignalEvent::SubscriptionResponse {
                    track_sid: track_sid.clone(),
                    error: SubscriptionError::TrackNotFound,
                },
            );
        }
    }

    pub(super) fn subscription_failed(
        &mut self,
        subscriber: &ParticipantSid,
        track_sid: &TrackSid,
        error: SubscriptionError,
        now: Instant,
    ) {
        // The room can see a publication before the media receiver exists.
        // Retry on the normal reconcile tick without restarting the missing timer.
        if error == SubscriptionError::TrackNotFound
            && let Some(p) = self.participants.get_mut(subscriber)
        {
            let Some(sub) = p.subscriptions.get_mut(track_sid) else {
                return;
            };
            if !sub.desired || !sub.requested || sub.closing || sub.bound || sub.prepared {
                return;
            }
            self.subscription_monitors
                .remove(&(subscriber.clone(), track_sid.clone()));
            sub.requested = false;
            sub.pace_delays = None;
            // The synchronous caller returns ErrNoReceiver directly. Only
            // the background resolver records timeouts and terminal failures.
            if sub.synchronous_setup {
                return;
            }
            let start = sub.desired_since;
            // The media worker looks up an upstream receiver, not the room
            // publication. Only a missing publication starts terminal cleanup.
            if self.media_publisher(track_sid).is_some() {
                self.record_subscription_wait(
                    subscriber,
                    track_sid,
                    now,
                    "cannot subscribe without a receiver in place",
                );
                // Go counts a slot only after AddSubscriber succeeds. Rust
                // reserves it while media setup is in flight. Pass it on to
                // skipped tracks, never straight back to a failed receiver.
                if let Some(&kind) = self.track_kinds.get(track_sid) {
                    self.retry_pending_subscriptions(subscriber, kind, now, true);
                }
            } else {
                self.missing_subscription_source(subscriber, track_sid, start, now);
            }
            return;
        }
        // FailTrackBind is a nonfatal, terminal outcome for this intent.
        // Keep requested set until unsubscribe queues the media teardown.
        if error == SubscriptionError::CodecUnsupported {
            let Some(sub) = self
                .participants
                .get_mut(subscriber)
                .and_then(|p| p.subscriptions.get_mut(track_sid))
                .filter(|s| s.desired && !s.closing)
            else {
                return;
            };
            let reason = "unable to start track, codec is not supported by remote";
            if sub.record_failure(&mut self.lifecycle, reason, true) {
                self.effects.push(Effect::subscription(
                    &self.info, subscriber, track_sid, SubscriptionChange::Failed(reason),
                ));
            }
            sub.pace_delays = None;
            self.unsubscribe(subscriber, track_sid, now);
            self.signal(
                subscriber,
                SignalEvent::SubscriptionResponse {
                    track_sid: track_sid.clone(),
                    error,
                },
            );
            return;
        }
        if let Some(watch) = self
            .subscription_monitors
            .get_mut(&(subscriber.clone(), track_sid.clone()))
        {
            watch.failed = Some(error);
        }
        if let Some(p) = self.participants.get_mut(subscriber)
            && let Some(s) = p.subscriptions.get_mut(track_sid)
        {
            // A real failure response is an outcome, not a user cancellation.
            s.event_reported = true;
            s.desired_since = None;
            s.requested = false;
            s.bound = false;
            s.prepared = false;
            s.pace_delays = None;
        }
        self.unmark_route(subscriber, track_sid);
        self.signal(
            subscriber,
            SignalEvent::SubscriptionResponse {
                track_sid: track_sid.clone(),
                error,
            },
        );
    }
}

impl Room {
    /// Source SubscriptionManager.IsTrackNameSubscribed checks a real subscribed-track
    /// object, not final SDP binding. Requiring bound here deadlocks deferred answers.
    pub fn named_subscriptions_prepared(
        &self,
        sid: &ParticipantSid,
        generation: crate::ids::SessionGeneration,
        targets: &[crate::session::NamedSubscription],
    ) -> bool {
        let Some(subscriber) = self
            .participants
            .get(sid)
            .filter(|p| p.generation == generation && !p.is_disconnected())
        else {
            return false;
        };
        targets.iter().all(|target| {
            subscriber
                .subscriptions
                .iter()
                .any(|(track_sid, subscription)| {
                    if !subscription.requested || !subscription.prepared {
                        return false;
                    }
                    self.track_owner
                        .get(track_sid)
                        .and_then(|owner| self.participants.get(owner))
                        .is_some_and(|publisher| {
                            publisher.info.identity == target.publisher
                                && publisher.info.tracks.iter().any(|track| {
                                    track.sid == *track_sid && track.name == target.track_name
                                })
                        })
                })
        })
    }
}
