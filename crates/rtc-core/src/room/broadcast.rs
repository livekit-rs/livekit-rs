//! Participant/room updates, speakers and connection quality fan-out
//! (signaling.md §6, sfu-media.md §5–§6).

use std::time::Instant;

use super::participant::QualityProbe;
use super::*;
use crate::media_api::{AudioLevel, QualitySample};

/// `AudioLevelQuantization`.
const LEVEL_QUANTIZATION: f32 = 8.0;

impl Room {
    /// Deliver participant infos to one recipient with upstream filtering rules.
    ///
    /// Go `SendParticipantUpdate` (`participant_signal.go:82-131`) fixes the order per row: the
    /// recency-touching `Get` guard (`:101`) runs **before** the hidden skip (`:115`), and the cache `Add`
    /// (`:120`) runs before the write (`:131`). Both details are load-bearing: the guard's touch decides
    /// which rows survive the 128-entry bound, and caching before the write is what lets a resumed client be
    /// replayed a row whose socket was already gone.
    pub(super) fn send_participant_updates(
        &mut self,
        recipient: &ParticipantSid,
        infos: Vec<ParticipantInfo>,
        now: Instant,
    ) {
        let Some(r) = self.participants.get_mut(recipient) else {
            return;
        };
        if r.is_disconnected() {
            return;
        }
        // Hold rows in arrival order across the handshake. Filtering here
        // would touch the replay cache before these updates can be sent.
        if !r.ready {
            r.queued_updates.extend(infos);
            return;
        }
        let mut out = Vec::with_capacity(infos.len());
        for info in infos {
            // `:101-114`: an outdated row is dropped, and the read still moves its entry to the front.
            if let Some(seen) = r.update_cache.get(&info.sid)
                && info.version < seen.version
            {
                continue;
            }
            if &info.sid != recipient && info.permission.hidden {
                continue;
            }
            r.update_cache.insert(
                info.sid.clone(),
                UpdateInfo {
                    identity: info.identity.clone(),
                    version: info.version,
                    state: info.state,
                    updated_at: now,
                },
            );
            out.push(info);
        }
        if !out.is_empty() {
            self.signal(recipient, SignalEvent::ParticipantUpdate(out));
        }
    }

    pub(super) fn flush_queued_updates(&mut self, sid: &ParticipantSid, now: Instant) {
        // Both Go connection-open seams repeat the demand reports before the held participant updates
        // (`participant_signal.go:257` then `:260-264`, `:270` then `:276-279`).
        self.resend_data_demand(sid);
        let queued: Vec<ParticipantInfo> = match self.participants.get_mut(sid) {
            Some(p) => std::mem::take(&mut p.queued_updates),
            None => return,
        };
        if !queued.is_empty() {
            self.send_participant_updates(sid, queued, now);
        }
    }

    /// Broadcast a participant's current info (upstream `broadcastParticipantState`).
    /// `skip_source` mirrors `broadcastOptions{skipSource}`: the row is about `sid`, and Go withholds
    /// the immediate copy from the participant it describes (`room.go:1606`). Hidden participants only
    /// themselves; others now if the row is sent immediately, otherwise at the next batch flush.
    pub(super) fn broadcast_participant(
        &mut self,
        sid: &ParticipantSid,
        immediate: bool,
        skip_source: bool,
        now: Instant,
    ) {
        // These entrypoints represent participant changes, unlike read/batch flush paths.
        self.remember_participant_change(sid);
        let Some(p) = self.participants.get_mut(sid) else {
            return;
        };
        let info = p.snapshot();
        let hidden = p.is_hidden();
        let publisher = p.info.is_publisher;
        let identity = info.identity.clone();
        // Go computes the throttle before the cache write (`room.go:1629-1631`): the departure row is
        // exempt, and an identity with no stamp yet is never throttled.
        let disconnected = info.state == ParticipantState::Disconnected;
        let last_sent = self.publisher_updates_sent_at.get(&identity).copied();
        let throttled = publisher
            && !disconnected
            && last_sent.is_some_and(|at| now.duration_since(at) < PUBLISHER_UPDATE_INTERVAL);
        // `pushAndDequeueUpdates` sends now for `isImmediate || (pi.IsPublisher && !throttled)`
        // (`room.go:2526`), and that fan-out goes to `r.GetParticipants()` -- the source included --
        // which also cancels the deferred self-send (`selfSent`, `room.go:1608`).
        if hidden {
            // A hidden row never reaches anyone else (`room.go:1621-1626`), so only the deferred
            // self-send can carry it.
            if !skip_source {
                self.send_participant_updates(sid, vec![info], now);
            }
            return;
        }
        // One call holds every rule about the cache slot: whether the row goes out now, whether it
        // displaces or is displaced by the row already held for the identity, and -- on a sid change --
        // that the older row is rewritten as a synthesised DISCONNECT and sent beside the new one.
        let rows = self.push_and_dequeue(&info, immediate, throttled);
        let sent_now = !rows.is_empty();
        if sent_now {
            // `selfSent = true` then `SendParticipantUpdates(updates, r.GetParticipants())`
            // (`room.go:1652-1656`): the fan-out covers the source, so no deferred self-send follows.
            let recipients: Vec<ParticipantSid> = self.participants.keys().cloned().collect();
            self.send_participant_update_rows(&recipients, rows, now);
        } else if !skip_source {
            // Nothing was returned, so the deferred self-send (`room.go:1606-1619`) still fires for a
            // caller that did not ask to skip the source, and the row waits in its identity's slot.
            self.send_participant_updates(sid, vec![info], now);
        }
        // Go's bookkeeping switch runs after the cache write and on the same row (`:1641-1648`).
        if disconnected {
            self.publisher_updates_sent_at.remove(&identity);
        } else if publisher && sent_now {
            self.publisher_updates_sent_at.insert(identity, now);
        } else if throttled && self.next_publisher_flush.is_none() {
            // One timer in flight for the whole room; `flush_publisher_updates` re-arms it for the
            // earliest window that has not run out yet.
            self.next_publisher_flush = Some(last_sent.unwrap_or(now) + PUBLISHER_UPDATE_INTERVAL);
        }
    }

    /// Go's `time.AfterFunc` (`room.go:1647`, `:1676`) belongs to the broadcast, not to the periodic
    /// sweep, so a window can be armed at any moment: the runtime shortens its sleep to this instant
    /// and runs `tick` there. `None` once the held rows are gone.
    pub fn publisher_flush_deadline(&self) -> Option<Instant> {
        self.next_publisher_flush
    }

    /// The departure row, from a member that is already out of `self.participants` and so cannot go
    /// through `broadcast_participant`.
    ///
    /// Go reaches this row the same way as any other: `onStateChange` broadcasts DISCONNECTED with
    /// `broadcastOptions{skipSource: true}` -- **not** immediate (`room.go:1291`) -- and
    /// `pushAndDequeueUpdates` then sends it now only for a publisher, because `room.go:1631` exempts a
    /// disconnected row from the throttle and `:2526` tests `isImmediate || (pi.IsPublisher &&
    /// !throttled)`. A plain subscriber's row is cached (`:2565`) and released by the batch worker to
    /// `r.GetParticipants()` (`:1745`), i.e. to the members that are still there, so the row
    /// survives the removal it describes. Measured on the reference: a non-publisher's DISCONNECTED row
    /// arrived +382 … +2974 ms after the close (legs f1s/f3l/f7m) while a publisher's arrived +4 ms
    /// (f2p); Rust sent every one of them in +1.4 … +6.8 ms.
    pub(super) fn broadcast_departure(&mut self, info: &ParticipantInfo, now: Instant) {
        // The throttle never applies to a disconnected row (`:1631`), and the caller already dropped the
        // stamp for the identity (`:1642`), so only the publisher test is left standing.
        let rows = self.push_and_dequeue(info, false, false);
        if !rows.is_empty() {
            let recipients: Vec<ParticipantSid> = self.participants.keys().cloned().collect();
            self.send_participant_update_rows(&recipients, rows, now);
        }
    }

    /// Go `pushAndDequeueUpdates` (`room.go:2515-2569`): the single decision about one identity's cache
    /// slot. Returns the rows to broadcast now; an empty result means this row stayed queued.
    ///
    /// * `shouldSend = isImmediate || (pi.IsPublisher && !throttled)` (`:2526`);
    /// * a same-sid row older than the held one is dropped outright (`:2529-2534`), so a stale read
    ///   cannot displace a newer queued row;
    /// * a *different* sid under one identity is the session switch: the held row is rewritten to
    ///   DISCONNECTED + `IsSynthesizedDisconnect` (`:2537-2543`) and both rows go out in one frame, which
    ///   is why the reference's protocol-11 watcher saw 2 rows while the protocol-17 watcher saw 1 (legs
    ///   f5q/f6d);
    /// * with nothing queued but a live member under this identity, a row about the *older* session is
    ///   dropped (`:2549-2557`), because the room has already announced the newer one.
    pub(super) fn push_and_dequeue(
        &mut self,
        info: &ParticipantInfo,
        immediate: bool,
        throttled: bool,
    ) -> Vec<BatchedUpdate> {
        let identity = info.identity.clone();
        let mut should_send = immediate || (info.is_publisher && !throttled);
        let mut out: Vec<BatchedUpdate> = Vec::new();
        // Go keeps ONE map (`:2525`). The engine splits it because each worker releases only its own
        // half (`:1663` vs `:1738`), but a push clears the other half in the same lock step
        // (`:2561`/`:2565`), so at most one slot exists for an identity and this is the whole read.
        let cached = self
            .batch_pending
            .iter()
            .position(|(pending, _)| *pending == identity)
            .map(|idx| self.batch_pending[idx].1.clone())
            .or_else(|| self.publisher_pending.get(&identity).cloned());
        match cached {
            Some(row) if row.info.sid == info.sid => {
                if info.version < row.info.version {
                    return Vec::new();
                }
            }
            Some(mut row) => {
                if compare_participant(&row.info, info) >= 0 {
                    return Vec::new();
                }
                should_send = true;
                row.info.state = ParticipantState::Disconnected;
                row.synthesized = true;
                out.push(row);
            }
            None => {
                // `existingParticipant` is `r.GetParticipant(identity)` (`:1636`), and Go's room map is
                // keyed by identity (`:371`), so `by_identity` is the faithful lookup: one member per
                // identity, the newest session winning the entry. Read only -- `ToProto` is the published
                // message and never consumes this participant's pending change.
                let newer_session_live = self
                    .sid_by_identity(&identity)
                    .and_then(|sid| self.participants.get(&sid))
                    .is_some_and(|p| compare_participant(&p.info, info) > 0);
                if newer_session_live {
                    return Vec::new();
                }
            }
        }
        if should_send {
            // `delete(cache, identity)` beside the send (`:2561`), plus this row. A row displaced by the
            // sid-change branch was already pulled out of `out`, so this is where both halves clear.
            self.batch_pending
                .retain(|(pending, _)| *pending != identity);
            self.publisher_pending.remove(&identity);
            out.push(BatchedUpdate::queued(info));
        } else if info.is_publisher {
            self.batch_pending
                .retain(|(pending, _)| *pending != identity);
            self.publisher_pending
                .insert(identity, BatchedUpdate::queued(info));
        } else {
            self.publisher_pending.remove(&identity);
            // `cache[identity] = &ParticipantUpdate{...}` (`:2565`): a second deferred push overwrites
            // the held row instead of queueing beside it, so a member that joined and left inside one
            // window is announced only as DISCONNECTED.
            match self
                .batch_pending
                .iter_mut()
                .find(|(pending, _)| *pending == identity)
            {
                Some(slot) => slot.1 = BatchedUpdate::queued(info),
                None => self
                    .batch_pending
                    .push((identity, BatchedUpdate::queued(info))),
            }
        }
        out
    }

    /// Fan rows out the way Go `SendParticipantUpdates` does (`room.go:2571-2609`): chunk the full list
    /// and the filtered list once, then give each recipient whichever of the two its protocol supports.
    /// `SupportsIdentityBasedReconnection()` is `protocol > 11` (`protocol_version.go:102-104`), and the
    /// filter drops a synthesised DISCONNECT plus a skippable close reason (`:2582-2588`;
    /// `IsCloseNotifySkippable` is DuplicateIdentity only, `:2428-2430`) -- both describe a session the
    /// client never had, which is exactly the reference's f4r row set: zero DISCONNECTED rows for an
    /// aborted session whose watcher speaks protocol 17.
    fn send_participant_update_rows(
        &mut self,
        recipients: &[ParticipantSid],
        rows: Vec<BatchedUpdate>,
        now: Instant,
    ) {
        if rows.is_empty() {
            return;
        }
        let filtered: Vec<ParticipantInfo> = rows
            .iter()
            .filter(|row| {
                !row.synthesized
                    && row.info.disconnect_reason != DisconnectReason::DuplicateIdentity
            })
            .map(|row| row.info.clone())
            .collect();
        let full = self.chunk_participant_updates(rows.into_iter().map(|row| row.info).collect());
        let chunks = self.chunk_participant_updates(filtered);
        for recipient in recipients {
            let identity_based = self
                .participants
                .get(recipient)
                .is_some_and(|p| p.capabilities.identity_based_reconnection);
            for chunk in if identity_based { &chunks } else { &full } {
                self.send_participant_updates(recipient, chunk.clone(), now);
            }
        }
    }

    /// Go `Room.flushPublisherUpdates` (`room.go:1656-1681`): release the publisher rows whose window
    /// has run out, fan them out through the same chunked path as the 3 s batch worker, and re-arm for
    /// the earliest window that is still open.
    pub fn flush_due_publisher_updates(&mut self, now: Instant) {
        if self.next_publisher_flush.is_none_or(|due| now < due) {
            return;
        }
        self.next_publisher_flush = None;
        let held = std::mem::take(&mut self.publisher_pending);
        let mut released: Vec<BatchedUpdate> = Vec::new();
        let mut next: Option<Instant> = None;
        for (identity, row) in held {
            let due = self
                .publisher_updates_sent_at
                .get(&identity)
                .map_or(now, |at| *at + PUBLISHER_UPDATE_INTERVAL);
            if now < due {
                next = Some(next.map_or(due, |earlier| earlier.min(due)));
                self.publisher_pending.insert(identity, row);
                continue;
            }
            // The release itself starts a new window (`:1672`).
            self.publisher_updates_sent_at.insert(identity, now);
            released.push(row);
        }
        self.next_publisher_flush = next;
        if released.is_empty() {
            return;
        }
        // `SendParticipantUpdates(updates, r.GetParticipants(), ...)` (`:1681`): the same per-recipient
        // chunk selection as the 3 s tick, not an unfiltered broadcast.
        let recipients: Vec<_> = self.participants.keys().cloned().collect();
        self.send_participant_update_rows(&recipients, released, now);
    }

    pub(super) fn flush_batched_updates(&mut self, now: Instant) {
        let pending = std::mem::take(&mut self.batch_pending);
        // The tick releases the row the push cached (`room.go:1736-1741`), never a re-read: a
        // participant marked a publisher after that push still gets its pre-marking row out, and
        // releasing does not consume the `dirty` the marking left behind. A row whose participant
        // has since gone is released too -- `RemoveParticipant` deletes the member (`:1428`) but
        // nothing reads that map here, so a non-publisher's departure notice is exactly this late
        // send (`:1745`).
        let rows: Vec<BatchedUpdate> = pending.into_iter().map(|(_, row)| row).collect();
        // Fixed changeUpdateWorker sends one batch to every room participant,
        // including sources that already received their immediate self update.
        // Chunk before per-recipient ready/hidden/version filtering, matching
        // SendParticipantUpdates -> ChunkProtoBatch -> SendParticipantUpdate.
        let recipients: Vec<_> = self.participants.keys().cloned().collect();
        self.send_participant_update_rows(&recipients, rows, now);
    }

    pub(super) fn send_room_update(&mut self, room: RoomInfo) {
        let ready: Vec<ParticipantSid> = self
            .participants
            .iter()
            .filter(|(_, p)| p.ready && !p.is_disconnected())
            .map(|(s, _)| s.clone())
            .collect();
        for sid in ready {
            self.signal(&sid, SignalEvent::RoomUpdate(room.clone()));
        }
    }

    pub(super) fn has_microphone(&self, sid: &ParticipantSid) -> bool {
        self.participants.get(sid).is_some_and(|p| {
            p.info.tracks.iter().any(|t| t.source == TrackSource::Microphone)
        })
    }

    /// Active speaker deltas every `audio.update_interval`.
    pub(super) fn handle_audio_levels(&mut self, levels: Vec<AudioLevel>) {
        // Keep the raw sample for a new subscriber even when the periodic
        // speaker update stays in the same quantization bucket.
        let quantize = |level: f32| (level * LEVEL_QUANTIZATION).ceil() / LEVEL_QUANTIZATION;
        let mut active: Vec<_> = levels
            .into_iter()
            .filter(|l| l.active && self.has_microphone(&l.participant))
            .map(|l| (l.participant, l.level))
            .collect();

        // GetActiveSpeakers ranks raw levels before rounding them for signaling.
        active.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));
        let mut changed: Vec<SpeakerInfo> = Vec::new();
        for (sid, raw) in &active {
            let level = quantize(*raw);
            if self.speakers.get(sid).copied().map(quantize) != Some(level) {
                changed.push(SpeakerInfo {
                    sid: sid.clone(),
                    level,
                    active: true,
                });
            }
        }
        let stopped: Vec<ParticipantSid> = self
            .speakers
            .keys()
            .filter(|s| !active.iter().any(|(a, _)| a == *s))
            .cloned()
            .collect();
        for sid in stopped {
            changed.push(SpeakerInfo {
                sid,
                level: 0.0,
                active: false,
            });
        }
        self.speakers = active.into_iter().collect();
        if changed.is_empty() {
            return;
        }

        self.send_speaker_changes(changed);
    }

    /// Fixed Go Room.sendSpeakerChanges → ParticipantImpl.SendSpeakerUpdate(force=false):
    /// every ready participant that supports speaker changes receives the speakers it is
    /// subscribed to or itself. Go writes the update even when that scoped list is empty, and
    /// the official SDK emits ActiveSpeakersChanged for it, so an empty update is sent too.
    pub(super) fn send_speaker_changes(&mut self, changed: Vec<SpeakerInfo>) {
        let recipients: Vec<ParticipantSid> = self.participants.keys().cloned().collect();
        for r in recipients {
            let filtered: Vec<SpeakerInfo> = {
                let Some(p) = self.participants.get(&r) else {
                    continue;
                };
                if !p.ready || !p.capabilities.speaker_changed {
                    continue;
                }
                changed
                    .iter()
                    .filter(|s| s.sid == r || self.subscribes_to_participant(&r, &s.sid))
                    .cloned()
                    .collect()
            };
            self.signal(&r, SignalEvent::SpeakersChanged(filtered));
        }
    }

    /// Connection quality every 5 s, sent only when some quality enum changed.
    pub(super) fn handle_quality(&mut self, samples: Vec<QualitySample>) {
        let mut any_changed = false;
        let mut current = HashMap::with_capacity(self.participants.len());
        let mut recorded: Vec<(ConnectionQuality, f32)> = Vec::new();
        for s in samples {
            let Some(p) = self.participants.get_mut(&s.participant) else {
                continue;
            };
            if !p.is_active() {
                continue;
            }
            // The LOST downgrade belongs to the participant being probed, not to whoever receives
            // the frame: `GetConnectionQuality` applies it from that participant's own protocol
            // version (`participant.go:2060`) and the worker fans the one value out to everyone
            // (`room.go:1810-1812, 1849-1855`).
            let quality =
                if p.capabilities.connection_quality_lost || s.quality != ConnectionQuality::Lost {
                    s.quality
                } else {
                    ConnectionQuality::Poor
                };
            if p.last_probe.is_none_or(|last| last.quality != quality) {
                any_changed = true;
            }
            p.last_probe = Some(QualityProbe {
                raw: s.quality,
                quality,
                score: s.score,
            });
            current.insert(s.participant, (quality, s.score));
            recorded.push((s.quality, s.score));
        }
        // Go's probe folds a participant with no tracks to its starting pair, so such a
        // participant is still observed on every tick and still appears in the pushed update
        // (`participant.go:2033-2034`, `room.go:1800-1807`, `room.go:1825-1830`).
        let trackless: Vec<ParticipantSid> = self
            .participants
            .iter()
            .filter(|(sid, p)| p.is_active() && !current.contains_key(*sid))
            .map(|(sid, _)| sid.clone())
            .collect();
        for sid in trackless {
            let quality = ConnectionQuality::Excellent;
            let p = self.participants.get_mut(&sid).unwrap();
            if p.last_probe.is_none_or(|last| last.quality != quality) {
                any_changed = true;
            }
            p.last_probe = Some(QualityProbe {
                raw: quality,
                quality,
                score: crate::model::QualityStats::MAX_MOS,
            });
            current.insert(sid, (quality, crate::model::QualityStats::MAX_MOS));
            recorded.push((quality, crate::model::QualityStats::MAX_MOS));
        }
        // Go books `livekit_quality_{rating,score}` inside the probe itself
        // (`participant.go:2058`), so a change-free tick still records. The booked rating is the
        // raw fold: the LOST downgrade happens two lines after the record call (`:2060`), so it
        // never reaches the histogram. `recorded` only ever holds participants that were ACTIVE
        // when the samples were folded in.
        let stats = &mut self.lifecycle.quality;
        for (raw, score) in recorded {
            stats.observe(raw, score);
        }
        if !any_changed {
            return;
        }
        let recipients: Vec<ParticipantSid> = self.participants.keys().cloned().collect();
        for r in recipients {
            let updates: Vec<ConnectionQualityInfo> = {
                let Some(p) = self.participants.get(&r) else {
                    continue;
                };
                if !p.is_active() || !p.ready || !p.capabilities.connection_quality {
                    continue;
                }
                // Go appends the recipient first, then one entry per subscribed
                // publisher, independent of track count and sample arrival order.
                let publishers: std::collections::BTreeSet<_> =
                    p.subscribed_routes.values().collect();
                std::iter::once(&r)
                    .chain(publishers)
                    .filter_map(|sid| {
                        let &(quality, score) = current.get(sid)?;
                        Some(ConnectionQualityInfo {
                            participant_sid: sid.clone(),
                            quality,
                            score,
                        })
                    })
                    .collect()
            };
            if !updates.is_empty() {
                self.signal(&r, SignalEvent::ConnectionQuality(updates));
            }
        }
    }

    /// Go marks asynchronous media at AddSubscriber success, before RTP binding.
    /// A pending request alone does not count. Data handles share the publisher set.
    pub(super) fn subscribes_to_participant(
        &self,
        subscriber: &ParticipantSid,
        publisher: &ParticipantSid,
    ) -> bool {
        let Some(s) = self.participants.get(subscriber) else {
            return false;
        };
        s.subscribed_routes.values().any(|id| id == publisher)
    }

    pub(super) fn mark_route(
        &mut self,
        subscriber: &ParticipantSid,
        publisher: &ParticipantSid,
        track: &TrackSid,
    ) {
        let Some(p) = self.participants.get_mut(subscriber) else { return };
        let first = !p.subscribed_routes.values().any(|id| id == publisher);
        p.subscribed_routes.insert(track.clone(), publisher.clone());
        if first {
            self.subscribe_probe(subscriber, publisher);
        }
    }

    pub(super) fn unmark_route(&mut self, subscriber: &ParticipantSid, track: &TrackSid) {
        let Some(p) = self.participants.get_mut(subscriber) else { return };
        let Some(publisher) = p.subscribed_routes.remove(track) else { return };
        if p.ready && !p.subscribed_routes.values().any(|id| id == &publisher) {
            // Go forces the final clear through even though normal speaker
            // fan-out no longer includes this publisher for this subscriber.
            self.signal(
                subscriber,
                SignalEvent::SpeakersChanged(vec![SpeakerInfo {
                    sid: publisher,
                    level: 0.0,
                    active: false,
                }]),
            );
        }
    }

    /// Publisher that announced a data track.
    pub(super) fn data_publisher(&self, track: &TrackSid) -> Option<ParticipantSid> {
        self.participants
            .iter()
            .find(|(_, p)| p.info.data_tracks.iter().any(|t| &t.sid == track))
            .map(|(sid, _)| sid.clone())
    }

    /// Go's second quality producer: the first time a participant subscribes to a publisher, the
    /// room probes that publisher and sends the subscriber a single-entry frame
    /// (`room.go:1369-1392`, reached from `markSubscribedTo`, which only fires when the publisher's
    /// entry in `subscribedTo` is newly created -- `subscriptionmanager.go:1361-1377`).
    ///
    /// Unlike the 5 s fan-out, this send has no capability gate: `SendConnectionQualityUpdate`
    /// (`participant_signal.go:180`) writes straight to the signaller, and the caller only requires
    /// the *publisher* to be ACTIVE. The probe still books `prometheus.RecordQuality`, which is the
    /// count difference the paired browser leg measured (Go 5 versus Rust 4 ratings for one
    /// publisher plus one subscriber held open past two ticks).
    ///
    /// The media layer scores a participant only on its 5 s tick, so this reports the last probe
    /// rather than a fresh read of the publisher's tracks; a publisher that has not been ticked yet
    /// falls back to Go's seed pair of `EXCELLENT`/`MaxMOS`.
    pub(super) fn subscribe_probe(
        &mut self,
        subscriber: &ParticipantSid,
        publisher: &ParticipantSid,
    ) {
        let Some(p) = self.participants.get(publisher) else {
            return;
        };
        if !p.is_active() {
            return;
        }
        let probe = p.last_probe.unwrap_or(QualityProbe {
            raw: ConnectionQuality::Excellent,
            quality: ConnectionQuality::Excellent,
            score: crate::model::QualityStats::MAX_MOS,
        });
        // Room.onSubscribeStatusChanged sends active speech before quality.
        // SendSpeakerUpdate checks readiness even for legacy subscribers.
        if let Some(&level) = self.speakers.get(publisher)
            && self.participants.get(subscriber).is_some_and(|p| p.ready)
        {
            self.signal(
                subscriber,
                SignalEvent::SpeakersChanged(vec![SpeakerInfo {
                    sid: publisher.clone(),
                    level,
                    active: true,
                }]),
            );
        }
        self.lifecycle.quality.observe(probe.raw, probe.score);
        self.signal(
            subscriber,
            SignalEvent::ConnectionQuality(vec![ConnectionQualityInfo {
                participant_sid: publisher.clone(),
                quality: probe.quality,
                score: probe.score,
            }]),
        );
    }
}
