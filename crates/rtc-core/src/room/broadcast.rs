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
            if !r.ready {
                let keep = r
                    .queued_updates
                    .get(&info.sid)
                    .is_none_or(|q| q.version <= info.version);
                if keep {
                    r.queued_updates.insert(info.sid.clone(), info);
                }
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
        let queued: Vec<ParticipantInfo> = match self.participants.get_mut(sid) {
            Some(p) => std::mem::take(&mut p.queued_updates)
                .into_values()
                .collect(),
            None => return,
        };
        if !queued.is_empty() {
            self.send_participant_updates(sid, queued, now);
        }
    }

    /// Broadcast a participant's current info (upstream `broadcastParticipantState`).
    /// The participant itself always gets it now; hidden participants only
    /// themselves; others now if `immediate` or the participant publishes,
    /// otherwise at the next batch flush.
    pub(super) fn broadcast_participant(
        &mut self,
        sid: &ParticipantSid,
        immediate: bool,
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
        self.send_participant_updates(sid, vec![info.clone()], now);
        if hidden {
            return;
        }
        if immediate || publisher {
            self.send_to_others(sid, info, now);
        } else if !self.batch_pending.contains(sid) {
            self.batch_pending.push(sid.clone());
        }
    }

    /// Broadcast to everyone except `sid` without touching `sid`'s own copy.
    pub(super) fn broadcast_to_others(&mut self, sid: &ParticipantSid, now: Instant) {
        // These entrypoints represent participant changes, unlike read/batch flush paths.
        self.remember_participant_change(sid);
        let Some(p) = self.participants.get_mut(sid) else {
            return;
        };
        if p.is_hidden() {
            return;
        }
        let info = p.snapshot();
        self.send_to_others(sid, info, now);
    }

    fn send_to_others(&mut self, sid: &ParticipantSid, info: ParticipantInfo, now: Instant) {
        // An immediate/publisher send dequeues that participant's pending
        // snapshot (fixed PushAndDequeueUpdates), so the next batch does not
        // repeat a callback already delivered through the immediate path.
        self.batch_pending.retain(|pending| pending != sid);
        let others: Vec<ParticipantSid> = self
            .participants
            .keys()
            .filter(|s| *s != sid)
            .cloned()
            .collect();
        for other in others {
            self.send_participant_updates(&other, vec![info.clone()], now);
        }
    }

    pub(super) fn flush_batched_updates(&mut self, now: Instant) {
        let pending = std::mem::take(&mut self.batch_pending);
        let mut infos = Vec::with_capacity(pending.len());
        for sid in pending {
            if let Some(p) = self.participants.get_mut(&sid)
                && !p.is_hidden()
            {
                infos.push(p.snapshot());
            }
        }
        // Fixed changeUpdateWorker sends one batch to every room participant,
        // including sources that already received their immediate self update.
        // Chunk before per-recipient ready/hidden/version filtering, matching
        // SendParticipantUpdates -> ChunkProtoBatch -> SendParticipantUpdate.
        let chunks = self.chunk_participant_updates(infos);
        let recipients: Vec<_> = self.participants.keys().cloned().collect();
        for recipient in recipients {
            for chunk in &chunks {
                self.send_participant_updates(&recipient, chunk.clone(), now);
            }
        }
    }

    /// Go `Room.sendRoomUpdate` (`room.go:854-867`): the one object the proxy just rebuilt, to
    /// every participant that is ready and not disconnected.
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

    /// Active speaker deltas every `audio.update_interval`.
    pub(super) fn handle_audio_levels(&mut self, levels: Vec<AudioLevel>) {
        let mut active: Vec<(ParticipantSid, f32)> = levels
            .into_iter()
            .filter(|l| l.active && self.participants.contains_key(&l.participant))
            .map(|l| {
                (
                    l.participant,
                    (l.level * LEVEL_QUANTIZATION).ceil() / LEVEL_QUANTIZATION,
                )
            })
            .collect();
        active.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));

        let mut changed: Vec<SpeakerInfo> = Vec::new();
        for (sid, level) in &active {
            if self.speakers.get(sid) != Some(level) {
                changed.push(SpeakerInfo {
                    sid: sid.clone(),
                    level: *level,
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
        let mut current: Vec<ConnectionQualityInfo> = Vec::new();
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
            current.push(ConnectionQualityInfo {
                participant_sid: s.participant,
                quality,
                score: s.score,
            });
            recorded.push((s.quality, s.score));
        }
        // Go's probe folds a participant with no tracks to its starting pair, so such a
        // participant is still observed on every tick and still appears in the pushed update
        // (`participant.go:2033-2034`, `room.go:1800-1807`, `room.go:1825-1830`).
        let trackless: Vec<ParticipantSid> = self
            .participants
            .iter()
            .filter(|(sid, p)| p.is_active() && !current.iter().any(|q| &q.participant_sid == *sid))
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
            current.push(ConnectionQualityInfo {
                participant_sid: sid,
                quality,
                score: crate::model::QualityStats::MAX_MOS,
            });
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
                current
                    .iter()
                    .filter(|q| {
                        q.participant_sid == r
                            || self.subscribes_to_participant(&r, &q.participant_sid)
                    })
                    .cloned()
                    .collect()
            };
            if !updates.is_empty() {
                self.signal(&r, SignalEvent::ConnectionQuality(updates));
            }
        }
    }

    /// `subscriber` holds a bound down track or a data handle for a track of `publisher`.
    ///
    /// Go reads the `subscribedTo` map that `markSubscribedTo` fills when a down track is created
    /// and `unmarkSubscribedTo` empties when it closes (`subscriptionmanager.go:426-439`), so an
    /// intent that never bound -- a requested track whose bind failed, or one left requested after
    /// a permission revocation -- neither scopes a speaker list nor a quality fan-out. Media and
    /// data share the one map (`:1056, 1290`).
    pub(super) fn subscribes_to_participant(
        &self,
        subscriber: &ParticipantSid,
        publisher: &ParticipantSid,
    ) -> bool {
        let Some(s) = self.participants.get(subscriber) else {
            return false;
        };
        s.subscriptions
            .iter()
            .any(|(track, sub)| sub.bound && self.track_owner.get(track) == Some(publisher))
            || s.data_subscriptions.iter().any(|(track, sub)| {
                sub.handle.is_some() && self.data_publisher(track).as_ref() == Some(publisher)
            })
    }

    /// Publisher that announced a data track.
    pub(super) fn data_publisher(&self, track: &TrackSid) -> Option<ParticipantSid> {
        self.participants
            .iter()
            .find(|(_, p)| p.info.data_tracks.iter().any(|t| &t.sid == track))
            .map(|(sid, _)| sid.clone())
    }

    /// Go's second quality producer: the first time a participant becomes bound to a publisher, the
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
