//! Per-participant room state.

use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use crate::ids::*;
use crate::media_api::PcRole;
use crate::model::*;
use crate::permission::Grants;
use crate::session::{AddTrack, ClientCapabilities, ClientMeta};

/// Remembered cids of released pending tracks (late media for them is dropped).
pub(crate) const RELEASED_CID_MEMORY: usize = 32;

/// `lru.New[…](128)` (`participant.go:503`): rows one recipient was actually sent, most recent first.
pub(crate) const UPDATE_CACHE_SIZE: usize = 128;

/// `participantUpdateInfo` (`participant.go:154-159`) — what this recipient last saw of another
/// participant. `updated_at` is the *send* instant, not when the row changed, which is what makes the
/// resume look-back (`participant_signal.go:298-312`) mean "rows this client may not have".
#[derive(Clone, Debug)]
pub(crate) struct UpdateInfo {
    pub identity: Identity,
    pub version: u32,
    pub state: ParticipantState,
    pub updated_at: Instant,
}

/// `ParticipantImpl.updateCache` (`participant.go:340`). Go reaches it from three places and two of them
/// recency-touch: the out-of-order guard is `Get` (`participant_signal.go:101`) as is
/// `VerifySubscribeParticipantInfo` (`participant.go:2125`), while the resume walk is `Keys`+`Peek`
/// precisely because `Get` would "move each entry to the front and reverse the eviction order"
/// (`participant_signal.go:310`). A plain map therefore cannot stand in for it: which rows survive the
/// 128-entry bound depends on the reads.
#[derive(Default, Debug)]
pub(crate) struct UpdateCache {
    index: HashMap<ParticipantSid, usize>,
    // Stable slots form a circular list. The newest row's newer link wraps
    // to the eviction candidate, so reads and replacements never scan SIDs.
    rows: Vec<UpdateRow>,
    newest: usize,
}

#[derive(Debug)]
struct UpdateRow {
    sid: ParticipantSid,
    info: UpdateInfo,
    newer: usize,
    older: usize,
}

impl UpdateCache {
    fn touch(&mut self, slot: usize) {
        if slot == self.newest {
            return;
        }
        let UpdateRow { newer, older, .. } = self.rows[slot];
        self.rows[newer].older = older;
        self.rows[older].newer = newer;
        self.link_front(slot);
    }

    fn link_front(&mut self, slot: usize) {
        let oldest = self.rows[self.newest].newer;
        self.rows[slot].older = self.newest;
        self.rows[slot].newer = oldest;
        self.rows[self.newest].newer = slot;
        self.rows[oldest].older = slot;
        self.newest = slot;
    }

    pub(crate) fn get(&mut self, sid: &ParticipantSid) -> Option<&UpdateInfo> {
        let slot = *self.index.get(sid)?;
        self.touch(slot);
        Some(&self.rows[slot].info)
    }

    pub(crate) fn insert(&mut self, sid: ParticipantSid, info: UpdateInfo) {
        if let Some(&slot) = self.index.get(&sid) {
            self.rows[slot].info = info;
            self.touch(slot);
            return;
        }
        if self.rows.len() == UPDATE_CACHE_SIZE {
            // Replacing the oldest row only rotates the head of the ring.
            let slot = self.rows[self.newest].newer;
            self.index.remove(&self.rows[slot].sid);
            self.index.insert(sid.clone(), slot);
            self.rows[slot].sid = sid;
            self.rows[slot].info = info;
            self.newest = slot;
            return;
        }
        let slot = self.rows.len();
        self.index.insert(sid.clone(), slot);
        self.rows.push(UpdateRow { sid, info, newer: slot, older: slot });
        self.link_front(slot);
    }

    /// Go walks Keys in reverse using Peek. Replay never changes recency.
    pub(crate) fn iter_mru(&self) -> impl Iterator<Item = (&ParticipantSid, &UpdateInfo)> {
        let mut slot = self.newest;
        (0..self.rows.len()).map(move |_| {
            let row = &self.rows[slot];
            slot = row.older;
            (&row.sid, &row.info)
        })
    }
}

/// A publication whose SDP section is bound but which is not yet visible to the room.
///
/// Fixed Go v1.13.10 publishes a track from pion `OnTrack` (`onMediaTrack` → `handleTrackPublished`).
/// The room manager sets `FireOnTrackBySdp`, so for an SDP receiver with a declared SSRC and no RID
/// `OnTrack` fires from the SDP — but pion queues `startRTP` behind `startTransports`, which blocks until
/// ICE and DTLS are established on the first negotiation. Simulcast (RID) tracks and sections without a
/// declared SSRC are not covered by that setting and wait for their first RTP. Until then other
/// participants must not see the track (otherwise a publisher whose media never flows shows a track that
/// never delivers media, which fixed Go never exposes).
#[derive(Clone, Debug)]
pub(crate) struct DeferredPublication {
    /// The original AddTrack request and info, for release on cancellation.
    pub pending: PendingTrack,
    /// The bound info (mid, mime, rids) to publish.
    pub info: TrackInfo,
    /// Video with negotiated RIDs needs a layer snapshot on first RTP.
    pub rid_snapshot_mids: HashSet<String>,
    pub sdp_registered: bool,
    /// True when only the first RTP releases it (RID, undeclared SSRC or Go video).
    pub needs_rtp: bool,
}

/// Track announced by `AddTrack` whose media has not been matched yet.
#[derive(Clone, Debug)]
pub(crate) struct PendingTrack {
    /// Go pendingTrackInfo.createdAt is shared by all declarations of one CID.
    pub created_at: Instant,
    pub request: AddTrack,
    pub info: TrackInfo,
}

#[derive(Clone, Debug, Default)]
pub(crate) struct Subscription {
    /// Explicit source desired state, independent of downtrack admission.
    pub desired: bool,
    /// The asynchronous resolver registered for this source's removal.
    pub observing_source: bool,
    /// Last lookup stopped at the per-kind limit, before media setup.
    pub waiting_for_capacity: bool,
    pub attempt_reported: bool,
    pub event_reported: bool,
    pub outcome_recorded: bool,
    pub successful_binds: u8,
    /// Survives preparation, which stops the missing-source timer before binding.
    pub subscribe_at: Option<Instant>,
    pub retry_after_user_error: bool,
    /// Settings-only undesired entries survive until this source keepUntil.
    pub keep_until: Option<Instant>,
    /// Real engine removal acknowledgement outstanding; never admit a replacement early.
    pub closing: bool,
    /// The publisher can disappear before the media worker finishes closing the downtrack.
    pub retired_kind: Option<TrackKind>,
    /// Unresolved explicit intent clock, preserved across resolver retries.
    pub desired_since: Option<Instant>,
    pub prepared: bool,
    /// Synchronous setup skips Go's markSubscribedTo at downtrack creation.
    pub synchronous_setup: bool,
    pub pace_delays: Option<Vec<Duration>>,
    /// Media layer created the down track.
    pub requested: bool,
    pub bound: bool,
    /// Last allowed value reported to the subscriber; `None` = never reported.
    pub reported_allowed: Option<bool>,
}

#[derive(Debug)]
pub(crate) struct DataSubscription {
    /// A settings-only entry has no live route until explicitly subscribed again.
    pub keep_until: Option<Instant>,
    pub desired_since: Instant,
    /// A resolved source is watched even when the publisher denies access.
    /// Losing the route can detach this watch without changing the last notice.
    pub observing_source: bool,
    /// First resolved permission and later changes are signalled independently of binding.
    pub reported_allowed: Option<bool>,
    pub handle: Option<u16>,
    pub target_fps: Option<u32>,
}

impl DataSubscription {
    pub(super) fn missing_expired(&self, can_subscribe: bool, now: Instant) -> bool {
        can_subscribe
            && !self.observing_source
            && now.saturating_duration_since(self.desired_since) > Duration::from_secs(60)
    }
}

/// Publisher-side demand state for one published data track, the Rust shape of the three
/// `DataTrack` fields behind `datatrack.go:239-265`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct DataDemand {
    pub pub_handle: u32,
    /// Go `DataTrack.hasSubscribers`: the last value *reported* to the publisher, which `ResendDemand`
    /// repeats and `updateDemandLocked` compares against.
    pub reported: bool,
    /// Go `DataTrack.demandOffTimer`: when to report `false` unless demand returns first. Only ever
    /// armed while `reported` is true, and one arm per report (`:256`), so a run of unbinds cannot
    /// stretch the countdown.
    pub off_at: Option<Instant>,
}

/// What the last connection-quality probe of this participant produced.
///
/// Go keeps two different values out of one probe: `prometheus.RecordQuality` sees the raw fold
/// result, the client and the worker's change detection see the rating after the LOST downgrade,
/// and `p.connectionQuality` holds that downgraded one (`participant.go:2056-2069`). The downgrade
/// is keyed to the *probed* participant's protocol version, so both values are per participant and
/// survive between ticks.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct QualityProbe {
    /// Rating as booked in `livekit_quality_rating_*` (before the downgrade).
    pub raw: ConnectionQuality,
    /// Rating as pushed to clients (after the downgrade).
    pub quality: ConnectionQuality,
    pub score: f32,
}

#[derive(Debug)]
pub(crate) struct Participant {
    pub info: ParticipantInfo,
    /// Info changed since the last snapshot; the next snapshot bumps `version`.
    pub dirty: bool,
    pub grants: Grants,
    pub client: ClientMeta,
    pub capabilities: ClientCapabilities,
    pub auto_subscribe: bool,
    pub auto_subscribe_data_track: bool,
    pub data_subscriptions: BTreeMap<TrackSid, DataSubscription>,
    pub next_data_handle: u16,
    /// Demand reports for the data tracks *this* participant published (`DataDemand` above).
    pub data_track_demand: BTreeMap<TrackSid, DataDemand>,
    pub data_blobs: Vec<DataBlob>,
    pub adaptive_stream: bool,
    /// The server-side dynacast switch (`participant.go:218`, read at `:2906`
    /// and `:2959`). Fixed Go declares it in `ParticipantParams` and never
    /// assigns it anywhere in the tree, so no client query, token claim or
    /// config key reaches it here either; it only defaults to the same off.
    pub disable_dynacast: bool,
    pub transports: Vec<(TransportId, PcRole)>,
    pub primary: TransportId,
    /// Current physical transports whose native PC state has left New. Retained
    /// across ICE restart/resume; a new participant/transport gets a fresh set.
    pub established_transports: HashSet<TransportId>,

    pub pending: Vec<PendingTrack>,
    /// Original AddTrack CID, independent of codec CIDs and browser SDP aliases.
    pub published_signal_cids: HashMap<TrackSid, String>,
    /// AddTracks waiting for an earlier publication with the same cid.
    pub queued: HashMap<String, VecDeque<PendingTrack>>,
    pub released_cids: VecDeque<Vec<String>>,
    /// Remote media not yet matched to an AddTrack.
    pub parked_media: Vec<crate::media_api::RemoteMedia>,
    /// Bound publications waiting for fixed Go's OnTrack moment (DTLS or first RTP).
    pub deferred_publications: Vec<DeferredPublication>,

    pub subscription_permission: Option<HashMap<Identity, TrackPermission>>,
    /// Media and data routes remain members until their downtrack closes.
    pub subscribed_routes: HashMap<TrackSid, ParticipantSid>,
    /// Subscriptions this participant wants (track → state).
    pub subscriptions: BTreeMap<TrackSid, Subscription>,
    /// Explicit asynchronous removals, excluding publisher permission revocations.
    pub pending_unsubscribes: HashSet<TrackSid>,
    pub deferred_subscriptions: BTreeMap<TrackSid, Instant>,
    /// Original per-participant subscription-manager three-second ticker.
    pub next_subscription_reconcile: Instant,
    pub dynacast_resend: Option<(Instant, Instant)>,
    pub track_settings: HashMap<TrackSid, TrackSettings>,
    /// Highest ParticipantInfo version this recipient received per participant.
    pub update_cache: UpdateCache,
    /// Join/Reconnect response delivered; other signals may flow.
    pub ready: bool,
    /// ParticipantUpdates generated before `ready`.
    pub queued_updates: Vec<ParticipantInfo>,
    pub generation: SessionGeneration,
    pub signal_connected: bool,
    pub signal_closed_at: Option<Instant>,
    /// Publisher-side: tracks that already announced their first subscriber.
    pub track_subscribed_sent: HashSet<TrackSid>,
    pub last_reliable_seq: u32,
    /// Source per-participant joining queue: encoded unsequenced reliable bytes.
    pub joining_reliable: VecDeque<bytes::Bytes>,
    pub joining_first_sequences: HashMap<ParticipantSid, u32>,
    pub joining_reliable_bytes: usize,
    pub joining_reliable_dropped: usize,
    pub joining_unsequenced_replay_count: usize,
    /// Latched after source fully-established, not ACTIVE or a signal resume.
    pub can_write_reliable: bool,
    pub joining_replay_in_progress: bool,
    /// Primary transport has connected at least once (participant reached ACTIVE).
    pub ever_active: bool,
    /// The PC carrying downtracks has connected at least once, even if secondary.
    pub downtracks_connected: bool,
    pub active_at: Option<Instant>,
    /// Effective WARP bit resolved once at join from the server policy and this
    /// session's one-shot mode, mirroring upstream
    /// `enableWarp := !useOneShotSignallingMode && config.RTC.EnableWarp`. Labels
    /// `rtc_success` and `rtc_canceled`; `rtc_connected` always exports `warp=""`.
    pub rtc_warp: bool,
    pub session_started_at: Instant,
    /// Participant creation time, after admission. Go resumes the same participant
    /// (roommanager.go:396-417), so an ICE restart retains this clock.
    pub connected_at: Instant,
    pub publisher_first_connected_at: Option<Instant>,
    pub codec_restrictions: crate::client_codecs::CodecRestrictions,
    pub join_deadline: Instant,
    pub transport_failed_at: Option<Instant>,
    pub media_recovery_epoch: u64,
    pub signal_rtt_ms: u32,
    pub fallback: crate::transport_fallback::TransportFallback,
    pub candidate_protocol: crate::transport_fallback::IcePreference,
    pub media_rtt: super::media_rtt::MediaRtt,
    pub track_scores: HashMap<crate::media_api::QualityTrack, (ConnectionQuality, f32)>,
    pub last_probe: Option<QualityProbe>,
}

impl Participant {
    /// GetConnectionQuality selects the worst rating, then the lowest MOS
    /// within that rating. LOST is worse than POOR despite its wire number.
    pub(super) fn current_quality(&self) -> QualityProbe {
        use ConnectionQuality::*;
        let rank = |rating| match rating {
            Lost => 0,
            Poor => 1,
            Good => 2,
            Excellent => 3,
        };
        let mut raw = Excellent;
        let mut score = QualityStats::MAX_MOS;
        for &(rating, mos) in self.track_scores.values() {
            if rank(rating) < rank(raw) || (rating == raw && mos < score) {
                raw = rating;
                score = mos;
            }
        }
        let quality = if raw == Lost && !self.capabilities.connection_quality_lost {
            Poor
        } else {
            raw
        };
        QualityProbe { raw, quality, score }
    }

    /// Go limits.MaxSubscriptionEntries includes settings-only and unresolved entries.
    pub(super) fn can_create_subscription(&self, track: &TrackSid) -> bool {
        const MAX_SUBSCRIPTION_ENTRIES: usize = 4096;
        !track.0.is_empty()
            && track.0.len() <= super::MAX_TRACK_IDENTIFIER_BYTES
            && self.subscriptions.len() + self.data_subscriptions.len() < MAX_SUBSCRIPTION_ENTRIES
    }

    pub fn sid(&self) -> &ParticipantSid {
        &self.info.sid
    }

    pub fn is_hidden(&self) -> bool {
        self.info.permission.hidden
    }

    /// Go `ParticipantImpl.IsDependent` (`pkg/rtc/participant.go:613-621`) verbatim, and the only
    /// dependency predicate the room has: participant kind AGENT/EGRESS, or the `agent`/`recorder`
    /// token grant. One-shot signalling is a Rust-only transport capability with no Go counterpart
    /// -- one-shot is `transport.Params.UseOneShotSignallingMode` in Go
    /// (`pkg/rtc/transport.go:324`), where it gates negotiation, ICE, migration and subscription
    /// mechanics and never a room decision -- so it neither excuses a join from
    /// `max_participants` (`pkg/rtc/room.go:458-468`) nor hides a member from
    /// `Room.NumParticipants` (`pkg/rtc/room.go:1596-1599`), `firstJoinedAt` (`:470`) or
    /// `CloseIfEmpty` (`:773-807`).
    pub fn is_grant_dependent(&self) -> bool {
        matches!(
            self.info.kind,
            ParticipantKind::Agent | ParticipantKind::Egress
        ) || self.info.permission.agent
            || self.info.permission.recorder
    }

    /// Go `ParticipantImpl.IsRecorder` (`pkg/rtc/participant.go:603-606`): an egress
    /// participant or a token carrying the recorder grant. Hidden and dependent state
    /// are irrelevant here -- this is the only input to `Room.ActiveRecording`.
    pub fn is_recorder(&self) -> bool {
        self.info.kind == ParticipantKind::Egress || self.info.permission.recorder
    }

    pub fn is_agent(&self) -> bool {
        self.info.kind == ParticipantKind::Agent || self.info.permission.agent
    }

    pub fn is_active(&self) -> bool {
        self.info.state == ParticipantState::Active
    }

    pub fn is_disconnected(&self) -> bool {
        self.info.state == ParticipantState::Disconnected
    }

    pub fn transport(&self, role: PcRole) -> Option<TransportId> {
        self.transports
            .iter()
            .find(|(_, r)| *r == role)
            .map(|(t, _)| *t)
    }

    /// Transport that receives the client's offers and published media.
    pub fn publish_transport(&self) -> TransportId {
        self.transport(PcRole::Single)
            .or_else(|| self.transport(PcRole::Publisher))
            .unwrap_or(self.primary)
    }

    pub fn has_transport(&self, id: TransportId) -> bool {
        self.transports.iter().any(|(t, _)| *t == id)
    }

    pub fn mark_dirty(&mut self) {
        self.dirty = true;
    }

    /// Snapshot for signaling: bumps the version once per batch of changes.
    pub fn snapshot(&mut self) -> ParticipantInfo {
        if self.dirty {
            self.info.version = self.info.version.wrapping_add(1);
            self.dirty = false;
        }
        self.info.clone()
    }

    /// Monotonic state transition; lower or equal states are ignored.
    pub fn set_state(&mut self, state: ParticipantState) -> bool {
        let rank = |s: ParticipantState| match s {
            ParticipantState::Joining => 0,
            ParticipantState::Joined => 1,
            ParticipantState::Active => 2,
            ParticipantState::Disconnected => 3,
        };
        if rank(state) <= rank(self.info.state) {
            return false;
        }
        self.info.state = state;
        self.mark_dirty();
        true
    }

    pub fn published(&self, sid: &TrackSid) -> Option<&TrackInfo> {
        self.info.tracks.iter().find(|t| &t.sid == sid)
    }

    /// Go pendingTracks includes queued replacements and declarations
    /// whose SDP section is bound but still waiting for DTLS or first RTP.
    pub fn pending_declarations_mut(
        &mut self,
    ) -> impl Iterator<Item = (&mut AddTrack, &mut TrackInfo)> {
        self.pending
            .iter_mut()
            .map(|t| (&mut t.request, &mut t.info))
            .chain(
                self.deferred_publications
                    .iter_mut()
                    .map(|d| (&mut d.pending.request, &mut d.info)),
            )
            .chain(
                self.queued
                    .values_mut()
                    .flatten()
                    .map(|t| (&mut t.request, &mut t.info)),
            )
    }

    pub fn published_mut(&mut self, sid: &TrackSid) -> Option<&mut TrackInfo> {
        self.info.tracks.iter_mut().find(|t| &t.sid == sid)
    }

    pub fn remember_released_cids(&mut self, mut cids: Vec<String>) {
        cids.retain(|cid| !cid.is_empty());
        cids.sort();
        cids.dedup();
        if cids.is_empty() {
            return;
        }
        if self.released_cids.len() >= RELEASED_CID_MEMORY {
            self.released_cids.pop_front();
        }
        self.released_cids.push_back(cids);
    }

    pub fn is_released_cid(&self, cid: &str) -> bool {
        self.released_cids
            .iter()
            .any(|group| group.iter().any(|released| released == cid))
    }

    /// Whether `subscriber` may receive `track` under this publisher's
    /// subscription permission. Never set ⇒ everyone.
    pub fn allows_subscriber(&self, track: &TrackSid, subscriber_identity: &Identity) -> bool {
        let Some(permissions) = &self.subscription_permission else {
            return true;
        };
        permissions
            .get(subscriber_identity)
            .is_some_and(|rule| rule.all_tracks || rule.track_sids.contains(track))
    }
}
