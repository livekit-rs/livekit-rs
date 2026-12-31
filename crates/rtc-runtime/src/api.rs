//! Public types of the runtime used by adapters (signaling and server API).

use std::collections::BTreeMap;

use rtc_core::ids::*;
use rtc_core::model::{ParticipantInfo, RoomInfo};
use rtc_core::permission::{ParticipantPermission, RoomConfig};
use rtc_core::session::{SessionOutput, SessionRequest};
use tokio::sync::{mpsc, watch};

use crate::room_task::RoomInput;

/// Server API failure, mapped by the adapter to its error envelope.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub enum ApiError {
    /// Owner-side limit refusal, typed InvalidArgument by the envelope (see `twirp/error.rs`).
    #[error("{0}")]
    MetadataLimit(String),
    #[error("{0}")]
    NotFound(String),
    /// Target room/participant has no owner (upstream: psrpc "no response from servers").
    #[error("{0}")]
    Unavailable(String),
    #[error("{0}")]
    FailedPrecondition(String),
    #[error("{0}")]
    InvalidArgument(String),
    /// Upstream psrpc `ResourceExhausted`: the room hit its agent-dispatch cap
    /// and had no finished dispatch to evict for the new one.
    #[error("{0}")]
    ResourceExhausted(String),
    #[error("{0}")]
    Internal(String),
}

/// Captured owner-side termination target. A signal generation can retire
/// while its participant remains in the room with active media.
pub struct AgentParticipantScope {
    pub participant_sid: ParticipantSid,
    pub signal_generation: SessionGeneration,
    pub signal_retired: bool,
    pub session_retirement: Option<watch::Receiver<()>>,
    /// Closed on participant departure. Only a tracked job gets a grace period.
    pub job_departure: Option<watch::Receiver<()>>,
}

pub(crate) enum AgentParticipantLookup {
    Present(AgentParticipantScope),
    AwaitAdmission(watch::Receiver<()>),
}

/// `CreateRoom` parameters after the adapter resolved presets and token config.
#[derive(Clone, Debug, Default)]
pub struct CreateRoomOptions {
    pub config: RoomConfig,
}

/// Saves one configured dispatch before the new room starts accepting work.
pub type InitialDispatchStore = Box<
    dyn Fn(AgentDispatchRecord) -> crate::RoomOwnerOperation<'static, Result<(), String>>
        + Send
        + Sync,
>;

/// A dispatch retained by one room task. No worker job is implied by creation.
#[derive(Clone, Debug, PartialEq)]
pub struct AgentDispatchRecord {
    /// Only jobs returned by a real worker assignment are retained.
    pub jobs: Vec<AgentJobRecord>,
    pub id: String,
    pub agent_name: String,
    pub room: String,
    pub metadata: String,
    pub restart_policy: i32,
    pub deployment: String,
    pub attributes: BTreeMap<String, String>,
    /// `AT_` agent thread carried to every job this dispatch assigns.
    pub thread_id: String,
    /// `ThreadSessionChannel` number carried to every job this dispatch assigns.
    pub thread_session_channel: i32,
    /// Upstream AgentDispatchState uses Unix nanoseconds, unlike room timestamps.
    pub created_at_ns: i64,
}

/// Protocol-neutral worker assignment result; no protobuf types enter runtime.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AgentJobState {
    pub status: i32,
    pub error: String,
    pub started_at_ns: i64,
    pub accepted_at_ns: i64,
    pub assigned_at_ns: i64,
    pub ended_at_ns: i64,
    pub updated_at_ns: i64,
    pub participant_identity: String,
    pub worker_id: String,
    pub agent_id: String,
    /// Keep the worker's numeric JobStateReason, including newer enum values.
    pub reason: i32,
    pub attempts: u32,
    pub first_started_at_ns: i64,
    pub agent_failed_attempts_ns: i64,
    pub workers_asked: u32,
    pub join_reported_at_ns: i64,
    pub join_abandoned_at_ns: i64,
}
#[derive(Clone, Debug, PartialEq)]
pub struct AgentJobRecord {
    pub id: String,
    pub dispatch_id: String,
    pub job_type: i32,
    pub room: RoomInfo,
    pub participant: Option<ParticipantInfo>,
    pub namespace: String,
    pub metadata: String,
    pub agent_name: String,
    pub deployment: String,
    pub attributes: BTreeMap<String, String>,
    pub enable_recording: bool,
    pub enable_redaction: bool,
    /// Thread fields the dispatch carried onto this assignment.
    pub thread_id: String,
    pub thread_session_channel: i32,
    /// A successful JobRequest may omit state. The job still belongs to the dispatch.
    pub state: Option<AgentJobState>,
}
/// A bounded adapter bridge consumes effects. No launch effect is a successful job.
#[derive(Clone, Debug)]
pub struct AgentLaunch {
    pub key: RoomKey,
    pub room: RoomInfo,
    pub dispatch: AgentDispatchRecord,
    pub participant: Option<ParticipantInfo>,
    pub job_type: i32,
    /// Unique per emitted launch. The room task registers it in the dispatch's
    /// in-flight set at emit time and the bridge echoes it back on the launch's
    /// single terminal result, mirroring Go's `jobsLaunching()` pending channel
    /// (room.go:196). Keyed by launch, not job: one launch fans out to one job per
    /// worker group, so a per-job key would clear on the first assignment.
    pub launch_id: u64,
}

#[derive(Clone, Debug)]
pub enum AgentWorkEvent {
    Launch(Box<AgentLaunch>),
    /// Capacity eviction forgets finished jobs without terminating workers.
    EvictFinishedDispatch {
        room_sid: RoomSid,
        dispatch_id: String,
        job_ids: Vec<String>,
    },
    DeleteDispatch {
        /// Identifies this deletion batch even if the dispatch ID is reused.
        through_launch_id: u64,
        /// Only outstanding launches of the removed dispatch can add more jobs.
        pending_launches: std::collections::HashSet<u64>,
        /// Jobs already appended, in the order returned by ListDispatch.
        job_ids: Vec<String>,
        key: RoomKey,
        room_sid: RoomSid,
        dispatch_id: String,
    },
    ParticipantLeft {
        key: RoomKey,
        room_sid: RoomSid,
        job_id: String,
        identity: Identity,
    },
    RoomClosed {
        key: RoomKey,
        room_sid: RoomSid,
    },
}
pub(crate) type AgentEventSender =
    std::sync::Arc<std::sync::Mutex<Option<mpsc::Sender<AgentWorkEvent>>>>;

/// Validated adapter input. Dispatch storage is scoped to the room generation.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AgentDispatchOptions {
    pub id: String,
    pub agent_name: String,
    pub metadata: String,
    pub restart_policy: i32,
    pub deployment: String,
    pub attributes: BTreeMap<String, String>,
    pub thread_id: String,
    pub thread_session_channel: i32,
}

/// `UpdateParticipant`: only non-empty name/metadata are applied; attributes merge
/// and an empty value deletes the key; `permission` replaces when different.
#[derive(Clone, Debug, Default)]
pub struct ParticipantUpdate {
    pub name: String,
    pub metadata: String,
    pub attributes: BTreeMap<String, String>,
    pub permission: Option<ParticipantPermission>,
}

/// Go prometheus.ExponentialBucketsRange(10, 10000, 15), including wire precision.
pub const JOIN_LATENCY_MS: [f64; 15] = [
    10.0,
    16.37893706954064,
    26.826957952797258,
    43.93970560760792,
    71.96856730011521,
    117.87686347935875,
    193.06977288832508,
    316.227766016838,
    517.9474679231213,
    848.3428982440723,
    1389.4954943731382,
    2275.8459260747895,
    3727.5937203149415,
    6105.402296585331,
    10000.000000000004,
];

#[derive(Clone, Debug, Default)]
pub struct JoinLatency {
    pub buckets: [u64; JOIN_LATENCY_MS.len()],
    pub count: u64,
    pub sum_ms: u64,
}

impl JoinLatency {
    pub fn observe(&mut self, ms: u64) {
        self.count += 1;
        self.sum_ms += ms;
        for (count, bound) in self.buckets.iter_mut().zip(JOIN_LATENCY_MS) {
            *count += u64::from(ms as f64 <= bound);
        }
    }
}

/// Node-level counters for health, `list-nodes` and metrics.
#[derive(Clone, Debug, Default)]
pub struct NodeStats {
    pub join_latency: std::collections::BTreeMap<Option<i32>, JoinLatency>,
    pub forward_stats: rtc_core::forward_stats::ForwardStatsSnapshot,
    pub lifecycle: rtc_core::room::LifecycleCounters,
    pub participant_signal_validation_failed: u64,
    pub participant_signal_validation_server_failed: u64,
    pub participant_signal_failed: u64,
    pub participant_signal_write_initial_response_failed: u64,
    pub participant_signal_upgrade_failed: u64,
    pub rooms: u32,
    /// Active rooms on this node whose name does NOT match `prometheus.room_exclude_regex`.
    /// `None` when the option is unset — the metric must not be exported then.
    pub rooms_included: Option<u32>,
    pub participants: u32,
    pub tracks_in: u32,
    pub tracks_out: u32,
    /// Per-`kind` children of `livekit_track_published_total` / `livekit_track_subscribed_total`;
    /// their totals equal `tracks_in` / `tracks_out`.
    pub tracks_in_kinds: rtc_core::model::TrackKindTally,
    pub tracks_out_kinds: rtc_core::model::TrackKindTally,
    pub bytes_in: u64,
    pub bytes_out: u64,
    pub packets_in: u64,
    pub packets_out: u64,
    /// `livekit_nack_total` children by upstream direction literal; their sum is the
    /// `NodeStats.nack_total` RPC field. See `EngineStats::nacks_incoming`/`nacks_outgoing`.
    pub nacks_incoming: u64,
    pub nacks_outgoing: u64,
    pub retransmit_bytes_out: u64,
    pub retransmit_packets_out: u64,
    /// Process-lifetime FlexFEC totals: the six children of Go's `livekit_fec_total` and
    /// `livekit_fec_bytes` (`pkg/telemetry/prometheus/packets.go:103-120`).
    pub fec: rtc_media::FecCounters,
    /// Process-lifetime `livekit_rtx_capped_total{kind="audio"|"video"}` children: NACKed
    /// packets the subscriber's retransmission budget refused (`pkg/sfu/rtxbudget.go`).
    pub rtx_capped_audio: u64,
    pub rtx_capped_video: u64,
    /// Process-lifetime `livekit_room_duration_seconds`, booked once per closed room
    /// (`pkg/telemetry/prometheus/rooms.go:200-206` via `roommanager.go:733`).
    pub room_duration: rtc_core::model::RoomDurationStats,
    /// Live `livekit_track_packet_trailer_total` and its per-feature children, merged from the
    /// rooms this node holds right now (`rooms.go:96-113`).
    pub packet_trailers: rtc_core::model::PacketTrailerTally,
    pub estimated_capacity_bps: u64,
    pub allocated_bps: u64,
    pub allocation_overshoot_bps: u64,
    pub paused_video_tracks: u64,
    pub probe_attempts: u64,
    pub probe_successes: u64,
    pub probe_failures: u64,
    pub congestion_events: u64,
    pub started_at_ms: i64,
}

/// One signal connection's link to its participant. Dropping it tells the room that
/// the signal source closed (the participant may still resume).
pub struct SessionHandle {
    /// Client profile selected by the owner, including on reconnect.
    pub client: rtc_core::session::ClientMeta,
    pub participant_sid: ParticipantSid,
    pub identity: Identity,
    pub generation: SessionGeneration,
    pub(crate) room: mpsc::Sender<RoomInput>,
    /// Room → session messages in order; `None` once the room dropped the session.
    pub output: mpsc::Receiver<SessionOutput>,
}

impl SessionHandle {
    /// Notify the room that this generation's request stream ended while
    /// keeping its queued responses available to the signal writer.
    pub fn into_pending_responses(mut self) -> mpsc::Receiver<SessionOutput> {
        // Drop still owns the generation check and full-inbox fallback.
        std::mem::replace(&mut self.output, mpsc::channel(1).1)
    }


    pub async fn named_subscriptions_prepared(
        &self,
        targets: Vec<rtc_core::session::NamedSubscription>,
    ) -> bool {
        let (reply, receipt) = tokio::sync::oneshot::channel();
        if self
            .room
            .send(RoomInput::NamedSubscriptionsPrepared {
                sid: self.participant_sid.clone(),
                generation: self.generation,
                targets,
                reply,
            })
            .await
            .is_err()
        {
            return false;
        }
        receipt.await.unwrap_or(false)
    }

    /// Apply an adapter request and acknowledge only after actual room effects settle.
    /// The room task checks both participant SID and session generation.
    pub async fn apply(&self, request: SessionRequest) -> bool {
        let (reply, receipt) = tokio::sync::oneshot::channel();
        if self
            .room
            .send(RoomInput::ApplySessionRequest {
                sid: self.participant_sid.clone(),
                generation: self.generation,
                request,
                reply,
            })
            .await
            .is_err()
        {
            return false;
        }
        receipt.await.unwrap_or(false)
    }

    /// Forward a client request. Returns `false` when the room is gone.
    /// Applies backpressure: a client flooding requests waits here.
    pub async fn send(&self, request: SessionRequest) -> bool {
        self.room
            .send(RoomInput::Request {
                sid: self.participant_sid.clone(),
                generation: self.generation,
                request,
            })
            .await
            .is_ok()
    }
}

impl Drop for SessionHandle {
    fn drop(&mut self) {
        let closed = RoomInput::SignalClosed {
            sid: self.participant_sid.clone(),
            generation: self.generation,
        };
        if let Err(mpsc::error::TrySendError::Full(closed)) = self.room.try_send(closed) {
            // Drop cannot await, but a busy room must still learn that its
            // signal connection disappeared once the control backlog drains.
            if let Ok(runtime) = tokio::runtime::Handle::try_current() {
                let room = self.room.clone();
                runtime.spawn(async move {
                    let _ = room.send(closed).await;
                });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtc_core::events::RoomEndReason;
    use std::time::Duration;

    #[tokio::test]
    async fn dropping_session_delivers_close_after_full_inbox_drains() {
        let (tx, mut rx) = mpsc::channel(1);
        tx.try_send(RoomInput::Close(RoomEndReason::Unknown))
            .unwrap();
        let (_, output) = mpsc::channel(1);
        let handle = SessionHandle {
            client: Default::default(),
            participant_sid: "PA_test".into(),
            identity: "alice".into(),
            generation: SessionGeneration(3),
            room: tx,
            output,
        };
        drop(handle);
        rx.recv().await.unwrap();
        let closed = tokio::time::timeout(Duration::from_secs(2), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(closed, RoomInput::SignalClosed { generation: SessionGeneration(3), sid } if sid.as_str() == "PA_test")
        );
    }
}
