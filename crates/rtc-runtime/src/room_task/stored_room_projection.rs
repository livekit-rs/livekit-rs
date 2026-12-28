//! The durable room record is written from the room object the proxy published, not from a
//! fresh derive of the live state.
//!
//! Every upstream `StoreRoom` of a live room passes `room.ToProto()`: on the join
//! (`roommanager.go:608`), on a participant's close (`:621`) and from the `OnRoomUpdated` hook
//! (`:714-717`). `Room.ToProto()` is `protoProxy.Get()` (`room.go:324-326`), which clones the
//! cached message (`protoproxy.go:86-90`) -- so between two publications the stored counts are
//! provably the previous ones, and the hook that writes them (`room.go:1618-1622`) is the same
//! notification that pushes a `RoomUpdate` to the clients. `project_directory` is Rust's writer
//! for those calls, so it has to read the same cache the join response reads
//! (`Room::published_room`, `rtc-core/src/room/mod.rs:326-335`).
//!
//! This is the read the auto-egress chain's `recorder-active-recording` leg measures: pinned Go
//! keeps `num_publishers` at zero in `ListRooms` long after the recorder has published, while a
//! live derive reports it on the next round.
use super::*;
use rtc_core::data::{DataHandler, DataSender, DataVerdict};
use rtc_core::events::RoomProjection;
use rtc_core::permission::{Grants, RoomConfig, VideoGrant};
use rtc_core::session::*;

struct DropData;
impl DataHandler for DropData {
    fn inbound(&self, _: &DataSender<'_>, _: DataKind, _: &str, _: &[u8]) -> DataVerdict {
        DataVerdict::Drop
    }
}

fn params(identity: &str, recorder: bool) -> JoinParams {
    JoinParams {
        room: RoomKey::new(ProjectId::local(), "r1"),
        grants: Grants {
            identity: identity.into(),
            video: VideoGrant {
                room_join: true,
                room: "r1".into(),
                recorder,
                ..Default::default()
            },
            ..Default::default()
        },
        identity: identity.into(),
        name: String::new(),
        metadata: String::new(),
        attributes: BTreeMap::new(),
        client: ClientMeta {
            sdk: SdkKind::Js,
            protocol: 17,
            ..Default::default()
        },
        capabilities: ClientCapabilities {
            video_publication_requires_rtp: false,
            codec_switch_requires_renegotiation: false,
            incomplete_rtcp_sender_reports: false,
            ice_tcp: true,
            one_shot: false,
            subscriber_primary: true,
            speaker_changed: true,
            connection_quality: true,
            ice_lite: true,
            unpublish: true,
            fast_start: true,
            disconnected_update: true,
            sync_stream_id: true,
            disable_playout_delay_for_sync: false,
            connection_quality_lost: true,
            identity_based_reconnection: true,
            regions_in_leave: true,
            non_error_signal_response: true,
            request_response: true,
            audio_red: true,
            suppress_reconnect_response: false,
            ignores_answer_codec_order: false,
        },
        auto_subscribe: true,
        auto_subscribe_data_track: false,
        adaptive_stream: false,
        single_pc: true,
        disable_ice_lite: false,
        subscriber_allow_pause: None,
        reconnect: false,
        reconnect_reason: 0,
        candidate_protocol: Default::default(),
        last_pong_timestamp: 0,
        participant_sid: None,
        add_tracks: vec![],
        publisher_offer: None,
    }
}

/// The object `RoomService::ListRooms` answers from when no control plane is configured, which is the
/// same field `project_directory` maintains beside the projection this capture holds.
fn stored(task: &RoomTask) -> RoomInfo {
    task.snapshot
        .lock()
        .unwrap_or_else(|p| p.into_inner())
        .stored
        .clone()
}

/// The room object of every projection round, which is what the catalog's `replace_room` stores.
#[derive(Default)]
struct ProjectionCapture(Mutex<Vec<RoomInfo>>);

impl ProjectionCapture {
    fn last(&self) -> RoomInfo {
        self.0
            .lock()
            .unwrap()
            .last()
            .cloned()
            .expect("a projection round ran")
    }
}

impl EventSink for ProjectionCapture {
    fn emit(&self, _: EngineEvent) {}
    fn wants_room_projection(&self) -> bool {
        true
    }
    fn project_room(&self, projection: RoomProjection) {
        self.0.lock().unwrap().push(projection.room);
    }
}

async fn capture_owner() -> (RoomTask, Arc<ProjectionCapture>, NetRouter) {
    let (manager, net) = super::tests::dispatch_manager().await;
    let mut cfg = manager.config().as_ref().clone();
    // The leg this binds to publishes a data track, which the default test config refuses.
    cfg.enable_data_tracks = true;
    let now = Instant::now();
    let room = Room::new(
        RoomKey::new(ProjectId::local(), "r1"),
        Arc::new(rtc_core::config::RoomPolicy::from(&cfg)),
        Arc::new(DropData),
        &RoomConfig::default(),
        now,
    );
    let snapshot = Arc::new(Mutex::new(RoomSnapshot {
        info: room.info(),
        stored: room.published_room(),
        participants: 0,
        tracks_in: 0,
        tracks_out: 0,
        tracks_in_kinds: Default::default(),
        tracks_out_kinds: Default::default(),
        bytes_in: 0,
        bytes_out: 0,
        packets_in: 0,
        packets_out: 0,
        nacks_incoming: 0,
        nacks_outgoing: 0,
        retransmit_bytes_out: 0,
        retransmit_packets_out: 0,
        fec: Default::default(),
        rtx_capped_audio: 0,
        rtx_capped_video: 0,
        packet_trailers: Default::default(),
        estimated_capacity_bps: 0,
        allocated_bps: 0,
        allocation_overshoot_bps: 0,
        paused_video_tracks: 0,
        probe_attempts: 0,
        probe_successes: 0,
        probe_failures: 0,
        congestion_events: 0,
    }));
    let capture = Arc::new(ProjectionCapture::default());
    let (tx, rx) = mpsc::channel(ROOM_INBOX);
    let task = RoomTask::new(room, &cfg, net.clone(), capture.clone(), snapshot, tx, rx).unwrap();
    (task, capture, net)
}

async fn join(task: &mut RoomTask, request: JoinParams) -> SessionHandle {
    let (reply, result) = oneshot::channel();
    task.on_input(RoomInput::Join {
        params: Box::new(request),
        session_started_at: tokio::time::Instant::now().into_std(),
        reply,
    });
    result.await.unwrap().unwrap()
}

/// The recorder flip is immediate, so it lands in the record; the publisher count that arrives
/// with a later publication does not.
#[tokio::test]
async fn stored_room_lags_a_count_that_changed_after_the_last_publication() {
    let (mut task, capture, net) = capture_owner().await;
    let now = Instant::now();
    let joined = join(&mut task, params("rec-r1", true)).await;
    task.room.take_effects();

    // `join.rs:255` marks the proxy dirty with `immediate = recorder_flipped`, so the flip has
    // already been published and projected. The recorder is dependent (`participant.rs:162-168`)
    // and has published nothing, so both counts stay where the seed left them.
    task.project_directory();
    let at_join = capture.last();
    assert_eq!(
        stored(&task),
        at_join,
        "the record the API read serves and the object the catalog is written from are the same one"
    );
    assert_eq!(
        (
            at_join.num_participants,
            at_join.num_publishers,
            at_join.active_recording
        ),
        (0, 0, true),
        "the join's immediate publication carries the flag and none of the counts"
    );

    // The publication sets `is_publisher` (`data_track.rs:69-72`) and marks the proxy dirty
    // windowed (`data_track.rs:77`, `room.go:1228-1229` via `participant.go:2335-2350`), so no
    // rebuild has run and the cached message still says zero publishers.
    task.room.handle_request(
        &joined.participant_sid,
        joined.generation,
        SessionRequest::PublishDataTrack(PublishDataTrack {
            token: 91,
            pub_handle: 1,
            name: "position".into(),
            encryption: EncryptionType::None,
            frame_encoding: Some(DataTrackEncoding::WellKnown(7)),
            schema: None,
            description_size: 0,
        }),
        now,
    );
    task.room.take_effects();
    assert_eq!(
        task.room.info().num_publishers,
        1,
        "a live derive already counts the publisher, so the figure below is the proxy's staleness \
         rather than an unread track"
    );
    task.project_directory();
    assert_eq!(
        capture.last().num_publishers,
        0,
        "a count that changed between publications must not reach the stored room"
    );
    assert_eq!(
        stored(&task),
        capture.last(),
        "the API read answers from that record, so the publisher a live derive already counts stays out"
    );

    // Once a ticker boundary that has outlived the window runs the rebuild (`room_update_interval.rs`
    // owns that cadence), the record moves with the push because both read the same publication. The
    // tick is deliberately past two intervals: the immediate flip re-anchored the window off the grid.
    task.room.tick(now + Duration::from_secs(11));
    let effects = task.room.take_effects();
    let pushed: Vec<u32> = effects
        .iter()
        .filter_map(|e| match e {
            Effect::Signal {
                event: SignalEvent::RoomUpdate(room),
                ..
            } => Some(room.num_publishers),
            _ => None,
        })
        .collect();
    assert_eq!(
        pushed,
        vec![1],
        "the refresh that carries the count is the one the room was pushed with"
    );
    task.project_directory();
    assert_eq!(
        capture.last().num_publishers,
        1,
        "the publication lands in the record once the window has run"
    );
    assert_eq!(
        stored(&task),
        capture.last(),
        "and it lands in both readers together, which is what makes the two profiles agree"
    );

    task.shutdown().await;
    net.shutdown();
}
