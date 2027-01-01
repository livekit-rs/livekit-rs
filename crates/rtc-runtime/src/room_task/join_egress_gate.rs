//! Go validates the room-egress shape inside the allocator, which every room-creating route runs,
//! including the token join (`roommanager.go:691` -> `roomallocator.go:95-101`). These cells pin the
//! core-side seam that lets the protocol-aware adapter install that clause set.
use super::tests::dispatch_manager;
use super::*;
use crate::automatic_recording::RecordingLauncher;
use rtc_core::auto_egress::{AutomaticRecording, RoomCompositeRecordingPolicy, RoomRecordingLeg};
use rtc_core::data::{DataHandler, DataSender, DataVerdict};
use rtc_core::events::NullSink;
use rtc_core::permission::{Grants, RoomConfig, VideoGrant};
use rtc_core::session::*;
use std::collections::BTreeMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

struct DropData;
impl DataHandler for DropData {
    fn inbound(&self, _: &DataSender<'_>, _: DataKind, _: &str, _: &[u8]) -> DataVerdict {
        DataVerdict::Drop
    }
}

/// `pkg/service/roomallocator.go:99` refuses a config that carries both the v1 composite and the v2
/// room leg. The rtc-core side cannot derive that text (the v2 leg is opaque wire bytes here), so the
/// cells use it as an opaque payload and the lk-compat cells prove where it comes from.
const CLAUSE: &str = "room and room_egress are mutually exclusive";

fn params(identity: &str, room: &str) -> JoinParams {
    JoinParams {
        candidate_protocol: Default::default(),
        room: RoomKey::new(ProjectId::local(), room),
        grants: Grants {
            identity: identity.into(),
            video: VideoGrant {
                room_join: true,
                room: room.into(),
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
            subscriber_primary: true,
            ..Default::default()
        },
        auto_subscribe: true,
        auto_subscribe_data_track: false,
        adaptive_stream: false,
        single_pc: false,
        disable_ice_lite: false,
        subscriber_allow_pause: None,
        reconnect: false,
        reconnect_reason: 0,
        last_pong_timestamp: 0,
        participant_sid: None,
        add_tracks: vec![],
        publisher_offer: None,
    }
}

/// Records every config the allocator position sees and refuses on demand, so a cell can distinguish
/// "the gate never ran" from "the gate ran and passed".
#[derive(Default)]
struct GateProbe {
    seen: Mutex<Vec<AutomaticRecording>>,
    refuse: AtomicBool,
}

impl GateProbe {
    fn arc(self) -> Arc<Self> {
        Arc::new(self)
    }
    fn seen(&self) -> Vec<AutomaticRecording> {
        self.seen.lock().unwrap().clone()
    }
    fn gate(self: &Arc<Self>) -> crate::manager::EgressShapeGate {
        let probe = self.clone();
        Arc::new(move |cfg: &AutomaticRecording| {
            probe.seen.lock().unwrap().push(cfg.clone());
            if probe.refuse.load(Ordering::Relaxed) {
                Err(CLAUSE.to_string())
            } else {
                Ok(())
            }
        })
    }
}

struct LaunchRecorder(Mutex<Vec<RoomRecordingLeg>>);
impl RecordingLauncher for LaunchRecorder {
    fn launch_room(
        &self,
        _: RoomInfo,
        leg: RoomRecordingLeg,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>> {
        self.0.lock().unwrap().push(leg);
        Box::pin(async { Ok(()) })
    }
    fn launch(
        &self,
        _: RoomInfo,
        _: rtc_core::auto_egress::RecordingLaunch,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>> {
        Box::pin(async { Ok(()) })
    }
}

fn composite(layout: &str) -> AutomaticRecording {
    AutomaticRecording {
        room: Some(RoomCompositeRecordingPolicy {
            layout: layout.into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn a_refused_room_egress_shape_refuses_the_join_before_the_room_exists() {
    let (manager, net) = dispatch_manager().await;
    let probe = GateProbe::default().arc();
    manager.attach_egress_shape_gate(probe.gate()).unwrap();
    probe.refuse.store(true, Ordering::Relaxed);
    let launches = Arc::new(LaunchRecorder(Mutex::new(Vec::new())));
    manager.attach_recording_launcher(launches.clone()).unwrap();
    let mut first = params("first", "shape-refused");
    first.grants.room_config = Some(RoomConfig {
        automatic_recording: Some(composite("token-layout")),
        ..Default::default()
    });
    let error = match manager.join(first).await {
        Ok(_) => panic!("a refused room-egress shape must not admit a session"),
        Err(error) => error,
    };
    assert_eq!(
        error.to_string(),
        CLAUSE,
        "the allocator clause reaches the joiner verbatim, as Go's psrpc text does"
    );
    assert_eq!(probe.seen().len(), 1);
    assert!(
        !manager.room_exists(&RoomKey::new(ProjectId::local(), "shape-refused")),
        "Go refuses inside the allocator, before the room is stored"
    );
    assert!(launches.0.lock().unwrap().is_empty());
    manager.close_all().await;
    net.shutdown();
}

#[tokio::test]
async fn the_gate_reads_the_preset_merged_recording_and_a_token_value_suppresses_the_preset() {
    let mut config = super::tests::test_config();
    config.room.presets.insert(
        "record".into(),
        Some(RoomConfig {
            automatic_recording: Some(composite("preset-layout")),
            ..Default::default()
        }),
    );
    let (base, net) = dispatch_manager().await;
    drop(base);
    let manager = crate::RoomManager::new(crate::RuntimeDeps {
        config: Arc::new(config),
        net: net.clone(),
        events: Arc::new(NullSink),
        data: Arc::new(DropData),
    });
    let probe = GateProbe::default().arc();
    manager.attach_egress_shape_gate(probe.gate()).unwrap();
    let launches = Arc::new(LaunchRecorder(Mutex::new(Vec::new())));
    manager.attach_recording_launcher(launches.clone()).unwrap();
    let mut preset = params("preset-join", "preset-room");
    preset.grants.room_preset = "record".into();
    manager.join(preset).await.unwrap();
    assert_eq!(launches.0.lock().unwrap().len(), 1);
    assert_eq!(
        probe.seen(),
        vec![composite("preset-layout")],
        "`applyNamedRoomConfiguration` inherits the preset before `ValidateRoomEgress` runs"
    );
    // Go copies the request into a clone and only fills `Egress` when the request left it nil, so a
    // token that carries any egress (even an empty one) keeps the preset out of the validated config.
    let mut override_ = params("override-join", "override-room");
    override_.grants.room_preset = "record".into();
    override_.grants.room_config = Some(RoomConfig {
        automatic_recording: Some(AutomaticRecording::default()),
        ..Default::default()
    });
    manager.join(override_).await.unwrap();
    assert_eq!(
        probe.seen().last(),
        Some(&AutomaticRecording::default()),
        "the token's own recording config is what the gate sees"
    );
    assert_eq!(
        launches.0.lock().unwrap().len(),
        1,
        "an empty token `Egress` suppresses the preset's composite leg, so nothing launches"
    );
    manager.close_all().await;
    net.shutdown();
}

#[tokio::test]
async fn a_live_room_join_never_consults_the_allocator_gate() {
    let (manager, net) = dispatch_manager().await;
    let probe = GateProbe::default().arc();
    manager.attach_egress_shape_gate(probe.gate()).unwrap();
    let launches = Arc::new(LaunchRecorder(Mutex::new(Vec::new())));
    manager.attach_recording_launcher(launches.clone()).unwrap();
    let mut first = params("first", "live-room");
    first.grants.room_config = Some(RoomConfig {
        automatic_recording: Some(composite("create-layout")),
        ..Default::default()
    });
    let one = manager.join(first.clone()).await.unwrap();
    assert_eq!(probe.seen().len(), 1);
    assert_eq!(launches.0.lock().unwrap().len(), 1);
    probe.refuse.store(true, Ordering::Relaxed);
    let late = params("late", "live-room");
    let two = manager
        .join(late)
        .await
        .expect("an existing generation does not re-run the allocator");
    assert_eq!(
        probe.seen().len(),
        1,
        "`getOrCreateRoom` returns the live room before `CreateRoom` validates"
    );
    assert_eq!(launches.0.lock().unwrap().len(), 1);
    assert!(matches!(
        manager.attach_egress_shape_gate(probe.gate()),
        Err(crate::api::ApiError::FailedPrecondition(_))
    ));
    drop((one, two));
    manager.close_all().await;
    net.shutdown();
}

#[tokio::test]
async fn the_catalog_bootstrap_never_validates_stored_material() {
    let (manager, net) = dispatch_manager().await;
    let key = RoomKey::new(ProjectId::local(), "bootstrap-room");
    let probe = GateProbe::default().arc();
    probe.refuse.store(true, Ordering::Relaxed);
    manager.attach_egress_shape_gate(probe.gate()).unwrap();
    let seed = manager
        .create_room_lease(key.clone(), Default::default())
        .await
        .unwrap();
    let catalog = seed.snapshot();
    manager.delete_room(&key).await.unwrap();
    drop(seed);
    let lease = manager
        .create_room_lease_from_catalog(
            key.clone(),
            crate::CreateRoomOptions {
                config: RoomConfig {
                    automatic_recording: Some(composite("stored-layout")),
                    ..Default::default()
                },
            },
            catalog,
        )
        .await
        .unwrap();
    assert!(
        probe.seen().is_empty(),
        "the room-internal-backed owner path carries stored legs, which Go never reads back through \
         the allocator gate"
    );
    drop(lease);
    manager.close_all().await;
    net.shutdown();
}
