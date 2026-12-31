//! Tracked, protocol-neutral execution of actual owner-authorized recording work.
//! Go launches with Background: closing a room must not cancel an already
//! accepted worker RPC. Server shutdown drains work before closing worker buses.
use rtc_core::{auto_egress::RecordingLaunch, model::RoomInfo};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use tokio_util::task::TaskTracker;

/// Adapter implementation owns actual worker transport and failure notification.
pub trait RecordingLauncher: Send + Sync {
    /// Create-only room operation. The caller retains its generation lease
    /// across this await; default is an honest unavailable launcher.
    fn launch_room(
        &self,
        _room: RoomInfo,
        _leg: rtc_core::auto_egress::RoomRecordingLeg,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>> {
        Box::pin(async { Err("egress not connected (redis required)".into()) })
    }
    /// A launch attempt is not proof of media output. The owned room and action
    /// retain their original room/participant/track SIDs across all awaits.
    fn launch(
        &self,
        room: RoomInfo,
        action: RecordingLaunch,
    ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>>;
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RecordingWorkStats {
    pub completed: u64,
    pub failed: u64,
    pub panicked_or_cancelled: u64,
}
// Dropping the worker future before completion includes cancellation before
// its first poll. TaskTracker releases its token after dropping this guard.
struct LaunchCompletion {
    stats: Arc<Mutex<RecordingWorkStats>>,
    settled: bool,
    room_sid: rtc_core::ids::RoomSid,
    kind: &'static str,
}

impl LaunchCompletion {
    fn finish(mut self, result: Result<(), String>) {
        self.settled = true;
        match result {
            Ok(()) => {
                self.stats
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .completed += 1
            }
            Err(error) => {
                self.stats.lock().unwrap_or_else(|p| p.into_inner()).failed += 1;
                tracing::error!(room_sid = %self.room_sid, kind = self.kind, %error, "automatic recording launch failed");
            }
        }
    }
}

impl Drop for LaunchCompletion {
    fn drop(&mut self) {
        if !self.settled {
            self.stats
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .panicked_or_cancelled += 1;
            tracing::error!(room_sid = %self.room_sid, kind = self.kind, "automatic recording task did not complete");
        }
    }
}

#[derive(Default)]
pub(crate) struct RecordingExecutor {
    // Serialize admission with close. Completed tasks release their results
    // immediately even if the room never publishes another track.
    launcher: Mutex<Option<Arc<dyn RecordingLauncher>>>,
    tasks: TaskTracker,
    stats: Arc<Mutex<RecordingWorkStats>>,
    // Room starts stay in the caller's future so its generation lease spans
    // the RPC. Readers allow independent rooms to start concurrently.
    drain_gate: tokio::sync::RwLock<()>,
}
impl RecordingExecutor {
    pub(crate) fn install(&self, launcher: Arc<dyn RecordingLauncher>) -> Result<(), String> {
        let mut slot = self.launcher.lock().unwrap_or_else(|p| p.into_inner());
        if slot.is_some() || self.tasks.is_closed() {
            return Err("recording bridge already attached or shutting down".into());
        }
        *slot = Some(launcher);
        Ok(())
    }
    pub(crate) fn submit_publication(
        &self,
        room: &RoomInfo,
        actions: impl ExactSizeIterator<Item = RecordingLaunch>,
    ) {
        let count = actions.len() as u64;
        if count == 0 {
            return;
        }
        let slot = self.launcher.lock().unwrap_or_else(|p| p.into_inner());
        if self.tasks.is_closed() {
            self.stats.lock().unwrap_or_else(|p| p.into_inner()).failed += count;
            tracing::warn!("automatic recording rejected during server shutdown");
            return;
        }
        let Some(launcher) = slot.clone() else {
            self.stats.lock().unwrap_or_else(|p| p.into_inner()).failed += count;
            tracing::error!("automatic recording launcher unavailable");
            return;
        };
        // One publication can authorize both participant and track recording.
        // Reserve both before close_admission can run. The token keeps drain
        // waiting while we spawn independent tasks outside the registry lock.
        let _admission = self.tasks.token();
        drop(slot);
        for action in actions {
            let launcher = launcher.clone();
            // Full-room webhooks must not expand the recording worker's input.
            let room = room.identity_only();
            let completion = LaunchCompletion {
                stats: self.stats.clone(),
                settled: false,
                room_sid: room.sid.clone(),
                kind: match &action {
                    RecordingLaunch::Participant { .. }
                    | RecordingLaunch::ParticipantConfig { .. } => "participant",
                    RecordingLaunch::Track { .. } | RecordingLaunch::TrackConfig { .. } => "track",
                },
            };
            self.tasks.spawn(async move {
                let result = launcher.launch(room, action).await;
                completion.finish(result);
            });
        }
    }
    pub(crate) async fn launch_room(
        &self,
        room: RoomInfo,
        leg: rtc_core::auto_egress::RoomRecordingLeg,
    ) -> Result<(), String> {
        let _room_start = self
            .drain_gate
            .try_read()
            .map_err(|_| "server is shutting down".to_string())?;
        let launcher = {
            let slot = self.launcher.lock().unwrap_or_else(|p| p.into_inner());
            if self.tasks.is_closed() {
                return Err("server is shutting down".into());
            }
            slot.clone()
                .ok_or_else(|| "egress not connected (redis required)".to_string())?
        };
        launcher.launch_room(room, leg).await
    }
    pub(crate) fn close_admission(&self) {
        let _slot = self.launcher.lock().unwrap_or_else(|p| p.into_inner());
        self.tasks.close();
    }
    pub(crate) async fn drain(&self) {
        self.close_admission();
        let _drain = self.drain_gate.write().await;
        self.tasks.wait().await;
    }
    #[cfg(test)]
    fn stats(&self) -> RecordingWorkStats {
        *self.stats.lock().unwrap_or_else(|p| p.into_inner())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtc_core::auto_egress::ParticipantRecordingPolicy;
    use tokio::sync::{Notify, oneshot};
    struct Held {
        entered: Arc<Notify>,
        release: Mutex<Option<oneshot::Receiver<()>>>,
    }
    impl RecordingLauncher for Held {
        fn launch(
            &self,
            _room: RoomInfo,
            _action: RecordingLaunch,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>> {
            self.hold()
        }

        fn launch_room(
            &self,
            _room: RoomInfo,
            _leg: rtc_core::auto_egress::RoomRecordingLeg,
        ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>> {
            self.hold()
        }
    }
    impl Held {
        fn hold(&self) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>> {
            let entered = self.entered.clone();
            let release = self.release.lock().unwrap().take().unwrap();
            Box::pin(async move {
                entered.notify_one();
                let _ = release.await;
                Err("actual-test-launch-failure".into())
            })
        }
    }
    fn test_room() -> RoomInfo {
        RoomInfo {
            turn_password: String::new(),
            sid: "RM_owned".into(),
            name: "room".into(),
            empty_timeout_s: 0,
            departure_timeout_s: 0,
            max_participants: 0,
            creation_time_s: 0,
            creation_time_ms: 0,
            metadata: String::new(),
            num_participants: 0,
            num_publishers: 0,
            active_recording: false,
            enabled_codecs: Vec::new(),
            version: rtc_core::model::TimedVersion {
                unix_micro: 0,
                ticks: 0,
            },
        }
    }

    #[tokio::test]
    async fn shutdown_between_launches_does_not_split_a_publication() {
        struct Success;
        impl RecordingLauncher for Success {
            fn launch(
                &self,
                room: RoomInfo,
                _: RecordingLaunch,
            ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>> {
                assert_eq!(room, test_room());
                Box::pin(async { Ok(()) })
            }

            fn launch_room(
                &self,
                _: RoomInfo,
                _: rtc_core::auto_egress::RoomRecordingLeg,
            ) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send + 'static>> {
                unreachable!()
            }
        }
        let executor = RecordingExecutor::default();
        executor.install(Arc::new(Success)).unwrap();
        let mut room = test_room();
        room.turn_password = "room-only".into();
        room.metadata = "webhook-only".into();
        let actions = [
            RecordingLaunch::Participant {
                room_sid: room.sid.clone(),
                participant_sid: "PA_owned".into(),
                identity: "human".into(),
                policy: Default::default(),
            },
            RecordingLaunch::Track {
                room_sid: room.sid.clone(),
                participant_sid: "PA_owned".into(),
                identity: "human".into(),
                track_sid: "TR_owned".into(),
                policy: Default::default(),
            },
        ];
        let batch = actions.clone().into_iter().inspect(|action| {
            if matches!(action, RecordingLaunch::Track { .. }) {
                executor.close_admission();
            }
        });
        executor.submit_publication(&room, batch);
        executor.drain().await;
        assert_eq!(executor.stats().completed, 2);
        assert_eq!(executor.stats().failed, 0);
        executor.submit_publication(&room, actions.into_iter());
        assert_eq!(executor.stats().failed, 2);
    }

    #[tokio::test]
    async fn shutdown_waits_for_admitted_room_launch_and_rejects_new_work() {
        use rtc_core::auto_egress::RoomRecordingLeg;
        let executor = Arc::new(RecordingExecutor::default());
        let entered = Arc::new(Notify::new());
        let (tx, rx) = oneshot::channel();
        executor
            .install(Arc::new(Held {
                entered: entered.clone(),
                release: Mutex::new(Some(rx)),
            }))
            .unwrap();
        let owner = executor.clone();
        let launch = tokio::spawn(async move {
            owner
                .launch_room(test_room(), RoomRecordingLeg::StartEgress(vec![]))
                .await
        });
        entered.notified().await;
        let mut drain = Box::pin(executor.drain());
        tokio::select! {
            biased;
            _ = &mut drain => panic!("room launch still in flight"),
            _ = std::future::ready(()) => {}
        }
        let refused = executor
            .launch_room(test_room(), RoomRecordingLeg::StartEgress(vec![]))
            .await;
        assert_eq!(refused.unwrap_err(), "server is shutting down");
        tx.send(()).unwrap();
        drain.await;
        assert_eq!(
            launch.await.unwrap().unwrap_err(),
            "actual-test-launch-failure"
        );
    }

    // No sleep/worker simulation: this proves tracking/drain, not media support.
    #[tokio::test]
    async fn failed_launch_is_accounted_before_another_publication_or_shutdown() {
        let executor = RecordingExecutor::default();
        let entered = Arc::new(Notify::new());
        let (tx, rx) = oneshot::channel();
        executor
            .install(Arc::new(Held {
                entered: entered.clone(),
                release: Mutex::new(Some(rx)),
            }))
            .unwrap();
        let room = test_room();
        executor.submit_publication(
            &room,
            std::iter::once(RecordingLaunch::Participant {
                room_sid: room.sid.clone(),
                participant_sid: "PA_owned".into(),
                identity: "human".into(),
                policy: ParticipantRecordingPolicy::default(),
            }),
        );
        entered.notified().await;
        tx.send(()).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(1), async {
            while executor.stats().failed == 0 {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("idle room must report the worker failure");
        executor.drain().await;
        assert_eq!(
            executor.stats(),
            RecordingWorkStats {
                failed: 1,
                ..Default::default()
            }
        );
    }

    #[tokio::test]
    async fn pending_launch_is_tracked_until_real_completion_and_error_collected() {
        let executor = Arc::new(RecordingExecutor::default());
        let entered = Arc::new(Notify::new());
        let (tx, rx) = oneshot::channel();
        executor
            .install(Arc::new(Held {
                entered: entered.clone(),
                release: Mutex::new(Some(rx)),
            }))
            .unwrap();
        let room = test_room();
        executor.submit_publication(
            &room,
            std::iter::once(RecordingLaunch::Participant {
                room_sid: room.sid.clone(),
                participant_sid: "PA_owned".into(),
                identity: "human".into(),
                policy: ParticipantRecordingPolicy::default(),
            }),
        );
        entered.notified().await;
        // A caller timing out while draining must not abort the worker RPC.
        tokio::select! {
            biased;
            _ = executor.drain() => panic!("worker still in flight"),
            _ = std::future::ready(()) => {}
        }
        let owned = executor.clone();
        let draining = tokio::spawn(async move {
            owned.drain().await;
        });
        let also_owned = executor.clone();
        let second = tokio::spawn(async move {
            also_owned.drain().await;
        });
        tokio::task::yield_now().await;
        assert!(!draining.is_finished());
        assert!(!second.is_finished());
        tx.send(()).unwrap();
        draining.await.unwrap();
        second.await.unwrap();
        assert_eq!(executor.stats().failed, 1);
        assert_eq!(executor.stats().completed, 0);
    }
}
