//! Tracked, protocol-neutral execution of actual owner-authorized recording work.
//! Go launches with Background: closing a room must not cancel an already
//! accepted worker RPC. Server shutdown drains work before closing worker buses.
use rtc_core::{auto_egress::RecordingLaunch, model::RoomInfo};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use tokio::task::JoinSet;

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
struct Work {
    launcher: Option<Arc<dyn RecordingLauncher>>,
    tasks: JoinSet<Result<(), String>>,
    stats: RecordingWorkStats,
    closing: bool,
}
impl Default for Work {
    fn default() -> Self {
        Self {
            launcher: None,
            tasks: JoinSet::new(),
            stats: Default::default(),
            closing: false,
        }
    }
}
/// No detached tasks and no name-only completion map. Completed handles are
/// reaped on submission; remaining handles are awaited on server shutdown.
#[derive(Default)]
pub(crate) struct RecordingExecutor {
    work: Mutex<Work>,
    // Room starts stay in the caller's future so its generation lease spans
    // the RPC. Readers allow independent rooms to start concurrently.
    drain_gate: tokio::sync::RwLock<()>,
}
impl RecordingExecutor {
    pub(crate) fn install(&self, launcher: Arc<dyn RecordingLauncher>) -> Result<(), String> {
        let mut work = self.work.lock().unwrap_or_else(|p| p.into_inner());

        if work.launcher.is_some() || work.closing {
            return Err("recording bridge already attached or shutting down".into());
        }
        work.launcher = Some(launcher);
        Ok(())
    }
    fn completed(work: &mut Work, result: Result<Result<(), String>, tokio::task::JoinError>) {
        match result {
            Ok(Ok(())) => work.stats.completed += 1,
            Ok(Err(error)) => {
                work.stats.failed += 1;
                tracing::error!(%error,"automatic recording launch failed");
            }
            Err(error) => {
                work.stats.panicked_or_cancelled += 1;
                tracing::error!(%error,"automatic recording task did not complete");
            }
        }
    }
    pub(crate) fn submit(&self, room: RoomInfo, action: RecordingLaunch) {
        let mut work = self.work.lock().unwrap_or_else(|p| p.into_inner());
        if work.closing {
            work.stats.failed += 1;
            tracing::warn!("automatic recording rejected during server shutdown");
            return;
        }
        while let Some(result) = work.tasks.try_join_next() {
            Self::completed(&mut work, result);
        }
        // No arbitrary fixed in-flight cap: source permits all actual accepted
        // publications. Memory is proportional to real pending worker calls,
        // never to historical completed tracks or a detached unbounded queue.
        let Some(launcher) = work.launcher.clone() else {
            work.stats.failed += 1;
            tracing::error!("automatic recording launcher unavailable");
            return;
        };
        work.tasks.spawn(launcher.launch(room, action));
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
            let work = self.work.lock().unwrap_or_else(|p| p.into_inner());
            if work.closing {
                return Err("server is shutting down".into());
            }
            work.launcher
                .clone()
                .ok_or_else(|| "egress not connected (redis required)".to_string())?
        };
        launcher.launch_room(room, leg).await
    }
    pub(crate) fn close_admission(&self) {
        self.work.lock().unwrap_or_else(|p| p.into_inner()).closing = true;
    }
    pub(crate) async fn drain(&self) {
        self.close_admission();
        let _drain = self.drain_gate.write().await;
        // Keep the JoinSet in the executor even if this waiter is cancelled.
        // Only one drain polls it, and the mutex is released on every Pending.
        std::future::poll_fn(|cx| {
            let mut work = self.work.lock().unwrap_or_else(|p| p.into_inner());
            while let Some(result) = std::task::ready!(work.tasks.poll_join_next(cx)) {
                Self::completed(&mut work, result);
            }
            std::task::Poll::Ready(())
        })
        .await;
    }
    #[cfg(test)]
    fn stats(&self) -> RecordingWorkStats {
        self.work.lock().unwrap_or_else(|p| p.into_inner()).stats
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
        executor.submit(
            room.clone(),
            RecordingLaunch::Participant {
                room_sid: room.sid,
                participant_sid: "PA_owned".into(),
                identity: "human".into(),
                policy: ParticipantRecordingPolicy::default(),
            },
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
