use super::*;
use tokio::sync::mpsc;

fn context(receipt: Arc<()>, room_sid: &str) -> Launch {
    Launch {
        launch_id: 1,
        key: RoomKey::new(rtc_core::ids::ProjectId::local(), "same-name"),
        room_sid: room_sid.into(),
        job: pb::Job {
            id: "AJ_receipt".into(),
            dispatch_id: "AD_same".into(),
            ..Default::default()
        },
        group: WorkerKey {
            agent_name: "receipt-agent".into(),
            namespace: String::new(),
            job_type: 0,
            deployment: String::new(),
        },
        _receipt: receipt,
        // These tests probe the per-dispatch receipt only; the per-launch settle
        // receipt is a throwaway that drops with the Launch (never registered in
        // `launch_settle_receipts`, so no settle is ever reported).
        _settle_receipt: Arc::new(()),
    }
}

#[tokio::test]
async fn real_task_error_panic_abort_and_discovery_drop_release_accepted_receipt() {
    for outcome in ["error", "panic", "abort", "discovery"] {
        let (state, net) = crate::test_support::state().await;
        let (_runtime, rx) = mpsc::channel(1);
        let (_workers, workers) = mpsc::channel(1);
        let (stop, stopped) = watch::channel(false);
        let mut bridge = Bridge::new(
            state.manager.clone(),
            Registry::new(super::super::registry::Limits::default()),
            state.tokens.clone(),
            rx,
            workers,
            stopped,
            super::super::service::ServiceConfig::default(),
            Arc::new(Mutex::new(None)),
        );
        let receipt = Arc::new(());
        let weak = Arc::downgrade(&receipt);
        bridge
            .launch_receipts
            .insert(("RM_old".into(), "AD_same".into()), receipt.clone());
        let work = context(receipt, "RM_old");
        if outcome == "discovery" {
            bridge.discoveries.spawn(async move {
                let _accepted_discovery = work;
            });
        } else {
            bridge.pending.insert(work.job.id.clone(), work.clone());
            let name = outcome.to_owned();
            let task = bridge.tasks.spawn(async move {
                let _accepted_launch = work;
                if name == "panic" {
                    panic!("controlled accepted assignment future panic");
                }
                if name == "abort" {
                    std::future::pending::<()>().await;
                }
                ("AJ_receipt".into(), Err(WorkerError::Closed))
            });
            bridge.task_jobs.insert(task.id(), "AJ_receipt".into());
            if outcome == "abort" {
                task.abort();
            }
        }
        let running = tokio::spawn(bridge.run());
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while weak.strong_count() != 0 { tokio::task::yield_now().await; }
        }).await.expect("actual JoinSet completion/drop must release both task and pending ownership exactly once");
        stop.send(true).unwrap();
        running.await.unwrap();
        assert_eq!(weak.strong_count(), 0);
        state.agents.shutdown().await;
        state.manager.close_all().await;
        net.shutdown();
    }
}

#[tokio::test]
async fn room_sid_scoped_receipts_and_queued_fanout_do_not_cross_same_name_replacement() {
    let (state, net) = crate::test_support::state().await;
    let (_runtime, rx) = mpsc::channel(1);
    let (_workers, workers) = mpsc::channel(1);
    let (_stop, stopped) = watch::channel(false);
    let mut bridge = Bridge::new(
        state.manager.clone(),
        Registry::new(super::super::registry::Limits::default()),
        state.tokens.clone(),
        rx,
        workers,
        stopped,
        super::super::service::ServiceConfig::default(),
        Arc::new(Mutex::new(None)),
    );
    let old = Arc::new(());
    let new = Arc::new(());
    bridge
        .launch_receipts
        .insert(("RM_old".into(), "AD_same".into()), old.clone());
    bridge
        .launch_receipts
        .insert(("RM_new".into(), "AD_same".into()), new.clone());
    bridge.queue.push_back(context(old, "RM_old"));
    bridge.deleted.insert(("RM_old".into(), "AD_same".into()), 1);
    bridge.reap_tombstones();
    assert!(
        bridge
            .deleted
            .contains_key(&("RM_old".into(), "AD_same".into())),
        "accepted queued/discovered fanout is still part of original dispatch launch"
    );
    assert!(
        !bridge
            .deleted
            .contains_key(&("RM_new".into(), "AD_same".into()))
    );
    bridge.queue.clear();
    bridge.reap_tombstones();
    assert!(
        !bridge
            .launch_receipts
            .contains_key(&("RM_old".into(), "AD_same".into()))
    );
    assert!(bridge.dispatch_launch_pending(&"RM_new".into(), "AD_same"));
    drop(new);
    bridge.reap_tombstones();
    assert!(bridge.launch_receipts.is_empty());
    // Shutdown explicitly cancels and joins a still-waiting discovery instead
    // of waiting for an unavailable peer or inheriting it into a new room.
    let receipt = Arc::new(());
    let weak = Arc::downgrade(&receipt);
    bridge
        .launch_receipts
        .insert(("RM_waiting".into(), "AD_waiting".into()), receipt.clone());
    bridge.discoveries.spawn(async move {
        let _owned = receipt;
        std::future::pending::<()>().await;
    });
    _stop.send(true).unwrap();
    tokio::time::timeout(std::time::Duration::from_secs(1), bridge.run())
        .await
        .expect("service shutdown must cancel/join accepted discovery rather than hold forever");
    assert_eq!(weak.strong_count(), 0);
    state.agents.shutdown().await;
    state.manager.close_all().await;
    net.shutdown();
}

#[test]
fn dispatch_listing_keeps_worker_attempt_and_join_state() {
    let job = pb::Job {
        room: Some(pb::Room::default()),
        state: Some(pb::JobState {
            reason: 1,
            attempts: 3,
            first_started_at: 11,
            agent_failed_attempts_ns: 22,
            workers_asked: 5,
            join_reported_at: 33,
            join_abandoned_at: 44,
            ..Default::default()
        }),
        ..Default::default()
    };
    assert_eq!(to_proto(&to_record(&job)).state, job.state);
}
