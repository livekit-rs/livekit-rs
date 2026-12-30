use super::*;
fn registration() -> Registration {
    Registration::from_request("AW_test".into(), 1, &pb::RegisterWorkerRequest::default()).unwrap()
}
fn job() -> pb::Job {
    pb::Job {
        id: "AJ_test".into(),
        room: Some(pb::Room {
            name: "room".into(),
            ..Default::default()
        }),
        ..Default::default()
    }
}
#[test]
fn registration_bounds_identifiers_before_job_type() {
    let boundary = "é".repeat(128);
    let valid = pb::RegisterWorkerRequest {
        agent_name: boundary.clone(),
        namespace: Some(boundary.clone()),
        version: boundary.clone(),
        instance_id: boundary,
        ..Default::default()
    };
    Registration::from_request("w".into(), 1, &valid).unwrap();
    for field in 0..4 {
        let mut request = valid.clone();
        match field {
            0 => request.agent_name.push('x'),
            1 => request.namespace.as_mut().unwrap().push('x'),
            2 => request.version.push('x'),
            _ => request.instance_id.push('x'),
        }
        for kind in [0, 99] {
            request.r#type = kind;
            assert_eq!(
                Registration::from_request("w".into(), 1, &request).unwrap_err(),
                WorkerError::InvalidRegistration(
                    "worker registration strings exceed limits".into()
                )
            );
        }
    }
}

#[test]
fn registration_permissions_and_unknown_type_follow_source() {
    let r = registration();
    assert!(r.permissions.can_publish);
    assert!(r.permissions.can_subscribe);
    assert!(r.permissions.can_publish_data);
    assert!(r.permissions.can_update_metadata);
    let req = pb::RegisterWorkerRequest {
        r#type: 999,
        ..Default::default()
    };
    assert_eq!(
        Registration::from_request("w".into(), 1, &req).unwrap_err(),
        WorkerError::UnknownJobType
    );
    let req = pb::RegisterWorkerRequest {
        allowed_permissions: Some(pb::ParticipantPermission::default()),
        ..Default::default()
    };
    assert!(
        !Registration::from_request("w".into(), 1, &req)
            .unwrap()
            .permissions
            .can_publish
    );
}
#[test]
fn stale_worker_status_does_not_regress_load_or_draining_but_zero_seq_applies() {
    let r = Registry::new(Limits::default());
    let (tx, _) = mpsc::channel(2);
    r.register(registration(), tx).unwrap();
    r.update_worker(
        "AW_test",
        &pb::UpdateWorkerStatus {
            status: Some(1),
            seq: 5,
            load: 0.9,
            draining: true,
            ..Default::default()
        },
    )
    .unwrap();
    r.update_worker(
        "AW_test",
        &pb::UpdateWorkerStatus {
            status: Some(0),
            seq: 4,
            load: 0.1,
            draining: false,
            ..Default::default()
        },
    )
    .unwrap();
    {
        let s = r.inner.lock().unwrap();
        let w = &s.workers["AW_test"];
        assert_eq!(w.status, 1);
        assert_eq!(w.load, 0.9);
        assert!(w.draining);
    }
    r.update_worker(
        "AW_test",
        &pb::UpdateWorkerStatus {
            status: Some(0),
            seq: 0,
            load: 0.1,
            ..Default::default()
        },
    )
    .unwrap();
    let s = r.inner.lock().unwrap();
    let w = &s.workers["AW_test"];
    assert_eq!(w.status, 0);
    assert_eq!(w.status_seq, 5);
    assert_eq!(w.load, 0.1);
    assert!(!w.draining);
}
#[tokio::test]
async fn missing_room_is_rejected_before_worker_signalling() {
    let registry = Registry::new(Limits::default());
    let (tx, mut rx) = mpsc::channel(1);
    registry.register(registration(), tx).unwrap();
    let mut invalid = job();
    invalid.room = None;
    let result = registry
        .assign("AW_test", invalid, 100, |_, _, _| unreachable!())
        .await;
    assert!(matches!(result, Err(WorkerError::InvalidJob)));
    assert!(matches!(rx.try_recv(), Err(mpsc::error::TryRecvError::Empty)));
}

#[tokio::test]
async fn availability_accept_then_assignment_registers_running_before_worker_updates_and_ends_only_on_real_update()
 {
    let r = Registry::new(Limits::default());
    let (tx, mut rx) = mpsc::channel(2);
    r.register(registration(), tx).unwrap();
    let copy = r.clone();
    let task = tokio::spawn(async move {
        copy.assign_from(
            AssignmentSource::JobRequest,
            "AW_test",
            job(),
            100,
            |_, _, _| Ok("unit-test-token-factory".into()),
        )
        .await
    });
    let offer = rx.recv().await.unwrap();
    assert!(matches!(
        offer.message.message,
        Some(pb::server_message::Message::Availability(_))
    ));
    let _ = offer.written.send(Ok(()));
    assert_eq!(
        r.job_state("AW_test", "AJ_test").unwrap_err(),
        WorkerError::JobNotFound
    );
    r.availability(
        "AW_test",
        pb::AvailabilityResponse {
            job_id: "AJ_test".into(),
            available: true,
            participant_identity: "agent".into(),
            ..Default::default()
        },
    )
    .unwrap();
    let assignment = rx.recv().await.unwrap();
    assert!(matches!(
        assignment.message.message,
        Some(pb::server_message::Message::Assignment(_))
    ));
    assert!(r.job_state("AW_test", "AJ_test").is_ok());
    assert_eq!(r.worker_for_job("AJ_test"), None);
    let _ = assignment.written.send(Ok(()));
    let state = task.await.unwrap().unwrap();
    assert_eq!(state.status, 1);
    assert_eq!(state.participant_identity, "agent");
    assert_eq!(r.worker_for_job("AJ_test").as_deref(), Some("AW_test"));
    assert_eq!(r.job_state("AW_test", "AJ_test").unwrap().status, 1);
    let end = r
        .update_job(
            "AW_test",
            &pb::UpdateJobStatus {
                job_id: "AJ_test".into(),
                status: 2,
                error: String::new(),
                join_timing: None,
            },
            500,
        )
        .unwrap();
    assert_eq!(end.ended_at, 500);
    assert_eq!(r.worker_for_job("AJ_test"), None);
    assert_eq!(
        r.job_state("AW_test", "AJ_test").unwrap_err(),
        WorkerError::JobNotFound
    );
}
#[tokio::test]
async fn disconnect_cancels_pending_availability_without_creating_running_job() {
    let r = Registry::new(Limits::default());
    let (tx, mut rx) = mpsc::channel(1);
    r.register(registration(), tx).unwrap();
    let copy = r.clone();
    let task = tokio::spawn(async move {
        copy.assign("AW_test", job(), 100, |_, _, _| {
            panic!("no acceptance must not mint token")
        })
        .await
    });
    let offer = rx.recv().await.unwrap();
    let _ = offer.written.send(Ok(()));
    assert!(r.disconnect("AW_test").is_empty());
    assert_eq!(task.await.unwrap().unwrap_err(), WorkerError::Closed);
    assert!(r.registration("AW_test").is_none());
}
#[tokio::test]
async fn abort_while_assignment_queue_backpressured_rolls_back_unsent_running_state() {
    let r = Registry::new(Limits::default());
    let (tx, mut rx) = mpsc::channel(1);
    let fill = tx.clone();
    r.register(registration(), tx).unwrap();
    let copy = r.clone();
    let task = tokio::spawn(async move {
        copy.assign("AW_test", job(), 100, |_, _, _| {
            Ok("unit-test-token-factory".into())
        })
        .await
    });
    let offer = rx.recv().await.unwrap();
    let _ = offer.written.send(Ok(()));
    let (written, _receipt) = oneshot::channel();
    fill.send(Outbound {
        message: pb::ServerMessage::default(),
        written,
    })
    .await
    .unwrap();
    r.availability(
        "AW_test",
        pb::AvailabilityResponse {
            job_id: "AJ_test".into(),
            available: true,
            ..Default::default()
        },
    )
    .unwrap();
    for _ in 0..100 {
        if r.job_state("AW_test", "AJ_test").is_ok() {
            break;
        }
        tokio::task::yield_now().await;
    }
    assert!(r.job_state("AW_test", "AJ_test").is_ok());
    task.abort();
    let _ = task.await;
    assert_eq!(
        r.job_state("AW_test", "AJ_test").unwrap_err(),
        WorkerError::JobNotFound
    );
}
#[test]
fn source_weighted_selection_uses_available_status_and_does_not_mistake_draining_for_full() {
    let r = Registry::new(Limits::default());
    let (tx, _) = mpsc::channel(2);
    r.register(registration(), tx).unwrap();
    let mut second = registration();
    second.worker_id = "AW_second".into();
    let (tx, _) = mpsc::channel(2);
    r.register(second, tx).unwrap();
    r.update_worker(
        "AW_test",
        &pb::UpdateWorkerStatus {
            load: 0.2,
            draining: true,
            ..Default::default()
        },
    )
    .unwrap();
    r.update_worker(
        "AW_second",
        &pb::UpdateWorkerStatus {
            load: 0.8,
            ..Default::default()
        },
    )
    .unwrap();
    let key = registration().key;
    assert_eq!(r.select(&key, &Default::default(), 0.1).unwrap(), "AW_test");
    assert_eq!(
        r.select(&key, &Default::default(), 0.9).unwrap(),
        "AW_second"
    );
    r.update_worker(
        "AW_test",
        &pb::UpdateWorkerStatus {
            status: Some(1),
            load: 0.2,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        r.select(&key, &Default::default(), 0.1).unwrap(),
        "AW_second"
    );
    r.update_worker(
        "AW_second",
        &pb::UpdateWorkerStatus {
            load: 1.,
            ..Default::default()
        },
    )
    .unwrap();
    assert_eq!(
        r.select(&key, &Default::default(), 0.1).unwrap_err(),
        WorkerError::NoCapacity
    );
}

/// Drives one `assign` to the point where the worker answers availability, mirroring the
/// order in `availability_accept_then_assignment_registers_running_before_worker_updates_and_ends_only_on_real_update`.
async fn offer_one(
    copy: &Registry,
    job: pb::Job,
    now_ns: i64,
) -> tokio::task::JoinHandle<Result<pb::JobState, WorkerError>> {
    let copy = copy.clone();
    tokio::spawn(async move {
        copy.assign("AW_test", job, now_ns, |_, _, _| {
            Ok("unit-test-token-factory".into())
        })
        .await
    })
}

/// `pkg/agent/worker.go:492-561`: a fresh attempt stamps StartedAt with this node's clock
/// and then measures AcceptedAt and AssignedAt as offsets from it, so a retry whose
/// StartedAt came from a node with a faster clock still orders its own attempt
/// (`advance`, `:76-78`). The skew here is minutes, not nanoseconds: a few hundred ns of
/// real elapsed time would otherwise let a stamp taken from this node's clock clear a
/// `>= StartedAt` bound by accident.
#[tokio::test]
async fn assign_stamps_the_attempt_times_relative_to_started_at() {
    let r = Registry::new(Limits::default());
    let (tx, mut rx) = mpsc::channel(2);
    r.register(registration(), tx).unwrap();
    // a previous attempt written by a node ahead of this clock
    let carried = 5_000_000_000_000;
    let task = offer_one(
        &r,
        pb::Job {
            state: Some(pb::JobState {
                started_at: carried,
                updated_at: carried,
                accepted_at: carried - 100_000_000_000,
                assigned_at: carried - 50_000_000_000,
                ..Default::default()
            }),
            ..job()
        },
        100,
    )
    .await;
    let offer = rx.recv().await.unwrap();
    let offered = match offer.message.message {
        Some(pb::server_message::Message::Availability(req)) => req.job.unwrap().state.unwrap(),
        other => panic!("expected an availability request, got {other:?}"),
    };
    assert_eq!(
        offered.started_at,
        carried + 1,
        "advance(5e12, 100) orders the retry after the attempt it replaces"
    );
    assert_eq!(
        offered.accepted_at, 0,
        "a retry carries no previous attempt's times"
    );
    assert_eq!(offered.assigned_at, 0, "worker.go:500-501");
    assert_eq!(
        offered.updated_at,
        carried + 1,
        "UpdatedAt advances too (worker.go:495)"
    );
    let _ = offer.written.send(Ok(()));
    r.availability(
        "AW_test",
        pb::AvailabilityResponse {
            job_id: "AJ_test".into(),
            available: true,
            participant_identity: "agent".into(),
            ..Default::default()
        },
    )
    .unwrap();
    let assignment = rx.recv().await.unwrap();
    let _ = assignment.written.send(Ok(()));
    let state = task.await.unwrap().unwrap();
    assert!(
        state.accepted_at > carried && state.accepted_at < carried + 10_000_000_000,
        "AcceptedAt is StartedAt plus the elapsed offer (worker.go:526), not this node's \
         clock (now_ns=100), got {}",
        state.accepted_at
    );
    assert!(
        state.assigned_at >= state.accepted_at,
        "AssignedAt is measured after the token mint (worker.go:561), got {}",
        state.assigned_at
    );
    assert!(
        state.assigned_at < carried + 10_000_000_000,
        "AssignedAt stays an offset from the attempt, bounded by AssignJobTimeout \
         (worker.go:561, :102), got {}",
        state.assigned_at
    );
    assert_eq!(state.ended_at, 0, "the attempt is running");
}

/// The terminate branch ends the attempt without ever accepting it
/// (`worker.go:515-519`), and the end stamp follows StartedAt, not this node's clock.
#[tokio::test]
async fn terminate_ends_the_attempt_without_accept_or_assignment() {
    let r = Registry::new(Limits::default());
    let (tx, mut rx) = mpsc::channel(1);
    r.register(registration(), tx).unwrap();
    let task = offer_one(&r, job(), 100).await;
    let offer = rx.recv().await.unwrap();
    let _ = offer.written.send(Ok(()));
    r.availability(
        "AW_test",
        pb::AvailabilityResponse {
            job_id: "AJ_test".into(),
            terminate: true,
            ..Default::default()
        },
    )
    .unwrap();
    let state = task.await.unwrap().unwrap();
    assert_eq!(state.status, 2);
    assert_eq!(state.accepted_at, 0);
    assert_eq!(state.assigned_at, 0);
    assert_eq!(
        state.ended_at, 101,
        "advance(StartedAt=100, 100) ends strictly after the attempt (worker.go:517)"
    );
}

/// `worker.go:686,696-697`: an update that arrives with a clock behind the attempt moves
/// neither UpdatedAt nor EndedAt backwards.
#[tokio::test]
async fn update_job_never_regresses_the_attempt_clock() {
    let r = Registry::new(Limits::default());
    let (tx, mut rx) = mpsc::channel(2);
    r.register(registration(), tx).unwrap();
    let task = offer_one(&r, job(), 900).await;
    let offer = rx.recv().await.unwrap();
    let _ = offer.written.send(Ok(()));
    r.availability(
        "AW_test",
        pb::AvailabilityResponse {
            job_id: "AJ_test".into(),
            available: true,
            ..Default::default()
        },
    )
    .unwrap();
    let assignment = rx.recv().await.unwrap();
    let _ = assignment.written.send(Ok(()));
    let running = task.await.unwrap().unwrap();
    assert_eq!(running.started_at, 900);
    let end = r
        .update_job(
            "AW_test",
            &pb::UpdateJobStatus {
                job_id: "AJ_test".into(),
                status: 3,
                error: "failed".into(),
                join_timing: None,
            },
            500,
        )
        .unwrap();
    assert_eq!(end.updated_at, 901, "advance(900, 500) (worker.go:686)");
    assert_eq!(end.ended_at, 901, "advance(StartedAt, 500) (worker.go:697)");
}
