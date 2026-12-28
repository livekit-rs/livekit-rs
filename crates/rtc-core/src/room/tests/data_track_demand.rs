//! The data-track demand channel (`SignalResponse{data_track_demand_update=32}`): what a publisher is
//! told about subscribers for the handles it published.
//!
//! Go owns this state on each `DataTrack` (`pkg/rtc/datatrack.go:56-66`) and reports through
//! `reportDemandLocked` (`:295-307`). Four rules come from the source and are pinned by the u21e wire
//! battery against the sealed v1.14.1 binary (`8a74bad9`):
//!
//! * `StartDemandUpdates` (`:205-211`) is called beside the publish response
//!   (`participant_data_track.go:170`) and reports *unconditionally*, so a fresh handle is told
//!   `has_subscribers: false` even though nothing could have subscribed yet (legs d1a…d9u).
//! * A bind reports `true` inside `AddSubscriber` (`subscriptionmanager.go:1259` → `:169`), which runs
//!   before the subscriber's handle frame (leg d2s: the demand frame led the field-29 frame).
//! * The loss of the last demand arms `DynacastPauseDelay` (`:256-264`, default 5 s from
//!   `config.go:685`) rather than reporting: measured at +5002.5 … +5005.3 ms on legs d3x/d4k/d5l, and
//!   one arm per report (`:256`), so a second unbind cannot stretch the countdown.
//! * `DataTrack.Close()` (`:91-104`) only stops that timer. Unpublishing, a `can_publish_data` revoke
//!   and teardown therefore leave the publisher believing the handle is still watched (legs d8v, d9u:
//!   no frame at all after the handle went away while demand was `true`).

use super::*;

fn publish_data(r: &mut Room, p: &Joined, handle: u32, at: Instant) {
    r.handle_request(
        &p.sid,
        p.generation,
        SessionRequest::PublishDataTrack(data_publish(handle, &format!("dt-{handle}"))),
        at,
    );
}

fn bind_data(r: &mut Room, p: &Joined, track: &TrackSid, subscribe: bool, at: Instant) {
    r.handle_request(
        &p.sid,
        p.generation,
        SessionRequest::DataSubscription(vec![DataTrackSubscriptionUpdate {
            track_sid: track.clone(),
            subscribe,
            target_fps: None,
        }]),
        at,
    );
}

/// `(pub_handle, has_subscribers)` for every demand frame sent to `to`, in order.
fn demand(effects: &[Effect], to: &ParticipantSid) -> Vec<(u32, bool)> {
    signals_to(effects, to)
        .iter()
        .filter_map(|event| match event {
            SignalEvent::DataTrackDemand {
                pub_handle,
                has_subscribers,
            } => Some((*pub_handle, *has_subscribers)),
            _ => None,
        })
        .collect()
}

/// The data-track kinds of one publish, so the frame *order* beside field 27 is graded too. Other
/// publisher-facing frames are skipped: the `ParticipantUpdate` a publish arms is deferred to the next
/// read, so it legitimately lands between one handle's pair and the next.
fn publisher_kinds(effects: &[Effect], to: &ParticipantSid) -> Vec<&'static str> {
    signals_to(effects, to)
        .iter()
        .filter_map(|event| match event {
            SignalEvent::DataTrackPublished(_) => Some("data_track_published"),
            SignalEvent::DataTrackUnpublished(_) => Some("data_track_unpublished"),
            SignalEvent::DataTrackDemand { .. } => Some("data_track_demand"),
            _ => None,
        })
        .collect()
}

fn track_of(r: &Room, publisher: &ParticipantSid, handle: u32) -> TrackSid {
    r.participants[&publisher]
        .info
        .data_tracks
        .iter()
        .find(|t| t.pub_handle == handle)
        .expect("the handle exists")
        .sid
        .clone()
}

/// Go `DataTrack.demandOffTimer` as the room holds it.
fn off_at(r: &Room, publisher: &ParticipantSid, track: &TrackSid) -> Option<Instant> {
    r.participants[&publisher]
        .data_track_demand
        .get(track)
        .and_then(|d| d.off_at)
}

fn room_with_pause(pause: Duration) -> (Room, Instant) {
    let (seed, now) = room();
    let mut policy = (*seed.policy).clone();
    policy.dynacast_pause_delay = pause;
    let mut r = Room::new(
        seed.key.clone(),
        Arc::new(policy),
        Arc::new(EchoData),
        &Default::default(),
        now,
    );
    r.take_effects();
    (r, now)
}

/// A publisher pair: an open session with one published handle, plus a subscriber already in the room.
fn publisher_and_subscriber(r: &mut Room, at: Instant) -> (Joined, Joined, u32, TrackSid) {
    let pub_p = r.join(params("pub", 17, true), at).unwrap();
    activate_data_participant(r, &pub_p.sid, at);
    publish_data(r, &pub_p, 500, at);
    let track = track_of(r, &pub_p.sid, 500);
    let sub = r.join(params("sub", 17, true), at).unwrap();
    activate_data_participant(r, &sub.sid, at);
    r.take_effects();
    (pub_p, sub, 500, track)
}

/// Legs d1a and d7m: one `false` per handle, straight after that handle's field-27 answer, and nobody
/// else in the room hears about it.
#[test]
fn every_published_handle_is_told_it_has_no_subscribers() {
    let (mut r, at) = room();
    let pub_p = r.join(params("pub", 17, true), at).unwrap();
    let watcher = r.join(params("watch", 17, true), at).unwrap();
    activate_data_participant(&mut r, &pub_p.sid, at);
    r.take_effects();

    for handle in [101, 102, 103] {
        publish_data(&mut r, &pub_p, handle, at);
    }
    let effects = r.take_effects();
    assert_eq!(
        publisher_kinds(&effects, &pub_p.sid),
        vec![
            "data_track_published",
            "data_track_demand",
            "data_track_published",
            "data_track_demand",
            "data_track_published",
            "data_track_demand",
        ],
        "`StartDemandUpdates` runs between the response and the publisher marking \
         (`participant_data_track.go:164-171`), so the report follows its own answer"
    );
    assert_eq!(
        demand(&effects, &pub_p.sid),
        vec![(101, false), (102, false), (103, false)]
    );
    assert!(demand(&effects, &watcher.sid).is_empty());
    assert!(
        r.participants[&pub_p.sid]
            .data_track_demand
            .values()
            .all(|d| !d.reported && d.off_at.is_none()),
        "the first report leaves nothing counting down"
    );
}

/// Legs d2s and d3x: the bind reports `true` once, the unbind waits out `DynacastPauseDelay`, and the
/// pause deadline is the tick the runtime must be given.
#[test]
fn a_bind_reports_once_and_the_loss_waits_out_the_pause_delay() {
    let (mut r, at) = room();
    let (pub_p, sub, handle, track) = publisher_and_subscriber(&mut r, at);

    bind_data(&mut r, &sub, &track, true, at);
    assert_eq!(
        demand(&r.take_effects(), &pub_p.sid),
        vec![(handle, true)],
        "`AddSubscriber` reports inside the bind (`datatrack.go:169`, `:248-252`)"
    );
    // A repeat bind is not a repeat report: `!d.hasSubscribers` gates it.
    bind_data(&mut r, &sub, &track, true, at + Duration::from_millis(10));
    assert!(demand(&r.take_effects(), &pub_p.sid).is_empty());

    let unbind = at + Duration::from_secs(1);
    bind_data(&mut r, &sub, &track, false, unbind);
    let effects = r.take_effects();
    assert!(
        demand(&effects, &pub_p.sid).is_empty(),
        "the loss of the last subscriber is not news for five seconds (`datatrack.go:264`)"
    );
    let arm = unbind + Duration::from_secs(5);
    assert_eq!(off_at(&r, &pub_p.sid, &track), Some(arm));
    r.tick(unbind);
    assert!(
        demand(&r.take_effects(), &pub_p.sid).is_empty(),
        "a tick before the deadline reports nothing"
    );
    let quiet = r.tick(arm - Duration::from_millis(1));
    assert!(
        quiet <= arm,
        "the room must wake for its own demand deadline, not after it"
    );
    r.tick(arm);
    assert_eq!(
        demand(&r.take_effects(), &pub_p.sid),
        vec![(handle, false)],
        "the timer fires once the window has run out"
    );
    assert_eq!(off_at(&r, &pub_p.sid, &track), None);
    r.tick(arm + Duration::from_secs(5));
    assert!(
        demand(&r.take_effects(), &pub_p.sid).is_empty(),
        "and does not repeat: the reported value is already false (`:256`)"
    );
}

/// `datatrack.go:248-249`: demand that comes back stops the countdown, so a publisher that never lost
/// its audience for the full window is never told it has no subscribers.
#[test]
fn a_subscriber_that_returns_cancels_the_countdown() {
    let (mut r, at) = room();
    let (pub_p, sub, _handle, track) = publisher_and_subscriber(&mut r, at);
    bind_data(&mut r, &sub, &track, true, at);
    r.take_effects();

    let unbind = at + Duration::from_millis(100);
    bind_data(&mut r, &sub, &track, false, unbind);
    assert_eq!(
        off_at(&r, &pub_p.sid, &track),
        Some(unbind + Duration::from_secs(5))
    );
    let rebind = unbind + Duration::from_secs(2);
    bind_data(&mut r, &sub, &track, true, rebind);
    assert!(
        demand(&r.take_effects(), &pub_p.sid).is_empty(),
        "the bind stops the countdown without re-reporting, because arming never moved the reported \
         value (`datatrack.go:248-252`)"
    );
    assert_eq!(off_at(&r, &pub_p.sid, &track), None);
    r.tick(unbind + Duration::from_secs(6));
    assert!(
        demand(&r.take_effects(), &pub_p.sid).is_empty(),
        "the armed deadline was stopped, so it fires for nobody"
    );
}

/// `datatrack.go:256-263`: `delay <= 0` reports the loss instead of arming, which is the other half of
/// threading `video.dynacast_pause_delay` into the room.
#[test]
fn a_room_without_a_pause_delay_reports_the_loss_at_once() {
    let (mut r, at) = room_with_pause(Duration::ZERO);
    let (pub_p, sub, handle, track) = publisher_and_subscriber(&mut r, at);
    bind_data(&mut r, &sub, &track, true, at);
    r.take_effects();

    bind_data(&mut r, &sub, &track, false, at + Duration::from_millis(10));
    assert_eq!(
        demand(&r.take_effects(), &pub_p.sid),
        vec![(handle, false)],
        "`delay <= 0` reports without a timer (`datatrack.go:260-263`)"
    );
    assert_eq!(off_at(&r, &pub_p.sid, &track), None);
}

/// Legs d4k and d5l: a subscriber that leaves by way of the room -- not by an explicit unsubscribe --
/// arms the same countdown, because Go unbinds its data tracks on close whichever route the close took
/// (`subscriptionmanager.go:175`, `participant.go:4980-4982`).
#[test]
fn a_departing_subscriber_arms_the_pause_countdown() {
    let (mut r, at) = room();
    let (pub_p, sub, handle, track) = publisher_and_subscriber(&mut r, at);
    bind_data(&mut r, &sub, &track, true, at);
    r.take_effects();

    let leave = at + Duration::from_millis(200);
    r.remove_participant(&sub.sid, DisconnectReason::ClientInitiated, false, leave);
    assert_eq!(
        demand(&r.take_effects(), &pub_p.sid),
        Vec::<(u32, bool)>::new(),
        "the publisher is not told the moment the subscriber is gone"
    );
    assert_eq!(
        off_at(&r, &pub_p.sid, &track),
        Some(leave + Duration::from_secs(5))
    );
    r.tick(leave + Duration::from_secs(5));
    assert_eq!(demand(&r.take_effects(), &pub_p.sid), vec![(handle, false)]);
}

/// Legs d8v and d9u: `DataTrack.Close()` stops the countdown and reports nothing, so a handle that
/// disappears while the publisher believes it is watched never gets a `false` frame. Both manager
/// routes (a revoke, a teardown) and the client request route are covered here, and only the request
/// route answers with field 28.
#[test]
fn a_vanished_handle_stops_the_countdown_without_reporting() {
    for (label, unpub) in [
        ("manager", DataUnpub::Manager),
        ("request", DataUnpub::Request { token: 4 }),
    ] {
        let (mut r, at) = room();
        let (pub_p, sub, _handle, track) = publisher_and_subscriber(&mut r, at);
        bind_data(&mut r, &sub, &track, true, at);
        r.take_effects();

        let at2 = at + Duration::from_millis(300);
        let is_request = matches!(unpub, DataUnpub::Request { .. });
        match unpub {
            DataUnpub::Request { token } => {
                r.handle_request(
                    &pub_p.sid,
                    pub_p.generation,
                    SessionRequest::UnpublishDataTrack {
                        token,
                        pub_handle: 500,
                    },
                    at2,
                );
            }
            DataUnpub::Manager => {
                r.remove_published_data_tracks(&pub_p.sid, TrackClose::Announce, at2);
            }
        }
        let effects = r.take_effects();
        assert_eq!(
            demand(&effects, &pub_p.sid),
            Vec::<(u32, bool)>::new(),
            "{label}: no demand frame for a closed track"
        );
        assert_eq!(
            publisher_kinds(&effects, &pub_p.sid)
                .iter()
                .filter(|k| **k == "data_track_unpublished")
                .count(),
            usize::from(is_request),
            "{label}: only the request handler answers with field 28"
        );
        assert!(
            r.participants[&pub_p.sid]
                .data_track_demand
                .get(&track)
                .is_none(),
            "{label}: the state goes with the track"
        );

        // The countdown that was already armed cannot outlive the handle either.
        r.tick(at2 + Duration::from_secs(6));
        assert!(
            demand(&r.take_effects(), &pub_p.sid).is_empty(),
            "{label}: nothing left to report"
        );
    }
}

/// Go `UpDataTrackManager.ResendDataTrackDemand` from `reconnectResponseSentAndFlush`
/// (`participant_signal.go:246-264`): a connection that opens again repeats the last report of every
/// handle, because the frames published while the signal was down are gone. The reference leg could not
/// reach this on the wire -- a signal-only client is closed outright rather than kept for a resume
/// (`participant.go:1685`, `isExpectedToResume: false`) -- so this is the pinned unit-level proof.
#[test]
fn a_resume_repeats_the_last_demand_report() {
    let (mut r, at) = room();
    let (pub_p, sub, handle, track) = publisher_and_subscriber(&mut r, at);
    bind_data(&mut r, &sub, &track, true, at);
    r.take_effects();

    let transport = r.participants[&pub_p.sid].primary;
    r.handle_media_event(
        MediaEvent::TransportConnected {
            participant: pub_p.sid.clone(),
            transport,
        },
        at,
    );
    r.take_effects();
    r.signal_closed(&pub_p.sid, pub_p.generation, at + Duration::from_secs(1));
    r.take_effects();

    let mut resume = params("pub", 17, true);
    resume.reconnect = true;
    let back = r.join(resume, at + Duration::from_secs(2)).unwrap();
    let effects = r.take_effects();
    assert_eq!(back.sid, pub_p.sid);
    assert_eq!(
        demand(&effects, &back.sid),
        vec![(handle, true)],
        "the resend repeats `reported`, it does not re-derive demand"
    );

    // And the value it repeats is the *last report*, not the current demand: bring the countdown down
    // to a `false`, then resume again.
    bind_data(&mut r, &sub, &track, false, at + Duration::from_secs(3));
    r.take_effects();
    r.tick(at + Duration::from_secs(8));
    assert_eq!(
        demand(&r.take_effects(), &back.sid),
        vec![(handle, false)],
        "the pause delay ran out for the handle the subscriber left"
    );
    r.signal_closed(&back.sid, back.generation, at + Duration::from_secs(9));
    r.take_effects();
    let mut again = params("pub", 17, true);
    again.reconnect = true;
    let back2 = r.join(again, at + Duration::from_secs(10)).unwrap();
    assert_eq!(
        demand(&r.take_effects(), &back2.sid),
        vec![(handle, false)],
        "`ResendDemand` repeats `hasSubscribers` (`datatrack.go:229-236`), so a publisher whose demand \
         fell during the outage is told `false` again rather than left believing the old `true`"
    );
}

/// The two resume frames this channel can order: the ReconnectResponse and this field-32 resend.
fn resume_kinds(effects: &[Effect], to: &ParticipantSid) -> Vec<&'static str> {
    signals_to(effects, to)
        .iter()
        .filter_map(|event| match event {
            SignalEvent::Reconnect(_) => Some("reconnect"),
            SignalEvent::DataTrackDemand { .. } => Some("data_track_demand"),
            _ => None,
        })
        .collect()
}

/// The resend is inside `reconnectResponseSentAndFlush`, which the `CanHandleReconnectResponse` early
/// return *calls* rather than skips (`participant_signal.go:213-216, 241-243`). So the client that is served
/// no ReconnectResponse is still told the demand state of its handles -- moving the resend next to the
/// response is the plausible-looking fix this cell rejects.
///
/// The served half grades the opposite direction, and it is the only placement witness the resume path
/// offers: Go writes the response at `:219` and only then reaches `ResendDataTrackDemand()` at `:257`, so the
/// Reconnect frame must lead the field-32 frame. `queued_updates` cannot witness it -- the queue only fills
/// while `!ready`, and a resume clears and restores `ready` inside one synchronous step. Both shapes report
/// into one list so a mutant that breaks one corner cannot hide behind the other's pass.
#[test]
fn the_demand_resend_survives_a_refused_reconnect_response() {
    let mut wrong = vec![];
    for refused in [true, false] {
        let (mut r, at) = room();
        let (pub_p, sub, handle, track) = publisher_and_subscriber(&mut r, at);
        bind_data(&mut r, &sub, &track, true, at);
        r.take_effects();
        let transport = r.participants[&pub_p.sid].primary;
        r.handle_media_event(
            MediaEvent::TransportConnected {
                participant: pub_p.sid.clone(),
                transport,
            },
            at,
        );
        r.take_effects();
        r.signal_closed(&pub_p.sid, pub_p.generation, at + Duration::from_secs(1));
        r.take_effects();

        let mut resume = params("pub", 17, true);
        resume.reconnect = true;
        r.participants.get_mut(&pub_p.sid).unwrap().capabilities.suppress_reconnect_response = refused;
        let back = r.join(resume, at + Duration::from_secs(2)).unwrap();
        assert_eq!(back.sid, pub_p.sid);
        let effects = r.take_effects();
        let want = if refused {
            ["data_track_demand"].as_slice()
        } else {
            ["reconnect", "data_track_demand"].as_slice()
        };
        let kinds = resume_kinds(&effects, &back.sid);
        let rows = demand(&effects, &back.sid);
        if kinds != want || rows != vec![(handle, true)] {
            wrong.push(format!(
                "refused={refused} frames={kinds:?} want={want:?} demand={rows:?} want=[({handle}, true)]"
            ));
        }
    }
    assert!(
        wrong.is_empty(),
        "the refusal drops the response but never the resend, and the response leads it:\n{}",
        wrong.join("\n")
    );
}
