//! A joiner's own `JoinResponse.room` is the room as last *published*, not a fresh derive.
//! Go builds it at `room.go:1051` from `Room.ToProto()` (`:324-326`), which is
//! `protoProxy.Get()` returning `CloneProto(p.message)` (`protoproxy.go:86-90`). Nothing between
//! the arrival and that line publishes: the recorder flip and the plain mark (`room.go:485-489`)
//! only enqueue (`protoproxy.go:73-78`), and the proxy worker's rebuild reads the participant map
//! under the room's read lock (`room.go:1589-1592`), which `Join` has held as a write lock since
//! `:449` and still holds at `:506`. So the snapshot a joiner is served is *provably* older than
//! its own arrival — and the participant list beside it is live, because
//! `GetOtherParticipantInfo` (`:1052-1057`, `:2351`) walks `r.participants` under that same lock.
//! That asymmetry (live peers, stale counts) is the oracle's, and it is what this module pins.

use super::*;

fn with_recorder(mut p: JoinParams) -> JoinParams {
    p.grants.video.recorder = true;
    p
}

fn with_egress_kind(mut p: JoinParams) -> JoinParams {
    p.grants.kind = crate::model::ParticipantKind::Egress;
    p
}

fn join_effects<'a>(effects: &'a [Effect], to: &ParticipantSid) -> &'a JoinInfo {
    effects
        .iter()
        .find_map(|e| match e {
            Effect::Signal {
                to: t,
                event: SignalEvent::Join(join),
            } if t == to => Some(join.as_ref()),
            _ => None,
        })
        .expect("the joiner receives a JoinResponse carrying the room")
}

fn joined_room(effects: &[Effect], to: &ParticipantSid) -> RoomInfo {
    join_effects(effects, to).room.clone()
}

fn joined_others(effects: &[Effect], to: &ParticipantSid) -> Vec<String> {
    join_effects(effects, to)
        .other_participants
        .iter()
        .map(|p| p.identity.0.clone())
        .collect()
}

fn room_updates(effects: &[Effect], to: &ParticipantSid) -> Vec<RoomInfo> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::Signal {
                to: t,
                event: SignalEvent::RoomUpdate(room),
            } if t == to => Some(room.clone()),
            _ => None,
        })
        .collect()
}

fn pushed_counts(effects: &[Effect], to: &ParticipantSid) -> Vec<u32> {
    room_updates(effects, to)
        .iter()
        .map(|room| room.num_participants)
        .collect()
}

/// Both halves of the oracle's asymmetry in one join: the peer list is the live map, the counts
/// are the cached object, so a joiner is told about an existing peer but not about itself.
#[test]
fn a_joiner_sees_its_peers_live_and_its_own_count_stale() {
    let (mut r, at) = room();
    let viewer = r.join(params("viewer", 17, true), at).unwrap();
    let first = joined_room(&r.take_effects(), &viewer.sid);
    assert_eq!(
        (first.num_participants, first.num_publishers),
        (0, 0),
        "the only snapshot published so far is the seed inside the proxy's constructor"
    );

    let second = r.join(params("second", 17, true), at).unwrap();
    let effects = r.take_effects();
    assert_eq!(
        joined_room(&effects, &second.sid).num_participants,
        0,
        "a plain join marks the proxy dirty without refreshing it (`room.go:489`), so the second \
         joiner is served the same pre-arrival snapshot the first one was"
    );
    assert_eq!(
        joined_others(&effects, &second.sid),
        vec!["viewer".to_string()],
        "while the peer list in that same frame is read live and does carry the resident participant"
    );
    assert_eq!(
        r.info().num_participants,
        2,
        "the room really does hold two; only the snapshot the joiner was served is behind"
    );

    r.tick(at + Duration::from_secs(5));
    assert_eq!(
        pushed_counts(&r.take_effects(), &second.sid),
        vec![2],
        "the window is what publishes both joiners, and it reaches them as a RoomUpdate"
    );
}

/// Not "always the seed": once a publish has happened, a joiner is served that one, and it is still
/// one arrival behind.
#[test]
fn a_joiner_after_a_publish_is_served_that_publish_and_no_more() {
    let (mut r, at) = room();
    let viewer = r.join(params("viewer", 17, true), at).unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(5));
    assert_eq!(
        pushed_counts(&r.take_effects(), &viewer.sid),
        vec![1],
        "the interval publishes the first join"
    );

    let second = r
        .join(params("second", 17, true), at + Duration::from_secs(6))
        .unwrap();
    let own = joined_room(&r.take_effects(), &second.sid);
    assert_eq!(
        (own.num_participants, r.info().num_participants),
        (1, 2),
        "the joiner is served the published count — the one that includes its predecessor and \
         excludes itself"
    );
}

/// The recorder flip is immediate, but "immediate" is the *push*, not the read: the proxy worker
/// cannot rebuild while `Join` holds the room lock, so the recorder's own response still says
/// false, and the next joiner — arriving after that publication — says true.
#[test]
fn a_recorder_is_not_told_about_itself_in_its_own_join_response() {
    for shape in [
        with_recorder as fn(JoinParams) -> JoinParams,
        with_egress_kind,
    ] {
        let (mut r, at) = room();
        let viewer = r.join(params("viewer", 17, true), at).unwrap();
        r.take_effects();

        let rec = r.join(shape(params("recorder", 17, true)), at).unwrap();
        let effects = r.take_effects();
        assert!(r.info().active_recording, "the record itself is flipped");
        assert!(
            !joined_room(&effects, &rec.sid).active_recording,
            "but the snapshot the recorder was served predates its own arrival: fixed Go answers \
             the same way, and the flip reaches the recorder on the immediate RoomUpdate"
        );
        assert!(
            room_updates(&effects, &viewer.sid)
                .iter()
                .any(|room| room.active_recording),
            "which is the immediate mark's whole purpose (`room.go:485-487`, `:1618-1622`)"
        );

        let late = r
            .join(params("late", 17, true), at + Duration::from_secs(1))
            .unwrap();
        assert!(
            joined_room(&r.take_effects(), &late.sid).active_recording,
            "a joiner arriving after that publication is served the flipped snapshot"
        );
    }
}

/// The same ordering for the other immediate mark: `Room.SetMetadata` refreshes at once
/// (`room.go:847-852`), so an API write is inside the snapshot before the next join is served.
/// Together with the recorder case this bounds the read: it lags a *deferred* mark and follows an
/// immediate one, which is exactly what `Get()` returns.
#[test]
fn an_immediate_publish_is_already_in_the_next_joiners_snapshot() {
    let (mut r, at) = room();
    let viewer = r.join(params("viewer", 17, true), at).unwrap();
    assert_eq!(
        joined_room(&r.take_effects(), &viewer.sid).metadata,
        "",
        "the seed the first joiner is served carries no metadata, because the room has none yet"
    );

    r.api_update_metadata("written".into(), at + Duration::from_secs(1));
    let late = r
        .join(params("late", 17, true), at + Duration::from_secs(2))
        .unwrap();
    let own = joined_room(&r.take_effects(), &late.sid);
    assert_eq!(
        own.metadata, "written",
        "the immediate refresh published the metadata before this join was served"
    );
    assert_eq!(
        own.num_participants, 1,
        "and that same rebuild is what finally counted the viewer: the joiner still does not see \
         itself, but it sees everything the room has published"
    );
}
