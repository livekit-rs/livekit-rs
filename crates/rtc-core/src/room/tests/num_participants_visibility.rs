//! Go derives the exported room counts in one place: `Room.updateProto`
//! (`pkg/rtc/room.go:1693-1712`) drops every `Hidden()` participant before either count, then sums
//! `!IsDependent()` into `NumParticipants` while applying no dependency filter to `NumPublishers`.
//! Hidden is a separate axis from dependency (`Hidden()` is `grants.Video.Hidden`,
//! `pkg/rtc/participant.go:2082-2084`) yet it gates both fields, so a hidden publisher is exported
//! neither as a participant nor as a publisher.
//! Rust computes the same two fields in `Room::info()`, and every publish of the room is rebuilt from
//! it. What a reader is handed is the publish rather than a fresh derive at the join (`join.rs:227`),
//! the resume (`join.rs:442`), the durable record (`room_task.rs:1404`), the close notice
//! (`mod.rs:527`), either departure notice (`join.rs:676`, pinned by
//! [`aborted_notice_published_snapshot`]) and the join notice (`media_events.rs:556`, pinned by
//! [`joined_notice_published_snapshot`]) -- which is why a departure row carries the last publish rather
//! than the membership at the close: made before the removal when its mark only queues, and by the
//! removal itself when the mark takes the refresh branch (`protoproxy.go:63`), and the join row below the
//! seed rather than the map.
use super::*;

fn with_hidden(mut p: JoinParams) -> JoinParams {
    p.grants.video.hidden = true;
    p
}

fn with_agent_kind(mut p: JoinParams) -> JoinParams {
    p.grants.kind = crate::model::ParticipantKind::Agent;
    p
}

fn with_egress_kind(mut p: JoinParams) -> JoinParams {
    p.grants.kind = crate::model::ParticipantKind::Egress;
    p
}

fn with_agent_grant(mut p: JoinParams) -> JoinParams {
    p.grants.video.agent = true;
    p
}

fn with_recorder_grant(mut p: JoinParams) -> JoinParams {
    p.grants.video.recorder = true;
    p
}

fn with_one_shot(mut p: JoinParams) -> JoinParams {
    p.capabilities.one_shot = true;
    p
}

fn leave(r: &mut Room, p: &Joined, at: Instant) -> Vec<Effect> {
    r.handle_request(
        &p.sid,
        p.generation,
        SessionRequest::Leave {
            reason: DisconnectReason::ClientInitiated,
        },
        at,
    );
    r.take_effects()
}

/// Drive the primary transport up (JOINING -> ACTIVE) and hand back the effects, so the
/// `participant_joined` engine event can be read off the same call.
fn connect_capture(r: &mut Room, p: &Joined, at: Instant) -> Vec<Effect> {
    let transport = transport_of(&r.take_effects(), &p.sid, PcRole::Single);
    r.handle_media_event(
        MediaEvent::TransportConnected {
            participant: p.sid.clone(),
            transport,
        },
        at,
    );
    r.take_effects()
}

/// The `room` object a webhook payload is built from (`webhook/events.rs:45/50`).
fn event_room(effects: &[Effect]) -> Option<RoomInfo> {
    effects.iter().find_map(|e| match e {
        Effect::Event(
            crate::events::EngineEvent::ParticipantJoined { room, .. }
            | crate::events::EngineEvent::ParticipantLeft { room, .. }
            | crate::events::EngineEvent::ParticipantConnectionAborted { room, .. },
        ) => Some(room.clone()),
        _ => None,
    })
}

/// Join a publisher that owns one live audio track, so `is_publisher` is set by the real
/// publication path (`publish.rs:694`).
fn publisher_with_audio(r: &mut Room, at: Instant, who: &str) -> Joined {
    let p = r.join(params(who, 17, true), at).unwrap();
    let transport = transport_of(&r.take_effects(), &p.sid, PcRole::Single);
    r.handle_media_event(
        MediaEvent::TransportConnected {
            participant: p.sid.clone(),
            transport,
        },
        at,
    );
    r.handle_request(
        &p.sid,
        p.generation,
        SessionRequest::AddTrack(add_track(
            "audio",
            TrackKind::Audio,
            TrackSource::Microphone,
        )),
        at,
    );
    r.media_arrives(
        RemoteMedia {
            registration: crate::media_api::PublicationRegistration::Pending,
            receiver_ssrc: None,
            participant: p.sid.clone(),
            transport,
            mid: "1".into(),
            kind: TrackKind::Audio,
            msid_track_id: "audio".into(),
            rids: vec![],
            mime_type: "audio/opus".into(),
        },
        at,
    );
    assert!(r.participants[&p.sid].info.is_publisher);
    r.take_effects();
    p
}

#[test]
fn ordinary_participants_count_and_a_departure_decrements() {
    let (mut r, at) = room();
    let alice = r.join(params("alice", 17, true), at).unwrap();
    let bob = r.join(params("bob", 17, true), at).unwrap();
    r.take_effects();
    assert_eq!(
        r.info().num_participants,
        2,
        "two visible participants are both counted"
    );

    leave(&mut r, &bob, at);
    assert_eq!(
        r.info().num_participants,
        1,
        "a leaving participant drops out of the count"
    );
    let _ = alice;
}

/// Go's own fixture for this shape is `TestHiddenParticipantCounts` (`pkg/rtc/room_test.go:1379-1387`):
/// one visible member plus one hidden member, both publishers, and `updateProto` is required to export
/// `NumParticipants=1`/`NumPublishers=1`. Go stubs `IsPublisher()` on both fakes
/// (`testutils.go:47`, `room_test.go:1382-1383`); the visible member here goes through the real
/// publication path instead, and only the hidden one has the flag set directly.
#[test]
fn a_hidden_participant_is_excluded_from_both_counts() {
    let (mut r, at) = room();
    publisher_with_audio(&mut r, at, "alice");
    let ghost = r.join(with_hidden(params("ghost", 17, true)), at).unwrap();
    r.participants
        .get_mut(&ghost.sid)
        .unwrap()
        .info
        .is_publisher = true;
    r.take_effects();
    assert!(r.participants[&ghost.sid].is_hidden());
    assert!(
        !r.participants[&ghost.sid].is_grant_dependent(),
        "hidden is its own axis; Go does not treat it as dependent"
    );
    assert_eq!(
        r.info().num_participants,
        1,
        "Go skips Hidden() before either count (room.go:1700-1702), so the hidden occupant is not in NumParticipants"
    );
    assert_eq!(
        r.info().num_publishers,
        1,
        "and the same skip precedes NumPublishers, which the dependent filter alone would have left at 2"
    );

    let before = (r.info().num_participants, r.info().num_publishers);
    leave(&mut r, &ghost, at);
    assert_eq!(
        (r.info().num_participants, r.info().num_publishers),
        before,
        "a hidden member was never in either count, so its departure decrements neither"
    );
}

/// The other half of the decision source: `SetPermission` mirrors `permission.Hidden` into the grant
/// (`participant.go:925-941` with `grants.Video.UpdateFromPermission`, `auth/grants.go:484`) and
/// `Hidden()` then reads the grant back (`participant.go:2083`). Rust stores the same mirror
/// (`api.rs:229`, `api.rs:238`), so a member hidden by an admin update -- not by its token -- leaves
/// both counts at the moment the update lands.
#[test]
fn a_participant_hidden_by_a_permission_update_leaves_both_counts() {
    let (mut r, at) = room();
    let alice = publisher_with_audio(&mut r, at, "alice");
    assert_eq!(
        (r.info().num_participants, r.info().num_publishers),
        (1, 1),
        "an ordinary publisher is in both counts before anything hides her"
    );

    let mut permission = r.participants[&alice.sid].info.permission.clone();
    permission.hidden = true;
    r.api_update_participant(
        &"alice".into(),
        "",
        "",
        &BTreeMap::new(),
        Some(permission),
        at,
    )
    .unwrap();
    assert!(
        r.participants[&alice.sid].is_hidden(),
        "the update reaches the grant, which is what the count reads"
    );
    assert_eq!(
        (r.info().num_participants, r.info().num_publishers),
        (0, 0),
        "Go's skip is by Hidden(), so hiding an active publisher empties both fields without any departure"
    );
}

#[test]
fn agent_dispatch_skips_dependent_versions_but_includes_hidden_humans() {
    let (mut r, at) = room();
    let human = r.join(with_hidden(params("human", 17, true)), at).unwrap();
    let dep = r.join(with_recorder_grant(params("recorder", 17, true)), at).unwrap();
    r.participants.get_mut(&dep.sid).unwrap().mark_dirty();
    let targets = r.agent_dispatch_targets();
    assert!(r.participants[&dep.sid].dirty);
    assert_eq!(targets.len(), 1);
    assert_eq!(targets[0].sid, human.sid);
}

#[test]
fn dependent_participants_are_excluded_from_the_count() {
    for (label, shape) in [
        (
            "agent kind",
            with_agent_kind as fn(JoinParams) -> JoinParams,
        ),
        ("egress kind", with_egress_kind),
        ("agent grant", with_agent_grant),
        ("recorder grant", with_recorder_grant),
    ] {
        let (mut r, at) = room();
        r.join(params("alice", 17, true), at).unwrap();
        let dep = r.join(shape(params("dep", 17, true)), at).unwrap();
        r.take_effects();
        assert!(
            r.participants[&dep.sid].is_grant_dependent(),
            "{label}: the fixture really is dependent"
        );
        assert_eq!(
            r.participants.len(),
            2,
            "{label}: a dependent is still a room member"
        );
        assert_eq!(
            r.info().num_participants,
            1,
            "{label}: a dependent must not raise num_participants"
        );
        assert_eq!(
            r.info().num_participants,
            r.participants
                .values()
                .filter(|p| !p.is_grant_dependent())
                .count() as u32,
            "{label}: the count is exactly the non-dependent membership"
        );
    }
}

#[test]
fn a_dependent_publisher_still_counts_towards_num_publishers() {
    let (mut r, at) = room();
    let pub_p = publisher_with_audio(&mut r, at, "publisher");
    assert_eq!(r.info().num_participants, 1);
    assert_eq!(r.info().num_publishers, 1);

    // Go's loop applies the dependent filter to NumParticipants only
    // (`room.go:1703-1708`); `IsPublisher()` is tested unfiltered, the hidden skip being the only
    // thing that precedes it -- and this member is not hidden.
    r.participants.get_mut(&pub_p.sid).unwrap().info.kind = crate::model::ParticipantKind::Egress;
    assert!(r.participants[&pub_p.sid].is_grant_dependent());
    assert_eq!(
        r.info().num_participants,
        0,
        "the now-dependent participant leaves the participant count"
    );
    assert_eq!(
        r.info().num_publishers,
        1,
        "and stays in the publisher count"
    );
}

#[test]
fn a_one_shot_participant_is_still_counted() {
    let (mut r, at) = room();
    let one = r
        .join(with_one_shot(params("one-shot", 17, true)), at)
        .unwrap();
    r.take_effects();
    assert!(
        !r.participants[&one.sid].is_grant_dependent(),
        "Go has no one-shot term in IsDependent, so this is the only predicate the room has"
    );
    assert_eq!(
        r.info().num_participants,
        1,
        "so a one-shot participant is exported in num_participants"
    );
}

/// The exemption half of `IsDependent` is the grants, and only the grants: a publisher whose token
/// says `agent` holds no slot, so a capped room keeps admitting ordinary members until a
/// non-dependent one arrives. Measured against the oracle in `logs/pair` (cell E).
#[test]
fn a_grant_dependent_publisher_holds_no_capacity_slot() {
    let (mut r, at) = room();
    r.info.max_participants = 1;
    r.join(
        with_agent_kind(with_one_shot(params("agent", 17, true))),
        at,
    )
    .unwrap();
    assert_eq!(
        r.info().num_participants,
        0,
        "the agent kind is dependent, so it is outside the count"
    );
    r.join(with_one_shot(params("fixed-source", 17, true)), at)
        .expect("the free slot goes to the next publisher, whoever it is");
    assert_eq!(r.info().num_participants, 1);
    assert_eq!(
        r.join(params("late", 17, true), at).unwrap_err(),
        JoinError::MaxParticipants,
        "and once it is taken the room is full for good members, fixed-source ones included"
    );
}

#[test]
fn the_room_update_reaching_a_client_carries_the_filtered_count() {
    fn counts(effects: &[Effect], to: &ParticipantSid) -> Vec<u32> {
        effects
            .iter()
            .filter_map(|e| match e {
                Effect::Signal {
                    to: t,
                    event: SignalEvent::RoomUpdate(info),
                } if t == to => Some(info.num_participants),
                _ => None,
            })
            .collect()
    }

    // Debounced push: an agent arrival leaves ActiveRecording alone, so Go would refresh
    // the proxy on its interval (`room.go:68`, `protoproxy.go:151-157`) and Rust waits out
    // ROOM_UPDATE_INTERVAL.
    let (mut r, at) = room();
    let alice = r.join(params("alice", 17, true), at).unwrap();
    r.join(with_agent_kind(params("agent", 17, true)), at)
        .unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(6));
    assert_eq!(
        counts(&r.take_effects(), &alice.sid),
        vec![1],
        "the debounced RoomUpdate reports the visible population, not the membership"
    );

    // Immediate push: an egress arrival flips ActiveRecording, which Go pushes at once
    // (`room.go:485-487`), so the filtered count must already hold on that path too.
    let (mut r, at) = room();
    let bob = r.join(params("bob", 17, true), at).unwrap();
    r.join(with_egress_kind(params("egress", 17, true)), at)
        .unwrap();
    let immediate = counts(&r.take_effects(), &bob.sid);
    assert!(
        immediate.iter().any(|c| *c == 1),
        "the immediate RoomUpdate pushed by a recorder arrival is filtered: {immediate:?}"
    );
}

#[test]
fn webhook_room_projections_exclude_dependents_on_join_and_leave() {
    let (mut r, at) = room();
    let alice = r.join(params("alice", 17, true), at).unwrap();
    connect_capture(&mut r, &alice, at);
    let agent = r
        .join(with_agent_kind(params("agent", 17, true)), at)
        .unwrap();

    // The agent's own arrival: the room object the `participant_joined` webhook carries is the last
    // publish, and both joins inside this window marked it without `immediate` (`room.go:485-489`,
    // `protoproxy.go:62-80`), so it is still the creation seed -- a message predating the joiner
    // excludes the dependent either way, so this row grades the grid, not the filter.
    let joined = event_room(&connect_capture(&mut r, &agent, at))
        .expect("an active participant's arrival reaches the engine");
    assert_eq!(
        joined.num_participants, 0,
        "participant_joined carries the published snapshot rather than a fresh count of the map: two \
         members are in the map and neither mark has reached the interval"
    );
    assert_eq!(
        r.info().num_participants,
        1,
        "the dependent filter is not being traded away for that: the live read still drops the agent \
         from a two-member map, which is the number the notice used to carry"
    );

    // Publish the room while both members are present, so the two departure rows below stand on a
    // message that has run the filter rather than on the creation seed.
    r.take_effects();
    r.tick(at + Duration::from_secs(6));
    assert_eq!(
        r.published_room().num_participants,
        1,
        "the interval publish is filtered too: two in the map, one exported"
    );
    r.take_effects();

    // Its departure: excluded from the publish the notice carries, and from the notice with it.
    let left = event_room(&leave(&mut r, &agent, at + Duration::from_secs(7)))
        .expect("departure reaches the engine");
    assert_eq!(
        left.num_participants, 1,
        "an agent leaving changes nothing in the exported count"
    );

    // An ordinary departure does not move it either, because the notice is the room as last published
    // and neither removal republished inside the window (`protoproxy.go:62-80`): what shows the filter
    // is not pinning the value is the publish after them, where the count has emptied.
    let left = event_room(&leave(&mut r, &alice, at + Duration::from_secs(8)))
        .expect("departure reaches the engine");
    assert_eq!(
        left.num_participants, 1,
        "alice is counted by the notice that announces her, exactly as the baseline's close callback \
         counts her from `room.ToProto()` while `room.go:1288`'s removal has not run"
    );
    r.tick(at + Duration::from_secs(14));
    assert_eq!(
        r.published_room().num_participants,
        0,
        "the visible population does empty, on the flush the deferred marks reach"
    );
}

#[test]
fn the_filtered_count_reaches_a_joiner_on_the_next_publish_not_in_its_own_join() {
    fn pushed(r: &mut Room, to: &ParticipantSid) -> Vec<u32> {
        r.take_effects()
            .into_iter()
            .filter_map(|e| match e {
                Effect::Signal {
                    to: t,
                    event: SignalEvent::RoomUpdate(info),
                } if t == *to => Some(info.num_participants),
                _ => None,
            })
            .collect()
    }

    let (mut r, at) = room();
    r.join(with_agent_kind(params("agent", 17, true)), at)
        .unwrap();
    let late = r.join(params("late", 17, true), at).unwrap();
    let effects = r.take_effects();
    let seen = effects
        .iter()
        .find_map(|e| match e {
            Effect::Signal {
                to,
                event: SignalEvent::Join(join),
            } if to == &late.sid => Some(join.room.num_participants),
            _ => None,
        })
        .expect("the joiner gets a JoinResponse carrying the room");
    assert_eq!(
        seen, 0,
        "the join is served the last published snapshot, so nothing about this arrival — filtered \
         or not — is in it yet; [`join_published_room`] owns that ordering"
    );

    r.tick(at + Duration::from_secs(5));
    assert_eq!(
        pushed(&mut r, &late.sid),
        vec![1],
        "the window publishes the visible population: the joiner is counted, the resident agent is \
         not, so the filter is what differentiates 1 from the 2 who are really present"
    );
}

#[test]
fn permission_updates_preserve_signed_agent_membership() {
    for signed in [false, true] {
        let (mut r, now) = room();
        let mut join = params("member", 17, true);
        join.grants.video.agent = signed;
        let joined = r.join(join, now).unwrap();
        r.take_effects();
        let mut requested = r.participants[&joined.sid].info.permission.clone();
        requested.agent = !signed;
        let update = |room: &mut Room, permission| {
            room.api_update_participant(
                &"member".into(),
                "",
                "",
                &BTreeMap::new(),
                Some(permission),
                now,
            )
            .unwrap()
        };
        let unchanged = update(&mut r, requested.clone());
        assert_eq!(unchanged.permission.agent, signed);
        assert!(r.take_effects().is_empty());

        requested.can_subscribe = false;
        let updated = update(&mut r, requested);
        assert!(!updated.permission.can_subscribe);
        assert_eq!(updated.permission.agent, signed);
        assert_eq!(r.participants[&joined.sid].grants.video.agent, signed);
        assert_eq!(r.info().num_participants, u32::from(!signed));
        assert_eq!(r.agent_dispatch_targets().len(), usize::from(!signed));
    }
}
