//! Go repairs a restored room's creation timestamp in `rtc.NewRoom`
//! (`pkg/rtc/room.go:301-305`): when the persisted `Room.creation_time` is zero it stamps
//! the pair with the current time on the *room object*. That stamp is what the idle-close
//! worker measures (`room.go:798` computes `time.Now().Unix() - protoRoom.CreationTime`
//! against `EmptyTimeout`), so a record that never carried a creation time still gets its
//! full empty grace instead of retiring on the next tick. The guard tests the seconds field
//! alone, so a record written before `creation_time_ms` (field 15) existed keeps that field
//! unset, and the room object — hence the CreateRoom reply (`roommanager.go:283`),
//! `JoinResponse.room` (`room.go:1050-1051`) and the webhooks (`roommanager.go:734`) — echoes
//! the pair as stored rather than inventing a millisecond value.

use super::*;

fn restored(creation_time_s: i64, creation_time_ms: i64) -> (Room, Vec<Effect>) {
    let key = RoomKey::new(ProjectId::local(), "r1");
    let mut room = Room::from_bootstrap(
        key,
        Arc::new(test_policy()),
        Arc::new(EchoData),
        &Default::default(),
        Instant::now(),
        RoomInfo {
            sid: RoomSid("RM_restored".into()),
            name: RoomName("r1".into()),
            empty_timeout_s: 300,
            departure_timeout_s: 20,
            max_participants: 0,
            creation_time_s,
            creation_time_ms,
            metadata: String::new(),
            num_participants: 0,
            num_publishers: 0,
            active_recording: false,
            enabled_codecs: vec![],
            version: TimedVersion::default(),
            turn_password: "restored".into(),
        },
    )
    .unwrap();
    let started = room.take_effects();
    (room, started)
}

/// The `room` object a webhook payload is built from (`webhook/events.rs:36`).
fn started_room(effects: &[Effect]) -> RoomInfo {
    effects
        .iter()
        .find_map(|e| match e {
            Effect::Event(crate::events::EngineEvent::RoomStarted { room }) => Some(room.clone()),
            _ => None,
        })
        .expect("the restored generation reports its room")
}

#[test]
fn a_record_without_a_creation_time_keeps_its_empty_grace() {
    let (room, _) = restored(0, 0);
    let info = room.info();
    assert_ne!(
        info.creation_time_s, 0,
        "NewRoom stamps a restored room that carries no creation time (room.go:301-305)"
    );
    assert_ne!(
        info.creation_time_ms, 0,
        "and stamps both fields from the same instant"
    );
    assert!(
        !room.should_close(),
        "the stamped room keeps its 300 s empty grace instead of measuring from the epoch"
    );
}

#[test]
fn a_seconds_only_record_keeps_its_millisecond_field_unset() {
    let stored = 1_600_000_000;
    let (mut room, started) = restored(stored, 0);
    let info = room.info();
    assert_eq!(info.creation_time_s, stored);
    assert_eq!(
        info.creation_time_ms, 0,
        "the guard is on the seconds field, so a record without field 15 gains no value"
    );

    // `room_started` carries the same object (`roommanager.go:734`).
    assert_eq!(started_room(&started).creation_time_s, stored);
    assert_eq!(started_room(&started).creation_time_ms, 0);

    // And so does the joiner's reply (`room.go:1050-1051`).
    let alice = room
        .join(params("alice", 17, true), Instant::now())
        .unwrap();
    let effects = room.take_effects();
    let join = effects
        .iter()
        .find_map(|e| match e {
            Effect::Signal {
                to,
                event: SignalEvent::Join(join),
            } if to == &alice.sid => Some(join.room.clone()),
            _ => None,
        })
        .expect("the joiner receives a JoinResponse carrying the room");
    assert_eq!(join.creation_time_s, stored);
    assert_eq!(join.creation_time_ms, 0);
    assert!(
        !room.should_close(),
        "and the room is still measured from its stored seconds, not the epoch"
    );
}

#[test]
fn a_record_whose_creation_fields_disagree_is_measured_from_seconds() {
    let now_s = crate::util::unix_s();
    // Field 15 arrived long after field 5, so a restored pair can disagree. Go repairs
    // neither field when the seconds one is set (`room.go:301-305`) and measures the idle
    // rule off it (`room.go:798`), which here is far past the empty timeout.
    let (room, _) = restored(now_s - 3600, now_s * 1000);
    let info = room.info();
    assert_eq!(info.creation_time_s, now_s - 3600);
    assert_eq!(info.creation_time_ms, now_s * 1000);
    assert!(
        room.should_close(),
        "an hour-old record retires on its empty grace even though the millisecond field is fresh"
    );
}
