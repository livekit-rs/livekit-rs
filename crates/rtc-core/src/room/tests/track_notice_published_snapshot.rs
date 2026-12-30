//! The `room` object inside a track notice is the room **as last published**, under
//! `room.enable_full_room_in_webhooks` -- and this module exists because the engine was answering that question
//! with the live room instead.
//!
//! Go reaches the object from one branch: `participantTelemetryListener.eventRoom()` returns
//! `l.room.ToProto()` when the leaf is set and a hand-built `&livekit.Room{Sid, Name}` when it is not
//! (`pkg/rtc/room.go:2045-2054`). `ToProto` is `protoProxy.Get()` (`:324-326`), which clones the cached message
//! and never recomputes it (`utils/protoproxy.go:86-90`); the cache moves only when the proxy's worker runs
//! `updateProto`, and that happens on the five-second cadence (`:142-160`) or when a mark finds the interval
//! spent (`:62-80`). So the room a publication announces is whatever the room last published, and a track event
//! itself advances nothing: `onTrackPublished`/`onTrackUnpublished` mark the proxy at `room.go:1228-1229` with
//! `immediate=false`, and the publish path does not otherwise touch it.
//!
//! The Rust engine derived. `webhook_room()` called `Room::info()` on the full-room branch, so a publication
//! landing inside the window carried the member the baseline had not published yet -- `numParticipants: 1`,
//! `numPublishers: 1`, both absent from the oracle's body because a default `uint32` is not marshalled. The rows
//! below pin the snapshot rule (the join response at `join.rs:227`, the resume at `:442`, the durable record and
//! the close notice already stand on it) and the one figure that separates *stale* from *empty*: at the moment the
//! notice is built, `info()` counts the member and the publication set its publisher flag.
//!
//! Two of these rows are the same room read on either side of the interval, which is what makes the pair a
//! statement about cadence rather than about counting: inside it, a notice carries the creation seed
//! (`mod.rs:278-281`, mirroring `protoproxy.go:55`); past it, the notice carries the arrival the window published
//! and *still* not the publisher flag the publication itself set.

use super::*;

/// A room whose config asks for the whole room object in its track webhooks: the leaf the wire leg arms this
/// round, written into the same config file both engines read.
fn room_full() -> (Room, Instant) {
    let now = Instant::now();
    let mut policy = test_policy();
    policy.enable_full_room_in_webhooks = true;
    let mut room = Room::new(
        RoomKey::new(ProjectId::local(), "r1"),
        Arc::new(policy),
        Arc::new(EchoData),
        &Default::default(),
        now,
    );
    let started = room.take_effects();
    assert!(matches!(
        started.as_slice(),
        [Effect::Event(
            crate::events::EngineEvent::RoomStarted { .. }
        )]
    ));
    (room, now)
}

/// A member that reached ACTIVE with a live transport, without publishing anything. Its transport is returned
/// because the publication that follows has to arrive on it.
fn arrive(r: &mut Room, who: &str, at: Instant) -> (Joined, TransportId) {
    let p = r.join(params(who, 17, true), at).unwrap();
    let transport = transport_of(&r.take_effects(), &p.sid, PcRole::Single);
    r.handle_media_event(
        MediaEvent::TransportConnected {
            participant: p.sid.clone(),
            transport,
        },
        at,
    );
    r.take_effects();
    (p, transport)
}

fn publish(r: &mut Room, p: &Joined, transport: TransportId, at: Instant) -> Vec<Effect> {
    r.handle_request(
        &p.sid,
        p.generation,
        SessionRequest::AddTrack(add_track("audio", TrackKind::Audio, TrackSource::Microphone)),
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
    r.take_effects()
}

fn stop(r: &mut Room, p: &Joined, track: TrackSid, at: Instant) -> Vec<Effect> {
    r.handle_media_event(
        MediaEvent::RemoteMediaStopped {
            transport: r.participants[&p.sid].publish_transport(),
            participant: p.sid.clone(),
            track_sid: track,
        },
        at,
    );
    r.take_effects()
}

fn counts(room: &RoomInfo) -> (u32, u32) {
    (room.num_participants, room.num_publishers)
}

/// The one publication notice, with its track -- named apart from the unpublish so a row cannot silently move
/// between the two families and still pass.
fn published(effects: &[Effect]) -> (RoomInfo, TrackInfo) {
    let mut found = effects.iter().filter_map(|e| match e {
        Effect::Event(crate::events::EngineEvent::TrackPublished {
            room, track, ..
        }) => Some((room.clone(), track.clone())),
        _ => None,
    });
    let first = found
        .next()
        .expect("a publication is announced to the engine once");
    assert!(
        found.next().is_none(),
        "one arriving track produces one `track_published` notice"
    );
    first
}

fn unpublished(effects: &[Effect]) -> RoomInfo {
    let mut found = effects.iter().filter_map(|e| match e {
        Effect::Event(crate::events::EngineEvent::TrackUnpublished { room, .. }) => {
            Some(room.clone())
        }
        _ => None,
    });
    let first = found
        .next()
        .expect("a stopped track is announced to the engine once");
    assert!(
        found.next().is_none(),
        "one `RemoteMediaStopped` produces one `track_unpublished` notice"
    );
    first
}

/// The case the wire leg measures, and the one the fix is named for: a publication answered inside the interval
/// carries the seed, not the room as it stands.
#[test]
fn a_track_notice_inside_the_window_carries_the_last_published_room() {
    let (mut r, at) = room_full();
    let (p, transport) = arrive(&mut r, "pub", at);
    let effects = publish(&mut r, &p, transport, at);
    let (notice, _) = published(&effects);

    assert_eq!(
        counts(&r.info()),
        (1, 1),
        "the room is not empty at the moment the notice is built -- the member is in the roster and the \
         publication path, not the join, set its publisher flag"
    );
    assert_eq!(
        counts(&notice),
        (0, 0),
        "the notice serves the snapshot the room last published, which is the seed taken at construction: \
         neither the join's mark (`join.rs:256`) nor the publication's (`publish.rs:823`) found the interval \
         spent, so neither advanced it"
    );
    assert_eq!(
        counts(&notice),
        counts(&r.published_room()),
        "the track notice reads the same message as the join response, the resume and the durable record -- \
         one more reader of one snapshot, which is the whole claim of the hunk"
    );

    // The bound, in the same run: the mark is spent late rather than never.
    r.tick(at + Duration::from_secs(6));
    assert_eq!(
        counts(&r.published_room()),
        (1, 1),
        "reading the snapshot is not freezing it -- past the interval the deferred mark flushes \
         (`protoproxy.go:65`) and the room the next notice serves counts the member"
    );
}

/// Which publish a notice stands on, rather than "one behind it": past the interval the arrival is inside the
/// snapshot, and the publisher flag the publication itself sets is still not. This is the row that separates a
/// stale read from a broken counter, and it is what the leg's dwelled arm files.
#[test]
fn a_track_notice_after_the_window_carries_the_publish_the_window_made() {
    let (mut r, at) = room_full();
    let (p, transport) = arrive(&mut r, "pub", at);
    r.tick(at + Duration::from_secs(6));
    assert_eq!(
        counts(&r.published_room()),
        (1, 0),
        "the window published the arrival and nothing else: `is_publisher` belongs to the publication, which \
         has not happened yet"
    );

    let at2 = at + Duration::from_secs(6);
    let effects = publish(&mut r, &p, transport, at2);
    let (notice, _) = published(&effects);
    assert_eq!(
        counts(&notice),
        (1, 0),
        "the notice carries the member the window published and not the flag this publication set -- the \
         publication's own mark is non-immediate and lands against a snapshot five seconds younger than the \
         interval (`publish.rs:823`, `room.go:1228-1229`)"
    );
    assert_eq!(
        counts(&r.info()),
        (1, 1),
        "and the difference is the read, not the room"
    );
}

/// The second family the same branch serves. An unpublish removes media and keeps the member: the roster still
/// holds the publisher and `is_publisher` is sticky (`publish.rs:882-883`), so the live room and the served one
/// differ on both keys inside the window.
#[test]
fn an_unpublish_notice_inside_the_window_stands_on_the_same_snapshot() {
    let (mut r, at) = room_full();
    let (p, transport) = arrive(&mut r, "pub", at);
    let (_, track) = published(&publish(&mut r, &p, transport, at));
    let notice = unpublished(&stop(&mut r, &p, track.sid.clone(), at));

    assert_eq!(
        counts(&r.info()),
        (1, 1),
        "the member is still in the room and still a publisher: retiring a track does not move either count"
    );
    assert_eq!(
        counts(&notice),
        (0, 0),
        "`track_unpublished` is served from the snapshot like its sibling, and the snapshot is the seed"
    );
}

/// The branch this round did not move, graded so that the hunk cannot have leaked into it. With the leaf off,
/// Go builds the room object by hand (`room.go:2050-2053`) and the engine mirrors it
/// (`lk-compat/src/convert/models.rs:321-327`): identity, and nothing that could be a cadence figure.
#[test]
fn the_minimal_branch_still_carries_no_occupancy_at_all() {
    let (mut r, at) = room();
    let (p, transport) = arrive(&mut r, "pub", at);
    let (notice, _) = published(&publish(&mut r, &p, transport, at));

    assert_eq!(
        (counts(&notice), notice.metadata.clone(), notice.active_recording),
        ((0, 0), String::new(), false),
        "the minimal room carries no counts, no metadata and no recording flag, whatever the room holds"
    );
    assert_eq!(
        counts(&r.info()),
        (1, 1),
        "which is a statement about the branch rather than about the room -- the same publication, live, \
         counts the member"
    );
    assert!(
        !notice.sid.0.is_empty() && notice.name.0 == "r1",
        "identity survives the pruning, which is the only thing the branch is asked to serve"
    );
}
