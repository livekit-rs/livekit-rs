//! The `RoomUpdate` a *resuming* participant is served is the room as last published, not a fresh
//! derive. Go's resume entry is `RoomManager.StartSession` under `pi.Reconnect`
//! (`pkg/service/roommanager.go:330-395`), which calls `Room.ResumeParticipant` (`:373`); that
//! function sends `p.SendRoomUpdate(r.ToProto())` (`pkg/rtc/room.go:599`), and `ToProto()` is
//! `protoProxy.Get()` (`room.go:324-326`), a clone of the cached message (`protoproxy.go:86-90`).
//! The read is therefore provably not fresh: every `MarkDirty` in the package sits at `room.go:487`,
//! `:489`, `:851`, `:1229`, `:1457` — none of them inside `ResumeParticipant` (`:550-613`) — so the
//! resume cannot have published anything itself, and a change that arrived on a debounced mark since
//! the last *changed* push is not in the object the resuming client is given. The peer list beside it
//! is live, because the `SendParticipantUpdate` just above reads
//! `toParticipants(r.GetParticipants())` (`:594-597`), which walks the map. That asymmetry is the
//! oracle's, and it is what this module pins: `join.rs` reads `self.published_room()` at the resume,
//! exactly as it does at the join (`join.rs:226`, pinned by [`join_published_room`]).

use super::*;

fn resume_params(identity: &str) -> JoinParams {
    let mut p = params(identity, 17, false);
    p.reconnect = true;
    p
}

fn with_recorder(mut p: JoinParams) -> JoinParams {
    p.grants.video.recorder = true;
    p
}

/// Bring a session's ICE up so a signal close retires the socket without retiring the participant
/// (`join.rs:503-507`): a resumer has to still be in the room to resume into it.
fn connect_transport(r: &mut Room, sid: &ParticipantSid, now: Instant) {
    let effects = r.take_effects();
    let transport = transport_of(&effects, sid, PcRole::Publisher);
    r.handle_media_event(
        MediaEvent::TransportConnected {
            participant: sid.clone(),
            transport,
        },
        now,
    );
    r.take_effects();
}

fn served_room(effects: &[Effect], to: &ParticipantSid) -> RoomInfo {
    effects
        .iter()
        .find_map(|e| match e {
            Effect::Signal {
                to: t,
                event: SignalEvent::RoomUpdate(room),
            } if t == to => Some(room.clone()),
            _ => None,
        })
        .expect("the resumed participant is sent a RoomUpdate (`room.go:599`)")
}

fn identities_in_updates(effects: &[Effect], to: &ParticipantSid) -> Vec<String> {
    let mut out = Vec::new();
    for e in effects {
        if let Effect::Signal {
            to: t,
            event: SignalEvent::ParticipantUpdate(infos),
        } = e
            && t == to
        {
            out.extend(infos.iter().map(|p| p.identity.0.clone()));
        }
    }
    out
}

/// The seed case, before any window has run: a resumer is served the object the proxy was
/// constructed with, so it is not even told about itself.
#[test]
fn a_resume_before_the_first_window_is_served_the_seed() {
    let (mut r, at) = room();
    let alice = r.join(params("alice", 17, false), at).unwrap();
    connect_transport(&mut r, &alice.sid, at);
    r.signal_closed(&alice.sid, alice.generation, at + Duration::from_secs(1));
    r.take_effects();
    assert_eq!(
        r.info().num_participants,
        1,
        "the room does hold alice: a signal close retires the socket, not the participant"
    );

    r.join(resume_params("alice"), at + Duration::from_secs(2))
        .unwrap();
    let served = served_room(&r.take_effects(), &alice.sid);
    assert_eq!(
        (served.num_participants, served.num_publishers),
        (0, 0),
        "the only snapshot published so far is the seed inside the proxy's constructor \
         (`protoproxy.go:55`), and a resume publishes nothing of its own"
    );
}

/// The lagging half, measured against a publish that did happen: the resume is served the count as
/// of the last changed push, while a plain join during the outage is still only a dirty mark.
#[test]
fn a_resume_lags_a_change_that_the_interval_has_not_published_yet() {
    let (mut r, at) = room();
    let alice = r.join(params("alice", 17, false), at).unwrap();
    connect_transport(&mut r, &alice.sid, at);
    r.join(params("bob", 17, false), at).unwrap();
    r.take_effects();
    r.tick(at + Duration::from_secs(5));
    assert_eq!(
        served_room(&r.take_effects(), &alice.sid).num_participants,
        2,
        "the window published both members while alice's signal was still up"
    );

    r.signal_closed(&alice.sid, alice.generation, at + Duration::from_secs(6));
    r.join(params("carol", 17, false), at + Duration::from_secs(7))
        .unwrap();
    r.take_effects();
    assert_eq!(
        r.info().num_participants,
        3,
        "the room has three members by the time alice arrives again"
    );

    let resumed = r
        .join(resume_params("alice"), at + Duration::from_secs(8))
        .unwrap();
    assert!(resumed.resumed);
    let effects = r.take_effects();
    let served = served_room(&effects, &alice.sid);
    assert_eq!(
        served.num_participants, 2,
        "a plain join marks the proxy dirty without refreshing it (`room.go:489`), so alice is \
         served the two-member snapshot the interval last published, not the three that exist"
    );
    assert!(
        identities_in_updates(&effects, &alice.sid).contains(&"carol".to_string()),
        "yet the peer list in that same resume carries carol: `room.go:594-597` reads the live map, \
         so the oracle's asymmetry is between those two frames rather than inside either"
    );

    r.tick(at + Duration::from_secs(10));
    assert_eq!(
        served_room(&r.take_effects(), &alice.sid).num_participants,
        3,
        "the window is what tells alice about the third member, on both engines"
    );
}

/// The bound on the staleness: an immediate publish is inside the served snapshot, a deferred one is
/// not, and both hold in the same resume. Together with the case above this is `Get()` rather than
/// "one behind".
#[test]
fn a_resume_carries_the_immediate_publishes_and_skips_the_deferred_one() {
    let (mut r, at) = room();
    let alice = r.join(params("alice", 17, false), at).unwrap();
    connect_transport(&mut r, &alice.sid, at);
    r.signal_closed(&alice.sid, alice.generation, at + Duration::from_secs(1));
    r.join(params("bob", 17, false), at + Duration::from_secs(2))
        .unwrap();
    r.api_update_metadata("written".into(), at + Duration::from_secs(3));
    r.join(
        with_recorder(params("rec", 17, false)),
        at + Duration::from_secs(4),
    )
    .unwrap();
    assert!(
        r.info().active_recording,
        "the recorder grant is applied to the room"
    );
    r.join(params("carol", 17, false), at + Duration::from_secs(5))
        .unwrap();
    r.take_effects();
    assert_eq!(
        r.info().num_participants,
        3,
        "alice, bob and carol are members; the recorder is grant-dependent and never counted"
    );

    r.join(resume_params("alice"), at + Duration::from_secs(6))
        .unwrap();
    let served = served_room(&r.take_effects(), &alice.sid);
    assert_eq!(
        (served.metadata.as_str(), served.active_recording),
        ("written", true),
        "both immediate publishes — the metadata write (`room.go:847-852`) and the recorder flip \
         (`room.go:485-487`) — are inside the snapshot alice is served"
    );
    assert_eq!(
        served.num_participants, 2,
        "and the count in it is the one that immediate rebuild published: the recorder flip \
         published alice and bob, and carol's plain join since then is still unflushed"
    );
}
