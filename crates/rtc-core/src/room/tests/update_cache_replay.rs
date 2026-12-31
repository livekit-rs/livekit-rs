//! Where the resume replay gets its rows: the recipient's own `updateCache`.
//!
//! Go keeps one LRU per participant (`participant.go:340`, bound at `:503`), and
//! `GetRecentlyDisconnectedParticipants` (`participant_signal.go:294-329`) walks *that* — not a
//! room-level memory of departures. Three consequences the engine used to miss:
//!
//! * membership is "was this client handed this row", so a row still held by the batch worker, or one
//!   released before this session joined, is not replayable however recent the departure is;
//! * `updated_at` is the *send* instant (`participant_signal.go:120`), which for a non-publisher
//!   departure is the 3 s release (`room.go:1745`) rather than the leave — this is what makes the
//!   look-back in `resume_pong_window` observable at all;
//! * the replayed row is the four fields the cache holds (`:317-322`), so it carries the version *this
//!   client was told* and nothing else from the row the room last had.
//!
//! The third reader is `VerifySubscribeParticipantInfo` (`participant.go:2125`), which also uses `Get`,
//! and the last two cells pin that difference in whether they recency-touch: the outdated-row guard
//! and `VerifySubscribeParticipantInfo` use `Get` (`:101`, `participant.go:2125`), while the replay walk
//! uses `Keys()`+`Peek` because `Get` "would move each entry to the front and reverse the eviction
//! order" (`:310`). The last two cells pin that difference, because it decides which departures survive
//! the 128-entry bound.

use super::*;
use crate::room::participant::UPDATE_CACHE_SIZE;

/// Bring the session's ICE up so a signal close retires the socket instead of the participant.
fn connect(r: &mut Room, sid: &ParticipantSid, now: Instant) {
    let transport = transport_of(&r.take_effects(), sid, PcRole::Publisher);
    r.handle_media_event(
        MediaEvent::TransportConnected {
            participant: sid.clone(),
            transport,
        },
        now,
    );
    r.take_effects();
}

fn leave(r: &mut Room, who: &Joined, at: Instant) {
    r.handle_request(
        &who.sid,
        who.generation,
        SessionRequest::Leave {
            reason: DisconnectReason::ClientInitiated,
        },
        at,
    );
}

/// Participant rows delivered to `to` since effects were last taken.
fn rows_to(r: &mut Room, to: &ParticipantSid) -> Vec<ParticipantInfo> {
    signals_to(&r.take_effects(), to)
        .iter()
        .filter_map(|signal| match signal {
            SignalEvent::ParticipantUpdate(infos) => Some(infos.clone()),
            _ => None,
        })
        .flatten()
        .collect()
}

/// DISCONNECTED rows for `victim` delivered after this point.
fn replayed(
    r: &mut Room,
    resumer: &ParticipantSid,
    victim: &ParticipantSid,
) -> Vec<ParticipantInfo> {
    rows_to(r, resumer)
        .into_iter()
        .filter(|info| info.sid == *victim && info.state == ParticipantState::Disconnected)
        .collect()
}

/// Reconnect `identity` with the replay capability on.
fn resume(r: &mut Room, identity: &str, at: Instant) -> Joined {
    let mut incoming = params(identity, 17, false);
    incoming.reconnect = true;
    incoming.capabilities.disconnected_update = true;
    r.join(incoming, at)
        .expect("the member is still in the room to resume into")
}

/// What `recipient`'s cache holds about `subject`, read the way the replay walk reads it.
fn cached(r: &Room, recipient: &ParticipantSid, subject: &ParticipantSid) -> Option<UpdateInfo> {
    r.participants[recipient]
        .update_cache
        .iter_mru()
        .find(|(sid, _)| *sid == subject)
        .map(|(_, info)| info.clone())
}

/// A client only replays what it was handed. `witness` saw the departure row at the batch release and
/// replays it; `late`, which joined afterwards and so never received it, replays nothing — even though
/// both resume at the same instant against the same room and the same window.
#[test]
fn a_departure_is_replayed_only_by_the_members_it_was_sent_to() {
    let (mut room, at) = room();
    let witness = room.join(params("witness", 17, false), at).unwrap();
    let victim = room.join(params("victim", 17, false), at).unwrap();
    connect(&mut room, &witness.sid, at);
    leave(&mut room, &victim, at + Duration::from_secs(1));
    room.tick(at + Duration::from_secs(3));
    assert_eq!(
        cached(&room, &witness.sid, &victim.sid).map(|info| info.state),
        Some(ParticipantState::Disconnected),
        "the release writes the row into the recipient's cache before writing to its sink"
    );

    let late = room
        .join(params("late", 17, false), at + Duration::from_secs(4))
        .unwrap();
    connect(&mut room, &late.sid, at + Duration::from_secs(4));
    assert_eq!(
        cached(&room, &late.sid, &witness.sid).map(|info| info.state),
        Some(ParticipantState::Joined),
        "the join response seeds the cache with the peers it was introduced to (`SendJoinResponse:48-58`)"
    );
    assert!(
        cached(&room, &late.sid, &victim.sid).is_none(),
        "a session introduced after the departure is seeded only with the live peers (`SendJoinResponse:48-58`)"
    );
    room.signal_closed(
        &witness.sid,
        witness.generation,
        at + Duration::from_secs(5),
    );
    room.signal_closed(&late.sid, late.generation, at + Duration::from_secs(5));
    room.take_effects();

    let resumed = resume(&mut room, "witness", at + Duration::from_secs(6));
    assert_eq!(resumed.sid, witness.sid);
    assert_eq!(
        replayed(&mut room, &witness.sid, &victim.sid).len(),
        1,
        "the member that was sent the row gets it back"
    );
    let late_resumed = resume(&mut room, "late", at + Duration::from_secs(6));
    assert_eq!(late_resumed.sid, late.sid);
    assert_eq!(
        replayed(&mut room, &late.sid, &victim.sid).len(),
        0,
        "the one that was not does not, so the room cannot replay a departure for a client that never had it"
    );
}

/// A row the batch worker still holds is not replayable, and is not lost either: the next release sends
/// it normally. Go writes the cache at the send, so a departure inside the last window is exactly the row
/// a resuming client has not been given yet.
#[test]
fn a_row_still_queued_for_release_is_neither_replayed_nor_dropped() {
    let (mut room, at) = room();
    let witness = room.join(params("witness", 17, false), at).unwrap();
    let victim = room.join(params("victim", 17, false), at).unwrap();
    connect(&mut room, &witness.sid, at);
    leave(&mut room, &victim, at + Duration::from_secs(1));
    room.signal_closed(
        &witness.sid,
        witness.generation,
        at + Duration::from_secs(2),
    );
    room.take_effects();
    resume(&mut room, "witness", at + Duration::from_secs(3));
    assert_eq!(
        replayed(&mut room, &witness.sid, &victim.sid).len(),
        0,
        "the walk has no entry for a row this client was never handed"
    );
    room.tick(at + Duration::from_secs(6));
    assert_eq!(
        replayed(&mut room, &witness.sid, &victim.sid).len(),
        1,
        "the ordinary batch release still reaches the resumed session"
    );
}

/// The offline window: with the socket gone the row is cached and the write fails, rather than being held
/// for the next connection.
///
/// `SwapResponseSink(nil)` (`signallerasyncbase.go:66-69`) disarms the handshake but `IsReady()` is
/// state-based (`participant.go:652-665`), so a participant whose signal dropped stays ready and takes the
/// normal path. Queuing instead would move `updated_at` to the resume instant and collapse the window the
/// look-back is measured against.
#[test]
fn a_row_written_to_a_gone_socket_is_replayed_and_was_never_queued() {
    let (mut room, at) = room();
    let witness = room.join(params("witness", 17, false), at).unwrap();
    let victim = room.join(params("victim", 17, false), at).unwrap();
    connect(&mut room, &witness.sid, at);
    room.signal_closed(
        &witness.sid,
        witness.generation,
        at + Duration::from_secs(1),
    );
    assert!(
        room.participants[&witness.sid].ready,
        "a lost signal does not disarm the participant's readiness"
    );
    leave(&mut room, &victim, at + Duration::from_secs(2));
    room.tick(at + Duration::from_secs(3));
    assert!(
        room.participants[&witness.sid].queued_updates.is_empty(),
        "nothing is held for the next connection"
    );
    assert_eq!(
        cached(&room, &witness.sid, &victim.sid).map(|info| info.state),
        Some(ParticipantState::Disconnected),
        "the row lives only in the cache"
    );
    room.take_effects();
    resume(&mut room, "witness", at + Duration::from_secs(4));
    assert_eq!(
        replayed(&mut room, &witness.sid, &victim.sid).len(),
        1,
        "the replay is the only delivery this client ever gets for that row"
    );
    assert!(room.participants[&witness.sid].queued_updates.is_empty());
}

/// The stub (`participant_signal.go:317-322`): sid, identity, the version this client was told and
/// DISCONNECTED. Everything else stays zero even though the row the room released carried the member's real
/// name and protocol.
#[test]
fn a_replayed_row_is_the_cached_stub_not_the_rooms_last_row() {
    let (mut room, at) = room();
    let witness = room.join(params("witness", 17, false), at).unwrap();
    let mut named = params("victim", 17, false);
    named.name = "Vicky".into();
    let victim = room.join(named, at).unwrap();
    connect(&mut room, &witness.sid, at);
    leave(&mut room, &victim, at + Duration::from_secs(1));
    room.tick(at + Duration::from_secs(3));
    let sent = rows_to(&mut room, &witness.sid)
        .into_iter()
        .find(|info| info.sid == victim.sid)
        .expect("the witness was handed the departure row");
    assert_eq!(
        sent.name, "Vicky",
        "the live row carries the member's real fields"
    );
    let told = cached(&room, &witness.sid, &victim.sid).expect("and the cache holds it");
    assert_eq!(told.version, sent.version);
    assert_eq!(told.identity.as_str(), "victim");

    room.signal_closed(
        &witness.sid,
        witness.generation,
        at + Duration::from_secs(4),
    );
    resume(&mut room, "witness", at + Duration::from_secs(5));
    let stubs = replayed(&mut room, &witness.sid, &victim.sid);
    assert_eq!(stubs.len(), 1);
    let stub = &stubs[0];
    assert_eq!(stub.version, told.version);
    assert_eq!(stub.identity.as_str(), "victim");
    assert_eq!(stub.state, ParticipantState::Disconnected);
    assert_eq!(stub.name, "");
    assert_eq!(stub.metadata, "");
    assert_eq!(stub.joined_at_ms, 0);
    assert_eq!(stub.client_protocol, 0);
    assert!(stub.tracks.is_empty() && stub.data_tracks.is_empty());
    assert!(stub.attributes.is_empty());
    assert!(!stub.is_publisher);
}

/// A hidden member never becomes replayable for another recipient. The room withholds a hidden row from
/// the fan-out (`room.go:1621-1626`), and `SendParticipantUpdate`'s own skip (`:115-118`) sets
/// `isValid = false`, which takes the `Add` at `:120` with it — the second line of defence, and the only
/// one for a caller that hands the function a hidden row directly.
#[test]
fn a_hidden_members_departure_never_enters_another_recipients_cache() {
    let (mut room, at) = room();
    let witness = room.join(params("witness", 17, false), at).unwrap();
    let ghost = room.join(params("ghost", 17, false), at).unwrap();
    connect(&mut room, &witness.sid, at);
    room.tick(at + Duration::from_secs(3));
    let seeded =
        cached(&room, &witness.sid, &ghost.sid).expect("the release handed over the join row");
    let mut permission = room.participants[&ghost.sid].info.permission.clone();
    permission.hidden = true;
    room.api_update_participant(
        &Identity::from("ghost"),
        "",
        "",
        &BTreeMap::new(),
        Some(permission),
        at + Duration::from_secs(4),
    )
    .expect("the permission update is accepted");
    // Bumped past the out-of-order guard so the row actually reaches the hidden test.
    let mut hidden = room.participants[&ghost.sid].info.clone();
    hidden.version = seeded.version + 5;
    room.take_effects();
    room.send_participant_updates(&witness.sid, vec![hidden], at + Duration::from_secs(4));
    assert!(
        signals_to(&room.take_effects(), &witness.sid).is_empty(),
        "a hidden row is not sent to another member"
    );
    assert_eq!(
        cached(&room, &witness.sid, &ghost.sid).map(|info| info.version),
        Some(seeded.version),
        "and it is not written into the cache either, because the skip precedes the `Add`"
    );
    leave(&mut room, &ghost, at + Duration::from_secs(5));
    room.tick(at + Duration::from_secs(8));
    assert_eq!(
        cached(&room, &witness.sid, &ghost.sid).map(|info| info.state),
        Some(ParticipantState::Joined),
        "the cache still holds the pre-flip join row, not a departure"
    );
    room.signal_closed(
        &witness.sid,
        witness.generation,
        at + Duration::from_secs(9),
    );
    resume(&mut room, "witness", at + Duration::from_secs(10));
    assert_eq!(
        replayed(&mut room, &witness.sid, &ghost.sid).len(),
        0,
        "and a resume cannot surface a hidden member that no send ever disclosed"
    );
}

/// The outdated-row guard (`:101-114`) drops the write, but the read is still a `Get`, so it moves the
/// entry to the front. A plain map cannot stand in for the cache: which rows survive the bound depends on
/// which reads happened.
#[test]
fn an_outdated_row_is_dropped_by_a_read_that_still_refreshes_recency() {
    let (mut room, at) = room();
    let watcher = room.join(params("watcher", 17, false), at).unwrap();
    let first = room.join(params("first", 17, false), at).unwrap();
    let second = room.join(params("second", 17, false), at).unwrap();
    {
        let cache = &mut room
            .participants
            .get_mut(&watcher.sid)
            .unwrap()
            .update_cache;
        for (who, identity, version) in [(&first.sid, "first", 5u32), (&second.sid, "second", 4)] {
            cache.insert(
                who.clone(),
                UpdateInfo {
                    identity: Identity::from(identity),
                    version,
                    state: ParticipantState::Active,
                    updated_at: at,
                },
            );
        }
    }
    assert_eq!(
        room.participants[&watcher.sid]
            .update_cache
            .iter_mru()
            .next()
            .map(|(sid, _)| sid.clone()),
        Some(second.sid.clone()),
        "the most recent write is at the front"
    );
    let mut stale = room.participants[&first.sid].info.clone();
    stale.version = 3;
    room.take_effects();
    room.send_participant_updates(&watcher.sid, vec![stale], at);
    assert!(
        signals_to(&room.take_effects(), &watcher.sid).is_empty(),
        "a row older than the one on file is not sent"
    );
    assert_eq!(
        cached(&room, &watcher.sid, &first.sid).map(|info| info.version),
        Some(5),
        "and it does not overwrite the cached version either"
    );
    assert_eq!(
        room.participants[&watcher.sid]
            .update_cache
            .iter_mru()
            .next()
            .map(|(sid, _)| sid.clone()),
        Some(first.sid.clone()),
        "the dropped read still counted: `simplelru` `Get` moves the entry to the front"
    );
}

/// The bound and the two readers. Go sizes the cache at 128 (`participant.go:503`) with `simplelru`
/// evicting from the back (`simplelru/lru.go:50-68`), and builds `Keys()` oldest-first (`:123-132`), which
/// is why the replay walk iterates it in reverse.
#[test]
fn the_bound_evicts_least_recently_sent_and_only_get_changes_that() {
    assert_eq!(
        UPDATE_CACHE_SIZE, 128,
        "`lru.New[…](128)`, not an engine-chosen capacity"
    );
    let at = Instant::now();
    let sid = |i: usize| ParticipantSid::from(format!("p{i}"));
    let info = |i: usize| UpdateInfo {
        identity: Identity::from(format!("id{i}")),
        version: i as u32,
        state: ParticipantState::Disconnected,
        updated_at: at,
    };
    let fill = |cache: &mut UpdateCache| {
        for i in 0..UPDATE_CACHE_SIZE {
            cache.insert(sid(i), info(i));
        }
    };
    let holds = |cache: &UpdateCache, i: usize| cache.iter_mru().any(|(key, _)| *key == sid(i));
    let newest = |cache: &UpdateCache| cache.iter_mru().next().map(|(key, _)| key.clone());

    let mut plain = UpdateCache::default();
    fill(&mut plain);
    assert_eq!(
        newest(&plain),
        Some(sid(UPDATE_CACHE_SIZE - 1)),
        "the walk is newest-sent first, as Go's reverse `Keys()` iteration is"
    );
    plain.insert(sid(1_000), info(1_000));
    assert_eq!(plain.iter_mru().count(), UPDATE_CACHE_SIZE);
    assert!(
        !holds(&plain, 0),
        "the least recently sent row is the one that goes"
    );
    assert!(holds(&plain, 1));

    let mut touched = UpdateCache::default();
    fill(&mut touched);
    assert_eq!(
        touched.get(&sid(0)).map(|row| row.version),
        Some(0),
        "`Get` returns the row"
    );
    touched.insert(sid(1_000), info(1_000));
    assert!(
        holds(&touched, 0),
        "and a touching read moved it clear of the eviction"
    );
    assert!(
        !holds(&touched, 1),
        "the row that was second-oldest is the one the bound took instead"
    );

    let mut walked = UpdateCache::default();
    fill(&mut walked);
    assert_eq!(walked.iter_mru().count(), UPDATE_CACHE_SIZE);
    walked.insert(sid(1_000), info(1_000));
    assert!(
        !holds(&walked, 0),
        "`Keys()`+`Peek` must not touch: a walk that reversed the eviction order is the bug \
         `participant_signal.go:310` names"
    );
}

/// The third reader of the cache. Go's `VerifySubscribeParticipantInfo` (`participant.go:2119-2135`)
/// re-sends the publisher's row only when the client is behind, and the read it makes to decide that is a
/// `Get`, so a subscribe that sends nothing still reorders the recipient's LRU.
#[test]
fn the_publishers_row_a_subscribe_reads_is_a_touching_get() {
    let (mut room, at) = room();
    let alice = room.join(params("alice", 16, true), at).unwrap();
    let transport = transport_of(&room.take_effects(), &alice.sid, PcRole::Single);
    room.add_track(
        &alice.sid,
        add_track("cid", TrackKind::Audio, TrackSource::Microphone),
        at,
    );
    room.media_arrives(
        RemoteMedia {
            receiver_ssrc: None,
            registration: crate::media_api::PublicationRegistration::Pending,
            participant: alice.sid.clone(),
            transport,
            mid: "0".into(),
            kind: TrackKind::Audio,
            msid_track_id: "cid".into(),
            rids: vec![],
            mime_type: "audio/opus".into(),
        },
        at,
    );
    let track = room.participants[&alice.sid].info.tracks[0].sid.clone();
    room.take_effects();
    let mut watcher = params("watcher", 16, true);
    watcher.auto_subscribe = false;
    let watcher = room.join(watcher, at).unwrap();
    let other = room.join(params("other", 16, true), at).unwrap();
    room.tick(at + Duration::from_secs(3));
    assert_eq!(
        room.participants[&watcher.sid]
            .update_cache
            .iter_mru()
            .next()
            .map(|(sid, _)| sid.clone()),
        Some(other.sid.clone()),
        "the batch release put `other` ahead of the seeded publisher row"
    );
    room.take_effects();
    room.subscribe(&watcher.sid, &track, at);
    assert!(
        rows_to(&mut room, &watcher.sid)
            .into_iter()
            .all(|info| info.sid != alice.sid),
        "the client already has the publisher's current version, so Go sends it nothing"
    );
    assert_eq!(
        room.participants[&watcher.sid]
            .update_cache
            .iter_mru()
            .next()
            .map(|(sid, _)| sid.clone()),
        Some(alice.sid.clone()),
        "and the deciding read still moved it to the front"
    );
}

#[test]
fn handshake_updates_preserve_identity_replacement_order_and_filter_late_versions() {
    let (mut room, now) = room();
    let watcher = room.join(params("observer", 17, true), now).unwrap();
    room.take_effects();
    let mut old = room.participants[&watcher.sid].info.clone();
    old.sid = ParticipantSid("PA_z".into());
    old.identity = Identity("same".into());
    old.version = 4;
    old.state = ParticipantState::Active;
    let mut gone = old.clone();
    gone.version = 5;
    gone.state = ParticipantState::Disconnected;
    let mut next = old.clone();
    next.sid = ParticipantSid("PA_a".into());
    next.version = 1;
    next.state = ParticipantState::Joined;
    room.participants.get_mut(&watcher.sid).unwrap().ready = false;
    for row in [&old, &gone, &old, &next] {
        room.send_participant_updates(&watcher.sid, vec![row.clone()], now);
    }
    assert!(rows_to(&mut room, &watcher.sid).is_empty());
    assert!(cached(&room, &watcher.sid, &old.sid).is_none());
    let mut resume = params("observer", 17, true);
    resume.reconnect = true;
    resume.participant_sid = Some(watcher.sid.clone());
    room.join(resume, now).unwrap();
    let signals = signals_to(&room.take_effects(), &watcher.sid);
    assert!(matches!(signals.first(), Some(SignalEvent::Reconnect(_))));
    let SignalEvent::ParticipantUpdate(rows) = &signals[1] else {
        panic!("held participant updates must follow reconnect");
    };
    assert_eq!(rows, &[old, gone, next]);
}

#[test]
fn replay_order_survives_repeated_replacement_and_eviction() {
    let mut cache = UpdateCache::default();
    let mut order = Vec::new();
    let at = Instant::now();
    for version in 0..1024u32 {
        let sid = ParticipantSid::from(format!("p{}", version * 71 % 179));
        let row = UpdateInfo {
            identity: Identity::from("peer"),
            version,
            state: ParticipantState::Disconnected,
            updated_at: at,
        };
        cache.insert(sid.clone(), row);
        order.retain(|(key, _)| key != &sid);
        order.insert(0, (sid, version));
        order.truncate(UPDATE_CACHE_SIZE);
        let index = version as usize * 17 % order.len();
        let (key, expected) = order.remove(index);
        assert_eq!(cache.get(&key).unwrap().version, expected);
        order.insert(0, (key, expected));
        assert!(cache.iter_mru().map(|(id, info)| (id, info.version))
            .eq(order.iter().map(|(id, v)| (id, *v))));
    }
}
