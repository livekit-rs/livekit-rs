//! Reliable publisher replay and the separate queue for unsequenced server messages.

use super::*;

/// `(messages, bytes)` of the join-hold queue.
fn queue_state(room: &Room, sid: &ParticipantSid) -> (usize, usize) {
    let p = &room.participants[sid];
    (p.joining_reliable.len(), p.joining_reliable_bytes)
}

/// Reliable bodies the room scheduled for `to`: a direct send or one entry of a forward batch.
fn bodies_for(effects: &[Effect], to: &ParticipantSid) -> Vec<Vec<u8>> {
    let mut out = Vec::new();
    for effect in effects {
        match effect {
            Effect::Media(MediaCommand::SendData {
                to: sid, payload, ..
            }) if sid == to => out.push(payload.clone()),
            Effect::Media(MediaCommand::ForwardData { writes, .. }) => out.extend(
                writes
                    .iter()
                    .filter(|w| &w.to == to)
                    .map(|w| w.payload.to_vec()),
            ),
            _ => {}
        }
    }
    out
}

/// The bodies carried by an unacknowledged `ReplayJoiningReliable` command, i.e. the drain that is
/// still in flight — deliberately not folded into [`bodies_for`], which models what the media side
/// actually wrote.
fn replay_bodies(effects: &[Effect], to: &ParticipantSid) -> Vec<Vec<u8>> {
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::Media(MediaCommand::ReplayJoiningReliable {
                participant,
                writes,
                ..
            }) if participant == to => Some(
                writes
                    .iter()
                    .map(|w| w.payload.to_vec())
                    .collect::<Vec<Vec<u8>>>(),
            ),
            _ => None,
        })
        .flatten()
        .collect()
}

/// A handler that forwards with a caller-chosen sequence, i.e. what
/// `LiveKitDataHandler::labeled` yields for a packet that carried one (`lk-compat/src/data.rs:181`).
struct SeqData(u32);

impl DataHandler for SeqData {
    fn inbound(&self, _s: &DataSender<'_>, _k: DataKind, _l: &str, raw: &[u8]) -> DataVerdict {
        DataVerdict::Forward {
            payload: raw.to_vec(),
            destination_identities: Vec::new(),
            destination_sids: Vec::new(),
            sequence: self.0,
            nonce: None,
        }
    }
}

/// Join a publisher and one subscriber, then drive the subscriber to ACTIVE without crossing the
/// replay fence — the state Go's probe participant is in (`canWriteReliable == false`,
/// `ParticipantInfo_ACTIVE` from `participant_internal_test.go:1580-1581`).
fn active_but_unreplayed_subscriber(
    room: &mut Room,
    now: Instant,
) -> (ParticipantSid, TransportId) {
    let sub = room.join(params("sub", 17, true), now).unwrap();
    let primary = transport_of(&room.take_effects(), &sub.sid, PcRole::Single);
    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: sub.sid.clone(),
            transport: primary,
        },
        now,
    );
    let effects = room.take_effects();
    assert!(
        room.participants[&sub.sid].is_active(),
        "harness precondition: TransportConnected is what activates the subscriber"
    );
    assert!(
        !room.participants[&sub.sid].can_write_reliable,
        "harness precondition: the fence must still be closed (effects {effects:?})"
    );
    (sub.sid, primary)
}

/// Go leg A: `SendDataMessage(RELIABLE, data, "publisher", 0)` on a participant that has not
/// reached the fence queues nothing and writes nothing.
#[test]
fn a_publisher_message_without_a_sequence_does_not_enter_the_join_queue() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    room.take_effects();
    let (sub, primary) = active_but_unreplayed_subscriber(&mut room, now);

    room.data_received(&publisher.sid, DataKind::Reliable, "_reliable", b"seq-zero");
    assert_eq!(
        queue_state(&room, &sub),
        (0, 0),
        "Go v1.14.1 leg A reports msgs=0/bytes=0 where v1.13.10 reports msgs=1/bytes=10"
    );
    let effects = room.take_effects();
    assert!(
        bodies_for(&effects, &sub).is_empty(),
        "the message must not be written before the fence either"
    );

    // And the replay must not resurrect it: the fence hands over only server-originated holds.
    room.handle_media_event(
        MediaEvent::PrimaryTransportEstablished {
            participant: sub.clone(),
            transport: primary,
        },
        now,
    );
    let replayed = room.source_replay_model(now);
    assert!(room.participants[&sub].can_write_reliable);
    assert!(
        bodies_for(&replayed, &sub).is_empty(),
        "Go drops it at `participant.go:4612-4616`; nothing is owed after the replay"
    );

    // The gate is the join window, not the attribution: past the fence the same publish lands.
    room.take_effects();
    room.data_received(&publisher.sid, DataKind::Reliable, "_reliable", b"after");
    assert_eq!(
        bodies_for(&room.take_effects(), &sub),
        vec![b"after".to_vec()],
        "a writable subscriber must still receive a forwarded publish"
    );
}

/// Go leg B: the arm that keeps holding — an unattributed (server API) unsequenced message.
#[test]
fn a_server_api_message_still_holds_and_replays_across_the_fence() {
    let (mut room, now) = room();
    let (sub, primary) = active_but_unreplayed_subscriber(&mut room, now);

    room.api_send_data(DataKind::Reliable, b"server".to_vec(), &[], &[]);
    assert_eq!(queue_state(&room, &sub), (1, 6));
    room.handle_media_event(
        MediaEvent::PrimaryTransportEstablished {
            participant: sub.clone(),
            transport: primary,
        },
        now,
    );
    assert_eq!(
        bodies_for(&room.source_replay_model(now), &sub),
        vec![b"server".to_vec()],
        "v1.14.1 leg B is unchanged from v1.13.10: msgs=1/bytes=10 for the server arm"
    );
}

/// Go leg C, the reason the clause exists: ten 10 KB publisher messages used to consume the whole
/// budget, and the RoomService message that followed was then refused (`dropped=1`).
#[test]
fn publisher_traffic_cannot_starve_the_server_join_queue() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    room.take_effects();
    let (sub, primary) = active_but_unreplayed_subscriber(&mut room, now);

    for _ in 0..10 {
        room.data_received(
            &publisher.sid,
            DataKind::Reliable,
            "_reliable",
            &vec![b'p'; 10_000],
        );
    }
    assert_eq!(
        queue_state(&room, &sub),
        (0, 0),
        "100 KB of publisher traffic may not occupy the queue at all"
    );

    room.api_send_data(DataKind::Reliable, vec![b's'; 6], &[], &[]);
    assert_eq!(
        queue_state(&room, &sub),
        (1, 6),
        "Go v1.14.1 leg C ends at msgs=1/bytes=6/dropped=0; v1.13.10 ends at bytes=100000/dropped=1"
    );
    room.handle_media_event(
        MediaEvent::PrimaryTransportEstablished {
            participant: sub.clone(),
            transport: primary,
        },
        now,
    );
    assert_eq!(
        bodies_for(&room.source_replay_model(now), &sub),
        vec![vec![b's'; 6]],
        "the server message is the one that was owed"
    );
}

/// Go legs E/F: the unlabeled channel — an arbitrary label that is neither `_reliable` nor `_lossy`
/// arrives as `DataKind::Reliable` (`rtc-media/src/signaling.rs:2191-2195`) and forwards with
/// `sequence: 0` (`lk-compat/src/data.rs:196-212`), which is the shape
/// `SendDataMessageUnlabeled` must not feed into the queue.
#[test]
fn an_unlabeled_channel_message_does_not_fill_the_join_queue() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    room.take_effects();
    let (sub, _) = active_but_unreplayed_subscriber(&mut room, now);

    room.data_received(
        &publisher.sid,
        DataKind::Reliable,
        "chat",
        &vec![b'u'; 1_000],
    );
    assert_eq!(
        queue_state(&room, &sub),
        (0, 0),
        "Go v1.14.1 legs E/F report msgs=0/bytes=0 and return nil instead of a channel error"
    );
    assert!(
        bodies_for(&room.take_effects(), &sub).is_empty(),
        "the unlabeled broadcast is withheld until the fence, exactly like the forward arm"
    );
}

#[test]
fn publisher_replay_precedes_server_messages_and_suppresses_retries() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    room.data = Arc::new(SeqData(5));
    room.take_effects();
    let (sub, primary) = active_but_unreplayed_subscriber(&mut room, now);
    room.api_send_data(DataKind::Reliable, b"server".to_vec(), &[], &[]);
    room.data_received_at(
        &publisher.sid,
        DataKind::Reliable,
        "_reliable",
        b"seq5",
        now,
    );
    assert_eq!(queue_state(&room, &sub), (1, 6));
    assert!(bodies_for(&room.take_effects(), &sub).is_empty());
    room.primary_transport_established(&sub, primary);
    assert_eq!(
        replay_bodies(&room.take_effects(), &sub),
        vec![b"seq5".to_vec(), b"server".to_vec()]
    );
    room.joining_reliable_replayed(&sub, primary);
    room.data_received_at(
        &publisher.sid,
        DataKind::Reliable,
        "_reliable",
        b"seq5",
        now,
    );
    assert!(bodies_for(&room.take_effects(), &sub).is_empty());
}

/// The carried `joining_replay_in_progress` term of the same arm: once the drain command is in
/// flight the queue has been taken and the fence is still closed, so a message that arrived now
/// would sit in a queue nobody replays again.
///
/// Disclosed rather than ported: Go has no such window. `replayJoiningReliableMessages` holds
/// `joiningMessageLock` while it drains and sets `canWriteReliable = true` before releasing it
/// (`participant.go:4755-4794`), so a concurrent `SendDataMessage` blocks and then takes the
/// write-through branch. Rust drains asynchronously (`MediaCommand::ReplayJoiningReliable` →
/// `MediaEvent::JoiningReliableReplayed`), which gives the window real width; writing through is
/// the pre-existing choice and this cell only proves the clause honours it.
#[test]
fn no_message_re_enters_the_queue_during_the_drain_window() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    room.take_effects();
    let (sub, primary) = active_but_unreplayed_subscriber(&mut room, now);

    room.api_send_data(DataKind::Reliable, b"held".to_vec(), &[], &[]);
    assert_eq!(queue_state(&room, &sub), (1, 4));
    room.handle_media_event(
        MediaEvent::PrimaryTransportEstablished {
            participant: sub.clone(),
            transport: primary,
        },
        now,
    );
    let drained = room.take_effects();
    assert_eq!(
        replay_bodies(&drained, &sub),
        vec![b"held".to_vec()],
        "harness precondition: the drain is in flight"
    );
    assert!(room.participants[&sub].joining_replay_in_progress);
    assert!(!room.participants[&sub].can_write_reliable);
    assert_eq!(queue_state(&room, &sub), (0, 0), "the drain took the queue");

    room.data_received(&publisher.sid, DataKind::Reliable, "_reliable", b"window");
    assert_eq!(
        queue_state(&room, &sub),
        (0, 0),
        "a queue emptied by the drain must not be refilled while it is unreplayed"
    );
    assert_eq!(
        bodies_for(&room.take_effects(), &sub),
        vec![b"window".to_vec()],
        "the publisher's message is owed to the active subscriber, not held for a replay that already ran"
    );

    room.api_send_data(DataKind::Reliable, b"api".to_vec(), &[], &[]);
    assert_eq!(queue_state(&room, &sub), (0, 0));
    assert_eq!(
        bodies_for(&room.take_effects(), &sub),
        vec![b"api".to_vec()],
        "the server arm honours the same window"
    );
}

/// The production-shaped server sender. RoomService `SendData` reaches Rust through
/// `api_send_data_tracked` and the per-write callback (`media_events.rs:55-61` →
/// `api.rs:461-466`), which is the `sender == ""` arm v1.14.1 *keeps* — so the server half of this
/// unit's claim is graded on that route rather than on the unattributed `route_data` branch.
#[test]
fn the_tracked_api_send_holds_across_the_fence_and_replays() {
    let (mut room, now) = room();
    let (sub, primary) = active_but_unreplayed_subscriber(&mut room, now);

    room.api_send_data_tracked(11, DataKind::Reliable, vec![b't'; 6], &[], &[], &[]);
    let (request, writes) = room
        .take_effects()
        .into_iter()
        .find_map(|e| match e {
            Effect::Media(MediaCommand::SendDataFanout { id, writes }) => Some((id, writes)),
            _ => None,
        })
        .expect("one tracked fanout per API send");
    assert_eq!((request, writes.len()), (11, 1));
    assert_eq!(writes[0].to, sub);
    assert_eq!(writes[0].expected_transport, Some(primary));

    room.handle_media_event(
        MediaEvent::DataWriteAdmission {
            request,
            to: sub.clone(),
            kind: DataKind::Reliable,
            payload: writes[0].payload.clone(),
            expected_transport: writes[0].expected_transport,
        },
        now,
    );
    assert_eq!(
        queue_state(&room, &sub),
        (1, 6),
        "the message the API send owns is held, exactly as Go leg B leaves it"
    );
    assert_eq!(
        room.participants[&sub].joining_reliable[0].as_ptr(),
        writes[0].payload.as_ptr(),
        "admission should retain the encoded envelope without copying"
    );
    let effects = room.take_effects();
    assert!(
        matches!(
            effects.as_slice(),
            [Effect::Media(MediaCommand::DataWriteAdmitted {
                request: 11,
                write: false
            })]
        ),
        "nothing is written and the worker is told so: {effects:?}"
    );

    room.handle_media_event(
        MediaEvent::PrimaryTransportEstablished {
            participant: sub.clone(),
            transport: primary,
        },
        now,
    );
    assert_eq!(
        bodies_for(&room.source_replay_model(now), &sub),
        vec![vec![b't'; 6]],
        "and it is the hold the fence owes"
    );
}

/// Go legs A/B in the state the clause was written for: a subscriber that has not even reached
/// ACTIVE. This is the cell that makes the eligibility term
/// (`p.is_active() || (Reliable && (sequenced || !can_write_reliable))`) load-bearing rather than
/// decorative — drop the `!can_write_reliable` half and the server message never reaches the queue.
#[test]
fn a_joining_subscriber_holds_the_server_message_and_drops_the_publishers() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    let sub = room.join(params("sub", 17, true), now).unwrap();
    let primary = transport_of(&room.take_effects(), &sub.sid, PcRole::Single);
    assert!(
        !room.participants[&sub.sid].is_active(),
        "harness precondition: the subscriber is still joining"
    );
    assert!(!room.participants[&sub.sid].can_write_reliable);

    room.data_received(&publisher.sid, DataKind::Reliable, "_reliable", b"early");
    assert_eq!(
        queue_state(&room, &sub.sid),
        (0, 0),
        "100 KB of publisher traffic no longer accumulates against a subscriber that has not joined yet"
    );
    assert!(
        bodies_for(&room.take_effects(), &sub.sid).is_empty(),
        "and it is not written before the fence either"
    );

    room.api_send_data(DataKind::Reliable, b"hold".to_vec(), &[], &[]);
    assert_eq!(
        queue_state(&room, &sub.sid),
        (1, 4),
        "the server arm holds for a joining recipient, which needs the eligibility term to admit it"
    );

    // Reaching ACTIVE is not the fence: the hold survives TransportConnected and is owed only by
    // PrimaryTransportEstablished, matching canWriteReliable being set in the replay (`:4792-4793`).
    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: sub.sid.clone(),
            transport: primary,
        },
        now,
    );
    room.take_effects();
    assert_eq!(queue_state(&room, &sub.sid), (1, 4));
    room.handle_media_event(
        MediaEvent::PrimaryTransportEstablished {
            participant: sub.sid.clone(),
            transport: primary,
        },
        now,
    );
    assert_eq!(
        bodies_for(&room.source_replay_model(now), &sub.sid),
        vec![b"hold".to_vec()]
    );
    room.data_received(&publisher.sid, DataKind::Reliable, "_reliable", b"late");
    assert_eq!(
        bodies_for(&room.take_effects(), &sub.sid),
        vec![b"late".to_vec()],
        "past the fence the same publisher message is delivered"
    );
}

/// Go leg H, byte-identical across both pins and therefore carried rather than new: the queue
/// accepts a message that lands exactly on `cMaxJoiningUnsequencedReliableBytes` and drops the next
/// one (`msgs=1 bytes=100000 dropped=1`). Pinned here because after this unit the *only* writer to
/// the queue is the server arm, so the budget belongs entirely to it.
#[test]
fn the_server_hold_respects_the_inclusive_byte_cap() {
    let (mut room, now) = room();
    let (sub, primary) = active_but_unreplayed_subscriber(&mut room, now);

    room.api_send_data(DataKind::Reliable, vec![b'a'; 100_000], &[], &[]);
    assert_eq!(
        queue_state(&room, &sub),
        (1, 100_000),
        "reaching the inclusive limit is legal on both pins"
    );
    room.api_send_data(DataKind::Reliable, vec![b'b'], &[], &[]);
    room.admit_api_data_write(
        1,
        sub.clone(),
        DataKind::Reliable,
        vec![1].into(),
        Some(primary),
    );
    assert_eq!(room.participants[&sub].joining_reliable_dropped, 2);
    assert_eq!(
        queue_state(&room, &sub),
        (1, 100_000),
        "the message past the limit is dropped, not truncated"
    );

    room.handle_media_event(
        MediaEvent::PrimaryTransportEstablished {
            participant: sub.clone(),
            transport: primary,
        },
        now,
    );
    assert_eq!(
        bodies_for(&room.source_replay_model(now), &sub),
        vec![vec![b'a'; 100_000]],
        "and only the admitted hold is owed at the fence"
    );
    assert_eq!(room.participants[&sub].joining_reliable_dropped, 0);
    assert_eq!(room.participants[&sub].joining_unsequenced_replay_count, 0);
}

/// Inverting the clause is not the same as deleting the unsequenced arm, and only the absence of a
/// write separates the two: under an inverted gate the server's message is dropped silently, whereas
/// with no arm at all it is written straight to a peer that has not crossed the replay fence — out of
/// order relative to the held messages that the fence replays first. Whether the withheld message is
/// *held* rather than discarded is the job of the queue cells above; this one asserts only the
/// suppression, so a mutation that merely discards stays green here and a mutation that writes does
/// not.
#[test]
fn an_unattributed_message_is_withheld_from_a_peer_that_has_not_crossed_the_fence() {
    let (mut room, now) = room();
    let (sub, _) = active_but_unreplayed_subscriber(&mut room, now);
    assert!(
        room.participants[&sub].is_active() && !room.participants[&sub].can_write_reliable,
        "harness precondition: ACTIVE with the reliable channel still closed"
    );

    room.api_send_data(DataKind::Reliable, b"api".to_vec(), &[], &[]);
    assert_eq!(
        bodies_for(&room.take_effects(), &sub),
        Vec::<Vec<u8>>::new(),
        "a reliable message must not reach the transport before the fence"
    );
}

#[test]
fn replay_filters_later_private_packets_and_evicts_by_room_byte_budget() {
    struct Targeted;
    impl DataHandler for Targeted {
        fn inbound(&self, _: &DataSender<'_>, _: DataKind, _: &str, raw: &[u8]) -> DataVerdict {
            DataVerdict::Forward {
                payload: raw.to_vec(),
                destination_identities: if raw[0] == 3 {
                    vec![Identity("other".into())]
                } else {
                    vec![]
                },
                destination_sids: vec![],
                sequence: raw[0] as u32,
                nonce: None,
            }
        }
    }
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    room.data = Arc::new(Targeted);
    room.take_effects();
    let (sub, primary) = active_but_unreplayed_subscriber(&mut room, now);
    for body in [vec![1; 99_998], vec![2], vec![3], vec![4]] {
        room.data_received_at(&publisher.sid, DataKind::Reliable, "_reliable", &body, now);
    }
    room.primary_transport_established(&sub, primary);
    assert_eq!(
        replay_bodies(&room.take_effects(), &sub),
        vec![vec![2], vec![4]]
    );
}

#[test]
fn delayed_room_tick_preserves_subscriber_and_replay_cache_cadence() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    room.take_effects();
    let (sub, primary) = active_but_unreplayed_subscriber(&mut room, now);
    for (seq, offset) in [(1, 1), (2, 10)] {
        room.data = Arc::new(SeqData(seq));
        room.data_received_at(
            &publisher.sid,
            DataKind::Reliable,
            "_reliable",
            &[seq as u8],
            now + Duration::from_secs(offset),
        );
    }
    room.tick(now + Duration::from_secs(11));
    assert_eq!(room.next_batch_flush, now + Duration::from_secs(12));
    room.tick(now + Duration::from_secs(20));
    room.take_effects();
    room.primary_transport_established(&sub, primary);
    assert_eq!(replay_bodies(&room.take_effects(), &sub), vec![vec![2]]);
}

#[test]
fn age_prune_keeps_the_exact_ttl_boundary() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    room.take_effects();
    let (sub, primary) = active_but_unreplayed_subscriber(&mut room, now);
    for (seq, offset) in [(1, 0), (2, 1)] {
        room.data = Arc::new(SeqData(seq));
        room.data_received_at(
            &publisher.sid,
            DataKind::Reliable,
            "_reliable",
            &[seq as u8],
            now + Duration::from_secs(offset),
        );
    }
    room.reliable_cache.prune(now + Duration::from_secs(11));
    room.primary_transport_established(&sub, primary);
    assert_eq!(replay_bodies(&room.take_effects(), &sub), vec![vec![2]]);
}

#[test]
fn replay_keeps_sequenced_packets_deduplicated_during_live_fanout() {
    struct SameNonce;
    impl DataHandler for SameNonce {
        fn inbound(&self, _: &DataSender<'_>, _: DataKind, _: &str, raw: &[u8]) -> DataVerdict {
            DataVerdict::Forward {
                payload: raw.to_vec(),
                destination_identities: vec![],
                destination_sids: vec![],
                sequence: raw[0] as u32,
                nonce: Some(vec![7; 16]),
            }
        }
    }
    let (mut room, now) = room();
    room.data = Arc::new(SameNonce);
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    let live = room.join(params("live", 17, true), now).unwrap();
    let transport = transport_of(&room.take_effects(), &live.sid, PcRole::Single);
    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: live.sid.clone(),
            transport,
        },
        now,
    );
    room.primary_transport_established(&live.sid, transport);
    room.joining_reliable_replayed(&live.sid, transport);
    room.take_effects();
    let (sub, primary) = active_but_unreplayed_subscriber(&mut room, now);
    for seq in [1, 2, 2] {
        room.data_received_at(&publisher.sid, DataKind::Reliable, "_reliable", &[seq], now);
    }
    let live_effects = room.take_effects();
    assert_eq!(bodies_for(&live_effects, &live.sid), vec![vec![1]]);
    room.primary_transport_established(&sub, primary);
    let replay = room.take_effects();
    assert_eq!(replay_bodies(&replay, &sub), vec![vec![1], vec![2]]);
    let live_payload = live_effects.iter().find_map(|effect| match effect {
        Effect::Media(MediaCommand::ForwardData { writes, .. }) => Some(&writes[0].payload),
        _ => None,
    });
    let replay_payload = replay.iter().find_map(|effect| match effect {
        Effect::Media(MediaCommand::ReplayJoiningReliable { writes, .. }) => {
            Some(&writes[0].payload)
        }
        _ => None,
    });
    assert_eq!(
        live_payload.unwrap().as_ptr(),
        replay_payload.unwrap().as_ptr()
    );
}

#[test]
fn active_one_shot_accepts_unlabeled_messages_before_reliable_replay() {
    let (mut room, now) = room();
    let publisher = room.join(params("pub", 17, true), now).unwrap();
    struct Wrapped;
    impl DataHandler for Wrapped {
        fn inbound(&self, s: &DataSender<'_>, k: DataKind, l: &str, _: &[u8]) -> DataVerdict {
            SeqData(0).inbound(s, k, l, b"wrapped")
        }
    }
    room.data = Arc::new(Wrapped);
    room.take_effects();
    let (ordinary, _) = active_but_unreplayed_subscriber(&mut room, now);
    let mut params = params("whip", 17, true);
    params.capabilities.one_shot = true;
    let whip = room.join(params, now).unwrap();
    let primary = transport_of(&room.take_effects(), &whip.sid, PcRole::Single);
    room.data_received(&publisher.sid, DataKind::Reliable, "", b"before");
    assert!(bodies_for(&room.take_effects(), &whip.sid).is_empty());

    room.handle_media_event(
        MediaEvent::TransportConnected {
            participant: whip.sid.clone(),
            transport: primary,
        },
        now,
    );
    room.take_effects();
    assert!(room.participants[&whip.sid].is_active());
    assert!(!room.participants[&whip.sid].can_write_reliable);
    for label in ["", "custom", "_reliable"] {
        room.data_received(&publisher.sid, DataKind::Reliable, label, b"packet");
        let effects = room.take_effects();
        assert!(bodies_for(&effects, &ordinary).is_empty());
        assert!(bodies_for(&effects, &publisher.sid).is_empty());
        let packets = bodies_for(&effects, &whip.sid);
        if label == "_reliable" {
            assert!(packets.is_empty());
        } else {
            assert_eq!(packets, vec![b"packet".to_vec()]);
            assert!(effects.iter().any(|effect| matches!(
                effect,
                Effect::Media(MediaCommand::ForwardData { writes, .. })
                    if writes.iter().any(|w| w.to == whip.sid && w.raw
                        && w.expected_transport == Some(primary))
            )));
        }
        assert_eq!(queue_state(&room, &whip.sid), (0, 0));
    }

    room.participants.get_mut(&ordinary).unwrap().can_write_reliable = true;
    room.data_received(&publisher.sid, DataKind::Reliable, "", b"raw");
    let effects = room.take_effects();
    assert_eq!(bodies_for(&effects, &ordinary), vec![b"wrapped".to_vec()]);
    assert_eq!(bodies_for(&effects, &whip.sid), vec![b"raw".to_vec()]);
}

#[test]
fn rpc_reports_join_queue_overflow_without_dropping_earlier_requests() {
    let (mut room, now) = room();
    let (sub, _) = active_but_unreplayed_subscriber(&mut room, now);
    assert!(room.send_rpc_request(sub.clone(), vec![1; 100_000]));
    assert!(!room.send_rpc_request(sub.clone(), vec![2]));
    assert_eq!(queue_state(&room, &sub), (1, 100_000));
    assert_eq!(room.participants[&sub].joining_reliable_dropped, 1);
    assert!(!room.send_rpc_request(ParticipantSid("stale".into()), vec![3]));
    assert!(bodies_for(&room.take_effects(), &sub).is_empty());
}

#[test]
fn api_fanout_shares_the_encoded_message_across_recipients() {
    let (mut room, now) = room();
    for name in ["alice", "bob"] {
        room.join(params(name, 17, true), now).unwrap();
    }
    room.take_effects();
    let data = vec![42; 4096];
    let original = data.as_ptr();
    room.api_send_data_tracked(11, DataKind::Reliable, data, &[], &[], &[]);
    let writes = room
        .take_effects()
        .into_iter()
        .find_map(|effect| match effect {
            Effect::Media(MediaCommand::SendDataFanout { writes, .. }) => Some(writes),
            _ => None,
        })
        .unwrap();
    assert_eq!(writes.len(), 2);
    assert_ne!(writes[0].to, writes[1].to);
    for write in writes {
        assert_eq!(write.payload.as_ptr(), original);
        assert_eq!(write.payload.len(), 4096);
    }
}
