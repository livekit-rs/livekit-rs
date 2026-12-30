//! Room-tier half of register row #46: what the consumer of
//! `MediaEvent::TransportEstablished` can and cannot defend itself against.
//!
//! `is_publisher` is derived from `established_transports`, so a boundary that was
//! never really crossed has to be rejected where it is produced. These legs show
//! why: the consumer only filters transports the room never issued, and a failure
//! does not undo a registration.
use super::*;

/// `api_update_participant` recomputes `is_publisher` only when the permission
/// object actually changes (api.rs:192), so flip publish off and back on to read
/// the flag from `established_transports`.
fn republish(room: &mut Room, identity: &str, now: Instant) -> bool {
    let mut flag = |can_publish: bool, now: Instant| -> bool {
        let sid = room.sid_by_identity(&identity.into()).unwrap();
        let mut permission = room.participants[&sid].info.permission.clone();
        permission.can_publish = can_publish;
        room.api_update_participant(
            &identity.into(),
            "",
            "",
            &BTreeMap::new(),
            Some(permission),
            now,
        )
        .unwrap()
        .is_publisher
    };
    flag(false, now);
    flag(true, now)
}

#[test]
fn established_registration_only_filters_transports_the_room_never_issued() {
    let (mut room, now) = room();
    let owner = room.join(params("publisher", 17, false), now).unwrap();
    let effects = room.take_effects();
    let publisher = transport_of(&effects, &owner.sid, PcRole::Publisher);
    let foreign = TransportId::next();

    assert!(
        !republish(&mut room, "publisher", now),
        "with no registration the derived flag must be false, otherwise every assert below is vacuous"
    );

    room.handle_media_event(
        MediaEvent::TransportEstablished {
            participant: owner.sid.clone(),
            transport: foreign,
        },
        now,
    );
    assert!(
        !room.participants[&owner.sid]
            .established_transports
            .contains(&foreign),
        "a transport the room never issued must be the reject"
    );
    assert!(
        !republish(&mut room, "publisher", now),
        "a foreign transport id cannot make the participant a publisher"
    );

    room.handle_media_event(
        MediaEvent::TransportEstablished {
            participant: owner.sid.clone(),
            transport: publisher,
        },
        now,
    );
    assert!(
        std::collections::HashSet::from([publisher])
            == room.participants[&owner.sid].established_transports,
        "has_transport is the consumer's only filter: {:?}",
        room.participants[&owner.sid].established_transports
    );
    assert!(
        republish(&mut room, "publisher", now),
        "the own transport must register and be read back"
    );
}

/// A transport that fails after its boundary keeps the registration, and a later
/// permission write revives `is_publisher` from it. So the "the PC died before it
/// ever left New" case cannot be repaired downstream of the event, and the seam has
/// to drop it.
#[test]
fn a_later_failure_does_not_undo_the_established_registration() {
    let (mut room, now) = room();
    let owner = room.join(params("publisher", 17, false), now).unwrap();
    let effects = room.take_effects();
    let publisher = transport_of(&effects, &owner.sid, PcRole::Publisher);
    let epoch = room.participants[&owner.sid].media_recovery_epoch;

    room.handle_media_event(
        MediaEvent::TransportEstablished {
            participant: owner.sid.clone(),
            transport: publisher,
        },
        now,
    );
    assert!(
        republish(&mut room, "publisher", now),
        "the leg needs the registration to exist before the failure"
    );

    room.handle_media_event(
        MediaEvent::TransportFailed {
            participant: owner.sid.clone(),
            transport: publisher,
            recovery_epoch: epoch,
        },
        now + Duration::from_millis(1),
    );
    let p = &room.participants[&owner.sid];
    assert!(
        p.transport_failed_at.is_some(),
        "the failure must reach the participant for this leg to say anything"
    );
    assert!(
        p.established_transports.contains(&publisher),
        "the consumer never removes, so a false boundary is permanent: {:?}",
        p.established_transports
    );
    assert!(
        republish(&mut room, "publisher", now + Duration::from_millis(2)),
        "is_publisher is revived from the registration that outlived the failure"
    );
}

#[test]
fn late_sibling_connection_cannot_cancel_failure_cleanup_but_resume_can() {
    for resume in [false, true] {
        let (mut room, now) = room();
        let joined = room.join(params("late-pc", 16, false), now).unwrap();
        let effects = room.take_effects();
        let publisher = transport_of(&effects, &joined.sid, PcRole::Publisher);
        let subscriber = transport_of(&effects, &joined.sid, PcRole::Subscriber);
        room.handle_media_event(
            MediaEvent::TransportFailed {
                participant: joined.sid.clone(),
                transport: publisher,
                recovery_epoch: 0,
            },
            now,
        );
        room.handle_media_event(
            MediaEvent::TransportConnected {
                participant: joined.sid.clone(),
                transport: subscriber,
            },
            now + Duration::from_secs(1),
        );
        let before_expiry = now + Duration::from_secs(4);
        room.tick(before_expiry);
        assert!(room.participants.contains_key(&joined.sid));
        if resume {
            let mut request = params("late-pc", 16, false);
            request.reconnect = true;
            request.participant_sid = Some(joined.sid.clone());
            assert!(room.join(request, before_expiry).unwrap().resumed);
        }
        room.tick(now + Duration::from_secs(5));
        assert_eq!(room.participants.contains_key(&joined.sid), resume);
    }
}

#[test]
fn signal_close_uses_ice_history_remaining_after_restart() {
    use crate::transport_fallback::IceConnection;
    for (single, reset_publisher, reset_subscriber) in [
        (false, true, true),
        (false, true, false),
        (false, false, true),
        (true, true, false),
        (true, false, false),
    ] {
        let (mut room, now) = room();
        let joined = room.join(params("reset", 16, single), now).unwrap();
        let transports = room.participants[&joined.sid].transports.clone();
        for (transport, role) in transports {
            let reset = match role {
                PcRole::Publisher | PcRole::Single => reset_publisher,
                PcRole::Subscriber => reset_subscriber,
            };
            for (connection, first_connected) in [
                (IceConnection::Udp, Some(now)),
                (IceConnection::Unknown, (!reset).then_some(now)),
            ] {
                room.handle_media_event(
                    MediaEvent::IcePath {
                        transport,
                        connection,
                        first_connected,
                    },
                    now,
                );
            }
        }
        room.signal_closed(&joined.sid, joined.generation, now);
        assert_eq!(
            room.participants.contains_key(&joined.sid),
            !reset_publisher || (!single && !reset_subscriber),
            "single={single}, reset publisher={reset_publisher}, subscriber={reset_subscriber}"
        );
    }
}
