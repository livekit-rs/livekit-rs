//! The join-time projection of `clientinfo.go:110-112` into the transport spec.
//!
//! Go reads `ComplyWithCodecOrderInSDPAnswer` off the participant's own `ClientInfo`
//! (`participant_sdp.go:245`), so the answer-trim policy travels with the client, not with the room or
//! the peer-connection role. `rtc-core` cannot depend on `lk-compat`, so the client-derived rule arrives as
//! a `ClientCapabilities` bit that `join.rs` copies onto every `TransportSpec` it builds for that
//! participant. No `rtc-media` fixture can grade that hop: its harness constructs its own spec.

use super::*;
use crate::media_api::TransportSpec;

fn specs<'a>(effects: &'a [Effect], sid: &ParticipantSid) -> Vec<&'a TransportSpec> {
    effects
        .iter()
        .filter_map(|effect| match effect {
            Effect::Media(MediaCommand::CreateTransport(spec)) if &spec.participant == sid => {
                Some(spec)
            }
            _ => None,
        })
        .collect()
}

/// The capability reaches every transport the join creates, because Go's flag is per-participant: a
/// single-PC client that ignores the answer order is trimmed on the one transport it has.
#[test]
fn a_client_that_ignores_the_answer_order_reaches_every_transport_of_its_join() {
    for single_pc in [false, true] {
        let (mut room, now) = room();
        let mut input = params("trimming", 16, single_pc);
        input.capabilities.ignores_answer_codec_order = true;
        let joined = room.join(input, now).unwrap();
        let effects = room.take_effects();
        let created = specs(&effects, &joined.sid);
        assert!(
            !created.is_empty(),
            "a join must create at least one transport (single_pc={single_pc})"
        );
        assert!(
            created
                .iter()
                .all(|spec| spec.trims_publisher_answer_codecs),
            "the client axis must reach every transport of this join (single_pc={single_pc})"
        );
    }
}

/// A room holds both kinds of client at once, so the value is read from the joining participant's own
/// capability set rather than from room state or from a participant that joined earlier.
#[test]
fn two_clients_in_one_room_keep_their_own_answer_codec_policy() {
    let (mut room, now) = room();
    let complying = room.join(params("complying", 16, false), now).unwrap();
    let mut ignoring = params("ignoring", 16, false);
    ignoring.capabilities.ignores_answer_codec_order = true;
    let ignoring = room.join(ignoring, now).unwrap();
    let effects = room.take_effects();
    let mine = specs(&effects, &ignoring.sid);
    let theirs = specs(&effects, &complying.sid);
    assert!(
        mine.iter().all(|spec| spec.trims_publisher_answer_codecs),
        "a non-complying client's own transports must carry the trim"
    );
    assert!(
        theirs
            .iter()
            .all(|spec| !spec.trims_publisher_answer_codecs),
        "a complying client keeps its fallback codecs whatever joined beside it"
    );
}
