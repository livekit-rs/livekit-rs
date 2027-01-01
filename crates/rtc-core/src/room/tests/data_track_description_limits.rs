//! The v1.14.1-only description-limits clause on the publish-data-track route.
//!
//! v1.14.1 `participant_data_track.go:70` refuses a request whose encoded size exceeds
//! `limits.MaxDataTrackDescriptionSize` (4096, `pkg/limits/track.go:28`) or whose schema *name* exceeds
//! `limits.MaxIdentifierLength` (256, `pkg/limits/request.go:20`) with `INVALID_REQUEST` +
//! "data track description exceeds limits". v1.13.10 has no such clause -- its `pkg` has no `limits` package
//! at all -- so an oversized description reached the encoding check and, if it passed, published.
//!
//! The oracle probe ran one file against both pinned trees
//! (`~/Library/Caches/livekit-artifacts/u22v-publish-data-track-limits-20261228T090255-61045/out/`): 41 rows
//! per pin, 18 drifting (3 leg A, 6 leg B, 2 leg B2, 3 leg C, 1 leg D, 1 leg F, 2 leg G). Every drifting row
//! differs in `delivered=` or `created=`, so the delta is observable to a client, not just in the source.
//!
//! Two things make this clause more than "add a bound": it sits *between* the name check (`:58`) and the
//! encoding check (`:82`), so it decides which of two `INVALID_REQUEST` messages a doubly-invalid request
//! gets, and its schema-name disjunct is bounded nowhere else -- `CheckDataTrackSchemaID`
//! (`pkg/config/config.go:519-526`) only bounds `schema.encoding.custom`.

use super::*;

/// `MAX_DATA_TRACK_DESCRIPTION_BYTES`, spelled out here so a cell reads as the oracle's numbers.
const SIZE_BOUND: usize = MAX_DATA_TRACK_DESCRIPTION_BYTES;
const NAME_BOUND: usize = MAX_TRACK_IDENTIFIER_BYTES;

fn publish(
    room: &mut Room,
    sid: &ParticipantSid,
    request: PublishDataTrack,
    now: Instant,
) -> Vec<SignalEvent> {
    room.handle_request(
        sid,
        SessionGeneration::default(),
        SessionRequest::PublishDataTrack(request),
        now,
    );
    signals_to(&room.take_effects(), sid)
}

const SIZE_MESSAGE: &str = "data track description exceeds limits";
const ENCODING_MESSAGE: &str = "encoding identifier is empty or exceeds the maximum length";

/// The request shape leg B's ladder measures, with the size the adapter would have carried for it and a
/// well-known frame encoding so no other clause can refuse.
fn sized(handle: u32, name: &str, description_size: usize) -> PublishDataTrack {
    PublishDataTrack {
        frame_encoding: Some(DataTrackEncoding::WellKnown(7)),
        schema: None,
        description_size,
        ..data_publish(handle, name)
    }
}

fn refusal(signals: &[SignalEvent]) -> Option<(RequestOutcome, String, u32, u32)> {
    let refusals: Vec<_> = signals
        .iter()
        .filter(|s| matches!(s, SignalEvent::RequestResponse { .. }))
        .collect();
    assert!(
        refusals.len() <= 1,
        "{} refusals for one request; Go sends exactly one",
        refusals.len()
    );
    refusals.into_iter().next().map(|s| {
        let SignalEvent::RequestResponse {
            outcome,
            message,
            request_id,
            token,
        } = s
        else {
            unreachable!("filtered for refusals")
        };
        (*outcome, message.clone(), *request_id, *token)
    })
}

fn published(signals: &[SignalEvent]) -> bool {
    signals
        .iter()
        .any(|s| matches!(s, SignalEvent::DataTrackPublished(_)))
}

/// A request carrying `schema.name` of `name_len` bytes, with the encoded size leg A measured for that shape
/// (275/276/277/1020): every row stays under 4096 except the last, so the name disjunct is the only thing
/// that can refuse it.
fn schema_name(handle: u32, name_len: usize, description_size: usize) -> PublishDataTrack {
    PublishDataTrack {
        frame_encoding: Some(DataTrackEncoding::WellKnown(7)),
        schema: Some(DataTrackSchema {
            name: "s".repeat(name_len),
            encoding: None,
        }),
        description_size,
        ..data_publish(handle, &format!("s{name_len}"))
    }
}

// Leg B: `proto.Size(req) > 4096` -- a strict bound, so 4096 itself publishes. The oracle rows are
// `custom=4084 size=4096 created=true` / `custom=4085 size=4097 delivered=1[INVALID_REQUEST:...]`.
#[test]
fn description_size_is_refused_only_above_the_bound() {
    let (mut room, now) = room();
    let publisher = room.join(params("size-ladder", 17, true), now).unwrap();
    room.take_effects();
    let mut wrong = vec![];
    for (handle, size, admitted) in [
        (1, 1, true),
        (2, 2012, true),
        (3, SIZE_BOUND - 1, true),
        (4, SIZE_BOUND, true),
        (5, SIZE_BOUND + 1, false),
        (6, 4104, false),
        (7, 5012, false),
    ] {
        let signals = publish(
            &mut room,
            &publisher.sid,
            sized(handle, &format!("t{size}"), size),
            now,
        );
        if published(&signals) != admitted {
            wrong.push(format!(
                "size {size}: published={}, Go says {admitted}",
                published(&signals)
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

// The reason code is shared with the encoding clause, so the text is the only thing that names this one.
// Upstream also sends no `request_id` (it calls `sendRequestResponse` without one) and the token the adapter
// needs to echo the original request.
#[test]
fn size_refusal_carries_the_description_text_and_the_request_token() {
    let (mut room, now) = room();
    let publisher = room.join(params("size-text", 17, true), now).unwrap();
    room.take_effects();
    let signals = publish(
        &mut room,
        &publisher.sid,
        sized(1, "track", SIZE_BOUND + 1),
        now,
    );
    let (outcome, message, request_id, token) = refusal(&signals).expect("one refusal");
    assert_eq!(outcome, RequestOutcome::InvalidRequest);
    assert_eq!(message, SIZE_MESSAGE);
    assert_eq!(request_id, 0);
    assert_eq!(
        token,
        data_publish(1, "track").token,
        "the refusal must carry the token the adapter echoes the request from"
    );
}

// Leg A: the schema-name disjunct, isolated by keeping every row's encoded size under 4096.
#[test]
fn schema_name_is_refused_only_above_the_identifier_bound() {
    let (mut room, now) = room();
    let publisher = room.join(params("schema-name", 17, true), now).unwrap();
    room.take_effects();
    let mut wrong = vec![];
    for (handle, name_len, size, admitted) in [
        (1, 0, 16, true),
        (2, 1, 19, true),
        (3, NAME_BOUND - 1, 275, true),
        (4, NAME_BOUND, 276, true),
        (5, NAME_BOUND + 1, 277, false),
        (6, 1000, 1020, false),
    ] {
        let signals = publish(
            &mut room,
            &publisher.sid,
            schema_name(handle, name_len, size),
            now,
        );
        if published(&signals) != admitted {
            wrong.push(format!(
                "schema name {name_len} bytes (size {size}): published={}, Go says {admitted}",
                published(&signals)
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

// `len(req.GetSchema().GetName())` is a byte count, so 86 three-byte runes pass Go's 256-byte bound
// check at 255 bytes and fail it at 258. A port measuring `chars().count()` accepts 86 and refuses nothing.
#[test]
fn the_schema_name_bound_counts_bytes_not_characters() {
    let (mut room, now) = room();
    let publisher = room.join(params("schema-bytes", 17, true), now).unwrap();
    room.take_effects();
    let mut wrong = vec![];
    for (handle, runes, admitted) in [(1, 85, true), (2, 86, false)] {
        let request = PublishDataTrack {
            schema: Some(DataTrackSchema {
                name: "界".repeat(runes),
                encoding: None,
            }),
            description_size: runes * 3 + 21,
            ..sized(handle, &format!("r{runes}"), runes * 3 + 21)
        };
        let signals = publish(&mut room, &publisher.sid, request, now);
        if published(&signals) != admitted {
            wrong.push(format!(
                "{runes} runes = {} bytes: published={}, Go says {admitted}",
                "界".repeat(runes).len(),
                published(&signals)
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

// Leg E: negative anchors. An empty schema name is legal, `schema: None` is legal, and encryption alone
// cannot reach the bound -- so no port may add a non-empty rule here.
#[test]
fn an_empty_or_absent_schema_name_is_legal() {
    let (mut room, now) = room();
    let publisher = room.join(params("schema-negative", 17, true), now).unwrap();
    room.take_effects();
    let mut wrong = vec![];
    for (handle, schema) in [
        (1, None),
        (
            2,
            Some(DataTrackSchema {
                name: String::new(),
                encoding: None,
            }),
        ),
        (
            3,
            Some(DataTrackSchema {
                name: "s".into(),
                encoding: Some(DataTrackEncoding::Custom("e".into())),
            }),
        ),
    ] {
        let request = PublishDataTrack {
            schema,
            description_size: 16,
            ..sized(handle, &format!("n{handle}"), 16)
        };
        let names = request
            .schema
            .as_ref()
            .map(|s| s.name.clone())
            .unwrap_or_else(|| "<none>".into());
        let signals = publish(&mut room, &publisher.sid, request, now);
        if !published(&signals) {
            wrong.push(format!("handle {handle} schema {names:?}: Go publishes it"));
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

// Leg C: clause order. Both clauses answer `INVALID_REQUEST`, so a request that is over-limit *and* has an
// empty custom encoding separates v1.14.1 (description text, `:70` precedes `:82`) from v1.13.10 (encoding
// text) by its message alone.
#[test]
fn the_description_clause_answers_before_the_encoding_clause() {
    let (mut room, now) = room();
    let publisher = room.join(params("order-encoding", 17, true), now).unwrap();
    room.take_effects();
    let mut wrong = vec![];
    for (label, request) in [
        (
            "long schema name + empty custom encoding",
            PublishDataTrack {
                frame_encoding: Some(DataTrackEncoding::Custom(String::new())),
                schema: Some(DataTrackSchema {
                    name: "s".repeat(NAME_BOUND + 1),
                    encoding: None,
                }),
                description_size: 316,
                ..data_publish(1, "name-plus-empty-encoding")
            },
        ),
        (
            "oversized description + empty schema encoding",
            PublishDataTrack {
                frame_encoding: Some(DataTrackEncoding::Custom("x".repeat(4097))),
                schema: Some(DataTrackSchema {
                    name: "s".into(),
                    encoding: Some(DataTrackEncoding::Custom(String::new())),
                }),
                description_size: 4118,
                ..data_publish(2, "size-plus-empty-schema-encoding")
            },
        ),
    ] {
        let signals = publish(&mut room, &publisher.sid, request, now);
        let (_, message, ..) =
            refusal(&signals).unwrap_or_else(|| panic!("{label}: Go refuses it"));
        if message != SIZE_MESSAGE {
            wrong.push(format!(
                "{label}: got {message:?}, Go says {SIZE_MESSAGE:?}"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

// The control that keeps the cell above from being vacuous: under the bound, the *encoding* clause still
// refuses, so the description message is a real ordering result and not the only message this route has.
// Oracle row: `B2 custom=4084 size=4096 delivered=1[INVALID_REQUEST:"encoding identifier ..."]`.
#[test]
fn the_encoding_clause_still_refuses_a_description_sized_request() {
    let (mut room, now) = room();
    let publisher = room.join(params("order-control", 17, true), now).unwrap();
    room.take_effects();
    let request = PublishDataTrack {
        frame_encoding: Some(DataTrackEncoding::Custom("x".repeat(4084))),
        schema: None,
        description_size: SIZE_BOUND,
        ..data_publish(1, "encoding-only")
    };
    let signals = publish(&mut room, &publisher.sid, request, now);
    let (outcome, message, ..) =
        refusal(&signals).expect("the shipped custom-encoding limit is 32");
    assert_eq!(outcome, RequestOutcome::InvalidRequest);
    assert_eq!(message, ENCODING_MESSAGE);
}

// Leg G: the duplicate loop is at `:124`, after `:70`, so a second publication of handle 1 that is also
// over-limit is told about its description. v1.13.10 answers DUPLICATE_HANDLE for the same bytes.
#[test]
fn the_description_clause_answers_before_the_duplicate_checks() {
    let (mut room, now) = room();
    let publisher = room.join(params("order-duplicate", 17, true), now).unwrap();
    publish(&mut room, &publisher.sid, data_publish(1, "one"), now);
    room.take_effects();
    let mut wrong = vec![];
    for (label, request, expected) in [
        (
            "duplicate handle",
            PublishDataTrack {
                description_size: 278,
                schema: Some(DataTrackSchema {
                    name: "s".repeat(NAME_BOUND + 1),
                    encoding: None,
                }),
                ..data_publish(1, "two")
            },
            SIZE_MESSAGE,
        ),
        (
            "duplicate name",
            PublishDataTrack {
                description_size: 278,
                schema: Some(DataTrackSchema {
                    name: "s".repeat(NAME_BOUND + 1),
                    encoding: None,
                }),
                ..data_publish(2, "one")
            },
            SIZE_MESSAGE,
        ),
    ] {
        let signals = publish(&mut room, &publisher.sid, request, now);
        let (_, message, ..) =
            refusal(&signals).unwrap_or_else(|| panic!("{label}: Go refuses it"));
        if message != expected {
            wrong.push(format!("{label}: got {message:?}, Go says {expected:?}"));
        }
        assert_eq!(
            room.participants[&publisher.sid]
                .info
                .data_tracks
                .iter()
                .map(|t| t.pub_handle)
                .collect::<Vec<_>>(),
            vec![1],
            "{label}: a refusal must leave the existing publication alone"
        );
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

// The anchor for the cell above: with a description inside the bound, the duplicate clause really does fire,
// so "the description message won" is a comparison rather than a clause that never runs.
// Oracle row: `G case=duplicate_handle_only delivered=1[DUPLICATE_HANDLE:...] tracks=1`.
#[test]
fn a_bounded_duplicate_still_answers_duplicate_handle() {
    let (mut room, now) = room();
    let publisher = room
        .join(params("duplicate-control", 17, true), now)
        .unwrap();
    publish(&mut room, &publisher.sid, data_publish(1, "one"), now);
    room.take_effects();
    let signals = publish(&mut room, &publisher.sid, sized(1, "two", 15), now);
    let (outcome, message, ..) = refusal(&signals).expect("a duplicate handle is refused");
    assert_eq!(outcome, RequestOutcome::DuplicateHandle);
    assert_eq!(message, "a data track with same handle already exists");
}

// Leg F: permission (`:31`) and handle (`:46`) precede `:70` in both trees, so the pair is pin-invariant --
// it grades a port that hoists the new clause to the top of the chain.
#[test]
fn permission_outranks_the_description_clause() {
    let (mut room, now) = room();
    let publisher = room
        .join(params("order-permission", 17, true), now)
        .unwrap();
    room.take_effects();
    Arc::make_mut(&mut room.policy).enable_data_tracks = false;
    let signals = publish(&mut room, &publisher.sid, schema_name(1, 257, 277), now);
    let (outcome, message, ..) = refusal(&signals).expect("Go refuses without permission");
    assert_eq!(outcome, RequestOutcome::NotAllowed);
    assert_eq!(message, "does not have permission to publish data");
    Arc::make_mut(&mut room.policy).enable_data_tracks = true;
    let signals = publish(&mut room, &publisher.sid, schema_name(1, 257, 277), now);
    let (outcome, message, ..) = refusal(&signals).expect("and by description once enabled");
    assert_eq!(outcome, RequestOutcome::InvalidRequest);
    assert_eq!(message, SIZE_MESSAGE);
}

// Leg F rows `empty_name_oversized` (size 5271) and `long_name_oversized` (5531): the track-name check at
// `:58` precedes `:70`, so an illegal name wins even when the description is over *both* description axes.
#[test]
fn the_name_check_outranks_the_description_clause() {
    let (mut room, now) = room();
    let publisher = room.join(params("order-name", 17, true), now).unwrap();
    room.take_effects();
    let mut wrong = vec![];
    for (label, name, size) in [
        ("empty", String::new(), 5271),
        ("257 bytes", "n".repeat(NAME_BOUND + 1), 5531),
    ] {
        let signals = publish(&mut room, &publisher.sid, sized(1, &name, size), now);
        let (outcome, message, ..) =
            refusal(&signals).unwrap_or_else(|| panic!("{label}: Go refuses it"));
        if outcome != RequestOutcome::InvalidName
            || message != "name should not be empty and should not exceed 256 characters"
        {
            wrong.push(format!(
                "{label}: got {outcome:?} {message:?}, Go says INVALID_NAME for the track name"
            ));
        }
    }
    assert!(wrong.is_empty(), "{wrong:?}");
}

#[test]
fn the_handle_check_outranks_the_description_clause() {
    let (mut room, now) = room();
    let publisher = room.join(params("order-handle", 17, true), now).unwrap();
    room.take_effects();
    let signals = publish(&mut room, &publisher.sid, schema_name(0, 257, 275), now);
    let (outcome, message, ..) = refusal(&signals).expect("handle 0 is out of domain");
    assert_eq!(outcome, RequestOutcome::InvalidHandle);
    assert_eq!(message, "handle should be > 0 AND < 65536");
}

// `created=false` on every drifting row: the refusal returns at `:79`, ahead of `AddPublishedDataTrack`, the
// field-27 answer, the publisher marking (`:157-171`) and the dirty store, so nothing downstream sees it.
#[test]
fn a_description_refusal_leaves_no_publication_and_no_publisher_mark() {
    let (mut room, now) = room();
    let publisher = room.join(params("no-trace", 17, true), now).unwrap();
    room.take_effects();
    for request in [sized(1, "big", SIZE_BOUND + 1), schema_name(2, 300, 320)] {
        let signals = publish(&mut room, &publisher.sid, request, now);
        assert!(
            !published(&signals),
            "Go publishes nothing for an over-limit description"
        );
        let p = &room.participants[&publisher.sid];
        assert!(p.info.data_tracks.is_empty(), "and stores no track row");
        assert!(
            !p.info.is_publisher,
            "nor marks the participant a publisher"
        );
    }
}
