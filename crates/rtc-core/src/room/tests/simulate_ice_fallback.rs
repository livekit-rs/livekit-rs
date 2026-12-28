//! A simulated transport switch is remembered only if the node could actually offer it.
//!
//! Go v1.13.10's `SwitchCandidateProtocol` arm called plain `participant.ICERestart(iceConfig)`
//! (`room.go:995-1000`): the switch changed this session and nothing else. v1.14.1 replaced it with
//! `participant.SimulateICEFallback(iceConfig)` (`room.go:1041-1046`, `participant.go:1998-2025`), which
//! restarts ICE **and then** reports the config through `p.onICEConfigChanged` -- the callback
//! `roommanager.go:658-660` writes into `iceConfigCache`, and the *next* join reads it back through
//! `getIceConfig` (`roommanager.go:1246-1258`). Rust reached the same cache from its simulate arm, but
//! unconditionally, so a simulated TCP on a node without an ICE/TCP listener (or a simulated TLS without
//! TURN) was inherited by every later session.
//!
//! The oracle probe (`s5-u22m-simulate-icefallback-20261227T042822Z-1194/out`) ran one source against both
//! pins and measured the drift precisely: **all 33 same-session rows are identical across the pins** -- the
//! restart, the raw preference on `GetICEConfig()` and the `ForceRelay` side effect are untouched by the new
//! gate -- while 13 of 33 cache rows differ. Those 13 are the node gate (`cp=1 mux=false`, `cp=2 turns=false`),
//! the `default: return` clause (a simulated UDP or out-of-enum switch *overwrote* a learned TCP on
//! v1.13.10: `reported=0/0`, `3/3`, `99/99`), the missing dedupe (`new=0` then `new=1` for one value) and the
//! `learned` filter this release added to the transport callback (`participant.go:2383`, so an explicit
//! `SetICEConfig` no longer reaches the cache).
//!
//! Two of the gate's properties are easy to get wrong, and each has its own cell. It is keyed on the
//! **requested** preference, not the supported one: `supported(Tls)` lowers to `Tcp` when TURN is off
//! (`roommanager.go:1261-1270`), so a port that remembered the lowered value would hand the rejoin a TCP
//! fallback the client never learned -- Go's `case ICT_TLS: if !TURNSEnabled { return }` reports neither.
//! And it runs **after** the restart, so suppressing the report must not suppress the reconfiguration
//! (`a_gated_switch_still_reconfigures_this_session`); the probe's `gate_first` ablation, which moves the
//! switch above `p.ICERestart`, is what grades that -- it is the only ablation that moves `M_cell` rows
//! (9 of 33, where the two report ablations move none).
//!
//! The report is also not deduplicated, unlike the failure-learned path whose `proto.Equal` early return
//! (`transportmanager.go:757-764`) swallows an unchanged config. Go says why: "a config equal to the current
//! one is reported too, the cache can be empty" (`participant_internal_test.go:2322`). Against a TTL'd cache
//! that is observable, not cosmetic, which is what `an_equal_simulated_switch_reports_again_and_refreshes_the_expiry`
//! pins from both sides.
//!
//! One deviation is carried rather than closed: Go stores an out-of-enum `candidate_protocol` verbatim
//! (`cfg=3/3`, `cfg=99/99` in the probe), while this engine folds anything outside TCP/TLS into `Any`. The
//! cache outcome is identical -- neither reports -- so only the live session differs; it is filed with the
//! other enum-folding rows rather than widened here.
use super::*;
use crate::session::Simulate;
use crate::transport_fallback::{FallbackPolicy, IcePreference};

fn simulate(room: &mut Room, joined: &Joined, kind: i32, now: Instant) {
    room.handle_request(
        &joined.sid,
        joined.generation,
        SessionRequest::Simulate(Simulate::SwitchCandidateProtocol(kind)),
        now,
    );
}

fn room_with(fallback: FallbackPolicy) -> (Room, Instant) {
    let now = Instant::now();
    let mut room = Room::new(
        RoomKey::new(ProjectId::local(), "r1"),
        Arc::new(RoomPolicy {
            transport_fallback: fallback,
            ..test_policy()
        }),
        Arc::new(EchoData),
        &Default::default(),
        now,
    );
    room.take_effects();
    (room, now)
}

fn cached(room: &Room, identity: &str, at: Instant) -> IcePreference {
    room.policy
        .transport_fallback
        .cached(&room.key, &identity.into(), at)
}

fn owned_transports(room: &Room, sid: &ParticipantSid) -> Vec<TransportId> {
    room.participants[sid]
        .transports
        .iter()
        .map(|(id, _)| *id)
        .collect()
}

/// The preference `set` command carried for `transport`, if any.
fn set_for(effects: &[Effect], transport: TransportId) -> Option<IcePreference> {
    effects.iter().find_map(|e| match e {
        Effect::Media(MediaCommand::SetIcePreference {
            transport: t,
            preference,
        }) if *t == transport => Some(*preference),
        _ => None,
    })
}

/// Any ICE effect at all aimed at this participant's transports -- the empty set is the claim in two cells.
fn ice_effects(room: &Room, sid: &ParticipantSid, effects: &[Effect]) -> Vec<String> {
    let owned = owned_transports(room, sid);
    effects
        .iter()
        .filter_map(|e| match e {
            Effect::Media(MediaCommand::SetIcePreference {
                transport,
                preference,
            }) if owned.contains(transport) => Some(format!("set {preference:?}")),
            Effect::Media(MediaCommand::IceRestart { transport }) if owned.contains(transport) => {
                Some("restart".to_string())
            }
            _ => None,
        })
        .collect()
}

/// What a client that rejoins right now is told to prefer -- the consumer of the cache. `getIceConfig` takes
/// the stronger of the cache and the client's own preference, and a plain resume carries neither, so the row
/// below reports the cache.
fn rejoined_preference(
    room: &mut Room,
    who: &str,
    sid: &ParticipantSid,
    at: Instant,
) -> IcePreference {
    let mut resume = params(who, 16, false);
    resume.reconnect = true;
    resume.participant_sid = Some(sid.clone());
    let joined = room.join(resume, at).expect("resume");
    let effects = room.take_effects();
    signals_to(&effects, &joined.sid)
        .iter()
        .find_map(|s| match s {
            SignalEvent::Reconnect(info) => Some(info.ice_preference),
            _ => None,
        })
        .expect("a resume carries its reconnect row")
}

#[test]
fn a_simulated_switch_is_remembered_only_for_a_transport_this_node_offers() {
    // (kind, allow_tcp, turns_enabled, node_tcp, inherited)
    //
    // Rows 2 and 4 are the two ways the gate can fail in opposite directions: inheriting TCP on a node with
    // no ICE/TCP listener, and -- because the gate is keyed on the *requested* value -- inheriting a *lowered*
    // TCP for a simulated TLS on a TURN-less node.
    for (kind, allow_tcp, turns, node_tcp, expected) in [
        (1, true, false, true, IcePreference::Tcp),
        (1, true, false, false, IcePreference::Any),
        (2, true, true, false, IcePreference::Tls),
        (2, true, false, true, IcePreference::Any),
        (0, true, true, true, IcePreference::Any),
        (99, true, true, true, IcePreference::Any),
    ] {
        let who = format!("u22m-{kind}-{turns}-{node_tcp}");
        let (mut room, now) =
            room_with(FallbackPolicy::new(allow_tcp, 100, false, turns, node_tcp));
        let joined = room.join(params(&who, 16, false), now).unwrap();
        room.take_effects();
        simulate(&mut room, &joined, kind, now);
        assert_eq!(
            cached(&room, &who, now),
            expected,
            "kind={kind} turns={turns} node_tcp={node_tcp}"
        );
        assert_eq!(
            rejoined_preference(&mut room, &who, &joined.sid, now + Duration::from_millis(1)),
            expected,
            "kind={kind} turns={turns} node_tcp={node_tcp}: the rejoin is what the cache exists for"
        );
    }
}

#[test]
fn a_gated_switch_still_reconfigures_this_session() {
    // The oracle's `M_cell` rows are identical on both pins for every combination: `SimulateICEFallback`
    // restarts first and gates after, so suppressing the report must not suppress the switch.
    let (mut room, now) = room_with(FallbackPolicy::new(true, 100, false, false, false));
    let joined = room.join(params("gated", 16, false), now).unwrap();
    let initial = room.take_effects();
    let publisher = transport_of(&initial, &joined.sid, PcRole::Publisher);
    let subscriber = transport_of(&initial, &joined.sid, PcRole::Subscriber);
    simulate(&mut room, &joined, 1, now);
    let effects = room.take_effects();
    for transport in [publisher, subscriber] {
        assert_eq!(
            set_for(&effects, transport),
            Some(IcePreference::Tcp),
            "both PCs are told to prefer the requested transport, node gate or not"
        );
    }
    assert!(
        restarted(&effects, subscriber),
        "the subscriber PC is restarted even though nothing will be inherited"
    );
    assert_eq!(
        room.participants[&joined.sid].fallback.preference,
        IcePreference::Tcp,
        "the participant keeps the raw value, which is what `GetICEConfig()` carries in the oracle"
    );
    assert_eq!(
        cached(&room, "gated", now),
        IcePreference::Any,
        "and yet the node that cannot offer TCP remembers nothing"
    );
}

fn restarted(effects: &[Effect], subscriber: TransportId) -> bool {
    effects.iter().any(|e| {
        matches!(
            e,
            Effect::Media(MediaCommand::IceRestart { transport }) if *transport == subscriber
        )
    })
}

#[test]
fn a_simulated_udp_or_unknown_switch_cannot_erase_a_learned_fallback() {
    // Go's `default: return`. On v1.13.10 the same three calls *replaced* the cache with `0/0`, `3/3` and
    // `99/99` (probe rows `b_seeded`), which is the silent downgrade this release closes: `getIceConfig`
    // takes the stronger of cache and client preference, so an erased cache cannot be recovered by the client.
    let (mut room, now) = room_with(FallbackPolicy::new(true, 100, false, false, true));
    let joined = room.join(params("seed", 16, false), now).unwrap();
    room.take_effects();
    simulate(&mut room, &joined, 1, now);
    let seeded = room.take_effects();
    assert_eq!(
        set_for_all(&room, &joined.sid, &seeded),
        vec![IcePreference::Tcp],
        "the offered switch reconfigures this session and its report is what the next loop must not erase"
    );
    assert_eq!(
        cached(&room, "seed", now),
        IcePreference::Tcp,
        "the offered switch is this cell's control: without it every assertion below is vacuous"
    );
    for (i, kind) in [0, 3, 99].iter().enumerate() {
        let at = now + Duration::from_secs(10 * (i as u64 + 1));
        simulate(&mut room, &joined, *kind, at);
        let effects = room.take_effects();
        assert_eq!(
            cached(&room, "seed", at),
            IcePreference::Tcp,
            "kind={kind} must not overwrite a fallback the client really learned"
        );
        assert_eq!(
            set_for_all(&room, &joined.sid, &effects),
            vec![IcePreference::Any],
            "kind={kind}: the switch still applies to this session (this engine folds UDP and out-of-enum \
             values into `Any`, where Go keeps `3/3` and `99/99` verbatim -- filed)"
        );
    }
}

fn set_for_all(room: &Room, sid: &ParticipantSid, effects: &[Effect]) -> Vec<IcePreference> {
    let owned = owned_transports(room, sid);
    let mut out = effects
        .iter()
        .filter_map(|e| match e {
            Effect::Media(MediaCommand::SetIcePreference {
                transport,
                preference,
            }) if owned.contains(transport) => Some(*preference),
            _ => None,
        })
        .collect::<Vec<_>>();
    out.sort_by_key(|p| *p as i32);
    out.dedup();
    out
}

#[test]
fn an_equal_simulated_switch_reports_again_and_refreshes_the_expiry() {
    // The cache entry lives 300 s. A deduplicating port would let it lapse, so "report the change" versus
    // "report the call" is observable rather than cosmetic: one report expires, two survive.
    for (calls, expected) in [(1u32, IcePreference::Any), (2u32, IcePreference::Tcp)] {
        let (mut room, now) = room_with(FallbackPolicy::new(true, 100, false, false, true));
        let joined = room.join(params("repeat", 16, false), now).unwrap();
        room.take_effects();
        for i in 0..calls {
            simulate(
                &mut room,
                &joined,
                1,
                now + Duration::from_secs(u64::from(i) * 200),
            );
            room.take_effects();
        }
        assert_eq!(
            cached(&room, "repeat", now),
            IcePreference::Tcp,
            "{calls} call(s): the first report always lands"
        );
        assert_eq!(
            cached(&room, "repeat", now + Duration::from_secs(400)),
            expected,
            "{calls} call(s) of the same preference: `SimulateICEFallback` bypasses `configureICE`'s \
             dedupe, so the second re-reports and re-arms the TTL a single call lets lapse"
        );
    }
}

#[test]
fn a_one_shot_participant_neither_reconfigures_nor_reports() {
    // `participant.go:1999-2001` returns before the restart, so both halves are empty. Rust's guard sits on
    // the participant lookup, which also protects `fallback.resume`.
    let (mut room, now) = room_with(FallbackPolicy::new(true, 100, false, true, true));
    let mut join = params("oneshot", 16, false);
    join.capabilities.one_shot = true;
    let joined = room.join(join, now).unwrap();
    room.take_effects();
    simulate(&mut room, &joined, 2, now);
    let effects = room.take_effects();
    assert!(
        ice_effects(&room, &joined.sid, &effects).is_empty(),
        "a one-shot peer is not reconfigured at all"
    );
    assert_eq!(
        room.participants[&joined.sid].fallback.preference,
        IcePreference::Any
    );
    assert_eq!(cached(&room, "oneshot", now), IcePreference::Any);
}

#[test]
fn an_explicit_client_preference_never_enters_the_cache() {
    // The other half of this release's callback change: `transportmanager.go:726` reports
    // `(iceConfig, learned)` and `participant.go:2383` forwards only the learned ones, so a client that
    // *asked* for TCP is honoured for its own session without becoming a fallback for its next one.
    // v1.13.10 had no filter (probe rows `c_explicit_*`), which is why those cache rows differ across pins.
    let (mut room, now) = room_with(FallbackPolicy::new(true, 100, false, false, true));
    let mut join = params("explicit", 16, false);
    join.candidate_protocol = IcePreference::Tcp;
    let joined = room.join(join, now).unwrap();
    room.take_effects();
    assert_eq!(
        room.participants[&joined.sid].fallback.preference,
        IcePreference::Tcp,
        "the preference is live for this session"
    );
    assert_eq!(
        cached(&room, "explicit", now),
        IcePreference::Any,
        "joining with a preference is not learning a fallback"
    );
    assert_eq!(
        rejoined_preference(
            &mut room,
            "explicit",
            &joined.sid,
            now + Duration::from_millis(1)
        ),
        IcePreference::Tcp,
        "it is still honoured on resume, through `resume_preference` (`roommanager.go:1340-1345`) rather \
         than through the cache -- which is what makes the row above a claim about the cache"
    );
}
