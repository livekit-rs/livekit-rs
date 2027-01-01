//! The join version ladder, and why an extra join-time mark costs nothing.
//!
//! Go v1.14.1 marks the joiner dirty **twice** inside the `Room.Join` critical section:
//! `updateState(JOINED)` (`pkg/rtc/participant.go:2514`, reached from `participant_signal.go:69`) and the
//! migration-complete mark (`participant.go:1914`, called by `room.go:536` on every join). `dirty` is a
//! bool consumed by `maybeIncVersion` (`participant.go:1008-1017`), so the two marks coalesce into one
//! bump — and they cannot be split by the JOINED broadcast, because `updateState` launches it as a
//! goroutine (`participant.go:2516`) whose first act is `r.GetParticipant(...)` (`room.go:1283`), an
//! `RLock` (`room.go:367-372`) that `Room.Join` still holds.
//!
//! The measured ladder, from the oracle probe in
//! `s5-u4m-joinversion-20261227T033500Z-76229/out/ladder_v1.14.1_pristine.txt`: `C_ladder pre=1 now=2
//! steps=1`, `D_ladder pre=1 joined=2 active=3 total_steps=2`, `G_ladder steps=1` for a publisher joiner, and
//! `F_ladder steps=2` only when a reader slips between the marks. Deleting the migrate mark through
//! `go test -overlay` reddens legs A/B/F, leaves every join leg's *verdict* green, and moves exactly one kind
//! of row: the peer row of an already-ACTIVE member (`others=[PA_x:2/ACTIVE]` -> `1/ACTIVE` in legs C/E/G),
//! the fixture shape where `participant_signal.go:68` skips the JOINED transition so the migrate mark is the
//! only thing that bumps it. For a member that joined the way `roommanager` does the peer row is
//! ablation-invariant: leg I's `others=[PA_x:2/JOINED]` and leg J's `member_rows=[1]` are identical pristine,
//! `no_mark` and `no_guard`.
//!
//! Two qualifications came out of measuring rather than reasoning. Those `pre=` numbers are one step high: the
//! Go helper ends with `p.updateState(ACTIVE)` (`participant_internal_test.go:1579`), which leaves a pending
//! mark, so only the *deltas* are meaningful there. Leg J resets `version`/`dirty` to what `NewParticipant`
//! actually leaves (`participant.go:443` stores `InitialVersion`, which roommanager never sets, and `:464`
//! stores JOINING directly instead of through `updateState`) and measures the absolute ladder a client
//! receives: `J_absolute pre=0 self_rows=[0] member_rows=[1] member_now=1 joiner_now=1`, identical on
//! v1.13.10, v1.14.1 and under both ablations. The whole migration surface beyond the mark is Cloud-only and
//! unreachable in open source (see NOTES), so this is the entire observable residue -- the engine has no
//! join-time migration mark to port.
//!
//! What has to hold instead is the *structure* that absorbs a mark: one bump per batch of changes, no bump
//! without one, and one step per state transition. `a_second_snapshot_without_a_new_mark_is_free`,
//! `reads_after_one_mark_are_flat_until_the_next_mark`,
//! `several_marks_before_one_snapshot_are_still_one_step`,
//! `an_accepted_transition_is_what_leaves_the_mark` and
//! `a_newcomer_is_introduced_to_the_step_a_join_actually_costs` pin that directly, and
//! `a_snapshot_landing_between_two_marks_does_cost_a_second_step` is the falsification -- a snapshot that
//! lands between two marks does produce a second step, so the ladder is read-ordering, not mark-counting, and
//! a port keyed on "how many marks the oracle stored" would be wrong. The redundancy is graded rather than
//! asserted: the battery in `out/rust_ablate.py` inserts exactly that mark after the join's own read
//! (`m_redundant_mark_before_the_read`) and no cell goes red, while the six mutants that do break the batch
//! structure each kill a distinct set and together cover all eight cells.

use super::*;

fn join_only(r: &mut Room, who: &str, at: Instant) -> Joined {
    r.join(params(who, 17, true), at).unwrap()
}

/// The `(version, state)` the joiner was shown about itself in its own `JoinResponse`.
fn join_response_row(effects: &[Effect], sid: &ParticipantSid) -> (u32, ParticipantState) {
    signals_to(effects, sid)
        .iter()
        .find_map(|event| match event {
            SignalEvent::Join(join) => Some((join.participant.version, join.participant.state)),
            _ => None,
        })
        .expect("a join always carries its own row")
}

/// Versions of `subject` that arrived at `to` inside `participant_update` frames, in order.
fn updates_about(effects: &[Effect], to: &ParticipantSid, subject: &ParticipantSid) -> Vec<u32> {
    signals_to(effects, to)
        .iter()
        .filter_map(|event| match event {
            SignalEvent::ParticipantUpdate(infos) => Some(infos),
            _ => None,
        })
        .flatten()
        .filter(|p| &p.sid == subject)
        .map(|p| p.version)
        .collect()
}

fn version(room: &Room, sid: &ParticipantSid) -> u32 {
    room.participants[sid].info.version
}

/// The `(version, state)` rows the join response sent to `to` carried for `subject`.
fn newcomer_rows(
    effects: &[Effect],
    to: &ParticipantSid,
    subject: &ParticipantSid,
) -> Vec<(u32, ParticipantState)> {
    signals_to(effects, to)
        .iter()
        .find_map(|event| match event {
            SignalEvent::Join(join) => Some(
                join.other_participants
                    .iter()
                    .filter(|p| &p.sid == subject)
                    .map(|p| (p.version, p.state))
                    .collect::<Vec<_>>(),
            ),
            _ => None,
        })
        .expect("a join response is the first signal")
}

#[test]
fn a_join_is_one_step_above_the_row_the_join_response_carried() {
    let (mut room, now) = room();
    let aa = join_only(&mut room, "aa", now);
    room.take_effects();
    let bb = join_only(&mut room, "bb", now);
    let effects = room.take_effects();

    let (shown, state) = join_response_row(&effects, &bb.sid);
    assert_eq!(state, ParticipantState::Joining);
    assert_eq!(
        version(&room, &bb.sid),
        shown + 1,
        "`join.rs:282` snapshots before the `Joined` transition and `:308` snapshots after it, so the \
         whole join -- one state change here, JOINED + migrate-complete in Go -- is exactly one step"
    );
    assert_eq!(
        room.batch_pending
            .iter()
            .filter(|(identity, _)| identity == &room.participants[&bb.sid].info.identity)
            .map(|(_, row)| row.info.version)
            .collect::<Vec<_>>(),
        vec![shown + 1],
        "the row the batch tick releases carries the same single step, not a re-read of a later state"
    );

    room.flush_batched_updates(now);
    let flushed = room.take_effects();
    assert_eq!(
        updates_about(&flushed, &bb.sid, &bb.sid),
        vec![shown + 1],
        "the joiner's own copy of its JOINED row is one step, matching Go's \
         `sink=joiner ... Update rows=[PA_...:2/JOINED]`"
    );
    assert_eq!(
        updates_about(&flushed, &aa.sid, &bb.sid),
        vec![shown + 1],
        "a peer sees the joiner at the same version the joiner sees itself -- one step for the join"
    );
}

#[test]
fn a_second_snapshot_without_a_new_mark_is_free() {
    let (mut room, now) = room();
    let aa = join_only(&mut room, "aa", now);
    let effects = room.take_effects();
    let (shown, _) = join_response_row(&effects, &aa.sid);
    let joined = version(&room, &aa.sid);
    assert_eq!(joined, shown + 1);
    // Go leg A: the read after the mark bumps, every later read is flat.
    assert_eq!(
        room.participants
            .get_mut(&aa.sid)
            .unwrap()
            .snapshot()
            .version,
        joined,
        "`snapshot` is the `maybeIncVersion` gate: no mark means no step, however many reads follow"
    );
}

#[test]
fn several_marks_before_one_snapshot_are_still_one_step() {
    let (mut room, now) = room();
    let aa = join_only(&mut room, "aa", now);
    room.take_effects();
    let before = version(&room, &aa.sid);
    {
        let p = room.participants.get_mut(&aa.sid).unwrap();
        p.mark_dirty();
        p.mark_dirty();
        p.mark_dirty();
        assert!(p.dirty, "the mark is a bool, not a counter");
    }
    let after = room
        .participants
        .get_mut(&aa.sid)
        .unwrap()
        .snapshot()
        .version;
    assert_eq!(
        after,
        before + 1,
        "three pending marks release one version step, which is what makes Go's extra join-time \
         `dirty.Store(true)` unobservable even if it were ported"
    );
}

#[test]
fn a_newcomer_is_introduced_to_the_step_a_join_actually_costs() {
    let (mut room, now) = room();
    let member = join_only(&mut room, "u4m-member", now);
    let member_effects = room.take_effects();
    let (shown, shown_state) = join_response_row(&member_effects, &member.sid);
    assert_eq!(
        (shown, shown_state),
        (0, ParticipantState::Joining),
        "Go leg J: `JoinResponse` is written before the state mark (`join.rs:282` vs `:306`), and a \
         production Go participant starts at `InitialVersion` = 0 (`participant.go:443`, unset by \
         roommanager) with JOINING stored directly (`:464`) rather than through `updateState`"
    );
    assert_eq!(
        version(&room, &member.sid),
        shown + 1,
        "one Joined read carries the member from 0 to 1"
    );

    let late = join_only(&mut room, "u4m-late", now);
    let effects = room.take_effects();
    assert_eq!(
        newcomer_rows(&effects, &late.sid, &member.sid),
        vec![(1, ParticipantState::Joined)],
        "Go leg J `member_rows=[1]`: the number a client is introduced to for a member that joined in the \
         production shape, identical on v1.13.10 and v1.14.1 and under an oracle-side `no_mark` ablation. \
         Legs I/C/D of the probe show 2 there because the Go test helper's own `updateState(ACTIVE)` \
         (`participant_internal_test.go:1579`) leaves an extra mark -- an absolute number read off that \
         fixture is not the wire value"
    );
    assert_eq!(
        version(&room, &member.sid),
        1,
        "introducing a member is a read, not a mark: `visible_others` must not step the member it lists"
    );
}

#[test]
fn reads_after_one_mark_are_flat_until_the_next_mark() {
    let (mut room, now) = room();
    let aa = join_only(&mut room, "aa", now);
    room.take_effects();
    let drained = room
        .participants
        .get_mut(&aa.sid)
        .unwrap()
        .snapshot()
        .version;
    room.participants.get_mut(&aa.sid).unwrap().mark_dirty();
    let stepped = room
        .participants
        .get_mut(&aa.sid)
        .unwrap()
        .snapshot()
        .version;
    assert_eq!(stepped, drained + 1, "one mark steps once");
    for i in 0..3 {
        let again = room
            .participants
            .get_mut(&aa.sid)
            .unwrap()
            .snapshot()
            .version;
        assert_eq!(
            again, stepped,
            "read {i} after the mark must be free: Go's `maybeIncVersion` clears `dirty` with `Swap(false)`, \
             so the version is a batch counter, not a read counter"
        );
    }
}

#[test]
fn an_accepted_transition_is_what_leaves_the_mark() {
    let (mut room, now) = room();
    let aa = join_only(&mut room, "aa", now);
    room.take_effects();
    let drained = room
        .participants
        .get_mut(&aa.sid)
        .unwrap()
        .snapshot()
        .version;
    assert!(
        !room.participants[&aa.sid].dirty,
        "the join's own reads leave nothing pending, so the step below is attributable to the transition"
    );
    assert!(
        room.participants
            .get_mut(&aa.sid)
            .unwrap()
            .set_state(ParticipantState::Active)
    );
    assert!(
        room.participants[&aa.sid].dirty,
        "`set_state` is the mark: Go's ladder advances only because `updateState` stores `dirty` \
         (`participant.go:2514`), not because a reader looks at the participant"
    );
    assert_eq!(
        room.participants
            .get_mut(&aa.sid)
            .unwrap()
            .snapshot()
            .version,
        drained + 1,
        "and it is consumed by the next read, exactly once"
    );
    assert!(!room.participants[&aa.sid].dirty);
}

#[test]
fn a_snapshot_landing_between_two_marks_does_cost_a_second_step() {
    let (mut room, now) = room();
    let aa = join_only(&mut room, "aa", now);
    room.take_effects();
    let before = version(&room, &aa.sid);
    {
        let p = room.participants.get_mut(&aa.sid).unwrap();
        p.mark_dirty();
        assert_eq!(p.snapshot().version, before + 1);
        p.mark_dirty();
        assert_eq!(p.snapshot().version, before + 2);
    }
    assert_eq!(
        version(&room, &aa.sid),
        before + 2,
        "the ladder is read-ordering, not mark-counting: this is Go's leg F, where a reader that \
         slips between the marks turns the migrate mark into its own step -- and the reason a \
         mark-counting port of the join path would be wrong rather than merely different"
    );
}

#[test]
fn the_active_transition_adds_exactly_one_more_step() {
    let (mut room, now) = room();
    let aa = join_only(&mut room, "aa", now);
    let effects = room.take_effects();
    let (shown, _) = join_response_row(&effects, &aa.sid);
    let joined = version(&room, &aa.sid);

    // Go leg D reaches ACTIVE through the transport-connected path; `set_state` + the state-change
    // broadcast is the same pair of calls `onStateChange` makes (`room.go:1291`, `skipSource: true`).
    assert!(
        room.participants
            .get_mut(&aa.sid)
            .unwrap()
            .set_state(ParticipantState::Active)
    );
    room.broadcast_participant(&aa.sid, false, true, now);
    let active = version(&room, &aa.sid);
    assert_eq!(
        (joined - shown, active - joined),
        (1, 1),
        "join (+1) then active (+1) is Go's `D_ladder pre=1 joined=2 active=3 total_steps=2`"
    );

    // A repeated transition stores nothing, which is the shape of Go's `SetMigrateState` guard
    // (`participant.go:1904`) that makes the two transport-connected completion calls free.
    assert!(
        !room
            .participants
            .get_mut(&aa.sid)
            .unwrap()
            .set_state(ParticipantState::Active),
        "an equal state is refused, so no mark is left behind"
    );
    assert!(
        !room.participants[&aa.sid].dirty,
        "the refused transition must not mark: a repeat that marks is a step the oracle does not have"
    );
}
