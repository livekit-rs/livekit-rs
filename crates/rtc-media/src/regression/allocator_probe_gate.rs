//! #432 weak-network recovery: the sealed cost-shape gates and the P1 acceptance.
//!
//! Every number below is copied from the four sealed `#432` batteries
//! (`s5-432-recovery-20261216-020623`, `s5-432-retest-r5tip-20261221T061501Z`,
//! `s5-432-control-oldrs-20261221T062256Z`, `s5-432-retest-f18e0d4-20261222T042119Z`)
//! through the `alloc cost sample` rows (`forward.rs:2142-2147`) that those logs already emit, so this
//! module asserts the *measured* shape of the divergence rather than an invented one:
//!
//! * witness starved pass: video budget 144_261 bps, the allocator's own inputs were
//!   `observed = [109149, 457086, 1555764]` and `resolved = [174745, 598794, 2156829]`.
//! * the sealed Go escape on 2026-12-22 r1 (`stream allocator: adding probe` /
//!   `forwarder.go:1176-1180` ladder trace): matrix `[[0,0,0,0],[0,0,0,0],[813447,1395479,2203431,0]]`
//!   against a 839_139 bps headroom, granted `S2T2` = 2_203_431 bps.
//!
//! Offline tallies over 4_293 sealed starved single-track passes (`s5-432-ladder-gate-20261222T072350Z`):
//! Go's non-accumulating ladder arithmetic flips **0/4293**, and Go's measured-layer deficiency
//! predicate flips **0/4293**. Both are therefore dead switches, and the assertions below are the
//! in-process counterparts of the two candidates that are *not* empty: the cost axis lacking a
//! temporal cumulative prefix (`streamtrackermanager.go:496-517` vs `uptrack.rs:1241-1254`), and
//! `LayerBitrateCache::resolve` having charged a 4 s window peak where Go passes the current
//! measurement through (`streamtracker.go:299-318` vs `forwarder.go:1135`). The second one is now
//! fixed, so `RESOLVED` below is the *pre-fix* charge kept as the witness of the starved pass, not
//! what `resolve` returns today; the offline replay of that fix is
//! `s5-432-cost-caliber-20261227T024304Z-53785` (382 of 4293 passes freed, 0 harmed).
//!
//! Scope, because it bounds the value of any fix: the pause side only exists with
//! `allow_pause == true`. Go ships `AllowPause: false` (`$R/pkg/config/config.go:674`, override at
//! `roommanager.go:498-500`), and Rust resolves the same pair at `rtc-core/src/room/join.rs:70-72`.
//! The batteries above ran with the override on; production defaults keep the base layer granted
//! over budget, which removes the pause but not the undersized probe goal.
use crate::allocator::{
    AllocTrack, CostMatrix, LayerGrant, desired_usage, is_deficient, next_boost_layer,
    next_probe_budget, next_probe_transition, plan,
};
use crate::layers::{INVALID_SPATIAL, MAX_TEMPORAL};

/// Current per-spatial measurements of the witness track, as the source reports them.
const OBSERVED: [u64; 3] = [109_149, 457_086, 1_555_764];
/// What the pre-fix cache charged for the same pass: the retained window peak per layer.
const RESOLVED: [u64; 3] = [174_745, 598_794, 2_156_829];
/// `video_budget_bps` of that pass, which is the committed capacity itself.
const SEALED_BUDGET: u64 = 144_261;
/// The sealed Go ladder's cumulative prefixes for its top spatial layer.
const GO_S2_T0: u64 = 813_447;
const GO_S2_T1: u64 = 1_395_479;
const GO_S2_T2: u64 = 2_203_431;
/// `availableChannelCapacity` Go spent that ladder against.
const GO_HEADROOM: u64 = 839_139;

/// The shape the cost axis had before the temporal ladder existed: one charge per spatial layer,
/// booked in the highest grantable cell. `resolve` still produces exactly this for a source whose
/// temporal layers were never measured, which is why the gates below stay reachable.
fn track(bitrates: [u64; 3]) -> [AllocTrack; 1] {
    ladder(std::array::from_fn(|spatial| [0, 0, 0, bitrates[spatial]]))
}

fn ladder(bitrates: CostMatrix) -> [AllocTrack; 1] {
    [AllocTrack {
        priority: 1,
        max_spatial: 2,
        max_temporal: MAX_TEMPORAL,
        max_seen_temporal: None,
        bitrates,
        exempt: false,
    }]
}

/// Gate ①: the pause is produced by the cost input, not by the ladder arithmetic.
///
/// `109_149 <= 144_261 < 174_745`: the current measurement fits the budget legally, the retained
/// peak does not. Because the grant is legal (no overshoot), this is not the "over-budget headroom
/// ring" that measured 0/4293 — it is the same pass deciding differently on one input. Since the
/// cache now hands the allocator the current window, `OBSERVED` is the live input and `RESOLVED`
/// is only the counterfactual that shows the pause was reachable at all.
#[test]
fn a_window_peak_cost_pauses_a_transport_that_a_current_measurement_would_serve() {
    assert!(
        OBSERVED[0] <= SEALED_BUDGET && SEALED_BUDGET < RESOLVED[0],
        "the witness pass has to straddle the two cost shapes or the comparison proves nothing"
    );

    let peak = plan(Some(SEALED_BUDGET), &track(RESOLVED), 0, true);
    assert_eq!(
        peak.caps,
        vec![INVALID_SPATIAL],
        "charging the 4 s window peak leaves no layer that fits, so the track is paused \
         (`allocator.rs:204-216`, `forwarder.go:1135` passes the current measurement instead)"
    );
    assert_eq!(
        peak.allocated_bps, 0,
        "and a paused track contributes nothing to the plan the probe goal is built from \
         (`allocator.rs:249-253`)"
    );

    let current = plan(Some(SEALED_BUDGET), &track(OBSERVED), 0, true);
    assert_eq!(
        current.caps,
        vec![0],
        "with Go's cost input the same rule grants the base layer"
    );
    assert!(
        current.allocated_bps <= SEALED_BUDGET,
        "granted {} against a budget of {} - a legal grant, not an overshoot",
        current.allocated_bps,
        SEALED_BUDGET
    );

    // The pause toggle is not the discriminator either: with `allow_pause == false` both cost
    // shapes still take the base layer over budget, which is why the production default hides
    // this divergence without removing the undersized goal below it.
    assert_eq!(
        plan(Some(SEALED_BUDGET), &track(RESOLVED), 0, false).caps,
        vec![0]
    );
    // Nor is the deficiency predicate: the grant reaches every *measured* layer only at the top,
    // so both engines report deficient here (`forward.rs:2140-2141` vs `forwarder.go:1488-1495`),
    // which is the 0/4293 result.
    assert!(
        current.caps[0] < 2,
        "deficient on both engines at this grant (`forward.rs:2140-2141` charges the subscribed \
         max, Go `forwarder.go:1488-1495` the measured optimum, which is the same layer here), \
         so clamping the predicate to measured layers cannot be the fix"
    );
}

/// Gate ②: with a spatial-only cost axis, a starved track that has only its top layer measured has
/// no first step at all — even though the sealed Go run took one under the same headroom.
///
/// The Go matrix was `S0 = S1 = 0`, `S2 = [813447, 1395479, 2203431]`: the escape was a *temporal*
/// prefix that fits (`813_447 <= 839_139`). Rust's `AllocTrack.bitrates` collapses that axis to one
/// point per spatial layer, so the cheapest charge on offer is the whole 2_203_431 bps layer.
#[test]
fn a_top_layer_only_measurement_leaves_the_spatial_only_ladder_without_a_first_step() {
    const _: () = assert!(
        GO_S2_T0 <= GO_HEADROOM && GO_S2_T0 < GO_S2_T2,
        "the sealed escape has to be affordable but strictly cheaper than the whole layer"
    );
    // 813447 / 2203431 = 0.369, the T2-shaped-cell fraction used to screen affordability offline.
    assert_eq!(GO_S2_T0 * 1000 / GO_S2_T2, 369);

    let only_top = track([0, 0, GO_S2_T2]);
    let paused = plan(Some(GO_HEADROOM), &only_top, 0, true);
    assert_eq!(
        paused.caps,
        vec![INVALID_SPATIAL],
        "there is no measured lower layer to fall back to, and no temporal prefix to charge"
    );
    assert_eq!(
        desired_usage(&only_top),
        GO_S2_T2,
        "the demand the allocator is being held against is the whole top layer"
    );
    assert_eq!(
        next_probe_budget(&only_top, &paused),
        Some(GO_S2_T2 + GO_S2_T2.div_ceil(9)),
        "the only transition on offer is the full layer plus its own 10% wire reserve \
         (`allocator.rs:398-406`), so a probe goal derived from it is a demand for the whole \
         ceiling rather than a step toward it"
    );

    // A temporal prefix at the same spatial layer is what makes the pass progress: asserting the
    // number here pins the acceptance value for the patch instead of leaving it to the log reader.
    let prefix = track([0, 0, GO_S2_T0]);
    let granted = plan(Some(GO_HEADROOM), &prefix, 0, true);
    assert_eq!(granted.caps, vec![2]);
    assert_eq!(granted.allocated_bps, GO_S2_T0);
}

/// Gate ②b: the same collapse in the non-DD shape, where only the top cumulative column exists.
#[test]
fn an_unmeasured_lower_layer_also_removes_the_first_step_for_a_non_dd_track() {
    // `uptrack.rs:1249-1253` reports the whole-spatial window rate for a non-DD track, so a
    // subscriber wanting S2 with S0/S1 not forwarded sees exactly this shape.
    let granted = plan(Some(SEALED_BUDGET), &track([0, 0, OBSERVED[2]]), 0, true);
    assert_eq!(granted.caps, vec![INVALID_SPATIAL]);
    assert_eq!(
        next_probe_budget(&track([0, 0, OBSERVED[2]]), &granted),
        Some(OBSERVED[2] + OBSERVED[2].div_ceil(9)),
        "and the probe is scheduled against 1.7 Mbps that the 144 kbps budget cannot reach"
    );
}

/// Acceptance for P1: the same sealed pass with the cost axis Go actually hands the allocator.
///
/// `[[0,0,0,0],[0,0,0,0],[813447,1395479,2203431,0]]` against the same 839_139 bps headroom is the
/// 2026-12-22 r1-go escape, reproduced in-process rather than read out of a log: the grant is the
/// `S2T0` prefix (not a pause), the probe target is the next measured cell of the *same* spatial
/// layer, and the demand still exceeds the grant, so the climb keeps being scheduled.
#[test]
fn the_sealed_go_ladder_grants_a_step_the_spatial_only_axis_could_not() {
    let sealed = ladder([
        [0, 0, 0, 0],
        [0, 0, 0, 0],
        [GO_S2_T0, GO_S2_T1, GO_S2_T2, 0],
    ]);
    let stepped = plan(Some(GO_HEADROOM), &sealed, 0, true);
    assert_eq!(
        (stepped.caps.as_slice(), stepped.temporals.as_slice()),
        (&[2][..], &[0][..]),
        "the temporal prefix is the affordable first step of this spatial layer"
    );
    assert_eq!(
        stepped.allocated_bps, GO_S2_T0,
        "and it is charged at its own prefix rate, not at the whole-layer rate gate ② had to spend"
    );
    assert_eq!(
        sealed[0].cost(stepped.grant(0)),
        GO_S2_T0,
        "the grant is addressable as a `(spatial, temporal)` pair, which is what the forwarding \
         path needs to honour it (`forward.rs:2183-2191`)"
    );

    // Gate ②'s whole-layer probe goal becomes a per-axis step: 1.4 Mbps instead of 2.2 Mbps, so a
    // transport that later loses capacity is not asked to prove the top layer in one jump.
    assert_eq!(
        next_probe_budget(&sealed, &stepped),
        Some(GO_S2_T1 + GO_S2_T1.div_ceil(9)),
        "the next candidate is the T1 prefix of the granted spatial layer"
    );
    assert_eq!(
        next_probe_transition(&sealed, &stepped),
        Some((GO_S2_T1 - GO_S2_T0) as i64),
        "`GetNextHigherTransition` reports the delta of that step, which is what \
         `maybeProbeWithPadding` spends (`streamallocator.go:1375-1382`)"
    );
    assert!(
        GO_S2_T1 + GO_S2_T1.div_ceil(9) < GO_S2_T2 + GO_S2_T2.div_ceil(9),
        "and the step is strictly cheaper than the goal gate ② was forced to ask for"
    );

    assert!(
        is_deficient(&sealed[0], stepped.grant(0)),
        "a ladder step below the subscribed optimum keeps the channel Deficient, so the allocator \
         does not stop climbing after one affordable cell (`forwarder.go:1488-1503`)"
    );
    assert!(
        !is_deficient(
            &sealed[0],
            LayerGrant {
                spatial: 2,
                temporal: 2
            }
        ),
        "the top measured cell of the subscribed layer is the stable end of the ladder"
    );
    assert_eq!(
        desired_usage(&sealed),
        GO_S2_T2,
        "the demand side is unchanged by the ladder: Go's `getOptimalBandwidthNeeded` walks \
         spatial-first too, so this bounds the goal rather than lowering it"
    );
}

/// Acceptance guard: the ladder only ever offers *measured* cells.
///
/// A temporal column invented by interpolating the spatial total would flip the same passes from
/// paused to granted without any source having reported that layer, which is exactly the "adjust
/// parameters to hide the divergence" failure mode. The unmeasured cells stay unaffordable-by-
/// absence, and the probe target skips them the way Go's `findNextHigher` skips a zero bitrate.
#[test]
fn an_unmeasured_temporal_cell_is_never_granted_and_never_becomes_a_probe_target() {
    let gap = ladder([[0, 0, 0, 0], [0, 0, 0, 0], [0, GO_S2_T1, GO_S2_T2, 0]]);
    let paused = plan(Some(GO_HEADROOM), &gap, 0, true);
    assert_eq!(
        (paused.caps.as_slice(), paused.temporals.as_slice()),
        (&[INVALID_SPATIAL][..], &[-1][..]),
        "S2T0 was never measured, so a 839 kbps headroom cannot buy the prefix either"
    );
    assert_eq!(
        next_probe_budget(&gap, &paused),
        Some(GO_S2_T1 + GO_S2_T1.div_ceil(9)),
        "an invalid grant puts the whole ladder on offer and the cheapest measured cell wins"
    );
    assert_eq!(
        next_boost_layer(
            &gap[0].bitrates,
            LayerGrant {
                spatial: 2,
                temporal: 0
            },
            LayerGrant {
                spatial: 2,
                temporal: MAX_TEMPORAL
            }
        ),
        Some(LayerGrant {
            spatial: 2,
            temporal: 1
        }),
        "`AllocateNextHigher` climbs to the next *measured* rung; the never-reported S2T0 stays \
         unpriced rather than getting an interpolated share of the layer"
    );

    let whole = ladder([[0, 0, 0, 100_000], [0, 0, 0, 300_000], [0, 0, 0, 900_000]]);
    assert_eq!(
        crate::allocator::spatial_costs(&whole[0].bitrates),
        [100_000, 300_000, 900_000],
        "a spatial-only charge keeps its pre-ladder spatial projection, so every sealed number \
         above is still reachable"
    );
    let served = plan(Some(1_000_000), &whole, 0, true);
    assert_eq!(
        (served.caps.as_slice(), served.temporals.as_slice()),
        (&[2][..], &[MAX_TEMPORAL][..]),
        "and the box walk still lands on the cell it did before the ladder, not a phantom T0"
    );
}
