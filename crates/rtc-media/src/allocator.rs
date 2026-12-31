//! Subscriber stream allocation with explicit overshoot accounting.
//!
//! Unmanaged screen shares are charged first; managed video obtains base layers
//! before priority-ordered upgrades, against the committed capacity itself. The
//! pinned oracle reserves neither wire overhead nor audio before video, so audio
//! is counted in the allocation total without shrinking the video budget.
//! Pausing follows the negotiated LiveKit policy: if disabled, unavoidable
//! base-layer overshoot is measured rather than hidden.
//! Payload rates exclude wire overhead.

use rtc_core::ids::TrackSid;
use std::collections::{HashMap, HashSet};
use std::time::Instant;

use crate::layers::{INVALID_SPATIAL, MAX_SPATIAL, MAX_TEMPORAL};

/// Go pacer.Base subtracts a zero timestamp before the first stamped
/// packet. Once traffic starts, PausedMinWait is a strict, signed threshold.
pub(crate) fn pacer_idle(
    last: Option<Instant>,
    now: Instant,
    wait: rtc_core::config::PolicyDuration,
) -> bool {
    last.is_none_or(|sent| {
        now.saturating_duration_since(sent).as_nanos() as i128 > i128::from(wait.as_nanos_i64())
    })
}

pub(crate) const INITIAL_CAPACITY_BPS: u64 = 2_500_000;
pub(crate) const AUDIO_ALLOWANCE_BPS: u64 = 64_000;

pub(crate) const PRIORITY_SCREENSHARE: u8 = 255;
pub(crate) const PRIORITY_DEFAULT: u8 = 1;

/// `buffer.Bitrates`: one temporal column per spatial layer.
pub(crate) type CostMatrix = [[u64; 4]; 3];

/// Go's `VideoLayer`: a grant is a `(spatial, temporal)` pair, and the cost of a
/// cell is the rate of the stream *through* that cell, so a temporal column is a
/// ladder of affordable steps within one spatial layer.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct LayerGrant {
    pub spatial: i32,
    pub temporal: i32,
}

impl LayerGrant {
    pub(crate) const PAUSED: Self = Self {
        spatial: INVALID_SPATIAL,
        temporal: INVALID_SPATIAL,
    };

    pub(crate) fn valid(self) -> bool {
        self.spatial >= 0 && self.temporal >= 0
    }

    /// `buffer.VideoLayer.GreaterThan` (videolayer.go:48-50): a spatial-first partial
    /// order, so a *lower* spatial layer is never above the cap even at a temporal
    /// past it. `ProvisionalAllocate` (forwarder.go:1158-1164) refuses everything when
    /// the subscribed layer itself is invalid, so a cap with a negative index is not
    /// a ceiling but a mute.
    pub(crate) fn above(self, cap: Self) -> bool {
        self.spatial > cap.spatial || (self.spatial == cap.spatial && self.temporal > cap.temporal)
    }

    pub(crate) fn affordable(self, cap: Self) -> bool {
        cap.valid() && !self.above(cap)
    }
}

#[derive(Clone, Debug)]
pub(crate) struct AllocTrack {
    pub priority: u8,
    /// Desired max spatial from subscriber settings (-1 = muted/disabled: not
    /// allocated, cap unchanged).
    pub max_spatial: i32,
    /// `Forwarder.vls.GetMax().Temporal`: the subscriber's fps-derived temporal
    /// ceiling (`subscribedtrack.go:399-427`), 3 when the settings do not cap it.
    pub max_temporal: i32,
    pub recovery: Option<crate::allocator::RecoveryTarget>,
    /// Measured bitrate per `(spatial, temporal)` cell (bps); 0 = not seen / unknown.
    /// The column shape follows the source: cumulative temporal prefixes for a
    /// non-dependency-descriptor stream, raw per-cell rates for a DD one.
    pub bitrates: CostMatrix,
    /// Unmanaged: always gets its optimal layer, usage subtracted first.
    pub exempt: bool,
}

impl AllocTrack {
    /// Before the first sample, a declared rate can bootstrap the stream. Go's
    /// recovery transitions only see live cells, including their FEC charge.
    pub(crate) fn recovery_rates(&self) -> CostMatrix {
        let mut rates = self.bitrates;
        if let Some(target) = self.recovery {
            for (row, measured) in rates.iter_mut().zip(target.measured) {
                for (rate, seen) in row.iter_mut().zip(measured) {
                    if !seen {
                        *rate = 0;
                    }
                }
            }
        }
        rates
    }

    /// ProvisionalAllocate skips unmeasured cells. BandwidthRequested can
    /// fall back to the last committed price only for a retained target.
    pub(crate) fn price_allocation(&mut self, retained: Option<(LayerGrant, u64)>) {
        if self.recovery.is_none() {
            return;
        }
        self.bitrates = self.recovery_rates();
        if self.exempt && retained.is_none() {
            self.price_optimal_temporal();
        }
        if let Some((grant, requested)) = retained
            && grant.valid()
            && self.cost(grant) == 0
        {
            self.bitrates[grant.spatial as usize][grant.temporal as usize] = requested;
        }
    }

    // AllocateOptimal targets the highest temporal layer seen, even when
    // the selected spatial encoding currently sends only its base layer.
    // Keep the measured mask intact for subsequent bandwidth probes.
    pub(crate) fn price_optimal_temporal(&mut self) {
        let Some(recovery) = self.recovery else { return };
        if !self.cap().valid() {
            return;
        }
        if let Some(width) = recovery.width {
            self.max_temporal = self.cap().temporal.min(width - 1);
        }
        let (selected, price) = optimal(self);
        // A resumed RID can be requested before its first bitrate window.
        // Charge the best measured rate without exposing it to probing.
        let spatial = recovery.available[..=self.cap().spatial as usize]
            .iter()
            .rposition(|&active| active)
            .unwrap_or(0)
            .max(selected.spatial as usize);
        self.bitrates[spatial][self.max_temporal as usize] = price;
    }

    /// AllocateOptimal chooses a locked stream's target from tracker activity,
    /// even before a bitrate sample. Only simulcast can overshoot preference.
    pub(crate) fn optimal_grant(&mut self, current: i32) -> LayerGrant {
        if !self.cap().valid() {
            return LayerGrant::PAUSED;
        }
        let Some(recovery) = self.recovery else {
            return optimal(self).0;
        };
        let spatial = if current < 0 {
            // Go opportunisticAlloc selects by publication before pricing.
            // Only simulcast may exceed the subscriber's spatial preference.
            let Some(highest) = recovery.highest_published else {
                return optimal(self).0;
            };
            if recovery.simulcast {
                highest as i32
            } else {
                (highest as i32).min(self.cap().spatial)
            }
        } else {
            let active = recovery.available[..=self.cap().spatial as usize]
                .iter()
                .rposition(|&seen| seen)
                .or_else(|| {
                    if recovery.simulcast {
                        recovery.available.iter().rposition(|&seen| seen)
                    } else {
                        None
                    }
                });
            active.map_or(current, |layer| layer as i32)
        };
        let target = LayerGrant {
            spatial,
            temporal: self.cap().temporal,
        };
        let price = optimal_at(&self.recovery_rates(), target).1;
        self.bitrates[target.spatial as usize][target.temporal as usize] = price;
        target
    }

    fn for_recovery(&self) -> Self {
        Self { bitrates: self.recovery_rates(), ..self.clone() }
    }

    pub(crate) fn cost(&self, grant: LayerGrant) -> u64 {
        if grant.spatial < 0 || grant.temporal < 0 {
            return 0;
        }
        self.bitrates[grant.spatial as usize][grant.temporal as usize]
    }

    pub(crate) fn cap(&self) -> LayerGrant {
        LayerGrant {
            spatial: self.max_spatial.min(MAX_SPATIAL),
            temporal: self.max_temporal.min(MAX_TEMPORAL),
        }
    }
}

/// Go AllocateOptimal(hold=true) keeps a locked or temporarily dry
/// stream running. A new stream or a changed request starts at the
/// lowest active spatial layer and temporal zero.
pub(crate) fn warning_hold(
    cap: LayerGrant,
    current: i32,
    requested: i32,
    available: [bool; 3],
    max_seen_temporal: Option<i32>,
    allow_overshoot: bool,
) -> LayerGrant {
    if !cap.valid() {
        return LayerGrant::PAUSED;
    }
    let highest = available.iter().rposition(|&active| active);
    let desired = (0..=cap.spatial)
        .rev()
        .find(|&s| available[s as usize])
        .or_else(|| highest.filter(|_| allow_overshoot).map(|s| s as i32));
    if current >= 0 && (desired.is_none() || (current == requested && desired == Some(current))) {
        return LayerGrant {
            spatial: current,
            temporal: cap.temporal.min(max_seen_temporal.unwrap_or(cap.temporal)),
        };
    }
    LayerGrant {
        spatial: available.iter().position(|&active| active).unwrap_or(0) as i32,
        temporal: 0,
    }
}

/// Bitrate of the highest measured cell within the subscribed layer, as Go's
/// `getOptimalBandwidthNeeded` (forwarder.go:2524-2545) walks it: spatial first,
/// temporal within it.
pub(crate) fn optimal(t: &AllocTrack) -> (LayerGrant, u64) {
    optimal_at(&t.bitrates, t.cap())
}

pub(crate) fn optimal_at(rates: &CostMatrix, cap: LayerGrant) -> (LayerGrant, u64) {
    for spatial in (0..=cap.spatial).rev() {
        for temporal in (0..=cap.temporal).rev() {
            let cost = rates[spatial as usize][temporal as usize];
            if cost > 0 {
                return (LayerGrant { spatial, temporal }, cost);
            }
        }
    }
    (cap, 0)
}

#[derive(Clone, Copy)]
pub(crate) struct LayerBitrateObservation {
    pub generation: u64,
    pub dd_active_layers: Option<[bool; 3]>,
    pub completed_at: [Option<Instant>; 3],
    pub bitrates: CostMatrix,
}

impl LayerBitrateObservation {
    // A completed zero-rate window is a dry feed, not a missing sample.
    pub(crate) fn has_report_at(&self, now: Instant) -> bool {
        self.completed_at.iter().flatten().any(|at| *at <= now)
    }
}

struct LayerCostHistory {
    /// One row per spatial layer is kept, so the footprint cannot grow with the number
    /// of completed windows; the source's own cadence bounds the update rate.
    generation: u64,
    last_epoch: [Option<Instant>; 3],
    /// The row of the most recent completed window, which is the only row Go
    /// publishes (`streamtracker.go:298-317` assigns `s.bitrate` per report).
    current: CostMatrix,
    last_spatial_cost: [u64; 3],
}

impl LayerCostHistory {
    fn new(generation: u64) -> Self {
        Self {
            generation,
            last_epoch: [None; 3],
            current: [[0; 4]; 3],
            last_spatial_cost: [0; 3],
        }
    }
}

/// The most recent completed rate window per layer cell. The oracle replaces this
/// value on every report, so a burst is priced for one window and no longer
/// (`streamtracker.go:299-318`, consumed at `forwarder.go:1135`); a peak held across
/// windows inflates the charge and starves the allocation it is priced against.
/// Silence keeps the last real nonzero cost, while a different source generation
/// discards old codec/RID measurements. Repeated allocation polls add no samples.
#[derive(Default)]
pub(crate) struct LayerBitrateCache(HashMap<TrackSid, LayerCostHistory>);

/// The cell a whole-spatial charge is booked to for a subscriber: the highest
/// temporal the subscriber can be granted, so an unmeasured layer stays grantable
/// instead of silently becoming a pause.
fn charge_cell(max_temporal: i32) -> usize {
    (max_temporal.clamp(0, MAX_TEMPORAL)) as usize
}

impl LayerBitrateCache {
    pub fn retain(&mut self, active: &HashSet<TrackSid>) {
        self.0.retain(|sid, _| active.contains(sid));
    }

    pub fn resolve(
        &mut self,
        sid: &TrackSid,
        observed: LayerBitrateObservation,
        declared: [u64; 3],
        max_temporal: i32,
        now: Instant,
    ) -> CostMatrix {
        let history = self
            .0
            .entry(sid.clone())
            .or_insert_with(|| LayerCostHistory::new(observed.generation));
        if history.generation != observed.generation {
            *history = LayerCostHistory::new(observed.generation);
        }
        for (spatial, &at) in observed.completed_at.iter().enumerate() {
            // An inactive DD layer masks the observation. Keep its last
            // completed epoch eligible when the publisher reactivates it.
            if observed
                .dd_active_layers
                .is_some_and(|active| !active[spatial])
            {
                continue;
            }
            let Some(at) = at else { continue };
            if at > now || history.last_epoch[spatial].is_some_and(|last| at <= last) {
                continue;
            }
            history.last_epoch[spatial] = Some(at);
            history.current[spatial] = observed.bitrates[spatial];
            // Keep a single spatial fallback from one coherent report. A T0-only
            // report must retire the old T3 price even if the next report is silent.
            let cost = column_cost(&history.current[spatial]);
            if cost != 0 {
                history.last_spatial_cost[spatial] = cost;
            }
        }
        let charge = charge_cell(max_temporal);
        std::array::from_fn(|spatial| {
            if observed
                .dd_active_layers
                .is_some_and(|active| !active[spatial])
            {
                return [0; 4];
            }
            let mut column = history.current[spatial];
            if column_cost(&column) == 0 {
                // Nothing measured for this spatial: keep the legacy whole-layer
                // charge of the last active report, the declared layer rate, or the floor.
                let last = history.last_spatial_cost[spatial];
                let fallback = if last > 0 {
                    last
                } else if declared[spatial] > 0 {
                    declared[spatial]
                } else {
                    [150_000, 500_000, 1_700_000][spatial]
                };
                column[charge] = fallback;
            }
            column
        })
    }
}

#[derive(Debug)]
pub(crate) struct AllocationPlan {
    /// Granted spatial layer per input track (-1 = paused). Kept as the spatial
    /// projection because the downstream surfaces (allocation cap, stream-state
    /// events, `deficient`) are addressed by spatial layer.
    pub caps: Vec<i32>,
    /// Granted temporal layer of the same track, -1 when the track is paused.
    pub temporals: Vec<i32>,
    /// Reserved audio plus modeled payload cost of granted video layers.
    pub allocated_bps: u64,
    /// Go getExpectedBandwidthUsage sums only video grants, even on a shared PC.
    pub video_bps: u64,
    pub video_budget_bps: Option<u64>,
    /// Video cost above budget from exempt tracks or unpausable base layers.
    pub overshoot_bps: u64,
}

impl AllocationPlan {
    /// Go ProvisionalAllocateCommit keeps a dry feed on its current layer
    /// only while that spatial layer is still allowed. The grant has no cost.
    pub(crate) fn commit_dry_target(
        &mut self,
        index: usize,
        track: &AllocTrack,
        current: LayerGrant,
    ) -> bool {
        if self.video_budget_bps.is_none()
            || track.exempt
            || track.recovery.is_none()
            || !self.grant(index).valid()
            || track.cost(self.grant(index)) != 0
            || optimal(track).1 != 0
        {
            return false;
        }
        let target = if current.valid() && current.spatial <= track.max_spatial {
            current
        } else {
            LayerGrant::PAUSED
        };
        self.caps[index] = target.spatial;
        self.temporals[index] = target.temporal;
        true
    }

    pub(crate) fn grant(&self, index: usize) -> LayerGrant {
        LayerGrant {
            spatial: self.caps[index],
            temporal: self.temporals[index],
        }
    }

    /// The payload cost of the granted cells, which is what
    /// `getExpectedBandwidthUsage` (streamallocator.go:1279-1286) sums.
    fn video_cost(tracks: &[AllocTrack], grants: &[LayerGrant]) -> u64 {
        tracks.iter().zip(grants).fold(0u64, |sum, (track, grant)| {
            sum.saturating_add(track.cost(*grant))
        })
    }
}

/// Allocate video against the committed capacity, as the pinned oracle does.
/// The upstream-shaped entry the allocator tests drive; production always names
/// the unmanaged-track policy explicitly.
#[cfg(test)]
pub(crate) fn plan(
    capacity: Option<u64>,
    tracks: &[AllocTrack],
    audio_count: u64,
    allow_pause: bool,
) -> AllocationPlan {
    plan_with_unmanaged_policy(capacity, tracks, audio_count, allow_pause, false)
}

#[cfg(test)]
fn plan_with_unmanaged_policy(
    capacity: Option<u64>,
    tracks: &[AllocTrack],
    audio_count: u64,
    allow_pause: bool,
    disable_estimation_unmanaged_tracks: bool,
) -> AllocationPlan {
    plan_with_current_layers(
        capacity, &mut tracks.to_vec(), audio_count, allow_pause,
        disable_estimation_unmanaged_tracks, |_| INVALID_SPATIAL, |i| tracks[i].cap(),
    )
}

/// Original DisableEstimationUnmanagedTracks changes capacity accounting only:
/// exempt tracks still receive their optimal layer and total output is counted.
pub(crate) fn plan_with_current_layers(
    capacity: Option<u64>,
    tracks: &mut [AllocTrack],
    audio_count: u64,
    allow_pause: bool,
    disable_estimation_unmanaged_tracks: bool,
    current: impl Fn(usize) -> i32,
    subscribed: impl Fn(usize) -> LayerGrant,
) -> AllocationPlan {
    // `getAvailableChannelCapacity` (streamallocator.go:1257-1277) hands the
    // allocator the committed capacity itself, and `getExpectedBandwidthUsage`
    // (:1279-1286) sums video tracks only: the pinned oracle reserves neither a
    // wire-overhead haircut nor an audio allowance before choosing video layers.
    // Reserving them refused a base layer the pinned Go grants at the same
    // capacity, which paused every track, collapsed `expected` to zero and let
    // the loss-based commit pin the allocation authority at 0 bps.
    let video_budget = capacity;
    let grants = allocate_with_unmanaged_policy(
        video_budget,
        tracks,
        allow_pause,
        disable_estimation_unmanaged_tracks,
        current,
        subscribed,
    );
    plan_for_grants(video_budget, tracks, audio_count, &grants)
}

pub(crate) fn plan_for_grants(
    video_budget: Option<u64>,
    tracks: &[AllocTrack],
    audio_count: u64,
    grants: &[LayerGrant],
) -> AllocationPlan {
    let audio = audio_count.saturating_mul(AUDIO_ALLOWANCE_BPS);
    let video = AllocationPlan::video_cost(tracks, grants);
    let allocated_bps = audio.saturating_add(video);
    AllocationPlan {
        caps: grants.iter().map(|grant| grant.spatial).collect(),
        temporals: grants.iter().map(|grant| grant.temporal).collect(),
        allocated_bps,
        video_bps: video,
        video_budget_bps: video_budget,
        overshoot_bps: video_budget.map_or(0, |c| video.saturating_sub(c)),
    }
}

/// `Forwarder.GetNextHigherTransition`/`AllocateNextHigher` (forwarder.go:1640-1690,
/// :1532-1611): temporal up inside the granted spatial layer first, then spatial up
/// from temporal zero, both ranges stopping at the subscribed layer. An invalid grant
/// has no current layer, so the whole ladder is on offer and the base layer comes
/// before any upgrade.
///
/// The two Go entries differ in one predicate: `findNextHigher` also skips a cell
/// costing *less* than the granted one (`alreadyAllocated` is the target layer's own
/// cost, forwarder.go:1635-1637 and :1650), while `doAllocation` only skips an
/// unmeasured cell (:1539). `require_costlier` carries that difference rather than
/// letting a probe goal be set by a cheaper target.
fn next_layer_in_ladder(
    bitrates: &CostMatrix,
    from: LayerGrant,
    cap: LayerGrant,
    already: u64,
    require_costlier: bool,
) -> Option<LayerGrant> {
    let whole = |spatial_from| (spatial_from, cap.spatial, 0, cap.temporal);
    let mut ranges = [
        (from.spatial, from.spatial, from.temporal + 1, cap.temporal),
        whole(from.spatial + 1),
    ];
    if !from.valid() {
        ranges[0] = whole(0);
        ranges[1] = whole(cap.spatial + 1);
    }
    for (spatial_from, spatial_to, temporal_from, temporal_to) in ranges {
        for spatial in spatial_from..=spatial_to {
            for temporal in temporal_from..=temporal_to {
                let cost = bitrates[spatial as usize][temporal as usize];
                if cost == 0 || (require_costlier && cost < already) {
                    continue;
                }
                return Some(LayerGrant { spatial, temporal });
            }
        }
    }
    None
}

/// GetNextHigherTransition and the media boost try
/// simulcast overshoot only after exhausting the subscribed ladder.
/// Ordinary catch-up and SVC selectors never use this fallback.
pub(crate) fn probe_layer(track: &AllocTrack, from: LayerGrant, padding: bool) -> Option<LayerGrant> {
    let cap = track.cap();
    if !cap.valid() {
        return None;
    }
    let current = track.cost(from);
    let next = next_layer_in_ladder(&track.bitrates, from, cap, current, padding).or_else(|| {
        if !track.recovery.is_some_and(|target| target.simulcast) {
            return None;
        }
        for spatial in cap.spatial + 1..=MAX_SPATIAL {
            for temporal in 0..=MAX_TEMPORAL {
                let layer = LayerGrant { spatial, temporal };
                let cost = track.cost(layer);
                if cost > 0 && (!padding || cost >= current) {
                    return Some(layer);
                }
            }
        }
        None
    })?;
    // Go's maybeProbeWithMedia passes cChannelCapacityInfinity to
    // AllocateNextHigher. SVC selectors enforce this finite delta and
    // stop at the first unaffordable step, even if a later one is cheaper.
    const MEDIA_PROBE_HEADROOM_BPS: u64 = 100_000_000;
    if !padding && track.recovery.is_some_and(|target| target.svc)
        && track.cost(next).saturating_sub(current) > MEDIA_PROBE_HEADROOM_BPS
    {
        return None;
    }
    Some(next)
}

/// One reachable upgrade of a track from its granted layer, with its cost.
fn next_higher_cell(track: &AllocTrack, grant: LayerGrant) -> Option<(LayerGrant, u64)> {
    let next = probe_layer(track, grant, true)?;
    Some((next, track.cost(next)))
}

/// First measured step for ordinary catch-up or resumption. The caller
/// prices it against the available capacity.
pub(crate) fn next_boost_layer(
    bitrates: &CostMatrix,
    from: LayerGrant,
    cap: LayerGrant,
) -> Option<LayerGrant> {
    next_layer_in_ladder(bitrates, from, cap, 0, false)
}

/// The publisher's observed ladder is distinct from the allocator's
/// estimated costs, which can include declared rates for silent layers.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RecoveryTarget {
    desired: LayerGrant,
    available: [bool; 3],
    width: Option<i32>,
    measured: [[bool; 4]; 3],
    pub(crate) simulcast: bool,
    pub(crate) svc: bool,
    pub(crate) highest_published: Option<usize>,
}

/// Forwarder.getDistanceToDesired uses tracker activity before the first
/// bitrate sample and the measured temporal ceiling of the selected row.
pub(crate) fn recovery_target(
    cap: LayerGrant,
    highest: Option<i32>,
    rates: &CostMatrix,
    available: [bool; 3],
) -> Option<RecoveryTarget> {
    if !cap.valid() {
        return None;
    }
    let measured = rates
        .iter()
        .rposition(|row| row.iter().any(|&rate| rate > 0));
    // A bitrate window can close before the receiver's one-second temporal
    // sample. Use live prices now, but leave the subscriber ceiling intact.
    let width = highest.map(|t| t + 1);
    let highest = highest.unwrap_or(MAX_TEMPORAL);
    let active = available.iter().rposition(|&seen| seen);
    let desired = measured
        .max(active)
        .and_then(|top| {
            let spatial = top.min(cap.spatial as usize);
            let temporal = rates[spatial]
                .iter()
                .rposition(|&rate| rate > 0)
                .map(|t| t as i32)
                .or_else(|| (active > measured).then_some(highest))?;
            Some(LayerGrant {
                spatial: spatial as i32,
                temporal: temporal.min(highest).min(cap.temporal),
            })
        })
        .unwrap_or(LayerGrant {
            spatial: 0,
            temporal: 0,
        });
    Some(RecoveryTarget {
        desired,
        available,
        width,
        simulcast: false,
        svc: false,
        highest_published: measured.max(active),
        measured: rates.map(|row| row.map(|bps| bps != 0)),
    })
}

pub(crate) fn recovery_distance(track: &AllocTrack, grant: LayerGrant) -> f64 {
    let Some(RecoveryTarget { desired, width: Some(width), .. }) = track.recovery else {
        return 0.0;
    };
    let target = if grant.valid() {
        grant.spatial * width + grant.temporal
    } else {
        -width
    };
    let distance = desired.spatial * width + desired.temporal - target;
    f64::from(distance) / f64::from(width)
}

/// StreamAllocator.maybeProbeWithPadding uses signed int64 arithmetic
/// before applying the floor. Prober.AddCluster rejects nonpositive goals.
pub(crate) fn padding_probe_goal(
    expected: i64,
    delta: i64,
    overage_pct: i64,
    minimum: i64,
) -> Option<i64> {
    if delta < 0 {
        return None;
    }
    let overage = delta.wrapping_mul(overage_pct) / 100;
    let desired = expected.wrapping_add(overage.max(minimum));
    (desired > 0).then_some(desired)
}

#[derive(Clone, Copy)]
pub(crate) struct ProbeCandidate {
    priority: u8,
    distance: f64,
    pub payload: u64,
    pub delta: i64,
}

// Forwarder.ProvisionalAllocateGetBestWeightedTransition. A spatial
// switch costs a keyframe, so prefer temporal steps for comparable savings.
fn weighted_offer(track: &AllocTrack, from: LayerGrant) -> Option<(LayerGrant, u64)> {
    let rates = track.recovery_rates();
    let cap = track.cap();
    let price = track.cost(from);
    let highest = (0..=cap.temporal).rev().find(|&t| {
        (0..=cap.spatial).any(|s| rates[s as usize][t as usize] != 0)
    });
    let Some(highest) = highest else {
        return (price > 0).then_some((LayerGrant::PAUSED, price));
    };
    let mut best = None;
    let mut rank = (0.0_f32, 0_u64);
    for spatial in 0..=from.spatial {
        for temporal in 0..=from.temporal {
            let layer = LayerGrant { spatial, temporal };
            if layer == from {
                continue;
            }
            let saving = price.saturating_sub(rates[spatial as usize][temporal as usize]);
            let switch = if spatial != from.spatial { 10 } else { 0 };
            let cost = switch + (highest + 1) * (from.spatial - spatial)
                + from.temporal - temporal;
            let value = (saving as f32 / cost as f32, saving);
            if value > rank {
                rank = value;
                best = Some((layer, saving));
            }
        }
    }
    best
}

/// Resume one paused track without rebuilding unrelated subscriptions.
pub(crate) fn cooperative_resume(
    tracks: &[AllocTrack],
    grants: &mut [LayerGrant],
    index: usize,
    capacity: u64,
    allow_pause: bool,
) -> Vec<usize> {
    let track = tracks[index].for_recovery();
    let cap = track.cap();
    let Some(base) = next_boost_layer(&track.bitrates, LayerGrant::PAUSED, cap) else {
        return Vec::new();
    };
    cooperative_upgrade(tracks, grants, index, capacity, allow_pause, base)
}

/// A pending downgrade can lose its target sample while the higher
/// layer is still locked. Go allocateTrack prices the replacement without
/// this track, then asks donors only for the incremental cost.
pub(crate) fn cooperative_upgrade(
    tracks: &[AllocTrack],
    grants: &mut [LayerGrant],
    index: usize,
    capacity: u64,
    allow_pause: bool,
    target: LayerGrant,
) -> Vec<usize> {
    let from = grants[index];
    let previous = tracks[index].cost(from);
    let track = tracks[index].for_recovery();
    let cap = track.cap();
    let required = track.cost(target).saturating_sub(previous);
    let peers_cost = AllocationPlan::video_cost(tracks, grants).saturating_sub(previous);
    let spare = capacity.saturating_sub(peers_cost);
    if spare > 0 {
        // ProvisionalAllocate credits the previous provisional layer at each step.
        let mut best = LayerGrant::PAUSED;
        'layers: for spatial in 0..=cap.spatial {
            for temporal in 0..=MAX_TEMPORAL {
                let layer = LayerGrant { spatial, temporal };
                let rate = track.cost(layer);
                if !layer.affordable(cap) || rate == 0 {
                    continue;
                }
                if rate <= spare.saturating_add(track.cost(best)) {
                    best = layer;
                } else if !allow_pause && !best.valid() {
                    // ProvisionalAllocate forces the first measured layer.
                    // allocateTrack stops when its delta exceeds headroom
                    // and retries the minimum via cooperative offers below.
                    break 'layers;
                }
            }
        }
        if best.valid() {
            if best.above(from) {
                grants[index] = best;
            }
            return Vec::new();
        }
    }

    let mut peers: Vec<_> = (0..tracks.len())
        .filter(|&i| i != index && !tracks[i].exempt && grants[i].valid())
        .collect();
    peers.sort_by(|&a, &b| {
        tracks[a].priority.cmp(&tracks[b].priority).then_with(|| {
            recovery_distance(&tracks[a], grants[a])
                .total_cmp(&recovery_distance(&tracks[b], grants[b]))
        })
    });
    // Commit donor changes together only when they cover the delta.
    let mut offers = Vec::new();
    let mut acquired = 0_u64;
    for i in peers {
        if let Some((layer, saving)) = weighted_offer(&tracks[i], grants[i]) {
            offers.push((i, layer));
            acquired = acquired.saturating_add(saving);
            if acquired >= required {
                break;
            }
        }
    }
    // Only committed dry offers release a reservation. A paused
    // requester must never be mistaken for a contributing track.
    let mut released = Vec::new();
    if acquired >= required {
        for (peer, grant) in offers {
            if !grant.valid() {
                released.push(peer);
            }
            grants[peer] = grant;
        }
    }
    grants[index] = if !allow_pause || acquired >= required {
        target
    } else {
        LayerGrant::PAUSED
    };
    released
}

#[cfg(test)]
fn catch_up(tracks: &[AllocTrack], grants: &mut [LayerGrant], capacity: u64) {
    catch_up_with_state(tracks, grants, capacity, |_, _| None);
}

/// Go maybeBoostDeficientTracks spends only spare capacity. Re-rank after
/// each step, skipping a track whose immediate next layer does not fit.
pub(crate) fn catch_up_with_state(
    tracks: &[AllocTrack],
    grants: &mut [LayerGrant],
    capacity: u64,
    committed: impl Fn(usize, LayerGrant) -> Option<bool>,
) {
    let mut spare = capacity.saturating_sub(AllocationPlan::video_cost(tracks, grants));
    while spare > 0 {
        let choice = tracks
            .iter()
            .zip(grants.iter())
            .enumerate()
            .filter_map(|(index, (track, &grant))| {
                let track = &track.for_recovery();
                if !recovery_eligible(track, grant, committed(index, grant)) {
                    return None;
                }
                let next = next_boost_layer(&track.bitrates, grant, track.cap())?;
                let available = spare.saturating_add(track.cost(grant));
                let remaining = available.checked_sub(track.cost(next))?;
                Some((
                    track.priority,
                    recovery_distance(track, grant),
                    index,
                    next,
                    remaining,
                ))
            })
            .max_by(|a, b| {
                a.0.cmp(&b.0)
                    .then_with(|| a.1.total_cmp(&b.1))
                    .then_with(|| b.2.cmp(&a.2))
            });
        let Some((_, _, index, next, remaining)) = choice else {
            break;
        };
        grants[index] = next;
        spare = remaining;
    }
}

// Go IsDeficient reads lastAllocation, even when a new rate sample
// changes the price. Recompute only after committing a different layer.
pub(crate) fn recovery_eligible(track: &AllocTrack, grant: LayerGrant, committed: Option<bool>) -> bool {
    !track.exempt && track.cap().valid()
        && committed.unwrap_or_else(|| deficient_at_rates(track, grant))
}

#[cfg(test)]
fn probe_candidate(
    tracks: &[AllocTrack],
    plan: &AllocationPlan,
    locked: impl FnMut(usize, LayerGrant) -> bool,
) -> Option<ProbeCandidate> {
    probe_with_state(tracks, plan, |_, _| None, locked)
}

/// MaxDistanceSorter ranks deficient managed tracks by priority, then distance.
/// Select the first reachable transition without sorting or allocating a list.
pub(crate) fn probe_with_state(
    tracks: &[AllocTrack],
    plan: &AllocationPlan,
    committed: impl Fn(usize, LayerGrant) -> Option<bool>,
    mut locked: impl FnMut(usize, LayerGrant) -> bool,
) -> Option<ProbeCandidate> {
    let mut best: Option<ProbeCandidate> = None;
    for (index, track) in tracks.iter().enumerate() {
        let grant = plan.grant(index);
        let track = &track.for_recovery();
        // GetNextHigherTransition waits for a valid target to lock. A
        // paused track has no target and can still probe for its base layer.
        if !recovery_eligible(track, grant, committed(index, grant))
            || (grant.valid() && !locked(index, grant))
        {
            continue;
        }
        let Some((_, next_cost)) = next_higher_cell(track, grant) else {
            continue;
        };
        let distance = recovery_distance(track, grant);
        if best.as_ref().is_some_and(|prior| {
            prior.priority > track.priority
                || (prior.priority == track.priority && prior.distance >= distance)
        }) {
            continue;
        }
        let current = track.cost(grant);
        let payload = plan
            .video_bps
            .saturating_sub(current)
            .saturating_add(next_cost);
        // `Forwarder.GetNextHigherTransition`: the delta is the two layer
        // bitrates of this track, not the total budget it implies.
        let delta = next_cost.saturating_sub(current) as i64;
        best = Some(ProbeCandidate {
            priority: track.priority,
            distance,
            payload,
            delta,
        });
    }
    best
}

impl ProbeCandidate {
    pub(crate) fn wire_budget(self) -> u64 {
        self.payload.saturating_add(self.payload.div_ceil(9))
    }
}

#[cfg(test)]
/// Wire budget for the same transition used to set the probe goal.
pub(crate) fn next_probe_budget(tracks: &[AllocTrack], plan: &AllocationPlan) -> Option<u64> {
    probe_candidate(tracks, plan, |_, _| true).map(ProbeCandidate::wire_budget)
}

#[cfg(test)]
pub(crate) fn next_probe_payload(tracks: &[AllocTrack], plan: &AllocationPlan) -> Option<u64> {
    probe_candidate(tracks, plan, |_, _| true).map(|candidate| candidate.payload)
}

/// `Track.GetNextHigherTransition` for the track `maybeProbeWithPadding` would
/// pick: `Some(delta)` is upstream's `available == true` (a zero delta still
/// probes), `None` means no higher layer is reachable and nothing is scheduled.
#[cfg(test)]
pub(crate) fn next_probe_transition(tracks: &[AllocTrack], plan: &AllocationPlan) -> Option<i64> {
    probe_candidate(tracks, plan, |_, _| true).map(|candidate| candidate.delta)
}

/// The spatial projection of a cost matrix: the cost of the highest measured cell, which is what
/// the sealed `alloc cost sample` records mean by `observed`/`resolved`. Go's
/// `getOptimalBandwidthNeeded` walks the temporal axis downwards from the subscribed cap, so this
/// is the top of the ladder rather than its widest rung. Both sources produce an increasing
/// column: the packet tracker sums the prefixes in `BitrateTemporalCumulative`
/// (`streamtracker.go:234-260`) and the dependency-descriptor tracker charges a packet to *every*
/// present decode target of its frame (`streamtracker_dd.go:206-223`), so a frame needed by T0 and T1
/// lands in both cells and the top measured rung is the whole spatial layer.
pub(crate) fn spatial_costs(matrix: &CostMatrix) -> [u64; 3] {
    std::array::from_fn(|spatial| column_cost(&matrix[spatial]))
}

/// The cost of a whole spatial layer as Go prices it: the last measured temporal cell.
pub(crate) fn column_cost(column: &[u64; 4]) -> u64 {
    column
        .iter()
        .rev()
        .copied()
        .find(|cost| *cost > 0)
        .unwrap_or(0)
}

/// `ProvisionalAllocateCommit`'s deficient rule (forwarder.go:1488-1503): a grant
/// above the subscribed layer, or one that already costs the optimal layer, clears the
/// track. Serving a lower temporal of the wanted spatial is still deficient, which is
/// what keeps a ladder step scheduled after the base cell is granted.
pub(crate) fn is_deficient(track: &AllocTrack, grant: LayerGrant) -> bool {
    // A silent encoding can have a reservation but cannot make a subscriber
    // deficient. A dry feed has zero optimal demand even when paused.
    deficient_at_rates(&track.for_recovery(), grant)
}

fn deficient_at_rates(track: &AllocTrack, grant: LayerGrant) -> bool {
    if track.exempt || track.max_spatial < 0 {
        return false;
    }
    !(grant.above(track.cap()) || track.cost(grant) >= optimal(track).1)
}

/// Total bitrate wanted if every track got its desired layer (BWE probing target).
pub(crate) fn desired_usage(tracks: &[AllocTrack]) -> u64 {
    tracks
        .iter()
        .filter(|t| t.max_spatial >= 0)
        .map(|t| optimal(&t.for_recovery()).1)
        .fold(0u64, u64::saturating_add)
}

/// Returns one spatial cap per input track (same order). `capacity = None` means no
/// estimate yet: everything gets its desired layer. The upstream-shaped entry the
/// allocator tests drive; production names the unmanaged-track policy explicitly.
#[cfg(test)]
pub(crate) fn allocate(
    capacity: Option<u64>,
    tracks: &[AllocTrack],
    allow_pause: bool,
) -> Vec<LayerGrant> {
    allocate_with_unmanaged_policy(
        capacity, &mut tracks.to_vec(), allow_pause, false, |_| INVALID_SPATIAL,
        |i| tracks[i].cap(),
    )
}

/// `StreamAllocator.allocateAllTracks` (streamallocator.go:1204-1226): the
/// provisional pass walks the whole `(spatial, temporal)` ladder lowest-cost
/// first, offering every managed track each cell before moving up, so a track
/// takes the cheapest sub-step it can afford rather than the only whole layer.
fn allocate_with_unmanaged_policy(
    capacity: Option<u64>,
    tracks: &mut [AllocTrack],
    allow_pause: bool,
    disable_estimation_unmanaged_tracks: bool,
    current: impl Fn(usize) -> i32,
    subscribed: impl Fn(usize) -> LayerGrant,
) -> Vec<LayerGrant> {
    // The desired layer charges what Go charges for it: `getOptimalBandwidthNeeded`
    // (forwarder.go:2524-2545) walks the ladder down from the subscribed layer, so a
    // source with fewer temporal layers than the subscriber allows is still priced.
    let mut grants: Vec<LayerGrant> = tracks
        .iter_mut()
        .enumerate()
        .map(|(index, t)| {
            // allocateAllTracks commits AllocateOptimal for unmanaged shares
            // before spending the remaining bandwidth on managed streams.
            if t.exempt {
                return t.optimal_grant(current(index));
            }
            if t.max_spatial < 0 {
                return LayerGrant {
                    spatial: INVALID_SPATIAL,
                    temporal: INVALID_SPATIAL,
                };
            }
            optimal(t).0
        })
        .collect();
    let Some(capacity) = capacity else {
        return grants;
    };

    let mut remaining = capacity;
    if !disable_estimation_unmanaged_tracks {
        for (track, &grant) in tracks.iter().zip(&grants) {
            if track.exempt {
                remaining = remaining.saturating_sub(track.cost(grant));
            }
        }
    }

    // Go allocateAllTracks takes the Pause path before inspecting the
    // ladders when exempt streams have exhausted the channel. A dry feed
    // loses its target too, but does not become bandwidth-deficient.
    if remaining == 0 && allow_pause {
        for (track, grant) in tracks.iter().zip(&mut grants) {
            if !track.exempt {
                *grant = LayerGrant::PAUSED;
            }
        }
        return grants;
    }

    // The provisional pass orders layers spatially first. A lower spatial
    // row can still offer a temporal layer above the cap's temporal index,
    // even when getOptimalBandwidthNeeded finds no measured cell.
    let mut managed: Vec<usize> = (0..tracks.len())
        .filter(|&i| !tracks[i].exempt && tracks[i].cap().valid())
        .collect();
    // Go TrackSorter compares the subscription before codec and source
    // limits are applied to the cells eligible for forwarding.
    managed.sort_by_key(|&i| {
        let layer = subscribed(i);
        std::cmp::Reverse((tracks[i].priority, layer.spatial, layer.temporal))
    });

    let mut granted: Vec<Option<LayerGrant>> = vec![None; tracks.len()];
    for spatial in 0..=MAX_SPATIAL {
        for temporal in 0..=MAX_TEMPORAL {
            for &i in &managed {
                let t = &tracks[i];
                let layer = LayerGrant { spatial, temporal };
                // `ProvisionalAllocate` refuses a layer above the subscribed
                // maximum before any capacity check (forwarder.go:1156-1164):
                // for these codecs overshoot is not okay.
                if !layer.affordable(t.cap()) {
                    continue;
                }
                let needed = t.bitrates[spatial as usize][temporal as usize];
                if needed == 0 {
                    continue;
                }
                let already = granted[i].map(|g| t.cost(g)).unwrap_or(0);
                // Go's provisional pass takes the first measured layer when pause
                // is disabled, even over budget. Charge it before any upgrades.
                if needed <= remaining.saturating_add(already)
                    || (!allow_pause && granted[i].is_none())
                {
                    remaining = remaining.saturating_add(already).saturating_sub(needed);
                    granted[i] = Some(layer);
                }
            }
        }
    }

    for &i in &managed {
        if let Some(layer) = granted[i] {
            grants[i] = layer;
        } else if tracks[i].cost(grants[i]) != 0 {
            // An unfunded measured optimum is a bandwidth pause. With no
            // optimum, leave the dry target for commit_dry_target to resolve.
            grants[i] = LayerGrant::PAUSED;
        }
    }
    grants
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::time::Duration;

    /// A cost with no temporal resolution, booked the way an unmeasured column is
    /// charged: the whole rate in the highest grantable cell of that spatial layer.
    fn whole(rate: u64) -> [u64; 4] {
        [0, 0, 0, rate]
    }

    fn rows(b: [u64; 3]) -> CostMatrix {
        std::array::from_fn(|spatial| whole(b[spatial]))
    }

    fn track(priority: u8, max: i32, b: [u64; 3]) -> AllocTrack {
        AllocTrack {
            priority,
            max_spatial: max,
            max_temporal: MAX_TEMPORAL,
            recovery: None,
            bitrates: rows(b),
            exempt: false,
        }
    }

    /// The spatial projection the pre-ladder tests asserted on.
    fn spatial(grants: &[LayerGrant]) -> Vec<i32> {
        grants.iter().map(|grant| grant.spatial).collect()
    }

    const B: [u64; 3] = [150_000, 500_000, 1_700_000];

    #[test]
    fn pacer_idle_uses_the_last_stamped_output_and_a_strict_deadline() {
        use rtc_core::config::PolicyDuration;
        let sent = Instant::now();
        let wait = PolicyDuration::from_millis(10);
        let deadline = sent + std::time::Duration::from_millis(10);
        assert!(pacer_idle(None, sent, wait));
        assert!(!pacer_idle(Some(sent), deadline, wait));
        assert!(pacer_idle(Some(sent), deadline + std::time::Duration::from_nanos(1), wait));
        assert!(pacer_idle(Some(sent), sent, PolicyDuration::from_nanos(-1)));
    }

    #[test]
    fn committed_deficit_survives_repricing_until_the_next_transition() {
        let low = LayerGrant { spatial: 0, temporal: 0 };
        let high = LayerGrant { spatial: 1, temporal: 0 };
        // Equal measured rates still permit a zero-delta transition.
        let mut tracks = [ladder(1, 1, [[500, 0, 0, 0], [500, 0, 0, 0], [0; 4]])];
        let mut grants = [low];
        let committed = |_, grant| (grant == low).then_some(true);
        let plan = plan_for_grants(Some(501), &tracks, 0, &grants);
        let probe = probe_with_state(&tracks, &plan, committed, |_, _| true).unwrap();
        assert_eq!(probe.delta, 0);
        catch_up_with_state(&tracks, &mut grants, 501, committed);
        assert_eq!(grants, [high]);

        // New demand alone cannot turn a stable grant into a probe candidate.
        tracks[0].bitrates[1][0] = 700;
        grants = [low];
        let stable = |_, _| Some(false);
        assert!(probe_with_state(&tracks, &plan, stable, |_, _| true).is_none());
        catch_up_with_state(&tracks, &mut grants, 800, stable);
        assert_eq!(grants, [low]);
    }

    #[test]
    fn cooperative_upgrade_credits_old_target_and_only_borrows_the_delta() {
        let low = LayerGrant { spatial: 0, temporal: 0 };
        let high = LayerGrant { spatial: 1, temporal: 0 };
        let mut receiver = track(PRIORITY_DEFAULT, 1, [0, 500, 0]);
        receiver.bitrates = [[0; 4], [500, 0, 0, 0], [0; 4]];
        receiver.recovery = recovery_target(receiver.cap(), Some(0), &receiver.bitrates, [false, true, false]);
        receiver.price_allocation(Some((low, 300)));
        let mut donor = track(PRIORITY_DEFAULT, 1, [200, 400, 0]);
        donor.bitrates = [[200; 4], [400; 4], [0; 4]];
        let tracks = [receiver, donor];
        for (capacity, expected) in [(900, high), (700, low)] {
            let mut grants = [low, high];
            cooperative_upgrade(&tracks, &mut grants, 0, capacity, true, high);
            assert_eq!(grants, [high, expected]);
        }
    }

    #[test]
    fn cooperative_no_pause_stops_at_first_forced_layer_before_requesting_donors() {
        // A higher spatial encoding can be cheaper than the lower one.
        // Only allowPause may skip the unaffordable first candidate.
        let mut donor = track(PRIORITY_DEFAULT, 1, [200, 600, 0]);
        donor.bitrates = [[200; 4], [600; 4], [0; 4]];
        let tracks = [track(PRIORITY_DEFAULT, 1, [300, 100, 0]), donor];
        let high = LayerGrant { spatial: 1, temporal: MAX_TEMPORAL };
        for (pause, expected) in [(true, [1, 1]), (false, [0, 0])] {
            let mut grants = [LayerGrant::PAUSED, high];
            cooperative_resume(&tracks, &mut grants, 0, 750, pause);
            assert_eq!(spatial(&grants), expected);
        }
    }

    #[test]
    fn probe_catch_up_keeps_existing_layers_and_skips_unaffordable_steps() {
        let tracks = [
            track(PRIORITY_SCREENSHARE, 1, [100, 800, 0]),
            track(PRIORITY_DEFAULT, 2, [100, 300, 400]),
        ];
        let mut grants = [
            LayerGrant {
                spatial: 0,
                temporal: MAX_TEMPORAL,
            },
            LayerGrant {
                spatial: 1,
                temporal: MAX_TEMPORAL,
            },
        ];
        catch_up(&tracks, &mut grants, 399);
        assert_eq!(spatial(&grants), [0, 1]);
        catch_up(&tracks, &mut grants, 500);
        assert_eq!(spatial(&grants), [0, 2]);
        catch_up(&tracks, &mut grants, 1200);
        assert_eq!(spatial(&grants), [1, 2]);
    }

    #[test]
    fn unmanaged_dry_share_keeps_its_locked_layer_during_channel_reallocation() {
        let mut share = ladder(PRIORITY_SCREENSHARE, 2, [[0; 4]; 3]);
        share.exempt = true;
        share.recovery = recovery_target(share.cap(), Some(1), &share.bitrates, [false; 3]);
        share.price_allocation(None);
        let camera = track(PRIORITY_DEFAULT, 0, [200_000, 0, 0]);
        let mut tracks = [share, camera];
        let plan = plan_with_current_layers(
            Some(200_000), &mut tracks, 0, true, false, |index| {
                assert_eq!(index, 0);
                0
            }, |_| LayerGrant { spatial: 0, temporal: 3 },
        );
        assert_eq!(plan.grant(0), LayerGrant { spatial: 0, temporal: 1 });
        assert_eq!(plan.caps[1], 0);
        assert_eq!(plan.video_bps, 200_000);
    }

    #[test]
    fn disabled_unmanaged_estimation_preserves_optimal_share_but_does_not_charge_managed_budget() {
        let mut share = track(PRIORITY_SCREENSHARE, 0, [500_000, 0, 0]);
        share.exempt = true;
        let camera = track(PRIORITY_DEFAULT, 0, [200_000, 0, 0]);
        let tracks = [share, camera];
        let charged = plan_with_unmanaged_policy(Some(500_000), &tracks, 0, true, false);
        let excluded = plan_with_unmanaged_policy(Some(500_000), &tracks, 0, true, true);
        assert_eq!(charged.caps, [0, -1]);
        assert_eq!(excluded.caps, [0, 0]);
        assert_eq!(charged.allocated_bps, 500_000);
        assert_eq!(
            excluded.allocated_bps, 700_000,
            "total actual output is not hidden from stats"
        );
        assert_eq!(excluded.video_budget_bps, charged.video_budget_bps);
        assert_eq!(
            desired_usage(&tracks),
            700_000,
            "fixed source expected usage still includes unmanaged video"
        );
        let zero = plan_with_unmanaged_policy(Some(0), &tracks, 0, true, true);
        assert_eq!(zero.caps, [0, -1], "no invented managed capacity grant");
        assert_eq!(
            plan_with_unmanaged_policy(None, &tracks, 0, true, true).caps,
            [0, 0]
        );
    }

    #[test]
    fn no_estimate_is_unconstrained() {
        let t = vec![track(1, 2, B), track(1, 1, B)];
        assert_eq!(spatial(&allocate(None, &t, false)), vec![2, 1]);
    }

    #[test]
    fn plenty_of_capacity_gives_desired() {
        let t = vec![track(1, 2, B), track(1, 2, B)];
        assert_eq!(spatial(&allocate(Some(10_000_000), &t, false)), vec![2, 2]);
        assert_eq!(desired_usage(&t), 3_400_000);
    }

    #[test]
    fn lowest_layers_first_then_priority() {
        // layer 0 for both (300k), then layer 1 for the screenshare first (priority)
        let t = vec![track(1, 2, B), track(PRIORITY_SCREENSHARE, 2, B)];
        assert_eq!(spatial(&allocate(Some(800_000), &t, false)), vec![0, 1]);
        assert_eq!(spatial(&allocate(Some(1_000_000), &t, false)), vec![1, 1]);
    }

    #[test]
    fn starved_track_gets_lowest_or_pauses() {
        let t = vec![track(1, 2, B)];
        assert_eq!(spatial(&allocate(Some(10_000), &t, false)), vec![0]);
        assert_eq!(spatial(&allocate(Some(10_000), &t, true)), vec![-1]);
        assert_eq!(spatial(&allocate(Some(0), &t, true)), vec![-1]);
    }

    #[test]
    fn provisional_allocation_charges_unpausable_minimum_before_upgrades() {
        let tracks = [track(2, 2, [50, 200, 0]), track(1, 2, [400, 0, 0])];
        let sparse = [track(1, 2, [0, 400, 0])];
        let vectors = [
            (
                "reserve_unpausable_base_before_upgrade",
                tracks.as_slice(),
                300,
                false,
                vec![0, 0],
                450,
            ),
            (
                "pause_allows_upgrade",
                tracks.as_slice(),
                300,
                true,
                vec![1, -1],
                200,
            ),
            (
                "force_first_measured_sparse_layer",
                sparse.as_slice(),
                300,
                false,
                vec![1],
                400,
            ),
            (
                "pause_sparse_layer_over_budget",
                sparse.as_slice(),
                300,
                true,
                vec![-1],
                0,
            ),
            (
                "fully_funded_upgrade",
                tracks.as_slice(),
                600,
                false,
                vec![1, 0],
                600,
            ),
        ];
        let mut actual = Vec::new();
        let mut expected = Vec::new();
        for (name, input, capacity, allow_pause, want, usage) in vectors {
            let caps = spatial(&allocate(Some(capacity), input, allow_pause));
            let granted_bps = input
                .iter()
                .zip(&caps)
                .filter_map(|(t, cap)| {
                    usize::try_from(*cap)
                        .ok()
                        .map(|index| spatial_costs(&t.bitrates)[index])
                })
                .sum::<u64>();
            eprintln!("{name}: caps={caps:?} usage={granted_bps}");
            actual.push((caps, granted_bps));
            expected.push((want, usage));
        }
        assert_eq!(actual, expected);
    }

    #[test]
    fn exempt_usage_is_subtracted() {
        let mut share = track(PRIORITY_SCREENSHARE, 0, [2_000_000, 0, 0]);
        share.exempt = true;
        let t = vec![share, track(1, 2, B)];
        assert_eq!(spatial(&allocate(Some(2_700_000), &t, false)), vec![0, 1]);
    }

    #[test]
    fn dry_feed_loses_its_target_without_bandwidth_deficiency_at_zero_budget() {
        let mut share = track(2, 0, [500_000, 0, 0]);
        share.exempt = true;
        let tracks = [share, track(1, 2, [0; 3]), track(1, 2, B)];
        let exhausted = plan(Some(500_000), &tracks, 0, true);
        assert_eq!(exhausted.caps, [0, -1, -1]);
        assert!(!is_deficient(&tracks[1], exhausted.grant(1)));
        assert!(is_deficient(&tracks[2], exhausted.grant(2)));
        assert_eq!(plan(Some(500_001), &tracks, 0, true).caps[1], 2);
        assert_eq!(plan(Some(500_000), &tracks, 0, false).caps[1], 2);
    }

    #[test]
    fn unknown_bitrates_do_not_block() {
        let t = vec![track(1, 2, [0, 0, 0])];
        assert_eq!(spatial(&allocate(Some(100_000), &t, true)), vec![2]);
        // a layer that was never seen is not granted when others are measured
        let t = vec![track(1, 2, [150_000, 0, 1_700_000])];
        assert_eq!(spatial(&allocate(Some(1_000_000), &t, false)), vec![0]);
    }

    #[test]
    fn disabled_tracks_are_skipped() {
        let t = vec![track(1, -1, B), track(1, 2, B)];
        assert_eq!(spatial(&allocate(Some(10_000_000), &t, false)), vec![-1, 2]);
    }
    #[test]
    fn audio_is_counted_but_never_reserved_against_video() {
        let tracks = vec![track(1, 2, B), track(1, 2, B)];
        let p = plan(Some(500_000), &tracks, 1, true);
        assert_eq!(p.video_budget_bps, Some(500_000));
        assert_eq!(p.caps, [0, 0]);
        assert_eq!(p.allocated_bps, 364_000);
        assert_eq!(p.overshoot_bps, 0);
        // Two base layers fit in exactly 300k of capacity. A wire haircut plus
        // an audio reservation would have shrunk the budget below them.
        assert_eq!(plan(Some(300_000), &tracks, 1, true).caps, [0, 0]);
    }

    /// The grant boundary the congestion leg actually crosses: one audio track
    /// alongside the measured base layer, at the committed capacity the estimate
    /// craters to and at the capacity that must still pause it.
    #[test]
    fn measured_congestion_capacity_grants_the_base_layer_it_measures() {
        let t = track(1, 2, [160_481, 481_443, 1_444_328]);
        assert_eq!(
            plan(Some(203_319), std::slice::from_ref(&t), 1, true).caps,
            [0]
        );
        assert_eq!(plan(Some(41_423), &[t], 1, true).caps, [-1]);
    }

    #[test]
    fn managed_budget_is_conserved_across_capacity_and_priority() {
        let tracks = vec![
            track(1, 2, B),
            track(PRIORITY_SCREENSHARE, 2, B),
            track(1, 1, B),
        ];
        for capacity in (0..=7_000_000).step_by(12_345) {
            let p = plan(Some(capacity), &tracks, 1, true);
            // Audio is intentionally not paused; it is added on top of a video
            // grant total that never exceeds the capacity the oracle names.
            let video = p.allocated_bps.saturating_sub(AUDIO_ALLOWANCE_BPS);
            assert!(video <= capacity);
            assert!(p.allocated_bps <= capacity + AUDIO_ALLOWANCE_BPS);
            assert_eq!(p.overshoot_bps, 0);
        }
    }

    #[test]
    fn pause_then_restore_recomputes_targets_without_overshoot() {
        let tracks = vec![track(1, 2, B), track(PRIORITY_SCREENSHARE, 2, B)];
        assert_eq!(plan(Some(100_000), &tracks, 1, true).caps, [-1, -1]);
        assert_eq!(plan(Some(300_000), &tracks, 1, true).caps, [0, 0]);
        assert_eq!(plan(Some(1_000_000), &tracks, 1, true).caps, [1, 1]);
        assert_eq!(plan(Some(5_000_000), &tracks, 1, true).caps, [2, 2]);
    }

    #[test]
    fn exempt_and_unpausable_costs_report_explicit_overshoot() {
        let mut share = track(PRIORITY_SCREENSHARE, 0, [1_000_000, 0, 0]);
        share.exempt = true;
        let p = plan(Some(500_000), &[share, track(1, 2, B)], 1, false);
        assert_eq!(p.caps, [0, 0]);
        assert_eq!(p.allocated_bps, 1_214_000);
        assert_eq!(p.overshoot_bps, 650_000);
    }
    fn observation(at: Instant, rates: [u64; 3]) -> LayerBitrateObservation {
        matrix(at, rows(rates))
    }

    /// A completed window that already carries the temporal cumulative ladder.
    fn matrix(at: Instant, bitrates: CostMatrix) -> LayerBitrateObservation {
        LayerBitrateObservation {
            generation: 1,
            dd_active_layers: None,
            completed_at: [Some(at); 3],
            bitrates,
        }
    }

    /// A track whose cost already carries temporal resolution.
    fn ladder(priority: u8, max: i32, bitrates: CostMatrix) -> AllocTrack {
        AllocTrack {
            priority,
            max_spatial: max,
            max_temporal: MAX_TEMPORAL,
            recovery: None,
            bitrates,
            exempt: false,
        }
    }

    /// The spatial projection of a `resolve` result, i.e. the numbers the
    /// pre-ladder cache returned as `[u64; 3]`.
    fn charges(
        cache: &mut LayerBitrateCache,
        sid: &TrackSid,
        observed: LayerBitrateObservation,
        declared: [u64; 3],
        now: Instant,
    ) -> [u64; 3] {
        spatial_costs(&cache.resolve(sid, observed, declared, MAX_TEMPORAL, now))
    }

    /// The oracle assigns `s.bitrate[i] = bytes*8/diff` on every report
    /// (`streamtracker.go:298-317`), so each completed window prices itself. These are
    /// the three sealed witness intervals of a starved `#432` pass under a 90 377 bps
    /// budget: the burst window is unaffordable and the dipped one is not, which is the
    /// shape the retained peak turned into a three-second pause.
    #[test]
    fn a_dipped_window_is_priced_at_the_dip_not_at_the_retained_peak() {
        let now = Instant::now();
        let sid = TrackSid::from("TR_cost_trace");
        let mut cache = LayerBitrateCache::default();
        let mut granted = Vec::new();
        for (epoch, low) in [114_488, 85_880, 71_710].into_iter().enumerate() {
            let at = now + Duration::from_secs(epoch as u64);
            let cost = charges(
                &mut cache,
                &sid,
                observation(at, [low, 500_000, 1_700_000]),
                [0; 3],
                at,
            );
            assert_eq!(cost[0], low);
            let track = track(1, 2, cost);
            let p = plan(Some(90_377), std::slice::from_ref(&track), 1, true);
            if epoch == 0 {
                // The unaffordable window is charged exactly what the oracle would
                // refuse it for: the burst rate, not a retained peak above it.
                assert_eq!(p.allocated_bps, AUDIO_ALLOWANCE_BPS);
            }
            granted.push(p.caps[0]);
        }
        assert_eq!(granted, [-1, 0, 0]);
    }

    #[test]
    fn a_completed_window_takes_effect_at_its_epoch_and_polls_add_no_sample() {
        let now = Instant::now();
        let sid = TrackSid::from("TR_epoch");
        let mut cache = LayerBitrateCache::default();
        charges(
            &mut cache,
            &sid,
            observation(now, [300_000, 0, 0]),
            [0; 3],
            now,
        );
        let next = now + Duration::from_secs(1);
        let low = observation(next, [100_000, 0, 0]);
        assert_eq!(charges(&mut cache, &sid, low, [0; 3], next)[0], 100_000);
        for millis in 1001..4000 {
            assert_eq!(
                charges(
                    &mut cache,
                    &sid,
                    low,
                    [0; 3],
                    now + Duration::from_millis(millis)
                )[0],
                100_000
            );
        }
        // A stale epoch reported after the newer one cannot undo it: the row is chosen
        // by completion time, not by arrival order.
        assert_eq!(
            charges(
                &mut cache,
                &sid,
                observation(now, [900_000, 0, 0]),
                [0; 3],
                next + Duration::from_secs(1)
            )[0],
            100_000
        );
    }

    /// The temporal axis is replaced cell by cell as well: Go's `BitrateTemporalCumulative`
    /// clears everything above a layer that reported nothing this window, so the dipped row
    /// releases the upper rungs instead of keeping the burst prices. The grant is the graded
    /// part — under the retained peak the same 800 kbps budget buys T2 of a source that is
    /// only producing T0, and the temporal downgrade never happens.
    #[test]
    fn the_newest_row_replaces_every_cell_of_the_temporal_ladder() {
        let now = Instant::now();
        let sid = TrackSid::from("TR_ladder");
        let mut cache = LayerBitrateCache::default();
        cache.resolve(
            &sid,
            matrix(
                now,
                [[200_000, 400_000, 700_000, 1_200_000], [0; 4], [0; 4]],
            ),
            [0; 3],
            MAX_TEMPORAL,
            now,
        );
        let at = now + Duration::from_secs(1);
        let resolved = cache.resolve(
            &sid,
            matrix(at, [[200_000, 0, 0, 0], [0; 4], [0; 4]]),
            [0; 3],
            MAX_TEMPORAL,
            at,
        );
        assert_eq!(
            resolved[0],
            [200_000, 0, 0, 0],
            "a temporal cell that went silent is unpriced, not pinned at its burst rate"
        );
        assert_eq!(spatial_costs(&resolved)[0], 200_000);
        assert_eq!(
            resolved[1],
            [0, 0, 0, 500_000],
            "a spatial layer with no measurement keeps the whole-spatial charge in the cell the \
             subscriber can actually be granted, so it stays grantable rather than a forced T0"
        );
        let step = ladder(1, 0, resolved);
        let plan = plan(Some(800_000), std::slice::from_ref(&step), 0, true);
        assert_eq!(
            (plan.caps.as_slice(), plan.temporals.as_slice()),
            (&[0][..], &[0][..]),
            "the unmeasured rungs are unaffordable-by-absence, so the climb stops at T0"
        );
        assert_eq!(plan.allocated_bps, 200_000);
        let silent = at + Duration::from_secs(1);
        assert_eq!(
            charges(&mut cache, &sid, observation(silent, [0; 3]), [0; 3], silent)[0],
            200_000,
            "silence must not revive the previous 1.2 Mbps temporal layer"
        );
    }

    #[test]
    fn paused_layer_measurements_do_not_become_free() {
        let now = Instant::now();
        let sid = TrackSid::from("TR_cost");
        let mut cache = LayerBitrateCache::default();
        assert_eq!(
            charges(&mut cache, &sid, observation(now, B), [0; 3], now),
            B
        );
        let at = now + Duration::from_secs(1);
        assert_eq!(
            charges(
                &mut cache,
                &sid,
                observation(at, [120_000, 0, 0]),
                [0; 3],
                at
            ),
            [120_000, 500_000, 1_700_000]
        );
        let at = at + Duration::from_secs(1);
        let restored = charges(&mut cache, &sid, observation(at, [0; 3]), [0; 3], at);
        assert_eq!(restored, [120_000, 500_000, 1_700_000]);
        assert_eq!(
            spatial(&allocate(Some(100_000), &[track(1, 2, restored)], true)),
            [-1]
        );
        cache.retain(&HashSet::new());
        assert!(cache.0.is_empty());
    }

    #[test]
    fn new_high_cost_is_immediate_and_never_spends_more_than_fixed_budget() {
        let now = Instant::now();
        let sid = TrackSid::from("TR_up");
        let mut cache = LayerBitrateCache::default();
        charges(
            &mut cache,
            &sid,
            observation(now, [100_000, 0, 0]),
            [0; 3],
            now,
        );
        let at = now + Duration::from_secs(1);
        let cost = charges(
            &mut cache,
            &sid,
            observation(at, [300_000, 0, 0]),
            [0; 3],
            at,
        );
        assert_eq!(cost[0], 300_000);
        let plan = plan(Some(200_000), &[track(1, 2, cost)], 1, true);
        assert_eq!(plan.caps, [-1]);
        assert_eq!(plan.overshoot_bps, 0);
    }

    /// The cache holds one row per spatial layer, so its footprint is bounded by the
    /// ladder rather than by the reporting rate. The cadence is deliberately faster than
    /// Go's minimum (`streamtracker.go` starts at 500 ms) and the values strictly
    /// descending, so a cache that retained across windows would freeze on the first row.
    #[test]
    fn newest_row_storage_is_bounded_by_ladder_shape_not_window_count() {
        let now = Instant::now();
        let sid = TrackSid::from("TR_bound");
        let mut cache = LayerBitrateCache::default();
        for epoch in 0..100 {
            let at = now + Duration::from_millis(epoch * 500);
            let cost = [
                900_000 - epoch * 1_000,
                1_900_000 - epoch * 1_000,
                2_900_000 - epoch * 1_000,
            ];
            assert_eq!(
                charges(&mut cache, &sid, observation(at, cost), [0; 3], at),
                cost
            );
        }
        let history = cache.0.get(&sid).expect("the track keeps a row");
        assert_eq!(
            history.current,
            rows([801_000, 1_801_000, 2_801_000]),
            "the retained rows are exactly the newest completed window"
        );
        assert_eq!(
            history.last_epoch,
            [Some(now + Duration::from_millis(99 * 500)); 3]
        );
    }

    #[test]
    fn source_generation_partial_future_and_old_epochs_do_not_reuse_old_costs() {
        let now = Instant::now();
        let sid = TrackSid::from("TR_rebind");
        let mut cache = LayerBitrateCache::default();
        charges(&mut cache, &sid, observation(now, B), [0; 3], now);
        let partial = LayerBitrateObservation {
            generation: 2,
            dd_active_layers: None,
            completed_at: [None; 3],
            bitrates: rows([9_000_000; 3]),
        };
        assert_eq!(
            charges(&mut cache, &sid, partial, [80_000, 200_000, 600_000], now),
            [80_000, 200_000, 600_000]
        );
        let future = LayerBitrateObservation {
            generation: 2,
            dd_active_layers: None,
            completed_at: [Some(now + Duration::from_secs(1)); 3],
            bitrates: rows([9_000_000; 3]),
        };
        assert_eq!(
            charges(&mut cache, &sid, future, [80_000, 200_000, 600_000], now),
            [80_000, 200_000, 600_000]
        );
        let at = now + Duration::from_secs(2);
        let measured = LayerBitrateObservation {
            generation: 2,
            ..observation(at, [90_000, 220_000, 650_000])
        };
        assert_eq!(
            charges(&mut cache, &sid, measured, [9_000_000; 3], at),
            [90_000, 220_000, 650_000]
        );
        let older = LayerBitrateObservation {
            generation: 2,
            ..observation(now, [9_000_000; 3])
        };
        assert_eq!(
            charges(&mut cache, &sid, older, [9_000_000; 3], at),
            [90_000, 220_000, 650_000]
        );
    }

    /// `completed_at: None` means the window has not closed, so the count it carries is a
    /// partial one and must not become the charge. Isolated from the rebind case, which
    /// also asserts against `declared`, so the guard itself has a cell of its own.
    #[test]
    fn an_incomplete_epoch_never_replaces_a_completed_row() {
        let now = Instant::now();
        let sid = TrackSid::from("TR_partial");
        let mut cache = LayerBitrateCache::default();
        assert_eq!(
            charges(&mut cache, &sid, observation(now, B), [0; 3], now),
            B
        );
        let at = now + Duration::from_millis(500);
        let partial = LayerBitrateObservation {
            completed_at: [None; 3],
            ..observation(at, [4_000_000; 3])
        };
        assert_eq!(
            charges(&mut cache, &sid, partial, [0; 3], at),
            B,
            "a mid-window count is not a rate for that window"
        );
    }

    /// A completion stamp in the future is a source-side clock slip rather than a finished
    /// window, and it cannot advance the charge either (`at > now`).
    #[test]
    fn a_window_that_has_not_elapsed_yet_is_not_charged() {
        let now = Instant::now();
        let sid = TrackSid::from("TR_future");
        let mut cache = LayerBitrateCache::default();
        charges(
            &mut cache,
            &sid,
            observation(now, [300_000, 0, 0]),
            [0; 3],
            now,
        );
        let ahead = now + Duration::from_secs(30);
        assert_eq!(
            charges(
                &mut cache,
                &sid,
                observation(ahead, [5_000_000, 0, 0]),
                [0; 3],
                now
            )[0],
            300_000
        );
    }

    #[test]
    fn large_capacity_does_not_wrap_into_negative_budget() {
        let p = plan(Some(u64::MAX), &[track(1, 2, B)], 1, true);
        assert_eq!(p.caps, [2]);
        assert_eq!(p.overshoot_bps, 0);
    }
    /// The sealed Go escape of 2026-12-22 r1: a `#432` starved pass with headroom
    /// 839_139 bps and the top spatial layer measured as temporal prefixes
    /// 813_447 / 1_395_479 / 2_203_431 bps. The affordable first step was a
    /// *temporal* prefix of the wanted spatial layer.
    #[test]
    fn a_temporal_prefix_is_the_step_a_whole_layer_cannot_afford() {
        let prefix = [813_447, 1_395_479, 2_203_431, 0];
        let tracks = [ladder(1, 2, [[0; 4], [0; 4], prefix])];
        let p = plan(Some(839_139), &tracks, 0, true);
        assert_eq!(p.caps, [2], "the wanted spatial layer becomes reachable");
        assert_eq!(p.temporals, [0], "at the cheapest measured temporal prefix");
        assert_eq!(p.allocated_bps, 813_447);
        assert_eq!(p.overshoot_bps, 0);
        assert!(
            is_deficient(&tracks[0], p.grant(0)),
            "serving T0 of the wanted S2 is still deficient, so a ladder step stays scheduled"
        );

        // The same pass on the pre-ladder cost axis, which is what the sealed
        // control binary charged: one point per spatial layer.
        let whole = [ladder(1, 2, [[0; 4], [0; 4], [0, 0, prefix[2], 0]])];
        let paused = plan(Some(839_139), &whole, 0, true);
        assert_eq!(paused.caps, [-1], "2_203_431 bps does not fit 839_139 bps");
        assert_eq!(
            next_probe_budget(&whole, &paused),
            Some(2_203_431u64 + 2_203_431u64.div_ceil(9)),
            "the probe demands the whole ceiling instead of stepping toward it"
        );
    }

    #[test]
    fn a_ladder_step_clears_deficiency_only_at_the_optimal_cell() {
        let prefix = [813_447, 1_395_479, 2_203_431, 0];
        let track = ladder(1, 2, [[0; 4], [0; 4], prefix]);
        for temporal in 0..2 {
            assert!(
                is_deficient(
                    &track,
                    LayerGrant {
                        spatial: 2,
                        temporal
                    }
                ),
                "T{temporal} costs less than the optimal layer"
            );
        }
        assert!(
            !is_deficient(
                &track,
                LayerGrant {
                    spatial: 2,
                    temporal: 2
                }
            ),
            "the optimal cell is the one Go stops probing for"
        );
        // An invalid cap is a mute, not a ceiling: nothing below it is deficient.
        let muted = ladder(1, -1, [[0; 4], [0; 4], prefix]);
        assert!(!is_deficient(
            &muted,
            LayerGrant {
                spatial: 2,
                temporal: 0
            }
        ));
    }

    #[test]
    fn the_probe_target_walks_the_temporal_axis_before_the_next_spatial_layer() {
        let tracks = [ladder(
            1,
            2,
            [
                [100_000, 200_000, 400_000, 700_000],
                [150_000, 300_000, 0, 0],
                [0; 4],
            ],
        )];
        let p = plan(Some(100_000), &tracks, 0, true);
        assert_eq!(
            (p.caps.as_slice(), p.temporals.as_slice()),
            ([0].as_slice(), [0].as_slice())
        );
        // Spatial 1 at 150_000 bps is a cheaper upgrade than the 200_000 bps T1 cell, and Go still
        // prefers the temporal step inside the granted spatial layer.
        assert_eq!(
            next_higher_cell(&tracks[0], p.grant(0)).map(|(layer, _)| layer),
            Some(LayerGrant {
                spatial: 0,
                temporal: 1
            }),
            "the padding probe budgets the temporal step"
        );
        assert_eq!(
            next_boost_layer(&tracks[0].bitrates, p.grant(0), tracks[0].cap()),
            Some(LayerGrant {
                spatial: 0,
                temporal: 1
            }),
            "the media probe boosts to the same step"
        );
    }

    #[test]
    fn a_column_without_temporal_resolution_offers_no_phantom_step() {
        let tracks = [track(1, 2, B)];
        assert_eq!(plan(Some(100_000), &tracks, 1, true).temporals, [-1]);
        let base = plan(Some(300_000), &tracks, 1, true);
        assert_eq!(
            (base.caps.as_slice(), base.temporals.as_slice()),
            ([0].as_slice(), [MAX_TEMPORAL].as_slice())
        );
        assert_eq!(
            next_higher_cell(&tracks[0], base.grant(0)).map(|(layer, _)| layer),
            Some(LayerGrant {
                spatial: 1,
                temporal: MAX_TEMPORAL
            }),
            "an unmeasured temporal cell is skipped, so the transition is the next whole layer"
        );
    }

    #[test]
    fn video_probes_exclude_audio_reservations_on_shared_transports() {
        let tracks = [track(1, 2, B)];
        let middle = plan(Some(800_000), &tracks, 1, true);
        assert_eq!(middle.caps, [1]);
        assert_eq!(middle.allocated_bps, 564_000);
        assert_eq!(middle.video_bps, 500_000);
        assert_eq!(next_probe_payload(&tracks, &middle), Some(1_700_000));
        assert_eq!(next_probe_budget(&tracks, &middle), Some(1_888_889));
        let paused = plan(Some(100_000), &tracks, 1, true);
        assert_eq!(paused.video_bps, 0);
        assert_eq!(next_probe_budget(&tracks, &paused), Some(166_667));
        let silent = plan(Some(100_000), &tracks, 0, true);
        assert_eq!(
            next_probe_budget(&tracks, &paused),
            next_probe_budget(&tracks, &silent)
        );
        let full = plan(Some(3_000_000), &tracks, 1, true);
        assert_eq!(next_probe_budget(&tracks, &full), None);
    }

    #[test]
    fn warning_hold_preserves_locked_and_dry_tracks_but_limits_switches() {
        let cap = LayerGrant {
            spatial: 2,
            temporal: 2,
        };
        let active = [false, true, true];
        assert_eq!(warning_hold(cap, 2, 2, active, None, true), cap);
        let base = LayerGrant {
            spatial: 0,
            temporal: 2,
        };
        let higher_only = [false, true, false];
        assert_eq!(warning_hold(base, 0, 0, higher_only, Some(2), false), base);
        assert_eq!(
            warning_hold(base, 0, 0, higher_only, Some(2), true),
            LayerGrant {
                spatial: 1,
                temporal: 0
            }
        );
        assert_eq!(warning_hold(cap, 2, 2, [false; 3], None, true), cap);
        let low = LayerGrant {
            spatial: 1,
            temporal: 0,
        };
        assert_eq!(warning_hold(cap, 1, 1, active, None, true), low);
        assert_eq!(warning_hold(cap, -1, -1, active, None, true), low);
        assert_eq!(
            warning_hold(cap, 2, 2, [false, true, false], None, true),
            low
        );
        assert_eq!(
            warning_hold(LayerGrant::PAUSED, 2, 2, active, None, true),
            LayerGrant::PAUSED
        );
    }

    #[test]
    fn sparse_lower_spatial_grant_survives_dry_commit_at_a_temporal_cap() {
        let mut camera = ladder(1, 1, [[0, 0, 300, 0], [0, 0, 400, 0], [0; 4]]);
        camera.max_temporal = 0;
        camera.recovery =
            recovery_target(camera.cap(), Some(2), &camera.bitrates, [true, true, false]);
        let lower = LayerGrant {
            spatial: 0,
            temporal: 2,
        };
        for (budget, expected, cost) in [
            (100, LayerGrant::PAUSED, 0),
            (300, lower, 300),
            (500, lower, 300),
        ] {
            let mut result = plan(Some(budget), std::slice::from_ref(&camera), 0, true);
            result.commit_dry_target(0, &camera, LayerGrant::PAUSED);
            assert_eq!(result.grant(0), expected);
            assert_eq!(result.video_bps, cost);
        }
    }

    #[test]
    fn optimal_first_svc_grant_caps_the_published_layer_before_pricing() {
        for (cap, expected) in [(0, 0), (1, 1), (2, 2)] {
            let mut camera = track(1, cap, B);
            camera.bitrates = [[100, 0, 0, 0], [0; 4], [500, 0, 0, 0]];
            camera.recovery = recovery_target(camera.cap(), Some(2), &camera.bitrates, [true, false, true]);
            camera.price_optimal_temporal();
            let first = camera.optimal_grant(-1);
            assert_eq!(first, LayerGrant { spatial: expected, temporal: 2 });
            assert_eq!(camera.cost(first), if cap == 2 { 500 } else { 100 });
            assert_eq!(camera.recovery_rates()[1], [0; 4]);
            // A locked stream follows active layers within the preference.
            assert_eq!(camera.optimal_grant(0).spatial, if cap == 2 { 2 } else { 0 });
        }
    }

    #[test]
    fn optimal_first_simulcast_grant_prices_highest_published_rid_before_lock() {
        for low in [0, 100] {
            let mut camera = track(1, 0, B);
            camera.bitrates = [[low, 0, 0, 0], [0; 4], [400, 500, 0, 0]];
            let active = [low != 0, false, true];
            camera.recovery = recovery_target(camera.cap(), Some(2), &camera.bitrates, active);
            camera.recovery.as_mut().unwrap().simulcast = true;
            camera.price_optimal_temporal();
            let first = camera.optimal_grant(-1);
            assert_eq!(first, LayerGrant { spatial: 2, temporal: 2 });
            assert_eq!(camera.cost(first), 500);
            assert_eq!(camera.recovery_rates()[2][2], 0);
            let locked = camera.optimal_grant(2);
            assert_eq!(locked.spatial, if low == 0 { 2 } else { 0 });
        }
    }

    #[test]
    fn optimal_prices_overshoot_only_when_simulcast_has_no_in_range_layer() {
        let mut camera = track(1, 0, B);
        camera.bitrates = [[0; 4], [0; 4], [400, 500, 0, 0]];
        camera.recovery = recovery_target(camera.cap(), Some(2), &camera.bitrates, [false, false, true]);
        camera.price_optimal_temporal();
        assert_eq!(camera.optimal_grant(0).spatial, 0);
        camera.recovery.as_mut().unwrap().simulcast = true;
        let grant = camera.optimal_grant(0);
        assert_eq!(grant, LayerGrant { spatial: 2, temporal: 2 });
        assert_eq!(camera.cost(grant), 500);
        assert_eq!(camera.recovery_rates()[2][2], 0);
    }

    #[test]
    fn optimal_zero_rate_follows_locked_or_resumed_encoding() {
        for (current, active, expected) in [
            (0, [false; 3], 0),
            (0, [true, true, false], 1),
            (2, [true, false, false], 0),
            (-1, [false; 3], 2),
        ] {
            let mut camera = track(1, 2, B);
            camera.recovery = recovery_target(camera.cap(), Some(1), &[[0; 4]; 3], active);
            camera.price_allocation(None);
            camera.price_optimal_temporal();
            let grant = camera.optimal_grant(current);
            let result = plan_for_grants(None, &[camera], 0, &[grant]);
            assert_eq!(result.grant(0), LayerGrant { spatial: expected, temporal: 1 });
            assert_eq!(result.video_bps, 0);
        }
    }

    #[test]
    fn dry_feed_keeps_only_an_admissible_current_layer_on_commit() {
        let mut camera = ladder(1, 1, [[0; 4]; 3]);
        camera.recovery = recovery_target(camera.cap(), Some(2), &camera.bitrates, [false; 3]);
        let current = LayerGrant { spatial: 0, temporal: 2 };
        let above = LayerGrant { spatial: 2, temporal: 0 };
        for (budget, layer, expected) in [
            (500, current, current),
            (500, above, LayerGrant::PAUSED),
            (500, LayerGrant::PAUSED, LayerGrant::PAUSED),
            (0, current, LayerGrant::PAUSED),
        ] {
            let mut result = plan(Some(budget), std::slice::from_ref(&camera), 0, true);
            result.commit_dry_target(0, &camera, layer);
            assert_eq!(result.grant(0), expected);
            assert_eq!(result.video_bps, 0);
            assert!(!is_deficient(&camera, expected));
        }
    }

    #[test]
    fn silent_reservation_only_counts_while_its_grant_is_retained() {
        let base = LayerGrant { spatial: 0, temporal: 0 };
        let mut camera = ladder(1, 0, [[500, 0, 0, 0], [0; 4], [0; 4]]);
        let mut silent = camera.clone();
        silent.recovery = recovery_target(silent.cap(), Some(0), &[[0; 4]; 3], [false; 3]);
        silent.price_allocation(Some((base, 320)));
        assert_eq!(silent.cost(base), 320);
        assert_eq!(silent.recovery_rates()[0][0], 0);

        silent.price_allocation(None);
        camera.recovery = recovery_target(camera.cap(), Some(0), &camera.bitrates, [true; 3]);
        camera.price_allocation(Some((base, 320)));
        let allocation = plan(Some(500), &[silent, camera], 0, true);
        assert_eq!(allocation.grant(1), base);
        assert_eq!(allocation.video_bps, 500);
    }

    #[test]
    fn demand_and_deficiency_follow_live_layers_after_bootstrap() {
        let mut camera = ladder(1, 2, [[110, 0, 0, 0], [0; 4], [880, 0, 0, 0]]);
        let base = LayerGrant { spatial: 0, temporal: 0 };
        let demand = |t: &AllocTrack| desired_usage(std::slice::from_ref(t));
        assert_eq!(demand(&camera), 880);
        assert!(is_deficient(&camera, base));

        // The high RID stopped. Keep the base layer's repair overhead,
        // but do not let a historical high price keep the channel deficient.
        let mut rates = [[0; 4]; 3];
        rates[0][0] = 100;
        camera.recovery = recovery_target(camera.cap(), Some(0), &rates, [true, false, false]);
        assert_eq!(demand(&camera), 110);
        assert!(!is_deficient(&camera, base));
        assert!(is_deficient(&camera, LayerGrant::PAUSED));

        rates[0][0] = 0;
        camera.recovery = recovery_target(camera.cap(), Some(0), &rates, [false; 3]);
        assert_eq!(demand(&camera), 0);
        assert!(!is_deficient(&camera, LayerGrant::PAUSED));

        rates[2][0] = 800;
        camera.recovery = recovery_target(camera.cap(), Some(0), &rates, [false, false, true]);
        assert_eq!(demand(&camera), 880);
        assert!(is_deficient(&camera, base));
    }

    #[test]
    fn svc_media_probe_limits_the_increment_without_skipping_the_next_layer() {
        let base = LayerGrant { spatial: 0, temporal: 0 };
        let next = LayerGrant { spatial: 0, temporal: 1 };
        let mut track = ladder(1, 1, [
            [2_000_000, 102_000_001, 0, 0],
            [50_000_000, 0, 0, 0],
            [0; 4],
        ]);
        track.recovery = recovery_target(track.cap(), Some(1), &track.bitrates, [true; 3]);
        track.recovery.as_mut().unwrap().svc = true;
        assert_eq!(probe_layer(&track, base, false), None);
        assert_eq!(probe_layer(&track, base, true), Some(next));
        track.bitrates[0][1] -= 1;
        assert_eq!(probe_layer(&track, base, false), Some(next));
        track.bitrates[0][1] += 1;
        track.recovery.as_mut().unwrap().svc = false;
        assert_eq!(probe_layer(&track, base, false), Some(next));
    }

    #[test]
    fn simulcast_probe_fallback_is_measured_and_excludes_catchup() {
        let mut track = ladder(1, 0, [[100, 0, 0, 0], [90, 150, 0, 0], [300, 0, 0, 0]]);
        track.max_temporal = 0;
        track.recovery = recovery_target(track.cap(), Some(1), &track.bitrates, [true; 3]);
        let base = LayerGrant { spatial: 0, temporal: 0 };
        assert_eq!(probe_layer(&track, base, true), None);
        track.recovery.as_mut().unwrap().simulcast = true;
        assert_eq!(probe_layer(&track, base, true), Some(LayerGrant { spatial: 1, temporal: 1 }));
        assert_eq!(probe_layer(&track, base, false), Some(LayerGrant { spatial: 1, temporal: 0 }));
        assert_eq!(next_boost_layer(&track.bitrates, base, track.cap()), None);
        let plan = plan_for_grants(Some(100), std::slice::from_ref(&track), 0, &[base]);
        let probe = |track: &AllocTrack| {
            probe_with_state(std::slice::from_ref(track), &plan, |_, _| Some(true), |_, _| true)
                .map(|candidate| candidate.delta)
        };
        assert_eq!(probe(&track), Some(50));
        track.recovery.as_mut().unwrap().measured[1][1] = false;
        assert_eq!(probe(&track), Some(200));
        track.max_spatial = -1;
        assert_eq!(probe(&track), None);
    }

    #[test]
    fn recovery_skips_estimates_but_keeps_measured_fec_costs() {
        let mut camera = ladder(1, 2, [[110, 0, 0, 0], [0, 0, 0, 500], [880, 0, 0, 0]]);
        let mut measured = [[0; 4]; 3];
        measured[0][0] = 100;
        let base = LayerGrant { spatial: 0, temporal: 0 };
        let mut grants = [base];
        camera.recovery = recovery_target(camera.cap(), Some(0), &measured, [true; 3]);
        let plan = plan_for_grants(Some(1000), std::slice::from_ref(&camera), 0, &grants);
        assert_eq!(next_probe_transition(std::slice::from_ref(&camera), &plan), None);
        catch_up(std::slice::from_ref(&camera), &mut grants, 1000);
        assert_eq!(grants, [base]);
        measured[2][0] = 800;
        camera.recovery = recovery_target(camera.cap(), Some(0), &measured, [true; 3]);
        let high = LayerGrant { spatial: 2, temporal: 0 };
        assert_eq!(next_probe_transition(std::slice::from_ref(&camera), &plan), Some(770));
        catch_up(&[camera], &mut grants, 880);
        assert_eq!(grants, [high]);
    }

    #[test]
    fn optimal_requests_resumed_rid_before_its_first_rate_window() {
        let mut camera = track(1, 2, B);
        let mut measured = [[0; 4]; 3];
        measured[0][0] = 100;
        camera.bitrates = measured;
        camera.recovery = recovery_target(camera.cap(), Some(2), &measured, [true, false, true]);
        camera.price_optimal_temporal();
        assert_eq!(optimal(&camera), (LayerGrant { spatial: 2, temporal: 2 }, 100));
        assert_eq!(camera.recovery_rates(), measured);
    }

    #[test]
    fn early_rate_excludes_unmeasured_rids_without_inventing_recovery_distance() {
        let mut camera = track(1, 2, B);
        let mut rates = [[0; 4]; 3];
        rates[0][0] = 100_000;
        camera.bitrates[0] = rates[0];
        camera.recovery = recovery_target(camera.cap(), None, &rates, [true, false, false]);
        camera.price_allocation(None);
        assert_eq!(camera.bitrates, rates);
        assert_eq!(recovery_distance(&camera, LayerGrant::PAUSED), 0.0);
    }

    #[test]
    fn recovery_rank_uses_live_layers_before_declared_costs() {
        let mut camera = track(1, 2, B);
        let mut measured = [[0; 4]; 3];
        measured[0] = [50, 100, 0, 0];
        camera.recovery = recovery_target(camera.cap(), Some(2), &measured, [false; 3]);
        assert_eq!(recovery_distance(&camera, LayerGrant::PAUSED), 4.0 / 3.0);
        // A newly active high RID has no completed bitrate window yet.
        camera.recovery = recovery_target(camera.cap(), Some(2), &measured, [true, false, true]);
        assert_eq!(recovery_distance(&camera, LayerGrant::PAUSED), 11.0 / 3.0);
        camera.max_temporal = 1;
        measured[2] = [0, 0, 500, 0];
        camera.recovery = recovery_target(camera.cap(), Some(2), &measured, [false; 3]);
        assert_eq!(recovery_distance(&camera, LayerGrant::PAUSED), 10.0 / 3.0);
        camera.recovery = recovery_target(camera.cap(), Some(2), &[[0; 4]; 3], [false; 3]);
        assert_eq!(recovery_distance(&camera, LayerGrant::PAUSED), 1.0);
    }

    #[test]
    fn padding_probe_goal_applies_the_floor_after_signed_multiplication() {
        let goal = |delta, pct| padding_probe_goal(300_000, delta, pct, 200_000);
        assert_eq!(goal(700_000, 120), Some(1_140_000));
        assert_eq!(goal(2, i64::MAX), Some(500_000));
        assert_eq!(goal(i64::MAX, 120), Some(500_000));
        assert_eq!(goal(0, 120), Some(500_000));
        assert_eq!(goal(-1, 120), None);
        assert_eq!(padding_probe_goal(i64::MAX, 0, 120, 200_000), None);
    }

    #[test]
    fn recovery_probe_prioritizes_track_priority_then_normalized_layer_distance() {
        let mut tracks = [
            ladder(PRIORITY_SCREENSHARE, 0, [[100, 400, 0, 0], [0; 4], [0; 4]]),
            ladder(PRIORITY_DEFAULT, 0, [[50, 0, 0, 0], [0; 4], [0; 4]]),
        ];
        let mut allocation = AllocationPlan {
            caps: vec![0, -1],
            temporals: vec![0, -1],
            allocated_bps: 100,
            video_bps: 100,
            video_budget_bps: Some(100),
            overshoot_bps: 0,
        };
        assert_eq!(recovery_distance(&tracks[0], allocation.grant(0)), 0.0);
        tracks[0].recovery =
            recovery_target(tracks[0].cap(), Some(1), &tracks[0].bitrates, [false; 3]);
        tracks[1].recovery =
            recovery_target(tracks[1].cap(), Some(0), &tracks[1].bitrates, [false; 3]);
        // While the screen share is still switching, the paused camera
        // remains eligible for a base-layer probe.
        let pending = probe_candidate(&tracks, &allocation, |_, _| false).unwrap();
        assert_eq!((pending.delta, pending.payload), (50, 150));
        // A paused camera cannot displace a higher priority screen share.
        assert_eq!(next_probe_transition(&tracks, &allocation), Some(300));
        assert_eq!(next_probe_budget(&tracks, &allocation), Some(445));
        tracks[0].priority = PRIORITY_DEFAULT;
        assert_eq!(next_probe_transition(&tracks, &allocation), Some(50));

        // At equal priority the second track lacks two of three temporal
        // steps, versus one of two on the first. Its upgrade costs more.
        tracks[1].bitrates[0] = [50, 500, 650, 0];
        tracks[1].recovery =
            recovery_target(tracks[1].cap(), Some(2), &tracks[1].bitrates, [false; 3]);
        allocation.caps[1] = 0;
        allocation.temporals[1] = 0;
        allocation.allocated_bps = 150;
        allocation.video_bps = 150;
        assert!(probe_candidate(&tracks, &allocation, |_, _| false).is_none());
        assert_eq!(next_probe_transition(&tracks, &allocation), Some(450));
        assert_eq!(next_probe_budget(&tracks, &allocation), Some(667));

        // A previously observed T3 keeps the second track's distance at
        // 2/4 even when T3 is silent. The first track is now equally far.
        tracks[1].recovery =
            recovery_target(tracks[1].cap(), Some(3), &tracks[1].bitrates, [false; 3]);
        assert_eq!(next_probe_transition(&tracks, &allocation), Some(300));
    }
}
