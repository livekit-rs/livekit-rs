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
use std::collections::{HashMap, HashSet, VecDeque};
use std::time::{Duration, Instant};

use crate::layers::{INVALID_SPATIAL, MAX_SPATIAL, MAX_TEMPORAL};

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
    const PAUSED: Self = Self {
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
    /// Measured bitrate per `(spatial, temporal)` cell (bps); 0 = not seen / unknown.
    /// The column shape follows the source: cumulative temporal prefixes for a
    /// non-dependency-descriptor stream, raw per-cell rates for a DD one.
    pub bitrates: CostMatrix,
    /// Unmanaged: always gets its optimal layer, usage subtracted first.
    pub exempt: bool,
}

impl AllocTrack {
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

/// Bitrate of the highest measured cell within the subscribed layer, as Go's
/// `getOptimalBandwidthNeeded` (forwarder.go:2524-2545) walks it: spatial first,
/// temporal within it.
fn optimal(t: &AllocTrack) -> (LayerGrant, u64) {
    let cap = t.cap();
    for spatial in (0..=cap.spatial).rev() {
        for temporal in (0..=cap.temporal).rev() {
            let cost = t.bitrates[spatial as usize][temporal as usize];
            if cost > 0 {
                return (LayerGrant { spatial, temporal }, cost);
            }
        }
    }
    (cap, 0)
}

// Three seconds of immutable validation plus the nominal one-second source
// rate window. This stabilizes demand, never proves network capacity.
const COST_PEAK_WINDOW: Duration = Duration::from_secs(4);
// Bound the recent cost history independently of the configured source
// reporting cadence. Only distinct completed samples consume entries.
const MAX_COST_SAMPLES: usize = 9;

#[derive(Clone, Copy)]
pub(crate) struct LayerBitrateObservation {
    pub generation: u64,
    pub dd_active_layers: Option<[bool; 3]>,
    pub completed_at: [Option<Instant>; 3],
    pub bitrates: CostMatrix,
}

struct LayerCostHistory {
    generation: u64,
    last_epoch: [Option<Instant>; 3],
    last_nonzero: CostMatrix,
    windows: [[VecDeque<(Instant, u64)>; 4]; 3],
}

impl LayerCostHistory {
    fn new(generation: u64) -> Self {
        Self {
            generation,
            last_epoch: [None; 3],
            last_nonzero: [[0; 4]; 3],
            windows: std::array::from_fn(|_| std::array::from_fn(|_| VecDeque::new())),
        }
    }
}

/// Recent completed-window peaks stabilize demand through a validation cycle.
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
        for column in &mut history.windows {
            for window in column {
                while window
                    .front()
                    .is_some_and(|(at, _)| now.saturating_duration_since(*at) >= COST_PEAK_WINDOW)
                {
                    window.pop_front();
                }
            }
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
            for temporal in 0..4 {
                let rate = observed.bitrates[spatial][temporal];
                if rate == 0 {
                    continue;
                }
                history.last_nonzero[spatial][temporal] = rate;
                if now.saturating_duration_since(at) < COST_PEAK_WINDOW {
                    history.windows[spatial][temporal].push_back((at, rate));
                    while history.windows[spatial][temporal].len() > MAX_COST_SAMPLES {
                        history.windows[spatial][temporal].pop_front();
                    }
                }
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
            let mut column = std::array::from_fn(|temporal| {
                history.windows[spatial][temporal]
                    .iter()
                    .map(|(_, rate)| *rate)
                    .max()
                    .unwrap_or(0)
            });
            if column_cost(&column) == 0 {
                // Nothing measured for this spatial: keep the legacy whole-layer
                // charge of the last peak, the declared layer rate, or the floor.
                let peak = column_cost(&history.last_nonzero[spatial]);
                let fallback = if peak > 0 {
                    peak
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
    pub video_budget_bps: Option<u64>,
    /// Nonzero only for exempt tracks, unpausable base layers or audio itself.
    pub overshoot_bps: u64,
}

impl AllocationPlan {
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

/// Original DisableEstimationUnmanagedTracks changes capacity accounting only:
/// exempt tracks still receive their optimal layer and total output is counted.
pub(crate) fn plan_with_unmanaged_policy(
    capacity: Option<u64>,
    tracks: &[AllocTrack],
    audio_count: u64,
    allow_pause: bool,
    disable_estimation_unmanaged_tracks: bool,
) -> AllocationPlan {
    let audio = audio_count.saturating_mul(AUDIO_ALLOWANCE_BPS);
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
    );
    let video = AllocationPlan::video_cost(tracks, &grants);
    let allocated_bps = audio.saturating_add(video);
    AllocationPlan {
        caps: grants.iter().map(|grant| grant.spatial).collect(),
        temporals: grants.iter().map(|grant| grant.temporal).collect(),
        allocated_bps,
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
/// costing *less* than the current one, while `doAllocation` only skips an unmeasured
/// cell. `require_costlier` carries that difference rather than letting a probe goal
/// be set by a cheaper target.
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

/// One reachable upgrade of a track from its granted layer, with its cost.
fn next_higher_cell(track: &AllocTrack, grant: LayerGrant) -> Option<(LayerGrant, u64)> {
    let cap = track.cap();
    let next = next_layer_in_ladder(&track.bitrates, grant, cap, track.cost(grant), true)?;
    Some((next, track.cost(next)))
}

/// The layer `maybeProbeWithMedia` boosts to: `AllocateNextHigher` at infinite
/// capacity (`streamallocator.go:1342`), so only an unmeasured cell is refused.
pub(crate) fn next_boost_layer(
    bitrates: &CostMatrix,
    from: LayerGrant,
    cap: LayerGrant,
) -> Option<LayerGrant> {
    next_layer_in_ladder(bitrates, from, cap, 0, false)
}

/// One reachable upgrade, in upstream's max-distance-first order: the wire
/// budget the whole allocation needs to hold it and the per-track bandwidth
/// delta of that same transition.
fn probe_candidates(tracks: &[AllocTrack], plan: &AllocationPlan) -> Vec<(bool, u8, u64, i64)> {
    let mut candidates = Vec::new();
    for (index, track) in tracks.iter().enumerate() {
        if track.exempt || track.max_spatial < 0 {
            continue;
        }
        let grant = plan.grant(index);
        let Some((_, next_cost)) = next_higher_cell(track, grant) else {
            continue;
        };
        let current = track.cost(grant);
        let payload = plan
            .allocated_bps
            .saturating_sub(current)
            .saturating_add(next_cost);
        let wire = payload.saturating_add(payload.div_ceil(9));
        // `Forwarder.GetNextHigherTransition`: the delta is the two layer
        // bitrates of this track, not the total budget it implies.
        let delta = next_cost.saturating_sub(current) as i64;
        candidates.push((grant.spatial < 0, track.priority, wire, delta));
    }
    candidates.sort_by(|a, b| b.0.cmp(&a.0).then(b.1.cmp(&a.1)).then(a.2.cmp(&b.2)));
    candidates
}

/// Wire budget needed for the next useful layer transition. Probe toward a
/// reachable allocation, rather than adding fixed increments below an expensive
/// next layer forever. Paused tracks acquire a base layer before upgrades.
pub(crate) fn next_probe_budget(tracks: &[AllocTrack], plan: &AllocationPlan) -> Option<u64> {
    probe_candidates(tracks, plan)
        .first()
        .map(|candidate| candidate.2)
}

/// `Track.GetNextHigherTransition` for the track `maybeProbeWithPadding` would
/// pick: `Some(delta)` is upstream's `available == true` (a zero delta still
/// probes), `None` means no higher layer is reachable and nothing is scheduled.
pub(crate) fn next_probe_transition(tracks: &[AllocTrack], plan: &AllocationPlan) -> Option<i64> {
    probe_candidates(tracks, plan)
        .first()
        .map(|candidate| candidate.3)
}

/// The spatial projection of a cost matrix: the cost of the highest measured cell, which is what
/// the sealed `alloc cost sample` records mean by `observed`/`resolved`. Go's
/// `getOptimalBandwidthNeeded` walks the temporal axis downwards from the subscribed cap, so this
/// is the top of the ladder rather than its widest rung: a cumulative packet-tracker column is
/// increasing and ends at the spatial total, a dependency-descriptor column is decreasing (each
/// cell counts the frames that include that target) and its top rung is the cheapest one.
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
        .map(|t| optimal(t).1)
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
    allocate_with_unmanaged_policy(capacity, tracks, allow_pause, false)
}

/// `StreamAllocator.allocateAllTracks` (streamallocator.go:1204-1226): the
/// provisional pass walks the whole `(spatial, temporal)` ladder lowest-cost
/// first, offering every managed track each cell before moving up, so a track
/// takes the cheapest sub-step it can afford rather than the only whole layer.
pub(crate) fn allocate_with_unmanaged_policy(
    capacity: Option<u64>,
    tracks: &[AllocTrack],
    allow_pause: bool,
    disable_estimation_unmanaged_tracks: bool,
) -> Vec<LayerGrant> {
    // The desired layer charges what Go charges for it: `getOptimalBandwidthNeeded`
    // (forwarder.go:2524-2545) walks the ladder down from the subscribed layer, so a
    // source with fewer temporal layers than the subscriber allows is still priced.
    let mut grants: Vec<LayerGrant> = tracks
        .iter()
        .map(|t| {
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
        for t in tracks.iter().filter(|t| t.exempt && t.max_spatial >= 0) {
            remaining = remaining.saturating_sub(optimal(t).1);
        }
    }

    // Tracks without any measurement inside the subscribed layer are not
    // constrained: nothing in the ladder can be charged for them, which is the
    // same pass Go takes when `brs` is empty below `maxLayer`.
    let mut managed: Vec<usize> = (0..tracks.len())
        .filter(|&i| {
            let t = &tracks[i];
            !t.exempt
                && t.max_spatial >= 0
                && (0..=t.max_spatial.min(MAX_SPATIAL)).any(|spatial| {
                    (0..=t.max_temporal.min(MAX_TEMPORAL))
                        .any(|temporal| t.bitrates[spatial as usize][temporal as usize] > 0)
                })
        })
        .collect();
    if managed.is_empty() {
        return grants;
    }
    if remaining == 0 && allow_pause {
        for &i in &managed {
            grants[i] = LayerGrant::PAUSED;
        }
        return grants;
    }
    // `TrackSorter` (streamallocator/track.go:217-230): priority, then the subscribed
    // spatial, then the subscribed temporal.
    managed.sort_by(|&a, &b| {
        tracks[b]
            .priority
            .cmp(&tracks[a].priority)
            .then(tracks[b].max_spatial.cmp(&tracks[a].max_spatial))
            .then(tracks[b].max_temporal.cmp(&tracks[a].max_temporal))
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
        // A managed track with no affordable cell has no layer to forward, which
        // is Go's invalid `allocatedLayer` in `ProvisionalAllocateCommit`. With
        // pause allowed that is the bandwidth pause; with it disabled the walk
        // above always takes at least the first measured cell.
        grants[i] = granted[i].unwrap_or(LayerGrant::PAUSED);
    }
    grants
}

#[cfg(test)]
mod tests {
    use super::*;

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
        LayerBitrateObservation {
            generation: 1,
            dd_active_layers: None,
            completed_at: [Some(at); 3],
            bitrates: rows(rates),
        }
    }

    /// A track whose cost already carries temporal resolution.
    fn ladder(priority: u8, max: i32, bitrates: CostMatrix) -> AllocTrack {
        AllocTrack {
            priority,
            max_spatial: max,
            max_temporal: MAX_TEMPORAL,
            bitrates,
            exempt: false,
        }
    }

    /// The spatial projection of a `resolve` result, i.e. the numbers the
    /// pre-ladder cache returned as `[u64; 3]`.
    fn peaks(
        cache: &mut LayerBitrateCache,
        sid: &TrackSid,
        observed: LayerBitrateObservation,
        declared: [u64; 3],
        now: Instant,
    ) -> [u64; 3] {
        spatial_costs(&cache.resolve(sid, observed, declared, MAX_TEMPORAL, now))
    }

    #[test]
    fn completed_window_dips_do_not_undercut_a_validation_request() {
        let now = Instant::now();
        let sid = TrackSid::from("TR_cost_trace");
        let mut cache = LayerBitrateCache::default();
        for (epoch, low) in [114_488, 85_880, 71_710].into_iter().enumerate() {
            let at = now + Duration::from_secs(epoch as u64);
            let stable = peaks(
                &mut cache,
                &sid,
                observation(at, [low, 500_000, 1_700_000]),
                [0; 3],
                at,
            );
            assert_eq!(stable[0], 114_488);
            let track = track(1, 2, stable);
            let paused = plan(Some(90_377), std::slice::from_ref(&track), 1, true);
            assert_eq!(next_probe_budget(&[track], &paused), Some(198_320));
            // Stabilizing source cost must not grant a budget or send a layer
            // that exceeds the actual externally supplied allocation budget.
            assert_eq!(paused.caps, [-1]);
            assert_eq!(paused.allocated_bps, AUDIO_ALLOWANCE_BPS);
        }
    }

    #[test]
    fn paused_layer_measurements_do_not_become_free() {
        let now = Instant::now();
        let sid = TrackSid::from("TR_cost");
        let mut cache = LayerBitrateCache::default();
        assert_eq!(peaks(&mut cache, &sid, observation(now, B), [0; 3], now), B);
        let at = now + COST_PEAK_WINDOW;
        assert_eq!(
            peaks(
                &mut cache,
                &sid,
                observation(at, [120_000, 0, 0]),
                [0; 3],
                at
            ),
            [120_000, 500_000, 1_700_000]
        );
        let at = at + COST_PEAK_WINDOW;
        let restored = peaks(&mut cache, &sid, observation(at, [0; 3]), [0; 3], at);
        assert_eq!(restored, [120_000, 500_000, 1_700_000]);
        assert_eq!(
            spatial(&allocate(Some(100_000), &[track(1, 2, restored)], true)),
            [-1]
        );
        cache.retain(&HashSet::new());
        assert!(cache.0.is_empty());
    }

    #[test]
    fn peaks_expire_by_completed_epoch_not_repeated_polls() {
        let now = Instant::now();
        let sid = TrackSid::from("TR_epoch");
        let mut cache = LayerBitrateCache::default();
        peaks(
            &mut cache,
            &sid,
            observation(now, [300_000, 0, 0]),
            [0; 3],
            now,
        );
        let next = now + Duration::from_secs(1);
        let low = observation(next, [100_000, 0, 0]);
        assert_eq!(peaks(&mut cache, &sid, low, [0; 3], next)[0], 300_000);
        for millis in 1001..4000 {
            assert_eq!(
                peaks(
                    &mut cache,
                    &sid,
                    low,
                    [0; 3],
                    now + Duration::from_millis(millis)
                )[0],
                300_000
            );
        }
        assert_eq!(
            peaks(&mut cache, &sid, low, [0; 3], now + COST_PEAK_WINDOW)[0],
            100_000
        );
        assert_eq!(
            cache
                .0
                .get(&sid)
                .into_iter()
                .flat_map(|h| h.windows[0].iter())
                .map(|w| w.len())
                .sum::<usize>(),
            1
        );
        assert_eq!(
            peaks(&mut cache, &sid, low, [0; 3], now + Duration::from_secs(5))[0],
            100_000
        );
        assert!(
            cache
                .0
                .get(&sid)
                .into_iter()
                .flat_map(|h| h.windows[0].iter())
                .all(|w| w.is_empty())
        );
    }

    #[test]
    fn new_high_cost_is_immediate_and_never_spends_more_than_fixed_budget() {
        let now = Instant::now();
        let sid = TrackSid::from("TR_up");
        let mut cache = LayerBitrateCache::default();
        peaks(
            &mut cache,
            &sid,
            observation(now, [100_000, 0, 0]),
            [0; 3],
            now,
        );
        let at = now + Duration::from_secs(1);
        let cost = peaks(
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

    #[test]
    fn four_second_peak_storage_is_bounded_at_real_minimum_window_frequency() {
        let now = Instant::now();
        let sid = TrackSid::from("TR_bound");
        let mut cache = LayerBitrateCache::default();
        for epoch in 0..100 {
            let at = now + Duration::from_millis(epoch * 500);
            let cost = [100_000 + epoch, 200_000 + epoch, 300_000 + epoch];
            assert_eq!(
                peaks(&mut cache, &sid, observation(at, cost), [0; 3], at),
                cost
            );
            assert!(
                cache
                    .0
                    .get(&sid)
                    .into_iter()
                    .flat_map(|history| history.windows.iter())
                    .flatten()
                    .all(|window| window.len() <= MAX_COST_SAMPLES)
            );
        }
    }

    #[test]
    fn source_generation_partial_future_and_old_epochs_do_not_reuse_old_costs() {
        let now = Instant::now();
        let sid = TrackSid::from("TR_rebind");
        let mut cache = LayerBitrateCache::default();
        peaks(&mut cache, &sid, observation(now, B), [0; 3], now);
        let partial = LayerBitrateObservation {
            generation: 2,
            dd_active_layers: None,
            completed_at: [None; 3],
            bitrates: rows([9_000_000; 3]),
        };
        assert_eq!(
            peaks(&mut cache, &sid, partial, [80_000, 200_000, 600_000], now),
            [80_000, 200_000, 600_000]
        );
        let future = LayerBitrateObservation {
            generation: 2,
            dd_active_layers: None,
            completed_at: [Some(now + Duration::from_secs(1)); 3],
            bitrates: rows([9_000_000; 3]),
        };
        assert_eq!(
            peaks(&mut cache, &sid, future, [80_000, 200_000, 600_000], now),
            [80_000, 200_000, 600_000]
        );
        let at = now + Duration::from_secs(2);
        let measured = LayerBitrateObservation {
            generation: 2,
            ..observation(at, [90_000, 220_000, 650_000])
        };
        assert_eq!(
            peaks(&mut cache, &sid, measured, [9_000_000; 3], at),
            [90_000, 220_000, 650_000]
        );
        let older = LayerBitrateObservation {
            generation: 2,
            ..observation(now, [9_000_000; 3])
        };
        assert_eq!(
            peaks(&mut cache, &sid, older, [9_000_000; 3], at),
            [90_000, 220_000, 650_000]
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
    fn probes_pay_for_next_layer_including_reserved_audio_and_wire_cost() {
        let tracks = [track(1, 2, B)];
        let middle = plan(Some(800_000), &tracks, 1, true);
        assert_eq!(middle.caps, [1]);
        assert_eq!(next_probe_budget(&tracks, &middle), Some(1_960_000));
        let paused = plan(Some(100_000), &tracks, 1, true);
        assert_eq!(next_probe_budget(&tracks, &paused), Some(237_778));
        let full = plan(Some(3_000_000), &tracks, 1, true);
        assert_eq!(next_probe_budget(&tracks, &full), None);
    }
}
