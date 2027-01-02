//! Runtime owner for the fixed RemoteBWE policy. Native validation remains separate.
//! Rates are payload allocation bits/s; execution counters are actual RTP bytes
//! (header+payload, excluding SRTP), as fixed pacer/base.go's ProbeObserver.
use crate::probe_controller::ProbeCounters;
use crate::remote_bwe::{CongestionState, ProbeGoal, ProbeResult, ProbeSignal, RemoteController};
use rtc_core::config::{CongestionControl, FeedbackMode, StreamAllocatorConfig};
use std::collections::HashMap;
use std::time::{Duration, Instant};
use str0m::media::Mid;
use str0m::{PaddingStatus, RemoteFeedbackStats, Rtc};

const POLL: Duration = Duration::from_millis(10);

#[path = "feedback/uniform.rs"]
mod uniform;
use uniform::Uniform;
#[path = "feedback/interceptor.rs"]
mod interceptor;

pub(crate) enum InterceptorInput {
    DownTrack(str0m::SendSideFeedback),
    #[cfg(test)]
    DirectPion(str0m::SendSideFeedback),
}

#[derive(Default, Clone, Copy)]
struct Counts {
    last_send: Option<Instant>,
    primary_packets: u64,
    primary_bytes: u64,
    rtx_packets: u64,
    rtx_bytes: u64,
    padding_packets: u64,
    padding_bytes: u64,
}
impl Counts {
    // Go ProbeObserver.RecordPacket checks both goals at packet emission.
    // A poll after a silent interval must not complete an early burst.
    fn reached(self, start: Instant, duration: Duration, bytes: i64, goal: i64) -> bool {
        bytes >= goal
            && self.last_send.is_some_and(|sent| {
                sent.checked_duration_since(start).is_some_and(|elapsed| elapsed >= duration)
            })
    }

    fn plus(&mut self, s: RemoteFeedbackStats) {
        // Go pacer/base.go gives repairs the video cluster ID with both
        // IsProbe and IsRTX clear. ProbeObserver counts them as non-probe primary.
        self.primary_packets += u64::from(s.packets_primary) + s.packets_fec;
        self.primary_bytes += s.bytes_primary + s.bytes_fec;
        self.rtx_packets += s.packets_rtx - s.packets_probe_rtx;
        self.rtx_bytes += s.bytes_rtx - s.bytes_probe_rtx;
        self.padding_packets += s.packets_padding;
        self.padding_bytes += s.bytes_padding;
    }
}
struct Active {
    id: u32,
    goal: ProbeGoal,
    started: Instant,
    base: Counts,
    bytes_until_check: u64,
    done: bool,
    result: ProbeResult,
    padding_id: Option<u64>,
    /// Owner m-line this probe's burst requests bind to, recorded so the emitted
    /// stream can be compared with the binding without post-run inference.
    bound: Option<Mid>,
    /// Last emitted m-line written to the execution record (`None` = not yet known).
    emitted_logged: Option<Option<Mid>>,
    schedule: Uniform,
}
/// Source allocator inputs for one currently negotiated managed video track.
#[derive(Clone, Copy)]
pub(crate) struct MediaDemand {
    pub committed: Option<(crate::allocator::LayerGrant, bool)>,
    pub current: crate::allocator::LayerGrant,
    pub mid: Mid,
    /// `Forwarder.vls.GetMax()`: the subscribed layer the boost may not exceed.
    pub desired: crate::allocator::LayerGrant,
    pub priority: u8,
    pub exempt: bool,
    pub rates: crate::allocator::CostMatrix,
    pub recovery: Option<crate::allocator::RecoveryTarget>,
}

impl MediaDemand {
    fn track(&self) -> crate::allocator::AllocTrack {
        crate::allocator::AllocTrack {
            priority: self.priority,
            max_spatial: self.desired.spatial,
            max_temporal: self.desired.temporal,
            recovery: self.recovery,
            bitrates: self.rates,
            exempt: self.exempt,
        }
    }
}

/// Retain probed cells until reallocation, congestion or an override.
/// Only the winning track advances and only a real advance resets BWE.
pub(crate) fn media_grants(
    targets: &mut HashMap<Mid, crate::allocator::LayerGrant>,
    demands: &[MediaDemand],
    grants: &[crate::allocator::LayerGrant],
    overridden: bool,
    can_boost: bool,
) -> (Vec<crate::allocator::LayerGrant>, bool) {
    let mut result = grants.to_vec();
    targets.retain(|mid, _| demands.iter().any(|d| d.mid == *mid));
    if overridden {
        targets.clear();
        return (result, false);
    }
    for ((d, grant), original) in demands.iter().zip(&mut result).zip(grants) {
        // Go commits contributing tracks before resuming the recipient.
        // Replaying a previous boost here would spend the same capacity twice.
        if d.desired.spatial < 0 || d.committed.is_some_and(|(old, _)| old != *original) {
            targets.remove(&d.mid);
            continue;
        }
        if let Some(target) = targets.get_mut(&d.mid) {
            // Go ProvisionalAllocateGetCooperativeTransition compares whole
            // layers. A spatial downgrade can raise the temporal index.
            let track = d.track();
            let (maximum, cost) = crate::allocator::optimal(&track);
            if cost == 0 {
                targets.remove(&d.mid);
                continue;
            }
            if target.above(maximum) {
                *target = maximum;
            } else if track.cost(*target) == 0 {
                // A probe can lose its target before the switch completes.
                // Go falls back to the layer still being forwarded.
                if !d.current.valid() || d.current.above(maximum) || track.cost(d.current) == 0 {
                    targets.remove(&d.mid);
                    continue;
                }
                *target = d.current;
            }
            // Adopt the whole remembered layer pair, never one axis at a time: a
            // grant mixed from two layers is a cell the source was never probed at.
            if target.valid()
                && d.rates[target.spatial as usize][target.temporal as usize] > 0
                && !original.above(*target)
            {
                *grant = *target;
            }
        }
    }
    if !can_boost {
        return (result, false);
    }
    let choice = demands
        .iter()
        .zip(&result)
        .enumerate()
        .filter_map(|(index, (d, grant))| {
            let track = d.track();
            let committed = d.committed.and_then(|(old, deficient)| {
                (old == *grant).then_some(deficient)
            });
            if !crate::allocator::recovery_eligible(&track, *grant, committed) {
                return None;
            }
            let layer = crate::allocator::probe_layer(&track, *grant, false)?;
            let distance = crate::allocator::recovery_distance(&track, *grant);
            Some((d.priority, distance, index, layer))
        })
        .max_by(|a, b| {
            a.0.cmp(&b.0)
                .then_with(|| a.1.total_cmp(&b.1))
                .then_with(|| b.2.cmp(&a.2))
        })
        .map(|(_, _, index, layer)| (index, layer));
    if let Some((index, layer)) = choice {
        targets.insert(demands[index].mid, layer);
        result[index] = layer;
        return (result, true);
    }
    (result, false)
}

/// Distinct policy/feedback owner. Never routes default REMB through native validation.
pub(crate) struct Feedback {
    transport: Option<String>,
    mode: FeedbackMode,
    interceptor_last_estimate: u64,
    interceptor: Option<interceptor::Provider>,
    interceptor_ssrcs: HashMap<u32, Mid>,
    policy: RemoteController,
    allocator: StreamAllocatorConfig,
    committed: i64,
    active: Option<Active>,
    next_id: u32,
    expected: i64,
    video_mids: Vec<Mid>,
    remb_ssrc: Option<u32>,
    /// m-line carrying the last accepted REMB, independent of probe output.
    remb_mid: Option<Mid>,
    /// Local sender SSRCs the remote has reported on (REMB message membership).
    /// This is the pre-probe proof that the peer knows the stream, independent of
    /// any retransmission that later rides it.
    reported_ssrcs: Vec<u32>,
    media_targets: HashMap<Mid, crate::allocator::LayerGrant>,
    previous: HashMap<(Mid, u32, u64), (u32, u32)>,
    output_previous: HashMap<(Mid, u32, u64), RemoteFeedbackStats>,
    /// Per-stream padding counters for probe accounting (all local streams).
    padding_previous: HashMap<(Mid, u32, u64), (u64, u64)>,
    output_totals: Counts,
    next_poll: Option<Instant>,
    origin: Instant,
    /// Probe/congestion ledger for this owner; `probes` stays unused in this mode.
    pub(crate) counters: ProbeCounters,
}
/// Row shape of [`Feedback::inventory`], whose doc-comment names each position.
type InventoryRow = (String, u32, u32, u64, u64, u64, u64, bool, bool);
impl Feedback {
    pub fn for_transport(
        tid: rtc_core::ids::TransportId,
        config: &CongestionControl,
        now: Instant,
    ) -> Self {
        let mut owner = Self::new(config, now);
        owner.transport = Some(tid.to_string());
        owner
    }

    pub fn new(config: &CongestionControl, now: Instant) -> Self {
        Self {
            transport: None,
            mode: config.effective_feedback_mode(),
            interceptor_last_estimate: 1_000_000,
            interceptor_ssrcs: HashMap::new(),
            interceptor: (config.effective_feedback_mode() == FeedbackMode::InterceptorEstimate)
                .then(|| interceptor::Provider::new(now)),
            policy: RemoteController::new(config.remote_bwe.clone(), now),
            allocator: config.stream_allocator.clone(),
            // NewStreamAllocator starts with no channel measurement. The
            // optimistic RemoteBWE reset value belongs to the estimator only.
            committed: 0,
            active: None,
            next_id: 0,
            expected: 0,
            video_mids: vec![],
            remb_ssrc: None,
            remb_mid: None,
            reported_ssrcs: vec![],
            media_targets: HashMap::new(),
            previous: HashMap::new(),
            output_previous: HashMap::new(),
            padding_previous: HashMap::new(),
            output_totals: Counts::default(),
            next_poll: None,
            origin: now,
            counters: ProbeCounters::default(),
        }
    }
    pub fn mode(&self) -> FeedbackMode {
        self.mode
    }
    /// Fixed Pion OnTargetBitrateChange reports changes, not initial state or
    /// periodic snapshots. Its NoOpPacer never drives normal-media pacing.
    pub fn interceptor_estimate_changed(&mut self, estimate: u64) -> bool {
        if self.mode != FeedbackMode::InterceptorEstimate
            || estimate == self.interceptor_last_estimate
        {
            return false;
        }
        self.interceptor_last_estimate = estimate;
        true
    }
    pub fn interceptor_target(&self) -> Option<u64> {
        self.interceptor.as_ref().map(|p| p.target())
    }
    pub fn interceptor_stats(&self) -> Option<interceptor::InputStats> {
        self.interceptor.as_ref().map(|p| p.stats())
    }
    pub(crate) fn bind_interceptor(&mut self, mid: Mid, primary: u32, repair: Option<u32>) {
        if self.interceptor.is_some() {
            self.interceptor_ssrcs.retain(|_, owner| *owner != mid);
            for ssrc in [Some(primary), repair].into_iter().flatten().filter(|s| *s != 0) {
                self.interceptor_ssrcs.insert(ssrc, mid);
            }
        }
    }

    pub fn interceptor_input(
        &mut self,
        input: InterceptorInput,
    ) -> Result<(Instant, Vec<u64>), interceptor::InputError> {
        let provider = self.interceptor.as_mut().expect("interceptor mode owns provider");
        match input {
            // DownTrack.handleRTCP and handleRTCPRTX only post TransportLayerCC
            // addressed to their own SSRC to StreamAllocator.handleSignalFeedback.
            InterceptorInput::DownTrack(event) => provider.handle_filtered(event, |feedback| {
                matches!(feedback, crate::pion_gcc::CompoundFeedback::Twcc(fb)
                    if self.interceptor_ssrcs.contains_key(&fb.media_ssrc))
            }),
            #[cfg(test)]
            InterceptorInput::DirectPion(event) => provider.handle(event),
        }
    }
    pub fn close_interceptor(&mut self) {
        if let Some(provider) = &mut self.interceptor {
            provider.close();
        }
    }
    pub fn capacity(&self) -> u64 {
        self.committed
            .max(self.allocator.min_channel_capacity)
            .max(0) as u64
    }
    /// Go `isDeficientCongestionState(BWE.CongestionState())`
    /// (streamallocator.go:1470-1472): only `Congested` withholds the
    /// unconstrained allocation pass, never an earlier capacity commit.
    pub fn is_congested(&self) -> bool {
        self.policy.state() == CongestionState::Congested
    }
    pub fn deadline(&self) -> Option<Instant> {
        self.next_poll
    }
    fn counts(&mut self, stats: &[RemoteFeedbackStats]) -> Counts {
        self.output_previous.retain(|(mid, ssrc, generation), _| {
            stats.iter().any(|s| {
                s.mid == *mid
                    && s.ssrc == *ssrc
                    && s.generation == *generation
                    && self.video_mids.contains(mid)
            })
        });
        for s in stats.iter().filter(|s| self.video_mids.contains(&s.mid)) {
            self.output_totals.last_send = self.output_totals.last_send.max(s.last_output_at);
            let old = self
                .output_previous
                .insert((s.mid, s.ssrc, s.generation), *s);
            if let Some(old) = old {
                self.output_totals.primary_packets +=
                    u64::from(s.packets_primary.wrapping_sub(old.packets_primary))
                        + s.packets_fec.saturating_sub(old.packets_fec);
                self.output_totals.primary_bytes +=
                    s.bytes_primary.saturating_sub(old.bytes_primary)
                        + s.bytes_fec.saturating_sub(old.bytes_fec);
                // A replay is real RTX on the wire, but belongs only to
                // BytesProbe in Go's pacer observation.
                self.output_totals.rtx_packets += (s.packets_rtx - s.packets_probe_rtx)
                    .saturating_sub(old.packets_rtx - old.packets_probe_rtx);
                self.output_totals.rtx_bytes += (s.bytes_rtx - s.bytes_probe_rtx)
                    .saturating_sub(old.bytes_rtx - old.bytes_probe_rtx);
            } else {
                let padding = (
                    self.output_totals.padding_packets,
                    self.output_totals.padding_bytes,
                );
                self.output_totals.plus(*s);
                (
                    self.output_totals.padding_packets,
                    self.output_totals.padding_bytes,
                ) = padding;
            }
        }
        // Probe padding is executed on whichever local stream the executor picks,
        // including untracked video. StreamAllocator.AddTrack excludes audio,
        // so its OnTrack silence cannot advance the cluster clock or budget.
        // Counting only video m-lines left the probe "unsent" and re-requested.
        self.padding_previous
            .retain(|key, _| stats.iter().any(|s| (s.mid, s.ssrc, s.generation) == *key));
        for s in stats.iter().filter(|s| !s.is_audio) {
            let key = (s.mid, s.ssrc, s.generation);
            let probe_packets = s.packets_padding + s.packets_probe_rtx;
            let probe_bytes = s.bytes_padding + s.bytes_probe_rtx;
            let old = self.padding_previous.insert(key, (probe_packets, probe_bytes));
            let (packets, bytes) = old.unwrap_or((0, 0));
            self.output_totals.last_send = self.output_totals.last_send.max(s.last_padding_at);
            self.output_totals.padding_packets += probe_packets.saturating_sub(packets);
            self.output_totals.padding_bytes += probe_bytes.saturating_sub(bytes);
        }
        self.output_totals
    }
    pub(crate) fn retire_track(&mut self, mid: Mid, stats: &[RemoteFeedbackStats]) {
        // Account for output already sent before discarding the stream meter.
        if self.active.is_some() {
            self.counts(stats);
        }
        self.interceptor_ssrcs.retain(|_, owner| *owner != mid);
        self.media_targets.remove(&mid);
        self.video_mids.retain(|m| *m != mid);
        // Keep the tracking SSRC until the receiver drops it from REMB.
        if self.remb_mid == Some(mid) {
            self.remb_mid = None;
        }
        for s in stats.iter().filter(|s| s.mid == mid) {
            self.reported_ssrcs
                .retain(|id| *id != s.ssrc && Some(*id) != s.rtx_ssrc);
        }
        self.previous.retain(|(m, _, _), _| *m != mid);
        self.output_previous.retain(|(m, _, _), _| *m != mid);
        self.padding_previous.retain(|(m, _, _), _| *m != mid);
    }
    pub fn update_tracks(&mut self, mids: Vec<Mid>, expected: u64) {
        self.video_mids = mids;
        self.expected = expected.min(i64::MAX as u64) as i64;
    }
    pub fn accept_remb(&mut self, ssrcs: &[u32], stats: &[RemoteFeedbackStats]) -> bool {
        if self.video_mids.is_empty() || ssrcs.is_empty() {
            return false;
        }
        let local = |ssrc: u32| {
            ssrc != 0
                && stats.iter().any(|s| {
                    self.video_mids.contains(&s.mid) && (s.ssrc == ssrc || s.rtx_ssrc == Some(ssrc))
                })
        };
        // Go OnREMB holds the tracking SSRC while the receiver still lists it.
        // After unsubscribe no remaining downtrack owns that callback. Ignore
        // the mixed report until the receiver drops the old primary or RTX.
        let tracked = self.remb_ssrc.unwrap_or_default();
        let selected = if ssrcs.contains(&tracked) {
            if !local(tracked) {
                self.remb_mid = None;
                return false;
            }
            tracked
        } else if let Some(owner) = ssrcs.iter().copied().find(|ssrc| local(*ssrc)) {
            owner
        } else {
            // A report addressed only to unknown streams has no callback.
            return false;
        };
        for ssrc in ssrcs.iter().copied().filter(|s| local(*s)) {
            if !self.reported_ssrcs.contains(&ssrc) {
                self.reported_ssrcs.push(ssrc);
            }
        }
        self.remb_ssrc = Some(selected);
        self.remb_mid = stats
            .iter()
            .find(|s| {
                self.video_mids.contains(&s.mid)
                    && (s.ssrc == selected || s.rtx_ssrc == Some(selected))
            })
            .map(|s| s.mid);
        true
    }
    /// The m-line whose REMB the estimate currently follows.
    pub fn remb_mid(&self) -> Option<Mid> {
        self.remb_mid
    }
    /// Pre-marked sender inventory, one tuple per local stream in str0m order:
    /// `(mid, ssrc, rtx_ssrc, generation, packets_rtx, packets_padding,
    /// packets_primary, reported, output)`. `rtx_ssrc` is the negotiated
    /// retransmission SSRC, `reported` means the remote named this stream in an
    /// accepted REMB, and `output` means local RTP output was observed. The last
    /// three fields decide probe padding eligibility before any burst runs, so a
    /// leg's competing-stream precondition does not depend on what the probe did.
    fn inventory(&self, stats: &[RemoteFeedbackStats]) -> Vec<InventoryRow> {
        stats
            .iter()
            .map(|s| {
                (
                    s.mid.to_string(),
                    s.ssrc,
                    s.rtx_ssrc.unwrap_or(0),
                    s.generation,
                    s.packets_rtx,
                    s.packets_padding,
                    u64::from(s.packets_primary),
                    self.reported_ssrcs.contains(&s.ssrc)
                        || s.rtx_ssrc.is_some_and(|r| self.reported_ssrcs.contains(&r)),
                    s.last_output_at.is_some(),
                )
            })
            .collect()
    }
    fn prune_reported(&mut self, stats: &[RemoteFeedbackStats]) {
        self.reported_ssrcs.retain(|ssrc| {
            stats
                .iter()
                .any(|s| s.ssrc == *ssrc || s.rtx_ssrc == Some(*ssrc))
        });
    }
    pub(crate) fn reset_allocator(&mut self, rtc: &mut Rtc, now: Instant) {
        if self.active.is_some() {
            let stats = rtc.direct_api().remote_feedback_stats();
            self.finish(rtc, &stats, false, now);
            self.active = None;
            self.next_poll = None;
        }
        // The allocator retains committed capacity across estimator resets.
        self.policy.reset(now);
    }

    #[cfg(test)]
    pub(crate) fn active_probe_rate(&self) -> Option<i64> {
        self.active.as_ref().map(|active| active.goal.desired_bps)
    }

    pub(crate) fn padding_probe_due(&self, now: Instant) -> bool {
        self.allocator.probe_mode == "padding" && self.active.is_none() && self.policy.can_probe(now)
    }

    pub(crate) fn media_probe_due(&self, now: Instant) -> bool {
        self.allocator.probe_mode == "media" && self.active.is_none() && self.policy.can_probe(now)
    }

    pub fn maybe_reset_paused(&mut self, rtc: &mut Rtc, eligible: bool, now: Instant) {
        if !eligible || self.policy.state() == CongestionState::None {
            return;
        }
        // RemoteBWE uses a pass-through pacer without a native TWCC writer.
        // Only AST updates its idle clock. Pion appends TWCC after the pacer.
        let last = rtc.direct_api().last_abs_send_time();
        if crate::allocator::pacer_idle(last, now, self.allocator.paused_min_wait) {
            self.reset_allocator(rtc, now);
            self.counters.paused_resets += 1;
            tracing::info!(
                transport = self.transport.as_deref(),
                at = ?now,
                last_output_at = ?last,
                committed_capacity_bps = self.committed,
                "remote stream allocator resetting receiver policy to enable probing"
            );
        }
    }
    pub(crate) fn update_ice_rtt(&mut self, rtt: Duration) {
        self.policy.update_rtt(rtt.as_secs_f64());
    }
    #[cfg(test)]
    pub fn estimate(
        &mut self,
        estimate: u64,
        stats: &[RemoteFeedbackStats],
        rtc: &mut Rtc,
        now: Instant,
    ) -> bool {
        self.estimate_with_usage(estimate, self.expected as u64, stats, rtc, now)
    }

    // Keep the probe budget and its allocation snapshot together. REMB
    // observes live usage without changing the pending probe delta.
    pub(crate) fn estimate_with_usage(
        &mut self,
        estimate: u64,
        usage: u64,
        stats: &[RemoteFeedbackStats],
        rtc: &mut Rtc,
        now: Instant,
    ) -> bool {
        let expected = usage.min(i64::MAX as u64) as i64;
        self.previous.retain(|(mid, ssrc, generation), _| {
            stats.iter().any(|s| {
                s.mid == *mid
                    && s.ssrc == *ssrc
                    && s.generation == *generation
                    && self.video_mids.contains(mid)
            })
        });
        self.prune_reported(stats);
        let mut packets = 0u32;
        let mut repeated = 0u32;
        for s in stats.iter().filter(|s| self.video_mids.contains(&s.mid)) {
            let before = self
                .previous
                .insert(
                    (s.mid, s.ssrc, s.generation),
                    (s.packets_seen, s.repeated_nacks),
                )
                .unwrap_or((0, 0));
            packets = packets.wrapping_add(s.packets_seen.wrapping_sub(before.0));
            repeated = repeated.wrapping_add(s.repeated_nacks.wrapping_sub(before.1));
        }
        let change = self.policy.on_remb(
            estimate.min(i64::MAX as u64) as i64,
            expected,
            packets,
            repeated,
            now,
        );
        let previous_capacity = self.committed;
        let mut applied = false;
        if let Some(change) = change
            && change.to == CongestionState::Congested
        {
            self.counters.congestion_events += 1;
            self.media_targets.clear();
            if self.active.is_some() {
                self.finish(rtc, stats, false, now);
            } else {
                self.committed = change.capacity;
                applied = true;
            }
        }
        tracing::debug!(transport=self.transport.as_deref(), mode=?self.mode,receiver_estimate_bps=estimate,expected_usage_bps=expected,
            packets_delta=packets,repeated_packet_nacks_delta=repeated,policy_state=?self.policy.state(),
            previous_capacity_bps=previous_capacity,committed_capacity_bps=self.committed,
            policy_capacity_bps=self.policy.capacity(),capacity_applied=applied,observation=%self.policy.observation(now),
            remb_owner=?self.remb_mid.map(|m| m.to_string()),remb_ssrc=?self.remb_ssrc,
            nack_totals=?stats.iter().filter(|s| self.video_mids.contains(&s.mid))
                .map(|s| (s.ssrc, s.generation, s.packet_nacks, s.throttled_nacks)).collect::<Vec<_>>(),
            streams=?self.inventory(stats),
            "remote feedback sample");
        // Go keeps grants on Congested -> None. Recovery spends headroom
        // after probe finalization, including when the probe is already active.
        applied
    }
    fn result(
        active: &Active,
        counts: Counts,
        origin: Instant,
        now: Instant,
        completed: bool,
    ) -> ProbeResult {
        ProbeResult {
            start_time_ns: active
                .started
                .duration_since(origin)
                .as_nanos()
                .min(i64::MAX as u128) as i64,
            end_time_ns: now.duration_since(origin).as_nanos().min(i64::MAX as u128) as i64,
            packets_probe: counts
                .padding_packets
                .saturating_sub(active.base.padding_packets) as i64,
            bytes_probe: counts
                .padding_bytes
                .saturating_sub(active.base.padding_bytes) as i64,
            packets_non_probe_primary: counts
                .primary_packets
                .saturating_sub(active.base.primary_packets)
                as i64,
            bytes_non_probe_primary: counts
                .primary_bytes
                .saturating_sub(active.base.primary_bytes)
                as i64,
            packets_non_probe_rtx: counts.rtx_packets.saturating_sub(active.base.rtx_packets)
                as i64,
            bytes_non_probe_rtx: counts.rtx_bytes.saturating_sub(active.base.rtx_bytes) as i64,
            is_completed: completed,
        }
    }
    pub fn finish(
        &mut self,
        rtc: &mut Rtc,
        stats: &[RemoteFeedbackStats],
        completed: bool,
        now: Instant,
    ) {
        let counts = self.counts(stats);
        let Some(active) = self.active.as_mut().filter(|p| !p.done) else {
            return;
        };
        if let Some(id) = active.padding_id.take() {
            rtc.direct_api().cancel_padding(id);
        }
        active.done = true;
        let end = if completed { counts.last_send.unwrap_or(now) } else { now };
        active.result = Self::result(active, counts, self.origin, end, completed);
        tracing::debug!(transport=self.transport.as_deref(), id=active.id,goal=?active.goal,actual=?active.result,"remote probe local execution ended");
        self.policy.finish_probe(active.id, active.result, now); // exactly once, including abort.
        self.next_poll = None;
    }
    /// Source `maybeProbeWithMedia`: one real next-layer transition, policy
    /// reset, no fake probe result and no write to committed channel capacity.
    ///
    /// Upstream calls `AllocateNextHigher(cChannelCapacityInfinity, ...)`, which is a
    /// `(spatial, temporal)` step and prefers raising the temporal layer of the spatial
    /// layer already streaming. Granting only the spatial half would skip the cheapest
    /// step of a starved track, which is the sub-step the cost ladder exists for.
    pub fn media_caps(
        &mut self,
        demands: &[MediaDemand],
        grants: &[crate::allocator::LayerGrant],
        connected: bool,
        overridden: bool,
        now: Instant,
    ) -> Vec<crate::allocator::LayerGrant> {
        if self.allocator.probe_mode != "media" {
            return grants.to_vec();
        }
        let (result, boosted) = media_grants(
            &mut self.media_targets,
            demands,
            grants,
            overridden,
            connected && self.active.is_none() && self.policy.can_probe(now),
        );
        if boosted {
            self.policy.reset(now);
        }
        result
    }
    /// Source `expected + max(nextDelta*overage/100, probeMin)`; no grant on request.
    pub fn maybe_start(
        &mut self,
        next_total: Option<u64>,
        connected: bool,
        overridden: bool,
        rtc: &mut Rtc,
        now: Instant,
    ) -> bool {
        if self.active.is_some() || !connected || overridden || !self.policy.can_probe(now) {
            return false;
        }
        // Media mode uses the explicit allocation transition below. Unknown
        // source probe-mode strings deliberately do not schedule probes.
        if self.allocator.probe_mode != "padding" {
            return false;
        }
        let Some(total) = next_total else {
            return false;
        };
        let delta = (total.min(i64::MAX as u64) as i64 - self.expected).max(0);
        let Some(desired) = crate::allocator::padding_probe_goal(
            self.expected,
            delta,
            self.allocator.probe_overage_pct,
            self.allocator.probe_min_bps,
        ) else {
            return false;
        };
        let duration = self.policy.probe_duration();
        let Some(wall) = duration.nonnegative_to_std().filter(|d| !d.is_zero()) else {
            return false;
        };
        if self.next_id == u32::MAX {
            return false;
        }
        self.next_id += 1;
        let schedule = Uniform::new(desired, self.expected, wall);
        let goal = ProbeGoal {
            available_bandwidth_bps: self.committed,
            expected_usage_bps: self.expected,
            desired_bps: desired,
            duration,
            desired_bytes: schedule.desired_bytes,
        };
        let stats = rtc.direct_api().remote_feedback_stats();
        let baseline = self.counts(&stats);
        self.active = Some(Active {
            id: self.next_id,
            goal,
            started: now,
            base: baseline,
            bytes_until_check: goal.desired_bytes.max(0) as u64,
            done: false,
            result: ProbeResult::default(),
            padding_id: None,
            bound: None,
            emitted_logged: None,
            schedule,
        });
        tracing::debug!(transport=self.transport.as_deref(), id=self.next_id,goal=?goal,requested_at=?now,"remote probe starting");
        self.policy.start_probe(self.next_id, goal, now);
        self.counters.attempts += 1;
        self.next_poll = Some(now);
        true
    }
    /// Go handleSignalPeriodicPing samples the goal and the settled
    /// observer on the allocator clock, independently of the packet pacer.
    pub(crate) fn allocator_ping(&mut self, rtc: &mut Rtc, now: Instant) -> bool {
        let Some(active) = &self.active else {
            return false;
        };
        if !active.done && self.policy.goal_reached() {
            let stats = rtc.direct_api().remote_feedback_stats();
            self.finish(rtc, &stats, false, now);
        }
        if let Some(outcome) = self.policy.finalize(now) {
            tracing::debug!(transport=self.transport.as_deref(), outcome=?outcome,"remote probe receiver policy settled");
            // Count only feedback-confirmed probes as successful, as in send-side mode.
            // Go still lets an inconclusive probe raise allocator capacity after a reset.
            match outcome.signal {
                ProbeSignal::NotCongesting => self.counters.successes += 1,
                ProbeSignal::Inconclusive | ProbeSignal::Congesting => self.counters.failures += 1,
            }
            if outcome.signal != ProbeSignal::Congesting {
                self.committed = self.committed.max(outcome.capacity);
            }
            self.active = None;
            self.next_poll = None;
            return outcome.signal != ProbeSignal::Congesting;
        }
        false
    }

    // Go ProbeObserver.RecordPacket ends the cluster on the qualifying packet.
    // The 10 ms prober timer schedules bursts, not completion. Avoid reading
    // the stream meters until a packet can actually satisfy the time goal.
    pub(crate) fn on_transmit(&mut self, rtc: &mut Rtc, wire_bytes: usize, now: Instant) {
        let Some(active) = self.active.as_mut().filter(|p| !p.done) else {
            return;
        };
        // A protected datagram bounds its plaintext RTP contribution from
        // above. Skip the all-stream snapshot while even that upper bound
        // cannot meet the goal. Only the actual meters can complete a probe.
        active.bytes_until_check = active.bytes_until_check.saturating_sub(wire_bytes as u64);
        if active.bytes_until_check > 0 {
            return;
        }
        // A queued input may be older than the packet just serialized.
        // Only the per-stream counters below can confirm a qualifying send.
        let now = rtc.direct_api().last_bwe_output().map_or(now, |at| now.max(at));
        let duration = active.goal.duration.nonnegative_to_std().unwrap_or_default();
        if now.saturating_duration_since(active.started) < duration {
            return;
        }
        let stats = rtc.direct_api().remote_feedback_stats();
        let counts = self.counts(&stats);
        self.check_completion(rtc, &stats, counts, now);
    }

    fn check_completion(
        &mut self,
        rtc: &mut Rtc,
        stats: &[RemoteFeedbackStats],
        counts: Counts,
        now: Instant,
    ) {
        if let Some(active) = self.active.as_mut().filter(|p| !p.done) {
            let result = Self::result(active, counts, self.origin, now, false);
            let bytes =
                result.bytes_probe + result.bytes_non_probe_primary + result.bytes_non_probe_rtx;
            active.bytes_until_check = active.goal.desired_bytes.saturating_sub(bytes).max(0) as u64;
            let duration = active
                .goal
                .duration
                .nonnegative_to_std()
                .unwrap_or(Duration::ZERO);
            if counts.reached(active.started, duration, bytes, active.goal.desired_bytes) {
                self.finish(rtc, stats, true, now);
            }
        }
    }

    /// Drive local output only. Congestion and disconnect still abort immediately.
    pub fn service(&mut self, rtc: &mut Rtc, connected: bool, now: Instant) {
        if self.active.as_ref().is_none_or(|p| p.done) {
            self.next_poll = None;
            return;
        }
        if connected && self.next_poll.is_some_and(|at| at > now) {
            return;
        }
        self.next_poll = Some(now + POLL);
        let stats = rtc.direct_api().remote_feedback_stats();
        let counts = self.counts(&stats);
        if !connected {
            self.finish(rtc, &stats, false, now);
        }
        self.check_completion(rtc, &stats, counts, now);
        // Go handleSignalSendProbe walks the video senders independently of
        // OnREMB's tracking SSRC. Let the executor pick the first eligible
        // sender for each burst, even when a different track reported REMB.
        let remb_mid = self.remb_mid();
        let inventory = self
            .active
            .as_ref()
            .filter(|p| !p.done)
            .map(|_| self.inventory(&stats));
        let Some(active) = self.active.as_mut().filter(|p| !p.done) else {
            return;
        };
        if let Some(id) = active.padding_id {
            let status = rtc.direct_api().padding_status();
            match status {
                Some(s) if s.id == id && s.status == PaddingStatus::Active => {
                    if active.emitted_logged != Some(s.mid) {
                        active.emitted_logged = Some(s.mid);
                        tracing::debug!(probe_id=id,
                            requested_bound=?active.bound.as_ref().map(|m| m.to_string()),
                            observed_bound=?s.bound.as_ref().map(|m| m.to_string()),
                            emitted=?s.mid.as_ref().map(|m| m.to_string()), mode=?s.mode,
                            sent_packets=s.sent_packets,
                            sent_protected_bytes=s.sent_protected_bytes,
                            inventory=?inventory.clone().unwrap_or_default(),
                            "remote probe padding execution");
                    }
                    return;
                }
                Some(s)
                    if s.id == id
                        && (s.status == PaddingStatus::Completed
                            || (s.status == PaddingStatus::SourceUnavailable
                                && !self.video_mids.is_empty())) =>
                {
                    // Losing a sender between request and emission leaves
                    // the outstanding bytes for the next scheduled bucket.
                    active.padding_id = None;
                }
                _ => {
                    // A missing, replaced or failed burst must settle with
                    // the bytes actually sent. Leave any other owner alone.
                    active.padding_id = None;
                    self.finish(rtc, &stats, false, now);
                    return;
                }
            }
        }
        let sent = counts
            .padding_bytes
            .saturating_sub(active.base.padding_bytes) as i64;
        let requested = active.schedule.poll(now, sent);
        if requested > 0 {
            // Each request is bounded; chunk completion is not cluster completion.
            // Fixed PassThrough writes each requested burst immediately. The
            // explicit executor also enforces a16-packet/1ms owner fairness yield.
            let bytes = requested as u64;
            match rtc.direct_api().request_receiver_probe(
                bytes,
                Duration::from_secs(5),
                now,
                None,
            ) {
                Ok(id) => {
                    active.padding_id = Some(id);
                    active.bound = rtc.direct_api().padding_status()
                        .filter(|status| status.id == id)
                        .and_then(|status| status.bound);
                    let owner_ssrc = active.bound.and_then(|mid| {
                        let mut senders = stats.iter().filter(|s| s.mid == mid);
                        let first = senders.next()?;
                        senders.next().is_none().then_some(first.ssrc)
                    });
                    tracing::debug!(transport=self.transport.as_deref(), probe_id=active.id,
                        bound=?active.bound.map(|m| m.to_string()), ?owner_ssrc,
                        remb_owner=?remb_mid.map(|m| m.to_string()), remb_ssrc=?self.remb_ssrc,
                        burst_bytes=bytes, video_mids=?self.video_mids.iter().map(|m| m.to_string())
                            .collect::<Vec<_>>(), inventory=?inventory.unwrap_or_default(),
                        "remote probe padding binding");
                    active.emitted_logged = None;
                }
                Err(str0m::PaddingRequestError::NoSource) if !self.video_mids.is_empty() => {
                    // Go handleSignalSendProbe reports ProbesSent(0) while
                    // waiting for a valid RR. Keep the cluster and poll clock,
                    // without crediting any bytes or committing capacity.
                }
                Err(error) => {
                    tracing::debug!(?error, "remote probe execution unavailable");
                    self.finish(rtc, &stats, false, now);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    pub(super) fn rtc(now: Instant) -> Rtc {
        Rtc::builder()
            .set_crypto_provider(rtc_crypto::provider().into())
            .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
            .build(now)
    }
    #[test]
    fn execution_failure_does_not_grant_budget_or_leave_a_due_now_settle_loop() {
        let start = Instant::now();
        let mut r = rtc(start);
        let mut config = CongestionControl::default();
        config
            .remote_bwe
            .channel_observer_non_probe
            .estimate
            .required_samples = 3;
        config
            .remote_bwe
            .channel_observer_non_probe
            .estimate
            .required_samples_min = 3;
        config
            .remote_bwe
            .channel_observer_non_probe
            .estimate
            .collapse_threshold = rtc_core::config::PolicyDuration::ZERO;
        let mut f = Feedback::new(&config, start);
        f.update_tracks(vec![Mid::new()], 1_000_000);
        // Synthetic policy samples only: the separate public test supplies real SRTCP.
        for (index, value) in [800_000, 600_000, 400_000, 800_000, 900_000, 950_000]
            .into_iter()
            .enumerate()
        {
            f.estimate(
                value,
                &[],
                &mut r,
                start + Duration::from_millis((index as u64 + 1) * 10),
            );
        }
        assert_eq!(f.policy.state(), CongestionState::None);
        let committed = f.capacity();
        assert_eq!(committed, 400_000);
        let now = start + Duration::from_secs(4);
        assert!(f.maybe_start(Some(300_000), true, false, &mut r, now));
        let id = f.active.as_ref().unwrap().id;
        f.service(&mut r, true, now); // Real API rejects missing DTLS/source; no fake output.
        assert!(f.active.as_ref().unwrap().done);
        assert_eq!(f.capacity(), committed);
        assert!(f.deadline().is_none());
        for ms in [10, 20, 100] {
            let at = now + Duration::from_millis(ms);
            f.service(&mut r, true, at);
            assert!(f.deadline().is_none());
            assert_eq!(f.capacity(), committed);
        }
        assert!(f.allocator_ping(&mut r, now + Duration::from_secs(1)));
        assert!(f.active.is_none());
        assert_eq!(f.capacity(), committed);
        assert!(f.deadline().is_none());
        assert!(f.maybe_start(
            Some(300_000),
            true,
            false,
            &mut r,
            now + Duration::from_secs(10)
        ));
        assert!(f.active.as_ref().unwrap().id > id);
    }
    /// Gate ③ for #432: the probe goal is bounded by `expected`, so a plan that grants nothing
    /// asks for the floor and the ceiling can only ratchet by ~one floor per probe.
    ///
    /// Both halves run the shipped formula at `:506-518` (`expected + max(delta * overage / 100,
    /// probe_min)`, defaults 120 / 200_000 from `rtc-core/src/config.rs:338-339`, identical to
    /// `streamallocator/streamallocator.go:207-208`). The first half is the sealed starved shape:
    /// `expected = 0` because the paused track contributes nothing to `plan.allocated_bps`
    /// (`allocator.rs:270-277`), and the only transition the spatial-only ladder can name is its
    /// own base-layer wire cost (121_277 bps), which is under the floor. The second half is what
    /// the pinned Go run asked for with the same formula and an unpaused track: 2.04 Mbps
    /// (`adding probe` rows on 2026-12-22 r1-go, against a 2_203_431 bps top layer). So the goal
    /// difference is not a formula difference; it is `expected`, and `expected` is the allocation.
    #[test]
    fn lost_burst_ownership_ends_the_cluster_before_another_bucket() {
        let start = Instant::now();
        let mut r = rtc(start);
        let mut f = Feedback::new(&CongestionControl::default(), start);
        f.update_tracks(vec![Mid::new()], 0);
        let now = start + Duration::from_secs(4);
        assert!(f.maybe_start(Some(121_277), true, false, &mut r, now));
        // The executor no longer has the burst the allocator issued.
        // Poll before another bucket is due to distinguish immediate abort
        // from a later failure to request the next burst.
        let active = f.active.as_mut().unwrap();
        assert!(active.schedule.poll(now, 0) > 0);
        active.padding_id = Some(1);
        f.service(&mut r, true, now);
        let active = f.active.as_ref().unwrap();
        assert!(active.done);
        assert!(!active.result.is_completed);
        assert!(active.padding_id.is_none());
        let settled = now + Duration::from_secs(1);
        f.service(&mut r, true, settled);
        assert!(f.active.is_some(), "pacer cannot settle the observer");
        f.allocator_ping(&mut r, settled);
        assert!(f.active.is_none());
        assert!(f.deadline().is_none());
    }

    #[test]
    fn stable_receiver_cancels_pending_probe_without_a_late_commit() {
        let start = Instant::now();
        let mut r = rtc(start);
        let mut f = Feedback::new(&CongestionControl::default(), start);
        f.update_tracks(vec![Mid::new()], 0);
        let now = start + Duration::from_secs(4);
        let committed = f.capacity();
        assert!(f.maybe_start(Some(121_277), true, false, &mut r, now));
        f.reset_allocator(&mut r, now);
        assert!(f.deadline().is_none());
        assert!(f.active.is_none());
        assert!(!f.allocator_ping(&mut r, now + Duration::from_secs(1)));
        assert_eq!(f.capacity(), committed);
        assert_eq!((f.counters.successes, f.counters.failures), (0, 0));
    }

    #[test]
    fn cold_receiver_keeps_the_floor_out_of_probe_goals() {
        let start = Instant::now();
        let mut rtc = rtc(start);
        let mut config = CongestionControl::default();
        config.stream_allocator.min_channel_capacity = 125_000;
        let mut f = Feedback::new(&config, start);
        assert_eq!(f.policy.capacity(), 100_000_000);
        assert_eq!(f.capacity(), 125_000);
        f.update_tracks(vec![Mid::new()], 0);
        assert!(f.maybe_start(Some(200_000), true, false, &mut rtc, start + Duration::from_secs(5)));
        assert_eq!(f.active.unwrap().goal.available_bandwidth_bps, 0);
    }

    #[test]
    fn a_plan_that_grants_nothing_probes_only_to_the_floor() {
        let start = Instant::now();
        let mut r = rtc(start);
        let config = CongestionControl::default();
        let now = start + Duration::from_secs(4);

        let mut starved = Feedback::new(&config, start);
        starved.update_tracks(vec![Mid::new()], 0);
        assert!(
            starved.maybe_start(Some(121_277), true, false, &mut r, now),
            "a paused transport still schedules padding, which is what the sealed logs show"
        );
        let goal = starved.active.as_ref().unwrap().goal;
        assert_eq!(
            (goal.expected_usage_bps, goal.desired_bps),
            (0, 200_000),
            "the delta is swallowed by `probe_min_bps`, so the request is 9% of the 2_203_431 bps \
             demand this transport is deficient against"
        );

        let mut served = Feedback::new(&config, start);
        served.update_tracks(vec![Mid::new()], 874_000);
        assert!(served.maybe_start(Some(1_850_000), true, false, &mut r, now));
        let goal = served.active.as_ref().unwrap().goal;
        assert_eq!(
            (goal.expected_usage_bps, goal.desired_bps),
            (874_000, 2_045_200),
            "the same formula reaches the top layer in one step once the allocation is non-zero \
             - reproducing the sealed Go goal of 2.04 Mbps, so the fix belongs upstream of here"
        );
    }

    #[test]
    fn media_grant_cannot_reclaim_bandwidth_donated_to_a_resuming_track() {
        use crate::allocator::{LayerGrant, cooperative_resume};
        let base = LayerGrant { spatial: 0, temporal: 0 };
        let high = LayerGrant { spatial: 0, temporal: 1 };
        let mut donor = MediaDemand {
            mid: Mid::new(),
            committed: Some((base, true)),
            current: base,
            desired: high,
            priority: 1,
            exempt: false,
            recovery: None,
            rates: [[100, 300, 0, 0], [0; 4], [0; 4]],
        };
        let mut targets = HashMap::new();
        let (probe, boosted) = media_grants(&mut targets, &[donor], &[base], false, true);
        assert!(boosted);
        assert_eq!(probe, [high]);
        donor.committed = Some((high, false));
        donor.current = high;
        let receiver = MediaDemand {
            mid: Mid::new(),
            committed: Some((LayerGrant::PAUSED, true)),
            current: LayerGrant::PAUSED,
            desired: base,
            rates: [[200, 0, 0, 0], [0; 4], [0; 4]],
            ..donor
        };
        let mut grants = [high, LayerGrant::PAUSED];
        cooperative_resume(&[donor.track(), receiver.track()], &mut grants, 1, 300, true);
        assert_eq!(grants, [base, base]);
        let (actual, boosted) = media_grants(&mut targets, &[donor, receiver], &grants, false, false);
        assert!(!boosted);
        assert_eq!(actual, grants);
        assert!(!targets.contains_key(&donor.mid));
    }

    #[test]
    fn media_grant_downgrade_uses_highest_measured_pair() {
        use crate::allocator::LayerGrant;
        let mid = Mid::new();
        let old = LayerGrant { spatial: 2, temporal: 0 };
        let mut targets = HashMap::from([(mid, old)]);
        let mut demand = MediaDemand {
            mid,
            committed: None,
            current: crate::allocator::LayerGrant::PAUSED,
            desired: LayerGrant { spatial: 1, temporal: 2 },
            priority: 1,
            exempt: false,
            recovery: None,
            rates: [[100, 0, 0, 0], [200, 300, 0, 0], [500, 0, 0, 0]],
        };
        let base = [LayerGrant { spatial: 0, temporal: 0 }];
        let (grants, boosted) = media_grants(&mut targets, &[demand], &base, false, false);
        assert_eq!(grants[0], LayerGrant { spatial: 1, temporal: 1 });
        assert!(!boosted);
        // The probed T1 disappears while T0 is still streaming and T2 is live.
        demand.current = LayerGrant { spatial: 1, temporal: 0 };
        demand.rates[1] = [200, 0, 400, 0];
        let (grants, boosted) = media_grants(&mut targets, &[demand], &base, false, false);
        assert_eq!(grants, [demand.current]);
        assert!(!boosted);
        assert_eq!(targets[&mid], demand.current);
        demand.rates = [[0; 4]; 3];
        media_grants(&mut targets, &[demand], &base, false, false);
        assert!(targets.is_empty());
        demand.rates = [[100, 0, 0, 0], [100, 0, 0, 0], [0; 4]];
        demand.committed = Some((base[0], true));
        let (grants, boosted) = media_grants(&mut targets, &[demand], &base, false, true);
        assert!(boosted);
        assert_eq!(grants[0], LayerGrant { spatial: 1, temporal: 0 });
    }

    #[test]
    fn media_probe_recovers_temporal_layers_at_the_spatial_cap() {
        use crate::allocator::LayerGrant;
        let now = Instant::now();
        let mut cfg = CongestionControl::default();
        cfg.stream_allocator.probe_mode = "media".into();
        let mut f = Feedback::new(&cfg, now);
        f.committed = 100_000;
        let grant = LayerGrant {
            spatial: 0,
            temporal: 0,
        };
        let track = MediaDemand {
            mid: Mid::new(),
            committed: None,
            current: crate::allocator::LayerGrant::PAUSED,
            desired: LayerGrant {
                spatial: 0,
                temporal: 2,
            },
            priority: 2,
            exempt: false,
            recovery: None,
            rates: [[100_000, 180_000, 300_000, 0], [0; 4], [0; 4]],
        };
        let paused = MediaDemand {
            mid: Mid::new(),
            priority: 1,
            ..track
        };
        let grants = [
            grant,
            LayerGrant {
                spatial: -1,
                temporal: -1,
            },
        ];
        let tracks = [track, paused];
        for temporal in 1..=2 {
            let at = now + Duration::from_secs(temporal as u64);
            let boosted = f.media_caps(&tracks, &grants, true, false, at);
            assert_eq!(
                boosted[0],
                LayerGrant {
                    spatial: 0,
                    temporal
                }
            );
            assert_eq!(boosted[1], grants[1]);
        }
        assert_eq!(f.capacity(), 100_000);
    }

    #[test]
    fn source_media_probe_is_real_allocation_transition_not_measured_capacity() {
        let now = Instant::now();
        let mut cfg = CongestionControl::default();
        cfg.stream_allocator.probe_mode = "media".into();
        let mut f = Feedback::new(&cfg, now);
        f.committed = 100_000;
        let mid = Mid::new();
        // A cost axis with no temporal resolution: the whole spatial rate sits in the
        // highest grantable cell, which is the shape the pre-ladder `[u64; 3]` carried.
        let tracks = [MediaDemand {
            mid,
            committed: None,
            current: crate::allocator::LayerGrant::PAUSED,
            desired: crate::allocator::LayerGrant {
                spatial: 2,
                temporal: crate::layers::MAX_TEMPORAL,
            },
            priority: 1,
            exempt: false,
            recovery: None,
            rates: [[0, 0, 0, 100_000], [0, 0, 0, 300_000], [0, 0, 0, 900_000]],
        }];
        let paused = [crate::allocator::LayerGrant {
            spatial: -1,
            temporal: -1,
        }];
        let granted = |grants: Vec<crate::allocator::LayerGrant>| -> Vec<i32> {
            grants.into_iter().map(|grant| grant.spatial).collect()
        };
        let at = now + Duration::from_secs(1);
        assert_eq!(
            granted(f.media_caps(&tracks, &paused, true, false, at)),
            vec![0]
        );
        assert_eq!(f.capacity(), 100_000);
        assert!(f.active.is_none());
        assert_eq!(
            granted(f.media_caps(&tracks, &paused, true, false, at + Duration::from_secs(1))),
            vec![1]
        );
        assert_eq!(
            granted(f.media_caps(&tracks, &paused, true, true, at + Duration::from_secs(2)),),
            vec![-1]
        );
        assert_eq!(f.capacity(), 100_000); // override stops exploration, never changes proof.
    }
    #[test]
    fn native_flag_priority_does_not_reuse_receiver_policy_selection() {
        let now = Instant::now();
        let mut cfg = CongestionControl::default();
        assert_eq!(
            Feedback::new(&cfg, now).mode(),
            FeedbackMode::ReceiverEstimate
        );
        cfg.use_send_side_bwe_interceptor = true;
        assert_eq!(
            Feedback::new(&cfg, now).mode(),
            FeedbackMode::InterceptorEstimate
        );
        cfg.use_send_side_bwe = true;
        assert_eq!(
            Feedback::new(&cfg, now).mode(),
            FeedbackMode::NativeSendSide
        );
    }
    #[test]
    fn deficient_receiver_can_resume_probing_before_first_stamped_packet() {
        let start = Instant::now();
        let mut r = rtc(start);
        let mut config = CongestionControl::default();
        let estimate = &mut config.remote_bwe.channel_observer_non_probe.estimate;
        estimate.required_samples = 3;
        estimate.required_samples_min = 3;
        estimate.collapse_threshold = rtc_core::config::PolicyDuration::ZERO;
        let mut f = Feedback::new(&config, start);
        f.update_tracks(vec![Mid::new()], 1_000_000);
        for (index, value) in [800_000, 600_000, 400_000].into_iter().enumerate() {
            let at = start + Duration::from_millis((index as u64 + 1) * 10);
            f.estimate(value, &[], &mut r, at);
        }
        let now = start + Duration::from_millis(40);
        f.maybe_reset_paused(&mut r, false, now);
        assert!(f.is_congested());
        f.maybe_reset_paused(&mut r, true, now);
        assert!(!f.is_congested());
        assert_eq!(f.capacity(), 400_000);
        assert_eq!(f.counters.paused_resets, 1);
    }

    #[test]
    fn receiver_owner_ledger_charges_each_probe_cluster_it_requests() {
        let start = Instant::now();
        let mut r = rtc(start);
        let mut config = CongestionControl::default();
        config
            .remote_bwe
            .channel_observer_non_probe
            .estimate
            .required_samples = 3;
        config
            .remote_bwe
            .channel_observer_non_probe
            .estimate
            .required_samples_min = 3;
        config
            .remote_bwe
            .channel_observer_non_probe
            .estimate
            .collapse_threshold = rtc_core::config::PolicyDuration::ZERO;
        let mut f = Feedback::new(&config, start);
        f.update_tracks(vec![Mid::new()], 1_000_000);
        assert_eq!(
            f.counters,
            ProbeCounters::default(),
            "a cold receiver owner has issued nothing"
        );
        let step = |index: usize| start + Duration::from_millis((index as u64 + 1) * 10);
        for (index, value) in [800_000, 600_000, 400_000].into_iter().enumerate() {
            assert_eq!(f.estimate(value, &[], &mut r, step(index)), index == 2);
        }
        assert_eq!(
            f.counters.congestion_events, 1,
            "one congested commit must be charged to the owner that made it"
        );
        for (index, value) in [800_000, 900_000, 950_000].into_iter().enumerate() {
            assert!(
                !f.estimate(value, &[], &mut r, step(index + 3)),
                "clearing congestion must not rebuild grants before the probe"
            );
        }
        assert_eq!(f.capacity(), 400_000);
        assert_eq!(f.policy.state(), CongestionState::None);
        assert_eq!(f.counters.congestion_events, 1);
        let now = start + Duration::from_secs(4);
        assert!(f.maybe_start(Some(300_000), true, false, &mut r, now));
        assert_eq!(
            (
                f.counters.attempts,
                f.counters.successes,
                f.counters.failures
            ),
            (1, 0, 0),
            "starting is the attempt; nothing has settled yet"
        );
        f.service(&mut r, true, now);
        assert_eq!(
            (f.counters.successes, f.counters.failures),
            (0, 0),
            "aborting local execution is not a settlement"
        );
        assert!(f.allocator_ping(&mut r, now + Duration::from_secs(1)));
        assert_eq!(
            (
                f.counters.attempts,
                f.counters.successes,
                f.counters.failures
            ),
            (1, 0, 1),
            "no probe feedback arrived, so the settlement cannot confirm capacity"
        );
        assert_eq!(f.counters.paused_resets, 0);
    }
    #[test]
    fn receiver_goal_waits_for_allocator_ping_and_keeps_later_samples() {
        let start = Instant::now();
        let mut r = rtc(start);
        let mut config = CongestionControl::default();
        let estimate = &mut config.remote_bwe.channel_observer_probe.estimate;
        estimate.required_samples = 2;
        estimate.required_samples_min = 2;
        estimate.collapse_threshold = rtc_core::config::PolicyDuration::ZERO;
        let mut f = Feedback::new(&config, start);
        f.update_tracks(vec![Mid::new()], 100_000);
        let now = start + Duration::from_secs(4);
        assert!(f.maybe_start(Some(200_000), true, false, &mut r, now));
        for (ms, bps) in [(10, 500_000), (20, 700_000), (90, 900_000)] {
            f.estimate(bps, &[], &mut r, now + Duration::from_millis(ms));
        }
        assert!(f.policy.goal_reached());
        assert!(!f.active.as_ref().unwrap().done);
        let ping = now + Duration::from_millis(100);
        assert!(!f.allocator_ping(&mut r, ping));
        let active = f.active.as_ref().unwrap();
        assert!(active.done);
        assert_eq!(active.result.end_time_ns, 4_100_000_000);
        assert!(f.deadline().is_none());
        assert!(f.allocator_ping(&mut r, ping + Duration::from_secs(1)));
        assert_eq!(f.counters.successes, 1);
    }

    #[test]
    fn receiver_owner_ledger_counts_a_congesting_settlement_as_a_failure() {
        let start = Instant::now();
        let mut r = rtc(start);
        let mut config = CongestionControl::default();
        config
            .remote_bwe
            .channel_observer_probe
            .estimate
            .required_samples = 2;
        config
            .remote_bwe
            .channel_observer_probe
            .estimate
            .required_samples_min = 2;
        config
            .remote_bwe
            .channel_observer_probe
            .estimate
            .collapse_threshold = rtc_core::config::PolicyDuration::ZERO;
        let mut f = Feedback::new(&config, start);
        f.update_tracks(vec![Mid::new()], 1_000_000);
        let now = start + Duration::from_secs(4);
        assert!(f.maybe_start(Some(300_000), true, false, &mut r, now));
        f.service(&mut r, true, now);
        for (index, value) in [400_000, 200_000, 100_000].into_iter().enumerate() {
            assert!(!f.estimate(
                value,
                &[],
                &mut r,
                now + Duration::from_millis((index as u64 + 1) * 10),
            ));
        }
        assert_eq!(
            f.counters.congestion_events, 1,
            "the congested transition inside a probe is still one notification, \
             and the frozen observer cannot add another"
        );
        assert_eq!((f.counters.attempts, f.counters.successes), (1, 0));
        assert!(!f.allocator_ping(&mut r, now + Duration::from_secs(1)));
        assert_eq!(
            (
                f.counters.attempts,
                f.counters.successes,
                f.counters.failures
            ),
            (1, 0, 1),
            "a congested settlement charges the failure, never a success"
        );
    }
}

#[cfg(test)]
mod counter_tests {
    use super::*;
    fn sample(mid: Mid, generation: u64, packets: u32, bytes: u64) -> RemoteFeedbackStats {
        RemoteFeedbackStats {
            mid,
            is_audio: false,
            ssrc: 100,
            rtx_ssrc: Some(101),
            generation,
            packets_primary: packets,
            packets_seen: packets,
            packet_nacks: 0,
            throttled_nacks: 0,
            nack_acks: 0,
            nack_misses: 0,
            repeated_nacks: 0,
            bytes_primary: bytes,
            packets_fec: 0,
            bytes_fec: 0,
            bytes_rtx: 0,
            packets_rtx: 0,
            packets_probe_rtx: 0,
            bytes_probe_rtx: 0,
            bytes_padding: 0,
            packets_padding: 0,
            last_output_at: None,
            last_padding_at: None,
        }
    }
    #[test]
    fn estimate_uses_unique_packets_but_probe_counts_all_output() {
        let now = Instant::now();
        let mid = Mid::new();
        let mut f = Feedback::new(&CongestionControl::default(), now);
        f.update_tracks(vec![mid], 0);
        let mut rtc = Rtc::builder()
            .set_crypto_provider(rtc_crypto::provider().into())
            .set_dtls_cert(rtc_crypto::dtls_cert().unwrap())
            .build(now);
        let mut stats = sample(mid, 0, 4, 400);
        stats.packets_seen = 3;
        f.estimate(500_000, &[stats], &mut rtc, now);
        assert_eq!(f.previous[&(mid, stats.ssrc, 0)], (3, 0));
        assert_eq!(f.counts(&[stats]).primary_packets, 4);
    }

    #[test]
    fn actual_counter_collection_survives_unsubscribe_wrap_and_ssrc_generation_without_fake_bytes()
    {
        let now = Instant::now();
        let mid = Mid::new();
        let mut f = Feedback::new(&CongestionControl::default(), now);
        f.update_tracks(vec![mid], 0);
        let before = f.counts(&[sample(mid, 0, u32::MAX, 1000)]);
        let wrapped = f.counts(&[sample(mid, 0, 2, 1100)]);
        assert_eq!(wrapped.primary_packets - before.primary_packets, 3);
        assert_eq!(wrapped.primary_bytes - before.primary_bytes, 100);
        let absent = f.counts(&[]);
        assert_eq!(absent.primary_bytes, 1100);
        assert!(f.output_previous.is_empty());
        let reset = f.counts(&[sample(mid, 1, 1, 120)]);
        assert_eq!(reset.primary_bytes, 1220);
        assert_eq!(reset.primary_packets, wrapped.primary_packets + 1);
    }
    #[test]
    fn replay_counts_once_as_probe_and_keeps_nack_bytes_separate() {
        let start = Instant::now();
        let mid = Mid::new();
        let mut f = Feedback::new(&CongestionControl::default(), start);
        f.update_tracks(vec![mid], 0);
        let mut s = sample(mid, 0, 10, 500);
        s.packets_rtx = 3;
        s.bytes_rtx = 1200;
        s.packets_probe_rtx = 2;
        s.bytes_probe_rtx = 900;
        let first = f.counts(&[s]);
        assert_eq!((first.rtx_packets, first.rtx_bytes), (1, 300));
        assert_eq!((first.padding_packets, first.padding_bytes), (2, 900));
        s.packets_rtx += 2;
        s.bytes_rtx += 800;
        s.packets_probe_rtx += 1;
        s.bytes_probe_rtx += 500;
        f.counts(&[s]);
        let after = f.counts(&[s]);
        assert_eq!((after.rtx_packets, after.rtx_bytes), (2, 600));
        assert_eq!((after.padding_packets, after.padding_bytes), (3, 1400));
    }

    #[test]
    fn flexfec_advances_non_probe_output_once_without_spending_probe_bytes() {
        let mid = Mid::new();
        let mut f = Feedback::new(&CongestionControl::default(), Instant::now());
        f.update_tracks(vec![mid], 0);
        let mut s = sample(mid, 0, 3, 900);
        s.packets_fec = 1;
        s.bytes_fec = 340;
        let first = f.counts(&[s]);
        assert_eq!((first.primary_packets, first.primary_bytes), (4, 1240));
        s.packets_fec += 1;
        s.bytes_fec += 380;
        f.counts(&[s]);
        let after = f.counts(&[s]);
        assert_eq!((after.primary_packets, after.primary_bytes), (5, 1620));
        assert_eq!((after.padding_bytes, after.rtx_bytes), (0, 0));
    }

    #[test]
    fn receiver_probe_wire_bytes_only_bound_the_next_meter_check() {
        let start = Instant::now();
        let mut r = super::tests::rtc(start);
        let mut f = Feedback::new(&CongestionControl::default(), start);
        let now = start + Duration::from_secs(4);
        assert!(f.maybe_start(Some(300_000), true, false, &mut r, now));
        let goal = f.active.as_ref().unwrap().goal;
        let due = now + goal.duration.nonnegative_to_std().unwrap();
        let bytes = goal.desired_bytes as usize;
        f.on_transmit(&mut r, bytes - 1, due);
        assert_eq!(f.active.as_ref().unwrap().bytes_until_check, 1);
        // No media meters advanced. Even enough wire bytes must not credit RTP.
        f.on_transmit(&mut r, 1, due);
        let active = f.active.as_ref().unwrap();
        assert_eq!(active.bytes_until_check, bytes as u64);
        assert!(!active.done);
    }

    #[test]
    fn inconclusive_probe_after_idle_reset_matches_go_allocator() {
        // Replayed through Go StreamAllocator.handleSignalPeriodicPing. The
        // allocator retains its old budget until settlement, even though the
        // estimator has already reset. An inconclusive result is not success.
        for (prior, first, end, second, settle) in [
            (17_773, 198_141, 207_147, Some(414_295), 600_428),
            (17_909, 177_969, 213_962, None, 787_863),
        ] {
            let start = Instant::now();
            let mut r = super::tests::rtc(start);
            let mut f = Feedback::new(&CongestionControl::default(), start);
            let mid = Mid::new();
            f.update_tracks(vec![mid], 0);
            f.committed = prior;
            let reset = start + Duration::from_secs(5);
            f.reset_allocator(&mut r, reset);
            assert_eq!(f.capacity(), prior as u64);
            assert_eq!(f.policy.capacity(), 100_000_000);
            let probe = reset + Duration::from_millis(100);
            let at = |us| probe + Duration::from_micros(us);
            assert!(f.maybe_start(Some(100_000), true, false, &mut r, probe));
            assert_eq!(f.active_probe_rate(), Some(200_000));
            assert!(!f.estimate(prior as u64, &[], &mut r, at(first)));
            let mut pad = sample(mid, 0, 0, 0);
            pad.packets_padding = 21;
            pad.bytes_padding = 5_775;
            pad.last_padding_at = Some(at(end));
            let counts = f.counts(&[pad]);
            f.check_completion(&mut r, &[pad], counts, at(end));
            assert!(f.active.as_ref().unwrap().result.is_completed);
            if let Some(us) = second {
                assert!(!f.estimate(prior as u64, &[pad], &mut r, at(us)));
            }
            assert_eq!(f.capacity(), prior as u64);
            assert!(f.allocator_ping(&mut r, at(settle)));
            assert_eq!(f.capacity(), 100_000_000);
            assert_eq!((f.counters.successes, f.counters.failures), (0, 1));
        }
    }

    #[test]
    fn receiver_probe_stops_on_the_first_qualifying_transmit_between_polls() {
        let start = Instant::now();
        let mut r = super::tests::rtc(start);
        let mut f = Feedback::new(&CongestionControl::default(), start);
        let mid = Mid::new();
        f.update_tracks(vec![mid], 0);
        let now = start + Duration::from_secs(4);
        assert!(f.maybe_start(Some(300_000), true, false, &mut r, now));
        let goal = f.active.as_ref().unwrap().goal;
        let due = now + goal.duration.nonnegative_to_std().unwrap();
        f.next_poll = Some(due + POLL);
        let mut media = sample(mid, 0, 1, goal.desired_bytes as u64);
        media.last_output_at = Some(due - Duration::from_millis(1));
        let early = f.counts(&[media]);
        f.check_completion(&mut r, &[media], early, due);
        assert!(!f.active.as_ref().unwrap().done);
        let sent = due + Duration::from_millis(1);
        media.last_output_at = Some(sent);
        media.packets_primary += 1;
        media.bytes_primary += 100;
        f.counts(&[media]);
        f.on_transmit(&mut r, 116, sent);
        let active = f.active.as_ref().unwrap();
        assert!(active.done && active.result.is_completed);
        assert_eq!(active.result.bytes_non_probe_primary, goal.desired_bytes + 100);
        assert_eq!(active.result.end_time_ns, sent.duration_since(start).as_nanos() as i64);
        assert!(f.deadline().is_none());
    }

    #[test]
    fn early_burst_needs_a_qualifying_send_at_or_after_the_deadline() {
        let start = Instant::now();
        let duration = Duration::from_millis(100);
        let video = Mid::new();
        let mut f = Feedback::new(&CongestionControl::default(), start);
        f.update_tracks(vec![video], 0);
        let mut media = sample(video, 0, 1, 100);
        media.last_output_at = Some(start + Duration::from_millis(99));
        let mut other = sample(Mid::new(), 0, 1, 100);
        other.last_output_at = Some(start + duration);
        let silent = f.counts(&[media, other]);
        assert!(!silent.reached(start, duration, 100, 100));
        other.last_padding_at = Some(start + duration);
        other.packets_padding = 1;
        other.bytes_padding = 200;
        let audio = RemoteFeedbackStats { is_audio: true, mid: Mid::new(), ..other };
        let waiting = f.counts(&[media, audio]);
        assert_eq!(waiting.padding_bytes, 0);
        assert!(!waiting.reached(start, duration, 100, 100));
        let sent = f.counts(&[media, other]);
        assert!(!sent.reached(start, duration, 300, 301));
        assert!(sent.reached(start, duration, 300, 300));
    }

    #[test]
    fn probe_padding_on_an_untracked_stream_counts_toward_the_probe() {
        let now = Instant::now();
        let video = Mid::new();
        let padding_mid = Mid::new();
        let mut f = Feedback::new(&CongestionControl::default(), now);
        f.update_tracks(vec![video], 0);
        let mut pad = sample(padding_mid, 0, 0, 0);
        pad.ssrc = 200;
        let first = f.counts(&[sample(video, 0, 10, 1000), pad]);
        pad.packets_padding = 40;
        pad.bytes_padding = 9_600;
        let after = f.counts(&[sample(video, 0, 20, 2000), pad]);
        assert_eq!(after.padding_packets - first.padding_packets, 40);
        assert_eq!(after.padding_bytes - first.padding_bytes, 9_600);
        // Media of the untracked stream still does not count as video primary.
        assert_eq!(after.primary_packets - first.primary_packets, 10);
    }
    #[test]
    fn remb_waits_for_the_tracked_ssrc_to_leave_the_report_before_switching() {
        for tracked in [100, 101] {
            let old = Mid::new();
            let new = Mid::new();
            let mut f = Feedback::new(&CongestionControl::default(), Instant::now());
            let mut replacement = sample(new, 1, 1, 100);
            replacement.ssrc = 200;
            replacement.rtx_ssrc = Some(201);
            f.update_tracks(vec![old, new], 0);
            assert!(f.accept_remb(&[tracked], &[sample(old, 0, 1, 100), replacement]));
            f.update_tracks(vec![new], 0);
            assert!(!f.accept_remb(&[200, tracked], &[replacement]));
            assert!(!f.accept_remb(&[999], &[replacement]));
            assert!(!f.accept_remb(&[tracked, 201], &[replacement]));
            assert_eq!(f.remb_mid(), None);
            assert!(f.accept_remb(&[201], &[replacement]));
            assert_eq!(f.remb_mid(), Some(new));
        }
    }

    #[test]
    fn actual_report_identity_handles_rtx_subset_and_rejects_unknown_or_unsubscribed_sources() {
        let now = Instant::now();
        let mid = Mid::new();
        let mut f = Feedback::new(&CongestionControl::default(), now);
        f.update_tracks(vec![mid], 0);
        let samples = [sample(mid, 0, 1, 100)];
        assert!(f.accept_remb(&[100], &samples));
        assert!(f.accept_remb(&[101], &samples));
        assert!(!f.accept_remb(&[999], &samples));
        assert!(!f.accept_remb(&[], &samples));
        f.update_tracks(vec![], 0);
        assert!(!f.accept_remb(&[100, 101], &samples));
    }
}

#[cfg(test)]
mod interceptor_callback_tests {
    use super::*;
    #[test]
    fn source_callback_only_delivers_actual_target_changes_not_initial_or_cached_estimates() {
        let config = CongestionControl {
            use_send_side_bwe: false,
            use_send_side_bwe_interceptor: true,
            ..Default::default()
        };
        let mut feedback = Feedback::new(&config, Instant::now());
        assert_eq!(feedback.mode(), FeedbackMode::InterceptorEstimate);
        assert!(!feedback.interceptor_estimate_changed(1_000_000));
        assert!(feedback.interceptor_estimate_changed(700_000));
        assert!(!feedback.interceptor_estimate_changed(700_000));
        assert!(feedback.interceptor_estimate_changed(1_000_000));
        assert!(!feedback.interceptor_estimate_changed(1_000_000));
        assert_eq!(
            feedback.capacity(),
            0,
            "callback identity does not itself commit allocation"
        );
        let mut receiver = Feedback::new(&CongestionControl::default(), Instant::now());
        assert!(!receiver.interceptor_estimate_changed(700_000));
    }
}
