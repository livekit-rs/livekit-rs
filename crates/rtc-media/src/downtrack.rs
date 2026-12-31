//! A subscription (down track): forwarding state of one published track towards one
//! subscriber transport (sfu-media.md §2, §4.4, §7).
//!
//! Layer logic is pure and unit-tested here; the engine feeds frames and timers and
//! performs the str0m writes.

use std::time::{Duration, Instant};

use rtc_core::ids::TransportId;
use rtc_core::media_api::{DownTrackSpec, MediaEvent};
use rtc_core::model::{StreamState, TrackKind, TrackSettings};
use str0m::media::{Frequency, MediaTime, Mid, Pt};
use str0m::rtp::rtcp::SenderInfo;

use crate::layers::{self, INVALID_SPATIAL, MAX_SPATIAL};
use crate::quality::Scorer;
use crate::uptrack::UpTrack;

/// `subscriptionDebounceInterval` (subscribedtrack.go:40).
pub(crate) const SETTINGS_DEBOUNCE: Duration = Duration::from_millis(100);
/// Keyframe request re-arm bounds (`keyFrameIntervalMin/Max`, downtrack.go:64-65).
const PLI_INTERVAL_MIN: Duration = Duration::from_millis(200);
const PLI_INTERVAL_MAX: Duration = Duration::from_millis(1000);
/// `RTPBlankFramesMuteSeconds = 1.0` at 20 ms per opus frame.
pub(crate) const SILENCE_FRAMES: u32 = 50;
pub(crate) const SILENCE_INTERVAL: Duration = Duration::from_millis(20);

/// Re-arm interval for layer-lock PLIs: `clamp(2*RTT, 200 ms, 1000 ms)`.
pub(crate) fn pli_interval(rtt: Option<Duration>) -> Duration {
    let rtt = rtt.unwrap_or(Duration::from_millis(100));
    (rtt * 2).clamp(PLI_INTERVAL_MIN, PLI_INTERVAL_MAX)
}

/// Select an available layer, then fall back to a configured layer for
/// acquisition. An absent tracker must never be treated as temporarily idle.
pub(crate) fn select_target(max: i32, available: [bool; 3], configured: [bool; 3]) -> i32 {
    if max < 0 {
        return INVALID_SPATIAL;
    }
    let max = max.min(MAX_SPATIAL);
    for layers in [
        std::array::from_fn(|i| available[i] && configured[i]),
        configured,
    ] {
        if let Some(layer) = (0..=max).rev().find(|layer| layers[*layer as usize]) {
            return layer;
        }
        if let Some(layer) = (0..=MAX_SPATIAL)
            .rev()
            .find(|layer| layers[*layer as usize])
        {
            return layer;
        }
    }
    INVALID_SPATIAL
}

/// Keyframe-gated switch decision (videolayerselector/simulcast.go:63-161).
/// Returns the new current layer when a frame of `layer` may switch.
pub(crate) fn switch_on_keyframe(
    current: i32,
    target: i32,
    layer: i32,
    keyframe: bool,
) -> Option<i32> {
    if !keyframe || layer < 0 || target < 0 || current == target {
        return None;
    }
    // The OSS room manager leaves EnableStartAtDesiredQuality false.
    // Starting at INVALID_SPATIAL follows the same opportunistic upgrade
    // rule as an active subscription, including immediately after resume.
    let upgrade = current < layer && layer <= target;
    let downgrade = target <= layer && layer < current;
    (upgrade || downgrade).then_some(layer)
}

pub(crate) enum SvcSource {
    Current,
    Resume { ssrc: u32, offset: Option<i64> },
    Switch { ssrc: u32, offset: Option<i64> },
}

/// What the forwarder decided for one frame.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Forward {
    Drop,
    /// Forward; `resumed` = first frame after (re)start (StreamState ACTIVE).
    Send {
        resumed: bool,
    },
}

#[derive(Clone, Copy, Debug)]
struct OutClock {
    numer: u64,
    freq: Frequency,
    wallclock: Instant,
}

/// Per-subscriber VP8 identifier translation. Only intentional filtering
/// closes a picture-number gap. Source packet loss remains visible.
#[derive(Clone, Copy, Default)]
struct Vp8Counter {
    // Go SetLast records which counters can be rebased on future switches.
    used: bool,
    last: Option<u16>,
    offset: u16,
}

impl Vp8Counter {
    fn start_source(&mut self, value: Option<u16>) {
        // Missing fields count as zero for offsets, but stay absent on the wire.
        let raw = value.unwrap_or_default();
        if let Some(last) = self.last {
            if self.used {
                self.offset = raw.wrapping_sub(last + 1);
            }
        } else {
            self.used = value.is_some();
            self.last = Some(raw);
        }
    }

    fn translate(&mut self, value: Option<u16>, mask: u16, restart: bool) -> u16 {
        if restart || self.last.is_none() {
            self.start_source(value);
        }
        let raw = value.unwrap_or_default();
        let id = raw.wrapping_sub(self.offset) & mask;
        self.last = Some(id);
        id
    }
}

#[derive(Clone, Copy, Default)]
struct Vp8Counters {
    temporal: bool,
    picture: Vp8Counter,
    base: Vp8Counter,
    key: Vp8Counter,
}

// VP8.UpdateAndGet keeps the whole picture after a sequence gap, including
// contiguous fragments above the temporal cap. Both forwarding paths share
// the same bounded history and clear it on a source change.
fn vp8_gap_exempt(history: &mut std::collections::VecDeque<u64>, id: u64, gap: bool) -> bool {
    if history.contains(&id) {
        return true;
    }
    if gap {
        if history.len() == 20 {
            history.pop_front();
        }
        history.push_back(id);
    }
    gap
}

#[derive(Default)]
struct Vp8DdHistory {
    source_pending: bool,
    pictures: Vp8PictureHistory,
    missing: std::collections::VecDeque<(u64, u16)>,
    dropped: std::collections::VecDeque<u64>,
}

#[derive(Default)]
struct Vp8PictureHistory {
    last: Option<u64>,
    wide: bool,
    total_wrap: u64,
    last_wrap: u64,
}

#[derive(Clone, Copy)]
pub(crate) struct Vp8FrameInput {
    pub hint: str0m::media::Vp8Forwarding,
    pub bounds: Option<(u8, u8, u16)>,
    pub wire: Option<str0m::media::Vp8WirePicture>,
}

impl Vp8PictureHistory {
    // Without an initial I bit, Go keeps one subscriber unwrap history
    // across SSRC switches. Each receiver has its own unrelated epoch.
    fn observe_frame(
        &mut self,
        picture: Option<u16>,
        first: u8,
        last: u8,
        wire: Option<str0m::media::Vp8WirePicture>,
    ) -> Option<u16> {
        let mut observe = |raw: u16, wide| {
            let extended = self.extend(u64::from(raw));
            self.last = Some(extended);
            self.wide = wide;
            extended as u16 & 0x7fff
        };
        if first & 0x80 == 0 && picture.is_some() {
            observe(0, false);
        }
        let output = picture.map(|id| {
            let str0m::media::Vp8WirePicture(raw, wide) =
                wire.unwrap_or(str0m::media::Vp8WirePicture(id, id > 127));
            observe(raw, wide)
        });
        if last & 0x80 == 0 || picture.is_none() {
            observe(0, false);
        }
        output
    }

    // The previous picture's M bit sets the wrap width. A late packet
    // from before that wrap must look up the previous extended ID.
    fn extend(&mut self, raw: u64) -> u64 {
        let Some(last) = self.last else {
            return raw;
        };
        let candidate = self.total_wrap + raw;
        if self.last_wrap != 0 && candidate > last + self.last_wrap / 2 {
            return candidate - self.last_wrap;
        }
        let modulus = if self.wide { 32768 } else { 128 };
        if raw + modulus / 2 < (last & (modulus - 1)) {
            self.last_wrap = modulus;
            self.total_wrap += modulus;
        }
        self.total_wrap + raw
    }
}

pub(crate) struct DownTrack {
    pub spec: DownTrackSpec,
    pub kind: TrackKind,
    pub up: usize,
    /// Go captures TF_STEREO in AddTrackParams when creating the sender.
    /// A publisher re-offer must not reconfigure an existing subscription.
    pub sender_stereo: bool,
    pub transport: Option<TransportId>,
    pub mid: Option<Mid>,
    /// Mid negotiated (dual: answer accepted; single: assigned).
    pub negotiated: bool,
    pub bound_emitted: bool,
    // Go StreamAllocator.AddTrack snapshots the layer count for this sender.
    pub(crate) allocator_unmanaged: Option<bool>,
    /// Advance to the later of writable and unmute until the first real payload.
    stream_start: Option<Instant>,
    pub rr_source_id: Option<u64>,
    rr_report_sequence: u64,
    rr_rtt: Option<Duration>,
    pub encrypted: bool,
    pub av1: crate::av1::Forwarder,
    pub av1_packet_selector: crate::av1::PacketSelector,
    pub av1_packet_sequences: crate::av1::PacketSequences,
    pub(crate) one_dd: crate::av1::OneSelector,
    pub(crate) dd_fallback: crate::dd_fallback::Selector,
    pub red_disabled: bool,
    /// The subscriber's requested downlink protection, kept whether or not an encoder exists.
    /// Go: `d.fecProtection` (`pkg/sfu/downtrack_fec.go:186-212`), which `bindFEC` applies to each
    /// new encoder and `SetFECProtection` stores before touching a live one.
    pub fec_protection: crate::flexfec_tx::Protection,

    // settings
    pub settings: TrackSettings,
    pending_settings: Option<(TrackSettings, Instant)>,
    /// Max spatial from settings (-1 when disabled).
    pub max_spatial: i32,
    /// Allocator cap (-1 = BW paused).
    pub alloc_cap: i32,
    // Selector target used for pricing, including packet-path simulcast locks.
    pub(crate) last_grant: crate::allocator::LayerGrant,
    pub(crate) last_requested_bps: u64,
    pub(crate) awaiting_initial_rate: bool,
    pub(crate) allocation_deficient: bool,
    /// Temporal layer the allocator granted, `MAX_TEMPORAL` when unconstrained.
    /// This is the ladder step that turns a granted `(spatial, temporal)` cost into
    /// packets that are actually forwarded.
    pub alloc_temporal_cap: u8,
    pub sub_muted: bool,
    pub pub_muted: bool,
    resume_after_pub_mute: bool,
    pub bw_paused: bool,
    stream_state: Option<StreamState>,

    // layer selection
    // AllocateOptimal may start on a different active RID than the one
    // requested by CheckSync. Keep the PLI destination in target.
    pub(crate) allow_opportunistic_start: bool,
    start_layers: [bool; 3],
    // Simulcast.Select can lock the selected RID without changing
    // Base.GetRequestSpatial, which still drives CheckSync and RTCP.
    overshoot_locked: bool,
    pub target: i32,
    pub current: i32,
    reference_spatial: Option<usize>,
    reference_ssrcs: [Option<u32>; 3],
    // Per-subscriber reports from the previous publisher, never shared
    // with new subscribers to the replacement UpTrack.
    resumed_reports: Option<Box<[Option<SenderInfo>; 3]>>,
    vp8_ids: Vp8Counters,
    // Input picture IDs are extended by the depacketizer and scoped to one source.
    vp8_source_ssrc: Option<u32>,
    vp8_restart_pending: bool,
    vp8_rebased: bool,
    vp8_dd: Vp8DdHistory,
    vp8_frame_wrap: Vp8PictureHistory,
    vp8_previous_picture: Option<u64>,
    vp8_exempt: std::collections::VecDeque<u64>,
    svc_temporal: u8,
    svc_temporal_target: u8,
    pub(crate) subscriber_temporal_limit: u8,
    pub next_pli_at: Option<Instant>,

    // time continuity
    ts_offset: i64,
    last_out: Option<OutClock>,
    sender_origin: Option<OutClock>,
    startup_origin: Option<OutClock>,
    // Translation from the first publisher layer to this sender's RTP clock.
    // Unlike ts_offset, it must survive switches to other RIDs.
    reference_offset: Option<u32>,
    resync: bool,
    pub last_pt: Option<(Pt, Pt)>,
    // ReceiverRestart invalidates the input mapping but retains the active
    // sender's payload type for mute and close before the next real frame.
    pub(crate) sender_pt: Option<Pt>,
    pub codec_failed: bool,

    // sequence continuity (fixed Go RTPMunger): the forwarded source stream and
    // its last processed upstream sequence; upstream gaps become downstream gaps.
    pub(crate) seq_source: Option<((Option<str0m::media::Rid>, Pt), u64)>,
    pub(crate) pending_seq_gap: u64,

    // audio silence on publisher mute
    pub silence_left: u32,
    pub silence_next: Option<Instant>,
    pub close_deadline: Option<Instant>,
    /// None until first bind + connect. Never restart on renegotiation.
    pub startup_left: Option<u8>,
    pub startup_next: Option<Instant>,

    pub scorer: Scorer,
    pub feedback: crate::quality::SenderFeedback,
    /// Last cumulative egress counters from str0m stats (deltas).
    pub egress_packets: u64,
    pub egress_nacks: u64,
    /// Actual subscriber PLI/FIR forwarding attempt time, Unix nanoseconds.
    pub debug_last_pli_unix_ns: i64,
}

/// Only sender continuity survives the old receiver and subscription.
pub(crate) struct CachedSender {
    pub reports: Option<str0m::rtp::SenderResumeState>,
    pub stream_id: String,
    pub sender_stereo: bool,
    pub mid: Mid,
    pub kind: TrackKind,
    last_out: Option<OutClock>,
    sender_origin: Option<OutClock>,
    startup_origin: Option<OutClock>,
    sender_pt: Option<Pt>,
    vp8_ids: Vp8Counters,
    dd_last_frame: Option<u64>,
    reference_spatial: Option<usize>,
    reference_offset: Option<u32>,
    layer_reports: [Option<SenderInfo>; 3],
}

impl DownTrack {
    pub(crate) fn cache_sender(
        &self,
        sources: &crate::one_dd_forward::Sources,
    ) -> Option<CachedSender> {
        if !self.negotiated || !self.bound_emitted || self.codec_failed || self.close_deadline.is_some() {
            return None;
        }
        Some(CachedSender {
            reports: None,
            stream_id: self.spec.stream_id.clone(),
            sender_stereo: self.sender_stereo,
            mid: self.mid?,
            kind: self.kind,
            last_out: self.last_out,
            sender_origin: self.sender_origin,
            startup_origin: self.startup_origin,
            sender_pt: self.sender_pt,
            vp8_ids: self.vp8_ids,
            dd_last_frame: self.one_dd.last_output_frame(),
            reference_spatial: self.reference_spatial,
            reference_offset: self.reference_offset,
            layer_reports: std::array::from_fn(|layer| {
                self.last_out?;
                self.layer_report(sources, layer as i32)
            }),
        })
    }

    pub(crate) fn seed_sender(&mut self, cached: CachedSender) {
        self.last_out = cached.last_out;
        self.sender_origin = cached.sender_origin;
        self.startup_origin = cached.startup_origin;
        self.sender_pt = cached.sender_pt;
        self.vp8_ids = cached.vp8_ids;
        self.one_dd.seed_output_frame(cached.dd_last_frame);
        self.reference_spatial = cached.reference_spatial;
        self.reference_offset = cached.reference_offset;
        self.one_dd.reference = cached.reference_spatial.map(|layer| layer as i32);
        if cached.layer_reports.iter().any(Option::is_some) {
            self.reference_ssrcs = cached.layer_reports.map(|report| report.map(|sr| *sr.ssrc));
            self.resumed_reports = Some(Box::new(cached.layer_reports));
        }
        self.resync = true;
        if self.sender_pt.is_some() {
            self.startup_left = Some(0);
        }
    }

    /// No source remains while the final decoder flush is in flight.
    pub(crate) const DETACHED: usize = usize::MAX;

    pub(crate) fn debug_timestamp_offset(&self) -> u64 {
        0u64.wrapping_sub(self.ts_offset as u64)
    }
    pub(crate) fn new(
        spec: DownTrackSpec,
        kind: TrackKind,
        up: usize,
        encrypted: bool,
        mime: &str,
        now: Instant,
    ) -> Self {
        // Room resolves missing adaptive settings to LOW. A default-valued
        // request here is explicit HIGH. Visibility is restored at video bind.
        let settings = spec.settings.clone();
        // Go runs `applySettings` for the cached subscription settings as soon as the down track
        // exists (`pkg/rtc/subscribedtrack.go:246`), so protection that arrived before the bind is
        // already in force at creation.
        let spec_fec_protection = settings
            .fec
            .map_or_else(crate::flexfec_tx::Protection::default, |fec| {
                crate::fec_send_flow::protection_from_proto(fec.mode, fec.level)
            });
        Self {
            sub_muted: settings.disabled,
            settings,
            spec,
            kind,
            up,
            sender_stereo: false,
            transport: None,
            mid: None,
            negotiated: false,
            bound_emitted: false,
            allocator_unmanaged: None,
            stream_start: Some(now),
            rr_source_id: None,
            rr_report_sequence: 0,
            rr_rtt: None,
            encrypted,
            av1: Default::default(),
            av1_packet_selector: Default::default(),
            av1_packet_sequences: Default::default(),
            one_dd: Default::default(),
            dd_fallback: Default::default(),
            red_disabled: false,
            // Go runs `applySettings` for the cached subscription settings as soon as the down
            // track exists (`pkg/rtc/subscribedtrack.go:246`), so protection that arrived before
            // the bind is already in force at creation.
            fec_protection: spec_fec_protection,
            pending_settings: None,
            max_spatial: if kind == TrackKind::Video {
                MAX_SPATIAL
            } else {
                0
            },
            alloc_cap: MAX_SPATIAL,
            last_grant: crate::allocator::LayerGrant::PAUSED,
            last_requested_bps: 0,
            awaiting_initial_rate: false,
            allocation_deficient: false,
            alloc_temporal_cap: crate::layers::MAX_TEMPORAL as u8,
            pub_muted: false,
            resume_after_pub_mute: false,
            bw_paused: false,
            stream_state: None,
            allow_opportunistic_start: true,
            start_layers: [false; 3],
            overshoot_locked: false,
            target: INVALID_SPATIAL,
            current: INVALID_SPATIAL,
            reference_spatial: None,
            reference_ssrcs: [None; 3],
            resumed_reports: None,
            vp8_ids: Vp8Counters::default(),
            vp8_source_ssrc: None,
            vp8_restart_pending: false,
            vp8_rebased: false,
            vp8_dd: Default::default(),
            vp8_frame_wrap: Default::default(),
            vp8_previous_picture: None,
            vp8_exempt: Default::default(),
            svc_temporal: 3,
            svc_temporal_target: 3,
            subscriber_temporal_limit: 3,
            next_pli_at: None,
            ts_offset: 0,
            last_out: None,
            sender_origin: None,
            startup_origin: None,
            reference_offset: None,
            resync: true,
            last_pt: None,
            sender_pt: None,
            codec_failed: false,
            seq_source: None,
            pending_seq_gap: 0,
            silence_left: 0,
            silence_next: None,
            close_deadline: None,
            startup_left: None,
            startup_next: None,
            scorer: Scorer::started(mime, now),
            feedback: Default::default(),
            egress_packets: 0,
            egress_nacks: 0,
            debug_last_pli_unix_ns: 0,
        }
    }

    /// Keep subscription intent while retiring all state tied to the old RTP sender.
    pub(crate) fn replace_sender(&mut self, target: usize, up: &UpTrack, now: Instant) {
        // setSubscribedTrack restores the latest request immediately. The
        // debounce timer belonged to the retired sender.
        self.apply_pending_settings();
        let mut spec = self.spec.clone();
        spec.settings = self.settings.clone();
        let mut replacement = Self::new(spec, up.kind, target, up.spec.encrypted, &up.mime, now);
        if replacement.settings.fec.is_none() {
            replacement.fec_protection = self.fec_protection;
        }
        replacement.vp8_ids = self.vp8_ids;
        replacement.sender_stereo = up.spec.stereo;
        replacement.pub_muted = up.muted;
        replacement.apply_settings_layers(up);
        replacement.subscriber_temporal_limit(up);
        replacement
            .scorer
            .set_muted(replacement.pub_muted || replacement.sub_muted, now);
        *self = replacement;
    }

    pub(crate) fn unmanaged_screenshare(&self, up: &UpTrack) -> bool {
        self.allocator_unmanaged.unwrap_or_else(|| up.unmanaged_screenshare())
    }

    pub(crate) fn advance_stream_start(&mut self, now: Instant) {
        if let Some(start) = &mut self.stream_start {
            *start = (*start).max(now);
        }
    }

    pub(crate) fn first_payload(&mut self, now: Instant, events: &mut Vec<MediaEvent>) {
        if let Some(start) = self.stream_start.take() {
            events.push(MediaEvent::SubscriptionStreamStarted {
                subscriber: self.spec.subscriber.clone(),
                track_sid: self.spec.track_sid.clone(),
                elapsed: now.saturating_duration_since(start),
            });
        }
    }

    pub(crate) fn is_video(&self) -> bool {
        self.kind == TrackKind::Video
    }

    /// Recompute `max_spatial` from the applied settings and the publisher layers.
    pub(crate) fn apply_settings_layers(&mut self, up: &UpTrack) {
        // StreamAllocator.IsSubscribeMutable follows the last reported state.
        // Hiding a bandwidth-paused tile must not suppress its recovery probe,
        // even after a grant is restored but before the first resumed packet.
        if self.settings.disabled && self.stream_state == Some(StreamState::Paused) {
            return;
        }
        self.sub_muted = self.settings.disabled;
        if self.sub_muted {
            self.stream_state = None;
        }
        if !self.is_video() {
            self.max_spatial = 0;
            return;
        }
        // SubscribedTrack applies mute without replacing either layer limit.
        if self.sub_muted {
            return;
        }
        let quality = if self.settings.width > 0 {
            layers::quality_for_dimension(
                up.declared_layers(&up.mime),
                up.media_sizes.available(),
                up.spec.dimensions,
                (self.settings.width, self.settings.height),
            )
        } else {
            self.settings.quality
        };
        self.max_spatial = layers::spatial_for_quality(&up.layers, quality);
    }

    /// Go only applies a new maximum for enabled settings with a positive FPS.
    /// A zero value leaves the current DownTrack maximum in place.
    /// SubscribedTrack.applySettings uses the requested spatial layer even
    /// when a lower RID is still forwarding while waiting for a keyframe.
    pub(crate) fn subscriber_temporal_limit(&mut self, up: &UpTrack) -> u8 {
        if !self.settings.disabled && !self.sub_muted && self.settings.fps > 0 {
            self.subscriber_temporal_limit =
                up.svc_temporal_cap_for_spatial(self.max_spatial, self.settings.fps);
        }
        self.subscriber_temporal_limit
    }

    /// Forwarder.updateAllocation restricts H.264 targets to T0. Keep the
    /// subscriber's own limit intact for a later change of codec.
    pub(crate) fn allocation_temporal_limit(&self, up: &UpTrack) -> u8 {
        Self::codec_temporal_limit(up, self.subscriber_temporal_limit)
    }

    fn codec_temporal_limit(up: &UpTrack, limit: u8) -> u8 {
        if up.mime.eq_ignore_ascii_case("video/h264") || up.mime.eq_ignore_ascii_case("h264") {
            0
        } else {
            limit
        }
    }

    /// Go compares spatial first. A constrained lower spatial grant may use
    /// a higher temporal layer than the subscriber requested at max spatial.
    pub(crate) fn forwarded_temporal_limit(&self, up: &UpTrack) -> u8 {
        let grant = self.last_grant;
        let limit =
            if grant.valid() && grant.spatial == self.alloc_cap && grant.spatial < self.max_spatial
            {
                grant.temporal as u8
            } else {
                self.subscriber_temporal_limit
            };
        // Go SetMaxTemporal changes the preference, not the forwarding
        // target. A cooperative no-op may retain a grant that matched the
        // previous preference, leaving alloc_temporal_cap unrestricted.
        let target = if !self.allow_opportunistic_start && grant.valid() {
            limit.min(grant.temporal as u8)
        } else {
            limit
        };
        Self::codec_temporal_limit(up, target.min(self.alloc_temporal_cap))
    }

    /// UpdateTrackSettings with 100 ms debounce, immediate on disabled→enabled.
    /// Returns true when settings were applied now.
    pub(crate) fn update_settings(&mut self, s: TrackSettings, now: Instant) -> bool {
        if self.close_deadline.is_some() {
            return false;
        }
        // Compare against the latest request, even while its application is deferred.
        let latest = self
            .pending_settings
            .as_ref()
            .map_or(&self.settings, |(pending, _)| pending);
        if &s == latest {
            return false;
        }
        if latest.disabled && !s.disabled {
            self.pending_settings = None;
            self.settings = s;
            return true;
        }
        self.pending_settings = Some((s, now + SETTINGS_DEBOUNCE));
        false
    }

    pub(crate) fn restore_settings(&mut self, settings: TrackSettings) {
        self.pending_settings = None;
        self.settings = settings;
    }

    pub(crate) fn apply_pending_settings(&mut self) -> bool {
        let Some((settings, _)) = self.pending_settings.take() else {
            return false;
        };
        // update_settings already discards duplicate requests. In an A-B-A
        // burst the final A still needs a fresh FPS and dimension lookup.
        self.settings = settings;
        true
    }

    pub(crate) fn settings_deadline(&self) -> Option<Instant> {
        self.pending_settings.as_ref().map(|(_, t)| *t)
    }

    /// Apply debounced settings when due. Returns true when applied.
    pub(crate) fn poll_settings(&mut self, now: Instant) -> bool {
        self.settings_deadline().is_some_and(|due| due <= now) && self.apply_pending_settings()
    }

    /// Effective max layer: settings ∧ allocator, -1 when muted or paused.
    pub(crate) fn effective_max(&self) -> i32 {
        if self.sub_muted || self.pub_muted || self.bw_paused {
            return INVALID_SPATIAL;
        }
        if !self.is_video() {
            return 0;
        }
        self.max_spatial.min(self.spatial_ceiling())
    }

    // A retained bandwidth grant can be lower than a new preference even
    // when it met the old preference and left alloc_cap unrestricted.
    pub(crate) fn spatial_ceiling(&self) -> i32 {
        if !self.allow_opportunistic_start && self.last_grant.valid() {
            self.alloc_cap.min(self.last_grant.spatial)
        } else {
            self.alloc_cap
        }
    }

    pub(crate) fn demand_spatial(&self) -> i32 {
        if self.sub_muted {
            return INVALID_SPATIAL;
        }
        let layer = self.max_spatial.max(self.current);
        match self.reference_spatial {
            Some(reference) if self.reference_ssrcs[reference].is_none() => layer.max(reference as i32),
            _ => layer,
        }
    }

    pub(crate) fn observe_reference_layer(&mut self, spatial: i32) {
        if self.is_video() && (0..=MAX_SPATIAL).contains(&spatial) {
            self.reference_spatial.get_or_insert(spatial as usize);
        }
    }

    pub(crate) fn record_reference_source(&mut self, spatial: i32, ssrc: u32) {
        if let Some(source) = self.reference_ssrcs.get_mut(spatial as usize) {
            *source = Some(ssrc);
            if let Some(reports) = &mut self.resumed_reports {
                reports[spatial as usize] = None;
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn observe_reference_report(&mut self, spatial: i32) {
        self.record_reference_source(spatial, 1);
    }

    pub(crate) fn restart_receiver(&mut self) {
        self.stop_forwarding();
        self.target = INVALID_SPATIAL;
        self.reference_spatial = None;
        self.reference_offset = None;
        self.reference_ssrcs = [None; 3];
        self.resumed_reports = None;
        self.last_pt = None;
        self.one_dd.restart_receiver();
    }

    #[cfg(test)]
    pub(crate) fn reference_state(&self) -> (Option<usize>, [bool; 3]) {
        (self.reference_spatial, self.reference_ssrcs.map(|ssrc| ssrc.is_some()))
    }

    #[cfg(test)]
    fn refresh_target(&mut self, available: [bool; 3], configured: [bool; 3]) -> bool {
        self.refresh_source_target(available, configured, false)
    }

    pub(crate) fn refresh_up_target(
        &mut self,
        available: [bool; 3],
        configured: [bool; 3],
        up: &UpTrack,
    ) -> bool {
        if self.current < 0 && self.allow_opportunistic_start && !self.allocation_deficient
            && up.is_simulcast()
            && let Some(seen) = up.highest_published_rid()
        {
            return self.acquire_simulcast(available, configured, seen);
        }
        self.refresh_source_target(available, configured, up.svc)
    }

    // AllocateOptimal can latch onto any published layer on initial lock.
    // CheckSync still requests an active RID, or the highest seen within
    // the preference when the feed is dry.
    fn acquire_simulcast(
        &mut self,
        available: [bool; 3],
        configured: [bool; 3],
        seen: usize,
    ) -> bool {
        let highest = available.iter().rposition(|&active| active).unwrap_or(0).max(seen);
        let published = std::array::from_fn(|i| configured[i] && i <= highest);
        let changed = self.refresh_source_target(available, published, false);
        let ceiling = self.spatial_ceiling();
        self.start_layers = std::array::from_fn(|i| published[i] && i as i32 <= ceiling);
        changed
    }

    /// SVC selectors cannot overshoot. Once locked, treat a missing
    /// in-range layer as a dry feed even if a higher layer is active.
    pub(crate) fn refresh_source_target(
        &mut self,
        available: [bool; 3],
        configured: [bool; 3],
        svc: bool,
    ) -> bool {
        let max = self.effective_max();
        // Simulcast may overshoot a preference, but never a committed
        // bandwidth grant. Filter before both active and dry-feed fallback.
        let ceiling = self.spatial_ceiling();
        let configured = std::array::from_fn(|i| configured[i] && i as i32 <= ceiling);
        if self.current < 0 {
            self.start_layers = std::array::from_fn(|i| available[i] && configured[i]);
        }
        let t = if self.is_video() {
            // A cooperative no-op keeps the committed selector target, even
            // before lock. A tracker gap must not cancel its keyframe retry
            // or switch RTX policy before a new allocation is committed.
            let grant = self.last_grant.spatial;
            if self.allocation_deficient
                && self.last_grant.valid()
                && (grant == self.target || grant == self.current)
                && grant <= max
                && configured.get(grant as usize) == Some(&true)
            {
                grant
            } else if max >= 0
                && (0..=self.alloc_cap.min(MAX_SPATIAL)).contains(&self.current)
                && configured[self.current as usize]
                && !(0..3).any(|i| configured[i] && available[i] && (!svc || i as i32 <= max))
            {
                // AllocateOptimal also retains a dry receiver, even on overshoot.
                self.current
            } else if svc {
                // VP9 and dependency-descriptor selectors forbid overshoot.
                // If only enhancement layers are active, request an in-range
                // configured layer instead of adopting a higher stream.
                let eligible = std::array::from_fn(|i| configured[i] && i as i32 <= max);
                select_target(max, available, eligible)
            } else {
                select_target(max, available, configured)
            }
        } else if max < 0 {
            INVALID_SPATIAL
        } else {
            0
        };
        self.overshoot_locked = self.overshoot_locked
            && !svc
            && t == self.target
            && self.current > self.max_spatial
            && self.current <= self.alloc_cap
            && t > self.current
            && available[self.current as usize]
            && configured[self.current as usize];
        if t == self.target {
            return false;
        }
        self.target = t;
        if t < 0 {
            self.stop_forwarding();
        } else if !self.needs_layer_lock_check() {
            self.next_pli_at = None;
        }
        true
    }

    fn simulcast_switch(&self, layer: i32, key: bool) -> Option<i32> {
        if key
            && self.current < 0
            && self.target >= 0
            && layer > self.target
            && self.allow_opportunistic_start
            && !self.allocation_deficient
            && layer <= self.alloc_cap
            && self.start_layers.get(layer as usize) == Some(&true)
        {
            return Some(layer);
        }
        // Go Simulcast.Select checks overshoot even when current == target.
        // A returning RID's keyframe can precede its stream tracker activation.
        if key
            && self.target >= 0
            && self.current > self.max_spatial
            && (0..=self.max_spatial).contains(&layer)
        {
            return Some(layer);
        }
        if self.overshoot_locked {
            return None;
        }
        // Go Simulcast.Select keeps climbing toward GetTarget after a
        // lower keyframe locks GetRequestSpatial. The PLI can still point
        // at the only active RID until the next allocation.
        let grant = self.last_grant.spatial;
        if self.current >= 0
            && self.target >= 0
            && grant > self.target
            && grant <= self.alloc_cap
            && self.allow_opportunistic_start
            && !self.allocation_deficient
            && self.start_layers.get(grant as usize) == Some(&true)
        {
            return switch_on_keyframe(self.current, grant, layer, key)
                .filter(|&next| self.start_layers.get(next as usize) == Some(&true));
        }
        switch_on_keyframe(self.current, self.target, layer, key)
    }

    /// Simulcast.Select initializes the new RID from its keyframe before
    /// SelectTemporal runs. The separate overshoot correction changes only
    /// spatial when the returning RID lies below the requested transition.
    pub(crate) fn seed_simulcast_temporal(&mut self, from: i32, to: i32, tid: u8) {
        let correcting = from > self.max_spatial && to <= self.max_spatial && to < self.target;
        if from != to && !correcting {
            self.one_dd.temporal = tid;
        }
    }

    fn commit_simulcast_layer(&mut self, layer: i32) {
        // Simulcast.Select locks the selector at the subscription ceiling,
        // but Base.CheckSync still uses the allocator's requested RID. Only
        // the next allocation may change that request or retire its PLI.
        // Go BandwidthRequested prices the selector target, not the original
        // opportunistic grant. Keep the last committed price for dry windows.
        // A media probe can also overshoot. On a switch back, lower its
        // retained target without allowing a packet to raise a budgeted cap.
        if self.last_grant.valid()
            && layer >= self.max_spatial
            && (self.allow_opportunistic_start
                || (self.current != layer && layer < self.last_grant.spatial))
        {
            self.last_grant.spatial = layer;
        }
        self.overshoot_locked = layer >= self.max_spatial && self.target != layer;
        self.current = layer;
        if self.current == self.target {
            self.next_pli_at = None;
        }
    }

    pub(crate) fn commit_one_dd_selection(&mut self, spatial: i32, cap: u8, now: Instant) {
        self.commit_simulcast_layer(spatial);
        self.update_dd_lock_timer(now);
        // When DD is retired, the unfiltered selector commits the target
        // immediately. A live descriptor can still defer a downgrade.
        self.svc_temporal = self.one_dd.current_temporal().unwrap_or(cap);
        self.svc_temporal_target = cap;
    }

    pub(crate) fn one_dd_spatial(&self, layer: i32, key: bool, _now: Instant) -> Option<i32> {
        if self.target < 0 {
            return None;
        }
        let current = self.simulcast_switch(layer, key).unwrap_or(self.current);
        (layer == current).then_some(layer)
    }

    // Go processSourceSwitch rejects out-of-order starts, including after
    // receiver restart. Startup padding has a clock but no media reference.
    // A pause retains that reference so late repairs remain eligible.
    pub(crate) fn accepts_packet_order(&self, out_of_order: bool) -> bool {
        !out_of_order || self.reference_offset.is_some()
    }

    /// A paused receiver can return on the same SSRC or a different RID.
    /// A stale reference must fall back to elapsed time, never reject the resume.
    pub(crate) fn resume_packet_clock(
        &mut self,
        input: MediaTime,
        mapped: Option<u32>,
        arrival: Instant,
    ) {
        let offset = self
            .last_out
            .and_then(|last| self.resume_offset(input, mapped, last, arrival));
        if let Some(offset) = offset {
            self.commit_switch_clock(offset);
        } else {
            self.resync = true;
        }
    }

    // Validate before mutating the VP9 or DD selector. Go rolls back the
    // layer change on a stale clock. No sender sequence is reserved until
    // the selector admits this packet.
    pub(crate) fn plan_svc_source(
        &self,
        ssrc: u32,
        time: MediaTime,
        mapped: Option<u32>,
        arrival: Instant,
    ) -> Option<SvcSource> {
        if self.av1_packet_sequences.needs_fallback_start(true, self.current >= 0) {
            let offset = self.last_out.and_then(|last| self.resume_offset(time, mapped, last, arrival));
            return Some(SvcSource::Resume { ssrc, offset });
        }
        if self.av1_packet_sequences.source_ssrc == Some(ssrc) {
            return Some(SvcSource::Current);
        }
        let offset = match self.last_out {
            Some(last) if self.startup_origin.is_none() => Some(self.switch_offset(time, mapped, last)?),
            _ => None,
        };
        Some(SvcSource::Switch { ssrc, offset })
    }

    pub(crate) fn commit_svc_source(
        &mut self,
        source: SvcSource,
        sequence: u64,
        next: impl FnOnce() -> u64,
    ) {
        let ssrc = match source {
            SvcSource::Current => return,
            SvcSource::Resume { ssrc, offset } => {
                if let Some(offset) = offset {
                    self.commit_switch_clock(offset);
                } else {
                    self.resync = true;
                }
                ssrc
            }
            SvcSource::Switch { ssrc, offset } => {
                if let Some(offset) = offset {
                    self.commit_switch_clock(offset);
                }
                ssrc
            }
        };
        self.av1_packet_sequences.reset(sequence, next());
        self.av1_packet_sequences.source_ssrc = Some(ssrc);
    }

    pub(crate) fn rebase_one_dd_clock(&mut self, input: MediaTime, mapped: Option<u32>) -> bool {
        // The synthetic clock has no upstream sender report to map yet.
        if self.startup_origin.is_some() {
            return true;
        }
        let Some(last) = self.last_out else {
            return true;
        };
        let Some(offset) = self.switch_offset(input, mapped, last) else {
            return false;
        };
        self.commit_switch_clock(offset);
        true
    }

    pub(crate) fn commit_switch_clock(&mut self, offset: i64) {
        self.ts_offset = offset;
        self.resync = false;
    }

    // The upstream cache can outlive a subscription or receiver restart.
    // Go maps across layers only after this forwarder received both SRs.
    fn layer_report(
        &self,
        sources: &crate::one_dd_forward::Sources,
        layer: i32,
    ) -> Option<SenderInfo> {
        let ssrc = (*self.reference_ssrcs.get(layer as usize)?)?;
        // A frame can expose a replacement SSRC before its RTCP event.
        // Never fall back to the previous report across a known mismatch.
        sources.get_report(layer)
            .or_else(|| {
                let cached = self.resumed_reports.as_ref()?[layer as usize]?;
                if sources.source_ssrc(layer as usize).is_some_and(|id| id != *cached.ssrc) {
                    return None;
                }
                Some(cached)
            })
            .filter(|sr| *sr.ssrc == ssrc)
    }

    pub(crate) fn map_layer_timestamp(
        &self,
        sources: &crate::one_dd_forward::Sources,
        input: u32,
        reference: i32,
        target: i32,
    ) -> Option<u32> {
        if reference == target {
            return Some(input);
        }
        Some(crate::one_dd_forward::reference_timestamp(
            input,
            self.layer_report(sources, reference)?,
            self.layer_report(sources, target)?,
        ))
    }

    /// Validate the clock before frame selection mutates the active RID and picture IDs.
    /// Preserve the sender clock on resume unless it stalled across the pause.
    pub(crate) fn simulcast_switch_clock(
        &self,
        up: &UpTrack,
        spatial: i32,
        input: MediaTime,
        arrival: Instant,
    ) -> Result<Option<i64>, ()> {
        let (Some(reference), Some(last)) = (self.reference_spatial, self.last_out) else {
            return Ok(None);
        };
        if self.simulcast_switch(spatial, true).is_none() {
            return Ok(None);
        }
        let mapped = if up.one_dd_incomplete_sr() {
            None
        } else {
            let timestamp = self
                .map_layer_timestamp(&up.one_dd, input.numer() as u32, reference as i32, spatial)
                .ok_or(())?;
            Some(timestamp)
        };
        if self.current < 0 {
            return Ok(self.resume_offset(input, mapped, last, arrival));
        }
        self.switch_offset(input, mapped, last).map(Some).ok_or(())
    }

    // Go processSourceSwitch applies the startup offset before restoring
    // timestamp cycles. Never borrow a cycle before the first wrap, and
    // keep an exact half-cycle tie in the current cycle.
    fn reference_delta(last: u64, mapped: Option<u32>, offset: u32) -> i64 {
        let Some(ts) = mapped else {
            // With incomplete sender reports the reference is the last output.
            return 0;
        };
        const CYCLE: i64 = 1 << 32;
        let delta = i64::from(ts.wrapping_add(offset)) - i64::from(last as u32);
        if delta < -CYCLE / 2 {
            delta + CYCLE
        } else if delta > CYCLE / 2 && last >= CYCLE as u64 {
            delta - CYCLE
        } else {
            delta
        }
    }

    fn resume_offset(
        &self,
        input: MediaTime,
        mapped: Option<u32>,
        last: OutClock,
        arrival: Instant,
    ) -> Option<i64> {
        let offset = self.reference_offset?;
        if input.frequency() != last.freq {
            return None;
        }
        let rate = i64::from(last.freq.get());
        let expected = self.expected_timestamp(last, arrival).wrapping_sub(last.numer) as i64;
        let delta = Self::reference_delta(last.numer, mapped, offset);
        // Go processSourceSwitch allows 200 ms after publisher mute, otherwise 2 s.
        let tolerance = if self.resume_after_pub_mute {
            rate / 5
        } else {
            rate * 2
        };
        if expected.wrapping_sub(delta) > tolerance {
            return None;
        }
        let next = last.numer.wrapping_add_signed(delta.max(1));
        Some(next.wrapping_sub(input.numer()) as i64)
    }

    fn switch_offset(&self, input: MediaTime, mapped: Option<u32>, last: OutClock) -> Option<i64> {
        let delta = Self::reference_delta(last.numer, mapped, self.reference_offset.unwrap_or(0));
        if delta < -(i64::from(last.freq.get()) / 20) {
            return None;
        }
        let next = last.numer.wrapping_add_signed(delta.max(1));
        Some(next.wrapping_sub(input.numer()) as i64)
    }

    /// Commit only after a real original AV1 packet entered the native sender.
    pub(crate) fn commit_av1_packet_selection(
        &mut self,
        spatial: i32,
        temporal: u8,
        target_temporal: u8,
    ) {
        self.current = spatial;
        self.svc_temporal = temporal;
        self.svc_temporal_target = target_temporal;
    }

    /// Like Go Null.Select, track the granted layer without filtering payloads.
    pub(crate) fn commit_unfiltered_temporal(&mut self, target: u8) {
        self.svc_temporal = target;
        self.svc_temporal_target = target;
    }

    /// Current temporal admission after the last forwarding decision.
    pub(crate) fn forwarded_temporal_cap(&self) -> u8 {
        self.svc_temporal
    }

    /// Go tracks client-visible state separately from the forwarding lock.
    /// Mute silently sets inactive, while feed loss leaves this state alone.
    pub(crate) fn notify_stream_state(&mut self, state: StreamState, events: &mut Vec<MediaEvent>) {
        if self.stream_state.replace(state) == Some(state) {
            return;
        }
        events.push(MediaEvent::StreamState {
            subscriber: self.spec.subscriber.clone(),
            publisher: self.spec.publisher.clone(),
            track_sid: self.spec.track_sid.clone(),
            state,
        });
    }

    /// Go GetSnTsForPadding checks the selector, not just the grant.
    /// A mute or allocation pause can precede the next selector refresh.
    pub(crate) fn primary_padding_paused(&self) -> bool {
        self.target < 0 || self.publisher_clock_paused()
    }

    pub(crate) fn publisher_clock_paused(&self) -> bool {
        self.pub_muted || self.bw_paused || self.alloc_cap < 0
    }

    pub(crate) fn pause_video(&mut self, deficient: bool, events: &mut Vec<MediaEvent>) {
        if self.target >= 0 || self.current >= 0 {
            self.stop_forwarding();
        }
        self.target = INVALID_SPATIAL;
        self.alloc_cap = INVALID_SPATIAL;
        self.bw_paused = deficient;
        self.scorer.set_paused(deficient);
        if deficient {
            self.notify_stream_state(StreamState::Paused, events);
        }
    }

    /// A replacement MID or transport binds a new RTP sender.
    pub(crate) fn reset_detached_sender(&mut self) {
        self.mid = None;
        self.negotiated = false;
        self.bound_emitted = false;
        self.allocator_unmanaged = None;
        self.reset_report_source(None);
        self.last_pt = None;
        self.reset_sender_clock();
        self.startup_next = None;
        self.startup_left = None;
        self.silence_next = None;
        self.silence_left = 0;
        self.stop_forwarding();
    }

    /// Stop forwarding (mute/pause/disable); the next frame needs a resync.
    pub(crate) fn stop_forwarding(&mut self) {
        self.one_dd.resync();
        self.av1_packet_sequences.pause();
        self.vp8_rebased = false;
        self.start_layers = [false; 3];
        self.overshoot_locked = false;
        self.current = INVALID_SPATIAL;
        self.next_pli_at = None;
        self.resync = true;
        self.seq_source = None;
        self.pending_seq_gap = 0;
    }

    /// Fixed Go `RTPMunger.UpdateAndGetSnTs` maps an in-order packet to
    /// `SN - snOffset`: sequence numbers never received upstream stay a gap
    /// downstream, while packets the SFU drops itself (`PacketDropped`, layer
    /// filtering, padding) shift the offset instead. A (re)start or a switch to
    /// another source stream (`SetLastSnTs`/`UpdateSnTsOffsets`) continues
    /// without a gap. Frames of the current source update the position whether
    /// or not they are forwarded; only upstream sequence numbers between frames
    /// that never reached the depacketizer accumulate as a gap.
    ///
    /// A source is one upstream RTP stream: the rid and the payload type (a
    /// backup codec is a separate SSRC with its own sequence space). Returns
    /// whether the frame continued the tracked source.
    pub(crate) fn observe_source_seq(
        &mut self,
        rid: Option<str0m::media::Rid>,
        pt: Pt,
        start: u64,
        end: u64,
        forwarded: bool,
        resumed: bool,
    ) -> bool {
        let key = (rid, pt);
        match self.seq_source {
            Some((source, last)) if source == key && !resumed => {
                if end <= last {
                    return false; // duplicate or older than the current position
                }
                let gap = start.saturating_sub(last + 1);
                // A jump of half the sequence space is a source restart, not loss.
                if gap < 1 << 15 {
                    self.pending_seq_gap += gap;
                }
                self.seq_source = Some((key, end));
                true
            }
            // Go updates the RTP munger before temporal filtering. A
            // rejected first picture on the new SSRC still establishes
            // its sequence space, without consuming an outgoing slot.
            _ if forwarded || (self.seq_source.is_none() && self.vp8_rebased) => {
                self.seq_source = Some((key, end));
                self.pending_seq_gap = 0;
                false
            }
            _ => false,
        }
    }

    pub(crate) fn vp8_source_gap(&self, rid: Option<str0m::media::Rid>, pt: Pt, start: u64) -> bool {
        self.seq_source.is_some_and(|(source, last)| {
            source == (rid, pt) && (2..=32768).contains(&start.saturating_sub(last))
        })
    }

    fn descriptor_temporal(&self, up: &UpTrack) -> Option<u8> {
        self.one_dd.current_temporal().filter(|_| {
            !up.mime.eq_ignore_ascii_case("video/vp8") || up.one_dd.engaged(self.current as usize)
        })
    }

    fn current_temporal(&self, up: &UpTrack) -> Option<u8> {
        if let Some(temporal) = self.descriptor_temporal(up) {
            return Some(temporal);
        }
        if up.mime.eq_ignore_ascii_case("video/vp8") {
            Some(self.one_dd.temporal)
        } else if up.svc
            || up.mime.eq_ignore_ascii_case("video/av1")
            || up.mime.eq_ignore_ascii_case("video/vp9")
            || up.mime.eq_ignore_ascii_case("video/h265")
        {
            Some(self.svc_temporal)
        } else {
            None
        }
    }

    pub(crate) fn current_layer(&self, up: &UpTrack) -> crate::allocator::LayerGrant {
        if self.current < 0 {
            return crate::allocator::LayerGrant::PAUSED;
        }
        crate::allocator::LayerGrant {
            spatial: self.current,
            temporal: i32::from(self.current_temporal(up).unwrap_or(0)),
        }
    }

    pub(crate) fn grant_locked(&self, grant: crate::allocator::LayerGrant, up: &UpTrack) -> bool {
        if self.current != grant.spatial {
            return false;
        }
        // SVC and AV1 selectors commit the actual temporal layer with
        // the spatial lock, before the first bitrate sample. Only VP8 can
        // have a placeholder T0 until its first picture or DD selection.
        let current = if up.max_seen_temporal.is_none()
            && up.mime.eq_ignore_ascii_case("video/vp8")
            && self.vp8_previous_picture.is_none()
        {
            self.descriptor_temporal(up)
        } else {
            self.current_temporal(up)
        };
        let Some(current) = current else { return true };
        // GetNextHigherTransition waits for the selector to reach the
        // target. The receiver's last temporal sample can lag a switch.
        i32::from(current) == grant.temporal
    }

    /// Go FlagPauseOnDowngrade holds the old layer only for a bandwidth
    /// shortfall. A subscriber preference change can keep sending until lock.
    pub(crate) fn hold_for_downgrade(&self, selected: i32) -> bool {
        self.allocation_deficient && self.target < selected
    }

    /// Go Forwarder.FilterRTX suppresses all repairs during a deficient
    /// downgrade, then excludes old higher encodings until bandwidth recovers.
    pub(crate) fn rtx_max_spatial(&self) -> Option<i32> {
        self.allocation_deficient.then_some(if self.hold_for_downgrade(self.current) {
            INVALID_SPATIAL
        } else {
            self.current
        })
    }

    pub(crate) fn reset_report_source(&mut self, source: Option<u64>) {
        if self.rr_source_id != source {
            self.egress_packets = 0;
            self.feedback = Default::default();
        }
        self.rr_source_id = source;
        self.rr_report_sequence = 0;
        self.rr_rtt = None;
    }

    pub(crate) fn observe_report_rtt(&mut self, sequence: u64, millis: u32) -> bool {
        if sequence <= self.rr_report_sequence {
            return false;
        }
        self.rr_report_sequence = sequence;
        self.rr_rtt = Some(Duration::from_millis(u64::from(millis)));
        // Go stores zero in RTPStatsSender but skips the participant callback.
        millis != 0
    }

    /// Go DownTrack.keyFrameRequester uses its own sender's RTCP reports.
    /// ICE and TWCC estimates belong to the shared transport.
    pub(crate) fn arm_layer_lock(&mut self, now: Instant) {
        self.next_pli_at = Some(now + pli_interval(self.rr_rtt));
    }

    // Go DownTrack.WriteRTP wakes the requester after a forwarded switch.
    // Restart its timer even if the receiver throttles the resulting PLI.
    pub(crate) fn on_forwarded_switch(&mut self, now: Instant, requests: &mut [bool; 3]) {
        self.next_pli_at = None;
        if self.take_layer_pli(now) {
            requests[self.target.clamp(0, MAX_SPATIAL) as usize] = true;
        } else {
            self.update_dd_lock_timer(now);
        }
    }

    // Packet paths share the requester deadline. Rejected packets must
    // neither flood the receiver with PLIs nor postpone the next retry.
    pub(crate) fn take_layer_pli(&mut self, now: Instant) -> bool {
        if self.next_pli_at.is_some_and(|at| at > now) || !self.wants_keyframe() {
            return false;
        }
        self.arm_layer_lock(now);
        true
    }

    // Go Forwarder.NeedsPeriodicSyncCheck keeps the DD timer running even
    // when locked. A broken decode chain can lose sync without a target change.
    pub(crate) fn needs_layer_lock_check(&self) -> bool {
        self.is_video()
            && self.target >= 0
            && (self.current != self.target
                || (!self.dd_fallback.disabled
                    && self.av1_packet_selector.layer_locked(self.target).is_some()))
    }

    pub(crate) fn update_dd_lock_timer(&mut self, now: Instant) {
        if !self.needs_layer_lock_check() {
            self.next_pli_at = None;
        } else if self.next_pli_at.is_none() {
            self.arm_layer_lock(now);
        }
    }

    /// Needs a keyframe from the publisher to lock onto the target.
    pub(crate) fn wants_keyframe(&self) -> bool {
        // Fixed Base.CheckSync uses requested spatial only. A temporal-only
        // upgrade waits for codec switching metadata rather than sending PLI.
        if !self.is_video() || self.target < 0 {
            return false;
        }
        if !self.dd_fallback.disabled
            && let Some(locked) = self.av1_packet_selector.layer_locked(self.target)
        {
            return self.current < 0 || !locked;
        }
        self.current != self.target
    }

    /// VP8 Select operates at packet boundaries in Go. Here the depacketizer
    /// delivers one complete frame, so a downgrade applies after this frame.
    fn select_vp8_temporal(&mut self, tid: u8, sync: bool, keyframe: bool, target: u8) -> bool {
        tid <= self.select_vp8_packet(tid, sync, keyframe, target, true)
    }

    pub(crate) fn select_vp8_packet(
        &mut self,
        tid: u8,
        sync: bool,
        keyframe: bool,
        target: u8,
        marker: bool,
    ) -> u8 {
        let current = self.one_dd.temporal;
        if current > target {
            if marker {
                self.one_dd.temporal = target;
            }
            return current;
        }
        if keyframe && tid <= target {
            self.one_dd.temporal = target;
        } else if current < target && sync && tid == current + 1 {
            self.one_dd.temporal = tid;
        }
        self.one_dd.temporal
    }

    #[cfg(test)]
    pub(crate) fn on_vp8_frame(
        &mut self,
        spatial: i32,
        frame: str0m::format::Vp8CodecExtra,
        ssrc: Option<u32>,
        source_gap: bool,
        target: u8,
        now: Instant,
    ) -> Forward {
        self.on_vp8_frame_with_bounds(spatial, frame, None, None, ssrc, source_gap, target, now)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn on_vp8_frame_with_bounds(
        &mut self,
        spatial: i32,
        frame: str0m::format::Vp8CodecExtra,
        bounds: Option<[u64; 2]>,
        input: Option<Vp8FrameInput>,
        ssrc: Option<u32>,
        source_gap: bool,
        target: u8,
        now: Instant,
    ) -> Forward {
        // Ordinary VP8 has no DD. Go retires DD before spatial filtering,
        // including when this frame belongs to a different RID.
        self.one_dd.disable_descriptor();
        let before = self.current;
        let verdict = self.on_frame(spatial, frame.is_keyframe, now);
        // Go runs translateCodecHeader on the selected RID before applying
        // FlagPauseOnDowngrade. Other RIDs and paused targets never reach it.
        let held = self.target >= 0 && spatial == self.current && self.hold_for_downgrade(spatial);
        if verdict == Forward::Drop && !held {
            return verdict;
        }
        // Only the spatially selected stream can change the active source.
        // A publisher restart may retain both RID and PT but replace its SSRC.
        let switched = match ssrc {
            Some(id) => self
                .vp8_source_ssrc
                .replace(id)
                .is_some_and(|old| old != id),
            None => false,
        };
        if self.vp8_dd.pictures.last.is_some() {
            // Go replaces the DD munger with NewVP8FromOther + SetLast.
            // On the same source its previous filtering offsets are gone.
            // A simultaneous RID or SSRC switch still needs UpdateOffsets.
            self.vp8_frame_wrap = Default::default();
            self.reset_vp8_dd();
            self.vp8_previous_picture = None;
            if !switched && before == self.current {
                self.vp8_ids = Vp8Counters::default();
                self.vp8_restart_pending = false;
            }
        }
        if switched {
            self.resync = true;
            self.seq_source = None;
            self.pending_seq_gap = 0;
        }
        // The RTP clock waits for a forwarded frame. Once the codec
        // switched, loss on that same source already exempts a picture.
        let source_gap = source_gap && (!self.resync || self.vp8_rebased);
        self.seed_simulcast_temporal(before, self.current, frame.layer_index);
        if switched || self.current != before {
            self.vp8_rebased = false;
        }
        if self.current != before || (self.resync && !self.vp8_rebased) {
            // A mapped RTP clock can commit before the descriptor is rewritten.
            // Keep the codec switch pending until we actually translate its IDs.
            self.vp8_restart_pending = true;
            self.vp8_previous_picture = None;
            self.vp8_exempt.clear();
        }
        let selected =
            self.select_vp8_temporal(frame.layer_index, frame.sync, frame.is_keyframe, target);
        // Go unwraps even an implicit zero before checking gap exemptions.
        // The next frame compares against the tail, not the first fragment.
        // Only an explicit ID can consume a filtered picture number.
        let [id, tail] = bounds.unwrap_or([frame.picture_id.unwrap_or_default(); 2]);
        let previous = self.vp8_previous_picture.replace(tail);
        if selected || vp8_gap_exempt(&mut self.vp8_exempt, id, source_gap) {
            if held && let Some(input) = input {
                // The send path will skip this frame. Advance the codec
                // counters once, leaving the RTP clock and drop verdict alone.
                self.vp8_frame_forwarding_wire(input.hint, input.bounds, input.wire);
                self.vp8_rebased = self.resync;
            }
            return verdict;
        }
        // Go calls UpdateOffsets before temporal filtering. RTP resync
        // can stay pending across several drops, but the codec offsets
        // must remain anchored to the first packet of the new source.
        if self.vp8_restart_pending && let Some(input) = input {
            let first = input.bounds.map_or(0xf0, |b| b.0);
            let hint = input.hint;
            let ids = &mut self.vp8_ids;
            if ids.picture.last.is_none() {
                ids.temporal = hint.temporal.is_some() && first & 0x20 != 0;
            }
            ids.picture.start_source(hint.picture_id.filter(|_| first & 0x80 != 0));
            ids.base.start_source(hint.tl0.filter(|_| first & 0x40 != 0).map(u16::from));
            ids.key.start_source(hint.key_index.filter(|_| first & 0x10 != 0).map(u16::from));
            self.vp8_restart_pending = false;
            self.vp8_rebased = true;
        }
        // VP8.UpdateAndGet advances the unwrap state before temporal filtering.
        // A rejected picture can set the width for the next admitted picture.
        if !self.vp8_ids.picture.used && self.vp8_ids.picture.last.is_some()
            && let Some(input) = input
        {
            let (first, last, _) = input.bounds.unwrap_or((0xf0, 0xf0, 0));
            self.vp8_frame_wrap.observe_frame(input.hint.picture_id, first, last, input.wire);
        }
        if frame.picture_id.is_some() && previous != Some(id) {
            self.vp8_ids.picture.offset = self.vp8_ids.picture.offset.wrapping_add(1);
        }
        Forward::Drop
    }

    pub(crate) fn start_vp8_dd(&mut self, ssrc: u32) {
        self.vp8_rebased = false;
        self.vp8_source_ssrc = Some(ssrc);
        if self.vp8_ids.picture.used {
            self.reset_vp8_dd();
        } else {
            // Go UpdateOffsets resets the unwrap state only if SetLast
            // saw PictureID. Loss and filtering caches are source-local.
            self.vp8_dd.source_pending = true;
            self.vp8_dd.missing.clear();
            self.vp8_dd.dropped.clear();
            self.vp8_exempt.clear();
        }
    }

    fn reset_vp8_dd(&mut self) {
        self.vp8_dd = Default::default();
        self.vp8_exempt.clear();
    }

    // DD supplies the temporal decision, but VP8 picture counters still
    // belong to the subscriber and must survive filtering and RID switches.
    pub(crate) fn vp8_dd_payload(
        &mut self,
        payload: &std::sync::Arc<[u8]>,
        header: &str0m::rtp::Vp8Descriptor,
        descriptor_tid: Option<u8>,
        admitted: bool,
        gap: bool,
        late: bool,
    ) -> Option<std::sync::Arc<[u8]>> {
        // PictureID is optional independently of TL0PICIDX and KEYIDX.
        // Go tracks the absent ID as zero but never writes it into the payload.
        let has_picture = header.picture_id().is_some();
        let raw = u64::from(header.picture_id().unwrap_or_default());
        let history = &mut self.vp8_dd;
        let wide = has_picture && payload[2] & 0x80 != 0;
        let restart = history.source_pending || history.pictures.last.is_none();
        let last = history.pictures.last.unwrap_or(raw);
        let id = history.pictures.extend(raw);
        let picture_changed = history.pictures.last != Some(id);
        let ids = &mut self.vp8_ids;
        let temporal = payload[0] & 0x80 != 0 && payload[1] & 0x20 != 0;
        // Go SetLast fixes the blank-frame descriptor on the first source.
        // UpdateOffsets rebases counters without renegotiating the T flag.
        if ids.picture.last.is_none() && !late {
            ids.temporal = temporal;
        }
        let picture = if late {
            let &(_, offset) = history.missing.iter().rev().find(|(n, _)| *n == id)?;
            (id as u16).wrapping_sub(offset) & 0x7fff
        } else {
            // Go applies SetLast/UpdateOffsets before temporal filtering.
            // Even a discarded first picture establishes all source offsets.
            if restart {
                ids.picture.start_source(header.picture_id());
                ids.base.start_source(header.tl0_pic_idx().map(u16::from));
                ids.key.start_source(header.key_idx().map(u16::from));
            }
            history.source_pending = false;
            history.pictures.last = Some(id);
            history.pictures.wide = wide;
            if gap && !restart {
                for n in last.max(id.saturating_sub(49))..=id {
                    if history.dropped.contains(&n) {
                        continue;
                    }
                    // Go's ordered map replaces an existing offset in place.
                    // A second gap may overlap the first after padding.
                    if let Some((_, offset)) =
                        history.missing.iter_mut().find(|(cached, _)| *cached == n)
                    {
                        *offset = ids.picture.offset;
                    } else {
                        history.missing.push_back((n, ids.picture.offset));
                    }
                }
                // Trim after the whole gap. An overlapping ID near the front
                // must keep its insertion order even if a new ID precedes it.
                while history.missing.len() > 50 {
                    history.missing.pop_front();
                }
            }
            if !admitted && !vp8_gap_exempt(&mut self.vp8_exempt, id, gap && !restart) {
                if has_picture && picture_changed {
                    if !history.dropped.contains(&id) {
                        if history.dropped.len() == 20 {
                            history.dropped.pop_front();
                        }
                        history.dropped.push_back(id);
                    }
                    ids.picture.offset = ids.picture.offset.wrapping_add(1);
                }
                return None;
            }
            // An omitted PictureID is zero in the current wrap epoch.
            // Keep that extended value for the next source or blank frame,
            // while the original I bit still controls wire presence.
            ids.picture.translate(Some(id as u16), 0x7fff, false)
        };
        let translate = |counter: &mut Vp8Counter, value: Option<u8>, mask: u8| {
            if late {
                value.unwrap_or_default().wrapping_sub(counter.offset as u8) & mask
            } else {
                counter.translate(value.map(u16::from), mask.into(), false) as u8
            }
        };
        let base = translate(&mut ids.base, header.tl0_pic_idx(), 0xff);
        let key = translate(&mut ids.key, header.key_idx(), 0x1f);
        // VP8.MarshalTo rebuilds X and the extension octet from I/L/T/K.
        // Keep the input offset at two even when the empty extension vanishes.
        if payload[0] & 0x80 == 0
            || (payload[1] == 0x20
                && payload[2] & 0x1f == 0
                && descriptor_tid.is_none_or(|tid| tid == payload[2] >> 6))
        {
            return Some(payload.clone());
        }
        let mut output = Vec::with_capacity(payload.len() + 1);
        let fields = payload[1] & 0xf0;
        if fields == 0 {
            output.push(payload[0] & !0x80);
        } else {
            output.extend_from_slice(&[payload[0], fields]);
        }
        let mut pos = 2;
        if has_picture {
            if picture > 127 {
                output.extend_from_slice(&(picture | 0x8000).to_be_bytes());
            } else {
                output.push(picture as u8);
            }
            pos += 1 + usize::from(wide);
        }
        if header.tl0_pic_idx().is_some() {
            output.push(base);
            pos += 1;
        }
        if temporal || header.key_idx().is_some() {
            // BufferBase copies the DD temporal ID into the VP8 header.
            // Preserve the publisher's Y bit and never synthesize a T field.
            let layer = if temporal {
                let tid = descriptor_tid.unwrap_or(payload[pos] >> 6);
                (tid << 6) | (payload[pos] & 0x20)
            } else {
                0
            };
            output.push(layer | header.key_idx().map_or(0, |_| key));
            pos += 1;
        }
        output.extend_from_slice(&payload[pos..]);
        Some(output.into())
    }

    #[cfg(test)]
    fn vp8_forwarding(
        &mut self,
        hint: str0m::media::Vp8Forwarding,
    ) -> str0m::media::Vp8Forwarding {
        self.vp8_frame_forwarding(hint, None)
    }

    #[cfg(test)]
    fn vp8_frame_forwarding(
        &mut self,
        hint: str0m::media::Vp8Forwarding,
        bounds: Option<(u8, u8, u16)>,
    ) -> str0m::media::Vp8Forwarding {
        self.vp8_frame_forwarding_wire(hint, bounds, None)
    }

    pub(crate) fn vp8_frame_forwarding_wire(
        &mut self,
        mut hint: str0m::media::Vp8Forwarding,
        bounds: Option<(u8, u8, u16)>,
        wire: Option<str0m::media::Vp8WirePicture>,
    ) -> str0m::media::Vp8Forwarding {
        let rebased = std::mem::take(&mut self.vp8_rebased);
        let restart = std::mem::take(&mut self.vp8_restart_pending) || (self.resync && !rebased);
        let ids = &mut self.vp8_ids;
        let (first, last, implicit) = bounds.unwrap_or((0xf0, 0xf0, 0));
        if ids.picture.last.is_none() {
            ids.temporal = hint.temporal.is_some() && first & 0x20 != 0;
        }
        if !ids.picture.used
            && (ids.picture.last.is_some() || first & 0x80 == 0 || hint.picture_id.is_none())
        {
            hint.picture_id = self.vp8_frame_wrap.observe_frame(hint.picture_id, first, last, wire);
        }
        // The merged hint includes counters supplied only by continuations.
        // SetLast/UpdateOffsets see the first packet, while the next source
        // switch uses the translated values of the final packet.
        let translate = |counter: &mut Vp8Counter, value: Option<u16>, mask, field: u8| {
            if first & last & field != 0 {
                return counter.translate(value, mask, restart);
            }
            // A completely unnumbered frame advances the munger with
            // extended zero. Keep the I bit absent in the outgoing hint.
            if field == 0x80 && value.is_none() {
                if restart || counter.last.is_none() {
                    counter.start_source(counter.used.then_some(implicit));
                }
                return counter.translate(Some(implicit), mask, false);
            }
            if restart || counter.last.is_none() {
                counter.start_source(value.filter(|_| first & field != 0));
            }
            let output = counter.translate(value, mask, false);
            if last & field == 0 && value.is_some() {
                counter.translate((field == 0x80).then_some(implicit), mask, false);
            }
            output
        };
        let picture = translate(&mut ids.picture, hint.picture_id, 0x7fff, 0x80);
        let base = translate(&mut ids.base, hint.tl0.map(u16::from), 0xff, 0x40);
        let key = translate(&mut ids.key, hint.key_index.map(u16::from), 0x1f, 0x10);
        hint.picture_id = hint.picture_id.map(|_| picture);
        hint.tl0 = hint.tl0.map(|_| base as u8);
        hint.key_index = hint.key_index.map(|_| key as u8);
        hint
    }

    /// Decide for one incoming frame of `layer`.
    pub(crate) fn on_frame(&mut self, layer: i32, keyframe: bool, _now: Instant) -> Forward {
        if self.target < 0 {
            return Forward::Drop;
        }
        if !self.is_video() {
            let resumed = self.current < 0;
            if resumed {
                self.current = 0;
                self.resync = true;
            }
            return Forward::Send { resumed: false };
        }
        let mut resumed = false;
        if let Some(new) = self.simulcast_switch(layer, keyframe) {
            resumed = self.current < 0;
            self.commit_simulcast_layer(new);
            self.resync = true;
        }
        if layer != self.current || self.hold_for_downgrade(self.current) {
            return Forward::Drop;
        }
        Forward::Send { resumed }
    }

    /// VP9 SVC carries all spatial dependencies in one frame. Keep the old
    /// target until a keyframe, then select the dependency-complete prefix.
    pub(crate) fn on_svc_frame(
        &mut self,
        highest: i32,
        temporal: u8,
        keyframe: bool,
        max_temporal: u8,
    ) -> Forward {
        self.svc_temporal_target = max_temporal.min(3);
        if self.target < 0 {
            return Forward::Drop;
        }
        let resumed = self.current < 0;
        if keyframe {
            self.current = self.target.min(highest);
            self.svc_temporal = self.svc_temporal_target;
            if resumed {
                self.resync = true;
            }
            if self.current == self.target {
                self.next_pli_at = None;
            }
        }
        if self.current < 0
            || highest < self.current
            || temporal > self.svc_temporal
            || self.hold_for_downgrade(self.current)
        {
            Forward::Drop
        } else {
            Forward::Send { resumed }
        }
    }

    /// Pinned Go VP9.Select compares VideoLayer spatial-first, then temporal.
    /// Lower spatial components remain admissible above the current temporal
    /// ceiling; only the current spatial layer is restricted by its TID.
    pub(crate) fn vp9_forwarded_spatial_cap(&self, temporal: u8) -> i32 {
        self.current - i32::from(temporal > self.svc_temporal)
    }
    /// Original RTP after DD fallback. Go VP9.Select applies an upgrade
    /// to this packet, but an E-bit downgrade only to subsequent packets.
    /// Return selection and the additional marker for the forwarded layer.
    pub(crate) fn on_vp9_packet(
        &mut self,
        spatial: i32,
        temporal: u8,
        keyframe: bool,
        max_temporal: u8,
        flags: u8,
        switching_up: bool,
    ) -> (bool, bool) {
        // VP9.Select compares the acquisition packet against the previous
        // (invalid) layer. It commits the lock for the next packet without
        // synthesizing a marker or starting the outgoing sequence here.
        let acquiring = self.current < 0;
        let result = self.select_vp9_component(
            spatial, temporal, keyframe, max_temporal, flags, switching_up,
        );
        if acquiring { (false, false) } else { result }
    }

    // A reassembled component represents a whole run of packets. Keep its
    // selection separate from the acquisition decision on individual RTP.
    fn select_vp9_component(
        &mut self,
        spatial: i32,
        temporal: u8,
        keyframe: bool,
        max_temporal: u8,
        flags: u8,
        switching_up: bool,
    ) -> (bool, bool) {
        let predicted = flags & 0x40 != 0;
        let beginning = flags & 0x08 != 0;
        let ending = flags & 0x04 != 0;
        let previous = self.current;
        let previous_tid = self.svc_temporal;
        // Once locked, spatial switching uses the descriptor P/B bits.
        // A higher component beyond the target cannot stand in for a missing one.
        let spatial_switch = if previous < 0 {
            keyframe
        } else {
            beginning && !predicted && spatial <= self.target
        };
        let verdict = self.on_vp9_frame(
            spatial,
            temporal,
            spatial_switch,
            max_temporal,
            switching_up && beginning,
            ending,
        );
        if self.target < 0
            || (previous < 0 && (verdict == Forward::Drop || spatial > self.target))
            || self.hold_for_downgrade(self.current)
        {
            return (false, false);
        }
        let this_spatial = previous.max(self.current);
        let this_temporal = if previous < 0 {
            self.svc_temporal
        } else {
            previous_tid.max(self.svc_temporal)
        };
        let selected = spatial < this_spatial
            || (spatial == this_spatial && temporal <= this_temporal);
        let marker = ending && spatial == this_spatial && (predicted || self.target <= self.current);
        (selected, marker)
    }

    /// Replay the descriptor boundaries in spatial order. The selector's
    /// final state belongs to the next picture, not necessarily this payload.
    /// On a drop, the boundary belongs to the first original packet
    /// occupying the gap slot. On a send, it belongs to the last output.
    pub(crate) fn select_vp9_picture(
        &mut self,
        picture: crate::svc::Vp9Layers,
        key_layers: u8,
        limit: u8,
        flags: [u8; 3],
        switching: [bool; 3],
        first: Option<&str0m::media::Vp9PacketInfo>,
    ) -> (Forward, u8, bool) {
        let resumed = self.current < 0;
        let mut mask = 0;
        let mut complete = false;
        let mut gap_marker = first.is_some_and(|p| p.marker);
        for (index, end) in picture.ends.iter().enumerate() {
            if end.is_none() {
                continue;
            }
            let spatial = index as i32;
            let (selected, marker) = self.select_vp9_component(
                spatial,
                picture.temporal,
                key_layers & (1 << index) != 0,
                limit,
                flags[index],
                switching[index],
            );
            // VP9.Select applies a spatial upgrade before computing M,
            // even when the temporal ceiling rejects this component.
            if marker && first.is_some_and(|p| p.ending && usize::from(p.spatial) == index) {
                gap_marker = true;
            }
            if selected {
                mask |= 1 << index;
                complete = marker || flags[index] & 0x80 != 0;
            }
        }
        let verdict = if mask == 0 {
            complete = gap_marker;
            Forward::Drop
        } else {
            Forward::Send { resumed }
        };
        (verdict, mask, complete)
    }

    /// Select a VP9 SVC picture with the pinned Go dependency rules: temporal
    /// scale-up on `U && B` and scale-down on `E`, then the spatial pair.
    pub(crate) fn on_vp9_frame(
        &mut self,
        highest: i32,
        temporal: u8,
        keyframe: bool,
        max_temporal: u8,
        switch_point: bool,
        ending: bool,
    ) -> Forward {
        self.svc_temporal_target = max_temporal.min(3);
        if self.target < 0 {
            return Forward::Drop;
        }
        let resumed = self.current < 0;
        if resumed {
            if !keyframe || !(0..=MAX_SPATIAL).contains(&highest) {
                return Forward::Drop;
            }
            // VP9.Select locks the actual keyframe layer. A lower target
            // takes effect on a subsequent E bit, not on acquisition.
            self.current = highest;
            self.svc_temporal = temporal.min(3);
            self.resync = true;
        } else {
            // Fixed VP9.Select: temporal down at E, up only on actual U+B;
            // neither waits for an unrelated codec keyframe.
            if self.svc_temporal > self.svc_temporal_target && ending {
                self.svc_temporal = self.svc_temporal_target;
            } else if self.svc_temporal < self.svc_temporal_target
                && temporal > self.svc_temporal
                && temporal <= self.svc_temporal_target
                && switch_point
            {
                self.svc_temporal = temporal;
            }
            // E may end a lower component before the target arrives.
            // Only an upgrade depends on the layer of this packet.
            if self.current > self.target && ending {
                self.current = self.target;
            } else if self.current < self.target && keyframe && highest > self.current {
                self.current = self.target.min(highest);
            }
        }
        if self.current == self.target {
            self.next_pli_at = None;
        }
        if self.current < 0 || self.vp9_forwarded_spatial_cap(temporal) < 0 {
            Forward::Drop
        } else {
            Forward::Send { resumed }
        }
    }

    /// Late source RTP retains its original timestamp without moving the
    /// forward clock anchor used on a later pause/resume or source switch.
    pub(crate) fn out_original_packet_time(
        &mut self,
        input: MediaTime,
        wallclock: Instant,
        late: bool,
    ) -> MediaTime {
        if !late || self.resync {
            return self.out_time(input, wallclock);
        }
        self.translate_sender_time(input)
    }

    fn translate_sender_time(&mut self, input: MediaTime) -> MediaTime {
        // A late packet can precede timestamp zero after a source switch.
        // Go subtracts the offset modulo 2^64 and writes the low 32 bits.
        let shifted = input.numer().wrapping_add_signed(self.ts_offset);
        // RTPStatsSender.Update lowers extStartTS for earlier presentation
        // times, including late repairs, without moving firstTime or last_out.
        if let Some(origin) = self.sender_origin.as_mut()
            && origin.freq == input.frequency()
        {
            origin.numer = origin.numer.min(shifted);
        }
        MediaTime::new(shifted, input.frequency())
    }

    // GetExpectedRTPTimestamp uses elapsed time since the first in-order packet.
    fn expected_timestamp(&self, last: OutClock, at: Instant) -> u64 {
        let base = self
            .startup_origin
            .or(self.sender_origin)
            .filter(|origin| origin.freq == last.freq)
            .unwrap_or(last);
        let gap = at.saturating_duration_since(base.wallclock);
        let ticks = gap.as_nanos() * u128::from(base.freq.get()) / 1_000_000_000;
        base.numer.wrapping_add(ticks as u64)
    }

    // An in-order packet can carry an earlier presentation timestamp. Compare
    // relative to the last packet so a clock just below zero can cross it.
    fn next_timestamp(&self, last: OutClock, at: Instant) -> u64 {
        let expected = self.expected_timestamp(last, at);
        if (expected.wrapping_sub(last.numer) as i64) > 0 {
            expected
        } else {
            last.numer.wrapping_add(1)
        }
    }

    /// Keep resync ahead of the last outgoing packet, including startup padding.
    pub(crate) fn out_time(&mut self, input: MediaTime, wallclock: Instant) -> MediaTime {
        let freq = input.frequency();
        // Audio shares Go's source-switch clock, but has no spatial selector
        // and does not emit a video StreamState resume notification.
        if self.resync && !self.is_video() {
            self.resume_packet_clock(input, Some(input.numer() as u32), wallclock);
        }
        if self.resync {
            self.resync = false;
            self.ts_offset = match self.last_out {
                Some(last) if last.freq == freq => {
                    self.next_timestamp(last, wallclock)
                        .wrapping_sub(input.numer()) as i64
                }
                _ => self.ts_offset,
            };
        }
        let out = self.translate_sender_time(input);
        self.last_out = Some(OutClock {
            numer: out.numer(),
            freq,
            wallclock,
        });
        out
    }

    /// Like Go RTPStats.IsActive, real media ends startup for this sender
    /// even when a later source restart invalidates the payload-type cache.
    pub(crate) fn media_sent(&mut self, input: Pt, output: Pt) {
        self.last_pt = Some((input, output));
        self.sender_pt = Some(output);
        self.media_started();
    }

    fn media_started(&mut self) {
        self.resume_after_pub_mute = false;
        if self.sender_origin.is_none() {
            // RTPStatsSender ignores padding until the first media packet.
            self.sender_origin = self.last_out;
        }
        self.reference_offset.get_or_insert(self.ts_offset as u32);
        self.startup_origin = None;
        if self.startup_next.take().is_some() {
            self.startup_left = Some(0);
        }
    }

    /// Keep the first real media timestamp continuous with the synthetic stream.
    pub(crate) fn startup_time(&mut self, freq: Frequency, now: Instant) -> MediaTime {
        let mut seed = [0; 4];
        rtc_core::util::fill_random(&mut seed);
        let numer = u64::from(0x8000_0000 | (u32::from_ne_bytes(seed) & 0x3fff_ffff));
        self.startup_origin = Some(OutClock {
            numer,
            freq,
            wallclock: now,
        });
        self.last_out = self.startup_origin;
        self.resync = true;
        MediaTime::new(numer, freq)
    }

    pub(crate) fn reset_sender_clock(&mut self) {
        self.last_out = None;
        self.sender_origin = None;
        self.sender_pt = None;
        self.startup_origin = None;
        self.reference_offset = None;
        self.ts_offset = 0;
        self.resync = true;
    }

    pub(crate) fn synth_time(
        &mut self,
        step: Duration,
        wallclock: Instant,
        startup: bool,
    ) -> Option<MediaTime> {
        let last = self.last_out?;
        let ticks = if self.is_video() && !startup {
            u64::from(last.freq.get()) / 30
        } else {
            (step.as_micros() as u64).saturating_mul(last.freq.get() as u64) / 1_000_000
        };
        // GetSnTsForBlankFrames starts at the expected sender timestamp,
        // at least one tick ahead of the last packet. Before real media
        // RTPStats is uninitialized. Video startup uses padding instead.
        let base = if startup && self.is_video() {
            last.numer
        } else if startup {
            last.numer.wrapping_add(1)
        } else {
            self.next_timestamp(last, wallclock)
        };
        let numer = base.wrapping_add(ticks.max(1));
        self.last_out = Some(OutClock {
            numer,
            freq: last.freq,
            wallclock,
        });
        self.resync = true;
        Some(MediaTime::new(numer, last.freq))
    }

    pub(crate) fn vp8_blank_frame(&mut self, new_picture: bool) -> Vec<u8> {
        let ids = &mut self.vp8_ids;
        let mut payload = Vec::with_capacity(6 + crate::blank::VP8.len());
        let flags = (u8::from(ids.picture.used) << 7)
            | (u8::from(ids.base.used) << 6)
            | (u8::from(ids.temporal) << 5)
            | (u8::from(ids.key.used) << 4);
        payload.push(if flags == 0 { 0x10 } else { 0x90 });
        if flags != 0 {
            payload.push(flags);
        }
        let next = |counter: &mut Vp8Counter, mask: u16| {
            let last = counter.last.unwrap_or_default();
            if !new_picture {
                return last;
            }
            let id = (last + 1) & mask;
            counter.last = Some(id);
            counter.offset = counter.offset.wrapping_sub(1);
            id
        };
        if ids.picture.used {
            let id = next(&mut ids.picture, 0x7fff);
            if id > 127 {
                payload.extend_from_slice(&(id | 0x8000).to_be_bytes());
            } else {
                payload.push(id as u8);
            }
        }
        if ids.base.used {
            payload.push(next(&mut ids.base, 0xff) as u8);
        }
        if ids.temporal || ids.key.used {
            let key = if ids.key.used { next(&mut ids.key, 0x1f) as u8 } else { 0 };
            payload.push((flags & 0x20) | key);
        }
        payload.extend_from_slice(crate::blank::VP8);
        payload
    }

    /// CloseWithFlush sends 200 ms at 50 fps for audio or 30 fps for video.
    /// Bound the wait even when the transport stops accepting packets.
    pub(crate) fn begin_decoder_flush(&mut self, now: Instant) -> bool {
        if self.close_deadline.is_some() {
            return true;
        }
        if self.sender_pt.is_none() || self.last_out.is_none() {
            return false;
        }
        self.pending_settings = None;
        self.settings.disabled = true;
        self.sub_muted = true;
        self.stop_forwarding();
        self.startup_next = None;
        self.silence_next = Some(now);
        self.silence_left = if self.is_video() { 6 } else { 10 };
        self.close_deadline = Some(now + Duration::from_secs(1));
        true
    }

    /// Go DownTrack.handleMute restarts or cancels the decoder flush on
    /// either side's mute transition, even when the other side is muted.
    pub(crate) fn update_audio_silence(&mut self, muted: bool, now: Instant) {
        if self.close_deadline.is_some() || self.is_video() {
            return;
        }
        if muted
            && self.last_out.is_some()
            && self.sender_origin.is_some()
        {
            self.silence_left = SILENCE_FRAMES;
            self.silence_next = Some(now);
        } else {
            self.silence_left = 0;
            self.silence_next = None;
        }
    }

    pub(crate) fn set_pub_muted(&mut self, muted: bool, now: Instant) {
        if self.pub_muted == muted {
            return;
        }
        self.pub_muted = muted;
        if !muted {
            self.advance_stream_start(now);
        }
        self.resume_after_pub_mute |= muted;
        if muted {
            self.stream_state = None;
            self.stop_forwarding();
            if !self.is_video() {
                self.target = INVALID_SPATIAL;
            }
        }
        self.update_audio_silence(muted, now);
        self.scorer.set_muted(muted || self.sub_muted, now);
    }

    /// Keep Go's layer-lock requester running even if no more RTP arrives.
    pub(crate) fn layer_lock_deadline(&self) -> Option<Instant> {
        self.next_pli_at
            .filter(|_| self.negotiated && self.effective_max() >= 0 && self.needs_layer_lock_check())
    }

    pub(crate) fn next_deadline(&self) -> Option<Instant> {
        [
            self.settings_deadline(),
            self.silence_next,
            self.close_deadline,
            self.startup_next,
            self.layer_lock_deadline(),
        ]
        .into_iter()
        .flatten()
        .min()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtc_core::model::VideoQuality;
    use rtc_core::ids::{ParticipantSid, TrackSid};

    fn spec(adaptive: bool, settings: TrackSettings) -> DownTrackSpec {
        DownTrackSpec {
            strip_packet_trailer: false,
            subscriber: ParticipantSid::from("PA_sub"),
            publisher: ParticipantSid::from("PA_pub"),
            track_sid: TrackSid::from("TR_x"),
            stream_id: "PA_pub|TR_x".into(),
            settings,
            adaptive_stream: adaptive,
        }
    }

    #[test]
    fn stream_start_uses_last_unmute_and_never_reopens_after_first_payload() {
        let now = Instant::now();
        let mut d = video(now);
        let mut events = Vec::new();
        d.advance_stream_start(now + Duration::from_millis(20));
        d.set_pub_muted(true, now + Duration::from_millis(40));
        d.set_pub_muted(false, now + Duration::from_millis(80));
        d.first_payload(now + Duration::from_millis(100), &mut events);
        d.advance_stream_start(now + Duration::from_millis(110));
        d.first_payload(now + Duration::from_millis(120), &mut events);
        assert!(matches!(events.as_slice(),
            [MediaEvent::SubscriptionStreamStarted { elapsed, .. }]
                if *elapsed == Duration::from_millis(20)));
    }

    fn video(now: Instant) -> DownTrack {
        DownTrack::new(
            spec(false, TrackSettings::default()),
            TrackKind::Video,
            0,
            false,
            "video/VP8",
            now,
        )
    }

    #[test]
    fn receiver_report_rebind_accepts_smaller_new_sequence_span() {
        let start = Instant::now();
        let mut down = video(start);
        down.reset_report_source(Some(1));
        down.egress_packets = 5000;
        down.feedback.observe(5000, Some((start, 5000, 0, 0, 0)), (0, 0, 0, 0));
        down.feedback.update(&mut down.scorer, start);
        down.reset_report_source(Some(2));
        assert_eq!(down.egress_packets, 0);
        let end = start + Duration::from_secs(5);
        down.feedback.observe(100, Some((end, 100, 5, 0, 0)), (0, 0, 0, 0));
        let score = down.feedback.update(&mut down.scorer, end);
        assert!((score - 60.0).abs() < 0.001, "{score}");
    }

    #[test]
    fn vp8_upgrades_need_adjacent_sync_or_keyframe_and_downgrades_finish_the_frame() {
        let mut down = video(Instant::now());
        assert!(!down.select_vp8_temporal(2, true, false, 2));
        assert!(!down.select_vp8_temporal(1, false, false, 2));
        assert!(down.select_vp8_temporal(1, true, false, 2));
        assert!(down.select_vp8_temporal(2, true, false, 2));
        assert!(down.select_vp8_temporal(2, false, false, 0));
        assert!(!down.select_vp8_temporal(1, true, false, 0));
        assert!(down.select_vp8_temporal(0, false, true, 2));
        assert!(down.select_vp8_temporal(2, false, false, 2));
    }

    #[test]
    fn vp8_deficient_downgrade_advances_codec_state_without_sending() {
        let now = Instant::now();
        let mut d = video(now);
        d.target = 1;
        d.current = 1;
        d.resync = false;
        d.one_dd.temporal = 2;
        for id in [10, 11, 14, 15] {
            d.allocation_deficient = matches!(id, 11 | 14);
            let cap = if id == 10 { 2 } else { 0 };
            if id == 11 {
                d.target = 0;
            }
            let frame = str0m::format::Vp8CodecExtra {
                picture_id: Some(id),
                tl0_picture_id: None,
                layer_index: 0,
                sync: false,
                discardable: false,
                is_keyframe: false,
            };
            let hint = str0m::media::Vp8Forwarding {
                picture_id: Some(id as u16),
                temporal: Some((0, false)),
                ..Default::default()
            };
            let input = Vp8FrameInput { hint, bounds: None, wire: None };
            let verdict = d.on_vp8_frame_with_bounds(
                1, frame, None, Some(input), Some(1), id == 14, cap, now,
            );
            assert_eq!(verdict == Forward::Drop, d.allocation_deficient);
            if verdict != Forward::Drop {
                d.vp8_forwarding(hint);
            }
            assert_eq!(d.one_dd.temporal, cap, "picture {id}");
            assert_eq!(d.vp8_ids.picture.last, Some(id as u16));
        }
    }

    #[test]
    fn vp8_payload_fallback_keeps_the_last_descriptor_layer() {
        let now = Instant::now();
        let mut down = video(now);
        down.target = 0;
        down.one_dd.start_source(1, 0);
        let mut rx = crate::av1::PacketReceiver::default();
        let mut ext = str0m::rtp::ExtensionValues::default();
        ext.user_values.set(crate::av1::RawDescriptor(std::sync::Arc::from(
            [0xc0, 0, 1, 0x80, 0x01, 0xba, 0x20],
        )));
        let packet = rx.parse(&ext, 1, now, false).unwrap();
        assert_eq!(down.one_dd.select(&packet, 2, true, false, true), Some(2));
        down.commit_one_dd_selection(0, 2, now);
        let frame = str0m::format::Vp8CodecExtra {
            picture_id: Some(2),
            tl0_picture_id: Some(1),
            layer_index: 2,
            sync: false,
            discardable: false,
            is_keyframe: false,
        };
        // The first payload-only delta is already on the locked layer.
        assert_eq!(
            down.on_vp8_frame(0, frame, Some(42), false, 2, now),
            Forward::Send { resumed: false },
        );
        assert!(down.select_vp8_temporal(2, false, false, 0));
        assert!(!down.select_vp8_temporal(2, false, false, 2));
    }

    #[test]
    fn vp8_payload_fallback_reseeds_after_descriptor_filtering() {
        let now = Instant::now();
        let mut down = video(now);
        down.current = 0;
        down.target = 0;
        down.resync = false;
        down.start_vp8_dd(42);
        for (id, base, tid, expected) in [(10, 4, 0, Some(10)), (11, 5, 1, None), (12, 6, 0, Some(11))] {
            let payload = std::sync::Arc::<[u8]>::from([0x90, 0xf0, id, base, tid << 6 | 3, 0x55]);
            let header = str0m::rtp::Vp8Descriptor::parse(&payload).unwrap();
            let out = down.vp8_dd_payload(&payload, &header, None, tid == 0, false, false);
            assert_eq!(out.map(|bytes| bytes[2]), expected);
        }
        // NewVP8FromOther + SetLast starts a fresh translation on ID 13.
        // Only the subsequent payload-only drop should affect the next ID.
        for (id, tid, expected) in [(13, 0, Some(13)), (14, 0, Some(14)), (15, 1, None), (16, 0, Some(15))] {
            let frame = str0m::format::Vp8CodecExtra {
                picture_id: Some(id),
                tl0_picture_id: Some(id - 6),
                layer_index: tid,
                sync: false,
                discardable: false,
                is_keyframe: false,
            };
            let verdict = down.on_vp8_frame(0, frame, Some(42), false, 0, now);
            assert_eq!(verdict == Forward::Drop, expected.is_none());
            if let Some(picture) = expected {
                let out = down.vp8_forwarding(str0m::media::Vp8Forwarding {
                    picture_id: Some(id as u16),
                    tl0: Some((id - 6) as u8),
                    key_index: Some(3),
                    ..Default::default()
                });
                assert_eq!(out.picture_id, Some(picture));
                assert_eq!((out.tl0, out.key_index), (Some((id - 6) as u8), Some(3)));
            }
        }
    }

    #[test]
    fn vp8_dd_mixed_width_reordering_uses_the_previous_wrap_size() {
        let mut history = Vp8PictureHistory {
            last: Some(32766),
            wide: true,
            ..Default::default()
        };
        assert_eq!(history.extend(5), 32773);
        history.last = Some(32893);
        history.wide = false;
        assert_eq!(history.extend(5), 32901);
        history.last = Some(32901);
        assert_eq!(history.extend(73), 32841);
        assert_eq!(history.extend(6), 32902);
    }

    #[test]
    fn vp8_dd_overrides_wire_tid_without_changing_sync_or_key_index() {
        let mut down = video(Instant::now());
        let mut send = |raw: &[u8], tid| {
            let header = str0m::rtp::Vp8Descriptor::parse(raw).unwrap();
            down.vp8_dd_payload(&raw.into(), &header, Some(tid), true, false, false)
                .unwrap()
        };
        // The incoming TID is zero. Preserve Y and KEYIDX while forwarding T2.
        let numbered = send(&[0x90, 0xb0, 7, 0x25, 0x55], 2);
        assert_eq!(&*numbered, &[0x90, 0xb0, 7, 0xa5, 0x55]);
        // A continuation can omit all counters and still carry a T field.
        let plain = send(&[0x80, 0x20, 0x80, 0x55], 1);
        assert_eq!(&*plain, &[0x80, 0x20, 0x40, 0x55]);
        assert_eq!(&*send(&[0x10, 0x55], 2), &[0x10, 0x55]);
    }

    #[test]
    fn vp8_dd_full_gap_history_keeps_existing_order_across_an_implicit_id() {
        let mut down = video(Instant::now());
        let mut send = |id: u8, gap, late| {
            let bytes: std::sync::Arc<[u8]> = if id == 0 {
                [0x10, 1].into()
            } else {
                [0x90, 0x80, id, 1].into()
            };
            let header = str0m::rtp::Vp8Descriptor::parse(&bytes).unwrap();
            down.vp8_dd_payload(&bytes, &header, None, true, gap, late).is_some()
        };
        assert!(send(1, false, false));
        assert!(send(50, true, false));
        assert!(send(0, false, false));
        assert!(send(1, true, false));
        // The second gap adds zero and refreshes one without moving it.
        assert!(!send(1, false, true));
        assert!(send(2, false, true));
        assert!(send(0, false, true));
    }

    #[test]
    fn vp8_dd_overlapping_gaps_refresh_only_shared_picture_offsets() {
        let mut down = video(Instant::now());
        let send = |down: &mut DownTrack, id: u8, gap, late| {
            let bytes = std::sync::Arc::<[u8]>::from([0x90, 0x80, id, 1]);
            let header = str0m::rtp::Vp8Descriptor::parse(&bytes).unwrap();
            down.vp8_dd_payload(&bytes, &header, None, true, gap, late)
                .unwrap()[2]
        };
        assert_eq!(send(&mut down, 10, false, false), 10);
        assert_eq!(send(&mut down, 12, true, false), 12);
        down.vp8_blank_frame(true);
        assert_eq!(send(&mut down, 14, true, false), 15);
        // Both gaps include picture 12. Late fragments share the refreshed
        // mapping, while picture 11 still uses the pre-padding offset.
        for (input, output) in [(11, 11), (12, 13), (12, 13), (13, 14)] {
            assert_eq!(send(&mut down, input, false, true), output);
        }
        assert_eq!(send(&mut down, 15, false, false), 16);
    }

    #[test]
    fn vp8_dd_late_packet_must_match_the_extended_missing_picture() {
        let mut d = video(Instant::now());
        let send = |d: &mut DownTrack, id: u8, gap, late| {
            let bytes = std::sync::Arc::<[u8]>::from([0x90, 0x80, id, 0x55]);
            let header = str0m::rtp::Vp8Descriptor::parse(&bytes).unwrap();
            d.vp8_dd_payload(&bytes, &header, None, true, gap, late)
        };
        send(&mut d, 10, false, false).unwrap();
        send(&mut d, 12, true, false).unwrap();
        assert_eq!(send(&mut d, 11, false, true).unwrap()[2], 11);
        for id in (13..=127).chain(0..=12) {
            send(&mut d, id, false, false).unwrap();
        }
        // The old hole at 11 must not admit a late fragment of picture 139.
        assert!(send(&mut d, 11, false, true).is_none());
    }

    #[test]
    fn vp8_dd_rebuilds_extension_flags_and_preserves_media_across_switch() {
        let mut down = video(Instant::now());
        let send = |d: &mut DownTrack, raw: &[u8]| {
            let payload = std::sync::Arc::<[u8]>::from(raw);
            let header = str0m::rtp::Vp8Descriptor::parse(&payload).unwrap();
            d.vp8_dd_payload(&payload, &header, None, true, false, false).unwrap()
        };
        down.start_vp8_dd(1);
        assert_eq!(&*send(&mut down, &[0x90, 0x80, 127, 0x55]), &[0x90, 0x80, 127, 0x55]);
        down.start_vp8_dd(2);
        assert_eq!(&*send(&mut down, &[0x90, 0x8f, 42, 0x55]), &[0x90, 0x80, 0x80, 0x80, 0x55]);
        assert_eq!(&*send(&mut down, &[0x90, 0x2f, 0x20, 0x55]), &[0x90, 0x20, 0x20, 0x55]);
        for flags in [0, 0x0f] {
            assert_eq!(&*send(&mut down, &[0x90, flags, 0x55]), &[0x10, 0x55]);
        }
        assert_eq!(&*send(&mut down, &[0x10, 0x55]), &[0x10, 0x55]);
    }

    #[test]
    fn vp8_dd_only_emits_signalled_bits_in_the_shared_temporal_key_byte() {
        for (flags, expected) in [(0x10, 0x1f), (0x20, 0xe0), (0x30, 0xff)] {
            let mut down = video(Instant::now());
            let payload = std::sync::Arc::<[u8]>::from([0x90, flags, 0xff, 0x55]);
            let header = str0m::rtp::Vp8Descriptor::parse(&payload).unwrap();
            let sent = down
                .vp8_dd_payload(&payload, &header, None, true, false, false)
                .unwrap();
            assert_eq!(&*sent, &[0x90, flags, expected, 0x55]);
            let blank = down.vp8_blank_frame(true);
            assert_eq!(&blank[..3], &[0x90, flags, flags & 0x20]);
        }
    }

    #[test]
    fn vp8_dd_blank_frames_keep_the_initial_temporal_flag_on_switch() {
        for initial in [true, false] {
            let mut down = video(Instant::now());
            for temporal in [initial, !initial] {
                down.reset_vp8_dd();
                let payload: std::sync::Arc<[u8]> = if temporal {
                    [0x90, 0x20, 0x20, 0x55].into()
                } else {
                    [0x10, 0x55].into()
                };
                let header = str0m::rtp::Vp8Descriptor::parse(&payload).unwrap();
                down.vp8_dd_payload(&payload, &header, None, true, false, false)
                    .unwrap();
            }
            let blank = down.vp8_blank_frame(true);
            let prefix: &[u8] = if initial { &[0x90, 0x20, 0x20] } else { &[0x10] };
            assert!(blank.starts_with(prefix));
        }
    }

    #[test]
    fn vp8_optional_counters_follow_the_initial_descriptor_across_switches() {
        use str0m::media::Vp8Forwarding;
        for present in [true, false] {
            let mut frames = video(Instant::now());
            let mut packets = video(Instant::now());
            let first = present.then_some((40, 20, 5));
            for (restart, input, expected) in [
                (true, first, first),
                (true, None, None),
                (
                    false,
                    Some((1, 1, 1)),
                    Some(if present { (42, 22, 7) } else { (1, 1, 1) }),
                ),
                (
                    true,
                    Some((10, 9, 8)),
                    Some(if present { (43, 23, 8) } else { (10, 9, 8) }),
                ),
            ] {
                frames.resync = restart;
                let hint = |counters: Option<(u8, u8, u8)>| Vp8Forwarding {
                    picture_id: counters.map(|c| u16::from(c.0)),
                    tl0: counters.map(|c| c.1),
                    key_index: counters.map(|c| c.2),
                    ..Default::default()
                };
                assert_eq!(frames.vp8_forwarding(hint(input)), hint(expected));
                if restart {
                    packets.reset_vp8_dd();
                }
                let wire = |counters: Option<(u8, u8, u8)>| -> std::sync::Arc<[u8]> {
                    match counters {
                        Some((id, base, key)) => [0x90, 0xf0, id, base, key, 0x55].into(),
                        None => [0x10, 0x55].into(),
                    }
                };
                let bytes = wire(input);
                let header = str0m::rtp::Vp8Descriptor::parse(&bytes).unwrap();
                assert_eq!(
                    packets.vp8_dd_payload(&bytes, &header, None, true, false, false),
                    Some(wire(expected))
                );
            }
        }
    }

    #[test]
    fn vp8_filtered_frame_sets_wrap_width_before_the_next_base_picture() {
        use str0m::media::{Vp8Forwarding, Vp8WirePicture};
        let now = Instant::now();
        let numbered = |id| Vp8Forwarding {
            picture_id: Some(id),
            ..Default::default()
        };
        for (wide, expected) in [(false, 127), (true, 32767)] {
            let mut down = video(now);
            down.current = 0;
            down.target = 0;
            down.vp8_forwarding(Vp8Forwarding::default());
            down.resync = false;
            down.vp8_forwarding(numbered(63));
            let filtered = str0m::format::Vp8CodecExtra {
                picture_id: Some(127),
                tl0_picture_id: None,
                layer_index: 1,
                sync: false,
                discardable: true,
                is_keyframe: false,
            };
            let wire = Some(Vp8WirePicture(127, wide));
            assert_eq!(
                down.on_vp8_frame_with_bounds(
                    0, filtered, None,
                    Some(Vp8FrameInput { hint: numbered(127), bounds: None, wire }),
                    Some(10), false, 0, now,
                ),
                Forward::Drop
            );
            let next = down.vp8_frame_forwarding_wire(
                numbered(if wide { 0 } else { 128 }),
                None,
                Some(Vp8WirePicture(0, false)),
            );
            assert_eq!(next.picture_id, Some(expected), "{wire:?}");
            let after = down.vp8_frame_forwarding_wire(
                numbered(if wide { 1 } else { 129 }),
                None,
                Some(Vp8WirePicture(1, false)),
            );
            assert_eq!(after.picture_id, Some(if wide { 0 } else { 128 }));
        }
    }

    #[test]
    fn vp8_frame_switch_uses_subscriber_epoch_when_first_id_was_absent() {
        use str0m::media::{Vp8Forwarding, Vp8WirePicture};
        let numbered = |id| Vp8Forwarding {
            picture_id: Some(id),
            ..Default::default()
        };
        for (last, wide, expected) in [(63, false, 9), (127, false, 137), (127, true, 9)] {
            let mut down = video(Instant::now());
            down.vp8_forwarding(Vp8Forwarding::default());
            down.resync = false;
            down.vp8_frame_forwarding_wire(numbered(last), None, Some(Vp8WirePicture(last, wide)));
            down.vp8_restart_pending = true;
            // The replacement receiver has already wrapped twice on its own.
            let out = down.vp8_frame_forwarding_wire(
                numbered(265),
                None,
                Some(Vp8WirePicture(9, false)),
            );
            assert_eq!(out.picture_id, Some(expected));
            assert_eq!(down.vp8_forwarding(numbered(10)).picture_id, Some(expected + 1));
        }
    }

    #[test]
    fn vp8_unnumbered_frame_preserves_wrap_before_switch() {
        use str0m::media::Vp8Forwarding;
        let numbered = |id| Vp8Forwarding {
            picture_id: Some(id),
            ..Default::default()
        };
        for (implicit, expected) in [(128, 129), (0, 1)] {
            let mut down = video(Instant::now());
            down.vp8_forwarding(numbered(127));
            down.resync = false;
            let missing = Vp8Forwarding::default();
            assert_eq!(down.vp8_frame_forwarding(missing, Some((0, 0, implicit))), missing);
            down.vp8_restart_pending = true;
            assert_eq!(down.vp8_forwarding(numbered(70)), numbered(expected));
        }
    }

    #[test]
    fn vp8_fragment_boundaries_determine_source_switch_counters() {
        use str0m::media::Vp8Forwarding;
        let hint = |picture, base, key| Vp8Forwarding {
            picture_id: Some(picture),
            tl0: Some(base),
            key_index: Some(key),
            ..Default::default()
        };
        for (bounds, expected) in [
            ((0xf0, 0, 0), hint(1, 1, 1)),
            ((0xf0, 0, 128), hint(129, 1, 1)),
            ((0, 0xf0, 0), hint(70, 8, 5)),
            ((0xf0, 0x80, 0), hint(11, 1, 1)),
            ((0xf0, 0xf0, 0), hint(11, 8, 4)),
        ] {
            let mut down = video(Instant::now());
            let first = hint(10, 7, 3);
            assert_eq!(down.vp8_frame_forwarding(first, Some(bounds)), first);
            down.vp8_restart_pending = true;
            assert_eq!(down.vp8_forwarding(hint(70, 8, 5)), expected);
        }
    }

    #[test]
    fn vp8_ssrc_restart_preserves_loss_after_filtered_pictures() {
        for last_tid in [0, 2] {
            check_vp8_restart_gap(last_tid);
        }
    }

    fn check_vp8_restart_gap(last_tid: u8) {
        use str0m::media::Vp8Forwarding;
        let now = Instant::now();
        let mut down = video(now);
        down.current = 0;
        down.target = 0;
        down.vp8_source_ssrc = Some(1);
        let hint = |id, base, key, tid| Vp8Forwarding {
            picture_id: Some(id),
            tl0: Some(base),
            key_index: Some(key),
            temporal: Some((tid, false)),
            ..Default::default()
        };
        down.vp8_forwarding(hint(10, 254, 30, 0));
        down.resync = false;
        let pt = Pt::new_with_value(96);
        for (id, tid) in [(70, 2), (71, 1), (73, last_tid)] {
            let frame = str0m::format::Vp8CodecExtra {
                picture_id: Some(id),
                tl0_picture_id: None,
                layer_index: tid,
                sync: false,
                discardable: tid != 0,
                is_keyframe: false,
            };
            let input = if id == 73 { hint(73, 9, 6, tid) } else { hint(id as u16, 8, 5, tid) };
            let verdict = down.on_vp8_frame_with_bounds(
                0, frame, None, Some(Vp8FrameInput { hint: input, bounds: None, wire: None }),
                Some(2), down.vp8_source_gap(None, pt, id), 0, now,
            );
            down.observe_source_seq(None, pt, id, id, verdict != Forward::Drop, false);
            if id != 73 {
                assert_eq!(verdict, Forward::Drop);
            } else {
                // Loss after the switch exempts even a high temporal layer.
                assert_ne!(verdict, Forward::Drop);
                assert_eq!(down.pending_seq_gap, 1);
                let out = down.vp8_forwarding(input);
                // Two rejected pictures collapse, the missing picture 72 does not.
                assert_eq!((out.picture_id, out.tl0, out.key_index), (Some(12), Some(0), Some(0)));
            }
        }
    }

    #[test]
    fn vp8_dd_switch_rebases_before_filtering_the_first_picture() {
        let send = |down: &mut DownTrack, id, base, tk: u8, gap, late| {
            let bytes = std::sync::Arc::<[u8]>::from([0x90, 0xf0, id, base, tk, 0]);
            let header = str0m::rtp::Vp8Descriptor::parse(&bytes).unwrap();
            down.vp8_dd_payload(&bytes, &header, None, tk >> 6 == 0, gap, late)
        };
        for gap in [false, true] {
            let mut down = video(Instant::now());
            down.start_vp8_dd(1);
            send(&mut down, 10, 254, 30, false, false).unwrap();
            down.start_vp8_dd(2);
            for _ in 0..2 {
                assert!(send(&mut down, 70, 8, 0x85, false, false).is_none());
            }
            let next = 71 + u8::from(gap);
            let output = send(&mut down, next, 9, 6, gap, false).unwrap();
            assert_eq!(&output[2..5], &[next - 60, 0, 0]);
            if gap {
                assert!(send(&mut down, 70, 8, 0x85, false, true).is_none());
            }
        }
    }

    #[test]
    fn vp8_dd_implicit_picture_keeps_wrap_epoch_for_next_source() {
        let send = |down: &mut DownTrack, bytes: &[u8]| {
            let header = str0m::rtp::Vp8Descriptor::parse(bytes).unwrap();
            down.vp8_dd_payload(&bytes.into(), &header, None, true, false, false)
                .unwrap()
        };
        // Go SetLast fixes whether UpdateOffsets will rebase PictureID.
        // Exercise both orders with and without a seven-bit wrap.
        for (initial_id, last, expected) in [
            (true, 63, 1),
            (true, 127, 129),
            (false, 63, 9),
            (false, 127, 137),
        ] {
            let mut down = video(Instant::now());
            down.start_vp8_dd(1);
            let numbered = [0x90, 0x80, last, 1];
            if initial_id {
                send(&mut down, &numbered);
            }
            assert_eq!(&*send(&mut down, &[0x10, 1]), &[0x10, 1]);
            if !initial_id {
                send(&mut down, &numbered);
            }
            down.start_vp8_dd(2);
            let next = send(&mut down, &[0x90, 0x80, 9, 1]);
            let header = str0m::rtp::Vp8Descriptor::parse(&next).unwrap();
            assert_eq!(header.picture_id(), Some(expected));
        }
    }

    #[test]
    fn vp8_dd_switch_without_picture_id_preserves_base_and_key_counters() {
        let mut down = video(Instant::now());
        let send = |d: &mut DownTrack, bytes: &[u8]| {
            let header = str0m::rtp::Vp8Descriptor::parse(bytes).unwrap();
            d.vp8_dd_payload(&bytes.into(), &header, None, true, false, false).unwrap()
        };
        let first = [0x90, 0xf0, 7, 254, 0x3e, 0x55];
        assert_eq!(&*send(&mut down, &first), &first);
        down.reset_vp8_dd();
        let switched = send(&mut down, &[0x90, 0x70, 7, 0x25, 0x55]);
        assert_eq!(&*switched, &[0x90, 0x70, 255, 0x3f, 0x55]);
        let wrapped = send(&mut down, &[0x90, 0x70, 8, 0x26, 0x55]);
        assert_eq!(&*wrapped, &[0x90, 0x70, 0, 0x20, 0x55]);
        assert_eq!(&*send(&mut down, &[0x10, 0x55]), &[0x10, 0x55]);
    }

    #[test]
    fn vp8_dd_rewrites_counters_across_filtering_loss_wrap_and_source_change() {
        let mut down = video(Instant::now());
        let send = |d: &mut DownTrack, id: u8, base: u8, key: u8, admit, gap, late| {
            let payload = std::sync::Arc::<[u8]>::from([0x90, 0xf0, id, base, 0xa0 | key, 0x55]);
            let header = str0m::rtp::Vp8Descriptor::parse(&payload).unwrap();
            d.vp8_dd_payload(&payload, &header, None, admit, gap, late)
        };
        let first = send(&mut down, 126, 255, 31, true, false, false).unwrap();
        assert_eq!(&*first, &[0x90, 0xf0, 126, 255, 0xbf, 0x55]);
        for _ in 0..2 {
            assert!(send(&mut down, 127, 255, 31, false, false, false).is_none());
        }
        let gap = send(&mut down, 1, 0, 0, false, true, false).unwrap();
        assert_eq!(&*gap, &[0x90, 0xf0, 0x80, 128, 0, 0xa0, 0x55]);
        assert_eq!(send(&mut down, 1, 0, 0, false, false, false), Some(gap));
        assert!(send(&mut down, 127, 255, 31, true, false, true).is_none());
        assert!(send(&mut down, 2, 0, 0, false, false, false).is_none());
        let late = send(&mut down, 0, 0, 0, false, false, true).unwrap();
        assert_eq!(late[2], 127);
        down.reset_vp8_dd();
        let switched = send(&mut down, 4, 8, 9, true, false, false).unwrap();
        assert_eq!(&*switched, &[0x90, 0xf0, 0x80, 129, 1, 0xa1, 0x55]);
    }

    #[test]
    fn simulcast_switch_seeds_temporal_before_the_keyframe_marker() {
        let now = Instant::now();
        let mut down = video(now);
        down.current = 0;
        down.target = 1;
        down.max_spatial = 1;
        down.one_dd.temporal = 2;
        assert_eq!(down.one_dd_spatial(1, true, now), Some(1));
        down.seed_simulcast_temporal(down.current, 1, 0);
        // The first fragment must not inherit T2 until the marker arrives.
        assert_eq!(down.select_vp8_packet(0, false, true, 1, false), 1);
        down.commit_one_dd_selection(1, 1, now);
        down.seed_simulcast_temporal(down.current, 1, 0);
        assert_eq!(down.select_vp8_packet(0, false, false, 0, false), 1);
        assert_eq!(down.one_dd.temporal, 1);

        down.current = 2;
        down.target = 2;
        assert_eq!(down.one_dd_spatial(1, true, now), Some(1));
        down.seed_simulcast_temporal(down.current, 1, 0);
        assert_eq!(down.one_dd.temporal, 1);
    }

    #[test]
    fn vp8_dd_fallback_survives_a_simulcast_switch() {
        let now = Instant::now();
        let mut down = video(now);
        down.current = 0;
        down.target = 0;
        down.one_dd.start_source(10, 0);
        down.one_dd.observe_payload(true, false);
        assert!(!down.one_dd.disabled);
        let frame = str0m::format::Vp8CodecExtra {
            picture_id: Some(7),
            tl0_picture_id: None,
            layer_index: 0,
            sync: false,
            discardable: false,
            is_keyframe: false,
        };
        // Even a non-selected RID retires the subscriber's DD selector.
        assert_eq!(down.on_vp8_frame(1, frame, Some(11), false, 2, now), Forward::Drop);
        down.one_dd.start_source(12, 2);
        down.one_dd.observe_payload(false, true);
        assert!(down.one_dd.disabled);
        down.one_dd.temporal = 0;
        assert_eq!(down.select_vp8_packet(2, true, false, 2, true), 0);
        assert_eq!(down.select_vp8_packet(1, true, false, 2, true), 1);
        assert_eq!(down.select_vp8_packet(1, false, false, 0, false), 1);
        assert_eq!(down.select_vp8_packet(1, false, false, 0, true), 1);
        assert_eq!(down.one_dd.temporal, 0);
    }

    #[test]
    fn vp8_gap_without_picture_id_keeps_the_exemption_until_source_change() {
        let now = Instant::now();
        let mut down = video(now);
        down.current = 0;
        down.target = 0;
        down.resync = false;
        let frame = str0m::format::Vp8CodecExtra {
            picture_id: None,
            tl0_picture_id: None,
            layer_index: 1,
            sync: false,
            discardable: false,
            is_keyframe: false,
        };
        for (source, gap, expected) in [
            (10, false, Forward::Drop),
            (10, true, Forward::Send { resumed: false }),
            (10, false, Forward::Send { resumed: false }),
            (11, false, Forward::Drop),
        ] {
            assert_eq!(
                down.on_vp8_frame(0, frame, Some(source), gap, 0, now),
                expected
            );
        }
        assert_eq!(down.vp8_ids.picture.offset, 0);
    }

    #[test]
    fn vp8_gap_exemption_follows_implicit_zero_across_wrap() {
        let now = Instant::now();
        let mut down = video(now);
        down.current = 0;
        down.target = 0;
        down.resync = false;
        let mut frame = str0m::format::Vp8CodecExtra {
            picture_id: None,
            tl0_picture_id: None,
            layer_index: 1,
            sync: false,
            discardable: false,
            is_keyframe: false,
        };
        let sent = Forward::Send { resumed: false };
        assert_eq!(
            down.on_vp8_frame_with_bounds(0, frame, Some([128; 2]), None, Some(10), true, 0, now),
            sent
        );
        frame.picture_id = Some(128);
        assert_eq!(down.on_vp8_frame(0, frame, Some(10), false, 0, now), sent);
        frame.picture_id = Some(129);
        assert_eq!(down.on_vp8_frame(0, frame, Some(10), false, 0, now), Forward::Drop);
        assert_eq!(down.vp8_ids.picture.offset, 1);
    }

    #[test]
    fn vp8_mapped_switch_keeps_subscriber_counters_continuous() {
        let now = Instant::now();
        let mut d = video(now);
        let mut hint = str0m::media::Vp8Forwarding {
            picture_id: Some(41),
            tl0: Some(9),
            key_index: Some(5),
            ..Default::default()
        };
        d.vp8_forwarding(hint);
        d.current = 0;
        d.target = 1;
        d.resync = false;
        let frame = str0m::format::Vp8CodecExtra {
            picture_id: Some(891),
            tl0_picture_id: Some(88),
            layer_index: 0,
            sync: true,
            discardable: false,
            is_keyframe: true,
        };
        assert_eq!(
            d.on_vp8_frame(1, frame, Some(12), false, 0, now),
            Forward::Send { resumed: false }
        );
        d.commit_switch_clock(3000);
        hint.picture_id = Some(891);
        hint.tl0 = Some(88);
        hint.key_index = Some(24);
        let first = d.vp8_forwarding(hint);
        assert_eq!(
            (first.picture_id, first.tl0, first.key_index),
            (Some(42), Some(10), Some(6))
        );
        hint.picture_id = Some(894);
        assert_eq!(d.vp8_forwarding(hint).picture_id, Some(45));
    }

    #[test]
    fn vp8_filtered_ids_and_source_switches_keep_subscriber_numbering() {
        let now = Instant::now();
        let mut down = video(now);
        down.current = 0;
        down.target = 0;
        let mut hint = str0m::media::Vp8Forwarding {
            picture_id: Some(32766),
            tl0: Some(255),
            key_index: Some(31),
            ..Default::default()
        };
        assert_eq!(down.vp8_forwarding(hint), hint);
        down.resync = false;
        let frame = str0m::format::Vp8CodecExtra {
            picture_id: Some(32767),
            tl0_picture_id: Some(255),
            layer_index: 1,
            sync: false,
            discardable: true,
            is_keyframe: false,
        };
        assert_eq!(
            down.on_vp8_frame(0, frame, Some(10), false, 0, now),
            Forward::Drop
        );
        // A repeated filtered picture consumes only one subscriber ID.
        assert_eq!(
            down.on_vp8_frame(0, frame, Some(10), false, 0, now),
            Forward::Drop
        );
        hint.picture_id = Some(0);
        assert_eq!(down.vp8_forwarding(hint).picture_id, Some(32767));
        let gap = str0m::format::Vp8CodecExtra {
            picture_id: Some(32769),
            ..frame
        };
        for missing in [true, false] {
            assert!(matches!(
                down.on_vp8_frame(0, gap, Some(10), missing, 0, now),
                Forward::Send { .. }
            ));
        }
        down.observe_source_seq(None, 96.into(), 40, 40, true, false);
        down.pending_seq_gap = 2;
        // Same RID and PT, new SSRC. Neither the previous exemption nor a
        // sequence jump across sources admits this enhancement picture.
        assert_eq!(
            down.on_vp8_frame(0, gap, Some(11), true, 0, now),
            Forward::Drop
        );
        assert!(down.resync && down.seq_source.is_none());
        assert_eq!(down.pending_seq_gap, 0);
        hint.picture_id = Some(90);
        hint.tl0 = Some(88);
        hint.key_index = Some(6);
        let switched = down.vp8_forwarding(hint);
        assert_eq!(
            (switched.picture_id, switched.tl0, switched.key_index),
            (Some(0), Some(0), Some(0))
        );
        down.resync = false;
        hint.picture_id = Some(93);
        assert_eq!(down.vp8_forwarding(hint).picture_id, Some(3));
    }

    #[test]
    fn pli_interval_is_clamped() {
        assert_eq!(pli_interval(None), Duration::from_millis(200));
        assert_eq!(
            pli_interval(Some(Duration::from_millis(300))),
            Duration::from_millis(600)
        );
        assert_eq!(
            pli_interval(Some(Duration::from_secs(2))),
            Duration::from_millis(1000)
        );
        assert_eq!(
            pli_interval(Some(Duration::from_millis(10))),
            Duration::from_millis(200)
        );
    }

    #[test]
    fn layer_switch_cannot_reuse_reports_from_before_subscription_or_restart() {
        let mut sources = crate::one_dd_forward::Sources::default();
        for (layer, ticks) in [(0, 30_000), (2, 90_000)] {
            let ssrc = layer as u32 + 1;
            let report = str0m::rtp::rtcp::SenderInfo {
                ssrc: ssrc.into(),
                ntp_time: std::time::UNIX_EPOCH + Duration::from_secs(10),
                rtp_time: MediaTime::new(ticks, Frequency::NINETY_KHZ),
                sender_packet_count: 1,
                sender_octet_count: 100,
            };
            sources.observe_frame_source(layer, ssrc, Some(report));
        }
        let mut d = video(Instant::now());
        let mapped = |d: &DownTrack| d.map_layer_timestamp(&sources, 93_000, 0, 2);
        assert_eq!(d.map_layer_timestamp(&sources, 123, 0, 0), Some(123));
        assert_eq!(mapped(&d), None);
        d.record_reference_source(0, 1);
        assert_eq!(mapped(&d), None);
        d.record_reference_source(2, 3);
        d.stop_forwarding();
        assert_eq!(mapped(&d), Some(33_000));
        d.restart_receiver();
        d.record_reference_source(2, 3);
        assert_eq!(mapped(&d), None);
        d.record_reference_source(0, 1);
        assert_eq!(mapped(&d), Some(33_000));

        let mut replacement = sources.get_report(2).unwrap();
        replacement.ssrc = 7.into();
        replacement.rtp_time = MediaTime::new(92_000, Frequency::NINETY_KHZ);
        sources.observe_frame_source(2, 7, Some(replacement));
        assert_eq!(d.map_layer_timestamp(&sources, 93_000, 0, 2), None);
        d.record_reference_source(2, 7);
        assert_eq!(d.map_layer_timestamp(&sources, 93_000, 0, 2), Some(31_000));
    }

    #[test]
    fn reference_report_hold_survives_pause_but_not_receiver_restart() {
        let now = Instant::now();
        for reference in 0..=2 {
            let mut down = video(now);
            down.observe_reference_layer(reference);
            down.max_spatial = -1;
            down.stop_forwarding();
            assert_eq!(down.demand_spatial(), reference);
            down.observe_reference_layer((reference + 1) % 3);
            down.observe_reference_report((reference + 1) % 3);
            assert_eq!(down.demand_spatial(), reference);
            down.set_pub_muted(true, now);
            assert_eq!(down.demand_spatial(), reference);
            down.sub_muted = true;
            assert_eq!(down.demand_spatial(), -1);
            down.sub_muted = false;
            down.set_pub_muted(false, now);
            assert_eq!(down.demand_spatial(), reference);
            down.observe_reference_report(reference);
            assert_eq!(down.demand_spatial(), -1);
            down.restart_receiver();
            assert_eq!(down.reference_state(), (None, [false; 3]));
            assert_eq!(down.demand_spatial(), -1);
            down.observe_reference_layer(reference);
            assert_eq!(down.demand_spatial(), reference);
        }
    }

    #[test]
    fn reference_reports_are_subscriber_local_and_can_precede_forwarding() {
        let now = Instant::now();
        let mut earlier = video(now);
        earlier.observe_reference_report(2);
        earlier.observe_reference_layer(2);
        earlier.max_spatial = 0;
        assert_eq!(earlier.demand_spatial(), 0);
        let mut later = video(now);
        later.observe_reference_layer(2);
        later.max_spatial = 0;
        assert_eq!(later.demand_spatial(), 2);
        later.observe_reference_report(-1);
        later.observe_reference_report(3);
        assert_eq!(later.reference_state(), (Some(2), [false; 3]));
        earlier.current = 2;
        assert_eq!(earlier.demand_spatial(), 2);
        earlier.current = 0;
        assert_eq!(earlier.demand_spatial(), 0);
    }

    // Public Go Forwarder source-contract differential only, not packet/SRTP proof.
    mod c54_reference_source {
        use super::*;
        use serde::{Deserialize, Serialize};
        use serde_json::{Value, json};
        use std::io::Write;

        const STAGES: [&str; 20] = [
            "constructed",
            "before_first_packet",
            "first_packet",
            "set_max",
            "report",
            "resync",
            "resync_again",
            "muted",
            "unmuted",
            "pub_muted",
            "pub_unmuted",
            "matching_zero_sr",
            "matching_sr_resync",
            "restart",
            "restart_packet",
            "restart_resync",
            "before_fresh",
            "fresh",
            "fresh_packet",
            "fresh_resync",
        ];
        const OBSERVATION_FIELDS: [&str; 9] = [
            "stage",
            "max_subscribed_spatial",
            "max_spatial",
            "current_spatial",
            "target_spatial",
            "started",
            "reference_spatial",
            "muted",
            "pub_muted",
        ];

        #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Scenario {
            codec_mode: String,
            reference: i32,
            max_spatial: i32,
            report: String,
            report_layer: i32,
        }

        // Nullable does not mean optional: reject an absent property.
        fn required_reference<'de, D: serde::Deserializer<'de>>(
            deserializer: D,
        ) -> Result<Option<i32>, D::Error> {
            Option::<i32>::deserialize(deserializer)
        }

        #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Observation {
            stage: String,
            max_subscribed_spatial: i32,
            max_spatial: i32,
            current_spatial: i32,
            target_spatial: i32,
            started: bool,
            #[serde(deserialize_with = "required_reference")]
            reference_spatial: Option<i32>,
            muted: bool,
            pub_muted: bool,
        }

        #[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
        #[serde(deny_unknown_fields)]
        struct Row {
            schema: u32,
            case_id: usize,
            scenario: Scenario,
            observations: Vec<Observation>,
        }

        fn scenarios() -> Vec<Scenario> {
            let mut result = Vec::new();
            for codec_mode in ["h264-simulcast", "vp9-svc"] {
                for reference in [0, 1, 2] {
                    for max_spatial in [-1, 0, 2] {
                        for report in [
                            "none",
                            "wrong-layer",
                            "matching-zero",
                            "matching-valid",
                            "premature-zero",
                        ] {
                            result.push(Scenario {
                                codec_mode: codec_mode.into(),
                                reference,
                                max_spatial,
                                report: report.into(),
                                report_layer: match report {
                                    "none" => -1,
                                    "wrong-layer" => (reference + 1) % 3,
                                    _ => reference,
                                },
                            });
                        }
                    }
                }
            }
            result
        }

        fn read_rows(input: &str) -> Result<Vec<Row>, String> {
            let inventory = scenarios();
            let mut rows = Vec::new();
            for (id, line) in input.lines().enumerate() {
                let row: Row =
                    serde_json::from_str(line).map_err(|error| format!("C54 row {id}: {error}"))?;
                if row.schema != 1 || row.case_id != id || inventory.get(id) != Some(&row.scenario)
                {
                    return Err(format!(
                        "C54 row {id}: schema/case order/scenario inventory"
                    ));
                }
                if row.observations.len() != STAGES.len() {
                    return Err(format!("C54 row {id}: expected 20 stages"));
                }
                for (observation, stage) in row.observations.iter().zip(STAGES) {
                    if observation.stage != stage {
                        return Err(format!("C54 row {id}: expected stage {stage}"));
                    }
                    for (name, layer) in [
                        (
                            "max_subscribed_spatial",
                            Some(observation.max_subscribed_spatial),
                        ),
                        ("max_spatial", Some(observation.max_spatial)),
                        ("current_spatial", Some(observation.current_spatial)),
                        ("target_spatial", Some(observation.target_spatial)),
                        ("reference_spatial", observation.reference_spatial),
                    ] {
                        if layer.is_some_and(|layer| !(-1..=2).contains(&layer)) {
                            return Err(format!("C54 row {id}/{stage}: invalid {name}"));
                        }
                    }
                }
                rows.push(row);
            }
            if rows.len() != inventory.len() {
                return Err(format!("C54 expected 90 rows, got {}", rows.len()));
            }
            Ok(rows)
        }

        fn new_down(scenario: &Scenario, now: Instant) -> DownTrack {
            let mime = match scenario.codec_mode.as_str() {
                "h264-simulcast" => "video/H264",
                "vp9-svc" => "video/VP9",
                _ => panic!("not in C54 inventory"),
            };
            let mut down = DownTrack::new(
                spec(false, TrackSettings::default()),
                TrackKind::Video,
                0,
                false,
                mime,
                now,
            );
            // Bare Forwarder state precedes applying subscription settings.
            down.max_spatial = INVALID_SPATIAL;
            down
        }

        fn packet(down: &mut DownTrack, scenario: &Scenario, sequence: u64, now: Instant) {
            // Equivalent test control to ForceLayerForTest, NOT an allocator.
            down.current = scenario.reference;
            down.target = scenario.reference;
            // Exercise real continuity state, not a harness-owned started flag.
            let rid = if scenario.codec_mode == "vp9-svc" {
                None
            } else {
                Some(["q", "h", "f"][scenario.reference as usize].into())
            };
            down.observe_source_seq(rid, Pt::new_with_value(96), sequence, sequence, true, false);
            down.out_time(
                MediaTime::new(90_000 + sequence * 3_000, Frequency::NINETY_KHZ),
                now,
            );
            // This controls successful forwarding, without asserting codec or transport admission.
            down.observe_reference_layer(scenario.reference);
        }

        fn observe(down: &DownTrack, stage: &str) -> Observation {
            // The output clock survives resync; sequence-source state does not.
            let started = down.last_out.is_some();
            Observation {
                stage: stage.into(),
                max_subscribed_spatial: down.demand_spatial(),
                max_spatial: down.max_spatial,
                current_spatial: down.current,
                target_spatial: down.target,
                started,
                reference_spatial: started.then(|| {
                    down.reference_state()
                        .0
                        .map_or(INVALID_SPATIAL, |layer| layer as i32)
                }),
                muted: down.sub_muted,
                pub_muted: down.pub_muted,
            }
        }

        fn run(id: usize, scenario: Scenario) -> Row {
            let now = Instant::now();
            let mut down = new_down(&scenario, now);
            let mut observations = Vec::new();
            for stage in STAGES {
                match stage {
                    "constructed" => {}
                    "before_first_packet" => {
                        down.max_spatial = 2;
                        if scenario.report == "premature-zero" {
                            down.observe_reference_report(scenario.report_layer);
                        }
                    }
                    "first_packet" | "fresh_packet" => packet(&mut down, &scenario, 1, now),
                    "set_max" => down.max_spatial = scenario.max_spatial,
                    "report" => {
                        if matches!(
                            scenario.report.as_str(),
                            "matching-zero" | "wrong-layer" | "matching-valid"
                        ) {
                            // Hold release tests presence, not NTP/RTP validity.
                            down.observe_reference_report(scenario.report_layer);
                        }
                    }
                    "resync" | "resync_again" | "matching_sr_resync" | "restart_resync"
                    | "fresh_resync" => down.stop_forwarding(),
                    "muted" => {
                        down.sub_muted = true;
                        down.stop_forwarding();
                    }
                    "unmuted" => {
                        down.sub_muted = false;
                    }
                    "pub_muted" => down.set_pub_muted(true, now),
                    "pub_unmuted" => down.set_pub_muted(false, now),
                    "matching_zero_sr" | "before_fresh" => {
                        down.observe_reference_report(scenario.reference);
                    }
                    "restart" => down.restart_receiver(),
                    "restart_packet" => packet(&mut down, &scenario, 2, now),
                    "fresh" => {
                        down = new_down(&scenario, now);
                        down.max_spatial = scenario.max_spatial;
                    }
                    _ => unreachable!("fixed C54 stage inventory"),
                }
                observations.push(observe(&down, stage));
            }
            Row {
                schema: 1,
                case_id: id,
                scenario,
                observations,
            }
        }

        fn differences(expected: &Row, actual: &Row) -> Vec<String> {
            let mut failures = Vec::new();
            if (expected.schema, expected.case_id, &expected.scenario)
                != (actual.schema, actual.case_id, &actual.scenario)
            {
                failures.push(format!("C54 row {}: inventory differs", actual.case_id));
            }
            assert_eq!(expected.observations.len(), STAGES.len());
            assert_eq!(actual.observations.len(), STAGES.len());
            for (index, stage) in STAGES.iter().enumerate() {
                let expected = serde_json::to_value(&expected.observations[index]).unwrap();
                let actual_observation = serde_json::to_value(&actual.observations[index]).unwrap();
                for field in OBSERVATION_FIELDS {
                    if expected[field] != actual_observation[field] {
                        failures.push(format!(
                            "C54 row {}/{stage}/{field}: Go={} Rust={}",
                            actual.case_id, expected[field], actual_observation[field]
                        ));
                    }
                }
            }
            failures
        }

        #[test]
        #[ignore = "requires C54_GO_JSONL and fresh C54_RUST_JSONL; controlled Forwarder source contract only"]
        fn reference_layer_matrix() {
            let input = std::fs::read_to_string(
                std::env::var_os("C54_GO_JSONL").expect("original Go JSONL required"),
            )
            .unwrap();
            let expected = read_rows(&input).expect("strict C54 Go schema/inventory");
            let mut output = std::fs::OpenOptions::new()
                .write(true)
                .create_new(true)
                .open(std::env::var_os("C54_RUST_JSONL").expect("fresh Rust JSONL path required"))
                .unwrap();
            // Go observations must not steer or initialize Rust state.
            let actual: Vec<Row> = scenarios()
                .into_iter()
                .enumerate()
                .map(|(id, scenario)| run(id, scenario))
                .collect();
            for row in &actual {
                writeln!(output, "{}", serde_json::to_string(row).unwrap()).unwrap();
            }
            output.sync_all().unwrap();
            // Persist ALL 90 x 20 actual observations before comparing any values.
            let failures: Vec<String> = expected
                .iter()
                .zip(&actual)
                .flat_map(|(expected, actual)| differences(expected, actual))
                .collect();
            println!(
                "C54_SOURCE rows={} stages={} field_mismatches={}",
                actual.len(),
                actual.len() * STAGES.len(),
                failures.len()
            );
            assert!(failures.is_empty(), "{}", failures.join("\n"));
        }

        // Synthetic schema fixtures ONLY, never accepted as Go differential evidence.
        fn schema_fixture() -> Vec<Value> {
            scenarios()
                .into_iter()
                .enumerate()
                .map(|(id, scenario)| {
                    json!({
                        "schema": 1, "case_id": id, "scenario": scenario,
                        "observations": STAGES.map(|stage| json!({
                            "stage": stage, "max_subscribed_spatial": 2, "max_spatial": 2,
                            "current_spatial": -1, "target_spatial": -1, "started": false,
                            "reference_spatial": null, "muted": false, "pub_muted": false
                        }))
                    })
                })
                .collect()
        }

        fn fixture_jsonl(rows: &[Value]) -> String {
            rows.iter()
                .map(Value::to_string)
                .collect::<Vec<_>>()
                .join("\n")
                + "\n"
        }

        #[test]
        fn reader_rejects_unknown_missing_and_duplicate_fields() {
            let fixture = schema_fixture();
            assert_eq!(read_rows(&fixture_jsonl(&fixture)).unwrap().len(), 90);
            for pointer in ["", "/scenario", "/observations/0"] {
                let object = fixture[0].pointer(pointer).unwrap().as_object().unwrap();
                for key in object.keys() {
                    let mut bad = fixture.clone();
                    bad[0]
                        .pointer_mut(pointer)
                        .unwrap()
                        .as_object_mut()
                        .unwrap()
                        .remove(key);
                    assert!(
                        read_rows(&fixture_jsonl(&bad)).is_err(),
                        "missing {pointer}/{key}"
                    );
                }
                let mut bad = fixture.clone();
                bad[0]
                    .pointer_mut(pointer)
                    .unwrap()
                    .as_object_mut()
                    .unwrap()
                    .insert("unexpected".into(), json!(0));
                assert!(
                    read_rows(&fixture_jsonl(&bad)).is_err(),
                    "unknown {pointer}"
                );
            }
            let input = fixture_jsonl(&fixture);
            for (key, value) in [
                ("schema", "1"),
                ("codec_mode", "\"h264-simulcast\""),
                ("started", "false"),
            ] {
                let duplicate = input.replacen(
                    &format!("\"{key}\":"),
                    &format!("\"{key}\":{value},\"{key}\":"),
                    1,
                );
                assert!(read_rows(&duplicate).is_err(), "duplicate {key}");
            }
        }

        #[test]
        fn reader_rejects_bad_inventory_order_types_and_ranges() {
            let fixture = schema_fixture();
            for (pointer, value) in [
                ("/schema", json!(2)),
                ("/schema", json!(1.0)),
                ("/case_id", json!(1)),
                ("/case_id", json!(-1)),
                ("/scenario/codec_mode", json!("vp9-svc")),
                ("/scenario/reference", json!(1)),
                ("/scenario/max_spatial", json!(0)),
                ("/scenario/report", json!("matching-zero")),
                ("/scenario/report_layer", json!(0)),
                ("/observations/0/stage", json!("first_packet")),
            ] {
                let mut bad = fixture.clone();
                *bad[0].pointer_mut(pointer).unwrap() = value;
                assert!(read_rows(&fixture_jsonl(&bad)).is_err(), "{pointer}");
            }
            for field in [
                "max_subscribed_spatial",
                "max_spatial",
                "current_spatial",
                "target_spatial",
                "reference_spatial",
            ] {
                for value in [
                    json!(-2),
                    json!(3),
                    json!(0.0),
                    json!("0"),
                    json!(true),
                    json!([]),
                    json!({}),
                ] {
                    let mut bad = fixture.clone();
                    bad[0]["observations"][0][field] = value;
                    assert!(read_rows(&fixture_jsonl(&bad)).is_err(), "{field}");
                }
                let mut nullable = fixture.clone();
                nullable[0]["observations"][0][field] = Value::Null;
                assert_eq!(
                    read_rows(&fixture_jsonl(&nullable)).is_ok(),
                    field == "reference_spatial"
                );
            }
            for field in ["started", "muted", "pub_muted"] {
                for value in [json!(0), json!("false"), Value::Null] {
                    let mut bad = fixture.clone();
                    bad[0]["observations"][0][field] = value;
                    assert!(read_rows(&fixture_jsonl(&bad)).is_err(), "{field}");
                }
            }
            for value in [Value::Null, json!(-1), json!(0), json!(2)] {
                let mut valid = fixture.clone();
                valid[0]["observations"][0]["reference_spatial"] = value;
                assert!(read_rows(&fixture_jsonl(&valid)).is_ok());
            }
            let mut bad = fixture.clone();
            bad.swap(0, 1);
            assert!(read_rows(&fixture_jsonl(&bad)).is_err());
            bad = fixture.clone();
            bad[1] = bad[0].clone();
            assert!(read_rows(&fixture_jsonl(&bad)).is_err());
            assert!(read_rows(&fixture_jsonl(&fixture[..89])).is_err());
            bad = fixture.clone();
            bad.push(fixture[0].clone());
            assert!(read_rows(&fixture_jsonl(&bad)).is_err());
            for count in [19, 21] {
                bad = fixture.clone();
                let observations = bad[0]["observations"].as_array_mut().unwrap();
                observations.resize(count, observations[0].clone());
                assert!(read_rows(&fixture_jsonl(&bad)).is_err());
            }
            bad = fixture.clone();
            bad[0]["observations"].as_array_mut().unwrap().swap(0, 1);
            assert!(read_rows(&fixture_jsonl(&bad)).is_err());
            for input in [
                String::new(),
                "not JSON\n".into(),
                format!("\n{}", fixture_jsonl(&fixture)),
            ] {
                assert!(read_rows(&input).is_err());
            }
        }

        #[test]
        fn observation_uses_persistent_clock_not_resync_sequence_state() {
            let scenario = scenarios().remove(0);
            let now = Instant::now();
            let mut down = new_down(&scenario, now);
            assert!(!observe(&down, "constructed").started);
            assert_eq!(observe(&down, "constructed").reference_spatial, None);
            packet(&mut down, &scenario, 1, now);
            assert!(down.seq_source.is_some());
            down.stop_forwarding();
            assert!(down.seq_source.is_none());
            assert_eq!(down.target, scenario.reference, "Resync preserves target");
            assert!(observe(&down, "resync").started);
            assert_eq!(
                observe(&down, "resync").reference_spatial,
                Some(scenario.reference)
            );
            down.set_pub_muted(true, now);
            assert_eq!(
                observe(&down, "pub_muted").target_spatial,
                scenario.reference
            );
            down.set_pub_muted(false, now);
            down.restart_receiver();
            let restarted = observe(&down, "restart");
            assert!(restarted.started);
            assert_eq!(restarted.reference_spatial, Some(-1));
            assert_eq!(restarted.target_spatial, -1);
            let fresh = new_down(&scenario, now);
            assert!(!observe(&fresh, "fresh").started);
            assert_eq!(observe(&fresh, "fresh").reference_spatial, None);
        }

        #[test]
        fn comparison_checks_every_observation_field_including_null_and_target() {
            let expected = read_rows(&fixture_jsonl(&schema_fixture()))
                .unwrap()
                .remove(0);
            assert!(differences(&expected, &expected).is_empty());
            for field in OBSERVATION_FIELDS {
                let mut changed = serde_json::to_value(&expected).unwrap();
                changed["observations"][0][field] = match field {
                    "stage" => json!("before_first_packet"),
                    "started" | "muted" | "pub_muted" => json!(true),
                    "reference_spatial" => json!(-1),
                    _ => json!(0),
                };
                let actual: Row = serde_json::from_value(changed).unwrap();
                let failures = differences(&expected, &actual);
                assert_eq!(failures.len(), 1, "{field}");
                assert!(failures[0].contains(&format!("/{field}:")));
            }
        }
    }

    #[test]
    fn target_selection_with_fallback_and_overshoot() {
        assert_eq!(select_target(2, [true, true, true], [true; 3]), 2);
        assert_eq!(select_target(2, [true, true, false], [true; 3]), 1);
        assert_eq!(select_target(0, [false, true, true], [true; 3]), 2);
        assert_eq!(select_target(1, [false, false, false], [true; 3]), 1);
        assert_eq!(select_target(-1, [true, true, true], [true; 3]), -1);
        assert_eq!(select_target(2, [false; 3], [false; 3]), -1);
        assert_eq!(select_target(2, [false; 3], [true, false, false]), 0);
        assert_eq!(select_target(2, [true; 3], [true, false, false]), 0);
    }

    #[test]
    fn switching_requires_keyframes() {
        assert_eq!(switch_on_keyframe(0, 2, 2, false), None);
        assert_eq!(switch_on_keyframe(0, 2, 1, true), Some(1));
        assert_eq!(switch_on_keyframe(2, 0, 1, true), Some(1));
        assert_eq!(switch_on_keyframe(2, 0, 0, true), Some(0));
        assert_eq!(switch_on_keyframe(1, 1, 0, true), None);
        assert_eq!(switch_on_keyframe(-1, 2, 0, false), None);
        assert_eq!(switch_on_keyframe(-1, 2, 0, true), Some(0));
        assert_eq!(switch_on_keyframe(-1, 2, 2, true), Some(2));
    }

    #[test]
    fn temporal_only_vp9_target_does_not_request_unrelated_keyframes() {
        let mut d = video(Instant::now());
        d.max_spatial = 2;
        d.refresh_target([true; 3], [true; 3]);
        assert!(d.wants_keyframe());
        assert_eq!(
            d.on_vp9_frame(2, 0, true, 3, false, true),
            Forward::Send { resumed: true }
        );
        assert!(
            !d.wants_keyframe(),
            "original Base.CheckSync spatial is already locked"
        );
        assert_eq!(
            d.forwarded_temporal_cap(),
            0,
            "no invented temporal upgrade"
        );
        assert_eq!(
            d.on_vp9_frame(2, 3, false, 3, true, true),
            Forward::Send { resumed: false }
        );
        assert_eq!(
            d.forwarded_temporal_cap(),
            3,
            "actual U+B permits the fourth temporal layer"
        );
        assert!(!d.wants_keyframe());
        d.max_spatial = 0;
        d.refresh_target([true; 3], [true; 3]);
        assert!(
            d.wants_keyframe(),
            "actual spatial mismatch still requests synchronization"
        );
    }

    #[test]
    fn late_packets_need_a_media_reference_for_each_receiver() {
        let now = Instant::now();
        let mut d = video(now);
        assert!(d.accepts_packet_order(false));
        assert!(!d.accepts_packet_order(true));
        d.startup_time(Frequency::NINETY_KHZ, now);
        assert!(!d.accepts_packet_order(true));
        d.out_time(MediaTime::new(1000, Frequency::NINETY_KHZ), now);
        d.media_started();
        assert!(d.accepts_packet_order(true));
        d.stop_forwarding();
        assert!(d.accepts_packet_order(true));
        d.restart_receiver();
        assert!(!d.accepts_packet_order(true));
        assert!(d.accepts_packet_order(false));
    }

    #[test]
    fn vp9_stale_switch_does_not_commit_spatial_or_temporal_upgrade() {
        use crate::av1::PacketSlot;
        let now = Instant::now();
        let mut d = video(now);
        d.target = 1;
        d.current = 0;
        d.svc_temporal = 0;
        let mut next = 1000;
        for (ssrc, sn, ts, expected) in [
            (1, 1000, 6000, Some(1000)),
            (2, 42, 1000, None),
            (1, 1001, 9000, Some(1001)),
            (2, 43, 12000, Some(1002)),
        ] {
            let time = MediaTime::new(ts, Frequency::NINETY_KHZ);
            let upgrade = ssrc == 2;
            let layer = i32::from(upgrade);
            let flags = if upgrade { 0x0c } else { 0x4c };
            let Some(source) = d.plan_svc_source(ssrc, time, Some(ts as u32), now) else {
                assert!(expected.is_none());
                assert_eq!((d.current, d.svc_temporal), (0, 0));
                assert_eq!(d.av1_packet_sequences.source_ssrc, Some(1));
                continue;
            };
            assert!(d.on_vp9_packet(layer, upgrade as u8, upgrade, 1, flags, true).0);
            d.commit_svc_source(source, sn, || next);
            let Some(PacketSlot::Media(out)) = d.av1_packet_sequences.translate(sn, true) else {
                panic!("missing media at {sn}");
            };
            assert_eq!(Some(out), expected);
            d.out_original_packet_time(time, now, false);
            d.media_started();
            next = out + 1;
        }
        assert_eq!((d.current, d.svc_temporal), (1, 1));
    }

    #[test]
    fn svc_source_switch_keeps_output_continuous_and_maps_late_repair() {
        use crate::av1::PacketSlot;
        let now = Instant::now();
        let mut d = video(now);
        let mut next = 1000;
        for (ssrc, sn, ts, expected) in [
            (1, 1000, 6000, 1000),
            (2, 42, 9000, 1001),
            (2, 45, 12000, 1004),
            (2, 43, 10000, 1002),
        ] {
            let time = MediaTime::new(ts, Frequency::NINETY_KHZ);
            let source = d.plan_svc_source(ssrc, time, Some(ts as u32), now).unwrap();
            d.commit_svc_source(source, sn, || next);
            d.current = 0;
            let late = d.av1_packet_sequences.is_late(sn);
            let Some(PacketSlot::Media(out)) = d.av1_packet_sequences.translate(sn, true) else {
                panic!("missing media at {sn}");
            };
            assert_eq!(out, expected);
            assert_eq!(d.out_original_packet_time(time, now, late).numer(), ts);
            d.media_started();
            next = next.max(out + 1);
        }
        assert_eq!(d.last_out.unwrap().numer, 12000);
        let stale = MediaTime::new(1000, Frequency::NINETY_KHZ);
        assert!(d.plan_svc_source(3, stale, Some(1000), now).is_none());
        assert_eq!(d.av1_packet_sequences.source_ssrc, Some(2));
    }

    #[test]
    fn packet_resume_maps_new_rid_across_wrap_and_recovers_from_stalled_clock() {
        let now = Instant::now();
        let mut d = video(now);
        let time = |ticks| MediaTime::new(ticks, Frequency::NINETY_KHZ);
        let base = (1u64 << 32) - 9000;
        d.out_time(time(base), now);
        d.media_started();
        d.stop_forwarding();
        let next = now + Duration::from_millis(300);
        d.resume_packet_clock(time(500), Some(9000), next);
        assert_eq!(
            d.out_original_packet_time(time(500), next, false).numer(),
            base + 18000
        );
        d.media_started();
        d.stop_forwarding();
        // The first resume accepted 100 ms of pacing lag. The stalled
        // source must recover to 3.3 s from the original sender clock.
        let later = next + Duration::from_secs(3);
        d.resume_packet_clock(time(600), Some(9100), later);
        assert_eq!(
            d.out_original_packet_time(time(600), later, false).numer(),
            base + 297000
        );
    }

    #[test]
    fn incomplete_sr_resume_uses_last_output_until_lag_exceeds_threshold() {
        let t = Instant::now();
        let time = |v| MediaTime::new(v, Frequency::NINETY_KHZ);
        for (muted, pause_ms, expected) in [
            (false, 2000, 90_001),
            (false, 2001, 270_090),
            (true, 200, 90_001),
            (true, 201, 108_090),
        ] {
            let mut d = video(t);
            d.commit_switch_clock(-10_000);
            d.out_time(time(100_000), t);
            d.media_started();
            let now = t + Duration::from_millis(pause_ms);
            if muted {
                d.set_pub_muted(true, t);
                d.set_pub_muted(false, now);
            } else {
                d.stop_forwarding();
            }
            d.resume_packet_clock(time(500), None, now);
            assert_eq!(d.out_time(time(500), now).numer(), expected);
        }
    }

    #[test]
    fn simulcast_resume_preserves_paced_reference_until_mute_threshold() {
        let t = Instant::now();
        let mut d = video(t);
        let time = |v| MediaTime::new(v, Frequency::NINETY_KHZ);
        d.out_time(time(90_000), t);
        d.media_started();
        let last = d.last_out.unwrap();
        let arrival = t + Duration::from_secs(3);
        let offset = |d: &DownTrack, ts| d.resume_offset(time(10_000), Some(ts), last, arrival);
        assert_eq!(offset(&d, 180_000), Some(170_000));
        assert_eq!(offset(&d, 179_999), None);
        d.set_pub_muted(true, t);
        d.set_pub_muted(false, arrival);
        assert_eq!(offset(&d, 342_000), Some(332_000));
        assert_eq!(offset(&d, 341_999), None);
        assert_eq!(offset(&d, 370_000), Some(360_000));
        d.media_started();
        assert_eq!(offset(&d, 180_000), Some(170_000));
    }

    #[test]
    fn ordered_packets_with_reordered_frames_cross_zero_and_resume() {
        let t = Instant::now();
        let mut d = video(t);
        let time = |v| MediaTime::new(v, Frequency::NINETY_KHZ);
        d.commit_switch_clock(-1_000_000);
        assert_eq!(d.out_time(time(1_000_500), t).numer(), 500);
        d.media_started();
        let reordered = d.out_original_packet_time(time(999_999), t, false);
        assert_eq!(reordered.numer() as u32, u32::MAX);
        let blank = d.synth_time(Duration::ZERO, t, false).unwrap();
        assert_eq!(blank.numer(), 3500);
        assert_eq!(d.out_time(time(2_000_000), t).numer(), 3501);
    }

    #[test]
    fn earlier_media_corrects_sender_origin_across_rtp_wrap() {
        let t = Instant::now();
        for base in [9_000, (1_u64 << 32) + 100] {
            for late in [true, false] {
                let mut d = video(t);
                let time = |v| MediaTime::new(v, Frequency::NINETY_KHZ);
                d.out_time(time(base), t);
                d.media_started();
                d.out_time(time(base + 9_000), t + Duration::from_millis(100));
                d.out_original_packet_time(time(base - 3_000), t + Duration::from_millis(200), late);
                if late {
                    assert_eq!(d.last_out.unwrap().numer, base + 9_000);
                }
                d.stop_forwarding();
                let resumed = d.out_time(time(500), t + Duration::from_secs(1));
                assert_eq!(resumed.numer(), base + 87_000);
            }
        }
    }

    #[test]
    fn late_original_packet_wraps_before_subscriber_timestamp_zero() {
        let t = Instant::now();
        let mut d = video(t);
        let time = |v| MediaTime::new(v, Frequency::NINETY_KHZ);
        d.commit_switch_clock(-1_000_000);
        assert_eq!(
            d.out_original_packet_time(time(1_000_500), t, false)
                .numer(),
            500
        );
        for ts in [999_999, 990_000] {
            let late = d.out_original_packet_time(time(ts), t, true);
            assert_eq!(late.numer() as u32, (ts as u32).wrapping_sub(1_000_000));
        }
        assert_eq!(d.last_out.unwrap().numer, 500);
    }

    #[test]
    fn late_original_packet_preserves_timestamp_without_rewinding_resume_anchor() {
        let t = Instant::now();
        let mut d = video(t);
        let time = |v| MediaTime::new(v, Frequency::NINETY_KHZ);
        assert_eq!(
            d.out_original_packet_time(time(30000), t, false).numer(),
            30000
        );
        assert_eq!(
            d.out_original_packet_time(time(48000), t + Duration::from_millis(200), false)
                .numer(),
            48000
        );
        assert_eq!(
            d.out_original_packet_time(time(45000), t + Duration::from_millis(300), true)
                .numer(),
            45000
        );
        d.stop_forwarding();
        assert_eq!(
            d.out_original_packet_time(time(500), t + Duration::from_millis(400), false)
                .numer(),
            66000,
            "resume anchors to latest forward output, not the late repair"
        );
    }

    #[test]
    fn simulcast_resume_uses_published_ceiling_before_tracker_reactivation() {
        let now = Instant::now();
        for (seen, max, active, request) in [
            (1, 2, [false; 3], 1),
            (2, 0, [true, false, false], 0),
            (2, 1, [false; 3], 1),
        ] {
            let mut d = video(now);
            d.max_spatial = max;
            d.acquire_simulcast(active, [true; 3], seen);
            assert_eq!(d.target, request);
            if seen < 2 {
                assert_eq!(d.on_frame(2, true, now), Forward::Drop);
            }
            assert_eq!(d.on_frame(seen as i32, true, now), Forward::Send { resumed: true });
            assert_eq!(d.target, request);
        }
    }

    #[test]
    fn simulcast_climbs_published_layers_while_pli_requests_base() {
        let now = Instant::now();
        let mut d = video(now);
        d.max_spatial = 2;
        d.last_grant = crate::allocator::LayerGrant { spatial: 2, temporal: 2 };
        let active = [true, false, false];
        d.acquire_simulcast(active, [true; 3], 2);
        assert_eq!(d.on_frame(0, true, now), Forward::Send { resumed: true });
        assert!(!d.wants_keyframe());
        for (layer, key, expected) in [
            (1, false, Forward::Drop),
            (1, true, Forward::Send { resumed: false }),
            (0, true, Forward::Drop),
            (2, true, Forward::Send { resumed: false }),
        ] {
            d.refresh_target(active, [true; 3]);
            assert_eq!(d.on_frame(layer, key, now), expected);
            assert_eq!(d.target, 0);
        }
        assert!(d.wants_keyframe());
        d.last_grant.spatial = 0;
        d.refresh_target(active, [true; 3]);
        assert_eq!(d.on_frame(0, true, now), Forward::Send { resumed: false });
    }

    #[test]
    fn simulcast_resume_accepts_first_active_keyframe_without_redirecting_pli() {
        let now = Instant::now();
        let mut d = video(now);
        d.max_spatial = 1;
        d.refresh_target([true, false, true], [true; 3]);
        assert_eq!(d.target, 0);
        assert_eq!(d.on_frame(2, false, now), Forward::Drop);
        assert_eq!(d.one_dd_spatial(2, true, now), Some(2));
        assert_eq!(d.on_frame(2, true, now), Forward::Send { resumed: true });
        assert_eq!((d.current, d.target), (2, 0));
        assert!(d.wants_keyframe());
        assert_eq!(d.on_frame(0, true, now), Forward::Send { resumed: false });
        assert!(!d.wants_keyframe());
        assert_eq!(d.on_frame(2, true, now), Forward::Drop);
    }

    #[test]
    fn vp9_fallback_starts_on_first_selected_packet_after_a_gap() {
        use crate::av1::PacketSlot;
        let mut d = video(Instant::now());
        d.target = 0;
        for (sn, spatial, temporal, key) in [(10, 1, 0, true), (13, 1, 1, false), (14, 0, 0, false)] {
            let active = d.current >= 0;
            let flags = if key { 0x0c } else { 0x4c };
            let (selected, _) = d.on_vp9_packet(spatial, temporal, key, 0, flags, false);
            let seq = &mut d.av1_packet_sequences;
            if seq.needs_fallback_start(selected, active) {
                seq.reset(sn, sn);
            }
            let slot = seq.translate(sn, selected);
            if sn == 14 {
                assert!(matches!(slot, Some(PacketSlot::Media(14))));
            } else {
                assert!(slot.is_none());
                assert!(!seq.is_initialized());
            }
        }
        let seq = &mut d.av1_packet_sequences;
        assert!(!seq.needs_fallback_start(false, true));
        assert!(matches!(seq.translate(17, false), Some(PacketSlot::Padding(17))));
    }

    #[test]
    fn vp9_fallback_resume_rebases_after_filtered_lock_and_input_loss() {
        use crate::av1::PacketSlot;
        // Go keeps the old mapping for a filtered lock. Only a gap
        // before that lock produces padding. Loss after it is rebased.
        for (lock, next) in [(11, 11), (15, 16)] {
            let mut d = video(Instant::now());
            d.target = 0;
            d.current = 0;
            let seq = &mut d.av1_packet_sequences;
            seq.reset(10, 10);
            assert!(matches!(seq.translate(10, true), Some(PacketSlot::Media(10))));
            d.stop_forwarding();

            assert_eq!(d.on_vp9_packet(1, 0, true, 0, 0x0c, false), (false, false));
            let seq = &mut d.av1_packet_sequences;
            assert!(!seq.needs_fallback_start(false, false));
            match seq.translate(lock, false) {
                None => assert_eq!(lock, 11),
                Some(PacketSlot::Padding(15)) => assert_eq!(lock, 15),
                _ => panic!("unexpected output for filtered lock {lock}"),
            }

            for (sn, spatial) in [(18, 1), (19, 0)] {
                let active = d.current >= 0;
                let (selected, _) = d.on_vp9_packet(spatial, 0, false, 0, 0x4c, false);
                let seq = &mut d.av1_packet_sequences;
                if seq.needs_fallback_start(selected, active) {
                    seq.reset(sn, next);
                }
                let Some(PacketSlot::Media(out)) = seq.translate(sn, selected) else {
                    panic!("missing media at {sn}");
                };
                assert_eq!(out, next + (sn - 18));
            }
        }
    }

    #[test]
    fn vp9_acquisition_commits_before_the_first_selected_packet() {
        // Go VP9.Select, target S1T2. B on the key, E on its continuation.
        for spatial in 0..=2 {
            let mut d = video(Instant::now());
            d.target = 1;
            assert_eq!(d.on_vp9_packet(spatial, 0, true, 2, 0x08, false), (false, false));
            assert_eq!(d.current, spatial);
            assert_eq!(d.on_vp9_packet(spatial, 0, false, 2, 0x04, false), (true, spatial >= 1));
            assert_eq!(d.current, spatial.min(1));
            assert_eq!(d.on_vp9_packet(spatial, 0, false, 2, 0x4c, false), (spatial <= 1, spatial <= 1));
        }
    }

    #[test]
    fn vp9_relock_above_target_waits_for_component_end_to_downshift() {
        let mut d = video(Instant::now());
        d.target = 0;
        assert_eq!(d.on_vp9_packet(7, 0, true, 0, 0x0c, false), (false, false));
        assert_eq!(d.current, INVALID_SPATIAL);
        assert_eq!(d.on_vp9_packet(1, 0, true, 0, 0x0c, false), (false, false));
        assert_eq!(d.current, 1);
        assert!(d.wants_keyframe());
        assert_eq!(d.on_vp9_packet(1, 0, false, 0, 0x4c, false), (true, true));
        assert_eq!(d.current, 0);
        assert_eq!(d.on_vp9_packet(0, 0, false, 0, 0x4c, false), (true, true));
    }

    #[test]
    fn intermediate_layer_switch_restarts_lock_check_before_old_deadline() {
        let start = Instant::now();
        let mut d = video(start);
        d.negotiated = true;
        d.max_spatial = 2;
        d.target = 2;
        d.current = 0;
        d.observe_report_rtt(1, 500);
        d.arm_layer_lock(start);
        let now = start + Duration::from_millis(300);
        assert_eq!(d.on_frame(1, true, now), Forward::Send { resumed: false });
        let mut requests = [false; 3];
        d.on_forwarded_switch(now, &mut requests);
        assert_eq!(requests, [false, false, true]);
        assert_eq!(d.layer_lock_deadline(), Some(now + Duration::from_secs(1)));
        assert!(!d.take_layer_pli(start + Duration::from_secs(1)));
        assert_eq!(d.on_frame(2, true, now), Forward::Send { resumed: false });
        requests.fill(false);
        d.on_forwarded_switch(now, &mut requests);
        assert_eq!(requests, [false; 3]);
        assert_eq!(d.layer_lock_deadline(), None);
    }

    #[test]
    fn one_dd_intermediate_layer_keeps_keyframe_retry_until_target_locks() {
        let now = Instant::now();
        let mut down = video(now);
        down.negotiated = true;
        down.max_spatial = 2;
        down.target = 2;
        down.commit_one_dd_selection(0, 0, now);
        let due = now + pli_interval(None);
        assert_eq!(down.layer_lock_deadline(), Some(due));
        assert!(!down.take_layer_pli(due - Duration::from_millis(1)));
        assert!(down.take_layer_pli(due));
        assert!(!down.take_layer_pli(due));
        down.commit_one_dd_selection(2, 0, due);
        assert_eq!(down.layer_lock_deadline(), None);
    }

    #[test]
    fn deficient_pending_upgrade_keeps_request_across_tracker_gap() {
        let now = Instant::now();
        let mut d = video(now);
        d.max_spatial = 2;
        d.alloc_cap = 1;
        d.allocation_deficient = true;
        d.last_grant = crate::allocator::LayerGrant { spatial: 1, temporal: 0 };
        d.refresh_target([true; 3], [true; 3]);
        assert_eq!(d.on_frame(0, true, now), Forward::Send { resumed: true });
        assert_eq!((d.current, d.target), (0, 1));
        d.next_pli_at = Some(now);
        assert!(!d.refresh_target([true, false, true], [true; 3]));
        assert_eq!(d.next_pli_at, Some(now));
        assert!(d.wants_keyframe());
        assert_eq!(d.rtx_max_spatial(), Some(0));
        assert_eq!(d.on_frame(1, true, now), Forward::Send { resumed: false });
        assert_eq!(d.rtx_max_spatial(), Some(1));
        assert!(!d.wants_keyframe());

        // A lower subscription ceiling still takes effect immediately.
        d.max_spatial = 0;
        assert!(d.refresh_target([true; 3], [true; 3]));
        assert_eq!(d.target, 0);
        assert_eq!(d.rtx_max_spatial(), Some(INVALID_SPATIAL));
    }

    #[test]
    fn deficient_locked_layer_waits_for_a_committed_downgrade() {
        let now = Instant::now();
        let mut d = video(now);
        d.max_spatial = 2;
        d.allow_opportunistic_start = false;
        d.allocation_deficient = true;
        d.alloc_cap = 1;
        d.last_grant = crate::allocator::LayerGrant { spatial: 1, temporal: 0 };
        d.refresh_target([true; 3], [true; 3]);
        assert_eq!(d.on_frame(1, true, now), Forward::Send { resumed: true });

        // S2 is still live. A cooperative pass keeps the locked S1 target
        // while its tracker has no samples, even with S0 still available.
        let available = [true, false, true];
        assert!(!d.refresh_target(available, [true; 3]));
        assert_eq!(d.rtx_max_spatial(), Some(1));
        assert!(!d.wants_keyframe());
        assert_eq!(d.on_frame(1, false, now), Forward::Send { resumed: false });

        d.last_grant.spatial = 0;
        d.alloc_cap = 0;
        assert!(d.refresh_target(available, [true; 3]));
        assert_eq!(d.rtx_max_spatial(), Some(INVALID_SPATIAL));
        assert_eq!(d.on_frame(1, false, now), Forward::Drop);
        assert_eq!(d.on_frame(0, true, now), Forward::Send { resumed: false });
    }

    #[test]
    fn simulcast_budget_survives_loss_of_the_granted_rid() {
        let now = Instant::now();
        let mut d = video(now);
        d.max_spatial = 2;
        d.alloc_cap = 0;
        d.allow_opportunistic_start = false;
        d.allocation_deficient = true;
        let high_only = [false, false, true];
        d.refresh_target(high_only, [true; 3]);
        assert_eq!(d.target, 0);
        assert_eq!(d.on_frame(2, true, now), Forward::Drop);
        assert_eq!(d.on_frame(0, true, now), Forward::Send { resumed: true });
        assert!(!d.refresh_target(high_only, [true; 3]));
        assert_eq!(d.on_frame(2, true, now), Forward::Drop);
        d.alloc_cap = 2;
        d.allocation_deficient = false;
        assert!(d.refresh_target(high_only, [true; 3]));
        assert_eq!(d.on_frame(2, true, now), Forward::Send { resumed: false });
    }

    #[test]
    fn simulcast_resume_obeys_congestion_and_layer_configuration() {
        let now = Instant::now();
        for (cap, configured, allow) in [
            (0, [true; 3], true),
            (2, [true, true, false], true),
            (2, [true; 3], false),
        ] {
            let mut d = video(now);
            d.max_spatial = 1;
            d.alloc_cap = cap;
            d.allow_opportunistic_start = allow;
            d.refresh_target([true, false, true], configured);
            assert_eq!(d.on_frame(2, true, now), Forward::Drop);
            assert_eq!(d.on_frame(0, true, now), Forward::Send { resumed: true });
        }
    }

    #[test]
    fn simulcast_lock_reprices_retained_target_without_replacing_fallback() {
        use crate::allocator::{AllocTrack, LayerGrant};

        let now = Instant::now();
        let mut d = video(now);
        d.max_spatial = 1;
        d.last_grant = LayerGrant { spatial: 2, temporal: 1 };
        d.last_requested_bps = 900;
        d.refresh_target([true; 3], [true; 3]);
        assert_eq!(d.on_frame(0, true, now), Forward::Send { resumed: true });
        assert_eq!(d.last_grant.spatial, 2, "still climbing to the preference");
        assert_eq!(d.on_frame(1, true, now), Forward::Send { resumed: false });
        assert_eq!(d.last_grant, LayerGrant { spatial: 1, temporal: 1 });
        assert_eq!(d.last_requested_bps, 900);
        for (rate, expected) in [(300, 300), (0, 900)] {
            let rates = [[0; 4], [150, rate, 0, 0], [500, 850, 0, 0]];
            let mut track = AllocTrack {
                priority: 1,
                max_spatial: 1,
                max_temporal: 1,
                recovery: crate::allocator::recovery_target(
                    d.last_grant, Some(1), &rates, [true; 3],
                ),
                bitrates: rates,
                exempt: false,
            };
            track.price_allocation(Some((d.last_grant, d.last_requested_bps)));
            assert_eq!(track.cost(d.last_grant), expected);
        }
    }

    #[test]
    fn simulcast_overshoot_locks_first_usable_rid_until_low_returns() {
        let now = Instant::now();
        let mut d = video(now);
        d.max_spatial = 0;
        let active = [false, true, true];
        d.refresh_target(active, [true; 3]);
        assert_eq!(d.on_frame(1, true, now), Forward::Send { resumed: true });
        d.refresh_target(active, [true; 3]);
        assert_eq!(d.on_frame(2, true, now), Forward::Drop);
        assert_eq!((d.current, d.target), (1, 2));
        assert!(d.wants_keyframe(), "the allocator still requests RID 2");
        assert!(d.needs_layer_lock_check());
        d.refresh_target([true; 3], [true; 3]);
        assert_eq!(d.target, 0);
        assert_eq!(d.on_frame(0, true, now), Forward::Send { resumed: false });
        assert_eq!((d.current, d.target), (0, 0));
        assert!(!d.wants_keyframe());
    }

    #[test]
    fn simulcast_probe_reprices_on_return_to_subscribed_layer() {
        let now = Instant::now();
        let mut d = video(now);
        d.max_spatial = 1;
        d.allow_opportunistic_start = false;
        d.last_grant = crate::allocator::LayerGrant { spatial: 2, temporal: 1 };
        d.last_requested_bps = 900;
        d.refresh_target([false, false, true], [true; 3]);
        assert_eq!(d.on_frame(2, true, now), Forward::Send { resumed: true });
        assert_eq!(d.on_frame(1, false, now), Forward::Drop);
        assert_eq!(d.spatial_ceiling(), 2);
        assert_eq!(d.on_frame(1, true, now), Forward::Send { resumed: false });
        assert_eq!(d.spatial_ceiling(), 1);
        assert_eq!(d.last_grant.temporal, 1);
        assert_eq!(d.last_requested_bps, 900);
        assert_eq!(d.target, 2, "request stays separate until reallocation");
        assert!(d.refresh_target([false, false, true], [true; 3]));
        assert_eq!(d.target, 1);
        assert_eq!(d.on_frame(2, true, now), Forward::Drop);
    }

    #[test]
    fn simulcast_exits_overshoot_before_the_tracker_marks_the_layer_active() {
        let now = Instant::now();
        let mut d = video(now);
        d.max_spatial = 1;
        d.refresh_target([false, false, true], [true; 3]);
        assert_eq!(d.on_frame(2, true, now), Forward::Send { resumed: true });
        assert_eq!(d.current, d.target);
        assert_eq!(d.on_frame(1, false, now), Forward::Drop);
        assert_eq!(d.one_dd_spatial(1, false, now), None);
        assert_eq!(d.one_dd_spatial(0, true, now), Some(0));
        assert_eq!(d.current, 2, "packet selection must wait for sender commit");
        assert_eq!(d.on_frame(1, true, now), Forward::Send { resumed: false });
        assert_eq!((d.current, d.target), (1, 2));
        assert!(d.wants_keyframe());
        assert_eq!(d.on_frame(2, true, now), Forward::Drop);
        assert!(d.refresh_target([false, true, true], [true; 3]));
        assert_eq!((d.current, d.target), (1, 1));
        assert!(!d.wants_keyframe());
    }

    #[test]
    fn simulcast_intermediate_return_keeps_the_lower_pli_request() {
        let now = Instant::now();
        let mut d = video(now);
        d.max_spatial = 1;
        d.refresh_target([true, false, true], [true; 3]);
        assert_eq!(d.on_frame(2, true, now), Forward::Send { resumed: true });
        assert_eq!(d.on_frame(1, true, now), Forward::Send { resumed: false });
        assert_eq!((d.current, d.target), (1, 0));
        assert!(d.wants_keyframe());
        assert_eq!(d.on_frame(0, true, now), Forward::Drop);
        d.refresh_target([true, false, true], [true; 3]);
        assert_eq!(d.on_frame(0, true, now), Forward::Send { resumed: false });
        assert!(!d.wants_keyframe());
    }

    #[test]
    fn dry_feed_and_relock_do_not_duplicate_client_stream_state() {
        let now = Instant::now();
        let mut d = video(now);
        let mut events = Vec::new();
        d.notify_stream_state(StreamState::Active, &mut events);
        d.refresh_target([true; 3], [true; 3]);
        assert!(!d.primary_padding_paused());
        // The last encoding can disappear before the allocator revokes its grant.
        d.refresh_target([false; 3], [false; 3]);
        assert!(d.alloc_cap >= 0 && !d.bw_paused);
        assert!(d.primary_padding_paused());
        d.refresh_target([true; 3], [true; 3]);
        assert!(!d.primary_padding_paused());
        d.pause_video(false, &mut events);
        assert!(d.primary_padding_paused());
        assert!(!d.bw_paused);
        assert_eq!(d.effective_max(), INVALID_SPATIAL);
        d.notify_stream_state(StreamState::Active, &mut events);
        assert_eq!(events.len(), 1);
        d.pause_video(true, &mut events);
        d.pause_video(true, &mut events);
        assert_eq!(events.len(), 2);
        d.set_pub_muted(true, now);
        d.set_pub_muted(false, now);
        d.pause_video(true, &mut events);
        assert_eq!(events.len(), 3);
    }

    #[test]
    fn deficient_rtx_follows_the_locked_layer_and_blocks_during_downgrade() {
        let now = Instant::now();
        let mut d = video(now);
        d.max_spatial = 2;
        d.refresh_target([true; 3], [true; 3]);
        assert_eq!(d.on_frame(2, true, now), Forward::Send { resumed: true });
        d.alloc_cap = 0;
        d.refresh_target([true; 3], [true; 3]);
        assert_eq!(d.rtx_max_spatial(), None);
        // A subscriber quality change alone still forwards the old layer.
        assert_eq!(d.on_frame(2, false, now), Forward::Send { resumed: false });
        d.allocation_deficient = true;
        assert_eq!(d.rtx_max_spatial(), Some(-1));
        assert_eq!(d.on_frame(2, false, now), Forward::Drop);
        assert_eq!(d.on_frame(2, true, now), Forward::Drop);
        assert_eq!(d.current, 2);
        assert!(d.wants_keyframe());
        assert_eq!(d.on_frame(0, true, now), Forward::Send { resumed: false });
        assert_eq!(d.rtx_max_spatial(), Some(0));
        d.alloc_cap = 1;
        d.refresh_target([true; 3], [true; 3]);
        assert_eq!(d.rtx_max_spatial(), Some(0));
        assert_eq!(d.on_frame(1, true, now), Forward::Send { resumed: false });
        assert_eq!(d.rtx_max_spatial(), Some(1));
        d.allocation_deficient = false;
        assert_eq!(d.rtx_max_spatial(), None);
    }

    #[test]
    fn deficient_downgrade_keeps_the_switch_clock_behind_unsent_frames() {
        let now = Instant::now();
        let time = |ticks| MediaTime::new(ticks, Frequency::NINETY_KHZ);
        for trail_ms in [40, 60] {
            let mut d = video(now);
            d.target = 2;
            d.current = 2;
            d.out_time(time(1_003_000), now);
            d.target = 0;
            d.allocation_deficient = true;
            assert_eq!(d.on_frame(2, true, now), Forward::Drop);
            // The lower RID trails the rejected frame, not the last sent one.
            let mapped = 1_006_000 - trail_ms * 90;
            let low = time(106_000 - u64::from(trail_ms) * 90);
            assert!(d.rebase_one_dd_clock(low, Some(mapped)));
            let next = d.out_original_packet_time(low, now, false);
            assert_eq!(next.numer(), 1_003_001);
        }
    }

    #[test]
    fn dry_feed_respects_a_bandwidth_downgrade() {
        let now = Instant::now();
        let mut d = video(now);
        d.max_spatial = 2;
        d.refresh_target([true; 3], [true; 3]);
        assert_eq!(d.on_frame(2, true, now), Forward::Send { resumed: true });
        d.alloc_cap = 0;
        assert!(d.refresh_target([false; 3], [true; 3]));
        assert_eq!(d.target, 0);
        assert!(d.wants_keyframe());
    }

    #[test]
    fn svc_acquisition_respects_subscriber_and_bandwidth_caps() {
        for (preference, allocation) in [(0, 2), (2, 1)] {
            let mut d = video(Instant::now());
            d.max_spatial = preference;
            d.alloc_cap = allocation;
            let active = [false, false, true];
            assert!(d.refresh_source_target(active, [true; 3], true));
            assert_eq!(d.target, preference.min(allocation));
            assert!(d.wants_keyframe());
            // Unconstrained simulcast can latch onto the only available RID.
            d.alloc_cap = MAX_SPATIAL;
            assert!(d.refresh_source_target(active, [true; 3], false));
            assert_eq!(d.target, 2);
        }
    }

    #[test]
    fn svc_retains_current_when_only_higher_layers_are_active() {
        let now = Instant::now();
        let mut d = video(now);
        d.max_spatial = 0;
        d.refresh_source_target([true; 3], [true; 3], true);
        assert_eq!(d.on_frame(0, true, now), Forward::Send { resumed: true });
        assert!(!d.refresh_source_target([false, true, false], [true; 3], true));
        assert_eq!(d.target, 0);
        assert!(d.refresh_source_target([false, true, false], [true; 3], false));
        assert_eq!(d.target, 1);
    }

    #[test]
    fn dry_feed_retains_overshoot_until_lower_rid_returns() {
        let now = Instant::now();
        let mut d = video(now);
        d.max_spatial = 1;
        let configured = [true; 3];
        d.refresh_target([false, false, true], configured);
        assert_eq!(d.on_frame(2, true, now), Forward::Send { resumed: true });
        assert!(!d.refresh_target([false; 3], configured));
        assert_eq!((d.current, d.target), (2, 2));
        assert!(!d.wants_keyframe());
        assert_eq!(d.on_frame(2, false, now), Forward::Send { resumed: false });
        assert!(d.refresh_target([false, true, false], configured));
        assert!(d.wants_keyframe());
        assert_eq!(d.on_frame(1, true, now), Forward::Send { resumed: false });
        assert_eq!((d.current, d.target), (1, 1));
        assert!(!d.wants_keyframe());
        d.alloc_cap = INVALID_SPATIAL;
        assert!(d.refresh_target([false; 3], configured));
        assert_eq!(d.current, INVALID_SPATIAL);
    }

    #[test]
    fn dry_feed_cancels_pending_upgrade_until_high_rid_returns() {
        let now = Instant::now();
        let mut d = video(now);
        d.max_spatial = 2;
        let both = [true, false, true];
        d.refresh_target(both, both);
        assert_eq!(d.on_frame(0, true, now), Forward::Send { resumed: true });
        assert_eq!(d.target, 2);
        d.next_pli_at = Some(now);
        assert!(d.refresh_target([false; 3], both));
        assert_eq!((d.current, d.target, d.next_pli_at), (0, 0, None));
        assert_eq!(d.on_frame(0, false, now), Forward::Send { resumed: false });
        assert!(d.refresh_target(both, both));
        assert!(d.wants_keyframe());
        assert_eq!(d.on_frame(2, true, now), Forward::Send { resumed: false });
        assert_eq!(d.current, 2);
        d.alloc_cap = INVALID_SPATIAL;
        assert!(d.refresh_target([false; 3], both));
        assert_eq!(d.current, INVALID_SPATIAL);
    }

    #[test]
    fn forwarding_locks_on_target_and_drops_other_layers() {
        let t0 = Instant::now();
        let mut d = video(t0);
        d.max_spatial = 2;
        assert!(d.refresh_target([true, true, true], [true; 3]));
        assert!(d.wants_keyframe());
        assert_eq!(d.on_frame(2, false, t0), Forward::Drop);
        assert_eq!(d.one_dd_spatial(0, true, t0), Some(0));
        assert_eq!(d.on_frame(0, true, t0), Forward::Send { resumed: true });
        assert!(d.wants_keyframe());
        assert_eq!(d.on_frame(2, true, t0), Forward::Send { resumed: false });
        assert!(!d.wants_keyframe());
        assert_eq!(d.on_frame(2, false, t0), Forward::Send { resumed: false });
        assert_eq!(d.on_frame(1, true, t0), Forward::Drop);
        // downgrade on the lower layer's keyframe; old layer flows until then
        d.max_spatial = 0;
        assert!(d.refresh_target([true, true, true], [true; 3]));
        assert_eq!(d.on_frame(2, false, t0), Forward::Send { resumed: false });
        assert_eq!(d.on_frame(0, true, t0), Forward::Send { resumed: false });
        assert_eq!(d.current, 0);
    }

    #[test]
    fn svc_keeps_dependency_complete_prefix_and_gates_switches() {
        let now = Instant::now();
        let mut d = video(now);
        d.max_spatial = 2;
        d.refresh_target([true; 3], [true; 3]);
        assert_eq!(d.on_svc_frame(2, 0, false, 2), Forward::Drop);
        assert_eq!(
            d.on_svc_frame(2, 0, true, 2),
            Forward::Send { resumed: true }
        );
        assert_eq!(d.current, 2);
        d.max_spatial = 0;
        d.refresh_target([true; 3], [true; 3]);
        assert_eq!(
            d.on_svc_frame(2, 2, false, 0),
            Forward::Send { resumed: false }
        );
        assert_eq!(
            d.current, 2,
            "wait for keyframe before dropping spatial dependencies"
        );
        assert_eq!(
            d.on_svc_frame(2, 0, true, 0),
            Forward::Send { resumed: false }
        );
        assert_eq!(d.current, 0);
        assert_eq!(d.on_svc_frame(2, 1, false, 0), Forward::Drop);
        assert_eq!(
            d.on_svc_frame(2, 0, false, 0),
            Forward::Send { resumed: false }
        );
        d.max_spatial = 2;
        d.refresh_target([true; 3], [true; 3]);
        assert_eq!(
            d.on_svc_frame(2, 2, false, 2),
            Forward::Drop,
            "temporal upgrade also waits for keyframe"
        );
        assert_eq!(
            d.on_svc_frame(2, 0, true, 2),
            Forward::Send { resumed: false }
        );
        assert_eq!(
            d.on_svc_frame(2, 2, false, 2),
            Forward::Send { resumed: false }
        );
        d.bw_paused = true;
        d.refresh_target([true; 3], [true; 3]);
        assert_eq!(d.on_svc_frame(2, 0, true, 2), Forward::Drop);
    }

    #[test]
    fn go_startup_clock_tracks_elapsed_time_across_delayed_padding() {
        let start = Instant::now();
        let mut d = video(start);
        let f = Frequency::NINETY_KHZ;
        let origin = d.startup_time(f, start).numer();
        let pad = d
            .synth_time(
                Duration::from_millis(100),
                start + Duration::from_millis(150),
                true,
            )
            .unwrap();
        assert_eq!(pad.numer(), origin + 9000);
        let input = MediaTime::new(12345, f);
        let first = d.out_time(input, start + Duration::from_millis(200));
        assert_eq!(first.numer(), origin + 18000);
        d.media_started();
        let next = d.out_time(MediaTime::new(15345, f), start + Duration::from_millis(240));
        assert_eq!(next.numer(), first.numer() + 3000);
    }

    #[test]
    fn switch_and_resume_only_borrow_an_existing_timestamp_cycle() {
        let now = Instant::now();
        let time = |ticks| MediaTime::new(ticks, Frequency::NINETY_KHZ);
        let cycle = 1u64 << 32;
        for (last, mapped, next) in [
            (10_000, 0xffff_ffff, cycle - 1),
            (10_000, 0x8000_2710, 10_000 + cycle / 2),
            (cycle - 1, 10_000, cycle + 10_000),
        ] {
            let mut d = video(now);
            d.out_time(time(last), now);
            d.media_started();
            let clock = d.last_out.unwrap();
            let input = time(100);
            let offset = Some(next as i64 - 100);
            assert_eq!(d.switch_offset(input, Some(mapped), clock), offset);
            assert_eq!(d.resume_offset(input, Some(mapped), clock, now), offset);
        }

        let mut d = video(now);
        d.out_time(time(cycle + 10_000), now);
        d.media_started();
        assert!(!d.rebase_one_dd_clock(time(100), Some(u32::MAX)));
    }

    #[test]
    fn reference_switch_preserves_dummy_offset_across_wrap_and_receiver_restart() {
        let start = Instant::now();
        let time = |ticks| MediaTime::new(ticks, Frequency::NINETY_KHZ);
        let mut d = video(start);
        d.startup_time(Frequency::NINETY_KHZ, start);
        for (i, base) in [0xf000_0000u64, 0x2000_0000].into_iter().enumerate() {
            let now = start + Duration::from_secs(i as u64 * 3601);
            if i != 0 {
                d.restart_receiver();
            }
            let low = d.out_time(time(base), now);
            d.media_started();
            // A second RID has an unrelated clock, mapped by the two SRs
            // to the reference layer exactly one frame later.
            let high = time(90000);
            assert!(d.rebase_one_dd_clock(high, Some(base as u32 + 3000)));
            let switched = d.out_original_packet_time(high, now, false);
            assert_eq!(switched.numer(), low.numer() + 3000);
            d.media_started();
            let elapsed = 3600 * 90000;
            let later = now + Duration::from_secs(3600);
            d.out_time(time(90000 + elapsed - 3000), later);
            let back = time(base + elapsed + 3000);
            assert!(d.rebase_one_dd_clock(back, Some(back.numer() as u32)));
            assert_eq!(
                d.out_time(back, later).numer(),
                low.numer() + elapsed + 3000
            );
            assert!(d.rebase_one_dd_clock(high, None));
            assert_eq!(
                d.out_time(high, later).numer(),
                low.numer() + elapsed + 3001
            );
        }
    }

    #[test]
    fn rtp_time_is_continuous_across_switch() {
        let t0 = Instant::now();
        let mut d = video(t0);
        let f = Frequency::NINETY_KHZ;
        // first frame passes through unchanged
        assert_eq!(d.out_time(MediaTime::new(1000, f), t0).numer(), 1000);
        assert_eq!(
            d.out_time(MediaTime::new(4000, f), t0 + Duration::from_millis(33))
                .numer(),
            4000
        );
        // switch to a layer with an unrelated time base
        d.resync = true;
        let t = d.out_time(MediaTime::new(9_000_000, f), t0 + Duration::from_millis(66));
        assert_eq!(t.numer(), 4000 + 2970);
        let t = d.out_time(MediaTime::new(9_003_000, f), t0 + Duration::from_millis(99));
        assert_eq!(t.numer(), 4000 + 2970 + 3000);
    }

    #[test]
    fn settings_debounce_and_immediate_enable() {
        let t0 = Instant::now();
        let mut d = video(t0);
        let mut s = TrackSettings {
            quality: VideoQuality::Medium,
            ..Default::default()
        };
        assert!(!d.update_settings(s.clone(), t0));
        assert!(!d.poll_settings(t0 + Duration::from_millis(50)));
        assert!(d.poll_settings(t0 + SETTINGS_DEBOUNCE));
        assert_eq!(d.settings.quality, VideoQuality::Medium);
        s.disabled = true;
        d.update_settings(s.clone(), t0);
        assert!(d.poll_settings(t0 + SETTINGS_DEBOUNCE));
        s.disabled = false;
        assert!(d.update_settings(s, t0));
    }

    #[test]
    fn settings_debounce_ignores_retries() {
        let now = Instant::now();
        let mut d = video(now);
        let s = TrackSettings {
            quality: VideoQuality::Medium,
            ..Default::default()
        };
        assert!(!d.update_settings(s.clone(), now));
        assert!(!d.update_settings(s, now + SETTINGS_DEBOUNCE / 2));
        assert!(d.poll_settings(now + SETTINGS_DEBOUNCE));
        assert_eq!(d.settings.quality, VideoQuality::Medium);
    }

    #[test]
    fn settings_debounce_reenable_before_disable_applies() {
        let now = Instant::now();
        let mut d = video(now);
        let mut s = TrackSettings {
            disabled: true,
            ..Default::default()
        };
        assert!(!d.update_settings(s.clone(), now));
        s.disabled = false;
        s.quality = VideoQuality::Low;
        assert!(d.update_settings(s, now + SETTINGS_DEBOUNCE / 2));
        assert_eq!(d.settings_deadline(), None);
        assert_eq!(d.settings.quality, VideoQuality::Low);
    }

    #[test]
    fn adaptive_stream_preserves_explicit_high_and_waits_for_bind_to_enable() {
        let t0 = Instant::now();
        let d = DownTrack::new(
            spec(true, TrackSettings::default()),
            TrackKind::Video,
            0,
            false,
            "video/VP8",
            t0,
        );
        assert_eq!(d.settings.quality, VideoQuality::High);
        let s = TrackSettings {
            disabled: true,
            width: 100,
            ..Default::default()
        };
        let d = DownTrack::new(spec(true, s), TrackKind::Video, 0, false, "video/VP8", t0);
        assert!(d.settings.disabled && d.sub_muted);
    }

    #[test]
    fn audio_resume_preserves_pacing_after_silence_and_rebases_a_stalled_source() {
        let now = Instant::now();
        let time = |ticks| MediaTime::new(ticks, Frequency::FORTY_EIGHT_KHZ);
        for (incoming, expected) in [(86_400, 86_400), (86_399, 96_000), (97_920, 97_920)] {
            let mut d = DownTrack::new(
                spec(false, TrackSettings::default()),
                TrackKind::Audio,
                0,
                false,
                "audio/opus",
                now,
            );
            d.refresh_target([false; 3], [true; 3]);
            d.on_frame(0, false, now);
            d.out_time(time(48_000), now);
            d.media_started();
            d.set_pub_muted(true, now);
            d.synth_time(SILENCE_INTERVAL, now + SILENCE_INTERVAL, false).unwrap();
            let later = now + Duration::from_secs(1);
            d.set_pub_muted(false, later);
            d.refresh_target([false; 3], [true; 3]);
            assert_eq!(d.on_frame(0, false, later), Forward::Send { resumed: false });
            assert_eq!(d.out_time(time(incoming), later).numer(), expected);
        }
    }

    #[test]
    fn audio_mute_schedules_silence() {
        let t0 = Instant::now();
        let mut d = DownTrack::new(
            spec(false, TrackSettings::default()),
            TrackKind::Audio,
            0,
            false,
            "audio/opus",
            t0,
        );
        d.refresh_target([false; 3], [true; 3]);
        assert_eq!(d.on_frame(0, false, t0), Forward::Send { resumed: false });
        d.out_time(MediaTime::new(48_000, Frequency::FORTY_EIGHT_KHZ), t0);
        d.media_started();
        d.set_pub_muted(true, t0);
        assert_eq!(d.silence_left, SILENCE_FRAMES);
        assert_eq!(d.on_frame(0, false, t0), Forward::Drop);
        let t = d
            .synth_time(SILENCE_INTERVAL, t0 + SILENCE_INTERVAL, false)
            .unwrap();
        assert_eq!(t.numer(), 49_920);
        let next = d.synth_time(SILENCE_INTERVAL, t0 + SILENCE_INTERVAL * 2, false).unwrap();
        assert_eq!(next.numer(), 50_881);
        d.set_pub_muted(false, t0);
        assert_eq!(d.silence_left, 0);
        d.refresh_target([false; 3], [true; 3]);
        assert_eq!(d.on_frame(0, false, t0), Forward::Send { resumed: false });
    }
}

#[cfg(test)]
mod vp9_temporal_source_tests {
    use super::*;
    #[test]
    fn vp9_picture_uses_the_selected_component_before_downshift() {
        let now = Instant::now();
        let mut d = DownTrack::new(
            DownTrackSpec {
                strip_packet_trailer: false,
                subscriber: "PA_s".into(),
                publisher: "PA_p".into(),
                track_sid: "TR_v".into(),
                stream_id: "s".into(),
                settings: TrackSettings::default(),
                adaptive_stream: false,
            },
            TrackKind::Video,
            2,
            false,
            "video/VP9",
            now,
        );
        let picture = crate::svc::Vp9Layers {
            ends: [Some(2), Some(5), Some(8)],
            temporal: 2,
        };
        d.target = 0;
        d.current = 0;
        d.svc_temporal = 2;
        let flags = [0x4c, 0x4c, 0xcc];
        let (_, mask, complete) = d.select_vp9_picture(picture, 0, 0, flags, [false; 3], None);
        assert_eq!((mask, complete, d.svc_temporal), (1, true, 0));
        assert_eq!(picture.selected_payload(b"abcdefgh", mask).unwrap().data.as_ref(), b"ab");
        let mut first = str0m::media::Vp9PacketInfo {
            marker: false, spatial: 0, flexible: false, predicted: true,
            picture_id: 1, picture_bits: 7, reference_diffs: [0; 3],
            switching_up: false, beginning: true, ending: true,
        };
        for (ending, source_marker, expected) in [(true, false, true), (false, false, false), (false, true, true)] {
            first.ending = ending;
            first.marker = source_marker;
            let (next, _, gap) = d.select_vp9_picture(picture, 0, 0, flags, [false; 3], Some(&first));
            assert_eq!((next, gap), (Forward::Drop, expected));
        }

        first.spatial = 1;
        first.predicted = false;
        first.marker = false;
        first.ending = true;
        let high = crate::svc::Vp9Layers { ends: [None, Some(2), None], temporal: 2 };
        for (target, expected) in [(2, false), (1, true)] {
            d.current = 0;
            d.target = target;
            let (next, _, gap) = d.select_vp9_picture(
                high, 0, 0, [0, 0x0c, 0], [false; 3], Some(&first),
            );
            assert_eq!((next, d.current, gap), (Forward::Drop, 1, expected));
        }
        d.current = 0;
        d.target = 2;
        // S0T2 is rejected at T0. S1 has U+B and is non-predicted;
        // it may switch both dimensions before S2 joins the same picture.
        let (_, mask, marker) = d.select_vp9_picture(
            picture, 0, 2, [0x4c, 0x0c, 0x8c], [false, true, false], None,
        );
        assert_eq!((mask, marker, d.current, d.svc_temporal), (6, true, 2, 2));
        let payload = picture.selected_payload(b"abcdefgh", mask).unwrap();
        assert_eq!(payload.ends, [None, Some(3), Some(6)]);
        assert_eq!(&payload.data[..6], b"cdefgh");

        // S2 -> S1 on a predicted picture. S0 ends first, then S1
        // must still be forwarded and marked without another keyframe.
        d.target = 1;
        d.svc_temporal = 0;
        let predicted = crate::svc::Vp9Layers { temporal: 0, ..picture };
        let (_, mask, marker) = d.select_vp9_picture(predicted, 0, 0, flags, [false; 3], None);
        assert_eq!((mask, marker, d.current), (0b011, true, 1));

        d.target = 2;
        d.current = 0;
        d.svc_temporal = 0;
        let base = crate::svc::Vp9Layers { ends: [Some(2), None, None], temporal: 0 };
        for (bits, expected) in [(0x0c, false), (0x8c, true)] {
            let (_, mask, marker) = d.select_vp9_picture(base, 1, 0, [bits, 0, 0], [false; 3], None);
            assert_eq!((mask, marker), (1, expected));
        }
    }

    #[test]
    fn vp9_packet_downgrade_finishes_old_layer_and_marks_only_selected_end() {
        let now = Instant::now();
        let mut d = DownTrack::new(
            DownTrackSpec {
                strip_packet_trailer: false,
                subscriber: "PA_s".into(),
                publisher: "PA_p".into(),
                track_sid: "TR_v".into(),
                stream_id: "s".into(),
                settings: TrackSettings::default(),
                adaptive_stream: false,
            },
            TrackKind::Video,
            2,
            false,
            "video/VP9",
            now,
        );
        d.target = 0;
        d.current = 0;
        d.svc_temporal = 2;
        // P+E finishes T2 before applying the new T0 ceiling.
        assert_eq!(d.on_vp9_packet(0, 2, false, 0, 0x44, false), (true, true));
        assert!(!d.on_vp9_packet(0, 2, false, 0, 0x44, false).0);
        d.target = 2;
        // At the old layer a non-predicted end must not mark the
        // whole picture while higher spatial components are expected.
        assert_eq!(d.on_vp9_packet(0, 0, true, 0, 0x0c, false), (true, false));
        assert_eq!(d.on_vp9_packet(1, 0, false, 0, 0x0c, false), (true, false));
        assert_eq!(d.on_vp9_packet(2, 0, false, 0, 0x0c, false), (true, true));
        d.target = 0;
        assert_eq!(d.on_vp9_packet(2, 0, false, 0, 0x44, false), (true, true));
        assert_eq!(d.current, 0);
        assert!(!d.on_vp9_packet(2, 0, false, 0, 0x44, false).0);
    }

    #[test]
    fn source_end_flag_downshifts_without_keyframe_and_up_requires_u_begin() {
        let now = Instant::now();
        let mut d = DownTrack::new(
            DownTrackSpec {
                strip_packet_trailer: false,
                subscriber: "PA_s".into(),
                publisher: "PA_p".into(),
                track_sid: "TR_v".into(),
                stream_id: "s".into(),
                settings: TrackSettings::default(),
                adaptive_stream: false,
            },
            TrackKind::Video,
            2,
            false,
            "video/VP9",
            now,
        );
        d.target = 2;
        assert!(matches!(
            d.on_vp9_frame(2, 0, true, 2, false, true),
            Forward::Send { .. }
        ));
        d.on_vp9_frame(2, 2, false, 2, true, true);
        assert_eq!(d.forwarded_temporal_cap(), 2);
        d.on_vp9_frame(2, 0, false, 0, false, true);
        assert_eq!(
            d.forwarded_temporal_cap(),
            0,
            "fixed Go downshift uses E, not a future keyframe"
        );
        d.on_vp9_frame(2, 2, false, 2, false, true);
        assert_eq!(
            d.forwarded_temporal_cap(),
            0,
            "non-U packet cannot raise the decode target"
        );
        assert_eq!(
            d.vp9_forwarded_spatial_cap(2),
            1,
            "lower spatial T2 components still forwarded under the original lexicographic rule"
        );
        d.on_vp9_frame(2, 2, false, 2, true, true);
        assert_eq!(
            d.forwarded_temporal_cap(),
            2,
            "actual U+B packet resumes temporal layer"
        );
        d.target = 0;
        d.on_vp9_frame(2, 0, false, 0, false, true);
        assert_eq!(d.current, 0);
        assert_eq!(d.on_vp9_frame(0, 2, false, 0, false, true), Forward::Drop);
    }

    /// Fixed Go RTPMunger: upstream sequence numbers never received stay a gap
    /// downstream; SFU-dropped packets and source switches do not.
    #[test]
    fn upstream_gaps_are_preserved_but_sfu_drops_and_switches_are_not() {
        let now = Instant::now();
        let mut d = DownTrack::new(
            DownTrackSpec {
                strip_packet_trailer: false,
                subscriber: "PA_s".into(),
                publisher: "PA_p".into(),
                track_sid: "TR_v".into(),
                stream_id: "s".into(),
                settings: TrackSettings::default(),
                adaptive_stream: false,
            },
            TrackKind::Video,
            0,
            false,
            "video/VP8",
            now,
        );
        let q: Option<str0m::media::Rid> = Some("q".into());
        let f: Option<str0m::media::Rid> = Some("f".into());
        const PT: Pt = Pt::new_with_value(96);
        // Nothing forwarded yet: frames of no source do not start tracking.
        d.observe_source_seq(q, PT, 1, 3, false, false);
        assert_eq!((d.seq_source, d.pending_seq_gap), (None, 0));
        // First forwarded frame starts tracking without a gap.
        d.observe_source_seq(q, PT, 10, 12, true, true);
        assert_eq!((d.seq_source, d.pending_seq_gap), (Some(((q, PT), 12)), 0));
        // Contiguous frame: no gap.
        d.observe_source_seq(q, PT, 13, 14, true, false);
        assert_eq!(d.pending_seq_gap, 0);
        // 15..=19 lost upstream.
        d.observe_source_seq(q, PT, 20, 21, true, false);
        assert_eq!(d.pending_seq_gap, 5);
        d.pending_seq_gap = 0; // consumed by the write
        // A frame the SFU drops (temporal filtering) moves the position: no gap for it.
        d.observe_source_seq(q, PT, 22, 23, false, false);
        d.observe_source_seq(q, PT, 24, 24, true, false);
        assert_eq!(d.pending_seq_gap, 0);
        // A gap before a dropped frame is still upstream loss (Go munges, then PacketDropped).
        d.observe_source_seq(q, PT, 27, 27, false, false);
        d.observe_source_seq(q, PT, 28, 28, true, false);
        assert_eq!(d.pending_seq_gap, 2);
        d.pending_seq_gap = 0;
        // Duplicates and older frames change nothing.
        d.observe_source_seq(q, PT, 20, 21, true, false);
        assert_eq!((d.seq_source, d.pending_seq_gap), (Some(((q, PT), 28)), 0));
        // Frames of another simulcast layer are ignored until it becomes the source.
        d.observe_source_seq(f, PT, 500, 505, false, false);
        assert_eq!(d.seq_source, Some(((q, PT), 28)));
        // Switching source (SetLastSnTs / UpdateSnTsOffsets) continues without a gap.
        d.observe_source_seq(f, PT, 900, 903, true, true);
        assert_eq!((d.seq_source, d.pending_seq_gap), (Some(((f, PT), 903)), 0));
        // Resume after a pause on the same source: no gap either.
        d.observe_source_seq(f, PT, 2000, 2001, true, true);
        assert_eq!(
            (d.seq_source, d.pending_seq_gap),
            (Some(((f, PT), 2001)), 0)
        );
        // A half-sequence-space jump is a source restart, not loss.
        d.observe_source_seq(f, PT, 2001 + 40_000, 2001 + 40_001, true, false);
        assert_eq!(d.pending_seq_gap, 0);

        // A backup codec on the same rid is another upstream stream: no gap across it.
        d.observe_source_seq(f, PT, 2002, 2002, true, false);
        let backup = Pt::new_with_value(98);
        assert!(
            !d.observe_source_seq(f, backup, 7, 7, true, false),
            "new source"
        );
        assert_eq!(
            (d.seq_source, d.pending_seq_gap),
            (Some(((f, backup), 7)), 0)
        );
        // Continuing the same source reports it, so an undeliverable frame can be
        // counted as a gap (Go wrote it into a transport that could not deliver it).
        assert!(d.observe_source_seq(f, backup, 8, 9, true, false));
        // Stopping forwarding clears tracking.
        d.stop_forwarding();
        assert_eq!((d.seq_source, d.pending_seq_gap), (None, 0));
    }
}
