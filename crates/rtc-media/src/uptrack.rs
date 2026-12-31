//! A published (upstream) track: bound remote media on a publisher transport.

use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use rtc_core::config::PliThrottle;
use rtc_core::ids::{ParticipantSid, TrackSid, TransportId};
use rtc_core::media_api::PublishedTrackSpec;
use rtc_core::model::{TrackKind, TrackSource, VideoLayer, VideoQuality};
use str0m::media::{MediaTime, Mid, Rid};

use crate::audio_level::{AudioLevel, AudioLevelParams};
use crate::dynacast::Dynacast;
use crate::layers;
use crate::quality::Scorer;

/// A layer counts as available while frames arrived within this window (a coarse
/// stand-in for upstream's stream tracker, §2.4).
const LAYER_AVAILABLE_WINDOW: Duration = Duration::from_millis(1500);
static COST_GENERATION: AtomicU64 = AtomicU64::new(1);

fn next_cost_generation() -> u64 {
    COST_GENERATION.fetch_add(1, Ordering::Relaxed)
}

/// `MediaTrackReceiver.GetTemporalLayerForSpatialFps`: the first temporal layer whose
/// measured rate covers 90% of the request, otherwise `buffer.DefaultMaxLayerTemporal` (3)
/// — a constant, so it can name a layer one past the track's declared list.
fn temporal_layer_for_spatial_fps(rates: [f32; 4], fps: u32) -> u8 {
    let request = fps as f32 * 0.9_f32;
    rates
        .iter()
        .position(|rate| request <= *rate)
        .map_or(3, |layer| layer as u8)
}

/// `StreamTracker.BitrateTemporalCumulative` (`streamtracker.go:233-260`): every
/// measured temporal cell carries the cells below it, and the first unmeasured cell
/// clears everything above it, because a stream cannot forward a higher temporal layer
/// of a gap it never saw.
fn temporal_cumulative(raw: [u64; 4]) -> [u64; 4] {
    let mut column = raw;
    for i in (1..column.len()).rev() {
        if column[i] != 0 {
            column[i] = column[..i]
                .iter()
                .fold(column[i], |sum, lower| sum.saturating_add(*lower));
        }
    }
    if let Some(first_zero) = column.iter().position(|&rate| rate == 0) {
        for rate in &mut column[first_zero..] {
            *rate = 0;
        }
    }
    column
}

#[derive(Default, Clone)]
pub(crate) struct LayerStat {
    pub last_seen: Option<Instant>,
    /// Actual rid seen for this spatial layer (used for PLI targeting).
    pub rid: Option<Rid>,
    window_bytes: u64,
    /// `StreamTracker.bytesForBitrate`: the same window split by temporal layer,
    /// which is what makes a spatial layer a ladder instead of one price.
    window_bytes_t: [u64; 4],
    dd_window_bytes: [u64; 4],
    dd_bitrates: [u64; 4],
    /// Bitrate of the last complete measurement window (bps).
    pub bitrate_bps: u64,
    /// Per-temporal rates of the last complete window for a non-dependency-
    /// descriptor stream, before Go's cumulative prefix is applied.
    bitrate_bps_t: [u64; 4],
    last_pli: Option<Instant>,
}

impl LayerStat {
    fn reset_bitrate(&mut self) {
        self.window_bytes = 0;
        self.window_bytes_t = [0; 4];
        self.dd_window_bytes = [0; 4];
        self.dd_bitrates = [0; 4];
        self.bitrate_bps = 0;
        self.bitrate_bps_t = [0; 4];
    }
}

#[cfg(test)]
impl LayerStat {
    pub(crate) fn last_pli(&self) -> Option<Instant> {
        self.last_pli
    }

    pub(crate) fn clear_last_pli(&mut self) {
        self.last_pli = None;
    }
}

#[derive(Clone, Debug, Default)]
pub(crate) struct IngressWindow {
    source_id: u64,
    rid: Option<Rid>,
    baseline: (u64, u64, u64),
    latest: Option<(u64, u64, u64)>,
}

impl IngressWindow {
    #[cfg(test)]
    pub(crate) fn source_and_span(&self) -> (u64, u64) {
        (self.source_id, self.latest.unwrap_or(self.baseline).0)
    }

    fn sample(&mut self) -> Option<(u64, u64, u64)> {
        let current @ (expected, received, padding) = self.latest.take()?;
        let (prev_expected, prev_received, prev_padding) =
            std::mem::replace(&mut self.baseline, current);
        let span = expected.saturating_sub(prev_expected);
        // A zero-span Go delta carries no packet counters. Oversized
        // windows still advance the snapshot but contribute no sample.
        if span == 0 {
            return Some((0, 0, 0));
        }
        if span > 65536 {
            return None;
        }
        let lost = span.saturating_sub(received.saturating_sub(prev_received));
        let padding = padding.saturating_sub(prev_padding);
        Some((span.max(padding), padding, lost))
    }
}

pub(crate) struct UpTrack {
    pub media_sizes: crate::video_dimensions::VideoDimensions,
    /// Fixed Go StreamTrackerManager packet trackers per simulcast layer
    /// (non-SVC video): layer availability for allocation and switching.
    trackers: [crate::stream_tracker::PacketTracker; 3],
    frame_trackers: [Option<crate::stream_tracker::FrameTracker>; 3],
    /// `StreamTrackerManager.maxExpectedLayer`: raising it resets the newly
    /// expected trackers so their next packet makes them available at once.
    max_expected: i32,
    quality_polled_at: Option<Instant>,
    last_available_spatial: i32,
    max_layer_changes: Vec<i32>,
    /// Set once the packet trackers are fed (non-DD simulcast/single-stream video).
    /// Descriptor-driven sources keep their own availability path: fixed Go uses
    /// StreamTrackerDependencyDescriptor for them, not the packet tracker.
    packet_tracked: bool,
    /// Last polled (primary SSRC, cumulative media packets) per layer.
    tracker_counts: [Option<(u32, u64)>; 3],
    /// Configured packet tracker per layer (`None`: no tracker for that layer).
    tracker_specs: Option<rtc_core::config::VideoStreamTrackers>,
    tracker_polled_at: Option<Instant>,
    pub sid: TrackSid,
    pub publisher: ParticipantSid,
    pub transport: TransportId,
    pub mid: Mid,
    pub kind: TrackKind,
    pub spec: PublishedTrackSpec,
    pub mime: String,
    /// `a=simulcast` send rids from the offer, `~` stripped, offer order.
    pub sdp_rids: Vec<String>,
    /// Layers with presence-aware spatial/rid (§1.2). Empty for audio.
    pub layers: Vec<VideoLayer>,
    /// RID receiver bindings are codec-specific, including a first packet whose
    /// MIME differs from the SDP preference before a complete frame starts it.
    receiver_layers: std::collections::HashMap<String, Vec<VideoLayer>>,
    pub started: bool,
    pub muted: bool,
    pub stats: [LayerStat; 3],
    // Per upstream encoding, independent of subscriber layer-lock requests.
    seeders: [KeyframeSeeder; 3],
    window_start: Instant,
    temporal_sample_at: Instant,
    cost_completed_at: [Option<Instant>; 3],
    bitrate_intervals: Option<[Option<Duration>; 3]>,
    bitrate_started_at: [Option<Instant>; 3],
    dd_bitrate_aggregated: bool,
    ordinary_av1_base: bool,
    dd_active_spatial: Option<usize>,
    bitrate_report_pending: bool,
    bitrate_price_pending: bool,
    layer_change_at: Option<Instant>,
    cost_generation: u64,
    pub(crate) max_seen_temporal: Option<i32>,
    /// Highest SVC tracker registered on this source, including idle layers.
    pub(crate) svc_published: Option<usize>,
    /// Down track slab indices subscribed to this track.
    pub subscribers: Vec<usize>,
    pub audio_level: Option<AudioLevel>,
    pub dynacast: Option<Dynacast>,
    pub sender_opus_fec: bool,
    pub scorer: Scorer,
    /// Ingress sequence and reception counters per RID.
    pub ingress_packets: Vec<IngressWindow>,
    pub stopped_reported: bool,
    pub svc: bool,
    pub av1: crate::av1::Receiver,
    svc_base_rate: crate::svc::TemporalRate,
    pub(crate) av1_packets: crate::av1::PacketReceiver,
    av1_packet_t0_time: Option<MediaTime>,
    pub(crate) dd_source: crate::dd_fallback::Source,
    pub(crate) publisher_reports: [Option<(str0m::rtp::rtcp::SenderInfo, Instant)>; 3],
    pub(crate) one_dd: crate::one_dd_forward::Sources,
    pub(crate) source_rates: crate::temporal_packet::Receivers,
    /// RFC 2198 blocks captured from this publication's raw inbound packets, keyed by
    /// RTP timestamp and the sequence number that carried each, for verbatim forwarding.
    pub(crate) red_chain: crate::red_chain::RedChains,
}

#[derive(Default)]
struct KeyframeSeeder {
    // ReceiverBase.setupBuffer selects the PLI interval once at binding.
    // A retained RID can move to another spatial index on a later offer.
    bound_layer: Option<usize>,
    // Keep the receive stream address across stats resets. A missing RID
    // in str0m's writer matches any stream on the MID.
    rid: Option<Rid>,
    window: Option<(Instant, Instant)>,
}

impl KeyframeSeeder {
    fn start(&mut self, now: Instant) {
        self.window = Some((now + Duration::from_secs(1), now + Duration::from_secs(30)));
    }

    fn due(&mut self, now: Instant) -> bool {
        let Some((next, end)) = self.window else {
            return false;
        };
        if now >= end {
            self.window = None;
            return false;
        }
        if now < next {
            return false;
        }
        // Skip missed ticks instead of sending a burst after a delayed poll.
        let ticks = now.duration_since(next).as_secs() + 1;
        self.window = Some((next + Duration::from_secs(ticks), end));
        true
    }
}

impl UpTrack {
    pub(crate) fn source_bitrate(&self, rid: Option<Rid>) -> u32 {
        let spatial = self.spatial_for_rid(rid);
        self.layers.iter().find(|layer| layer.spatial_layer == spatial)
            .map_or(0, |layer| layer.bitrate)
    }

    pub(crate) fn observe_seed_frame(&mut self, rid: Option<Rid>, key: bool, now: Instant) {
        if self.kind != TrackKind::Video {
            return;
        }
        let layer = self.reference_report_layer(rid).clamp(0, 2) as usize;
        let seeder = &mut self.seeders[layer];
        if key {
            seeder.window = None;
        } else if seeder.bound_layer.is_none() {
            seeder.start(now);
        }
        seeder.bound_layer.get_or_insert(layer);
        seeder.rid = rid;
    }

    pub(crate) fn update_video_seeding(
        &mut self,
        rid: Option<Rid>,
        first_binding: bool,
        dd_restart: bool,
        now: Instant,
    ) {
        // Pending DD feedback may predate publication binding. Binding
        // already starts the seeder and must also reset the old clock and PLI.
        if first_binding {
            self.bind_video_source(rid, now);
        } else if dd_restart {
            self.seed_after_dd_restart(rid, now);
        }
    }

    pub(crate) fn bind_video_source(&mut self, rid: Option<Rid>, now: Instant) {
        // A replacement SSRC gets a new Go buffer even on an unchanged RID.
        // Its first PLI must not inherit the previous buffer's throttle.
        let layer = self.tracker_spatial(rid) as usize;
        // Reports belong to the buffer generation, even when the new
        // source reuses the SSRC and starts at a lower RTP timestamp.
        let reference = self.reference_report_layer(rid).clamp(0, 2) as usize;
        self.publisher_reports[reference] = None;
        self.one_dd.clear_layer_reports(layer);
        self.stats[reference].last_pli = None;
        self.seeders[reference] = KeyframeSeeder::default();
        self.observe_seed_frame(rid, false, now);
    }

    pub(crate) fn seed_after_dd_restart(&mut self, rid: Option<Rid>, now: Instant) {
        let layer = self.reference_report_layer(rid).clamp(0, 2) as usize;
        // BufferBase starts a new seeder whenever a DD restart loses its
        // structure, even before a complete frame or a dynacast update.
        let seeder = &mut self.seeders[layer];
        seeder.rid = rid;
        seeder.bound_layer.get_or_insert(layer);
        seeder.start(now);
    }

    pub(crate) fn seed_deadline(&self) -> Option<Instant> {
        self.seeders.iter().filter_map(|s| s.window.map(|w| w.0)).min()
    }

    pub(crate) fn seed_due(&mut self, layer: usize, now: Instant) -> bool {
        self.seeders[layer].due(now)
    }

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        spec: PublishedTrackSpec,
        publisher: ParticipantSid,
        transport: TransportId,
        mid: Mid,
        kind: TrackKind,
        mime: String,
        sdp_rids: Vec<String>,
        audio: &AudioLevelParams,
        pause_delay: Duration,
        now: Instant,
    ) -> Self {
        let mut t = Self {
            media_sizes: Default::default(),
            trackers: crate::stream_tracker::VIDEO.map(crate::stream_tracker::PacketTracker::new),
            frame_trackers: [None; 3],
            max_expected: layers::MAX_SPATIAL,
            quality_polled_at: None,
            last_available_spatial: -1,
            max_layer_changes: Vec::new(),
            packet_tracked: false,
            tracker_counts: [None; 3],
            tracker_specs: None,
            tracker_polled_at: None,
            sid: spec.sid.clone(),
            publisher,
            transport,
            mid,
            kind,
            mime: mime.clone(),
            sdp_rids,
            layers: Vec::new(),
            receiver_layers: Default::default(),
            started: false,
            muted: spec.muted,
            stats: Default::default(),
            seeders: Default::default(),
            window_start: now,
            temporal_sample_at: now,
            cost_completed_at: [None; 3],
            bitrate_intervals: None,
            bitrate_started_at: [None; 3],
            dd_bitrate_aggregated: false,
            ordinary_av1_base: false,
            dd_active_spatial: None,
            bitrate_report_pending: false,
            bitrate_price_pending: false,
            layer_change_at: None,
            cost_generation: next_cost_generation(),
            max_seen_temporal: None,
            svc_published: None,
            subscribers: Vec::new(),
            audio_level: None,
            dynacast: None,
            sender_opus_fec: false,
            scorer: Scorer::started(&mime, now),
            ingress_packets: Vec::new(),
            stopped_reported: false,
            svc: false,
            av1: Default::default(),
            svc_base_rate: Default::default(),
            av1_packets: Default::default(),
            av1_packet_t0_time: None,
            dd_source: Default::default(),
            publisher_reports: [None; 3],
            one_dd: Default::default(),
            source_rates: Default::default(),
            red_chain: Default::default(),
            spec,
        };
        if kind == TrackKind::Audio && matches!(t.spec.source, TrackSource::Microphone) {
            t.audio_level = Some(AudioLevel::new(audio));
        }
        if kind == TrackKind::Video {
            t.dynacast = Some(Dynacast::new(
                crate::codecs::dynacast_codec_name(&mime),
                pause_delay,
                now,
                t.muted,
            ));
        }
        t.rebuild_layers(now);
        t.refresh_expected_from_layers(true);
        t.scorer.set_muted(t.muted, now);
        t
    }

    /// TrackRemoteFromSdp fixes the audio receiver's codec before RTP.
    /// A RED chain and its decoded Opus frames share that identity.
    pub(crate) fn has_bound_audio_codec(&self) -> bool {
        self.kind == TrackKind::Audio && !self.mime.is_empty()
    }

    /// AddReceiver checks the actual video codec before creating a receiver.
    /// An established stream handles subsequent codec changes separately.
    pub(crate) fn accepts_initial_codec(&self, mime: &str) -> bool {
        self.started
            || self.kind != TrackKind::Video
            || crate::codecs::receiver_priority(&self.spec.codecs, mime).is_some()
    }

    pub(crate) fn declared_layers(&self, mime: &str) -> &[VideoLayer] {
        crate::codecs::receiver_priority(&self.spec.codecs, mime)
            .and_then(|index| self.spec.codecs.get(index))
            .map(|c| c.layers.as_slice())
            .filter(|layers| !layers.is_empty())
            .unwrap_or(&self.spec.layers)
    }

    fn layers_for_mime(&self, mime: &str) -> Vec<VideoLayer> {
        let mut l = self.declared_layers(mime).to_vec();
        if l.is_empty() {
            l = layers::synthesize_layers(&self.sdp_rids);
        }
        layers::rewrite_layers(&mut l, &self.sdp_rids);
        l
    }

    fn retain_layer_ssrcs(l: &mut [VideoLayer], previous: &[VideoLayer]) {
        // The observed RTP SSRC binding is sticky metadata (first-SSRC-wins, like
        // upstream SetLayerSsrcsForRid); synthesized layers carry ssrc=0, so carry
        // the bound SSRC/RTX across a rebuild instead of dropping it.
        // Both lists are stably sorted; consume each duplicate binding only once.
        let mut previous = previous.iter().peekable();
        for new in l.iter_mut() {
            while previous.peek().is_some_and(|old| old.quality < new.quality) {
                previous.next();
            }
            if let Some(old) = previous.next_if(|old| old.quality == new.quality) {
                if new.ssrc == 0 {
                    new.ssrc = old.ssrc;
                }
                if new.repair_ssrc == 0 {
                    new.repair_ssrc = old.repair_ssrc;
                }
            }
        }
    }

    /// Layers from the observed codec's spec, rewritten with the actual SDP rids.
    pub(crate) fn rebuild_layers(&mut self, now: Instant) {
        if self.kind != TrackKind::Video {
            self.layers.clear();
            return;
        }
        let mut l = self.layers_for_mime(&self.mime);
        if self.sdp_rids.is_empty() {
            // Preserve the existing no-RID receiver carry-over semantics.
            Self::retain_layer_ssrcs(&mut l, &self.layers);
        } else if let Some(previous) = self.receiver_layers.get(&self.mime.to_ascii_lowercase()) {
            Self::retain_layer_ssrcs(&mut l, previous);
        }
        // Bitrate/dimension metadata can change without changing the encoding
        // identity. Only actual RID/spatial/SSRC bindings invalidate history.
        let same_mapping = self.layers.len() == l.len()
            && self.layers.iter().zip(&l).all(|(old, new)| {
                old.quality == new.quality
                    && old.spatial_layer == new.spatial_layer
                    && old.rid == new.rid
                    && old.ssrc == new.ssrc
                    && old.repair_ssrc == new.repair_ssrc
            });
        if !same_mapping {
            // Go UpdateTrackInfo leaves surviving trackers running. Keep both
            // the last report and the partial interval for unchanged RIDs.
            if l.len() > self.layers.len() && !self.sdp_rids.is_empty()
                && self.rate_is_per_encoding(None) && !self.dd_bitrate_aggregated
            {
                self.cost_generation = next_cost_generation();
                for slot in 0..self.stats.len() {
                    let retained = self.layers.iter().any(|old| {
                        old.spatial_layer == slot as i32 && !old.rid.is_empty()
                            && l.iter().any(|new| {
                                old.spatial_layer == new.spatial_layer && old.rid == new.rid
                                    && old.ssrc == new.ssrc && old.repair_ssrc == new.repair_ssrc
                            })
                    });
                    if !retained {
                        self.stats[slot].reset_bitrate();
                        self.cost_completed_at[slot] = None;
                        self.bitrate_started_at[slot] = None;
                    }
                }
                self.update_layer_quality(now);
            } else {
                self.reset_cost_measurements(now);
            }
        }
        self.layers = l;
        self.remember_receiver_layers();
    }

    // StreamTrackerManager.maxExpectedLayerFromTrackInfoLocked. Use the
    // receiver's normalized spatial indices, including sparse quality sets.
    // Metadata alone must not raise a live dynacast limit.
    fn refresh_expected_from_layers(&mut self, fresh_receiver: bool) {
        if self.kind != TrackKind::Video {
            return;
        }
        let ceiling = self.layers
            .iter()
            .map(|layer| layer.spatial_layer)
            .max()
            .unwrap_or(layers::INVALID_SPATIAL)
            .clamp(layers::INVALID_SPATIAL, layers::MAX_SPATIAL);
        if fresh_receiver || ceiling < self.max_expected {
            self.max_expected = ceiling;
        }
    }

    fn remember_receiver_layers(&mut self) {
        if !self.sdp_rids.is_empty() {
            self.receiver_layers
                .insert(self.mime.to_ascii_lowercase(), self.layers.clone());
        }
    }

    /// Registration is metadata only: never select/start a codec receiver or
    /// advance frame, keyframe, tracker, or forwarding state here.
    pub(crate) fn publication_receiver_layers(
        &mut self,
        mime: &str,
        receiver: Option<(Rid, u32, u32)>,
        primary_ssrc: u32,
    ) -> Option<Vec<VideoLayer>> {
        // Go SetLayerSsrcsForRid maps a non-simulcast receiver to layer zero.
        // A missing negotiated RID must never claim that layer.
        let (rid, ssrc, repair_ssrc) = match receiver {
            Some((rid, primary, repair)) if !self.sdp_rids.is_empty() => (Some(rid), primary, repair),
            None if self.sdp_rids.is_empty() => (None, primary_ssrc, 0),
            _ => return None,
        };
        if self.kind != TrackKind::Video || ssrc == 0 {
            return None;
        }
        // Go checks codecPriority before binding layer SSRCs. Still let the
        // caller report the packet so the room can release an invalid AddTrack.
        if crate::codecs::receiver_priority(&self.spec.codecs, mime).is_none() {
            return None;
        }
        if self.mime.eq_ignore_ascii_case(mime) {
            self.observe_layer_ssrc(self.spatial_for_rid(rid), ssrc, repair_ssrc);
            return Some(self.layers.clone());
        }
        let mut layers = self.layers_for_mime(mime);
        let key = mime.to_ascii_lowercase();
        if let Some(previous) = self.receiver_layers.get(&key) {
            Self::retain_layer_ssrcs(&mut layers, previous);
        }
        let spatial = rid.map_or(0, |rid| layers::spatial_for_rid(&layers, &rid));
        Self::bind_layer_ssrc(&mut layers, spatial, ssrc, repair_ssrc);
        self.receiver_layers.insert(key, layers.clone());
        Some(layers)
    }

    pub(crate) fn detected_source_restart(
        &mut self,
        rid: Option<Rid>,
        audio: &AudioLevelParams,
        now: Instant,
    ) {
        // A detected discontinuity restarts only the detecting BufferBase.
        // Sibling buffers keep their sender clocks, PLI throttle and seeder.
        let restarted = self.reference_report_layer(rid).clamp(0, 2) as usize;
        self.publisher_reports[restarted] = None;
        self.one_dd.clear_layer_reports(self.tracker_spatial(rid) as usize);
        for (layer, stat) in self.stats.iter_mut().enumerate() {
            // RemoveAllTrackers clears availability, not the receiver's
            // published RID history used by a subscriber acquiring a layer.
            let last_pli = stat.last_pli;
            *stat = LayerStat {
                rid: stat.rid,
                ..Default::default()
            };
            if layer != restarted {
                stat.last_pli = last_pli;
            }
        }
        if self.kind == TrackKind::Video {
            // ReceiverBase.restartInternal removes every layer tracker. Keep
            // StreamRx cumulative counts so idle RIDs cannot replay old traffic.
            self.reset_stream_trackers();
            self.refresh_expected_from_layers(true);
            self.tracker_polled_at = None;
            self.layer_change_at = Some(now);
        }
        let seeder = &mut self.seeders[restarted];
        if seeder.bound_layer.is_some() {
            seeder.start(now);
        }
        // A restarted publisher can reuse both timestamp and sequence number.
        // Never attribute a previous generation's RED chain to the new frame.
        self.red_chain = Default::default();
        self.ingress_packets.retain(|window| window.rid != rid);
        self.reset_cost_measurements(now);
        // BufferBase recreates the DD parser on an RTP source restart.
        // Only a descriptor timeout within one source retains its frame cycle.
        self.reset_video_source();
        if self.audio_level.is_some() {
            self.audio_level = Some(AudioLevel::new(audio));
        }
    }

    fn reset_receiver_measurements(&mut self, now: Instant) {
        self.max_seen_temporal = None;
        self.svc_published = None;
        for stat in &mut self.stats {
            stat.rid = None;
        }
        self.temporal_sample_at = now;
        self.reset_cost_measurements(now);
    }

    // StreamTrackerManager.RemoveAllTrackers drops live prices, but its
    // one-second reporter and published spatial and temporal ceilings survive.
    // Recovery ranking uses those ceilings even before new reports arrive.
    fn reset_cost_measurements(&mut self, now: Instant) {
        self.dd_bitrate_aggregated = false;
        self.ordinary_av1_base = false;
        self.update_layer_quality(now);
        self.reset_bitrate_epoch(now);
    }

    fn reset_bitrate_epoch(&mut self, now: Instant) {
        self.cost_generation = next_cost_generation();
        self.cost_completed_at = [None; 3];
        self.bitrate_started_at = [None; 3];
        self.dd_active_spatial = None;
        self.bitrate_report_pending = false;
        self.bitrate_price_pending = false;
        self.window_start = now;
        for layer in &mut self.stats {
            layer.reset_bitrate();
        }
    }

    pub(crate) fn update_spec(&mut self, spec: PublishedTrackSpec, now: Instant) {
        self.spec = spec;
        self.rebuild_layers(now);
        self.refresh_expected_from_layers(false);
    }

    fn reset_video_source(&mut self) {
        self.svc = false;
        self.av1 = Default::default();
        self.svc_base_rate = Default::default();
        self.av1_packets = Default::default();
        self.dd_source = Default::default();
        self.av1_packet_t0_time = None;
    }

    /// A re-offer may replace the RTP receiver without changing its MID.
    pub(crate) fn renegotiate_receiver(&mut self, rids: Vec<String>, replaced: bool, now: Instant) {
        self.prepare_receiver(replaced, &rids, now);
        self.sdp_rids = rids;
        self.rebuild_layers(now);
        self.refresh_expected_from_layers(replaced);
    }

    fn prepare_receiver(&mut self, new_receiver: bool, rids: &[String], now: Instant) {
        if new_receiver {
            // Check the new receiver's first payload against the publication
            // again. The logical track's codec regression decision stays sticky.
            self.started = false;
            // The ingress counters and DD structures belong to the old RTP
            // receiver even when the publication SID and codec are unchanged.
            self.ingress_packets.clear();
            // Each replacement WebRTCReceiver starts fresh ConnectionStats.
            // A retained receiver keeps its loss history across ordinary offers.
            self.scorer = Scorer::started(&self.mime, now);
            self.scorer.set_muted(self.muted, now);
            if let Some(level) = &mut self.audio_level {
                level.reset_source();
            }
            // A new Go receiver owns fresh buffers (RID and PLI throttle)
            // and a new tracker manager, even if the RID list is identical.
            self.stats = Default::default();
            self.reset_stream_trackers();
            self.tracker_counts = [None; 3];
            self.tracker_polled_at = None;
            self.packet_tracked = false;
            self.layer_change_at = None;
            self.reset_video_source();
        }
        if new_receiver || self.sdp_rids != rids {
            // GetSpatialLayerForRid uses normalized RID order. A re-offer
            // can reorder the SDP list without changing any receive buffer.
            let previous = layers::rid_space_from_sdp(&self.sdp_rids);
            let next = layers::rid_space_from_sdp(rids);
            if !new_receiver && previous == next {
                return;
            }
            // An additional simulcast encoding does not replace its siblings.
            // Never carry a clock or DD parser into a newly occupied slot.
            if !new_receiver && !self.sdp_rids.is_empty() && self.rate_is_per_encoding(None) {
                let from = std::array::from_fn(|slot| {
                    previous.iter().position(|rid| {
                        !rid.is_empty() && rid == &next[slot] && !next[..slot].contains(rid)
                    })
                });
                let last_pli = self.stats.each_ref().map(|stat| stat.last_pli);
                let published = self.stats.each_ref().map(|stat| stat.rid);
                for (slot, old) in from.into_iter().enumerate() {
                    if old == Some(slot) {
                        continue;
                    }
                    // A new spatial tracker needs fresh packets, even when
                    // its receive buffer already has a valid sender clock.
                    if self.layer_available(slot as i32, now) {
                        self.layer_change_at.get_or_insert(now);
                    }
                    self.cost_completed_at[slot] = None;
                    self.bitrate_started_at[slot] = None;
                    self.stats[slot] = Default::default();
                    self.stats[slot].last_pli = old.and_then(|i| last_pli[i]);
                    self.stats[slot].rid = old.and_then(|i| published[i]);
                    self.trackers[slot].reset();
                    if let Some(tracker) = &mut self.frame_trackers[slot] {
                        tracker.reset();
                    }
                }
                layers::remap_buffers(&mut self.tracker_counts, from);
                layers::remap_buffers(&mut self.seeders, from);
                layers::remap_buffers(&mut self.publisher_reports, from);
                self.one_dd.remap_buffers(from);
                self.source_rates.remap_buffers(from);
            } else {
                self.publisher_reports = [None; 3];
                self.seeders = Default::default();
                self.one_dd = Default::default();
                self.source_rates = Default::default();
            }
            self.media_sizes = Default::default();
            self.red_chain = Default::default();
            if new_receiver {
                self.reset_receiver_measurements(now);
            } else if self.sdp_rids.is_empty() || !self.rate_is_per_encoding(None)
                || self.dd_bitrate_aggregated
            {
                self.reset_cost_measurements(now);
            }
        }
    }

    pub(crate) fn rebind_source(
        &mut self,
        transport: TransportId,
        mid: Mid,
        rids: Vec<String>,
        mime: &str,
        spec: PublishedTrackSpec,
        now: Instant,
    ) {
        let new_receiver = self.transport != transport
            || self.mid != mid
            || crate::transport::removes_rid(&self.sdp_rids, &rids);
        self.prepare_receiver(new_receiver, &rids, now);
        self.transport = transport;
        self.mid = mid;
        self.sdp_rids = rids;
        self.stopped_reported = false;
        self.set_mime(mime, now);
        self.update_spec(spec, now);
        if new_receiver {
            self.refresh_expected_from_layers(true);
        }
    }

    /// Record the RFC 2198 block an inbound RED packet carried, keyed by its RTP
    /// timestamp and wire sequence number. Called from the raw packet tap, which str0m
    /// emits before the corresponding frame.
    pub(crate) fn note_red_chain(&mut self, timestamp: u32, seq: u16, chain: &[u8]) {
        self.red_chain.note(timestamp, seq, chain);
    }

    /// The published chain for the packet range a delivered frame was built from.
    pub(crate) fn red_chain(&self, timestamp: u32, start: u16, end: u16) -> Option<&Arc<[u8]>> {
        self.red_chain.get(timestamp, start, end)
    }

    pub(crate) fn set_mime(&mut self, mime: &str, now: Instant) {
        if self.mime != mime {
            self.publisher_reports = [None; 3];
            self.seeders = Default::default();
            self.reset_receiver_measurements(now);
            self.last_available_spatial = -1;
            self.max_layer_changes.clear();
            self.mime = mime.to_string();
            self.media_sizes = Default::default();
            self.reset_video_source();
            self.one_dd = Default::default();
            self.source_rates = Default::default();
            self.scorer.set_mime(mime);
            if let Some(d) = &mut self.dynacast {
                d.set_codec(crate::codecs::dynacast_codec_name(mime));
            }
            self.rebuild_layers(now);
        }
    }

    pub(crate) fn spatial_for_rid(&self, rid: Option<Rid>) -> i32 {
        match rid {
            None => 0,
            Some(r) => layers::spatial_for_rid(&self.layers, &r),
        }
    }

    pub(crate) fn observe_repair(&mut self, primary: u32, repair: u32, rid: &str) -> bool {
        let Some(layer) = self.layers.iter_mut().find(|l| l.ssrc == primary) else {
            // A receiver can register before its first complete frame selects
            // the codec. Keep RTX metadata with that receiver until selection.
            return self.receiver_layers.values_mut().flatten()
                .find(|l| l.ssrc == primary)
                .is_some_and(|l| l.bind_repair(primary, repair, rid));
        };
        if !layer.bind_repair(primary, repair, rid) {
            return false;
        }
        self.remember_receiver_layers();
        true
    }

    /// Bind the observed RTP SSRC/RTX to its spatial layer, first-SSRC-wins like
    /// upstream `MediaTrackReceiver.SetLayerSsrcsForRid`: a layer already bound to
    /// a nonzero SSRC is never overridden. Returns true when a binding changed so
    /// the room can refresh `TrackInfo.layers`/`codecs[].layers`.
    pub(crate) fn observe_layer_ssrc(&mut self, spatial: i32, ssrc: u32, repair_ssrc: u32) -> bool {
        if self.kind != TrackKind::Video || ssrc == 0 {
            return false;
        }
        let changed = Self::bind_layer_ssrc(&mut self.layers, spatial, ssrc, repair_ssrc);
        if changed {
            self.remember_receiver_layers();
        }
        changed
    }

    fn bind_layer_ssrc(
        layers: &mut [VideoLayer],
        spatial: i32,
        ssrc: u32,
        repair_ssrc: u32,
    ) -> bool {
        let Some(layer) = layers.iter_mut().find(|l| l.spatial_layer == spatial) else {
            return false;
        };
        if layer.ssrc != 0 {
            return false;
        }
        layer.ssrc = ssrc;
        if repair_ssrc != 0 {
            layer.repair_ssrc = repair_ssrc;
        }
        true
    }

    /// Record frame availability and its cost when no packet path owns the cost.
    pub(crate) fn on_frame(
        &mut self,
        spatial: i32,
        rid: Option<Rid>,
        temporal: usize,
        len: usize,
        now: Instant,
    ) {
        self.observe_frame(spatial, rid, now);
        self.record_bitrate_bytes(spatial, temporal, len, now);
    }

    pub(crate) fn observe_frame(&mut self, spatial: i32, rid: Option<Rid>, now: Instant) {
        if self.svc && (0..=2).contains(&spatial) && self.layer_tracker_configured(spatial as usize) {
            self.svc_published = self.svc_published.max(Some(spatial as usize));
        }
        let s = &mut self.stats[spatial.clamp(0, 2) as usize];
        let resumed = s.last_seen.is_none_or(|last| {
            now.saturating_duration_since(last) > LAYER_AVAILABLE_WINDOW
        });
        s.last_seen = Some(now);
        if rid.is_some() {
            s.rid = rid;
        }
        if resumed && !self.packet_tracked && !self.frame_tracking_eligible() {
            self.update_layer_quality(now);
        }
    }

    // ReceiverBase caches the first tracker per spatial layer. A later AV1
    // descriptor can create DD trackers for other layers, never replace S0.
    pub(crate) fn observe_missing_av1_dd(&mut self) {
        if !self.dd_bitrate_aggregated
            && self.tracker_spec(0).is_some()
            && self.bitrate_intervals.is_some_and(|intervals| intervals[0].is_some())
        {
            self.ordinary_av1_base = true;
        }
    }

    // A descriptor arriving after ordinary S0 registration does not replace
    // that tracker. Only its own packets can start or resume its activity.
    pub(crate) fn ordinary_av1_base(&self) -> bool {
        self.ordinary_av1_base
    }

    fn dd_tracks_layer(&self, spatial: usize) -> bool {
        self.dd_bitrate_aggregated && !(self.ordinary_av1_base && spatial == 0)
    }

    pub(crate) fn record_bitrate_bytes(
        &mut self,
        spatial: i32,
        temporal: usize,
        len: usize,
        now: Instant,
    ) {
        let i = spatial.clamp(0, 2) as usize;
        let record = match self.configured_bitrate_intervals() {
            // Once an aggregate DD worker exists, descriptor-free frames may
            // still be forwarded but do not feed that worker's counters.
            _ if self.dd_tracks_layer(i) => false,
            Some(_) if self.muted => false,
            Some(intervals) => {
                if let Some(interval) = intervals[i] {
                    self.bitrate_started_at[i].get_or_insert(now);
                    self.close_configured_bitrate_window(i, interval, now);
                    true
                } else {
                    false
                }
            }
            None => true,
        };
        if record {
            let s = &mut self.stats[i];
            s.window_bytes = s.window_bytes.saturating_add(len as u64);
            // `StreamTracker.Observe`: the same bytes also land in the temporal
            // cell they were sent at (`bytesForBitrate[temporalLayer] += pktSize`).
            if let Some(bytes) = s.window_bytes_t.get_mut(temporal) {
                *bytes = bytes.saturating_add(len as u64);
            }
        }
    }

    // The MULTIPLE receiver without a DD tracker has one packet
    // counter per spatial layer, all sharing a single RTP stream.
    pub(crate) fn vp9_spatial_packets(&self) -> bool {
        !self.spec.encrypted && !self.dd_bitrate_aggregated
            && self.mime.eq_ignore_ascii_case("video/VP9")
            && matches!(self.declared_layer_mode(&self.mime),
                Some(rtc_core::model::VideoLayerMode::MultipleSpatialLayersPerStream))
    }

    pub(crate) fn ordinary_vp9_bitrate_layer(&self, rid: Option<Rid>) -> Option<i32> {
        if self.spec.encrypted || self.svc || !self.mime.eq_ignore_ascii_case("video/VP9") {
            return None;
        }
        self.one_dd_layer(&self.mime, rid).map(|layer| layer as i32)
    }

    /// SVC bandwidth is cumulative: target S1 needs S0 + S1. All layers
    /// share the same SSRC/RID; request PLI on that stream, never synthetic RIDs.
    pub(crate) fn on_svc_frame(
        &mut self,
        layers: crate::svc::Vp9Layers,
        keyframe: bool,
        time: MediaTime,
        now: Instant,
    ) {
        let packet_cost = self.vp9_spatial_packets();
        if !self.svc && !packet_cost {
            self.reset_cost_measurements(now);
        }
        self.svc = true;
        for (spatial, end) in layers.ends.iter().enumerate() {
            if let Some(end) = end {
                if packet_cost {
                    self.observe_frame(spatial as i32, None, now);
                } else {
                    self.on_frame(spatial as i32, None, layers.temporal as usize, *end, now);
                }
            }
        }
        self.svc_base_rate.observe(layers.temporal, keyframe, time);
    }

    pub(crate) fn on_av1_frame(
        &mut self,
        picture: &crate::av1::Picture,
        time: MediaTime,
        now: Instant,
    ) {
        // Fixed Forwarder.DetermineCodec and ReceiverBase.forwardRTP use the
        // declared codec mode, not the presence of DD, for spatial selection.
        // ONE mode accounts/allocates the whole actual encoding as stream zero;
        // DD can still filter its temporal frames without cutting spatial OBUs.
        let stream_spatial =
            self.spec
                .codecs
                .iter()
                .find(|codec| codec.mime_type.eq_ignore_ascii_case(&self.mime))
                .is_some_and(|codec| {
                    matches!(codec.layer_mode,
                rtc_core::model::VideoLayerMode::OneSpatialLayerPerStream
                | rtc_core::model::VideoLayerMode::OneSpatialLayerPerStreamIncompleteRtcpSr)
                });
        let svc = !stream_spatial;
        if self.svc != svc {
            self.reset_cost_measurements(now);
        }
        self.svc = svc;
        if stream_spatial {
            self.on_frame(
                0,
                None,
                picture.temporal as usize,
                picture.cumulative_bytes(picture.highest as usize),
                now,
            );
        } else {
            for spatial in 0..=picture.highest {
                self.on_frame(
                    spatial,
                    None,
                    picture.temporal as usize,
                    picture.cumulative_bytes(spatial as usize),
                    now,
                );
            }
        }
        self.svc_base_rate
            .observe(picture.temporal, picture.keyframe, time);
    }

    fn declared_layer_mode(&self, mime: &str) -> Option<rtc_core::model::VideoLayerMode> {
        self.spec
            .codecs
            .iter()
            .find(|codec| codec.mime_type.eq_ignore_ascii_case(mime))
            .map(|codec| codec.layer_mode)
    }

    pub(crate) fn publisher_report(&self, ssrc: u32) -> Option<(str0m::rtp::rtcp::SenderInfo, Instant)> {
        self.publisher_reports.iter().flatten().find(|(sr, _)| *sr.ssrc == ssrc).copied()
    }

    pub(crate) fn reference_report_layer(&self, rid: Option<Rid>) -> i32 {
        if matches!(
            self.declared_layer_mode(&self.mime),
            Some(rtc_core::model::VideoLayerMode::MultipleSpatialLayersPerStream)
        ) {
            return 0;
        }
        rid.and_then(|rid| self.layers.iter().find(|layer| layer.rid == *rid))
            .map_or(0, |layer| layer.spatial_layer)
    }

    // ReceiverBase.getBufferLocked only aliases SVC layers to buffer zero
    // for MULTIPLE. An unknown mode with no RID binds just the base buffer.
    pub(crate) fn base_buffer_only(&self) -> bool {
        self.sdp_rids.is_empty()
            && matches!(
                self.declared_layer_mode(&self.mime),
                Some(rtc_core::model::VideoLayerMode::Unrecognized(_))
            )
    }

    pub(crate) fn unrecognized_vp9_layer_mode(&self) -> bool {
        self.mime.eq_ignore_ascii_case("video/VP9")
            && matches!(
                self.declared_layer_mode(&self.mime),
                Some(rtc_core::model::VideoLayerMode::Unrecognized(_))
            )
    }

    pub(crate) fn one_dd_layer(&self, mime: &str, rid: Option<Rid>) -> Option<usize> {
        if mime.eq_ignore_ascii_case("video/vp8")
            || mime.eq_ignore_ascii_case("video/h264")
            || mime.eq_ignore_ascii_case("video/h265")
        {
            return Some(self.tracker_spatial(rid) as usize);
        }
        use rtc_core::model::VideoLayerMode as Mode;
        if !matches!(
            self.declared_layer_mode(mime),
            Some(Mode::OneSpatialLayerPerStream | Mode::OneSpatialLayerPerStreamIncompleteRtcpSr)
        ) {
            return None;
        }
        match rid {
            None => Some(0),
            Some(rid) => self
                .layers
                .iter()
                .find(|layer| layer.rid == *rid)
                .and_then(|layer| usize::try_from(layer.spatial_layer).ok())
                .filter(|layer| *layer < 3),
        }
    }

    pub(crate) fn one_dd_incomplete_sr(&self) -> bool {
        matches!(
            self.declared_layer_mode(&self.mime),
            Some(rtc_core::model::VideoLayerMode::OneSpatialLayerPerStreamIncompleteRtcpSr)
        )
    }

    /// SVC original packets share one DD domain. Declared ONE modes and
    /// independent RID encodings have different forwarding semantics.
    pub(crate) fn uses_av1_original_packets(&self, rid: Option<Rid>) -> bool {
        rid.is_none() && !self.spec.codecs.iter().find(|codec|codec.mime_type.eq_ignore_ascii_case(&self.mime)).is_some_and(|codec|matches!(codec.layer_mode,rtc_core::model::VideoLayerMode::OneSpatialLayerPerStream|rtc_core::model::VideoLayerMode::OneSpatialLayerPerStreamIncompleteRtcpSr))
    }

    // AddDependencyDescriptorTrackers needs interval 0. Without it, Go
    // still calls AddTracker separately for each packet's spatial layer.
    pub(crate) fn independent_dd_trackers(&self) -> bool {
        self.bitrate_intervals.is_some_and(|intervals| intervals[0].is_none())
            && self.av1_packets.is_active()
            && matches!(
                self.declared_layer_mode(&self.mime),
                Some(rtc_core::model::VideoLayerMode::MultipleSpatialLayersPerStream)
            )
    }

    pub(crate) fn on_av1_packet(
        &mut self,
        packet: &crate::av1::PacketParsed,
        time: MediaTime,
        payload_bytes: usize,
        logical_rtp_bytes: usize,
        now: Instant,
    ) {
        let stream_spatial = self
            .spec
            .codecs
            .iter()
            .find(|c| c.mime_type.eq_ignore_ascii_case(&self.mime))
            .is_some_and(|c| {
                matches!(
                    c.layer_mode,
                    rtc_core::model::VideoLayerMode::OneSpatialLayerPerStream
                        | rtc_core::model::VideoLayerMode::OneSpatialLayerPerStreamIncompleteRtcpSr
                )
            });
        let per_spatial_packet = self.unrecognized_vp9_layer_mode()
            || self.independent_dd_trackers()
            || (self.ordinary_av1_base && packet.spatial() == 0);
        let start_dd_bitrate = !stream_spatial
            && !per_spatial_packet
            && self.bitrate_intervals.is_some()
            && !self.dd_bitrate_aggregated;
        if !self.ordinary_av1_base && (self.svc == stream_spatial || start_dd_bitrate) {
            self.reset_cost_measurements(now);
        }
        self.svc = !stream_spatial;
        if packet.temporal() == 0 && self.av1_packet_t0_time != Some(time) {
            self.av1_packet_t0_time = Some(time);
            self.svc_base_rate.observe(0, packet.attached(), time);
        }
        if stream_spatial {
            self.on_frame(0, None, packet.temporal() as usize, payload_bytes, now);
        } else if per_spatial_packet {
            // Ordinary trackers observe only the packet's own layer.
            self.on_frame(
                i32::from(packet.spatial()),
                None,
                packet.temporal() as usize,
                logical_rtp_bytes,
                now,
            );
        } else {
            if start_dd_bitrate {
                self.dd_bitrate_aggregated = true;
                // AddDependencyDescriptorTrackers tries every slot, but AddTracker
                // only raises maxPublishedLayer for registered reporting layers.
                let registered = self.configured_layers().into_iter().rposition(|set| set);
                self.svc_published = self.svc_published.max(registered);
            }
            let tracks_dd_activity = self.tracks_dd_activity();
            if self.dd_bitrate_aggregated {
                // ReceiverBase dispatches Observe through the packet's own
                // spatial tracker. Without it, even a new mask must not start
                // the shared clock or change another layer's availability.
                let source = usize::from(packet.spatial());
                if source >= self.stats.len() || !self.layer_tracker_configured(source) {
                    return;
                }
                let active_spatial = packet
                    .active_spatial_ceiling()
                    .filter(|_| !self.muted && payload_bytes != 0);
                let targets_updated = if tracks_dd_activity {
                    active_spatial.is_some()
                } else {
                    packet.active_targets_updated
                };
                if tracks_dd_activity && let Some(spatial) = active_spatial {
                    let ceiling = Some(spatial.min(self.stats.len() - 1));
                    if self.dd_active_spatial != ceiling {
                        self.dd_active_spatial = ceiling;
                        self.update_layer_quality(now);
                    }
                }
                // The source starts a paused worker to drain existing bytes.
                // After resume, only a fresh target update starts reporting.
                let dd_running = self.bitrate_started_at.iter().enumerate()
                    .any(|(layer, start)| self.dd_tracks_layer(layer) && start.is_some());
                if (start_dd_bitrate && self.muted)
                    || (!self.muted && !dd_running && targets_updated)
                {
                    self.start_dd_bitrate_epoch(now);
                }
                // Rotate every layer before admitting a packet at the boundary.
                // Both timestamps and counters belong to this one DD epoch.
                self.close_due_bitrate_windows(now);
            }
            let intervals = self.configured_bitrate_intervals();
            // Go's DD tracker observes the whole logical RTP packet.
            let mut legacy_counted = [false; 3];
            let mut resumed = false;
            for (spatial, temporal) in packet.cost_targets() {
                if self.ordinary_av1_base && spatial == 0 {
                    continue;
                }
                let Some(layer) = self.stats.get_mut(spatial) else {
                    continue;
                };
                resumed |= !tracks_dd_activity && layer.last_seen.is_none_or(|last| {
                    now.saturating_duration_since(last) > LAYER_AVAILABLE_WINDOW
                });
                layer.last_seen = Some(now);
                if intervals.is_some_and(|intervals| intervals[spatial].is_none()) {
                    continue;
                }
                if self.dd_bitrate_aggregated {
                    if !self.muted
                        && (!tracks_dd_activity || payload_bytes != 0)
                        && let Some(bytes) = layer.dd_window_bytes.get_mut(temporal)
                    {
                        *bytes = bytes.saturating_add(logical_rtp_bytes as u64);
                    }
                } else if !std::mem::replace(&mut legacy_counted[spatial], true) {
                    layer.window_bytes = layer.window_bytes.saturating_add(payload_bytes as u64);
                    if let Some(bytes) = layer.window_bytes_t.get_mut(temporal) {
                        *bytes = bytes.saturating_add(payload_bytes as u64);
                    }
                }
            }
            if resumed {
                self.update_layer_quality(now);
            }
        }
    }

    // ReceiverBase.GetTemporalLayerFpsForSpatial shares buffer zero only
    // for MULTIPLE. A declared layout takes precedence over codec defaults.
    pub(crate) fn rate_is_per_encoding(&self, rid: Option<Rid>) -> bool {
        if let Some(mode) = self.declared_layer_mode(&self.mime) {
            return mode != rtc_core::model::VideoLayerMode::MultipleSpatialLayersPerStream;
        }
        self.mime.eq_ignore_ascii_case("video/vp8")
            || self.mime.eq_ignore_ascii_case("video/h265")
            || rid.is_some()
            || !self.sdp_rids.is_empty()
            || self.source_rates.per_encoding()
    }
    pub(crate) fn temporal_rates(&self, spatial: usize) -> [f32; 4] {
        self.source_rates.rates(spatial)
    }
    pub(crate) fn temporal_per_encoding(&self) -> bool {
        self.source_rates.per_encoding()
    }
    pub(crate) fn svc_temporal_cap_for_spatial(&self, spatial: i32, fps: u32) -> u8 {
        // OFF has no receiver FPS samples. Clamping it to S0 would leave
        // that layer's cap in place on a later update with unspecified FPS.
        if fps == 0 || !(0..=layers::MAX_SPATIAL).contains(&spatial) {
            return layers::MAX_TEMPORAL as u8;
        }
        temporal_layer_for_spatial_fps(self.temporal_rates(spatial as usize), fps)
    }
    /// Layer-0 temporal cap, the entry the temporal-rate tests and the SVC
    /// forward-timing regression drive; forwarding names the spatial layer.
    #[cfg(test)]
    pub(crate) fn svc_temporal_cap(&self, fps: u32) -> u8 {
        if fps == 0 {
            return 3;
        }
        temporal_layer_for_spatial_fps(self.temporal_rates(0), fps)
    }

    pub(crate) fn emit_microphone_change(
        &mut self,
        events: &mut Vec<rtc_core::media_api::MediaEvent>,
        now: Instant,
    ) {
        if let Some(level) = self.audio_level.as_mut().and_then(|a| a.probe_change(now)) {
            events.push(rtc_core::media_api::MediaEvent::MicrophoneLevel {
                track_sid: self.sid.clone(),
                level,
            });
        }
    }

    /// Audio level observation from the RFC 6464 extension (`audio_level` is the
    /// str0m value: negative dBov).
    pub(crate) fn on_audio_level(
        &mut self,
        audio_level: Option<i8>,
        time: MediaTime,
        now: Instant,
    ) {
        let Some(al) = self.audio_level.as_mut() else {
            return;
        };
        // Go buffer_base.processAudioLevel calls the detector only when the
        // RFC6464 extension was present and parsed. Missing extensions must not
        // establish or advance its RTP timestamp baseline.
        let Some(level) = audio_level else { return };
        al.observe_rtp(
            level.unsigned_abs().min(127),
            time.numer() as u32,
            time.denom(),
            now,
        );
    }

    /// A temporarily stopped layer can still be acquired. A layer the Go
    /// manager never creates (missing mode, layer entry or report interval)
    /// must not be selected by that acquisition fallback.
    pub(crate) fn layer_tracker_configured(&self, spatial: usize) -> bool {
        if self.dd_tracks_layer(spatial) {
            return self.configured_bitrate_intervals()
                .is_some_and(|intervals| intervals[spatial].is_some());
        }
        self.kind != TrackKind::Video
            || self.tracker_specs.is_none()
            || self.tracker_spec(spatial).is_some()
    }

    pub(crate) fn configured_layers(&self) -> [bool; 3] {
        std::array::from_fn(|spatial| self.layer_tracker_configured(spatial))
    }

    fn tracks_dd_activity(&self) -> bool {
        // Go registers shared DD trackers by layer mode for both AV1 and VP9.
        self.dd_bitrate_aggregated
            && matches!(
                self.declared_layer_mode(&self.mime),
                Some(rtc_core::model::VideoLayerMode::MultipleSpatialLayersPerStream)
            )
    }

    pub(crate) fn active_dd_layers(&self) -> Option<[bool; 3]> {
        (self.tracks_dd_activity() && self.dd_active_spatial.is_some())
            .then(|| std::array::from_fn(|spatial| self.dd_layer_active(spatial)))
    }

    fn dd_layer_active(&self, spatial: usize) -> bool {
        // A DD target mask cannot suppress an independent tracker in the allocator.
        if self.ordinary_av1_base && spatial == 0 {
            return true;
        }
        self.dd_active_spatial
            .is_some_and(|ceiling| spatial <= ceiling)
            && self
                .configured_bitrate_intervals()
                .is_some_and(|intervals| intervals[spatial].is_some())
    }

    pub(crate) fn layer_available(&self, spatial: i32, now: Instant) -> bool {
        if !(0..=2).contains(&spatial) {
            return false;
        }
        if !self.layer_tracker_configured(spatial as usize) {
            return false;
        }
        if self.tracks_dd_activity() && self.dd_tracks_layer(spatial as usize) {
            return self.dd_layer_active(spatial as usize);
        }
        if self.frame_tracking_eligible() {
            return self.frame_trackers[spatial as usize]
                .is_some_and(|tracker| tracker.is_active(now));
        }
        if self.packet_trackers_active() {
            return self.trackers[spatial as usize].is_active(now);
        }
        self.stats[spatial as usize]
            .last_seen
            .is_some_and(|t| now.saturating_duration_since(t) <= LAYER_AVAILABLE_WINDOW)
    }

    // Go observes each VP9 payload's SID independently. Polling the shared
    // SSRC would also credit enhancement packets to the base tracker.
    fn vp9_packet_tracking(&self) -> bool {
        self.sdp_rids.is_empty() && self.vp9_spatial_packets() && !self.frame_tracking_eligible()
    }

    pub(crate) fn observe_vp9_packet_layer(&mut self, spatial: i32, now: Instant) {
        if !self.muted && (0..=2).contains(&spatial) && self.vp9_packet_tracking() {
            self.observe_packet_delta(spatial as usize, 1, now);
        }
    }

    fn packet_trackers_active(&self) -> bool {
        self.packet_tracked && (self.ordinary_av1_base || self.packet_tracking_eligible()
            || self.independent_dd_trackers() || self.vp9_packet_tracking())
    }

    /// Simulcast/single-stream video without descriptor-driven tracking, polled
    /// at most every 50 ms (well inside the 500 ms tracker cycle).
    pub(crate) fn wants_packet_tracking(&mut self, now: Instant) -> bool {
        if !self.packet_tracking_eligible() {
            return false;
        }
        if self
            .tracker_polled_at
            .is_some_and(|at| now.saturating_duration_since(at) < Duration::from_millis(50))
        {
            return false;
        }
        self.tracker_polled_at = Some(now);
        true
    }

    /// Fixed Go uses per-layer packet trackers for simulcast/single-stream video
    /// (only SVC with a dependency descriptor gets the DD tracker).
    pub(crate) fn packet_tracking_eligible(&self) -> bool {
        self.kind == TrackKind::Video
            && !self.svc
            && !self.dd_bitrate_aggregated
            && !self.frame_tracking_eligible()
            && !self.vp9_packet_tracking()
    }

    pub(crate) fn frame_tracking_eligible(&self) -> bool {
        self.kind == TrackKind::Video
            && (!self.dd_bitrate_aggregated || self.ordinary_av1_base)
            && self.frame_trackers.iter().any(Option::is_some)
    }

    pub(crate) fn frame_tracker_spatial(&self, data: &str0m::media::MediaPacket) -> Option<usize> {
        if !self.frame_tracking_eligible() || data.packet.payload.is_empty() {
            return None;
        }
        // The parsed descriptor supplies the spatial ID. Counting by SSRC
        // here would also credit enhancement packets to the base tracker.
        if self.ordinary_av1_base
            && data.packet.header.ext_vals.user_values.get::<crate::av1::RawDescriptor>().is_some()
        {
            return None;
        }
        // Sparse DD tracking observes the parsed layer after descriptor validation.
        if self.bitrate_intervals.is_some_and(|intervals| intervals[0].is_none())
            && matches!(self.declared_layer_mode(&self.mime),
                Some(rtc_core::model::VideoLayerMode::MultipleSpatialLayersPerStream))
            && data.packet.header.ext_vals.user_values.get::<crate::av1::RawDescriptor>().is_some()
            && !self.dd_source.uses_vp9_payload()
        {
            return None;
        }
        if data.params.spec().codec == str0m::format::Codec::Vp9 {
            // VP9 packet activity follows payload SID outside the two ONE
            // modes, independently of the receiver buffer used for FPS.
            use rtc_core::model::VideoLayerMode as Mode;
            let per_encoding = match self.declared_layer_mode(&self.mime) {
                Some(Mode::OneSpatialLayerPerStream | Mode::OneSpatialLayerPerStreamIncompleteRtcpSr) => true,
                Some(_) => false,
                None => self.rate_is_per_encoding(data.rid),
            };
            // A negotiated DD stream can carry encrypted frame data. Only
            // require a VP9 payload descriptor for payload-based tracking.
            if !per_encoding
                || data
                    .packet
                    .header
                    .ext_vals
                    .user_values
                    .get::<crate::av1::RawDescriptor>()
                    .is_none()
            {
                let (spatial, _) = crate::dd_fallback::vp9_layer(&data.packet.payload)?;
                if !per_encoding {
                    return Some(spatial);
                }
            }
        }
        Some(self.tracker_spatial(data.rid) as usize)
    }

    pub(crate) fn observe_layer_frame(
        &mut self,
        spatial: usize,
        marker: bool,
        timestamp: u32,
        now: Instant,
    ) {
        if self.muted || !self.frame_tracking_eligible() {
            return;
        }
        let Some(Some(tracker)) = self.frame_trackers.get_mut(spatial) else {
            return;
        };
        // A queued RTP event can wake the room before its overdue timer.
        // Consume that single worker tick before starting the new window.
        let changed = tracker.check_activity(now);
        if tracker.observe(now, marker, timestamp) || changed {
            self.layer_change_at.get_or_insert(now);
            self.update_layer_quality(now);
        }
    }

    /// Spatial index of a received frame's stream for the trackers.
    pub(crate) fn tracker_spatial(&self, rid: Option<Rid>) -> i32 {
        if rid.is_none() {
            0
        } else {
            self.spatial_for_rid(rid).clamp(0, 2)
        }
    }

    /// The receive stream rid of `spatial`: `None` (one stream) for a
    /// non-simulcast track's base layer, otherwise the layer's actual or
    /// declared rid. `None` from this function means no such layer stream.
    pub(crate) fn tracker_rid(&self, spatial: i32) -> Option<Option<Rid>> {
        let i = spatial.clamp(0, 2) as usize;
        if self.seeders[i].bound_layer.is_some() {
            return Some(self.seeders[i].rid);
        }
        if !self.is_simulcast() && self.sdp_rids.is_empty() {
            return (i == 0).then_some(None);
        }
        self.stats[i]
            .rid
            .or_else(|| layers::rid_for_spatial(&self.layers, spatial).map(Rid::from))
            .map(Some)
    }

    #[cfg(test)]
    pub(crate) fn observe_layer_count(&mut self, spatial: i32, count: u64, now: Instant) {
        self.observe_stream_count(spatial, (0, count), now);
    }

    /// StreamRx counts survive timestamp restarts, but a replacement SSRC
    /// has its own counter even when its first sample equals the old total.
    pub(crate) fn observe_stream_count(&mut self, spatial: i32, sample: (u32, u64), now: Instant) {
        let i = spatial.clamp(0, 2) as usize;
        let (ssrc, count) = sample;
        let delta = match self.tracker_counts[i].replace(sample) {
            Some((source, p)) if source == ssrc && count >= p => count - p,
            _ => count,
        };
        if delta == 0 || self.muted {
            return;
        }
        self.observe_packet_delta(i, delta, now);
    }

    pub(crate) fn observe_packet_delta(&mut self, i: usize, delta: u64, now: Instant) {
        self.packet_tracked = true;
        let Some(rtc_core::config::StreamTrackerSpec::Packet(config)) = self.tracker_spec(i) else {
            return; // no tracker configured for this layer: never available
        };
        let tracker = &mut self.trackers[i];
        tracker.set_config(config.into());
        // Service the same coalesced tick as advance_layer_activity even
        // when the packet batch is selected before the room timeout.
        let changed = tracker.check_activity(now);
        if tracker.observe(now, delta) || changed {
            self.layer_change_at.get_or_insert(now);
            self.update_layer_quality(now);
        }
    }

    pub(crate) fn reset_stream_trackers(&mut self) {
        for tracker in &mut self.trackers {
            tracker.reset();
        }
        for tracker in self.frame_trackers.iter_mut().flatten() {
            tracker.reset();
        }
    }

    /// `StreamTrackerManager.SetMaxExpectedSpatialLayer` from the committed
    /// dynacast (subscribed quality) message.
    #[cfg(test)]
    pub(crate) fn set_max_expected_spatial(&mut self, layer: i32) {
        self.set_expected_at(layer, Instant::now());
    }

    pub(crate) fn set_expected_at(&mut self, layer: i32, now: Instant) {
        let layer = layer.clamp(-1, layers::MAX_SPATIAL);
        if self.kind == TrackKind::Video {
            self.scorer.set_layer_muted(layer == layers::INVALID_SPATIAL, now);
        }
        for (index, seeder) in self.seeders.iter_mut().enumerate() {
            let spatial = index as i32;
            // Only stop buffers that actually left the expected range.
            if spatial > layer && spatial <= self.max_expected {
                seeder.window = None;
            } else if spatial <= layer && spatial > self.max_expected && seeder.bound_layer.is_some() {
                seeder.start(now);
            }
        }
        if layer > self.max_expected {
            for l in (self.max_expected + 1).max(0)..=layer {
                let i = l as usize;
                // StreamTracker.Reset stops the worker and clears its rates.
                // The shared dependency descriptor worker ignores layer resets.
                if !self.dd_tracks_layer(i) && self.bitrate_started_at[i].take().is_some() {
                    self.cost_completed_at[i] = None;
                    self.stats[i].reset_bitrate();
                    self.layer_change_at.get_or_insert(now);
                }
                self.trackers[i].reset();
                if let Some(tracker) = &mut self.frame_trackers[i] {
                    tracker.reset();
                }
            }
        }
        self.max_expected = layer;
        self.update_layer_quality(now);
    }

    // StreamTrackerManager.DistanceToDesired uses the highest active layer,
    // ignoring stale rates from encodings that have stopped sending.
    fn publisher_distance(&self, now: Instant) -> f64 {
        let Some(highest) = self.max_seen_temporal else {
            return 0.0;
        };
        let declared = self.layers.iter().map(|l| l.spatial_layer).max().unwrap_or(-1);
        let expected = self.max_expected.min(declared);
        if self.muted || expected < 0 {
            return 0.0;
        }
        let Some(spatial) = (0..=layers::MAX_SPATIAL)
            .rev()
            .find(|&s| self.layer_available(s, now))
        else {
            // Missing all layers costs one temporal step beyond the base.
            return f64::from(expected + 1);
        };
        // A newly active layer has no closed bitrate window yet.
        let temporal = self.bitrate_observation().bitrates[spatial as usize]
            .iter()
            .rposition(|&rate| rate != 0)
            .map_or(highest, |t| t as i32);
        f64::from(expected - spatial) + f64::from(highest - temporal) / f64::from(highest + 1)
    }

    pub(crate) fn update_layer_quality(&mut self, now: Instant) {
        // Keep intermediate transitions when several layers start in one input batch.
        self.record_max_layer_change(now);
        if self.kind == TrackKind::Video && self.max_expected >= 0 {
            self.quality_polled_at = Some(now);
            self.scorer.add_layer_distance(self.publisher_distance(now), now);
        }
    }

    fn record_max_layer_change(&mut self, now: Instant) {
        if self.kind != TrackKind::Video {
            return;
        }
        let spatial = (0..=layers::MAX_SPATIAL)
            .rev()
            .find(|&layer| self.layer_available(layer, now))
            .unwrap_or(-1);
        if spatial != self.last_available_spatial {
            self.last_available_spatial = spatial;
            self.max_layer_changes.push(spatial);
        }
    }

    pub(crate) fn take_max_layer_changes(&mut self, now: Instant) -> Vec<i32> {
        self.record_max_layer_change(now);
        std::mem::take(&mut self.max_layer_changes)
    }

    pub(crate) fn poll_layer_quality(&mut self, now: Instant) {
        // A silent layer can expire without another packet to signal the change.
        if self.max_seen_temporal.is_some()
            && self.quality_polled_at.is_none_or(|at| {
                now.saturating_duration_since(at) >= Duration::from_millis(50)
            })
        {
            self.update_layer_quality(now);
        }
    }

    pub(crate) fn on_subscribed_codecs(
        &mut self,
        codecs: &[rtc_core::model::SubscribedCodec],
        now: Instant,
    ) {
        let mime = crate::codecs::dynacast_codec_name(&self.mime);
        let Some(codec) = codecs.iter().find(|c| c.codec.eq_ignore_ascii_case(&mime)) else {
            return;
        };
        let enabled = |quality| {
            codec
                .qualities
                .iter()
                .any(|q| q.enabled && q.quality == quality)
        };
        let max = [VideoQuality::High, VideoQuality::Medium, VideoQuality::Low]
            .into_iter()
            .find(|q| enabled(*q))
            .unwrap_or(VideoQuality::Off);
        let layer = if max == VideoQuality::Off {
            layers::INVALID_SPATIAL
        } else {
            layers::spatial_for_quality(&self.layers, max)
        };
        self.set_expected_at(layer, now);
    }

    pub(crate) fn available(&self, now: Instant) -> [bool; 3] {
        [
            self.layer_available(0, now),
            self.layer_available(1, now),
            self.layer_available(2, now),
        ]
    }

    pub(crate) fn mark_paused(&mut self, rid: Option<Rid>) {
        if self.svc {
            for layer in &mut self.stats {
                layer.last_seen = None;
            }
            return;
        }
        let s = self.spatial_for_rid(rid);
        self.stats[s.clamp(0, 2) as usize].last_seen = None;
    }

    pub(crate) fn configure_stream_trackers(
        &mut self,
        config: rtc_core::config::VideoStreamTrackers,
    ) {
        self.tracker_specs = Some(config);
        self.frame_trackers = std::array::from_fn(|layer| match self.tracker_spec(layer) {
            Some(rtc_core::config::StreamTrackerSpec::Frame { min_fps }) => {
                Some(crate::stream_tracker::FrameTracker::new(min_fps))
            }
            _ => None,
        });
    }

    fn tracker_spec(&self, layer: usize) -> Option<rtc_core::config::StreamTrackerSpec> {
        let config = self.tracker_specs.unwrap_or_default();
        let layers = if self.is_screenshare() {
            config.screenshare
        } else {
            config.video
        };
        // Go's AddTracker also requires a bitrate-report entry for the layer.
        if let Some(intervals) = self.bitrate_intervals {
            intervals[layer]?;
        }
        layers[layer]
    }

    pub(crate) fn configure_bitrate_reports(
        &mut self,
        config: rtc_core::config::VideoBitrateReport,
    ) {
        if self.kind == TrackKind::Video {
            let intervals = if self.is_screenshare() {
                config.screenshare
            } else {
                config.video
            };
            self.bitrate_intervals = Some(intervals.map(|d| d.filter(|d| !d.is_zero())));
        }
    }

    fn configured_bitrate_intervals(&self) -> Option<[Option<Duration>; 3]> {
        if self.dd_bitrate_aggregated {
            let intervals = self.bitrate_intervals?;
            // AddDependencyDescriptorTrackers uses interval[0] for its shared
            // worker, then AddTracker still requires an entry for each layer.
            return Some(intervals.map(|layer| layer.and(intervals[0])));
        }
        if self.independent_dd_trackers() {
            return self.bitrate_intervals;
        }
        // Before the first descriptor, AV1 uses the ordinary layer tracker.
        // Missing DD does not disable its parser as it does for VP9.
        if self.mime.eq_ignore_ascii_case("video/av1") && self.dd_source.engaged() {
            return self.bitrate_intervals;
        }
        // VP9 payload fallback uses the ordinary per-layer tracker. A legacy
        // frame-assembled SVC source keeps its existing shared cost window.
        if (self.svc && !self.dd_source.uses_vp9_payload() && !self.vp9_spatial_packets())
            || (self.mime.eq_ignore_ascii_case("video/av1") && self.uses_av1_original_packets(None))
        {
            None
        } else {
            self.bitrate_intervals
        }
    }

    fn start_dd_bitrate_epoch(&mut self, now: Instant) {
        if let Some(intervals) = self.configured_bitrate_intervals() {
            for (layer, interval) in intervals.into_iter().enumerate() {
                if self.dd_tracks_layer(layer) {
                    self.bitrate_started_at[layer] = interval.map(|_| now);
                }
            }
        }
    }

    pub(crate) fn set_bitrate_muted(&mut self, muted: bool, now: Instant) {
        if self.configured_bitrate_intervals().is_none() {
            return;
        }
        // StreamTracker.SetPaused stops its worker. Only the shared DD
        // tracker keeps reporting while paused to drain its existing bytes.
        if !muted {
            self.reset_bitrate_epoch(now);
        } else if self.dd_bitrate_aggregated {
            if self.ordinary_av1_base {
                self.bitrate_started_at[0] = None;
            }
            self.start_dd_bitrate_epoch(now);
        } else {
            self.bitrate_started_at = [None; 3];
            self.bitrate_report_pending = false;
            self.bitrate_price_pending = false;
        }
    }

    fn close_configured_bitrate_window(&mut self, layer: usize, interval: Duration, now: Instant) {
        let Some(start) = self.bitrate_started_at[layer] else {
            return;
        };
        let since_tick = now.saturating_duration_since(start);
        if since_tick < interval {
            return;
        }
        // Go's ticker skips missed reports without shifting its phase. Its
        // bitrate denominator still spans the actual observations, including
        // a short window after a late wake. A new DD epoch supersedes old costs.
        let measured_from = self.cost_completed_at[layer].unwrap_or(start).max(start);
        let elapsed = now.saturating_duration_since(measured_from);
        let remainder = since_tick.as_nanos() % interval.as_nanos();
        let late = Duration::new(
            (remainder / 1_000_000_000) as u64,
            (remainder % 1_000_000_000) as u32,
        );
        // Go StreamTracker and DependencyDescriptorTracker publish new
        // prices every window, but only signal a change in layer availability
        // when a raw temporal cell starts or stops carrying traffic.
        let availability_changed = |before: [u64; 4], after: [u64; 4]| {
            before.map(|bps| bps != 0) != after.map(|bps| bps != 0)
        };
        let dd = self.dd_tracks_layer(layer);
        let stat = &mut self.stats[layer];
        if dd {
            let rates = std::mem::take(&mut stat.dd_window_bytes)
                .map(|bytes| (bytes as f64 * 8.0 / elapsed.as_secs_f64()) as u64);
            self.bitrate_price_pending |= stat.dd_bitrates != rates;
            self.bitrate_report_pending |= availability_changed(stat.dd_bitrates, rates);
            stat.dd_bitrates = rates;
        } else {
            let rates = std::mem::take(&mut stat.window_bytes_t)
                .map(|bytes| (bytes as f64 * 8.0 / elapsed.as_secs_f64()) as u64);
            let rate = (stat.window_bytes as f64 * 8.0 / elapsed.as_secs_f64()) as u64;
            self.bitrate_price_pending |= stat.bitrate_bps_t != rates;
            self.bitrate_report_pending |= availability_changed(stat.bitrate_bps_t, rates);
            stat.bitrate_bps = rate;
            stat.bitrate_bps_t = rates;
        }
        stat.window_bytes = 0;
        self.bitrate_started_at[layer] = Some(now - late);
        self.cost_completed_at[layer] = Some(now);
        self.update_layer_quality(now);
    }

    // Go posts the same allocation event for layer activity and bitrate
    // availability. Wake on the first transition, including a silent timeout.
    pub(crate) fn next_layer_change(&self) -> Option<Instant> {
        if let Some(at) = self.layer_change_at {
            return Some(at);
        }
        if self.frame_tracking_eligible() {
            self.frame_trackers.iter().flatten().filter_map(|t| t.deadline()).min()
        } else if self.packet_trackers_active() {
            self.trackers.iter().filter_map(|t| t.deadline()).min()
        } else {
            None
        }
    }

    pub(crate) fn advance_layer_activity(&mut self, now: Instant) -> bool {
        if self.next_layer_change().is_none_or(|at| at > now) {
            return false;
        }
        let mut changed = self.layer_change_at.take().is_some();
        if self.frame_tracking_eligible() {
            for tracker in self.frame_trackers.iter_mut().flatten() {
                changed |= tracker.check_activity(now);
            }
        } else if self.packet_trackers_active() {
            for tracker in &mut self.trackers {
                changed |= tracker.check_activity(now);
            }
        }
        if changed {
            self.update_layer_quality(now);
        }
        changed
    }

    pub(crate) fn next_bitrate_report(&self) -> Option<Instant> {
        let intervals = self.configured_bitrate_intervals()?;
        if self.bitrate_report_pending || self.bitrate_price_pending {
            return self.cost_completed_at.iter().copied().flatten().min();
        }
        self.bitrate_started_at
            .into_iter()
            .zip(intervals)
            .filter_map(|(start, interval)| start?.checked_add(interval?))
            .min()
    }

    fn close_due_bitrate_windows(&mut self, now: Instant) {
        if let Some(intervals) = self.configured_bitrate_intervals() {
            for (layer, interval) in intervals.into_iter().enumerate() {
                if let Some(interval) = interval {
                    self.close_configured_bitrate_window(layer, interval, now);
                }
            }
        }
    }

    pub(crate) fn take_bitrate_price_change(&mut self) -> bool {
        std::mem::take(&mut self.bitrate_price_pending)
    }

    pub(crate) fn next_temporal_sample(&self) -> Option<Instant> {
        self.bitrate_intervals?;
        self.temporal_sample_at.checked_add(Duration::from_secs(1))
    }

    pub(crate) fn advance_bitrate_reports(&mut self, now: Instant) -> bool {
        self.close_due_bitrate_windows(now);
        // StreamTrackerManager.bitrateReporter samples all encodings together
        // once a second, independently of each tracker's bitrate window.
        if self.next_temporal_sample().is_some_and(|due| now >= due) {
            let ticks = now.duration_since(self.temporal_sample_at).as_secs();
            self.temporal_sample_at += Duration::from_secs(ticks);
            let previous = self.max_seen_temporal;
            self.observe_temporal_ceiling(now);
            // Go OnMaxPublishedTemporalChanged posts allocateTrack even if
            // the bitrate availability event was consumed on an earlier tick.
            self.bitrate_report_pending |= self.max_seen_temporal != previous;
            self.update_layer_quality(now);
        }
        std::mem::take(&mut self.bitrate_report_pending)
    }

    /// Close the legacy shared bitrate window for audio and SVC without DD.
    pub(crate) fn roll_bitrate_window(&mut self, now: Instant) -> bool {
        if self.configured_bitrate_intervals().is_some() {
            return false;
        }
        let elapsed = now
            .saturating_duration_since(self.window_start)
            .as_secs_f64();
        if elapsed < 0.5 {
            return false;
        }
        let previous = self.max_seen_temporal;
        let mut availability_changed = false;
        for s in &mut self.stats {
            let old = s.bitrate_bps_t;
            s.bitrate_bps = (s.window_bytes as f64 * 8.0 / elapsed) as u64;
            s.bitrate_bps_t = std::mem::take(&mut s.window_bytes_t)
                .map(|bytes| (bytes as f64 * 8.0 / elapsed) as u64);
            // As in StreamTracker, only crossing zero changes availability.
            availability_changed |= old.map(|bps| bps != 0) != s.bitrate_bps_t.map(|bps| bps != 0);
            s.window_bytes = 0;
        }
        self.window_start = now;
        self.cost_completed_at = [Some(now); 3];
        self.observe_temporal_ceiling(now);
        self.update_layer_quality(now);
        self.kind == TrackKind::Video && (availability_changed || previous != self.max_seen_temporal)
    }

    // StreamTrackerManager.updateMaxTemporalLayerSeen uses measured cells,
    // before subscriber caps, fallback rates or FEC overhead are applied.
    fn observe_temporal_ceiling(&mut self, now: Instant) {
        if self.max_seen_temporal == Some(crate::layers::MAX_TEMPORAL) {
            return;
        }
        // Go updates the lifetime ceiling from GetLayeredBitrate. A stopped
        // encoding may still have bytes in its last completed window.
        let measured = self.active_bitrates(self.bitrate_observation().bitrates, self.available(now));
        let highest = measured
            .iter()
            .filter_map(|row| row.iter().rposition(|&rate| rate > 0))
            .max()
            .map(|index| index as i32);
        self.max_seen_temporal = self.max_seen_temporal.max(highest);
    }

    pub(crate) fn has_independent_spatial_costs(&self) -> bool {
        self.vp9_spatial_packets() || self.independent_dd_trackers()
    }

    /// `StreamTrackerManager.getLayeredBitrateLocked` (`streamtrackermanager.go:491-524`)
    /// for this source: the dependency-descriptor tracker reports the raw per-cell
    /// rates it counted, the packet tracker reports each temporal cell accumulated with
    /// the lower ones, and the subscriber ceiling is *not* applied here — Go clamps the
    /// search, not the measurement (`forwarder.go:1137`, `:2524-2545`).
    // Go getLayeredBitrateLocked reads rates only from active trackers.
    // Mask a copy so a restarted layer can reuse its last completed window.
    pub(crate) fn active_bitrates(
        &self,
        mut rates: [[u64; 4]; 3],
        available: [bool; 3],
    ) -> [[u64; 4]; 3] {
        // DD reports already apply the decode target mask. Without a tracker
        // the completed bitrate window is the only source of measured rates.
        if self.packet_trackers_active() || self.frame_tracking_eligible() {
            for (row, active) in rates.iter_mut().zip(available) {
                if !active {
                    *row = [0; 4];
                }
            }
        }
        // StreamTrackerManager.getLayeredBitrateLocked adds dependencies
        // after masking. Descend so S2 sees the original S1, not S0 twice.
        if self.has_independent_spatial_costs() {
            for spatial in (1..rates.len()).rev() {
                let (lower, current) = rates.split_at_mut(spatial);
                for (temporal, rate) in current[0].iter_mut().enumerate() {
                    if *rate != 0 {
                        for row in lower.iter() {
                            *rate = rate.saturating_add(row[temporal]);
                        }
                    }
                }
            }
        }
        rates
    }

    pub(crate) fn bitrate_observation(&self) -> crate::allocator::LayerBitrateObservation {
        let dd_active_layers = self
            .tracks_dd_activity()
            .then(|| std::array::from_fn(|spatial| self.dd_layer_active(spatial)));
        crate::allocator::LayerBitrateObservation {
            generation: self.cost_generation,
            completed_at: self.cost_completed_at,
            dd_active_layers,
            bitrates: std::array::from_fn(|spatial| {
                // An inactive DD mask hides the layer's rate entirely, which is what
                // makes a shrunk mask reallocate before the next report.
                if self.dd_tracks_layer(spatial)
                    && dd_active_layers.is_some_and(|active| !active[spatial])
                {
                    return [0; 4];
                }
                if self.dd_tracks_layer(spatial) {
                    self.stats[spatial].dd_bitrates
                } else {
                    temporal_cumulative(self.stats[spatial].bitrate_bps_t)
                }
            }),
        }
    }

    #[cfg(test)]
    pub(crate) fn max_expected_spatial(&self) -> i32 {
        self.max_expected
    }

    #[cfg(test)]
    pub(crate) fn bitrates(&self) -> [u64; 3] {
        crate::allocator::spatial_costs(&self.active_bitrates(self.bitrate_observation().bitrates, [true; 3]))
    }

    #[cfg(test)]
    pub(crate) fn pli_allowed(
        &mut self,
        spatial: i32,
        throttle: &PliThrottle,
        now: Instant,
    ) -> Option<Option<Rid>> {
        self.try_pli(spatial, throttle, now, Some)
    }

    /// A missing receiver has no Go buffer to throttle. Charge the shared
    /// or per-RID window only after the writer accepts the request.
    pub(crate) fn try_pli<T>(
        &mut self,
        spatial: i32,
        throttle: &PliThrottle,
        now: Instant,
        send: impl FnOnce(Option<Rid>) -> Option<T>,
    ) -> Option<T> {
        // Go only remaps higher spatial requests to buffer 0 for the declared
        // MULTIPLE mode. An unknown VP9 mode without RIDs has no higher buffer.
        if spatial > 0 && self.base_buffer_only() {
            return None;
        }
        // ReceiverBase.getBufferLocked follows the negotiated layer mode,
        // even before the first packet selects a payload forwarding path.
        use rtc_core::model::VideoLayerMode as Mode;
        let shared = match self.declared_layer_mode(&self.mime) {
            Some(Mode::MultipleSpatialLayersPerStream) => true,
            None | Some(Mode::Unused) => self.svc,
            _ => false,
        };
        let i = if shared { 0 } else { usize::try_from(spatial).ok()? };
        let s = self.stats.get_mut(i)?;
        let limit = throttle.buffer_interval(self.seeders[i].bound_layer.unwrap_or(i));
        if s.last_pli
            .is_some_and(|t| now.saturating_duration_since(t) < limit)
        {
            return None;
        }
        // Shared SVC uses one PLI throttle, but the underlying RTP
        // stream can still be named. Target its observed RID explicitly.
        let rid = if self.seeders[i].bound_layer.is_some() {
            self.seeders[i].rid
        } else if shared {
            None
        } else {
            s.rid.or_else(|| layers::rid_for_spatial(&self.layers, spatial).map(Rid::from))
        };
        // A MID-only request is a wildcard in str0m. With negotiated
        // simulcast RIDs it would select a sibling for a missing layer.
        if !shared && !self.sdp_rids.is_empty() && rid.is_none() {
            return None;
        }
        let result = send(rid)?;
        s.last_pli = Some(now);
        Some(result)
    }

    /// Quality of a spatial layer (dynacast).
    pub(crate) fn quality_for_spatial(&self, spatial: i32) -> VideoQuality {
        if self.layers.is_empty() {
            return if spatial >= 0 {
                VideoQuality::High
            } else {
                VideoQuality::Off
            };
        }
        layers::quality_for_spatial(&self.layers, spatial)
    }

    pub(crate) fn is_screenshare(&self) -> bool {
        matches!(self.spec.source, TrackSource::ScreenShare)
    }

    /// PCTransport.AddTrackToStreamAllocator uses the negotiated codec's
    /// published layer count. SVC capability alone does not imply multiple
    /// layers, and synthesized RID mappings are not TrackInfo declarations.
    pub(crate) fn unmanaged_screenshare(&self) -> bool {
        if !self.is_screenshare() {
            return false;
        }
        fn codec_name(mime: &str) -> &str {
            mime.split_once('/')
                .filter(|(kind, _)| kind.eq_ignore_ascii_case("video"))
                .map_or(mime, |(_, name)| name)
        }
        let mime = codec_name(&self.mime);
        self.spec
            .codecs
            .iter()
            .find(|c| codec_name(&c.mime_type).eq_ignore_ascii_case(mime))
            .filter(|c| !c.layers.is_empty())
            .map_or(self.spec.layers.len(), |c| c.layers.len())
            <= 1
    }

    /// Register a simulcast source without marking a frame as delivered.
    pub(crate) fn observe_published_rid(&mut self, rid: Option<Rid>) {
        if !self.svc && rid.is_some() {
            let slot = self.tracker_spatial(rid) as usize;
            self.stats[slot].rid = rid;
        }
    }

    /// A paused RID remains published until the receiver is replaced.
    pub(crate) fn highest_published_rid(&self) -> Option<usize> {
        self.stats.iter().enumerate().rposition(|(i, stat)| {
            stat.rid.is_some() && self.layer_tracker_configured(i)
        })
    }

    pub(crate) fn is_simulcast(&self) -> bool {
        !self.svc && self.layers.len() > 1
    }

    #[cfg(test)]
    pub(crate) fn observe_ingress(
        &mut self,
        rid: Option<Rid>,
        expected: u64,
        received: u64,
        padding: u64,
    ) {
        self.observe_ingress_stats(rid, 1, expected, received, padding);
    }

    pub(crate) fn observe_ingress_stats(
        &mut self,
        rid: Option<Rid>,
        source_id: u64,
        expected: u64,
        received: u64,
        padding: u64,
    ) {
        let latest = Some((expected, received, padding));
        if let Some(window) = self.ingress_packets.iter_mut().find(|w| w.rid == rid) {
            if source_id < window.source_id {
                return;
            }
            if source_id != window.source_id {
                window.source_id = source_id;
                window.baseline = Default::default();
            }
            window.latest = latest;
        } else {
            self.ingress_packets.push(IngressWindow {
                source_id,
                rid,
                latest,
                ..Default::default()
            });
        }
    }

    pub(crate) fn update_ingress_quality(&mut self, now: Instant) -> f64 {
        // Unique received counts already include late and RTX arrivals.
        // Like Go updateScoreFromReceiver, sum net gaps per RID without
        // applying the downstream out-of-order discount a second time.
        let total = self.ingress_packets.iter_mut().filter_map(IngressWindow::sample)
            .reduce(|a, b| (a.0 + b.0, a.1 + b.1, a.2 + b.2));
        if let Some((span, padding, lost)) = total {
            self.scorer.add_packet_counts(span, padding, lost, now);
        }
        self.scorer.update(now)
    }
}

#[cfg(test)]
#[path = "uptrack_active_dd_test.rs"]
mod active_dd_tests;

#[cfg(test)]
pub(crate) mod svc_tests {
    use super::*;
    use str0m::media::Frequency;
    #[test]
    fn ingress_quality_counts_sequence_gaps_after_late_repairs_per_layer() {
        let start = Instant::now();
        for (received, expected_score) in [(955, 64.0), (970, 76.0), (1000, 100.0)] {
            let mut up = track(start);
            up.scorer = Scorer::started("video/VP8", start);
            up.observe_ingress(None, 1000, 900, 0);
            up.observe_ingress(None, 1000, received, 0);
            // A repair from a prior window on another layer must not
            // erase this layer's remaining gaps.
            up.ingress_packets.push(IngressWindow {
                source_id: 2,
                rid: Some(Rid::from("h")),
                baseline: (100, 50, 0),
                latest: Some((100, 100, 0)),
            });
            let score = up.update_ingress_quality(start + Duration::from_secs(5));
            assert!((score - expected_score).abs() < 0.001, "{score}");
        }
    }

    #[test]
    fn ingress_quality_keeps_net_loss_despite_reordering_on_another_layer() {
        let start = Instant::now();
        let mut up = track(start);
        up.scorer = Scorer::started("video/VP8", start);
        up.observe_ingress_stats(None, 1, 900, 850, 0);
        up.observe_ingress_stats(Some(Rid::from("h")), 2, 100, 95, 0);
        up.observe_ingress_stats(Some(Rid::from("h")), 2, 100, 100, 0);
        let at = start + Duration::from_secs(5);
        // 50 net gaps in 1000 expected. All reordered packets already arrived.
        assert!((up.update_ingress_quality(at) - 60.0).abs() < 0.001);
        up.observe_ingress_stats(None, 1, 1900, 1800, 0);
        up.observe_ingress_stats(Some(Rid::from("h")), 2, 100, 100, 0);
        let next = up.update_ingress_quality(at + Duration::from_secs(5));
        assert!((next - 52.0).abs() < 0.001, "{next}");
    }

    #[test]
    fn ingress_quality_restarts_one_source_without_recounting_its_sibling() {
        let start = Instant::now();
        let mut up = track(start);
        let high = Some(Rid::from("h"));
        let low = Some(Rid::from("q"));
        up.observe_ingress_stats(high, 1, 10000, 10000, 0);
        up.observe_ingress_stats(low, 2, 20000, 20000, 0);
        up.update_ingress_quality(start + Duration::from_secs(5));
        up.observe_ingress_stats(high, 1, 10500, 10500, 0);
        up.observe_ingress_stats(low, 3, 500, 455, 0);
        up.observe_ingress_stats(low, 2, 20500, 20500, 0);
        let score = up.update_ingress_quality(start + Duration::from_secs(10));
        assert!((score - 64.0).abs() < 0.001, "{score}");
    }

    #[test]
    fn ingress_quality_excludes_padding_from_active_rate_only() {
        let start = Instant::now();
        let mut up = track(start);
        up.scorer = Scorer::started("video/VP8", start);
        for i in 1..=11 {
            up.observe_ingress(None, i * 500, i * 500, 0);
            up.update_ingress_quality(start + Duration::from_secs(i * 5));
        }
        up.observe_ingress(None, 6000, 5990, 480);
        let score = up.update_ingress_quality(start + Duration::from_secs(60));
        assert!((score - 96.8).abs() < 0.001, "{score}");
        up.observe_ingress(None, 71537, 5991, 480);
        assert_eq!(up.update_ingress_quality(start + Duration::from_secs(65)), score);
        up.observe_ingress(None, 72037, 6491, 480);
        assert!(up.update_ingress_quality(start + Duration::from_secs(70)) > score);
    }

    pub(crate) fn track(now: Instant) -> UpTrack {
        UpTrack::new(
            PublishedTrackSpec {
                dimensions: (0, 0),
                backup_codec_policy: Default::default(),
                sid: TrackSid::from("TR_svc"),
                kind: TrackKind::Video,
                source: TrackSource::Camera,
                cid: "camera".into(),
                layers: vec![],
                codecs: vec![],
                stereo: false,
                disable_dtx: false,
                disable_red: false,
                encrypted: false,
                muted: false,
            },
            ParticipantSid::from("PA_svc"),
            TransportId::next(),
            Mid::from("0"),
            TrackKind::Video,
            "video/VP9".into(),
            vec![],
            &AudioLevelParams {
                active_level: 35,
                min_percentile: 40,
                update_interval: Duration::from_millis(500),
                smooth_intervals: 2,
            },
            Duration::from_secs(5),
            now,
        )
    }

    #[test]
    fn blank_codec_does_not_shadow_a_named_receiver_or_its_fallback_layers() {
        use rtc_core::model::TrackCodec;
        let mut up = track(Instant::now());
        let layers = |height| {
            let mut layers = layers::synthesize_layers(&[]);
            layers[0].height = height;
            layers
        };
        up.spec.layers = layers(180);
        up.spec.codecs = vec![
            TrackCodec {
                layers: layers(360),
                ..Default::default()
            },
            TrackCodec {
                mime_type: "video/VP9".into(),
                layers: layers(720),
                ..Default::default()
            },
        ];
        for rids in [vec![], vec!["q".into(), "f".into()]] {
            up.sdp_rids = rids;
            assert_eq!(up.declared_layers("video/vp9")[0].height, 720);
            assert_eq!(up.declared_layers("video/VP8")[0].height, 180);
        }
        up.spec.codecs.truncate(1);
        assert_eq!(up.declared_layers("video/VP8")[0].height, 360);
    }

    #[test]
    fn raw_rid_registration_keeps_codec_specific_bindings_without_starting_media() {
        use rtc_core::model::TrackCodec;
        for duplicate in [false, true] {
            for matching_mime in [false, true] {
                let now = Instant::now();
                let mut up = track(now);
                up.sdp_rids = vec!["q".into(), "f".into()];
                let qualities = if duplicate {
                    vec![VideoQuality::Low, VideoQuality::Low, VideoQuality::High]
                } else {
                    vec![VideoQuality::Low, VideoQuality::High]
                };
                let input: Vec<_> = qualities
                    .into_iter()
                    .enumerate()
                    .map(|(i, quality)| VideoLayer {
                        quality,
                        width: 320 * (i as u32 + 1),
                        height: 180 * (i as u32 + 1),
                        bitrate: 150_000 * (i as u32 + 1),
                        ssrc: 0,
                        repair_ssrc: 0,
                        rid: "not-sdp".into(),
                        spatial_layer: 7,
                    })
                    .collect();
                let mut spec = up.spec.clone();
                spec.layers = vec![input.last().unwrap().clone()];
                spec.codecs = vec![
                    TrackCodec {
                        mime_type: "video/VP9".into(),
                        cid: "preferred".into(),
                        mid: "0".into(),
                        sdp_cid: String::new(),
                        layers: spec.layers.clone(),
                        layer_mode: Default::default(),
                    },
                    TrackCodec {
                        mime_type: "video/VP8".into(),
                        cid: "observed".into(),
                        mid: "0".into(),
                        sdp_cid: String::new(),
                        layers: input.clone(),
                        layer_mode: Default::default(),
                    },
                ];
                up.update_spec(spec.clone(), now);
                if matching_mime {
                    up.set_mime("video/VP8", now);
                }
                let before_mime = up.mime.clone();
                let before_layers = up.layers.clone();
                // An undeclared codec must not reserve the first SSRC
                // for a receiver added by a later codec update.
                let cached = up.receiver_layers.clone();
                assert!(
                    up.publication_receiver_layers("video/H265", Some((Rid::from("q"), 7, 8)), 7)
                        .is_none()
                );
                assert_eq!(up.receiver_layers, cached);
                assert_eq!(up.layers, before_layers);
                let before_cost = up.cost_generation;
                let mut expected = input;
                for layer in &mut expected {
                    let high = layer.quality == VideoQuality::High;
                    layer.spatial_layer = i32::from(high);
                    layer.rid = if high { "f" } else { "q" }.into();
                }
                expected[0].ssrc = 42;
                expected[0].repair_ssrc = 43;
                let snapshot = up
                    .publication_receiver_layers("video/VP8", Some((Rid::from("q"), 42, 43)), 42)
                    .unwrap();
                assert_eq!(snapshot, expected);
                assert_eq!(up.mime, before_mime);
                assert!(!up.started);
                assert_eq!(up.cost_generation, before_cost);
                assert_eq!(up.spec.codecs, spec.codecs);
                if !matching_mime {
                    assert_eq!(up.layers, before_layers);
                }
                assert_eq!(
                    up.publication_receiver_layers("video/vp8", Some((Rid::from("q"), 99, 100)), 99),
                    Some(expected.clone())
                );
                up.update_spec(spec, now);
                up.set_mime("video/VP8", now);
                assert_eq!(
                    up.layers, expected,
                    "frame-time MIME selection retains the raw binding"
                );
                assert!(!up.observe_layer_ssrc(0, 99, 100));
                up.set_mime("video/VP9", now);
                assert!(
                    up.layers.iter().all(|layer| layer.ssrc == 0),
                    "no binding leaks to another codec"
                );
                up.set_mime("video/VP8", now);
                assert_eq!(up.layers, snapshot);
            }
        }
    }

    #[test]
    fn cached_repair_before_codec_selection_survives_first_frame() {
        let now = Instant::now();
        let mut up = track(now);
        up.sdp_rids = vec!["q".into(), "f".into()];
        let initial = up.layers.clone();
        let layers = up
            .publication_receiver_layers("video/VP8", Some((Rid::from("q"), 42, 0)), 42)
            .unwrap();
        assert!(layers.iter().any(|l| l.ssrc == 42 && l.repair_ssrc == 0));
        assert!(!up.observe_repair(42, 43, "f"));
        assert!(up.observe_repair(42, 43, "q"));
        assert!(!up.observe_repair(42, 44, "q"));
        assert_eq!(up.layers, initial);
        assert!(!up.started);
        up.set_mime("video/VP8", now);
        assert!(up.layers.iter().any(|l| l.ssrc == 42 && l.repair_ssrc == 43));
    }

    #[test]
    fn raw_registration_without_valid_source_keeps_existing_layer_state() {
        let now = Instant::now();
        let mut up = track(now);
        let before = up.layers.clone();
        assert!(up.publication_receiver_layers("video/VP9", None, 0).is_none());
        assert!(
            up.publication_receiver_layers("video/VP9", Some((Rid::from("q"), 42, 43)), 42)
                .is_none()
        );
        assert_eq!(up.layers, before);
        assert!(!up.started);
    }

    #[test]
    fn observed_rtp_ssrc_binds_first_wins_and_survives_rebuild() {
        let now = Instant::now();
        let mut up = track(now);
        // Single-layer (non-simulcast) video: one spatial-0 layer, SSRC unbound.
        assert_eq!(up.layers.len(), 1);
        assert_eq!(up.layers[0].spatial_layer, 0);
        assert_eq!(up.layers[0].ssrc, 0);

        // First RTP observation binds the layer SSRC + RTX (SetLayerSsrcsForRid).
        assert!(up.observe_layer_ssrc(0, 3_369_745_197, 12_345));
        assert_eq!(up.layers[0].ssrc, 3_369_745_197);
        assert_eq!(up.layers[0].repair_ssrc, 12_345);

        // Sticky: a later different SSRC must NOT override the first binding.
        assert!(!up.observe_layer_ssrc(0, 999, 777));
        assert_eq!(up.layers[0].ssrc, 3_369_745_197);
        assert_eq!(up.layers[0].repair_ssrc, 12_345);

        // A zero SSRC is never bound.
        assert!(!up.observe_layer_ssrc(0, 0, 0));
        assert_eq!(up.layers[0].ssrc, 3_369_745_197);

        // A mime-triggered rebuild preserves the bound SSRC (carry-over).
        up.set_mime("video/VP8", now + Duration::from_secs(1));
        assert_eq!(up.layers[0].ssrc, 3_369_745_197);
        assert_eq!(up.layers[0].repair_ssrc, 12_345);
    }

    // Literal spatial expectations are independent of the production mapper.
    fn assert_no_sdp_rid_metadata(rows: &[(i32, u32, u32, u32, i32)]) {
        use rtc_core::model::TrackCodec;

        for codec_layers in [false, true] {
            let now = Instant::now();
            let mut up = track(now);
            assert!(up.sdp_rids.is_empty());
            let input: Vec<_> = rows
                .iter()
                .map(|&(quality, width, height, bitrate, _)| VideoLayer {
                    quality: VideoQuality::from_i32(quality),
                    width,
                    height,
                    bitrate,
                    ssrc: 0,
                    spatial_layer: 7,
                    rid: "signalled-but-not-in-sdp".into(),
                    repair_ssrc: 0,
                })
                .collect();
            let mut spec = up.spec.clone();
            if codec_layers {
                spec.codecs.push(TrackCodec {
                    mime_type: up.mime.clone(),
                    mid: String::new(),
                    cid: "camera".into(),
                    sdp_cid: String::new(),
                    layers: input.clone(),
                    layer_mode: Default::default(),
                });
            } else {
                spec.layers = input.clone();
            }
            up.update_spec(spec.clone(), now);
            let mut expected: Vec<_> = input
                .into_iter()
                .zip(rows)
                .map(|(mut layer, &(_, _, _, _, spatial))| {
                    layer.spatial_layer = spatial;
                    layer.rid.clear();
                    layer
                })
                .collect();
            assert_eq!(up.layers, expected, "rewrite, codec_layers={codec_layers}");
            assert_eq!(up.spatial_for_rid(None), 0);
            assert!(!up.observe_layer_ssrc(0, 0, 424_243));
            assert_eq!(up.layers, expected, "zero SSRC must not bind repair");

            assert!(up.observe_layer_ssrc(up.spatial_for_rid(None), 424_242, 424_243));
            expected[0].ssrc = 424_242;
            expected[0].repair_ssrc = 424_243;
            assert_eq!(up.layers, expected, "only the first spatial-0 entry binds");
            assert!(!up.observe_layer_ssrc(0, 424_242, 424_243));
            assert!(!up.observe_layer_ssrc(0, 999, 777));
            assert_eq!(up.layers, expected, "reobserving must not bind a duplicate");

            // The unbound spec must retain each duplicate's own observed binding.
            up.update_spec(spec, now + Duration::from_secs(1));
            assert_eq!(
                up.layers, expected,
                "identical spec rebuild, codec_layers={codec_layers}"
            );
        }
    }

    #[test]
    fn no_sdp_rid_low_high_metadata_survives_ssrc_binding_and_rebuild() {
        assert_no_sdp_rid_metadata(&[(0, 320, 180, 150_000, 0), (2, 1280, 720, 1_500_000, 1)]);
    }

    #[test]
    fn no_sdp_rid_medium_high_metadata_survives_ssrc_binding_and_rebuild() {
        assert_no_sdp_rid_metadata(&[(1, 640, 360, 500_000, 0), (2, 1280, 720, 1_500_000, 1)]);
    }

    #[test]
    fn no_sdp_rid_duplicate_low_metadata_survives_ssrc_binding_and_rebuild() {
        assert_no_sdp_rid_metadata(&[
            (0, 320, 180, 150_000, 0),
            (0, 480, 270, 300_000, 0),
            (2, 1280, 720, 1_500_000, 1),
        ]);
    }

    #[test]
    fn no_sdp_rid_unknown_quality_metadata_survives_ssrc_binding_and_rebuild() {
        assert_no_sdp_rid_metadata(&[
            (0, 320, 180, 150_000, 0),
            (2, 1280, 720, 1_500_000, 1),
            (99, 1920, 1080, 3_000_000, -1),
        ]);
    }

    #[test]
    fn normalized_duplicate_rids_survive_layer_rebuild_and_ssrc_binding() {
        let now = Instant::now();
        let mut up = track(now);
        up.sdp_rids = crate::sdp_munge::simulcast_send_rids("a=simulcast:send h;h;f\r\n");
        assert_eq!(up.sdp_rids, ["h", "h", "f"]);
        assert_eq!(
            crate::sdp_munge::simulcast_send_rids("a=simulcast:send h;;f\r\n"),
            ["h", "f"]
        );
        up.rebuild_layers(now);
        assert_eq!(
            up.layers.iter().map(|l| l.rid.as_str()).collect::<Vec<_>>(),
            ["h", "f", "f"]
        );
        assert_eq!(layers::rid_for_spatial(&up.layers, 2), Some("f"));
        assert_eq!(layers::spatial_for_rid(&up.layers, "f"), 1);
        assert!(up.observe_layer_ssrc(2, 300, 301));
        let expected = up.layers.clone();
        up.update_spec(up.spec.clone(), now + Duration::from_secs(1));
        assert_eq!(up.layers, expected);
        assert_eq!(up.layers[2].ssrc, 300);
        assert_eq!(up.layers[2].repair_ssrc, 301);
    }

    #[test]
    fn simulcast_layers_bind_independent_ssrcs_by_spatial() {
        let now = Instant::now();
        let mut up = track(now);
        up.sdp_rids = vec!["q".into(), "h".into(), "f".into()];
        up.rebuild_layers(now);
        assert_eq!(up.layers.len(), 3);
        assert!(up.observe_layer_ssrc(0, 100, 0));
        assert!(up.observe_layer_ssrc(1, 200, 21));
        assert!(up.observe_layer_ssrc(2, 300, 0));
        for (spatial, ssrc, repair) in [(0, 100, 0), (1, 200, 21), (2, 300, 0)] {
            let layer = up
                .layers
                .iter()
                .find(|l| l.spatial_layer == spatial)
                .unwrap();
            assert_eq!(layer.ssrc, ssrc);
            assert_eq!(layer.repair_ssrc, repair);
        }
        // An unknown spatial layer binds nothing.
        assert!(!up.observe_layer_ssrc(5, 400, 0));
    }

    #[test]
    fn reference_reports_use_receiver_buffer_layer_not_svc_packet_layer() {
        use rtc_core::model::{TrackCodec, VideoLayerMode};

        let now = Instant::now();
        let mut up = track(now);
        up.sdp_rids = vec!["q".into(), "h".into(), "f".into()];
        up.rebuild_layers(now);
        for (rid, expected) in [
            (None, 0),
            (Some("q"), 0),
            (Some("h"), 1),
            (Some("f"), 2),
            (Some("unknown"), 0),
        ] {
            assert_eq!(up.reference_report_layer(rid.map(Into::into)), expected);
        }
        up.spec.codecs.push(TrackCodec {
            mime_type: up.mime.clone(),
            mid: String::new(),
            cid: "camera".into(),
            sdp_cid: String::new(),
            layers: vec![],
            layer_mode: VideoLayerMode::MultipleSpatialLayersPerStream,
        });
        for rid in [None, Some("q"), Some("h"), Some("f"), Some("unknown")] {
            assert_eq!(up.reference_report_layer(rid.map(Into::into)), 0);
        }
    }

    #[test]
    fn pli_uses_requested_rid_for_unknown_mode_and_shared_buffer_for_multiple() {
        use rtc_core::model::{TrackCodec, VideoLayerMode};

        let now = Instant::now();
        let mut up = track(now);
        up.spec.codecs.push(TrackCodec {
            mime_type: up.mime.clone(),
            layer_mode: VideoLayerMode::from_i32(99),
            ..Default::default()
        });
        up.sdp_rids = vec!["q".into(), "h".into(), "f".into()];
        up.rebuild_layers(now);
        up.svc = true;
        let throttle = PliThrottle {
            low: Duration::from_secs(1),
            mid: Duration::from_secs(1),
            high: Duration::from_secs(1),
        };
        assert_eq!(up.pli_allowed(2, &throttle, now), Some(Some(Rid::from("f"))));
        assert_eq!(up.pli_allowed(0, &throttle, now), Some(Some(Rid::from("q"))));
        assert_eq!(up.pli_allowed(2, &throttle, now), None);

        up.spec.codecs[0].layer_mode = VideoLayerMode::MultipleSpatialLayersPerStream;
        up.svc = false;
        let later = now + Duration::from_secs(10);
        assert_eq!(up.pli_allowed(2, &throttle, later), Some(None));
        assert_eq!(up.pli_allowed(0, &throttle, later), None);

        // A named SVC source still owns buffer zero, even if its RID is
        // mapped to S2 in the simulcast metadata.
        let high = Some(Rid::from("f"));
        up.bind_video_source(high, later);
        assert_eq!(up.pli_allowed(1, &throttle, later), Some(high));
        assert_eq!(up.pli_allowed(2, &throttle, later), None);
        assert!(up.seed_due(0, later + Duration::from_secs(1)));
        let received = later + Duration::from_secs(1);
        up.observe_seed_frame(high, true, received);
        assert!(up.seed_deadline().is_none());
        up.seed_after_dd_restart(high, received);
        assert!(up.seed_due(0, received + Duration::from_secs(1)));
        assert!(!up.seed_due(2, received + Duration::from_secs(1)));
    }

    #[test]
    fn unknown_vp9_mode_with_no_rid_only_addresses_the_base_pli_buffer() {
        use rtc_core::model::{TrackCodec, VideoLayerMode};

        let now = Instant::now();
        let mut up = track(now);
        up.svc = true;
        up.spec.codecs.push(TrackCodec {
            mime_type: "video/vp9".into(),
            mid: String::new(),
            cid: "camera".into(),
            sdp_cid: String::new(),
            layers: vec![],
            layer_mode: VideoLayerMode::from_i32(99),
        });
        let throttle = PliThrottle {
            low: Duration::from_secs(1),
            mid: Duration::from_secs(1),
            high: Duration::from_secs(1),
        };
        assert!(up.base_buffer_only());
        assert_eq!(up.pli_allowed(2, &throttle, now), None);
        assert_eq!(up.pli_allowed(1, &throttle, now), None);
        assert_eq!(up.pli_allowed(0, &throttle, now), Some(None));
        up.mime = "video/av1".into();
        up.spec.codecs[0].mime_type = up.mime.clone();
        assert_eq!(up.pli_allowed(1, &throttle, now + Duration::from_secs(1)), None);
        up.spec.codecs[0].layer_mode = VideoLayerMode::MultipleSpatialLayersPerStream;
        assert!(!up.base_buffer_only());
        assert_eq!(
            up.pli_allowed(2, &throttle, now + Duration::from_secs(1)),
            Some(None)
        );
    }
    #[test]
    fn rebind_checks_initial_codec_again_only_on_receiver_replacement() {
        let now = Instant::now();
        let mut up = track(now);
        up.spec.codecs.push(rtc_core::model::TrackCodec {
            mime_type: "video/VP9".into(),
            ..Default::default()
        });
        let original = up.transport;
        for (tid, mid, retained) in [
            (original, up.mid, true),
            (original, Mid::from("1"), false),
            (TransportId::next(), Mid::from("1"), false),
        ] {
            up.started = true;
            up.rebind_source(tid, mid, vec![], "video/VP9", up.spec.clone(), now);
            assert_eq!(up.accepts_initial_codec("video/VP8"), retained);
            assert!(up.accepts_initial_codec("video/VP9"));
        }
    }

    #[test]
    fn rebind_restarts_layer_activity_and_pli_only_for_a_new_receiver() {
        let now = Instant::now();
        let mut up = track(now);
        up.set_mime("video/VP8", now);
        let throttle = PliThrottle {
            low: Duration::from_secs(1),
            mid: Duration::from_secs(1),
            high: Duration::from_secs(1),
        };
        up.observe_layer_count(0, 1, now);
        assert!(up.pli_allowed(0, &throttle, now).is_some());
        let sr = str0m::rtp::rtcp::SenderInfo {
            ssrc: 42.into(),
            ntp_time: std::time::UNIX_EPOCH + Duration::from_secs(10),
            rtp_time: str0m::media::MediaTime::from_90khz(9000),
            sender_packet_count: 1,
            sender_octet_count: 100,
        };
        up.publisher_reports[0] = Some((sr, now));
        for (tid, retained) in [(up.transport, true), (TransportId::next(), false)] {
            up.rebind_source(
                tid,
                up.mid,
                up.sdp_rids.clone(),
                "video/VP8",
                up.spec.clone(),
                now,
            );
            assert_eq!(up.publisher_report(42).is_some(), retained);
            assert_eq!(up.layer_available(0, now), retained);
            assert_eq!(up.pli_allowed(0, &throttle, now).is_none(), retained);
        }
        // New stream, same cumulative packet count as the previous one.
        up.observe_layer_count(0, 1, now);
        assert!(up.layer_available(0, now));
    }

    #[test]
    fn retained_rid_moves_its_pending_keyframe_retry_and_throttle() {
        let now = Instant::now();
        let mut up = track(now);
        let throttle = PliThrottle {
            low: Duration::from_secs(1),
            mid: Duration::from_secs(1),
            high: Duration::from_millis(200),
        };
        let high = Some(Rid::from("f"));
        up.renegotiate_receiver(vec!["q".into(), "f".into()], false, now);
        up.bind_video_source(high, now);
        up.observe_frame(1, high, now);
        assert_eq!(up.pli_allowed(1, &throttle, now), Some(high));
        let offer = now + Duration::from_millis(500);
        let rids = vec!["q".into(), "h".into(), "f".into()];
        up.renegotiate_receiver(rids.clone(), false, offer);
        assert_eq!(up.highest_published_rid(), Some(2));
        assert_eq!(up.available(offer), [false; 3]);
        let due = now + Duration::from_secs(1);
        assert_eq!(up.seed_deadline(), Some(due));
        assert_eq!(up.pli_allowed(2, &throttle, offer), None);
        assert_eq!(up.pli_allowed(1, &throttle, offer), Some(Some(Rid::from("h"))));
        assert!(!up.seed_due(1, due));
        assert!(up.seed_due(2, due));
        assert_eq!(up.pli_allowed(2, &throttle, due), Some(high));
        up.renegotiate_receiver(rids, true, due);
        assert_eq!(up.highest_published_rid(), None);
        assert_eq!(up.seed_deadline(), None);
        assert_eq!(up.pli_allowed(2, &throttle, due), Some(high));
        // A fresh receiver binds at the new index and gets the high interval.
        up.bind_video_source(high, due);
        assert_eq!(up.pli_allowed(2, &throttle, due), Some(high));
        assert_eq!(up.pli_allowed(2, &throttle, due + throttle.high), Some(high));
    }

    #[test]
    fn zero_pli_throttle_keeps_buffer_default_per_encoding() {
        let now = Instant::now();
        let mut up = track(now);
        up.svc = false;
        let throttle = PliThrottle {
            low: Duration::ZERO,
            mid: Duration::from_millis(80),
            high: Duration::ZERO,
        };
        up.renegotiate_receiver(vec!["q".into(), "f".into()], false, now);
        // S2 has no buffer yet. A MID-only request would target q instead.
        assert_eq!(up.pli_allowed(2, &throttle, now), None);
        up.renegotiate_receiver(vec!["q".into(), "h".into(), "f".into()], false, now);
        for layer in [0, 1, 2] {
            assert!(up.pli_allowed(layer, &throttle, now).is_some());
            let ms = if layer == 1 { 80 } else { 500 };
            let deadline = now + Duration::from_millis(ms);
            let early = deadline - Duration::from_nanos(1);
            assert!(up.pli_allowed(layer, &throttle, early).is_none());
            assert!(up.pli_allowed(layer, &throttle, deadline).is_some());
        }
    }

    #[test]
    fn rid_expansion_keeps_unchanged_encodings_bitrate_and_partial_window() {
        let start = Instant::now();
        let mut up = track(start);
        up.set_mime("video/VP8", start);
        up.renegotiate_receiver(vec!["q".into(), "f".into()], false, start);
        up.configure_bitrate_reports(Default::default());
        for layer in 0..=1 {
            up.record_bitrate_bytes(layer, 0, 100, start);
        }
        let first = start + Duration::from_secs(1);
        assert!(up.advance_bitrate_reports(first));
        up.record_bitrate_bytes(0, 0, 50, first);
        let expanded = vec!["q".into(), "h".into(), "f".into()];
        up.renegotiate_receiver(expanded.clone(), false, first + Duration::from_millis(500));
        assert_eq!(up.cost_completed_at, [Some(first), None, None]);
        assert_eq!(up.bitrates(), [800, 0, 0]);
        let second = first + Duration::from_secs(1);
        up.advance_bitrate_reports(second);
        assert_eq!(up.bitrates(), [400, 0, 0]);
        up.renegotiate_receiver(expanded, true, second);
        assert_eq!(up.cost_completed_at, [None; 3]);
        assert_eq!(up.bitrates(), [0; 3]);
    }

    #[test]
    fn dynacast_resume_discards_only_the_restarted_trackers_bitrate_window() {
        let start = Instant::now();
        let mut up = track(start);
        up.svc = false;
        up.configure_bitrate_reports(Default::default());
        up.set_expected_at(0, start);
        for layer in 0..=1 {
            up.record_bitrate_bytes(layer, 0, 100, start);
        }
        let first = start + Duration::from_secs(1);
        assert!(up.advance_bitrate_reports(first));
        up.take_bitrate_price_change();
        up.record_bitrate_bytes(1, 0, 300, first);
        let resume = first + Duration::from_millis(500);
        up.set_expected_at(1, resume);
        assert_eq!(up.stats[0].bitrate_bps, 800);
        assert_eq!(up.cost_completed_at[0], Some(first));
        assert_eq!(up.stats[1].bitrate_bps_t, [0; 4]);
        assert_eq!(up.cost_completed_at[1], None);
        assert_eq!(up.bitrate_started_at[1], None);
        up.record_bitrate_bytes(1, 0, 50, resume);
        up.advance_bitrate_reports(resume + Duration::from_secs(1));
        assert_eq!(up.stats[1].bitrate_bps, 400);

        // DependencyDescriptorTracker.Reset is a no-op for the shared worker.
        up.dd_bitrate_aggregated = true;
        up.stats[1].dd_bitrates[0] = 900;
        up.stats[1].dd_window_bytes[0] = 70;
        let before = up.bitrate_started_at;
        up.set_expected_at(0, resume + Duration::from_secs(2));
        up.set_expected_at(1, resume + Duration::from_secs(3));
        assert_eq!(up.stats[1].dd_bitrates[0], 900);
        assert_eq!(up.stats[1].dd_window_bytes[0], 70);
        assert_eq!(up.bitrate_started_at, before);
    }

    #[test]
    fn bitrate_ticker_skips_missed_ticks_without_drifting_or_repricing_elapsed_time() {
        let start = Instant::now();
        for dd in [false, true] {
            let mut up = track(start);
            up.svc = false;
            up.configure_bitrate_reports(Default::default());
            up.dd_bitrate_aggregated = dd;
            up.bitrate_started_at[0] = Some(start);
            for (ms, bytes, next) in [(2_250, 225, 3), (3_000, 75, 4)] {
                let stat = &mut up.stats[0];
                if dd {
                    stat.dd_window_bytes[0] = bytes;
                } else {
                    stat.window_bytes = bytes;
                    stat.window_bytes_t[0] = bytes;
                }
                let at = start + Duration::from_millis(ms);
                assert_eq!(up.advance_bitrate_reports(at), next == 3);
                up.take_bitrate_price_change();
                let stat = &up.stats[0];
                let rate = if dd { stat.dd_bitrates[0] } else { stat.bitrate_bps_t[0] };
                assert_eq!(rate, 800);
                assert_eq!(up.cost_completed_at[0], Some(at));
                assert_eq!(up.next_bitrate_report(), Some(start + Duration::from_secs(next)));
            }
        }
    }

    #[test]
    fn bitrate_availability_tracks_zero_crossings_not_rate_jitter() {
        let now = Instant::now();
        for dd in [false, true] {
            let mut up = track(now);
            up.svc = false;
            up.configure_bitrate_reports(Default::default());
            up.dd_bitrate_aggregated = dd;
            up.bitrate_started_at[0] = Some(now);
            for (second, bytes, changed) in [
                (1, [100, 0, 0, 0], true),
                (2, [150, 0, 0, 0], false),
                (3, [100, 50, 0, 0], true),
                (4, [150, 0, 0, 0], true),
                (5, [0; 4], true),
                (6, [0; 4], false),
            ] {
                let stat = &mut up.stats[0];
                if dd {
                    stat.dd_window_bytes = bytes;
                } else {
                    stat.window_bytes = bytes.iter().sum();
                    stat.window_bytes_t = bytes;
                }
                let at = now + Duration::from_secs(second);
                assert_eq!(up.advance_bitrate_reports(at), changed, "dd={dd} t={second}");
                let stat = &up.stats[0];
                let rates = if dd { stat.dd_bitrates } else { stat.bitrate_bps_t };
                assert_eq!(rates, bytes.map(|n| n * 8));
            }
        }
    }

    #[test]
    fn layer_resume_requires_more_than_half_a_quality_window() {
        let start = Instant::now();
        for (ms, expected) in [(2499, 20.0), (2500, 100.0), (4000, 100.0)] {
            let mut up = track(start);
            up.scorer.mark_rtcp(start - Duration::from_secs(1));
            up.set_expected_at(-1, start);
            up.set_expected_at(0, start + Duration::from_millis(ms));
            // An unchanged grant must not restart the grace period.
            up.set_expected_at(0, start + Duration::from_millis(4500));
            let end = start + Duration::from_secs(5);
            up.scorer.add_sample(0, None, end);
            assert_eq!(up.scorer.update(end), expected, "resume at {ms} ms");
            let next = end + Duration::from_secs(5);
            up.scorer.add_sample(0, None, next);
            assert_eq!(up.scorer.update(next), 20.0);
        }
    }

    #[test]
    fn delayed_layer_wake_keeps_the_same_status_when_media_arrives_first() {
        let start = Instant::now();
        let late = start + Duration::from_millis(1100);
        for frame in [false, true] {
            for timer_first in [false, true] {
                let mut up = track(start);
                up.set_mime("video/VP8", start);
                if frame {
                    up.frame_trackers[1] = Some(crate::stream_tracker::FrameTracker::new(5.0));
                    up.observe_layer_frame(1, true, 0, start);
                    up.observe_layer_frame(1, true, 3000, start + Duration::from_millis(33));
                } else {
                    up.observe_layer_count(1, 5, start);
                }
                assert!(up.advance_layer_activity(start + Duration::from_millis(40)));
                if timer_first {
                    assert!(!up.advance_layer_activity(late));
                }
                if frame {
                    up.observe_layer_frame(1, false, 6000, late);
                } else {
                    up.observe_layer_count(1, 6, late);
                }
                assert!(!up.advance_layer_activity(late), "frame={frame}, timer_first={timer_first}");
                assert!(up.layer_available(1, late));
                let next = up.next_layer_change().unwrap();
                assert!(next > late);
                assert!(up.advance_layer_activity(next));
                assert!(!up.layer_available(1, next));
            }
        }
    }

    #[test]
    fn first_packet_restores_quality_between_tracker_polls() {
        let now = Instant::now();
        let mut up = track(now);
        up.max_seen_temporal = Some(0);
        up.update_layer_quality(now);
        up.observe_layer_count(0, 1, now + Duration::from_millis(10));
        let end = now + Duration::from_millis(40);
        up.scorer.add_sample(100, None, end);
        // Only the first quarter of the window was missing the base layer.
        assert!((up.scorer.update(end) - 93.0).abs() < 1e-6);
    }

    #[test]
    fn max_layer_change_reports_rises_expiry_and_recovery_once() {
        let now = Instant::now();
        let mut up = track(now);
        up.sdp_rids = vec!["q".into(), "h".into(), "f".into()];
        up.rebuild_layers(now);
        up.set_expected_at(2, now);
        assert!(up.take_max_layer_changes(now).is_empty());
        up.observe_frame(0, None, now);
        up.observe_frame(2, None, now);
        assert_eq!(up.take_max_layer_changes(now), [0, 2]);
        up.observe_frame(1, None, now);
        assert!(up.take_max_layer_changes(now).is_empty());
        let dry = now + Duration::from_secs(30);
        assert_eq!(up.take_max_layer_changes(dry), [-1]);
        assert!(up.take_max_layer_changes(dry).is_empty());
        up.observe_frame(0, None, dry);
        assert_eq!(up.take_max_layer_changes(dry), [0]);
    }

    #[test]
    fn publisher_quality_tracks_active_layers_and_temporal_recovery() {
        let now = Instant::now();
        let mut up = track(now);
        up.max_seen_temporal = Some(2);
        up.observe_frame(0, None, now);
        assert_eq!(up.publisher_distance(now), 0.0);
        up.sdp_rids = vec!["q".into(), "h".into(), "f".into()];
        up.rebuild_layers(now);
        // Adding RIDs alone does not request higher quality.
        assert_eq!(up.max_expected_spatial(), 0);
        up.set_expected_at(2, now);
        up.max_seen_temporal = Some(2);
        up.observe_frame(0, None, now);
        up.stats[2].bitrate_bps_t = [100, 200, 300, 0];
        assert_eq!(up.publisher_distance(now), 2.0);
        up.observe_frame(2, None, now);
        up.stats[2].bitrate_bps_t = [100, 0, 0, 0];
        up.update_layer_quality(now);
        assert_eq!(up.publisher_distance(now), 2.0 / 3.0);
        let end = now + Duration::from_secs(1);
        up.scorer.add_sample(100, None, end);
        assert!((up.scorer.update(end) - (100.0 - 0.8 * 35.0 * 2.0 / 3.0)).abs() < 1e-6);
        up.stats[2].bitrate_bps_t = [100, 200, 300, 0];
        up.observe_frame(2, None, end);
        assert_eq!(up.publisher_distance(end), 0.0);
        let dry = end + Duration::from_secs(30);
        assert_eq!(up.publisher_distance(dry), 3.0);
        up.set_expected_at(0, dry);
        assert_eq!(up.publisher_distance(dry), 1.0);
        up.set_expected_at(-1, dry);
        assert_eq!(up.publisher_distance(dry), 0.0);
    }

    #[test]
    fn new_temporal_ceiling_wakes_allocator_between_bitrate_reports() {
        let start = Instant::now();
        let mut up = track(start);
        up.set_mime("video/VP8", start);
        up.bitrate_intervals = Some([Some(Duration::from_millis(600)); 3]);
        for ms in [0, 600, 1200, 1800] {
            let now = start + Duration::from_millis(ms);
            up.observe_layer_count(0, ms / 600 + 1, now);
            if ms > 0 {
                assert_eq!(up.advance_bitrate_reports(now), ms != 1800);
                up.take_bitrate_price_change();
            }
            up.record_bitrate_bytes(0, 0, 500, now);
            if ms >= 600 {
                up.record_bitrate_bytes(0, 1, 500, now);
            }
            if ms == 600 {
                let sample = start + Duration::from_secs(1);
                assert!(up.advance_bitrate_reports(sample));
                assert_eq!(up.max_seen_temporal, Some(0));
                assert!(!up.advance_bitrate_reports(sample));
            }
        }
        let next = start + Duration::from_secs(2);
        assert!(!up.take_bitrate_price_change());
        assert!(up.advance_bitrate_reports(next));
        assert_eq!(up.max_seen_temporal, Some(1));
        assert!(!up.advance_bitrate_reports(next));
    }

    #[test]
    fn temporal_ceiling_samples_completed_rates_on_the_receiver_clock() {
        let start = Instant::now();
        let mut up = track(start);
        up.set_mime("video/VP8", start);
        up.bitrate_intervals = Some([Some(Duration::from_millis(250)); 3]);
        for ms in [0, 250, 500, 750, 1000] {
            let now = start + Duration::from_millis(ms);
            up.advance_bitrate_reports(now);
            assert_eq!(up.max_seen_temporal, (ms == 1000).then_some(0));
            up.observe_layer_count(0, ms / 250 + 1, now);
            up.record_bitrate_bytes(0, 0, 500, now);
            if ms == 0 || ms == 1000 {
                up.record_bitrate_bytes(0, 1, 500, now);
            }
        }
        // A delayed manager sample keeps the original one-second phase.
        let late = start + Duration::from_millis(2250);
        up.observe_layer_count(0, 6, start + Duration::from_millis(1750));
        up.advance_bitrate_reports(late);
        assert_eq!(up.max_seen_temporal, Some(1));
        up.observe_layer_count(0, 7, late);
        for temporal in 0..=2 {
            up.record_bitrate_bytes(0, temporal, 500, late);
        }
        up.observe_layer_count(0, 8, start + Duration::from_millis(2750));
        up.advance_bitrate_reports(start + Duration::from_secs(3));
        assert_eq!(up.max_seen_temporal, Some(2));
    }

    #[test]
    fn stopped_encoding_cannot_raise_temporal_ceiling_from_residual_bytes() {
        let now = Instant::now();
        let mut up = track(now);
        up.set_mime("video/VP8", now);
        up.bitrate_intervals = Some([Some(Duration::from_secs(1)); 3]);
        up.observe_layer_count(0, 1, now);
        up.record_bitrate_bytes(0, 0, 500, now);
        up.observe_layer_count(1, 2, now);
        for temporal in 0..=1 {
            up.record_bitrate_bytes(1, temporal, 1000, now);
        }
        // S1 falls below five packets per cycle before its first report.
        up.observe_layer_count(0, 2, now + Duration::from_millis(750));
        let report = now + Duration::from_secs(1);
        up.advance_bitrate_reports(report);
        assert_eq!(up.available(report), [true, false, false]);
        assert!(up.bitrate_observation().bitrates[1][1] > 0);
        assert_eq!(up.max_seen_temporal, Some(0));
    }

    #[test]
    fn svc_published_ceiling_survives_tracker_reset_until_receiver_replacement() {
        let now = Instant::now();
        let mut up = track(now);
        up.svc = true;
        up.observe_frame(2, None, now);
        up.mark_paused(None);
        up.observe_frame(0, None, now);
        assert_eq!(up.svc_published, Some(2));
        up.reset_cost_measurements(now);
        assert_eq!(up.svc_published, Some(2));
        up.renegotiate_receiver(Vec::new(), true, now);
        assert_eq!(up.svc_published, None);
    }

    #[test]
    fn shared_bitrate_window_only_signals_availability_changes() {
        let now = Instant::now();
        let mut up = track(now);
        for (i, (bytes, changed)) in [(25_000, true), (50_000, false), (0, true), (25_000, true)]
            .into_iter().enumerate()
        {
            let start = now + Duration::from_secs(i as u64);
            if bytes > 0 {
                up.on_frame(0, None, 0, bytes, start);
            }
            assert_eq!(up.roll_bitrate_window(start + Duration::from_secs(1)), changed);
        }
    }

    #[test]
    fn temporal_ceiling_survives_quiet_windows_and_restart_until_receiver_replacement() {
        let now = Instant::now();
        let mut up = track(now);
        for temporal in 0..=2 {
            up.on_frame(0, None, temporal, 1000, now);
        }
        assert_eq!(up.max_seen_temporal, None);
        let later = now + Duration::from_secs(1);
        up.roll_bitrate_window(later);
        assert_eq!(up.max_seen_temporal, Some(2));
        up.on_frame(0, None, 0, 1000, later);
        up.roll_bitrate_window(later + Duration::from_secs(1));
        assert_eq!(up.bitrate_observation().bitrates[0], [8000, 0, 0, 0]);
        assert_eq!(up.max_seen_temporal, Some(2));
        let restart = later + Duration::from_millis(1250);
        let audio = AudioLevelParams {
            active_level: 35,
            min_percentile: 40,
            update_interval: Duration::from_millis(500),
            smooth_intervals: 2,
        };
        up.bitrate_intervals = Some([Some(Duration::from_millis(250)); 3]);
        up.advance_bitrate_reports(later + Duration::from_secs(1));
        let next = Some(now + Duration::from_secs(3));
        up.detected_source_restart(None, &audio, restart);
        assert_eq!(up.max_seen_temporal, Some(2));
        assert_eq!(up.next_temporal_sample(), next);
        assert_eq!(up.bitrate_observation().bitrates, [[0; 4]; 3]);
        let rids = vec!["q".into(), "f".into()];
        up.renegotiate_receiver(rids.clone(), false, restart);
        assert_eq!(up.max_seen_temporal, Some(2));
        assert_eq!(up.next_temporal_sample(), next);
        up.renegotiate_receiver(rids, true, restart);
        assert_eq!(up.max_seen_temporal, None);
        assert_eq!(up.temporal_sample_at, restart);
    }

    #[test]
    fn cost_epochs_only_publish_completed_windows_and_metadata_preserves_generation() {
        let now = Instant::now();
        let mut up = track(now);
        let generation = up.bitrate_observation().generation;
        up.on_frame(0, None, 0, 1000, now);
        up.roll_bitrate_window(now + Duration::from_millis(499));
        assert!(
            up.bitrate_observation()
                .completed_at
                .iter()
                .all(Option::is_none)
        );
        up.roll_bitrate_window(now + Duration::from_secs(1));
        let completed = up.bitrate_observation();
        assert_eq!(
            completed.completed_at,
            [Some(now + Duration::from_secs(1)); 3]
        );
        assert_eq!(completed.bitrates, [[8000, 0, 0, 0], [0; 4], [0; 4]]);
        assert_eq!(completed.generation, generation);
        let mut spec = up.spec.clone();
        spec.layers = up.layers.clone();
        for layer in &mut spec.layers {
            layer.bitrate = 9_000_000;
            layer.width += 16;
        }
        spec.muted = true;
        up.update_spec(spec, now + Duration::from_millis(1100));
        assert_eq!(up.bitrate_observation().generation, generation);
        assert_eq!(
            up.bitrate_observation().completed_at,
            completed.completed_at
        );
        assert_eq!(up.bitrates(), [8000, 0, 0]);
    }

    /// Go `StreamTracker.BitrateTemporalCumulative` (streamtracker.go:233-260): the
    /// reported column is the cumulative prefix of the measured temporal cells, and the
    /// first unmeasured cell clears every layer above it.
    #[test]
    fn temporal_cells_are_reported_as_cumulative_prefixes_with_a_gap_clearing_above() {
        assert_eq!(temporal_cumulative([0; 4]), [0; 4]);
        assert_eq!(temporal_cumulative([100, 0, 0, 0]), [100, 0, 0, 0]);
        assert_eq!(
            temporal_cumulative([100, 60, 30, 10]),
            [100, 160, 190, 200],
            "T2 is the rate of the stream through T2, not the rate of the T2 cell"
        );
        assert_eq!(temporal_cumulative([0, 80, 0, 0]), [0; 4]);
        assert_eq!(temporal_cumulative([100, 0, 30, 0]), [100, 0, 0, 0]);
    }

    /// The producer half of the ladder: bytes land in the temporal cell they were sent
    /// at, so a stream measured across two temporal layers prices two distinct steps.
    #[test]
    fn a_frame_charges_the_temporal_cell_it_was_sent_at() {
        let now = Instant::now();
        let mut up = track(now);
        up.record_bitrate_bytes(0, 0, 5_000, now);
        up.record_bitrate_bytes(0, 1, 3_000, now);
        up.roll_bitrate_window(now + Duration::from_secs(1));
        let observed = up.bitrate_observation().bitrates;
        assert_eq!(observed[0], [40_000, 64_000, 0, 0]);
        assert_eq!(crate::allocator::spatial_costs(&observed), [64_000, 0, 0]);
    }

    #[test]
    fn same_sid_codec_rid_and_source_rebinding_clear_completed_old_measurements() {
        let now = Instant::now();
        let mut up = track(now);
        let sid = up.sid.clone();
        let mut cache = crate::allocator::LayerBitrateCache::default();
        up.on_frame(0, None, 0, 50_000, now);
        up.roll_bitrate_window(now + Duration::from_secs(1));
        let old = up.bitrate_observation();
        assert_eq!(
            crate::allocator::spatial_costs(&cache.resolve(
                &sid,
                old,
                [0; 3],
                crate::layers::MAX_TEMPORAL,
                now + Duration::from_secs(1),
            ))[0],
            400_000
        );
        let changed = now + Duration::from_millis(1100);
        up.set_mime("video/VP8", changed);
        assert_ne!(up.bitrate_observation().generation, old.generation);
        assert!(
            up.bitrate_observation()
                .completed_at
                .iter()
                .all(Option::is_none)
        );
        assert_eq!(up.bitrates(), [0; 3]);
        assert_eq!(
            crate::allocator::spatial_costs(&cache.resolve(
                &sid,
                up.bitrate_observation(),
                [80_000, 0, 0],
                crate::layers::MAX_TEMPORAL,
                changed,
            ))[0],
            80_000
        );
        up.on_frame(0, None, 0, 10_000, changed);
        up.roll_bitrate_window(now + Duration::from_millis(2100));
        assert_eq!(up.bitrates()[0], 80_000);
        let before_rid = up.bitrate_observation().generation;
        up.rebind_source(
            up.transport,
            up.mid,
            vec!["q".into()],
            "video/VP8",
            up.spec.clone(),
            now + Duration::from_millis(2200),
        );
        assert_ne!(up.bitrate_observation().generation, before_rid);
        assert!(
            up.bitrate_observation()
                .completed_at
                .iter()
                .all(Option::is_none)
        );
        assert_eq!(up.sid, sid);
        let before_transport = up.bitrate_observation().generation;
        up.observe_ingress(None, 900, 880, 0);
        up.update_ingress_quality(now);
        up.svc = true;
        up.rebind_source(
            TransportId::next(),
            up.mid,
            up.sdp_rids.clone(),
            "video/VP8",
            up.spec.clone(),
            now + Duration::from_millis(2300),
        );
        assert_ne!(up.bitrate_observation().generation, before_transport);
        assert!(up.ingress_packets.is_empty());
        assert!(!up.svc);
    }

    /// A retained chain describes the source that sent it, so it may not outlive that source.
    #[test]
    fn a_source_rebinding_drops_the_retained_red_chain() {
        let now = Instant::now();
        let mut up = track(now);
        up.note_red_chain(4800, 7, &[0x68, 0x01, 0x02]);
        assert_eq!(&**up.red_chain(4800, 7, 7).unwrap(), &[0x68, 0x01, 0x02]);
        let mid = up.mid;
        let spec = up.spec.clone();
        let same_rids = up.sdp_rids.clone();
        // The same transport, MID and RIDs is the same publication, so the window stays readable.
        let transport = up.transport;
        up.rebind_source(
            transport,
            mid,
            same_rids.clone(),
            "audio/opus",
            spec.clone(),
            now + Duration::from_millis(10),
        );
        assert_eq!(
            &**up.red_chain(4800, 7, 7).unwrap(),
            &[0x68, 0x01, 0x02],
            "an identity-preserving rebind must not discard the chains the publication sent"
        );
        // A different transport is a different source: its frames have no claim on those bytes.
        up.rebind_source(
            TransportId::next(),
            mid,
            same_rids.clone(),
            "audio/opus",
            spec.clone(),
            now + Duration::from_millis(20),
        );
        assert!(
            up.red_chain(4800, 7, 7).is_none(),
            "the retained chain survived a source change"
        );
        // The new source's own blocks become attributable again.
        up.note_red_chain(4800, 40, &[0x68, 0x09]);
        assert_eq!(&**up.red_chain(4800, 40, 40).unwrap(), &[0x68, 0x09]);
        up.rebind_source(
            transport,
            mid,
            vec!["q".into()],
            "audio/opus",
            spec,
            now + Duration::from_millis(30),
        );
        assert!(
            up.red_chain(4800, 40, 40).is_none(),
            "a changed RID list is a new source description too"
        );
    }

    #[test]
    fn svc_costs_include_all_spatial_dependencies_and_temporal_cap_uses_source_clock() {
        let now = Instant::now();
        let mut up = track(now);
        let layers = crate::svc::Vp9Layers {
            ends: [Some(100), Some(300), Some(600)],
            temporal: 0,
        };
        for frame in 0..10 {
            up.on_svc_frame(
                layers,
                false,
                MediaTime::new(frame * 12_000, Frequency::NINETY_KHZ),
                now + Duration::from_micros(frame * 133_333),
            );
        }
        up.roll_bitrate_window(now + Duration::from_secs(2));
        assert_eq!(up.bitrates(), [4_000, 12_000, 24_000]);
        assert_eq!(
            up.svc_temporal_cap(8),
            3,
            "timestamps without source picture identifiers cannot invent measured rates"
        );
        for frame in 0..64u16 {
            let temporal = if frame % 4 == 0 {
                0
            } else if frame % 2 == 0 {
                1
            } else {
                2
            };
            for spatial in 0..3 {
                up.source_rates.observe_vp9_test_source(
                    spatial,
                    frame,
                    temporal,
                    u32::from(frame) * 3000,
                );
            }
        }
        assert_eq!(up.svc_temporal_cap(30), 2);
        assert_eq!(up.svc_temporal_cap(15), 1);
        assert_eq!(up.svc_temporal_cap(8), 0);
        assert_eq!(
            up.svc_temporal_cap(9),
            1,
            "original consumer chooses first sufficient cumulative rate"
        );
        assert_eq!(up.svc_temporal_cap(0), 3);
        assert!(!up.is_simulcast());
        let throttle = PliThrottle {
            low: Duration::ZERO,
            mid: Duration::ZERO,
            high: Duration::ZERO,
        };
        assert_eq!(up.pli_allowed(2, &throttle, now), Some(None));
        assert!(
            up.available(now + Duration::from_secs(1))
                .iter()
                .all(|available| *available)
        );
        up.mark_paused(None);
        assert_eq!(up.available(now + Duration::from_secs(1)), [false; 3]);
        up.set_mime("video/VP8", now + Duration::from_secs(2));
        assert!(!up.svc);
        assert_eq!(up.svc_temporal_cap(8), 3);
    }
}

#[cfg(test)]
mod original_consumer_oracle {
    use super::*;

    #[test]
    #[ignore = "requires fixed original Go temporal ceiling rows, never helper-generated expected output"]
    fn original_go_temporal_ceil_rows_match_the_ported_derivation() {
        let path =
            std::env::var("GO_TEMPORAL_CEIL_RESULTS").expect("actual original Go ceiling log");
        let input = std::fs::read_to_string(path).unwrap();
        let mut rows = 0;
        let mut zero_request = 0;
        let mut tables = std::collections::HashSet::new();
        for line in input.lines() {
            let Some(rest) = line
                .strip_prefix("TEMPORAL_CEIL ")
                .or_else(|| line.strip_prefix("MEASURED_TEMPORAL "))
            else {
                continue;
            };
            let (rates, tail) = rest.split_once("] ").expect("rates array then request");
            let rates: [f32; 4] = rates
                .trim_start_matches("rates=[")
                .split_whitespace()
                .map(|value| value.parse().unwrap())
                .collect::<Vec<f32>>()
                .try_into()
                .expect("original source has four temporal columns");
            let requested: u32 = tail
                .split("requested=")
                .nth(1)
                .unwrap()
                .split(' ')
                .next()
                .unwrap()
                .parse()
                .unwrap();
            let actual: u8 = tail
                .split("actual=")
                .nth(1)
                .unwrap()
                .trim()
                .parse()
                .unwrap();
            tables.insert(format!("{rates:?}"));
            zero_request += usize::from(requested == 0);
            assert_eq!(
                temporal_layer_for_spatial_fps(rates, requested),
                actual,
                "actual Go ceiling row {line}"
            );
            rows += 1;
        }
        assert_eq!(rows, 44, "every ceiling and measured-rate row must replay");
        assert_eq!(tables.len(), 4, "all four original rate tables must replay");
        assert_eq!(
            zero_request, 4,
            "the inner function answers layer 0 at fps 0, the caller gate answers 3"
        );
    }
}
