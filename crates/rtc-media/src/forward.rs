//! Media plane of the engine: subscriptions, frame forwarding with simulcast layer
//! switching, keyframe requests, mute/silence, dynacast, allocation, speakers and
//! connection quality (sfu-media.md §2-§7).

use std::collections::HashMap;
use std::time::{Duration, Instant};

use rtc_core::config::PliThrottle;
use rtc_core::ids::{ParticipantSid, TrackSid, TransportId};
use rtc_core::media_api::{
    AudioLevel as CoreAudioLevel, DownTrackSpec, MediaEvent, PublishedTrackSpec, QualitySample, QualityTrack,
};
use rtc_core::model::{StreamState, TrackKind};
use rtc_core::session::SubscriptionError;
use str0m::bwe::{Bitrate, BweKind};
use str0m::media::{KeyframeRequestKind, MediaData, MediaTime, Mid};
use str0m::stats::{MediaEgressStats, MediaIngressStats};

use crate::allocator::{self, AllocTrack, PRIORITY_DEFAULT, PRIORITY_SCREENSHARE};
use crate::codecs;
use crate::downtrack::{DownTrack, Forward, SILENCE_INTERVAL};
use crate::dynacast;
use crate::engine::MediaEngine;
use crate::layers::{INVALID_SPATIAL, MAX_SPATIAL};
use crate::quality;
use crate::transport::{IoCounters, Transport};
use crate::uptrack::UpTrack;

fn quality_sample(participant: &ParticipantSid, track: QualityTrack, score: f64) -> QualitySample {
    QualitySample {
        participant: participant.clone(),
        track,
        quality: quality::quality_of(score),
        score: quality::mos(score),
    }
}

impl UpTrack {
    pub(crate) fn publisher_quality_event(&self) -> MediaEvent {
        MediaEvent::TrackQualityChanged(quality_sample(
            &self.publisher,
            QualityTrack::Published(self.sid.clone()),
            self.scorer.score(),
        ))
    }
}

impl DownTrack {
    fn subscriber_quality_event(&self) -> MediaEvent {
        MediaEvent::TrackQualityChanged(quality_sample(
            &self.spec.subscriber,
            QualityTrack::Subscribed(self.spec.track_sid.clone()),
            self.scorer.score(),
        ))
    }
}

/// Go handleSignalEstimate reads BandwidthRequested for each video track.
/// A selector switch or a new bitrate window can precede the next allocation.
pub(crate) fn feedback_video_usage(
    t: &mut Transport,
    downs: &crate::slab::Slab<DownTrack>,
    ups: &crate::slab::Slab<UpTrack>,
    now: Instant,
) -> u64 {
    let tid = t.id();
    downs.iter()
        .filter(|(_, d)| d.allocator_transport() == Some(tid))
        .map(|(_, d)| {
            let grant = d.last_grant;
            let Some(up) = ups.get(d.up).filter(|_| grant.valid()) else {
                return d.last_requested_bps;
            };
            let rates = up.active_bitrates(up.bitrate_observation().bitrates, up.available(now));
            let layer = grant.spatial as usize;
            let rate = rates[layer][grant.temporal as usize];
            if rate == 0 {
                return d.last_requested_bps;
            }
            let overhead = d.mid.map_or(0, |mid| t.fec_overhead_percents(mid)[layer]);
            rate.saturating_add(rate.saturating_mul(u64::from(overhead)) / 100)
        })
        .fold(0u64, u64::saturating_add)
}

impl DownTrack {
    // Go installs the stream allocator listener only on a successful video
    // bind. A pending subscription already has a transport but its reports
    // must not interrupt a probe on the existing tracks.
    fn allocator_transport(&self) -> Option<TransportId> {
        if self.negotiated && self.is_video() && !self.codec_failed && self.close_deadline.is_none() {
            self.transport
        } else {
            None
        }
    }

    fn pause_reports(&self, transports: &mut HashMap<TransportId, Transport>) {
        if let (Some(tid), Some(mid)) = (self.transport, self.mid)
            && let Some(t) = transports.get_mut(&tid)
            && let Some(stream) = t.rtc.direct_api().stream_tx_by_mid(mid, None)
        {
            stream.pause_publisher_clock();
        }
    }

    // Go reads the live selector for padding and NACKs, even when the
    // packet that changed the target was dropped.
    pub(crate) fn sync_selector_state(&self, transport: &mut Transport, mid: Mid) {
        if let Some(stream) = transport.rtc.direct_api().stream_tx_by_mid(mid, None) {
            stream.set_primary_padding_paused(self.primary_padding_paused());
            if self.allocation_deficient {
                stream.set_rtx_max_spatial(self.rtx_max_spatial());
            }
        }
    }
}

// Go gates both WriteRTP and keyFrameRequester before layer selection.
// An undeliverable keyframe must not lock the layer before the first connection.
pub(crate) fn downtrack_writable(
    d: &DownTrack,
    transports: &HashMap<TransportId, Transport>,
) -> bool {
    d.negotiated
        && d.close_deadline.is_none()
        && !d.codec_failed
        && d.transport
            .and_then(|tid| transports.get(&tid))
            .is_some_and(|t| t.connected && t.usable())
}

// StreamAllocator.setState restarts the ping timer only on state changes.
pub(crate) fn allocator_interval(deficient: bool) -> std::time::Duration {
    if deficient {
        std::time::Duration::from_millis(100)
    } else {
        std::time::Duration::from_secs(15)
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum LayerChange {
    AwaitSample,
    Optimal,
    Resume,
    Upgrade(allocator::LayerGrant),
    Lower(allocator::LayerGrant),
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum AllocationPass<'a> {
    StableTracks(&'a [usize]),
    ReleaseHold,
    Cooperative(&'a HashMap<usize, LayerChange>, &'a [usize]),
    Rebuild,
    Retain,
    CatchUp,
    MediaProbe,
    PaddingProbe,
}

/// Go `BufferBase` stamps each packet with the temporal id its payload descriptor
/// carries (`buffer_base.go:1362-1427`): VP8 the partition `TID`, VP9 the layer
/// octet `TID`. H264/AV1-without-DD keep the default temporal 0.
fn frame_temporal(data: &MediaData) -> usize {
    match (data.params.spec().codec, data.codec_extra) {
        (str0m::format::Codec::Vp8, str0m::format::CodecExtra::Vp8(extra)) => {
            usize::from(extra.layer_index)
        }
        (str0m::format::Codec::Vp9, str0m::format::CodecExtra::Vp9(extra)) => {
            usize::from(extra.tid.unwrap_or(0))
        }
        _ => 0,
    }
}

// Coalesce subscribers by requested layer. Only the receiver knows
// whether two spatial layers actually share an RTP buffer.
pub(crate) fn request_layer_plis(
    transports: &mut HashMap<TransportId, Transport>,
    up: &mut UpTrack,
    requested: [bool; 3],
    throttle: &PliThrottle,
    io: &mut IoCounters,
    dirty: &mut Vec<TransportId>,
    now: Instant,
) {
    for (layer, wanted) in requested.into_iter().enumerate() {
        if wanted {
            request_pli(transports, up, layer as i32, throttle, io, dirty, now);
        }
    }
}

/// Request a PLI from the publisher for `spatial`, honouring the per-layer throttle.
pub(crate) fn request_pli(
    transports: &mut HashMap<TransportId, Transport>,
    up: &mut UpTrack,
    spatial: i32,
    throttle: &PliThrottle,
    io: &mut IoCounters,
    dirty: &mut Vec<TransportId>,
    now: Instant,
) {
    if !up.muted {
        send_buffer_pli(transports, up, spatial, throttle, io, dirty, now);
    }
}

// BufferBase.SetPaused leaves the keyframe seeder running. Dynacast
// stops it when the layer leaves the expected range. Both paths share
// the buffer throttle, including across mute and resume.
fn send_buffer_pli(
    transports: &mut HashMap<TransportId, Transport>,
    up: &mut UpTrack,
    spatial: i32,
    throttle: &PliThrottle,
    io: &mut IoCounters,
    dirty: &mut Vec<TransportId>,
    now: Instant,
) {
    if up.kind != TrackKind::Video {
        return;
    }
    let Some(t) = transports.get_mut(&up.transport).filter(|t| t.usable()) else {
        return;
    };
    let Some(mut w) = t.rtc.writer(up.mid) else {
        return;
    };
    let sent = up.try_pli(spatial, throttle, now, |rid| {
        w.request_keyframe(rid, KeyframeRequestKind::Pli)
            .inspect_err(|e| tracing::trace!(error = %e, "keyframe request failed"))
            .ok()
    });
    if sent.is_none() {
        return;
    }
    tracing::debug!(track = %up.sid, spatial, "PLI sent upstream");
    io.plis += 1;
    if !dirty.contains(&up.transport) {
        dirty.push(up.transport);
    }
}

#[derive(Default)]
pub(crate) struct LayerChanges {
    refresh_siblings: bool,
    changed: bool,
    refreshed: Vec<usize>,
    // No hash seeding or allocation on the unchanged packet path.
    affected: std::collections::BTreeSet<(TransportId, usize)>,
}

impl LayerChanges {
    pub(crate) fn source_layer_changed(&mut self, tid: TransportId, di: usize) {
        self.affected.insert((tid, di));
    }

    pub(crate) fn apply(
        mut self,
        engine: &mut MediaEngine,
        ui: usize,
        now: Instant,
        refresh: bool,
    ) {
        // Both size and FPS callbacks call UpdateVideoLayers for the whole publication,
        // even when the publisher keeps its original TrackInfo. Each receiver
        // uses its own sizes and FPS samples when applying pending settings.
        let mut siblings = Vec::new();
        if self.refresh_siblings
            && let Some(source) = engine.ups.get(ui)
            && let Some(group) = engine.codec_receivers.get(&source.sid)
        {
            for receiver in &group.receivers {
                if receiver.up == ui {
                    continue;
                }
                let Some(up) = engine.ups.get(receiver.up).filter(|up| up.sid == source.sid) else {
                    continue;
                };
                let changes = MediaEngine::refresh_subscriber_limits(up, &mut engine.downs, now);
                self.refreshed.extend(changes.refreshed);
                self.affected.extend(changes.affected);
                if changes.changed {
                    siblings.push(receiver.up);
                }
            }
        }
        engine.finish_settings_refresh(self.refreshed, &mut self.affected, now);
        for sibling in siblings {
            engine.update_dynacast(sibling, now);
        }
        if self.changed || refresh {
            engine.update_dynacast(ui, now);
        }
        engine.allocate_refreshed_tracks(self.affected, now);
    }
}

impl MediaEngine {
    // ------------------------------------------------------------------
    // subscriptions
    // ------------------------------------------------------------------

    pub(crate) fn subscribe(&mut self, spec: DownTrackSpec, now: Instant) {
        let key = (spec.subscriber.clone(), spec.track_sid.clone());
        // A republished SID must not reuse the retiring sender or its RTP clock.
        if let Some(&di) = self.down_by_key.get(&key)
            && self.downs.get(di).is_some_and(|d| d.up == DownTrack::DETACHED)
        {
            self.remove_down(di, now);
        }
        if let Some(&di) = self.down_by_key.get(&key) {
            // Resubscribe: restore settings immediately (subscriptionmanager.go:1508).
            if let Some(d) = self.downs.get_mut(di) {
                d.spec.stream_id = spec.stream_id;
                if d.close_deadline.take().is_some() {
                    d.silence_left = 0;
                    d.silence_next = None;
                }
                d.restore_settings(spec.settings);
            }
            self.on_settings_applied(di, now);
            return;
        }
        let Some(&ui) = self.up_by_sid.get(&spec.track_sid) else {
            self.events.push(MediaEvent::SubscriptionFailed {
                subscriber: spec.subscriber,
                track_sid: spec.track_sid,
                error: SubscriptionError::TrackNotFound,
            });
            return;
        };
        let Some(up) = self.ups.get(ui) else { return };
        let mut d = DownTrack::new(spec, up.kind, ui, up.spec.encrypted, &up.mime, now);
        d.sender_stereo = up.spec.stereo;
        d.pub_muted = up.muted;
        d.apply_settings_layers(up);
        d.subscriber_temporal_limit(up);
        d.scorer.set_muted(d.pub_muted || d.sub_muted, now);
        let di = self.downs.insert(d);
        self.down_by_key.insert(key, di);
        if let Some(d) = self.downs.get(di) {
            self.events.push(MediaEvent::SubscriptionPrepared {
                subscriber: d.spec.subscriber.clone(),
                track_sid: d.spec.track_sid.clone(),
            });
        }
        if let Some(up) = self.ups.get_mut(ui) {
            up.subscribers.push(di);
        }
        self.attach_down(di, now);
        // Video demand starts at codec negotiation, before applying the viewport.
        if self.downs.get(di).is_some_and(|d| !d.is_video()) {
            self.update_dynacast(ui, now);
        }
    }

    /// Go builds `dynacastManagerAudio` once, in `NewMediaTrack`, and only for
    /// an audio track whose `TrackInfo` declares more than one codec
    /// (mediatrack.go:161-167). A single-codec audio track has no manager, so
    /// nothing it notifies can reach the publisher; that is why the gate is
    /// codec count and not track kind.
    pub(crate) fn ensure_audio_dynacast(&mut self, ui: usize) {
        let Some(up) = self.ups.get(ui) else { return };
        if up.kind != TrackKind::Audio || up.spec.codecs.len() < 2 {
            return;
        }
        let sid = up.sid.clone();
        if self.audio_dynacast.contains_key(&sid) {
            return;
        }
        self.audio_dynacast.insert(sid, Default::default());
    }

    /// Go `SubscribedTrack.OnCodecNegotiated` (subscribedtrack.go:456-482): the
    /// negotiated mime of the down track is reported as enabled for that one
    /// subscriber, through the publisher's manager
    /// (mediatrack.go:189-195 → dynacastmanageraudio NotifySubscription). The
    /// mime is the codec receiver the down track follows, which is what pion
    /// negotiated for the publisher-side stream.
    pub(crate) fn notify_audio_codec_negotiated(&mut self, di: usize) {
        let Some(down) = self.downs.get(di) else {
            return;
        };
        if down.kind != TrackKind::Audio {
            return;
        }
        let Some(up) = self.ups.get(down.up) else {
            return;
        };
        if up.kind != TrackKind::Audio {
            return;
        }
        let sid = up.sid.clone();
        let publisher = up.publisher.clone();
        let subscriber = down.spec.subscriber.clone();
        // Upstream resolves the mime through the receiver that the negotiation
        // arrived on: subscribedtrack.go:456-459 returns unless
        // WrappedReceiver.DetermineReceiver(codec) reports the codec available in
        // that receiver's group, so a down track with no bound receiver in the
        // publisher's group announces nothing.
        let Some(mime) = self
            .codec_receivers
            .get(&sid)
            .and_then(|group| group.receivers.iter().find(|r| r.up == down.up))
            .map(|receiver| receiver.mime.clone())
        else {
            return;
        };
        // DetermineReceiver can satisfy an Opus subscriber from a RED
        // receiver without requesting another encoding from the publisher.
        // Only direct matches set needsPublish in OnCodecNegotiated.
        if let (Some(tid), Some(mid)) = (down.transport, down.mid)
            && !self.transports.get(&tid).is_some_and(|t| {
                t.any_negotiated_codec(mid, |codec| codec.eq_ignore_ascii_case(&mime))
            })
        {
            return;
        }
        let Some(manager) = self.audio_dynacast.get_mut(&sid) else {
            return;
        };
        let codecs = manager.notify_subscription(subscriber, &mime, true);
        if !codecs.is_empty() {
            self.events.push(MediaEvent::SubscribedAudioCodec {
                publisher,
                track_sid: sid,
                codecs,
            });
        }
    }

    pub(crate) fn flush_down(&mut self, di: usize, disable_blank_video: bool, now: Instant) -> bool {
        let Some(d) = self.downs.get_mut(di) else { return false };
        if d.close_deadline.is_some() {
            return true;
        }
        if d.is_video() {
            let supported = self.ups.get(d.up).is_some_and(|up| {
                up.mime.eq_ignore_ascii_case("video/vp8")
                    || up.mime.eq_ignore_ascii_case("video/h264")
            });
            if disable_blank_video || !supported {
                return false;
            }
        }
        if !downtrack_writable(d, &self.transports) || !d.begin_decoder_flush(now) {
            return false;
        }
        // Only the sender survives for blank frames. Remove its demand now,
        // preserving other subscriptions as Go RemoveTrack/AdjustState does.
        if let Some(tid) = d.transport {
            self.update_transport_allocation(tid, now, AllocationPass::Retain);
        }
        true
    }

    pub(crate) fn remove_down(&mut self, di: usize, now: Instant) {
        self.remove_down_inner(di, now, false);
    }

    fn remove_down_inner(&mut self, di: usize, now: Instant, resume: bool) {
        // Both retirement and the next bind reset the stream's report source.
        let mut cached = self.downs.get(di).filter(|_| resume).and_then(|d| {
            d.cache_sender(&self.ups.get(d.up)?.one_dd)
        });
        if let Some(sender) = &mut cached
            && let Some(tid) = self.downs.get(di).and_then(|d| d.transport)
            && let Some(t) = self.transports.get_mut(&tid)
            && let Some(stream) = t.rtc.direct_api().stream_tx_by_mid(sender.mid, None)
        {
            sender.reports = Some(stream.take_sender_resume_state());
        }
        self.retire_receiver_report_source(di);
        self.detach_sender(di, now, cached);
        let Some(d) = self.downs.remove(di) else {
            return;
        };
        self.down_by_key
            .remove(&(d.spec.subscriber.clone(), d.spec.track_sid.clone()));
        if let Some(u) = self.ups.get_mut(d.up) {
            u.subscribers.retain(|x| *x != di);
        }
        self.update_dynacast(d.up, now);
        if let Some(tid) = d.transport {
            // Go RemoveTrack posts AdjustState, not AllocateAllTracks.
            self.update_transport_allocation(tid, now, AllocationPass::Retain);
        }
        self.events.push(MediaEvent::SubscriptionRemoved {
            subscriber: d.spec.subscriber,
            track_sid: d.spec.track_sid,
        });
    }

    pub(crate) fn unpublish(&mut self, sid: &TrackSid, now: Instant) {
        self.retire_publication(sid, true, now);
    }

    pub(crate) fn retire_publication(&mut self, sid: &TrackSid, flush: bool, now: Instant) {
        let retiring = self
            .ups
            .iter()
            .filter(|(_, up)| &up.sid == sid)
            .map(|(ui, _)| ui)
            .collect::<Vec<_>>();
        for ui in retiring {
            self.retire_receiver_traffic(ui, now);
        }
        self.published.remove(sid);
        for t in self.transports.values_mut() {
            t.expected.retain(|e| &e.sid != sid);
        }
        // Remove the logical publication first; no late per-codec dynacast
        // event may resurrect an unpublished track.
        self.up_by_sid.remove(sid);
        self.codec_receivers.remove(sid);
        self.audio_dynacast.remove(sid);
        let receivers = self
            .ups
            .iter()
            .filter(|(_, up)| &up.sid == sid)
            .map(|(ui, _)| ui)
            .collect::<Vec<_>>();
        for ui in receivers {
            let subscribers = self
                .ups
                .get(ui)
                .map(|up| up.subscribers.clone())
                .unwrap_or_default();
            for di in subscribers {
                if flush && self.flush_down(di, false, now) {
                    // Slab indices can be reused immediately. The last negotiated
                    // payload type suffices to finish the sender independently.
                    self.downs.get_mut(di).unwrap().up = DownTrack::DETACHED;
                } else {
                    self.remove_down_inner(di, now, !flush);
                }
            }
            if let Some(up) = self.ups.remove(ui) {
                self.up_by_mid.retain(|_, index| *index != ui);
                if let Some(transport) = self.transports.get_mut(&up.transport) {
                    transport.rtc.clear_publisher_rtt(up.mid);
                    transport.remote_mids.remove(&up.mid);
                    transport.remote_info.remove(&up.mid);
                    transport.publication_rtp.remove(&up.mid);
                }
            }
        }
    }

    pub(crate) fn update_published(&mut self, spec: PublishedTrackSpec, now: Instant) {
        for t in self.transports.values_mut() {
            for e in t.expected.iter_mut().filter(|e| e.sid == spec.sid) {
                *e = spec.clone();
            }
        }
        self.published.insert(spec.sid.clone(), spec.clone());
        let primary = self.up_by_sid.get(&spec.sid).copied();
        let mut refresh = Vec::new();
        let mut refreshed = Vec::new();
        let mut affected = std::collections::BTreeSet::new();
        let mut mute_changed = false;
        // Go UpdateVideoLayers reapplies settings to every subscriber, including
        // those bound to a different codec of the same publication. Finish all
        // layer changes before spending a shared subscriber transport's budget.
        for (ui, up) in self.ups.iter_mut() {
            if up.sid != spec.sid {
                continue;
            }
            mute_changed |= up.muted != spec.muted;
            up.update_spec(spec.clone(), now);
            let changes = Self::refresh_subscriber_limits(up, &mut self.downs, now);
            if changes.changed || (Some(ui) == primary && !up.subscribers.is_empty()) {
                refresh.push(ui);
            }
            affected.extend(changes.affected);
            refreshed.extend(changes.refreshed);
        }
        self.finish_settings_refresh(refreshed, &mut affected, now);
        for ui in refresh {
            self.update_dynacast(ui, now);
        }
        self.allocate_refreshed_tracks(affected, now);
        if mute_changed {
            self.set_publisher_muted(&spec.sid, spec.muted, now);
        }
    }

    pub(crate) fn set_publisher_muted(&mut self, sid: &TrackSid, muted: bool, now: Instant) {
        // MediaTrack.SetMuted forces the current codec demand once per
        // publication before unmuting, even with multiple receiver rows.
        if !muted
            && let Some(manager) = self.audio_dynacast.get_mut(sid)
            && let Some(up) = self.up_by_sid.get(sid).and_then(|ui| self.ups.get(*ui))
        {
            let codecs = manager.force_update();
            if !codecs.is_empty() {
                self.events.push(MediaEvent::SubscribedAudioCodec {
                    publisher: up.publisher.clone(),
                    track_sid: sid.clone(),
                    codecs,
                });
            }
        }
        if let Some(spec) = self.published.get_mut(sid) {
            spec.muted = muted;
        }
        for transport in self.transports.values_mut() {
            for expected in transport
                .expected
                .iter_mut()
                .filter(|track| &track.sid == sid)
            {
                expected.muted = muted;
            }
        }
        let receivers = self
            .ups
            .iter()
            .filter(|(_, up)| &up.sid == sid)
            .map(|(ui, _)| ui)
            .collect::<Vec<_>>();
        // PubMute calls OnSubscriptionChanged in Go. Apply all codec receiver
        // changes before reallocating each affected subscriber transport once.
        let mut affected = std::collections::BTreeMap::<_, Vec<_>>::new();
        let mut resumed = Vec::new();
        for &ui in &receivers {
            let Some(up) = self.ups.get_mut(ui) else {
                continue;
            };
            if up.muted == muted {
                continue;
            }
            up.muted = muted;
            up.spec.muted = muted;
            up.reset_stream_trackers();
            up.set_bitrate_muted(muted, now);
            let before = up.scorer.score();
            up.scorer.set_muted(muted, now);
            if up.scorer.score() != before && self.up_by_sid.get(sid) == Some(&ui) {
                self.events.push(up.publisher_quality_event());
            }
            up.update_layer_quality(now);
            if let Some(dynacast) = up.dynacast.as_mut() {
                dynacast.set_muted(muted);
            }
            for &di in &up.subscribers {
                let Some(d) = self.downs.get_mut(di) else {
                    continue;
                };
                let before = d.scorer.score();
                d.set_pub_muted(muted, now);
                if d.negotiated && d.scorer.score() != before {
                    self.events.push(d.subscriber_quality_event());
                }
                if muted {
                    d.pause_reports(&mut self.transports);
                }
                if d.negotiated
                    && d.is_video()
                    && let Some(tid) = d.transport
                {
                    affected.entry(tid).or_default().push(di);
                }
            }
            if !muted {
                resumed.push(ui);
            }
        }
        for (tid, tracks) in affected {
            self.allocate_changed_tracks(tid, &tracks, now, false);
        }
        for ui in resumed {
            self.resume_receiver(ui, now);
        }
        if !muted
            && let Some(ui) = receivers
                .into_iter()
                .find(|ui| self.ups.get(*ui).is_some_and(|up| up.dynacast.is_some()))
        {
            self.commit_dynacast(ui, true, now);
        }
    }

    /// Reacquire the layer granted by the new allocation, not the pre-mute cap.
    fn resume_receiver(&mut self, ui: usize, now: Instant) {
        let Self {
            ups,
            downs,
            transports,
            io,
            dirty,
            cfg,
            ..
        } = self;
        let up = ups.get_mut(ui).unwrap();
        let available = up.available(now);
        let configured_layers = up.configured_layers();
        let mut want_pli = [false; 3];
        for &di in &up.subscribers {
            let Some(d) = downs.get_mut(di) else { continue };
            if d.refresh_up_target(available, configured_layers, up)
                && let (Some(tid), Some(mid)) = (d.transport, d.mid)
                && let Some(t) = transports.get_mut(&tid)
            {
                d.sync_selector_state(t, mid);
            }
            if d.wants_keyframe() && downtrack_writable(d, transports) {
                d.arm_layer_lock(now);
                want_pli[d.target.clamp(0, MAX_SPATIAL) as usize] = true;
            }
        }
        // Unmute: post keyframe requests so the subscribers re-lock (downtrack.go:1451).
        request_layer_plis(transports, up, want_pli, &cfg.rtc.pli_throttle, io, dirty, now);
    }

    fn apply_fec(
        d: &mut DownTrack,
        transports: &mut HashMap<TransportId, Transport>,
    ) -> Option<TransportId> {
        let fec = d.settings.fec?;
        let protection = crate::fec_send_flow::protection_from_proto(fec.mode, fec.level);
        if protection == d.fec_protection {
            return None;
        }
        d.fec_protection = protection;
        let tid = d.transport?;
        transports
            .get_mut(&tid)?
            .set_fec_protection(d.mid?, protection)
            .then_some(tid)
    }

    // Finish transport updates outside the publisher borrow. Batch allocation
    // until all subscribers have received their new protection and limits.
    fn finish_settings_refresh(
        &mut self,
        refreshed: Vec<usize>,
        affected: &mut std::collections::BTreeSet<(TransportId, usize)>,
        now: Instant,
    ) {
        for di in refreshed {
            if let Some(d) = self.downs.get_mut(di) {
                if d.negotiated && d.sub_muted {
                    self.events.push(d.subscriber_quality_event());
                }
                if let Some(tid) = Self::apply_fec(d, &mut self.transports) {
                    affected.insert((tid, di));
                }
                self.refresh_subscription_target(di, now);
            }
        }
    }

    // A size, FPS or protection change can affect several codec receivers.
    // Keep track identities until all settings have been applied, then post
    // one cooperative allocation per subscriber transport.
    fn allocate_refreshed_tracks(
        &mut self,
        affected: std::collections::BTreeSet<(TransportId, usize)>,
        now: Instant,
    ) {
        let mut entries = affected.into_iter().peekable();
        let mut batch = Vec::new();
        while let Some((tid, di)) = entries.next() {
            batch.push(di);
            if entries.peek().is_none_or(|(next, _)| *next != tid) {
                self.allocate_changed_tracks(tid, &batch, now, false);
                batch.clear();
            }
        }
    }

    /// Settings were applied (immediately or after the debounce).
    pub(crate) fn on_settings_applied(&mut self, di: usize, now: Instant) {
        self.apply_subscription_settings(di, now, false);
    }

    pub(crate) fn apply_subscription_settings(&mut self, di: usize, now: Instant, binding: bool) {
        let (ui, allocation_tid) = {
            let Self {
                ups,
                downs,
                transports,
                ..
            } = self;
            let Some(d) = downs.get_mut(di) else { return };
            let Some(up) = ups.get_mut(d.up) else { return };
            let previous = (d.sub_muted, d.max_spatial, d.subscriber_temporal_limit);
            let mut allocation_tid = Self::apply_fec(d, transports);
            d.apply_settings_layers(up);
            if previous.0 != d.sub_muted {
                if !d.sub_muted {
                    d.advance_stream_start(now);
                }
                d.update_audio_silence(d.sub_muted, now);
                if d.sub_muted {
                    d.pause_reports(transports);
                }
            }
            d.subscriber_temporal_limit(up);
            // Go's OnSubscribedLayerChanged and mute callbacks invalidate
            // the previous grant even if no new bandwidth sample arrives.
            if d.negotiated
                && d.is_video()
                && previous != (d.sub_muted, d.max_spatial, d.subscriber_temporal_limit)
            {
                allocation_tid = d.transport;
            }
            tracing::debug!(
                track = %up.sid,
                mid = ?d.mid,
                spatial = d.max_spatial,
                fps = d.settings.fps,
                sub_muted = d.sub_muted,
                per_encoding = up.temporal_per_encoding(),
                rates0 = ?up.temporal_rates(0),
                rates1 = ?up.temporal_rates(1),
                rates2 = ?up.temporal_rates(2),
                cap = d.subscriber_temporal_limit,
                "subscriber temporal cap applied"
            );
            let before = d.scorer.score();
            d.scorer.set_muted(d.sub_muted || d.pub_muted, now);
            if d.negotiated && d.scorer.score() != before {
                self.events.push(d.subscriber_quality_event());
            }
            (d.up, allocation_tid)
        };
        if !binding && let Some(tid) = allocation_tid {
            if self.downs.get(di).is_some_and(|d| d.negotiated && d.is_video()) {
                self.allocate_changed_tracks(tid, &[di], now, false);
            } else {
                self.allocate_transport(tid, now);
            }
        }
        self.refresh_subscription_target(di, now);
        self.update_dynacast(ui, now);
    }

    // Go DownTrack.onBindAndConnectedChange starts layer acquisition when
    // both conditions hold. Allocate once per SDP batch, in either order.
    pub(crate) fn on_downtracks_writable(&mut self, tid: TransportId, now: Instant) {
        self.on_downtracks_bound(tid, &[], now);
    }

    pub(crate) fn on_downtracks_bound(&mut self, tid: TransportId, bound: &[usize], now: Instant) {
        let Some(t) = self.transports.get(&tid) else { return };
        if !t.connected || !t.usable() {
            return;
        }
        // The answer can precede DTLS, or a new downtrack can bind on a live PC.
        if bound.is_empty() {
            for (_, d) in self.downs.iter_mut() {
                if d.transport == Some(tid) && d.negotiated && !d.codec_failed {
                    d.advance_stream_start(now);
                }
            }
        } else {
            for &di in bound {
                if let Some(d) = self.downs.get_mut(di) {
                    d.advance_stream_start(now);
                }
            }
        }
        if t.spec.fire_track_by_rtp {
            for (_, d) in self.downs.iter_mut() {
                if d.transport == Some(tid)
                    && d.negotiated
                    && !d.codec_failed
                    && d.startup_left.is_none()
                {
                    d.startup_left = Some(if d.is_video() { 50 } else { 250 });
                    d.startup_next = Some(now + Duration::from_millis(100));
                }
            }
        }
        if !t.allocates_subscriptions() {
            return;
        }
        let video = |d: &DownTrack| d.allocator_transport() == Some(tid);
        if bound.is_empty() {
            // ICE connected after SDP. All negotiated tracks become writable.
            if self.downs.iter().any(|(_, d)| video(d)) {
                self.allocate_transport(tid, now);
            }
            return;
        }
        // StreamAllocator.AddTrack posts allocateTrack for new videos only.
        // An audio-only reoffer must not redistribute existing video grants.
        let added: Vec<_> = bound.iter().copied()
            .filter(|&di| self.downs.get(di).is_some_and(video))
            .collect();
        if !added.is_empty() {
            self.allocate_changed_tracks(tid, &added, now, true);
        } else if self.downs.iter().any(|(_, d)| video(d)) {
            self.update_transport_allocation(tid, now, AllocationPass::Retain);
        }
    }

    // Like Go's DownTrack allocation callbacks, request the granted layer
    // immediately. Waiting for RTP can stall a paused subscription.
    fn refresh_subscription_target(&mut self, di: usize, now: Instant) {
        let Self {
            ups,
            downs,
            transports,
            io,
            dirty,
            cfg,
            ..
        } = self;
        let Some(d) = downs.get_mut(di) else { return };
        let Some(up) = ups.get_mut(d.up) else { return };
        let changed = d.refresh_up_target(up.available(now), up.configured_layers(), up);
        if changed && d.target < 0 {
            d.pause_reports(transports);
        }
        if changed
            && let (Some(tid), Some(mid)) = (d.transport, d.mid)
            && let Some(t) = transports.get_mut(&tid)
        {
            d.sync_selector_state(t, mid);
        }
        if downtrack_writable(d, transports)
            && d.wants_keyframe()
            && (changed || d.next_pli_at.is_none_or(|t| t <= now))
        {
            d.arm_layer_lock(now);
            let target = d.target;
            request_pli(
                transports,
                up,
                target,
                &cfg.rtc.pli_throttle,
                io,
                dirty,
                now,
            );
        }
    }

    /// Go's OnVideoSizeChanged reapplies subscriptions even when the
    /// publisher keeps its original TrackInfo. Do this before admitting the
    /// keyframe carrying the new dimensions.
    pub(crate) fn observe_video_sizes(
        up: &mut UpTrack,
        downs: &mut crate::slab::Slab<DownTrack>,
        events: &mut Vec<MediaEvent>,
        spatial: i32,
        multiple: bool,
        sizes: &[(u32, u32)],
        one_shot: bool,
        now: Instant,
    ) -> LayerChanges {
        let Some(sizes) = up.media_sizes.observe(&up.mime, spatial, multiple, sizes) else {
            return LayerChanges::default();
        };
        if one_shot || up.is_screenshare() {
            events.push(MediaEvent::TrackVideoSizeChanged {
                participant: up.publisher.clone(),
                transport: up.transport,
                track_sid: up.sid.clone(),
                mime_type: up.mime.clone(),
                sizes,
            });
        }
        Self::refresh_publication_limits(up, downs, now)
    }

    pub(crate) fn refresh_publication_limits(
        up: &UpTrack,
        downs: &mut crate::slab::Slab<DownTrack>,
        now: Instant,
    ) -> LayerChanges {
        LayerChanges {
            refresh_siblings: true,
            ..Self::refresh_subscriber_limits(up, downs, now)
        }
    }

    pub(crate) fn refresh_subscriber_limits(
        up: &UpTrack,
        downs: &mut crate::slab::Slab<DownTrack>,
        now: Instant,
    ) -> LayerChanges {
        let mut changes = LayerChanges::default();
        for &di in &up.subscribers {
            if let Some(d) = downs.get_mut(di) {
                let previous = (d.sub_muted, d.max_spatial, d.subscriber_temporal_limit);
                // Go UpdateVideoLayer reads the newest settings even during debounce.
                if d.is_video() && d.apply_pending_settings() {
                    changes.refreshed.push(di);
                }
                d.apply_settings_layers(up);
                d.subscriber_temporal_limit(up);
                if previous.0 != d.sub_muted {
                    if !d.sub_muted {
                        d.advance_stream_start(now);
                    }
                    d.scorer.set_muted(d.sub_muted || d.pub_muted, now);
                }
                if previous != (d.sub_muted, d.max_spatial, d.subscriber_temporal_limit) {
                    changes.changed = true;
                    if d.negotiated
                        && let Some(tid) = d.transport
                    {
                        changes.affected.insert((tid, di));
                    }
                }
            }
        }
        changes
    }

    /// Publisher layers changed (bind / spec update): re-derive subscriber max layers.
    pub(crate) fn refresh_down_layers(&mut self, ui: usize, now: Instant) {
        let Self { ups, downs, .. } = self;
        let Some(up) = ups.get(ui) else { return };
        // A publication refresh with no subscribers is not an OFF request.
        // The codec's initial timer handles absence of demand.
        let refresh = !up.subscribers.is_empty();
        Self::refresh_subscriber_limits(up, downs, now).apply(self, ui, now, refresh);
    }

    // ------------------------------------------------------------------
    // forwarding
    // ------------------------------------------------------------------

    pub(crate) fn on_media_data(&mut self, tid: TransportId, data: MediaData, now: Instant) {
        let forwarding_dequeued_at = Instant::now();
        let Some(&ui) = self.up_by_mid.get(&(tid, data.mid)) else {
            // Media for unbound mids is dropped.
            return;
        };
        if matches!(
            data.params.spec().codec,
            str0m::format::Codec::Av1 | str0m::format::Codec::Vp9 | str0m::format::Codec::Vp8
        ) && self.ups.get(ui).is_some_and(|up| {
            up.mime
                .eq_ignore_ascii_case(codecs::mime_of(data.params.spec().codec))
                && ((up.uses_av1_original_packets(data.rid)
                    && (up.av1_packets.is_active()
                        || up.dd_source.uses_vp9_payload()
                        || (data.params.spec().codec == str0m::format::Codec::Av1
                            && up.dd_source.engaged())))
                    || up
                        .one_dd_layer(&up.mime, data.rid)
                        .is_some_and(|layer| up.one_dd.engaged(layer)))
        }) {
            // Original packets already ran the authenticated DD consumer. A
            // later depayloaded picture cannot duplicate media or telemetry.
            return;
        }
        let packet_cost_owned = if matches!(
            data.params.spec().codec,
            str0m::format::Codec::Vp8 | str0m::format::Codec::H264 | str0m::format::Codec::H265
        ) {
            self.ups.get(ui).is_some_and(|up| {
                up.one_dd.frame_packet_cost_owned(up.tracker_spatial(data.rid) as usize)
            })
        } else {
            data.logical_rtp_bytes().is_some()
                && !self.dependency_descriptor_negotiated(tid, data.mid)
                && (data.rid.is_some()
                    || matches!(data.codec_extra, str0m::format::CodecExtra::Vp9(extra) if extra.tid.is_none()))
                && self.ups.get(ui).is_some_and(|up| {
                    (up.ordinary_vp9_bitrate_layer(data.rid).is_some()
                        || (data.rid.is_none() && up.vp9_spatial_packets()))
                        && !up.dd_source.engaged()
                        && !up
                            .one_dd_layer(&up.mime, data.rid)
                            .is_some_and(|layer| up.one_dd.engaged(layer))
                })
        };
        if !self.codec_receiver_started(ui, codecs::mime_of(data.params.spec().codec), now)
            || self.codec_receiver_unavailable(ui)
        {
            return;
        }
        self.select_codec_receivers(ui, now);
        let mut forwarding_admissions =
            crate::forward_timing::ForwardingAdmissions::new(data.forwarding_packets());
        let mut limits = LayerChanges::default();
        let layer_changed = {
            let Self {
                ups,
                downs,
                transports,
                events,
                dirty,
                io,
                cfg,
                ..
            } = self;
            let Some(up) = ups.get_mut(ui) else { return };
            let is_video = up.kind == TrackKind::Video;
            // Go's receiver observes each packet's tracker before forwarding it,
            // so a layer's first packets make it available for this very frame.
            if up.packet_tracking_eligible()
                && let Some(count) = transports.get_mut(&tid).and_then(|t| {
                    t.rtc
                        .direct_api()
                        .stream_rx_by_mid(data.mid, data.rid)
                        .map(|stream| (*stream.ssrc(), stream.media_packets_received()))
                })
            {
                let spatial = up.tracker_spatial(data.rid);
                up.observe_stream_count(spatial, count, now);
            }
            let spatial = if is_video {
                up.spatial_for_rid(data.rid)
            } else {
                0
            };
            // Bind the observed RTP SSRC to its layer (first-SSRC-wins) so the
            // RoomService TrackInfo projection carries it like upstream Go.
            let mut source_window = None;
            let observed_ssrc = if is_video {
                transports.get_mut(&tid).and_then(|t| {
                    t.rtc
                        .direct_api()
                        .stream_rx_by_mid(data.mid, data.rid)
                        .map(|s| {
                            source_window = Some(s.video_source_window(
                                cfg.rtc.packet_buffer_size_video, up.source_bitrate(data.rid),
                                **data.seq_range.end(),
                            ));
                            (*s.ssrc(), s.rtx().map(|r| *r).unwrap_or(0))
                        })
                })
            } else {
                None
            };
            let mut audio_window = None;
            let clock_ssrc = observed_ssrc.map(|(ssrc, _)| ssrc).or_else(|| {
                transports.get_mut(&tid)?.rtc.direct_api().stream_rx_by_mid(data.mid, data.rid)
                    .map(|rx| {
                        if !is_video {
                            audio_window = Some(rx.audio_source_window(
                                cfg.rtc.packet_buffer_size_audio, **data.seq_range.end(),
                            ));
                        }
                        *rx.ssrc()
                    })
            });
            let h26x = matches!(
                data.params.spec().codec,
                str0m::format::Codec::H264 | str0m::format::Codec::H265
            );
            // H.26x can run without individual packet events. Bind each
            // sender report to the primary SSRC of the assembled frame.
            if h26x
                && data.rid.is_some()
                && let Some((ssrc, _)) = observed_ssrc
            {
                up.one_dd.observe_frame_source(
                    up.tracker_spatial(data.rid) as usize,
                    ssrc,
                    data.last_sender_info,
                );
            }
            let ssrc_changed = match observed_ssrc {
                Some((ssrc, repair)) => up.observe_layer_ssrc(spatial, ssrc, repair),
                None => false,
            };
            let first_start = !up.started;
            if first_start {
                up.started = true;
                if data.params.spec().codec == str0m::format::Codec::Vp9
                    && let Some(flags) = data
                        .ext_vals
                        .user_values
                        .get::<str0m::rtp::FrameUserExtensions>()
                        .and_then(|packets| {
                            packets
                                .0
                                .iter()
                                .find_map(|packet| packet.get::<str0m::media::Vp9PacketInfo>())
                        })
                {
                    tracing::debug!(track=%up.sid,source_flexible=flags.flexible,source_picture_bits=flags.picture_bits,source_picture_id=flags.picture_id,"VP9 original reference profile");
                }
                let mime = codecs::mime_of(data.params.spec().codec);
                if !up.has_bound_audio_codec() && !mime.is_empty() {
                    up.set_mime(mime, now);
                }
            }
            if first_start || ssrc_changed {
                events.push(MediaEvent::TrackMediaStarted {
                    participant: up.publisher.clone(),
                    transport: tid,
                    track_sid: up.sid.clone(),
                    mime_type: up.mime.clone(),
                    layers: up.layers.clone(),
                });
            }
            let svc = if is_video && data.rid.is_none() && !up.spec.encrypted {
                crate::svc::Vp9Layers::parse_with_dependencies(
                    data.codec_extra,
                    data.data.len(),
                    data.ext_vals
                        .user_values
                        .get::<str0m::media::Vp9FrameDependencies>()
                        .copied(),
                )
            } else {
                None
            };
            if is_video
                && matches!(data.codec_extra, str0m::format::CodecExtra::Vp9(extra) if extra.tid.is_some())
                && svc.is_none()
                && data.rid.is_none()
                && !up.spec.encrypted
            {
                request_pli(transports, up, 0, &cfg.rtc.pli_throttle, io, dirty, now);
                return;
            }
            let clear_av1 = data.params.spec().codec == str0m::format::Codec::Av1
                && !up.spec.encrypted
                && data.rid.is_none();
            let requires_av1_dd = clear_av1 && (up.svc || up.layers.len() > 1);
            let has_av1_dd = clear_av1
                && data
                    .ext_vals
                    .user_values
                    .get::<str0m::rtp::FrameUserExtensions>()
                    .is_some_and(|values| {
                        values
                            .0
                            .iter()
                            .any(|packet| packet.get::<crate::av1::RawDescriptor>().is_some())
                    });
            let av1 = if has_av1_dd {
                up.av1
                    .picture(&data.data, &data.ext_vals, data.is_keyframe())
            } else {
                None
            };
            if let Some(picture) = &av1 {
                forwarding_admissions.apply_av1_layers(picture.packet_layers());
            }
            if (has_av1_dd && av1.is_none()) || (requires_av1_dd && !has_av1_dd) {
                request_pli(transports, up, 0, &cfg.rtc.pli_throttle, io, dirty, now);
                return;
            }
            let mut layer_changed = false;
            // Every receiver needs measured sizes for dimension-based selection,
            // even when layer heights are declared but TrackInfo.height is zero.
            // Only one-shot publications write them back to TrackInfo.
            if is_video && !up.spec.encrypted {
                let codec = data.params.spec().codec;
                let observation = if let Some(picture) = &av1 {
                    picture.attached_resolutions().map(|s| s.to_vec())
                } else if codec == str0m::format::Codec::Vp8 {
                    crate::video_dimensions::vp8(data.is_keyframe(), &data.data)
                        .map(|size| vec![size])
                } else if codec == str0m::format::Codec::Vp9 {
                    crate::video_dimensions::vp9(data.is_keyframe(), data.codec_extra)
                } else if h26x {
                    crate::video_dimensions::h26x(&data.data, codec == str0m::format::Codec::H265)
                        .map(|size| vec![size])
                } else {
                    None
                };
                if let Some(sizes) = observation {
                    let one_shot = transports.get(&tid).is_some_and(|t| t.spec.one_shot);
                    let multiple =
                        crate::video_dimensions::multiple_spatial_layers(&up.spec.codecs, &up.mime);
                    limits = Self::observe_video_sizes(
                        up, downs, events, spatial, multiple, &sizes, one_shot, now,
                    );
                }
            }
            if let Some(picture) = &av1 {
                up.on_av1_frame(picture, data.time, now);
            } else if let Some(svc) = svc {
                up.on_svc_frame(svc, data.is_keyframe(), data.time, now);
            } else if packet_cost_owned {
                up.observe_frame(spatial, data.rid, now);
            } else {
                up.on_frame(
                    spatial,
                    data.rid,
                    frame_temporal(&data),
                    data.logical_rtp_bytes().unwrap_or(data.data.len()),
                    now,
                );
            }
            if !is_video {
                // Go timestamps RFC 6464 observations at ingress. Waiting in
                // the depacketizer must not renew stale speech.
                up.on_audio_level(data.ext_vals.audio_level, data.time, data.network_time);
                if self.up_by_sid.get(&up.sid) == Some(&ui) {
                    up.emit_microphone_change(events, now);
                }
            }
            // Go's Simulcast.Select and DownTrack both consume ExtPacket.IsKeyFrame.
            // For H.26x the parameter sets acquire the layer. A bare IDR/IRAP
            // may follow on a locked layer, but cannot switch the decoder.
            let keyframe = is_video && if h26x {
                h26x_recovery_key(&data.ext_vals)
            } else {
                av1.as_ref().map_or_else(|| data.is_keyframe(), |picture| picture.keyframe)
            };
            // H.26x packet events already checked for parameter sets. An
            // assembled IDR alone must not cancel pending seed requests.
            if is_video && !(h26x && packet_cost_owned) {
                up.observe_seed_frame(data.rid, keyframe, now);
            }
            if up.muted || up.subscribers.is_empty() {
                limits.apply(self, ui, now, false);
                return;
            }
            let available = up.available(now);
            let configured_layers = up.configured_layers();
            // Go v1.13.10 does not request an upstream keyframe for a sequence gap:
            // loss is repaired by NACK and subscriber PLI/FIR forwarding, plus the
            // down track layer-lock requester (downtrack.go:978, :2079).
            let mut want_pli = [false; 3];
            let values = &data.ext_vals.user_values;
            let vp8_input = values.get::<str0m::media::Vp8Forwarding>().map(|hint| {
                crate::downtrack::Vp8FrameInput {
                    hint: *hint,
                    bounds: values.get::<str0m::media::Vp8Fragments>()
                        .and_then(str0m::media::Vp8Fragments::forwarding_bounds),
                    wire: values.get::<str0m::media::Vp8WirePicture>().copied(),
                }
            });
            let vp9_keys = values.get::<str0m::media::Vp9KeyLayers>().copied().unwrap_or_default();
            let mut first_vp9 = None;
            let mut vp9_flags = [0u8; 3];
            let mut vp9_up_components = [false; 3];
            let mut vp9_picture = (0u16, 0u8);
            let mut vp9_flexible = [false; 3];
            let mut vp9_predicted = [false; 3];
            let mut vp9_references = [[0u8; 3]; 3];
            if let Some(original) = data
                .ext_vals
                .user_values
                .get::<str0m::rtp::FrameUserExtensions>()
            {
                // Component flags below merge fragments. Only the first
                // original packet can occupy a gap slot.
                first_vp9 = original.0.first()
                    .and_then(|packet| packet.get::<str0m::media::Vp9PacketInfo>());
                for packet in &original.0 {
                    if let Some(flags) = packet.get::<str0m::media::Vp9PacketInfo>() {
                        vp9_picture = (flags.picture_id, flags.picture_bits);
                        let component = usize::from(flags.spatial);
                        if component >= vp9_flags.len() {
                            continue;
                        }
                        vp9_flexible[component] = flags.flexible;
                        vp9_predicted[component] = flags.predicted;
                        vp9_references[component] = flags.reference_diffs;
                        let is_switch_point = flags.switching_up && flags.beginning;
                        vp9_flags[component] |= (u8::from(flags.marker) << 7)
                            | (u8::from(flags.predicted) << 6)
                            | (u8::from(flags.beginning) << 3)
                            | (u8::from(flags.ending) << 2);
                        vp9_up_components[component] |= is_switch_point;
                    }
                }
            }
            let mut svc_payloads: [Option<crate::svc::Vp9Payload>; 8] = Default::default();

            let base_buffer_only = svc.is_some() && up.base_buffer_only();
            for &di in &up.subscribers {
                let Some(d) = downs.get_mut(di) else { continue };
                if !downtrack_writable(d, transports) {
                    continue;
                }
                let (Some(out_tid), Some(mid)) = (d.transport, d.mid) else {
                    continue;
                };
                let target_changed = d.refresh_up_target(available, configured_layers, up);
                let before = d.current;
                let previous_temporal = d.forwarded_temporal_cap();
                let mut vp9_output = None;
                let mut vp9_gap_marker = false;
                let verdict = if let Some(picture) = &av1 {
                    let temporal_limit = d.forwarded_temporal_limit(up);
                    d.on_svc_frame(
                        if up.svc { picture.highest } else { spatial },
                        picture.temporal,
                        keyframe,
                        temporal_limit,
                    )
                } else if let Some(svc) = svc {
                    let temporal_limit = d.forwarded_temporal_limit(up);
                    let (verdict, mask, complete) = d.select_vp9_picture(
                        svc,
                        vp9_keys.0,
                        temporal_limit,
                        vp9_flags,
                        vp9_up_components,
                        first_vp9,
                    );
                    vp9_gap_marker = mask == 0 && complete;
                    vp9_output = Some((mask, complete));
                    verdict
                } else if !is_video || configured_layers[spatial.clamp(0, 2) as usize] {
                    let clock = if keyframe
                        && data.rid.is_some()
                        && (h26x || matches!(data.codec_extra, str0m::format::CodecExtra::Vp8(_)))
                    {
                        d.simulcast_switch_clock(up, spatial, data.time, data.network_time)
                    } else {
                        Ok(None)
                    };
                    match clock {
                        Err(()) => Forward::Drop,
                        Ok(offset) => {
                            let decision = if let str0m::format::CodecExtra::Vp8(frame) =
                                data.codec_extra
                            {
                                let limit = d.forwarded_temporal_limit(up);
                                let source_gap = d.vp8_source_gap(data.rid, data.pt, **data.seq_range.start());
                                d.on_vp8_frame_with_bounds(
                                    spatial,
                                    frame,
                                    data.ext_vals.user_values.get::<str0m::media::Vp8Fragments>()
                                        .map(str0m::media::Vp8Fragments::picture_bounds),
                                    vp8_input,
                                    observed_ssrc.map(|(primary, _)| primary),
                                    source_gap,
                                    limit,
                                    now,
                                )
                            } else {
                                d.on_frame(spatial, keyframe, now)
                            };
                            if let Some(offset) = offset
                                && matches!(decision, Forward::Send { .. })
                            {
                                d.commit_switch_clock(offset);
                            }
                            decision
                        }
                    }
                } else {
                    Forward::Drop
                };
                if d.current != before && d.current >= 0 {
                    layer_changed = true;
                }
                if d.take_layer_pli(now) {
                    want_pli[d.target.clamp(0, MAX_SPATIAL) as usize] = true;
                }
                if (target_changed || (d.allocation_deficient && before != d.current))
                    && let Some(t) = transports.get_mut(&out_tid)
                {
                    d.sync_selector_state(t, mid);
                }
                let mut seq = (**data.seq_range.start(), **data.seq_range.end());
                // The HEVC depacketizer verifies every intervening sequence
                // slot, including rejected layer placeholders. Do not create
                // downstream NACKs for those slots. Real gaps stay visible.
                if data.params.spec().codec == str0m::format::Codec::H265
                    && data.contiguous
                    && let Some((source, last)) = d.seq_source
                    && source == (data.rid, data.pt)
                    && last < seq.0
                {
                    seq.0 = last + 1;
                }
                let Forward::Send { resumed } = verdict else {
                    // Contiguous drops compact. After genuine loss, keep the
                    // missing slots and pad the first filtered packet so the
                    // subscriber does not NACK a deliberate drop.
                    let previous_gap = d.pending_seq_gap;
                    d.observe_source_seq(data.rid, data.pt, seq.0, seq.1, false, false);
                    if is_video
                        && d.pending_seq_gap > previous_gap
                        && let Some((input, pt)) = d.last_pt
                        && input == data.pt
                        && let Some(t) = transports.get_mut(&out_tid)
                        && t.usable()
                        && t.can_send(mid)
                        && let Some(writer) = t.rtc.writer(mid)
                    {
                        let time = d.out_time(data.time, data.network_time);
                        if writer
                            .sequence_gap(d.pending_seq_gap)
                            .write_dropped_slot_with_marker(
                                pt,
                                data.network_time,
                                time,
                                // Only the first filtered packet occupies the
                                // gap slot. A fragmented frame ends later.
                                vp9_gap_marker || (seq.0 == seq.1
                                    && matches!(data.codec_extra, str0m::format::CodecExtra::Vp8(_))),
                            )
                            .is_ok()
                        {
                            d.pending_seq_gap = 0;
                            if !dirty.contains(&out_tid) {
                                dirty.push(out_tid);
                            }
                        }
                    }
                    continue;
                };

                let av1_prepared = if let Some(picture) = &av1 {
                    // In declared ONE mode, current selects the encoding, not
                    // an internal DD spatial prefix. Retain the entire encoding.
                    let spatial = if up.svc { d.current } else { picture.highest };
                    let temporal = if up.svc {
                        d.forwarded_temporal_cap()
                    } else {
                        u8::MAX
                    };
                    if !d.av1.observe_picture(picture, spatial, temporal) {
                        // Original DD NotPresent/disabled target is an ordinary
                        // packet rejection, not decoder loss or a PLI trigger.
                        d.observe_source_seq(data.rid, data.pt, seq.0, seq.1, false, false);
                        continue;
                    }
                    match d.av1.prepare_target(picture, &data.data, spatial, temporal) {
                        Some(prepared) => Some(prepared),
                        None => {
                            d.stop_forwarding();
                            d.pause_reports(transports);
                            if let Some(t) = transports.get_mut(&out_tid) {
                                d.sync_selector_state(t, mid);
                            }
                            // Resync clears the deadline. Retry even if the first
                            // PLI is lost and no more AV1 packets arrive.
                            d.arm_layer_lock(now);
                            want_pli[d.target.clamp(0, MAX_SPATIAL) as usize] = true;
                            continue;
                        }
                    }
                } else {
                    None
                };

                let Some(t) = transports.get_mut(&out_tid) else {
                    continue;
                };
                // Go writes a forwarded packet even when its transport cannot deliver
                // it (or, unwritable, never munges it), so the subscriber sees these
                // sequence numbers as a gap either way.
                let undeliverable = |d: &mut DownTrack| {
                    if d.observe_source_seq(data.rid, data.pt, seq.0, seq.1, true, resumed) {
                        d.pending_seq_gap += seq.1 - seq.0 + 1;
                    }
                };
                if !t.usable() || !t.can_send(mid) {
                    undeliverable(d);
                    continue;
                }
                let Some(writer) = t.rtc.writer(mid) else {
                    undeliverable(d);
                    continue;
                };
                let pt = match d.last_pt {
                    Some((inp, outp)) if inp == data.pt => outp,
                    // The matched PT must also be negotiated on this m-line (str0m's
                    // match is session-wide).
                    _ => match writer
                        .match_params(data.params)
                        .filter(|p| writer.payload_params().any(|pp| pp.pt() == *p))
                    {
                        Some(p) => {
                            d.last_pt = Some((data.pt, p));
                            p
                        }
                        None => {
                            // Potential backup codecs are a source-level
                            // receiver promise. Await their actual publication
                            // rather than fail a negotiated compatible backup.
                            if up.spec.codecs.iter().any(|codec| {
                                writer.payload_params().any(|param| {
                                    codecs::mime_of(param.spec().codec)
                                        .eq_ignore_ascii_case(&codec.mime_type)
                                })
                            }) {
                                continue;
                            }
                            if !d.codec_failed {
                                d.codec_failed = true;
                                events.push(MediaEvent::SubscriptionFailed {
                                    subscriber: d.spec.subscriber.clone(),
                                    track_sid: d.spec.track_sid.clone(),
                                    error: SubscriptionError::CodecUnsupported,
                                });
                            }
                            continue;
                        }
                    },
                };
                // WrappedReceiver sends recovered blocks only to the primary
                // Opus leg. A RED subscriber receives the original carrier
                // with the same blocks and the original sequence gap.
                let red_pt = if !is_video && !d.encrypted {
                    writer
                        .payload_params()
                        .find(|p| p.pt() == pt)
                        .and_then(|p| p.red())
                        .filter(|red| {
                            t.remote_red_pts
                                .get(&mid)
                                .is_some_and(|pts| pts.contains(&**red))
                        })
                } else {
                    None
                };
                let recovered = !is_video
                    && data
                        .ext_vals
                        .user_values
                        .get::<str0m::media::RedRecovered>()
                        .is_some();
                if red_pt.is_some() {
                    if recovered {
                        continue;
                    }
                } else if !is_video
                    && !d.encrypted
                    && data
                        .ext_vals
                        .user_values
                        .get::<str0m::media::RedPrimaryRejected>()
                        .is_some()
                {
                    continue;
                }
                d.observe_source_seq(data.rid, data.pt, seq.0, seq.1, true, resumed);
                let red_wire = red_pt.and_then(|red| {
                    up.red_chain(data.time.numer() as u32, seq.0 as u16, seq.1 as u16)
                        .map(|chain| (red, chain.clone()))
                });
                let gap = std::mem::take(&mut d.pending_seq_gap);
                let writer = if red_wire.is_none() {
                    writer.source_sequence(seq.0 as u16).sequence_gap(gap)
                } else {
                    writer
                };
                // Translate before out_time consumes the source-switch flag.
                let vp8 = vp8_input.map(|input| {
                    d.vp8_frame_forwarding_wire(input.hint, input.bounds, input.wire)
                });
                // Same-layer and multi-spatial single-stream video already
                // use the reference RTP clock (Go getRefLayerRTPTimestamp).
                if resumed && is_video && (data.rid.is_none() || up.svc) {
                    d.resume_packet_clock(
                        data.time,
                        (!up.one_dd_incomplete_sr()).then_some(data.time.numer() as u32),
                        data.network_time,
                    );
                }
                let rtp_time = d.out_time(data.time, data.network_time);
                let mut w = writer;
                if h26x {
                    w = w.user_extension_value(str0m::media::H26xForwarding);
                    if let Some(parts) = data.ext_vals.user_values.get::<str0m::media::H26xFragments>() {
                        w = w.user_extension_value(parts.clone());
                    }
                }
                // Go clears the NACK throttle only after forwarding a key
                // packet. An independent refresh can be absent from this downtrack.
                let forwarded_key = vp9_output.map_or(keyframe, |(mask, _)| mask & vp9_keys.0 != 0);
                if forwarded_key {
                    if vp9_output.is_some() {
                        w = w.user_extension_value(vp9_keys);
                    }
                    w = w.user_extension_value(str0m::FecKeyFrame);
                }
                if d.spec.strip_packet_trailer {
                    w = w.user_extension_value(crate::packet_trailer::filter(data.params.spec().codec));
                }
                if let Some(window) = &source_window {
                    w = w.user_extension_value(window.clone());
                } else if let Some(window) = &audio_window {
                    w = w.user_extension_value(window.clone());
                }
                if is_video && !up.svc {
                    w = w.rtx_source_spatial(spatial.max(0) as u8);
                }
                if let Some(hint) = vp8 {
                    w = w.user_extension_value(hint);
                    if let Some(parts) = data.ext_vals.user_values.get::<str0m::media::Vp8Fragments>() {
                        w = w.user_extension_value(parts.clone());
                    }
                }
                if is_video
                    && let Some((min, max)) = t.spec.effective_playout_delay(cfg.playout_delay)
                {
                    w = w.playout_delay(
                        MediaTime::from_millis(min as u64),
                        MediaTime::from_millis(max as u64),
                    );
                }
                w = w.forward_capture_time(&data.ext_vals);
                if let Some(prepared) = &av1_prepared {
                    w = w.user_extension_value(prepared.descriptor.clone());
                }
                let payload = if let (Some(svc), Some((mask, complete))) = (svc, vp9_output) {
                    let slot = &mut svc_payloads[usize::from(mask)];
                    if slot.is_none() {
                        *slot = svc.selected_payload(&data.data, mask);
                    }
                    let Some(payload) = slot.as_ref() else { continue };
                    if let Some(parts) = data.ext_vals.user_values.get::<str0m::media::Vp9Fragments>() {
                        w = w.user_extension_value(parts.clone());
                    }
                    if let Some(captures) = data.ext_vals.user_values.get::<str0m::media::Vp9CaptureTimes>() {
                        w = w.user_extension_value(*captures);
                    }
                    let dependencies = data
                        .ext_vals
                        .user_values
                        .get::<str0m::media::Vp9FrameDependencies>()
                        .map(|d| d.0)
                        .unwrap_or([Some(false), Some(true), Some(true)]);
                    if base_buffer_only {
                        w = w.rtx_base_only();
                    }
                    w = w.user_extension_value(str0m::media::Vp9Forwarding {
                        source_picture_id: vp9_picture.0,
                        picture_bits: vp9_picture.1,
                        flexible: vp9_flexible,
                        predicted: vp9_predicted,
                        reference_diffs: vp9_references,
                        ends: payload.ends,
                        temporal: svc.temporal,
                        switching_up: vp9_up_components,
                        dependent: dependencies.map(|d| d.unwrap_or(false)),
                        target_spatial: mask.ilog2() as u8,
                        complete,
                        keyframe: forwarded_key,
                    });
                    payload.data.clone()
                } else if let Some(prepared) = &av1_prepared {
                    prepared.payload.clone()
                } else {
                    data.data.clone()
                };
                let written = match red_wire {
                    // The frame writer would re-synthesize a chain from its own redundancy
                    // budget, so the published bytes leave through the stream's direct RTP
                    // write instead. It shares the stream's sequence counter with the writer
                    // (and with the gap fill above), keeps the u32 media time, and the vendor
                    // still applies its own rules for that payload type (mid/rid attachment,
                    // TWCC numbering, the RED nackable clear) in its send path.
                    Some((red_pt, chain)) => {
                        drop(w);
                        let mut direct = t.rtc.direct_api();
                        let Some(stream) = direct.stream_tx_by_mid(mid, None) else {
                            continue;
                        };
                        stream.prepare_source_sequence(Some(seq.0 as u16), gap);
                        let seq_no = stream.next_seq_no();
                        let mut ext_vals = str0m::rtp::ExtensionValues::default();
                        ext_vals.abs_capture_time = data.ext_vals.abs_capture_time;
                        ext_vals.abs_capture_ntp = data.ext_vals.abs_capture_ntp;
                        stream.write_rtp(
                            str0m::rtp::RtpWrite::new(
                                red_pt,
                                seq_no,
                                rtp_time.numer() as u32,
                                data.network_time,
                                chain,
                            )
                            .ext_vals(ext_vals)
                            .nackable(true),
                        );
                        true
                    }
                    None => match w.write(pt, data.network_time, rtp_time, payload) {
                        Ok(()) => true,
                        Err(e) => {
                            tracing::debug!(transport = %out_tid, error = %e, "media write failed");
                            false
                        }
                    },
                };
                if written {
                    if data.params.spec().codec == str0m::format::Codec::H265
                        || (!up.svc && svc.is_none() && av1.is_none()
                            && matches!(data.params.spec().codec,
                                str0m::format::Codec::Vp9 | str0m::format::Codec::Av1))
                    {
                        d.commit_unfiltered_temporal(d.forwarded_temporal_limit(up));
                    }
                    if is_video && (before != d.current
                        || previous_temporal != d.forwarded_temporal_cap())
                    {
                        d.on_forwarded_switch(now, &mut want_pli);
                    }
                    d.first_payload(now, events);
                    d.media_sent(data.pt, pt);
                    if let Some(ssrc) = clock_ssrc
                        && let Some(stream) = t.rtc.direct_api().stream_tx_by_mid(mid, None)
                    {
                        stream.set_publisher_clock(ssrc, data.time, rtp_time, up.publisher_report(ssrc));
                    }
                    // The send-side encoder reads the frame flag off the packet, which Go gets from
                    // the forwarding layer (`pkg/sfu/downtrack.go:1140`); str0m assigns the sequence
                    // numbers inside its send stream, so the identity travels by RTP timestamp.
                    let sent_layer = vp9_output.map_or(d.current, |(mask, _)| mask.ilog2() as i32);
                    t.note_fec_layer(mid, sent_layer);
                    let reference = if svc.is_some() {
                        vp9_output.map(|(mask, _)| mask.trailing_zeros() as i32)
                    } else if up.svc {
                        av1.as_ref()
                            .zip(av1_prepared.as_ref())
                            .and_then(|(picture, prepared)| {
                                picture
                                    .packet_frames()
                                    .iter()
                                    .zip(picture.packet_layers())
                                    .find_map(|(frame, layer)| {
                                        frame
                                            .filter(|frame| prepared.input_frames.contains(frame))
                                            .and_then(|_| {
                                                layer.map(|(spatial, _)| i32::from(spatial))
                                            })
                                    })
                            })
                    } else {
                        Some(spatial)
                    };
                    if let Some(reference) = reference {
                        d.observe_reference_layer(reference);
                    }
                    if forwarded_key
                        && let Some(stream) = t.rtc.direct_api().stream_tx_by_mid(mid, None)
                        && stream.nack_throttled()
                    {
                        tracing::debug!(transport = %out_tid, %mid, "keyframe forwarded: NACK throttle cleared");
                        stream.set_nack_throttled(false);
                    }
                    let retained_spatial = if let Some(picture) = &av1 {
                        if up.svc { d.current } else { picture.highest }
                    } else if svc.is_some() {
                        d.current
                    } else {
                        spatial
                    };
                    let retained_temporal = if av1.is_some() || svc.is_some() {
                        d.forwarded_temporal_cap()
                    } else {
                        u8::MAX
                    };
                    if let (Some(picture), Some(prepared)) = (&av1, &av1_prepared) {
                        forwarding_admissions
                            .accepted_av1(picture.packet_frames(), &prepared.input_frames);
                    } else if let Some((mask, _)) = vp9_output {
                        forwarding_admissions.accepted_vp9_mask(mask, spatial);
                    } else {
                        forwarding_admissions.accepted(
                            retained_spatial,
                            retained_temporal,
                            spatial,
                        );
                    }
                    if let Some(prepared) = &av1_prepared {
                        d.av1.commit(prepared);
                    }
                }
                if !dirty.contains(&out_tid) {
                    dirty.push(out_tid);
                }
                if resumed && is_video {
                    d.notify_stream_state(StreamState::Active, events);
                }
            }
            request_layer_plis(transports, up, want_pli, &cfg.rtc.pli_throttle, io, dirty, now);
            layer_changed
        };
        // Count each original packet once after the broadcast has at least
        // one actual packetizer admission, matching Go's successful Enqueue.
        // Each arrival remains distinct; frame assembly latency is included.
        self.record_forwarding_cohort(
            &forwarding_admissions,
            Instant::now(),
            forwarding_dequeued_at,
        );
        limits.apply(self, ui, now, layer_changed);
    }

    /// Subscriber PLI/FIR → one throttled PLI upstream on the current (or target) layer.
    pub(crate) fn on_keyframe_request(&mut self, tid: TransportId, mid: Mid, now: Instant) {
        let Some(&di) = self.down_by_mid.get(&(tid, mid)) else {
            return;
        };
        let Self {
            ups,
            downs,
            transports,
            io,
            dirty,
            cfg,
            ..
        } = self;
        let Some(d) = downs.get_mut(di) else { return };
        if !d.is_video() {
            return;
        }
        // Go handleRTCP uses CheckSync's requested spatial layer even before
        // the switch locks. Match the layer-lock requester, not the old RID.
        let layer = d.target;
        if layer < 0 {
            return;
        }
        d.debug_last_pli_unix_ns = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
            .min(i64::MAX as u128) as i64;
        let Some(up) = ups.get_mut(d.up) else { return };
        request_pli(transports, up, layer, &cfg.rtc.pli_throttle, io, dirty, now);
        // Fixed Go FlagStopRTXOnPLI: a forwarded subscriber PLI stops answering
        // NACKs on this down track until the next keyframe is forwarded.
        if let Some(t) = transports.get_mut(&tid)
            && let Some(stream) = t.rtc.direct_api().stream_tx_by_mid(mid, None)
        {
            tracing::debug!(transport = %tid, %mid, layer, "subscriber PLI: NACK throttled");
            stream.set_nack_throttled(true);
        }
    }

    // ------------------------------------------------------------------
    // timers
    // ------------------------------------------------------------------

    pub(crate) fn down_timers(&mut self, now: Instant) {
        // Go BufferBase.seedKeyFrame runs even without a writable downtrack.
        // All requests share the same receiver-side PLI throttle.
        for (_, up) in self.ups.iter_mut() {
            if up.seed_deadline().is_none_or(|at| at > now) {
                continue;
            }
            for layer in 0..=MAX_SPATIAL {
                if up.seed_due(layer as usize, now) {
                    send_buffer_pli(
                        &mut self.transports,
                        up,
                        layer,
                        &self.cfg.rtc.pli_throttle,
                        &mut self.io,
                        &mut self.dirty,
                        now,
                    );
                }
            }
        }
        let mut applied = Vec::new();
        let mut retries = Vec::new();
        let mut closing = Vec::new();
        let mut silence = Vec::new();
        let mut startup = Vec::new();
        for (i, d) in self.downs.iter_mut() {
            if d.close_deadline.is_some_and(|deadline| now >= deadline) {
                closing.push(i);
                continue;
            }
            if d.poll_settings(now) {
                applied.push(i);
            } else if d.layer_lock_deadline().is_some_and(|t| t <= now) {
                retries.push(i);
            }
            if d.startup_next.is_some_and(|t| t <= now) {
                startup.push(i);
            }
            if d.silence_next.is_some_and(|t| t <= now) {
                silence.push(i);
            }
        }
        for di in closing {
            self.remove_down(di, now);
        }
        for di in applied {
            self.on_settings_applied(di, now);
        }
        // Applying settings may have reallocated other tracks and already
        // requested a keyframe. Recheck before servicing each expired timer.
        for di in retries {
            let Some(d) = self.downs.get_mut(di) else {
                continue;
            };
            if d.layer_lock_deadline().is_some_and(|t| t <= now) {
                if d.wants_keyframe() {
                    d.next_pli_at = None;
                    self.refresh_subscription_target(di, now);
                } else {
                    // A locked DD track needs only a sync check, never a PLI.
                    d.arm_layer_lock(now);
                }
            }
        }
        for di in silence {
            // Go writeBlankFrameRTP uses a ticker, unlike the startup loop.
            // Keep its phase across late polls and skip missed ticks.
            let Some(d) = self.downs.get(di) else { continue };
            let Some(due) = d.silence_next.filter(|at| *at <= now) else { continue };
            let interval = if d.is_video() {
                Duration::from_millis(33)
            } else {
                SILENCE_INTERVAL
            };
            let late = now.duration_since(due).as_nanos() % interval.as_nanos();
            let next = now + (interval - Duration::from_nanos(late as u64));
            self.inject_synthetic(di, now, Some(next));
            if let Some(d) = self.downs.get_mut(di)
                && let Some(deadline) = d.close_deadline
                && d.silence_next.is_none()
            {
                // Wait one final tick for the queued packet to drain.
                d.close_deadline = Some(deadline.min(next));
            }
        }
        for di in startup {
            self.inject_synthetic(di, now, None);
        }
    }

    /// Go sendPaddingOnMute starts Pion tracks even if the publisher has
    /// never sent media. Regular mute flushes use the last forwarded PT.
    fn inject_synthetic(&mut self, di: usize, now: Instant, next_flush: Option<Instant>) {
        let startup = next_flush.is_none();
        use str0m::format::Codec;
        let Some(d) = self.downs.get_mut(di) else {
            return;
        };
        let interval = if d.is_video() {
            Duration::from_millis(if startup { 100 } else { 33 })
        } else {
            SILENCE_INTERVAL
        };
        if startup {
            d.startup_next = None;
            // Go's startup loops count attempts. A temporary unbind skips
            // this packet without cancelling or restarting the five seconds.
            if d.close_deadline.is_some() || d.codec_failed {
                return;
            }
            let Some(left) = &mut d.startup_left else {
                return;
            };
            *left = left.saturating_sub(1);
            d.startup_next = (*left > 0).then(|| now + interval);
            if !downtrack_writable(d, &self.transports) {
                return;
            }
        } else {
            d.silence_next = None;
            if d.silence_left == 0 || d.sender_pt.is_none() {
                return;
            }
        }
        let (Some(tid), Some(mid)) = (d.transport, d.mid) else {
            return;
        };
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        if !t.usable() || !t.can_send(mid) {
            return;
        }
        let Some(params) = t.rtc.writer(mid).and_then(|w| {
            w.payload_params()
                .find(|p| {
                    if let Some(pt) = d.sender_pt {
                        return p.pt() == pt;
                    }
                    let Some(up) = self.ups.get(d.up) else { return false };
                    codecs::mime_of(p.spec().codec).eq_ignore_ascii_case(&up.mime)
                        || (p.spec().codec == Codec::Opus
                            && up.mime.eq_ignore_ascii_case("audio/red"))
                })
                .copied()
        }) else {
            return;
        };
        let pt = params.pt();
        let mut payload = Vec::new();
        let mut wire_pt = pt;
        match params.spec().codec {
            _ if d.is_video() && startup => {}
            Codec::Vp8 | Codec::H264 => {}
            Codec::PCMU => payload.resize(160, 0xff),
            Codec::PCMA => payload.resize(160, 0xd5),
            Codec::Opus => {
                if !d.red_disabled
                    && let Some(red) = params.red()
                    && t.remote_red_pts
                        .get(&mid)
                        .is_some_and(|pts| pts.contains(&*red))
                {
                    // Primary-only RFC 2198. The normal RED writer would repeat pre-mute speech.
                    wire_pt = red;
                    payload.push(*pt);
                }
                payload.extend_from_slice(&codecs::OPUS_SILENCE_FRAME);
            }
            _ => return,
        }
        let mut direct = t.rtc.direct_api();
        let Some(stream) = direct.stream_tx_by_mid(mid, None) else {
            return;
        };
        let trailer = &self.cfg.sif_trailer;
        let encrypted = d.encrypted;
        let append_trailer = |bytes: &mut Vec<u8>| {
            if encrypted && !bytes.is_empty() && bytes.len() + trailer.len() <= 1000 {
                bytes.extend_from_slice(trailer);
            }
        };
        if d.is_video() && !startup {
            let mut blank = |new_picture| match params.spec().codec {
                Codec::Vp8 => d.vp8_blank_frame(new_picture),
                Codec::H264 => crate::blank::H264_STAP_A.to_vec(),
                _ => unreachable!("only VP8 and H264 send blank video frames"),
            };
            // Go GetSnTsForBlankFrames closes an interrupted picture at its
            // original timestamp before starting the six independent keyframes.
            if let Some(time) = stream.unfinished_frame_timestamp() {
                let mut end = blank(false);
                append_trailer(&mut end);
                let seq = stream.next_seq_no();
                stream.write_rtp(
                    str0m::rtp::RtpWrite::new(pt, seq, time, now, end)
                        .decoder_flush()
                        .marker(true)
                        .nackable(false),
                );
            }
            payload = blank(true);
        }
        append_trailer(&mut payload);
        // Go GetSnTsForBlankFrames closes an unmarked audio packet too.
        // This extra packet shares the old timestamp and does not consume
        // one of the timed silence frames.
        if !startup && !d.is_video()
            && let Some(time) = stream.unfinished_frame_timestamp()
        {
            let seq = stream.next_seq_no();
            stream.write_rtp(
                str0m::rtp::RtpWrite::new(wire_pt, seq, time, now, payload.clone())
                    .decoder_flush()
                    .marker(true),
            );
        }
        let rtp_time = match d.synth_time(interval, now, startup) {
            Some(time) => time,
            None if startup && !d.is_video() => {
                // maybeStart seeds the munger without a marker. Close that
                // boundary at the seed timestamp before the first 20 ms step.
                let seed = d.startup_time(params.spec().clock_rate, now);
                let seq = stream.next_startup_seq_no();
                stream.write_rtp(
                    str0m::rtp::RtpWrite::new(wire_pt, seq, seed.numer() as u32, now, payload.clone())
                        .startup_silence()
                        .marker(true),
                );
                d.synth_time(interval, now, true).expect("seeded audio clock")
            }
            None if startup => d.startup_time(params.spec().clock_rate, now),
            None => return,
        };
        let seq = if startup {
            stream.next_startup_seq_no()
        } else {
            stream.next_seq_no()
        };
        let ts = rtp_time.numer() as u32;
        stream.write_rtp(if d.is_video() && startup {
            str0m::rtp::RtpWrite::startup_padding(pt, seq, ts, now)
        } else {
            let write = str0m::rtp::RtpWrite::new(wire_pt, seq, ts, now, payload)
                .marker(true)
                .nackable(false);
            if startup {
                write.startup_silence()
            } else {
                write.decoder_flush()
            }
        });
        if !startup {
            d.silence_left -= 1;
            d.silence_next = next_flush.filter(|_| d.silence_left > 0);
        }
        if !self.dirty.contains(&tid) {
            self.dirty.push(tid);
        }
    }

    /// Feed the fixed Go packet stream trackers from each layer's received media
    /// packet count (counted on arrival, like Go's buffer, not on frame completion).
    pub(crate) fn poll_stream_trackers(&mut self, now: Instant) {
        for (ui, up) in self.ups.iter_mut() {
            if up.audio_level.as_ref().and_then(|a| a.probe_deadline()).is_some_and(|due| due <= now)
                && self.up_by_sid.get(&up.sid) == Some(&ui)
            {
                up.emit_microphone_change(&mut self.events, now);
            }
            up.poll_layer_quality(now);
            if up.wants_packet_tracking(now)
                && let Some(t) = self.transports.get_mut(&up.transport)
            {
                let mid = up.mid;
                for spatial in 0..=crate::layers::MAX_SPATIAL {
                    let Some(rid) = up.tracker_rid(spatial) else {
                        continue;
                    };
                    let Some(count) = t
                        .rtc
                        .direct_api()
                        .stream_rx_by_mid(mid, rid)
                        .map(|stream| (*stream.ssrc(), stream.media_packets_received()))
                    else {
                        continue;
                    };
                    up.observe_stream_count(spatial, count, now);
                }
            }
            // Observe expiration even when no new RTP arrived. A backup receiver
            // reports only after codec regression has taken effect (mediatrack.go).
            let changes = up.take_max_layer_changes(now);
            if changes.is_empty()
                || (crate::codecs::receiver_priority(&up.spec.codecs, &up.mime) != Some(0)
                    && !self.codec_receivers.get(&up.sid).is_some_and(|g| g.target_received))
            {
                continue;
            }
            for spatial in changes {
                self.events.push(MediaEvent::MaxAvailableLayerChanged {
                    participant: up.publisher.clone(),
                    transport: up.transport,
                    track_sid: up.sid.clone(),
                    mime_type: up.mime.clone(),
                    spatial,
                });
            }
        }
    }

    /// Restart once per logical publication, retaining demand and shared debounce.
    pub(crate) fn restart_publisher_dynacast(
        &mut self,
        participant: &ParticipantSid,
        now: Instant,
    ) {
        let tracks = self.publisher_dynacast_tracks(participant);
        for sid in tracks {
            if let Some(manager) = self.audio_dynacast.get_mut(&sid) {
                manager.restart();
            }
            for (_, up) in self.ups.iter_mut() {
                if up.sid != sid || &up.publisher != participant {
                    continue;
                }
                let high = crate::layers::spatial_for_quality(
                    &up.layers,
                    rtc_core::model::VideoQuality::High,
                );
                up.set_expected_at(high, now);
                if let Some(dynacast) = up.dynacast.as_mut() {
                    dynacast.restart(now);
                }
            }
            if let Some(group) = self.codec_receivers.get_mut(&sid) {
                group.dynacast_commit.snapshot.clear();
                group.dynacast_commit.resend_eligible = false;
            }
        }
    }

    fn publisher_dynacast_tracks(&self, participant: &ParticipantSid) -> Vec<TrackSid> {
        self.up_by_sid
            .iter()
            .filter_map(|(sid, ui)| {
                self.ups
                    .get(*ui)
                    .filter(|up| &up.sid == sid && &up.publisher == participant)
                    .map(|_| sid.clone())
            })
            .collect()
    }

    #[cfg(test)]
    pub(crate) fn resend_publisher_dynacast(&mut self, participant: &ParticipantSid) {
        self.resend_publisher_dynacast_at(participant, Instant::now());
    }

    pub(crate) fn resend_publisher_dynacast_at(&mut self, participant: &ParticipantSid, now: Instant) {
        for sid in self.publisher_dynacast_tracks(participant) {
            let Some(group) = self.codec_receivers.get(&sid) else {
                continue;
            };
            if !group.dynacast_commit.resend_eligible {
                continue;
            }
            let codecs = group.dynacast_commit.snapshot.clone();
            self.emit_dynacast_snapshot(sid, participant.clone(), codecs, now);
        }
    }

    pub(crate) fn dynacast_timers(&mut self, now: Instant) {
        let initial = self
            .ups
            .iter()
            .filter_map(|(ui, up)| {
                up.dynacast
                    .as_ref()?
                    .next_deadline()
                    .is_some_and(|at| at <= now)
                    .then_some(ui)
            })
            .collect::<Vec<_>>();
        for ui in initial {
            let recompute = self
                .ups
                .get(ui)
                .and_then(|up| up.dynacast.as_ref())
                .is_some_and(|d| d.needs_recompute());
            if self
                .ups
                .get_mut(ui)
                .unwrap()
                .dynacast
                .as_mut()
                .unwrap()
                .take_initial_update(now)
            {
                if recompute {
                    // A codec regression injected HIGH for a codec that had no demand of its
                    // own. Go's forced update re-reads that codec's subscribers, so the
                    // injection must give way to the real aggregate here.
                    self.update_dynacast(ui, now);
                } else {
                    self.commit_dynacast(ui, false, now);
                }
            }
        }
        let due = self
            .codec_receivers
            .iter_mut()
            .filter_map(|(sid, group)| {
                if !group.dynacast_commit.deadline.is_some_and(|at| at <= now) {
                    return None;
                }
                let active = group.receivers.iter().find_map(|r| {
                    self.ups
                        .get(r.up)
                        .filter(|up| &up.sid == sid && up.dynacast.is_some())
                        .map(|_| r.up)
                });
                if active.is_none() {
                    group.dynacast_commit.deadline = None;
                }
                active
            })
            .collect::<Vec<_>>();
        for ui in due {
            self.commit_dynacast(ui, true, now);
        }
    }

    pub(crate) fn commit_dynacast(&mut self, ui: usize, force: bool, now: Instant) {
        let Some(up) = self.ups.get(ui) else { return };
        let sid = up.sid.clone();
        let publisher = up.publisher.clone();
        if !self.up_by_sid.contains_key(&sid) {
            return;
        }
        let Some(group) = self.codec_receivers.get_mut(&sid) else {
            return;
        };
        let receivers = group
            .receivers
            .iter()
            .filter_map(|r| self.ups.get(r.up).filter(|up| up.sid == sid).map(|_| r.up))
            .collect::<Vec<_>>();
        if !group.dynacast_commit.update(
            receivers
                .iter()
                .filter_map(|ui| self.ups.get(*ui)?.dynacast.as_ref()),
            force,
            now,
        ) {
            return;
        }
        for &receiver in &receivers {
            if let Some(d) = self.ups.get_mut(receiver).unwrap().dynacast.as_mut() {
                d.commit();
            }
        }
        let Some(codecs) = self
            .codec_quality_snapshot(&sid)
            .or_else(|| self.ups.get(ui)?.dynacast.as_ref()?.committed_message())
        else {
            return;
        };
        self.codec_receivers
            .get_mut(&sid)
            .unwrap()
            .dynacast_commit
            .snapshot = codecs.clone();
        self.emit_dynacast_snapshot(sid, publisher, codecs, now);
    }

    fn emit_dynacast_snapshot(
        &mut self,
        sid: TrackSid,
        publisher: ParticipantSid,
        codecs: Vec<rtc_core::model::SubscribedCodec>,
        now: Instant,
    ) {
        let Some(up) = self.up_by_sid.get(&sid).and_then(|ui| self.ups.get(*ui)) else {
            return;
        };
        if up.sid != sid || up.publisher != publisher {
            return;
        }
        let muted = up.muted;
        let Some(group) = self.codec_receivers.get(&sid) else {
            return;
        };
        for receiver in &group.receivers {
            if let Some(up) = self.ups.get_mut(receiver.up)
                && up.sid == sid
                && up.publisher == publisher
            {
                let before = up.scorer.score();
                up.on_subscribed_codecs(&codecs, now);
                if up.scorer.score() != before && self.up_by_sid.get(&sid) == Some(&receiver.up) {
                    self.events.push(up.publisher_quality_event());
                }
            }
        }
        if !muted {
            self.events.push(MediaEvent::SubscribedQuality {
                publisher,
                track_sid: sid,
                codecs,
            });
        }
    }

    /// Recompute the aggregated subscriber demand of a published video track.
    pub(crate) fn update_dynacast(&mut self, ui: usize, now: Instant) {
        let supported = self
            .ups
            .get(ui)
            .map(|up| {
                up.subscribers
                    .iter()
                    .copied()
                    .filter(|di| {
                        self.downs.get(*di).is_some_and(|down| !down.negotiated)
                            || self.receiver_codec_supported(*di, ui)
                    })
                    .collect::<std::collections::HashSet<_>>()
            })
            .unwrap_or_default();
        let Self {
            ups,
            downs,
            up_by_sid,
            ..
        } = self;
        let Some(up) = ups.get_mut(ui) else { return };
        if up.dynacast.is_none() || !up_by_sid.contains_key(&up.sid) {
            return;
        }
        let demand = dynacast::aggregate(
            up.subscribers
                .iter()
                .filter(|di| supported.contains(di))
                .filter_map(|di| downs.get(*di))
                .map(|d| up.quality_for_spatial(d.demand_spatial())),
        );
        if up.dynacast.as_mut().is_some_and(|d| d.set_demand(demand)) {
            self.commit_dynacast(ui, false, now);
        }
    }

    pub(crate) fn bitrate_report_timers(&mut self, now: Instant) {
        let mut changed = HashMap::new();
        for (_, up) in self.ups.iter_mut() {
            let layers_changed = up.advance_layer_activity(now);
            let reallocate = up.advance_bitrate_reports(now) || layers_changed;
            let reprice = up.take_bitrate_price_change();
            if !reallocate && !reprice {
                continue;
            }
            for &di in &up.subscribers {
                if let Some(tid) = self.downs.get(di).and_then(DownTrack::allocator_transport) {
                    let tracks = changed.entry(tid).or_insert_with(Vec::new);
                    if reallocate {
                        tracks.push(di);
                    }
                }
            }
        }
        for (tid, tracks) in changed {
            if !tracks.is_empty() {
                self.allocate_changed_tracks(tid, &tracks, now, false);
            } else if self.transports.get(&tid).is_some_and(|t| t.has_bwe) {
                // Go reads live rates in BandwidthRequested and
                // GetNextHigherTransition. Refresh their cached inputs
                // without stopping a probe or replacing a committed grant.
                self.update_transport_allocation(tid, now, AllocationPass::Retain);
            }
        }
    }

    // Go posts the same allocateTrack event for subscription, mute, and
    // source layer changes. Batch compatible changes per transport.
    pub(crate) fn allocate_changed_tracks(
        &mut self,
        tid: TransportId,
        tracks: &[usize],
        now: Instant,
        binding: bool,
    ) {
        let mut changes = HashMap::new();
        let mut has_live_track = false;
        // Go SetDirty coalesces duplicate notifications without moving
        // their place in the allocator queue. Only requests compete for
        // headroom after the fixed grants have been priced.
        let mut requests = Vec::new();
        for &di in tracks {
            let Some(d) = self.downs.get(di) else { continue };
            // Go handleSignalAllocateTrack resolves membership at dispatch.
            // A stale callback must not cancel a probe on the old transport.
            if d.allocator_transport() != Some(tid) {
                continue;
            }
            let Some(up) = self.ups.get(d.up) else { continue };
            has_live_track = true;
            let obs = up.bitrate_observation();
            let rates = up.active_bitrates(obs.bitrates, up.available(now));
            let grant = d.last_grant;
            // Go ProvisionalAllocateGetCooperativeTransition preserves a
            // measured target at or below the highest subscribed live cell.
            // A disappearing higher temporal layer alone is not a grant.
            let cap = allocator::LayerGrant {
                spatial: d.max_spatial.min(MAX_SPATIAL),
                temporal: i32::from(d.allocation_temporal_limit(up))
                    .min(crate::layers::MAX_TEMPORAL),
            };
            let (highest, needed) = allocator::optimal_at(&rates, cap);
            // A live bitrate can arrive before the receiver's first temporal
            // sample. Go can already negotiate a cooperative transition then.
            if d.unmanaged_screenshare(up) {
                // Go allocateTrack grants an unmanaged share independently.
                // Only allocateAllTracks redistributes the channel around it.
                changes.insert(di, LayerChange::Optimal);
                continue;
            }
            // Go handles mute before looking for a measured layer. A
            // publisher mute can reset the tracker, but still only releases
            // this grant and lets peers use any remaining headroom.
            if d.sub_muted || d.pub_muted {
                if grant.valid() {
                    changes.insert(di, LayerChange::Lower(allocator::LayerGrant::PAUSED));
                }
                continue;
            }
            // With no measured layer and no existing target, Go's
            // cooperative transition stays invalid. A declared rate alone
            // must not redistribute the grants of already streaming peers.
            // An unmute or layer event can also arrive before the first
            // window. Go has no minimum transition to fund in that case.
            let cold = !d.sub_muted && !d.pub_muted && !obs.has_report_at(now);
            if (binding || d.awaiting_initial_rate || cold)
                && !grant.valid() && d.current < 0
                && needed == 0 && up.max_seen_temporal.is_none()
            {
                changes.insert(di, LayerChange::AwaitSample);
                continue;
            }
            if needed > 0 && !grant.valid() {
                if changes.insert(di, LayerChange::Resume).is_none() {
                    requests.push(di);
                }
            } else if needed > 0 && grant.above(highest) {
                changes.insert(di, LayerChange::Lower(highest));
            } else if needed == 0 || rates[grant.spatial as usize][grant.temporal as usize] == 0 {
                // Go's cooperative transition falls back to the locked
                // layer. Equal targets keep their last requested price.
                let current = d.current_layer(up);
                if grant.above(current) {
                    changes.insert(di, LayerChange::Lower(current));
                } else if current.above(grant)
                    && changes.insert(di, LayerChange::Upgrade(current)).is_none()
                {
                    requests.push(di);
                }
            }
        }
        // A live no-op still stops a probe, even when changes is empty.
        if !has_live_track {
            return;
        }
        let Some(t) = self.transports.get_mut(&tid) else { return };
        if !t.allocates_subscriptions() || !t.usable() {
            return;
        }
        // Go commits each downgrade and runs maybeBoostDeficientTracks
        // at that point in the event queue. A preceding resume can already
        // have taken a donor offer, making the downgrade a no-op. Likewise
        // an unmanaged share consumes headroom only after AllocateOptimal
        // commits it. Do not precharge it against earlier camera requests.
        // Pooling multiple releases can let a costly track jump ahead
        // of one that could already resume after the first downgrade.
        if t.needs_cooperative_allocation()
            && changes.len() > 1
            && changes.values().any(|change| {
                matches!(change, LayerChange::Lower(_))
                    || (!requests.is_empty() && matches!(change, LayerChange::Optimal))
            })
        {
            for &di in tracks {
                if changes.remove(&di).is_some() {
                    self.allocate_changed_tracks(tid, &[di], now, binding);
                }
            }
            return;
        }
        // allocateTrack stops the current probe even for a no-op transition.
        if let Some(remote) = &mut t.remote_feedback {
            if remote.deadline().is_some() {
                let stats = t.rtc.direct_api().remote_feedback_stats();
                remote.finish(&mut t.rtc, &stats, false, now);
            }
        } else if let Some(send_side) = &mut t.send_side
            && send_side.stop_probe_cluster(now).is_some()
        {
            Self::cancel_probe_burst(&mut t.rtc, &mut t.native_padding_id, &mut t.native_probe_expiry);
            t.rtc.bwe().cancel_validation(now);
            t.prober_deadline = None;
        }
        let pass = if t.needs_cooperative_allocation() {
            if changes.is_empty() {
                AllocationPass::Retain
            } else {
                AllocationPass::Cooperative(&changes, &requests)
            }
        } else if (t.has_bwe || t.bw_override_bps == 0)
            && !t.allocator_deficient && !t.estimator_congested()
        {
            // AllocateOptimal commits only the dirty tracks.
            AllocationPass::StableTracks(tracks)
        } else {
            AllocationPass::Rebuild
        };
        self.update_transport_allocation(tid, now, pass);
    }

    /// Once per second: bitrate windows and allocation on every sending transport.
    pub(crate) fn periodic_tick(&mut self, now: Instant) {
        // The engine invokes this on its existing one-second cadence. Include
        // publisher-only transports too: this observes server-generated feedback
        // about incoming RTP, separately from subscriber bandwidth estimates.
        if tracing::enabled!(tracing::Level::DEBUG) {
            for t in self.transports.values_mut().filter(|t| t.usable()) {
                if let Some(incoming_twcc) = t.rtc.bwe().incoming_twcc_snapshot() {
                    tracing::debug!(transport = %t.id(), observation = ?incoming_twcc,
                        "incoming RTP TWCC metadata (serialization poll, not kernel send)");
                }
            }
        }
        // Trackers with their own report clocks already posted their
        // layer changes in bitrate_report_timers. Only legacy shared
        // windows can generate a new availability event at this point.
        let mut changed = HashMap::new();
        for (_, u) in self.ups.iter_mut() {
            if u.roll_bitrate_window(now) {
                for &di in &u.subscribers {
                    if let Some(tid) = self.downs.get(di).and_then(DownTrack::allocator_transport) {
                        changed.entry(tid).or_insert_with(Vec::new).push(di);
                    }
                }
            }
        }
        let tids: Vec<_> = self.transports.values()
            .filter(|t| t.allocates_subscriptions() && t.usable())
            .map(|t| t.id())
            .collect();
        for tid in tids {
            if let Some(tracks) = changed.get(&tid) {
                self.allocate_changed_tracks(tid, tracks, now, false);
            } else {
                // Go UpTrackBitrateReport records live usage. The override
                // command itself triggers allocateAllTracks, and a periodic
                // report with unchanged layer availability keeps its grants.
                self.update_transport_allocation(tid, now, AllocationPass::Retain);
            }
        }
    }

    /// Go `StreamAllocator.handleSignalPeriodicPing` for both estimator modes,
    /// on its own pass rather than inside the allocation pass, because upstream
    /// runs it from its own ping timer. The allocation pass has already
    /// published the deficient state, the expected usage and the next-higher
    /// transition, so this is the estimator's lifecycle: the paused reset, the
    /// active cluster's goal check, finalization and capacity commit, the
    /// decision to probe, the prober's bucket clock and the RTT pull.
    pub(crate) fn probe_ping(&mut self, now: Instant) {
        let tids: Vec<TransportId> = self
            .transports
            .values()
            .filter(|t| {
                t.has_bwe && t.allocates_subscriptions() && t.usable()
                    && t.allocator_ping_at.is_some_and(|due| due <= now)
            })
            .map(|t| t.id())
            .collect();
        let mut reallocate = Vec::new();
        for tid in tids {
            // A keyframe or a temporal switching point can land between
            // allocations. Refresh lock state before pricing a padding probe.
            let t = &self.transports[&tid];
            if t.allocator_deficient && t.probe_locks.iter().any(|&(di, locked)| {
                let Some(d) = self.downs.get(di).filter(|d| d.transport == Some(tid)) else {
                    return true;
                };
                self.ups.get(d.up).is_none_or(|up| d.grant_locked(d.last_grant, up) != locked)
            }) {
                self.update_transport_allocation(tid, now, AllocationPass::Retain);
            } else if t.allocator_deficient && t.bw_override_bps == 0
                && t.remote_feedback.is_none()
                && t.send_side.as_ref().is_some_and(|s| !s.probes_with_media() && s.can_probe(now))
            {
                // A bitrate window may close before its allocation notification.
                self.update_transport_allocation(tid, now, AllocationPass::PaddingProbe);
            }
            let Some(t) = self.transports.get_mut(&tid) else {
                continue;
            };
            // StreamAllocator.ping uses a periodic ticker. Drop missed ticks
            // without accumulating scheduler delay or replaying old probes.
            // Retain may already have started a new ticker on a state change.
            if let Some(due) = t.allocator_ping_at.filter(|&at| at <= now) {
                let period = allocator_interval(t.allocator_deficient);
                let late = now.duration_since(due).as_nanos() % period.as_nanos();
                t.allocator_ping_at = Some(now + (period - Duration::from_nanos(late as u64)));
            }
            if let Some(remote) = &mut t.remote_feedback {
                if t.allocator_deficient {
                    remote.maybe_reset_paused(&mut t.rtc, t.spec.allow_pause, now);
                }
                if remote.allocator_ping(&mut t.rtc, now)
                    && t.allocator_deficient
                {
                    // handleSignalPeriodicPing spends headroom before maybeProbe.
                    // The start-based interval can expire during the previous
                    // cluster. Re-read both deficiency and the newly priced step.
                    self.update_transport_allocation(tid, now, AllocationPass::CatchUp);
                }
                let Some(t) = self.transports.get_mut(&tid) else {
                    continue;
                };
                let connected = t.probe_path_connected();
                let overridden = t.bw_override_bps > 0;
                if t.allocator_deficient && connected && !overridden
                    && let Some(remote) = &t.remote_feedback
                {
                    if remote.media_probe_due(now) {
                        reallocate.push((tid, AllocationPass::MediaProbe));
                    } else if remote.padding_probe_due(now) {
                        reallocate.push((tid, AllocationPass::PaddingProbe));
                    }
                }
                t.poll_allocator_rtt(now);
                continue;
            }
            // A missing RR or an unavailable sender cannot hold the estimator
            // open forever. Settle the measured traffic without a vendor verdict.
            if t.native_probe_expiry.is_some_and(|deadline| now >= deadline) {
                Self::cancel_probe_burst(&mut t.rtc, &mut t.native_padding_id, &mut t.native_probe_expiry);
                if let Some(send_side) = &mut t.send_side {
                    send_side.stop_probe_cluster(now);
                }
            }
            let inputs = crate::send_side_bwe::ProbeInputs {
                last_bwe_output: t.rtc.direct_api().last_bwe_output(),
                allow_pause: t.spec.allow_pause,
                deficient: t.allocator_deficient,
                override_active: t.bw_override_bps > 0,
                committed_bps: t.committed_channel_capacity_bps,
            };
            let Some(send_side) = &mut t.send_side else {
                continue;
            };
            let mut ping = send_side.periodic_ping(&inputs, now);
            if ping.cancel_probe {
                Self::cancel_probe_burst(&mut t.rtc, &mut t.native_padding_id, &mut t.native_probe_expiry);
                t.rtc.bwe().cancel_validation(now);
            }
            if let Some(commit) = ping.commit_bps {
                t.committed_channel_capacity_bps = commit;
            }
            if ping.reallocate && inputs.deficient {
                self.update_transport_allocation(tid, now, AllocationPass::CatchUp);
            }
            let Some(t) = self.transports.get_mut(&tid) else {
                continue;
            };
            if ping.reallocate && let Some(send_side) = &mut t.send_side {
                let refreshed = crate::send_side_bwe::ProbeInputs {
                    deficient: t.allocator_deficient,
                    committed_bps: t.committed_channel_capacity_bps,
                    ..inputs
                };
                send_side.finish_probe_ping(&refreshed, &mut ping, now);
            }
            let started = Self::apply_probe_actions(t, &ping.actions, now);
            let finalized = ping.probe_finalized;
            if let Some((signal, channel_capacity)) = finalized {
                // Go logs this pair as `stream allocator: probe result`; the
                // tally is this port's telemetry of the same decision, so the
                // reported outcome of a probe is the one its own finalization
                // produced rather than a vendor validation verdict that may
                // never have been able to measure the cluster.
                let counters = &mut t.native_probes;
                match signal {
                    crate::send_side_bwe::ProbeSignal::NotCongesting => {
                        counters.confirmed += 1;
                    }
                    crate::send_side_bwe::ProbeSignal::Congesting => {
                        counters.congested += 1;
                    }
                    crate::send_side_bwe::ProbeSignal::Inconclusive => {
                        counters.inconclusive += 1;
                    }
                }
                tracing::debug!(transport = %tid, probe_signal = ?signal,
                    channel_capacity_bps = channel_capacity,
                    "probe cluster finalized");
            }
            t.prober_deadline = t
                .send_side
                .as_ref()
                .and_then(|send_side| send_side.prober_deadline(now));
            t.poll_allocator_rtt(now);
            if started {
                self.mark_dirty(tid);
            }
            if ping.media_boost {
                reallocate.push((tid, AllocationPass::MediaProbe));
            }
        }
        for (tid, pass) in reallocate {
            self.update_transport_allocation(tid, now, pass);
        }
    }

    /// `Prober.run`'s ticker: the bucket clock advances between allocator pings,
    /// so a 20 ms schedule does not wait for the next engine tick.
    pub(crate) fn prober_clock(&mut self, now: Instant) {
        let due: Vec<TransportId> = self
            .transports
            .values()
            .filter(|t| t.send_side.is_some() && t.prober_deadline.is_some_and(|at| at <= now))
            .map(|t| t.id())
            .collect();
        for tid in due {
            let Some(t) = self.transports.get_mut(&tid) else {
                continue;
            };
            let actions = {
                let Some(send_side) = &mut t.send_side else {
                    continue;
                };
                send_side.process_prober(now)
            };
            let started = Self::apply_probe_actions(t, &actions, now);
            t.prober_deadline = t
                .send_side
                .as_ref()
                .and_then(|send_side| send_side.prober_deadline(now));
            if started {
                self.mark_dirty(tid);
            }
        }
    }

    fn cancel_probe_burst(
        rtc: &mut str0m::Rtc,
        id: &mut Option<u64>,
        expiry: &mut Option<Instant>,
    ) {
        *expiry = None;
        if let Some(id) = id.take() {
            rtc.direct_api().cancel_padding(id);
        }
    }

    /// Service Go's cumulative byte demand with one bounded burst per
    /// bucket. Only protected RTP outputs debit the prober, including RTX
    /// replays. An empty cache falls back to padding on the same sender.
    fn apply_probe_actions(
        t: &mut crate::transport::Transport,
        actions: &[crate::send_side_bwe::ProbeAction],
        now: Instant,
    ) -> bool {
        use crate::send_side_bwe::ProbeAction;
        let mut started = false;
        for action in actions {
            match *action {
                ProbeAction::StartCluster { desired_bps, duration } => {
                    t.native_probes.started += 1;
                    t.native_probe_expiry = Some(now + duration + Duration::from_secs(2));
                    tracing::debug!(transport = %t.id(), goal_bps = desired_bps,
                        goal_duration = ?duration, "allocator probe started");
                }
                ProbeAction::SendProbe(bytes) if bytes > 0 && t.native_probe_expiry.is_some_and(|at| now < at) => {
                    match t.rtc.direct_api().request_allocator_probe(bytes as u64, now) {
                        Ok(id) => {
                            t.native_padding_id = Some(id);
                            started = true;
                        }
                        // No RR yet, or the preceding burst still owns the
                        // sender. The next bucket includes the outstanding debt.
                        Err(str0m::PaddingRequestError::NoSource | str0m::PaddingRequestError::Busy) => {}
                        Err(error) => {
                            t.native_probes.refused_start += 1;
                            Self::cancel_probe_burst(&mut t.rtc, &mut t.native_padding_id, &mut t.native_probe_expiry);
                            if let Some(send_side) = &mut t.send_side {
                                send_side.stop_probe_cluster(now);
                            }
                            tracing::debug!(?error, "allocator probe unavailable");
                        }
                    }
                }
                ProbeAction::SendProbe(_) => {}
            }
        }
        started
    }

    /// Production router for the vendor's send-side observation stream. The
    /// mode decides which consumer handles it.
    pub(crate) fn on_send_side_input(&mut self, tid: TransportId, mut event: str0m::SendSideFeedback) {
        // Go samples time inside HandleTWCCFeedback and Pion WriteRTCP after
        // dequeue. Only retime the estimator's report copy. Sent packets
        // already carry their serialization time and wire deltas stay intact.
        if let str0m::SendSideFeedback::Report { at, .. } = &mut event
            && let Some(clock) = self.allocator_estimate_clock
        {
            *at = clock();
        }
        if self.cfg.rtc.congestion_control.effective_feedback_mode()
            == rtc_core::config::FeedbackMode::NativeSendSide
        {
            self.on_native_input(tid, event);
        } else {
            self.on_interceptor_input(tid, crate::feedback::InterceptorInput::DownTrack(event));
        }
    }

    /// Feed one real vendor observation to the application-owned Go-parity
    /// send-side estimator and act on what it decided, in native mode.
    ///
    /// This is the transport's allocation authority: each detector congestion
    /// transition is handled exactly like Go
    /// `StreamAllocator.handleSignalCongestionStateChange`
    /// (streamallocator.go:856-897) — stop any probe cluster when the channel is
    /// not clear, then commit the estimated channel capacity and reallocate on a
    /// congested transition, unless a probe cluster is active, whose own
    /// finalization decides. `Transport::capacity()` reads that commit.
    pub(crate) fn on_native_input(&mut self, tid: TransportId, event: str0m::SendSideFeedback) {
        use crate::send_side_bwe::CongestionState;
        let Some(t) = self.transports.get_mut(&tid).filter(|t| !t.failed) else {
            return;
        };
        let Some(send_side) = &mut t.send_side else {
            return;
        };
        let outcome = match send_side.handle(event) {
            Ok(outcome) => outcome,
            Err(error) => {
                // Upstream drops a rejected report at the RTCP reader, before
                // any BWE signal reaches an estimator, so nothing is due.
                tracing::debug!(%error, "send side BWE input rejected");
                return;
            }
        };
        let at = outcome.at;
        t.send_side_observed = Some(crate::transport::SendSideObservation {
            estimate_bps: send_side.capacity(),
            congestion: send_side.congestion_state(),
            at,
        });
        let mut reallocate = None;
        for change in &outcome.state_changes {
            if change.to != CongestionState::None {
                // `maybeStopProbe`: an unclear channel must not keep a probe
                // running; the cluster stays active until it finalizes.
                if send_side.stop_probe_cluster(at).is_some() {
                    Self::cancel_probe_burst(&mut t.rtc, &mut t.native_padding_id, &mut t.native_probe_expiry);
                    t.rtc.bwe().cancel_validation(at);
                    t.prober_deadline = None;
                }
            }
            if change.from == CongestionState::EarlyWarning
                && change.to == CongestionState::None
                && !t.allocator_deficient
            {
                // Release the temporary cap immediately without installing
                // the detector's early-warning estimate as capacity.
                reallocate = Some(AllocationPass::ReleaseHold);
            }
            if change.to == CongestionState::Congested {
                send_side.clear_media_boosts();
                if send_side.probe_cluster_id() != crate::send_side_bwe::PROBE_CLUSTER_ID_INVALID {
                    if !send_side.probe_congesting() {
                        send_side.note_probe_congesting();
                        tracing::debug!(transport = %tid,
                            committed_bps = t.committed_channel_capacity_bps,
                            estimated_bps = change.capacity_bps,
                            "congestion during an active probe cluster: capacity commit deferred");
                    }
                } else {
                    t.committed_channel_capacity_bps = change.capacity_bps;
                    reallocate = Some(AllocationPass::Rebuild);
                }
            }
        }
        if let Some(completed) = outcome.completed {
            // `handleSignalPacerProbeObserverClusterComplete`: the observer
            // reached the goal, so the pacer closes the window and the prober
            // drops the cluster, while the allocator keeps the id until the
            // estimator finalizes it on the next ping.
            let pci = send_side.end_probe_cluster(completed.id, at);
            if pci.id != crate::send_side_bwe::PROBE_CLUSTER_ID_INVALID {
                Self::cancel_probe_burst(&mut t.rtc, &mut t.native_padding_id, &mut t.native_probe_expiry);
                t.prober_deadline = None;
                t.rtc.bwe().cancel_validation(at);
                tracing::debug!(transport = %tid, cluster = pci.id,
                    probe_bytes = completed.result.bytes(),
                    "probe cluster reached its goal: window closed");
            }
        }
        tracing::debug!(transport = %tid,
            go_parities_estimate_bps = send_side.capacity(),
            go_parities_congestion = ?send_side.congestion_state(),
            state_changes = outcome.state_changes.len(),
            committed_bps = t.committed_channel_capacity_bps,
            inputs = ?send_side.stats(),
            "application-owned Go-parity send-side estimator drove the allocation authority");
        if let Some(pass) = reallocate {
            self.update_transport_allocation(tid, at, pass);
        }
    }

    pub(crate) fn on_interceptor_input(
        &mut self,
        tid: TransportId,
        event: crate::feedback::InterceptorInput,
    ) {
        let Some(t) = self.transports.get_mut(&tid).filter(|t| !t.failed) else {
            return;
        };
        let Some(remote) = &mut t.remote_feedback else {
            return;
        };
        if remote.mode() != rtc_core::config::FeedbackMode::InterceptorEstimate {
            return;
        }
        let (at, changes) = match remote.interceptor_input(event) {
            Ok(result) => result,
            Err(mut error) => {
                // Source typed admission is atomic; WriteRTCP processing is not.
                // Dispatch real earlier callbacks before reporting its later error.
                let prefix = error.take_prefix();
                tracing::debug!(%error,"Pion feedback input rejected");
                match prefix {
                    Some(prefix) => prefix,
                    None => return,
                }
            }
        };
        tracing::trace!(target_bps=?remote.interceptor_target(),inputs=?remote.interceptor_stats(),"actual Pion feedback owner inputs");
        if !changes.is_empty() {
            let stats = t.rtc.direct_api().remote_feedback_stats();
            self.dispatch_estimates(tid, changes, &stats, at);
        }
    }

    // Go queues both REMB and Pion target changes as SignalEstimate. Preserve
    // packet times inside the estimator, but observe each callback at dispatch.
    pub(crate) fn dispatch_estimates(
        &mut self,
        tid: TransportId,
        estimates: impl IntoIterator<Item = u64>,
        stats: &[str0m::RemoteFeedbackStats],
        event_time: Instant,
    ) {
        let Some(t) = self.transports.get_mut(&tid) else { return };
        let mut reallocate_at = None;
        for estimate in estimates {
            let Some(remote) = &mut t.remote_feedback else { return };
            if remote.mode() == rtc_core::config::FeedbackMode::InterceptorEstimate
                && !remote.interceptor_estimate_changed(estimate)
            {
                continue;
            }
            let now = self.allocator_estimate_clock.map_or(event_time, |clock| clock());
            let usage = feedback_video_usage(t, &self.downs, &self.ups, now);
            let Some(remote) = &mut t.remote_feedback else { return };
            t.estimate_bps = Some(estimate);
            if remote.estimate_with_usage(estimate, usage, stats, &mut t.rtc, now) {
                reallocate_at = Some(now);
            }
        }
        if let Some(now) = reallocate_at {
            self.allocate_transport(tid, now);
        }
    }

    pub(crate) fn on_bwe(&mut self, tid: TransportId, kind: BweKind, now: Instant) {
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        if let Some(remote) = &mut t.remote_feedback {
            let stats = t.rtc.direct_api().remote_feedback_stats();
            let estimate = match kind {
                BweKind::ReceiverEstimate { estimate, ssrcs }
                    if remote.mode() == rtc_core::config::FeedbackMode::ReceiverEstimate
                        && remote.accept_remb(&ssrcs, &stats) =>
                {
                    estimate
                }
                _ => return,
            };
            self.dispatch_estimates(tid, [estimate.as_u64()], &stats, now);
            return;
        }
        if !t.has_bwe {
            return;
        }
        let est = match kind {
            BweKind::Twcc {
                estimate,
                can_probe,
            } => {
                t.twcc_estimates |= can_probe;
                t.probes.on_estimate(estimate.as_u64(), can_probe, now);
                estimate.as_u64()
            }
            BweKind::Remb { estimate, .. } if !t.twcc_estimates => {
                t.probes.on_remb(estimate.as_u64(), now);
                estimate.as_u64()
            }
            _ => return,
        };
        let prev = t.estimate_bps.replace(est);
        let significant =
            prev.is_none_or(|p| (est as f64 - p as f64).abs() > 0.1 * (p.max(1) as f64));
        if significant || prev.is_some_and(|p| est < p) {
            self.allocate_transport(tid, now);
        }
    }

    /// Allocate measured subscriber capacity, then drive native TWCC probes.
    pub(crate) fn allocate_transport(&mut self, tid: TransportId, now: Instant) {
        self.update_transport_allocation(tid, now, AllocationPass::Rebuild);
    }

    fn update_transport_allocation(
        &mut self,
        tid: TransportId,
        now: Instant,
        pass: AllocationPass<'_>,
    ) {
        let retain_grants = matches!(pass, AllocationPass::Retain | AllocationPass::PaddingProbe);
        let catch_up = pass == AllocationPass::CatchUp
            || matches!(pass, AllocationPass::Cooperative(changes, _) if changes.values().any(|g| matches!(g, LayerChange::Lower(_))));
        let media_probe = pass == AllocationPass::MediaProbe;
        let use_current = !matches!(
            pass,
            AllocationPass::Rebuild | AllocationPass::StableTracks(_) | AllocationPass::ReleaseHold
        );
        let untouched = |di: usize| matches!(pass, AllocationPass::StableTracks(changed) if !changed.contains(&di));
        let disable_unmanaged_estimation = self
            .cfg
            .rtc
            .congestion_control
            .stream_allocator
            .disable_estimation_unmanaged_tracks;
        let Self {
            transports,
            downs,
            ups,
            events,
            dirty,
            ..
        } = self;
        let Some(t) = transports.get_mut(&tid) else {
            return;
        };
        if !t.allocates_subscriptions() || !t.usable() {
            return;
        }
        // Connected is latched after the first handshake; a recoverable ICE
        // disconnection is represented separately until the path reconnects.
        let connected = t.probe_path_connected();
        // Fixed StreamAllocator.IsBWEEnabled: only known, unmanaged video is
        // excluded; audio/unknown tracks retain true. Apply per outgoing stream,
        // never the whole transport containing other managed video.
        for (_, down) in downs.iter().filter(|(_, d)| d.transport == Some(tid)) {
            let Some(mid) = down.mid else { continue };
            let unmanaged = down.allocator_transport() == Some(tid)
                && ups
                    .get(down.up)
                    .is_some_and(|up| down.unmanaged_screenshare(up));
            if let Some(stream) = t.rtc.direct_api().stream_tx_by_mid(mid, None) {
                stream.set_bwe_participating(!(disable_unmanaged_estimation && unmanaged));
                // Go WritePaddingRTP checks Forwarder.IsMuted (subscriber).
                // Publisher silence still permits probes on an established MID.
                stream.set_primary_padding_muted(down.sub_muted);
                stream.set_primary_padding_paused(down.primary_padding_paused());
            }
        }
        let video: Vec<usize> = downs
            .iter()
            .filter(|(_, d)| d.allocator_transport() == Some(tid))
            .map(|(i, _)| i)
            .collect();
        let audio_count = downs
            .iter()
            .filter(|(_, d)| d.transport == Some(tid) && !d.is_video() && d.close_deadline.is_none())
            .count() as u64;
        let active = video
            .iter()
            .filter_map(|di| downs.get(*di).map(|d| d.spec.track_sid.clone()))
            .collect();
        t.layer_bitrates.retain(&active);
        // `costs` in the debug record below is the only per-layer view of what the allocator asked
        // for; tests/interop/run.mjs parses it into the allocation rows the congestion leg scores.
        let mut cost_dbg: Vec<([u64; 3], [u64; 3], [u64; 3])> = Vec::new();
        let mut ladder_dbg: Vec<crate::allocator::CostMatrix> = Vec::new();
        // `caps` is positional over the managed video tracks, so a transport carrying two of them
        // cannot say which track a rank belongs to. The leg needs that to credit a layer grant to
        // the track it measured, so the slot order is published alongside it (same index, `tracks`
        // order) rather than left to be inferred from a max.
        let mut slot_dbg: Vec<(String, String)> = Vec::new();
        // Go applies the override to allocateAllTracks. A subscription
        // change still uses allocateTrack and its committed BWE headroom.
        let track_change = matches!(pass, AllocationPass::StableTracks(_) | AllocationPass::Cooperative(..));
        // Clearing early warning on a stable connection calls AllocateOptimal
        // on every track. Keep the override for the next explicit rebuild.
        let override_budget = t.bw_override_bps > 0 && !track_change && pass != AllocationPass::ReleaseHold;
        let warning = t.has_bwe
            && t.remote_feedback.is_none()
            && !override_budget
            && t.send_side.as_ref().is_some_and(|bwe| {
                bwe.congestion_state() == crate::send_side_bwe::CongestionState::EarlyWarning
            });
        let hold = warning && !t.allocator_deficient;
        // Go passes the early-warning flag to AllocateOptimal even for
        // unmanaged shares on an otherwise deficient connection.
        let optimal_change = |di: usize| matches!(pass, AllocationPass::Cooperative(changes, _)
            if matches!(changes.get(&di), Some(LayerChange::Optimal)));
        let hold_track = |di| hold || (warning && optimal_change(di));
        let congested = t.estimator_congested();
        let constrained = override_budget || t.allocator_deficient || congested;
        let await_sample = |di: usize| matches!(pass, AllocationPass::Cooperative(changes, _)
            if matches!(changes.get(&di), Some(LayerChange::AwaitSample)));
        let mut fixed_grants = Vec::new();
        let mut tracks: Vec<AllocTrack> = video
            .iter()
            .filter_map(|&di| {
                let d = downs.get(di)?;
                let u = ups.get(d.up)?;
                let temporal_cap = i32::from(d.allocation_temporal_limit(u));
                let obs = u.bitrate_observation();
                let exempt = d.unmanaged_screenshare(u);
                let max_spatial = if d.sub_muted || d.pub_muted {
                    INVALID_SPATIAL
                } else {
                    // A single encoding has only spatial zero, even when
                    // the client requests HIGH (=2 without layer metadata).
                    // Do not probe for fallback costs of nonexistent layers.
                    if !exempt && (u.svc || u.is_simulcast()) {
                        d.max_spatial
                    } else {
                        d.max_spatial.min(0)
                    }
                };
                let available = u.available(now);
                let live_rates = u.active_bitrates(obs.bitrates, available);
                let mut charge_temporal = if untouched(di) && d.last_grant.valid() {
                    d.last_grant.temporal
                } else {
                    temporal_cap
                };
                let hold = hold_track(di);
                let fixed_grant = if use_current || hold {
                    // Go allocateTrack commits the down move before boosting peers.
                    // A lower layer can cost more after a rate change, so price
                    // the resulting grants before calculating spare capacity.
                    let grant = if hold && (!use_current || optimal_change(di)) && !untouched(di) {
                        allocator::warning_hold(
                            allocator::LayerGrant {
                                spatial: max_spatial,
                                temporal: temporal_cap,
                            },
                            d.current,
                            d.target,
                            available,
                            u.max_seen_temporal,
                            !u.svc,
                        )
                    } else if let AllocationPass::Cooperative(changes, _) = pass {
                        match changes.get(&di) {
                            Some(LayerChange::Optimal) => allocator::LayerGrant::PAUSED,
                            Some(LayerChange::Lower(layer)) => *layer,
                            _ => d.last_grant,
                        }
                    } else {
                        d.last_grant
                    };
                    // An unmeasured encoding has one whole-layer charge.
                    // Keep it on the granted cell while holding at T0.
                    if grant.valid() {
                        charge_temporal = grant.temporal;
                    }
                    Some(grant)
                } else {
                    None
                };
                let mut track = AllocTrack {
                    priority: if u.is_screenshare() {
                        PRIORITY_SCREENSHARE
                    } else {
                        PRIORITY_DEFAULT
                    },
                    max_spatial,
                    max_temporal: temporal_cap,
                    recovery: allocator::recovery_target(
                        allocator::LayerGrant {
                            spatial: max_spatial,
                            temporal: temporal_cap,
                        },
                        u.max_seen_temporal,
                        &live_rates,
                        available,
                    ).filter(|_| {
                        // Go prices an existing grant with its last request,
                        // but probes and cooperative changes can only select
                        // measured cells. Keep an empty measurement mask until
                        // the first report so a declaration cannot resume video.
                        // AllocateOptimal can select a published simulcast
                        // RID before its first report. Do not promote an unseen
                        // encoding or charge its advertised rate to REMB.
                        obs.has_report_at(now) || use_current || untouched(di)
                            || (!constrained && u.is_simulcast())
                    }).map(|mut target| {
                        target.simulcast = u.is_simulcast();
                        target.svc = u.svc;
                        if target.simulcast {
                            target.highest_published = target.highest_published.max(u.highest_published_rid());
                        } else if u.svc {
                            target.highest_published = target.highest_published.max(u.svc_published);
                        }
                        target
                    }),
                    bitrates: {
                        let mut declared = [0u64; 3];
                        for layer in &u.layers {
                            if let Ok(spatial @ 0..=2) = usize::try_from(layer.spatial_layer) {
                                declared[spatial] = declared[spatial].max(u64::from(layer.bitrate));
                            }
                        }
                        // Go AllocateOptimal starts an unmanaged share before
                        // its first tracker report with zero bandwidth requested.
                        // A declared rate or floor would preempt camera layers.
                        let mut resolved = if exempt && !obs.has_report_at(now) {
                            [[0; 4]; 3]
                        } else {
                            t.layer_bitrates.resolve(&u.sid, obs, declared, charge_temporal, now)
                        };
                        // Independent spatial report clocks can change a
                        // dependency without changing the upper layer epoch.
                        // Combine only live cells, before adding repair cost.
                        if u.has_independent_spatial_costs() {
                            for (row, live) in resolved.iter_mut().zip(live_rates) {
                                for (cell, rate) in row.iter_mut().zip(live) {
                                    if rate != 0 {
                                        *cell = rate;
                                    }
                                }
                            }
                        }
                        // Go reserves the repair overhead on every allocator input of the track, so
                        // a protected ladder costs more than the encoder's media rate
                        // (`pkg/sfu/downtrack_fec.go:162-180`).
                        if let Some(mid) = d.mid {
                            for (spatial, percent) in
                                t.fec_overhead_percents(mid).into_iter().enumerate()
                            {
                                if percent == 0 {
                                    continue;
                                }
                                for temporal in resolved[spatial].iter_mut() {
                                    *temporal += *temporal * u64::from(percent) / 100;
                                }
                            }
                        }
                        cost_dbg.push((
                            allocator::spatial_costs(&obs.bitrates),
                            declared,
                            allocator::spatial_costs(&resolved),
                        ));
                        ladder_dbg.push(resolved);
                        slot_dbg.push((
                            d.mid.map(|mid| mid.to_string()).unwrap_or_default(),
                            d.spec.track_sid.to_string(),
                        ));
                        resolved
                    },
                    exempt,
                };
                // A rebuild before the first report must not turn a dry
                // subscription into a bandwidth pause or a probe candidate.
                if d.awaiting_initial_rate && constrained && live_rates == [[0; 4]; 3] {
                    track.max_spatial = INVALID_SPATIAL;
                    track.bitrates = [[0; 4]; 3];
                } else if await_sample(di) {
                    track.bitrates = [[0; 4]; 3];
                }
                if optimal_change(di) && !hold {
                    track.price_allocation(None);
                    // Go allocateTrack uses AllocateOptimal for unmanaged shares
                    // even while managed tracks are bandwidth constrained.
                    fixed_grants.push(track.optimal_grant(d.current));
                } else {
                    fixed_grants.extend(fixed_grant);
                    let retained = (use_current && !optimal_change(di)) || untouched(di);
                    track.price_allocation(retained.then_some((d.last_grant, d.last_requested_bps)));
                    // AllocateOptimal(hold=true) prices the best measured
                    // layer at or below the locked target, even if the
                    // target itself has no samples in this window.
                    if hold && !retained && track.recovery.is_some()
                        && let Some(target) = fixed_grant.filter(|g| g.valid())
                    {
                        let price = allocator::optimal_at(&track.bitrates, target).1;
                        track.bitrates[target.spatial as usize][target.temporal as usize] = price;
                    }
                }
                Some(track)
            })
            .collect();
        // Snapshot acceptance must use this cycle's subscription demand and
        // explicit override, rather than last cycle's now-obsolete controls.
        //
        // Go constrains layer choice by `committedChannelCapacity` in exactly one
        // place: `allocateAllTracks`, and `handleSignalAllocateAllTracks`
        // (streamallocator.go:690-698) skips that pass unless the allocator is
        // Deficient. Every other allocation is `allocateTrack`, whose first branch
        // (:935-943) hands the track `AllocateOptimal` with no capacity argument at
        // all as long as the state is Stable and the estimator is not in a
        // deficient congestion state (`isDeficientCongestionState` is `Congested`
        // only, :1470-1472). A committed capacity therefore gates *admission and
        // probing*, and binds the layer choice only while a track is already below
        // its desired layer or the channel is Congested. Constraining every pass
        // instead pinned a stalled subscriber to its congested-era layer for the
        // whole recovery window, because the climb out of a 120 kbps wall is
        // probe-limited while the estimator's own congestion state clears in one
        // REMB. An explicit operator override keeps its ceiling: upstream applies
        // it through the constrained pass (:846-850).
        // One channel-capacity authority for both surfaces. Go moves
        // `committedChannelCapacity` from exactly two observations — a finalized
        // non-congesting probe cluster, which may only raise it
        // (`streamallocator.go:758-761`), and the congested transition, which
        // replaces it (`:874-895`) — and the allocation pass reads that one field
        // back (`:1257-1277`) from inside the handler that just wrote it, so the
        // signal that publishes a measurement is also the pass that allocates
        // against it. Rust measures the same two events on two paths, the ported
        // estimator's own cluster commit (`probe_ping`, which reallocates in the
        // same pass) and the vendor-facing controller's id-scoped proof, so this
        // is where the controller's measurement merges into the single field
        // under Go's upward-only rule, and it must precede the read below.
        // Nothing else is published: the congested transition is already owned by
        // the estimator's state change, a receiver estimate or an expired
        // high-water mark has no writer in the pinned oracle, and an explicit
        // override lives in `overriddenChannelCapacity` instead
        // (`streamallocator.go:846-854`).
        if t.remote_feedback.is_none()
            && let Some(crate::probe_controller::CapacityCommit::ProbeFinalized(bps)) =
                t.probes.take_capacity_commit()
        {
            t.committed_channel_capacity_bps = t
                .committed_channel_capacity_bps
                .max(i64::try_from(bps).unwrap_or(i64::MAX));
        }
        let capacity = if !constrained {
            None
        } else if track_change {
            t.recovery_capacity()
        } else {
            t.capacity()
        };
        let optimal_pass = !use_current && !hold && capacity.is_none();
        if optimal_pass {
            for (&di, track) in video.iter().zip(&mut tracks) {
                if untouched(di) {
                    fixed_grants.push(downs.get(di).map_or(allocator::LayerGrant::PAUSED, |d| d.last_grant));
                    continue;
                }
                if !track.exempt {
                    track.price_optimal_temporal();
                }
                let current = downs.get(di).map_or(INVALID_SPATIAL, |d| d.current);
                fixed_grants.push(track.optimal_grant(current));
            }
        }
        // Unmuting can leave the same invalid grant but change its reason
        // from muted to bandwidth-paused. AllocateOptimal also commits a new
        // bandwidth request even when the share stays on the same layer.
        let recommit = |di: usize| matches!(pass, AllocationPass::Cooperative(changes, _)
            if matches!(changes.get(&di), Some(LayerChange::AwaitSample | LayerChange::Resume | LayerChange::Optimal)));
        let mut released = Vec::new();
        let committed_deficit = |index: usize, grant| {
            // AllocateOptimal never declares a bandwidth deficit just
            // because an enhancement layer has stopped sending.
            if optimal_pass || optimal_change(*video.get(index)?) {
                return Some(false);
            }
            let down = downs.get(*video.get(index)?)?;
            (use_current && !recommit(video[index]) && grant == down.last_grant).then_some(down.allocation_deficient)
        };
        if catch_up && let Some(budget) = t.recovery_capacity() {
            // The resolved ladder can still contain prices for inactive layers.
            // Preserve the actual inputs to AllocateNextHigher for Go comparisons.
            tracing::debug!(
                transport = %tid,
                budget,
                before = ?fixed_grants.iter().map(|g| (g.spatial, g.temporal)).collect::<Vec<_>>(),
                measured = ?tracks.iter().map(AllocTrack::recovery_rates).collect::<Vec<_>>(),
                limits = ?tracks.iter().map(|t| (t.max_spatial, t.max_temporal)).collect::<Vec<_>>(),
                "recovery allocation inputs"
            );
            allocator::catch_up_with_state(&tracks, &mut fixed_grants, budget, committed_deficit);
        }
        if let AllocationPass::Cooperative(changes, requests) = pass
            && let Some(budget) = t.recovery_capacity()
        {
            // Slab iteration keeps video sorted by index, but slot order
            // is unrelated to the order of subscription and layer events.
            for di in requests {
                let Ok(index) = video.binary_search(di) else { continue };
                let donors = match changes.get(di) {
                    Some(&LayerChange::Upgrade(target)) => allocator::cooperative_upgrade(
                        &tracks, &mut fixed_grants, index, budget, t.spec.allow_pause, target,
                    ),
                    Some(LayerChange::Resume) if !fixed_grants[index].valid() => {
                        allocator::cooperative_resume(
                            &tracks, &mut fixed_grants, index, budget, t.spec.allow_pause,
                        )
                    }
                    _ => continue,
                };
                // Go commits contributing tracks before handling the next
                // allocateTrack event. A dry donor can still be sending a
                // locked RID above its new cap. Replace its stale reservation
                // with that live cost before computing the next headroom.
                for peer in donors {
                    let track = &mut tracks[peer];
                    track.bitrates = track.recovery_rates();
                    if !released.contains(&peer) {
                        released.push(peer);
                    }
                    if track.cap().valid()
                        && let Some(d) = downs.get(video[peer])
                        && let Some(up) = ups.get(d.up)
                    {
                        fixed_grants[peer] = d.current_layer(up);
                    }
                }
            }
        }
        let committed_deficit = |index, grant| {
            if released.contains(&index) {
                None
            } else {
                committed_deficit(index, grant)
            }
        };
        let mut plan = if use_current || hold || optimal_pass {
            allocator::plan_for_grants(capacity, &tracks, audio_count, &fixed_grants)
        } else {
            allocator::plan_with_current_layers(
                capacity,
                &mut tracks,
                audio_count,
                t.spec.allow_pause,
                disable_unmanaged_estimation,
                |index| downs.get(video[index]).map_or(INVALID_SPATIAL, |d| d.current),
                |index| downs.get(video[index]).map_or(allocator::LayerGrant::PAUSED, |d| {
                    allocator::LayerGrant {
                        spatial: d.max_spatial,
                        temporal: i32::from(d.subscriber_temporal_limit),
                    }
                }),
            )
        };
        if !retain_grants
            && !hold
            && t.has_bwe
            && (t.remote_feedback.is_some()
                || t.send_side.as_ref().is_some_and(|s| s.probes_with_media()))
        {
            let demands: Vec<_> = video
                .iter()
                .zip(&tracks)
                .filter_map(|(di, track)| {
                    let down = downs.get(*di)?;
                    Some(crate::feedback::MediaDemand {
                        mid: down.mid?,
                        committed: use_current.then_some((down.last_grant, down.allocation_deficient)),
                        current: down.current_layer(ups.get(down.up)?),
                        desired: track.cap(),
                        priority: track.priority,
                        exempt: track.exempt,
                        rates: track.recovery_rates(),
                        recovery: track.recovery,
                    })
                })
                .collect();
            if demands.len() == plan.caps.len() {
                let grants: Vec<_> = (0..plan.caps.len()).map(|k| plan.grant(k)).collect();
                let grants = if let Some(remote) = &mut t.remote_feedback {
                    remote.media_caps(
                        &demands,
                        &grants,
                        connected && media_probe,
                        t.bw_override_bps > 0,
                        now,
                    )
                } else if let Some(send_side) = &mut t.send_side {
                    send_side.media_caps(&demands, &grants, connected, t.bw_override_bps > 0, now)
                } else {
                    grants
                };
                plan = allocator::plan_for_grants(capacity, &tracks, audio_count, &grants);
            }
        }
        let mut pending_layer = hold;
        t.probe_locks.clear();
        let probe = allocator::probe_with_state(&tracks, &plan, committed_deficit, |index, grant| {
            let Some(d) = downs.get(video[index]) else {
                return false;
            };
            let locked = ups.get(d.up).is_some_and(|up| d.grant_locked(grant, up));
            t.probe_locks.push((video[index], locked));
            pending_layer |= !locked;
            locked
        });
        let probe = probe.filter(|_| !hold);
        // Like maybeProbeWithPadding, price both the current usage and the
        // next transition at the due ping. Never commit a grant on a probe.
        if t.has_bwe && t.remote_feedback.is_none()
            && let Some(send_side) = &mut t.send_side
        {
            send_side.note_allocation(
                i64::try_from(plan.video_bps).unwrap_or(i64::MAX),
                probe.map(|candidate| candidate.delta),
            );
        }
        if pass == AllocationPass::PaddingProbe {
            if let Some(remote) = &mut t.remote_feedback {
                let mids = video.iter().filter_map(|di| downs.get(*di)?.mid).collect();
                remote.update_tracks(mids, plan.video_bps);
                if remote.maybe_start(
                    probe.map(|candidate| candidate.payload),
                    connected,
                    t.bw_override_bps > 0,
                    &mut t.rtc,
                    now,
                ) && !dirty.contains(&tid) {
                    dirty.push(tid);
                }
            }
            return;
        }
        let next_layer_wire_bps = probe.map(|candidate| candidate.wire_budget());
        let payload_demand = allocator::desired_usage(&tracks);
        let desired_wire = payload_demand.saturating_add(payload_demand.div_ceil(9));
        if t.remote_feedback.is_none() {
            // The vendor-facing controller mirrors that commit so its probe
            // gates read the same authority `Transport::capacity()` returns
            // (`streamallocator.go:1257-1277`).
            t.probes
                .sync_committed_capacity(t.capacity().unwrap_or_default());
            t.probes.prepare_admission(
                desired_wire,
                next_layer_wire_bps,
                (t.bw_override_bps > 0).then_some(t.bw_override_bps),
                connected,
            );
            if let Some(snapshot) = t.rtc.bwe().snapshot() {
                t.probes.observe_native(snapshot, now);
            }
        }
        t.allocated_bps = plan.allocated_bps;
        t.allocation_overshoot_bps = plan.overshoot_bps;
        // Go adjustState reads Forwarder.lastAllocation.IsDeficient. A rate
        // refresh or a failed boost can reprice a grant without committing
        // one. Losing a temporal sample must not reset BWE in that case.
        let deficient = |k: usize| {
            let grant = plan.grant(k);
            if let Some(deficient) = committed_deficit(k, grant) {
                return deficient;
            }
            !hold && allocator::is_deficient(&tracks[k], grant)
        };
        t.paused_video_tracks = (0..tracks.len())
            .filter(|&k| !plan.grant(k).valid() && deficient(k))
            .count();
        let was_deficient = t.allocator_deficient;
        t.allocator_deficient = (0..tracks.len()).any(deficient);
        if t.has_bwe && (was_deficient != t.allocator_deficient || t.allocator_ping_at.is_none()) {
            t.allocator_ping_at = Some(now + allocator_interval(t.allocator_deficient));
        }
        if was_deficient && !t.allocator_deficient {
            if let Some(send_side) = &mut t.send_side {
                send_side.reset_allocator(now);
                Self::cancel_probe_burst(&mut t.rtc, &mut t.native_padding_id, &mut t.native_probe_expiry);
                t.prober_deadline = None;
                t.rtc.bwe().cancel_validation(now);
            }
            if let Some(remote) = &mut t.remote_feedback {
                remote.reset_allocator(&mut t.rtc, now);
            }
        }
        let mut reacquire = Vec::new();
        if !retain_grants && tracks.len() == video.len() && !tracks.is_empty() {
            for (k, &di) in video.iter().enumerate() {
                let Some(d) = downs.get_mut(di) else { continue };
                if untouched(di) {
                    continue;
                }
                let hold = hold_track(di);
                let dry_fallback = !use_current && !hold && capacity.is_some()
                    && ups.get(d.up).is_some_and(|up| {
                        plan.commit_dry_target(k, &tracks[k], d.current_layer(up))
                    });
                let dry = released.contains(&k) || dry_fallback;
                let grant = plan.grant(k);
                let old_ceiling = d.spatial_ceiling();
                // Hold and budgeted grants must not start on an unpriced RID.
                d.allow_opportunistic_start = !hold && (capacity.is_none() || tracks[k].exempt);
                // A bitrate report can change the desired layer even when the
                // grant stays put. Account for temporal as well as spatial loss.
                if grant.valid() || !allocator::is_deficient(&tracks[k], grant) {
                    let distance = if d.pub_muted || tracks[k].max_spatial < 0 {
                        0.0
                    } else {
                        allocator::recovery_distance(&tracks[k], grant)
                    };
                    d.scorer.add_layer_distance(distance, now);
                }
                // Go AllocateNextHigher updates lastAllocation only on a
                // successful transition. Live rates still price the whole
                // plan, but cannot replace an untouched track's fallback.
                if use_current && !dry && !recommit(di) && grant == d.last_grant {
                    continue;
                }
                if await_sample(di) {
                    d.awaiting_initial_rate = true;
                } else if tracks[k].max_spatial >= 0 {
                    d.awaiting_initial_rate = false;
                }
                d.last_grant = grant;
                let deficient = !optimal_pass && allocator::is_deficient(&tracks[k], d.last_grant);
                d.allocation_deficient = !hold && deficient;
                d.last_requested_bps = if dry_fallback { 0 } else { tracks[k].cost(d.last_grant) };
                if tracks[k].max_spatial < 0 {
                    // Go reports mute instead of bandwidth starvation for this
                    // allocation. A hidden tile that rejected mute must still
                    // participate in bandwidth recovery.
                    if d.pub_muted || d.sub_muted {
                        d.bw_paused = false;
                        d.scorer.set_paused(false);
                    }
                    // Go resyncs every invalid allocation. A quality update
                    // can invalidate the target without a preceding PubMute.
                    if d.current >= 0 || d.target >= 0 {
                        d.stop_forwarding();
                    }
                    d.target = INVALID_SPATIAL;
                    d.next_pli_at = None;
                    continue;
                }
                let cap = d.last_grant.spatial;
                if cap < 0 {
                    // A bandwidth pause immediately lowers the Go downtrack score.
                    // Refresh subscription probes without waiting for the next window.
                    let before = d.scorer.score();
                    d.pause_video(deficient, events);
                    if d.negotiated && d.scorer.score() != before {
                        events.push(d.subscriber_quality_event());
                    }
                    continue;
                }
                let resumed = d.bw_paused;
                if resumed {
                    d.bw_paused = false;
                    d.scorer.set_paused(false);
                }
                // A cap at or above the desired layer does not constrain later
                // settings upgrades. Same rule per axis of the granted layer.
                // Once SVC has locked, Go AllocateOptimal follows the active
                // spatial target even on an unconstrained channel. A higher
                // decode target must wait for its own availability update.
                let locked_svc = d.current >= 0 && ups.get(d.up).is_some_and(|up| up.svc);
                d.alloc_cap = if (!hold && capacity.is_none() && !locked_svc)
                    || cap >= tracks[k].max_spatial
                {
                    MAX_SPATIAL
                } else {
                    cap
                };
                let temporal = plan.temporals[k];
                // AllocateOptimal permits opportunistic spatial acquisition,
                // but the temporal selector still follows the sampled target.
                d.alloc_temporal_cap = if (tracks[k].exempt || optimal_pass) && tracks[k].recovery.is_some() {
                    temporal.max(0) as u8
                } else if !hold && capacity.is_none()
                    || temporal >= tracks[k].max_temporal
                    || temporal >= crate::layers::MAX_TEMPORAL
                {
                    crate::layers::MAX_TEMPORAL as u8
                } else {
                    temporal.max(0) as u8
                };
                if dry {
                    // Keep the locked layer even if a stale tracker still
                    // advertises another RID. No new keyframe is needed.
                    d.target = cap;
                    d.update_dd_lock_timer(now);
                    continue;
                }
                // A committed allocation wakes Go's keyframe requester even
                // for the same pending RID. Restart the retry interval after
                // the request, leaving receiver-side PLI throttling intact.
                let pending_lock = t.connected && d.wants_keyframe();
                if pending_lock {
                    d.next_pli_at = None;
                }
                let awaiting_first_frame = t.connected && d.current < 0 && d.next_pli_at.is_none();
                // Go AllocateOptimal wakes the keyframe requester even when
                // the budget stays open. Tracker changes can move the PLI
                // destination independently of the opportunistic grant.
                if optimal_pass || optimal_change(di) || resumed || pending_lock
                    || old_ceiling != d.spatial_ceiling() || awaiting_first_frame
                {
                    reacquire.push(di);
                }
            }
            // A pure temporal allocation or recovery need not change the target.
            for &di in &video {
                if let Some(d) = downs.get(di)
                    && let Some(mid) = d.mid
                    && let Some(stream) = t.rtc.direct_api().stream_tx_by_mid(mid, None)
                {
                    stream.set_rtx_max_spatial(d.rtx_max_spatial());
                    stream.set_primary_padding_paused(d.primary_padding_paused());
                    if d.publisher_clock_paused() || d.sub_muted {
                        stream.pause_publisher_clock();
                    }
                }
            }
        }
        tracing::debug!(transport=%tid, capacity_bps=?t.capacity(), constrained_bps=?capacity,
            allocated_bps=plan.allocated_bps, video_budget_bps=?plan.video_budget_bps,
            caps=?plan.caps, temporals=?plan.temporals, slots=?slot_dbg,
            deficient=t.allocator_deficient, congested,
            next_probe_wire_bps=?next_layer_wire_bps,
            grants=?tracks.iter().enumerate().map(|(k, track)| {
                let grant = plan.grant(k);
                let deficient = video.get(k).and_then(|&di| downs.get(di))
                    .is_some_and(|d| d.allocation_deficient);
                (track.cost(grant), allocator::optimal(track).1, deficient)
            }).collect::<Vec<_>>(),
            costs=?cost_dbg, ladder=?ladder_dbg, "alloc cost sample");
        if let Some(remote) = &mut t.remote_feedback {
            let mids = video
                .iter()
                .filter_map(|di| downs.get(*di).and_then(|d| d.mid))
                .collect();
            remote.update_tracks(mids, plan.video_bps);
            if !connected || t.bw_override_bps > 0 {
                let stats = t.rtc.direct_api().remote_feedback_stats();
                remote.finish(&mut t.rtc, &stats, false, now);
            }
            if t.has_bwe {
                if !dirty.contains(&tid) {
                    dirty.push(tid);
                }
            }
        } else if t.has_bwe {
            // Inverse of the allocator's 10% wire reserve, rounded up: otherwise
            // a probe could stop 10% below the capacity needed for the next layer.
            let desired = desired_wire;
            t.probes.set_upgrade_goal(next_layer_wire_bps);
            t.probes.awaiting_layer = pending_layer && probe.is_none();
            let action = t.probes.tick(
                now,
                desired,
                plan.video_bps,
                (t.bw_override_bps > 0).then_some(t.bw_override_bps),
                connected,
                !video.is_empty() && t.paused_video_tracks == video.len(),
            );
            if action.cancel_validation && t.send_side.is_none() {
                t.rtc.bwe().cancel_validation(now);
            }
            if let Some(initial) = action.reset_bwe_to {
                t.rtc.bwe().reset(Bitrate::bps(initial));
            }
            if let Some(target) = action.start_validation_bps
                && t.send_side.is_none()
            {
                // P is the proof/admission floor; Q is bounded transport service only.
                let floor = Bitrate::bps(target);
                let id = t
                    .rtc
                    .bwe()
                    .start_validation_with_pacing(floor, floor * 1.2, now);
                t.probes.validation_started(id, now);
            }
            t.rtc
                .bwe()
                .set_desired_bitrate(Bitrate::bps(action.desired_bps));
            tracing::debug!(transport = %tid, native_estimate_bps = ?t.estimate_bps, capacity_bps = ?capacity, video_budget_bps = ?plan.video_budget_bps,
                next_layer_wire_bps = ?next_layer_wire_bps, desired_wire_bps = desired, caps = ?plan.caps, layer_costs = ?tracks,
                allocated_bps = plan.allocated_bps, overshoot_bps = plan.overshoot_bps,
                paused_tracks = t.paused_video_tracks, discovery_needed = action.discovery_needed, probe_target_bps = action.desired_bps,
                native_bwe = ?t.rtc.bwe().snapshot(), "subscriber allocation");
            if !dirty.contains(&tid) {
                dirty.push(tid);
            }
        }
        for di in reacquire {
            self.refresh_subscription_target(di, now);
        }
    }

    // ------------------------------------------------------------------
    // speakers & quality
    // ------------------------------------------------------------------

    pub(crate) fn emit_audio_levels(&mut self, now: Instant) {
        let mut out: Vec<CoreAudioLevel> = Vec::new();
        for (ui, u) in self.ups.iter_mut() {
            // MediaTrackReceiver.GetAudioLevel reads only ActiveReceiver.
            // Aggregate across microphones, not alternate codecs of one track.
            if self.up_by_sid.get(&u.sid) != Some(&ui) {
                continue;
            }
            let Some(al) = u.audio_level.as_mut() else {
                continue;
            };
            let (level, active) = al.level(now);
            u.emit_microphone_change(&mut self.events, now);
            let level = if active { level } else { 0.0 };
            match out.iter_mut().find(|e| e.participant == u.publisher) {
                Some(e) => {
                    if active && (!e.active || level > e.level) {
                        e.level = level;
                        e.active = true;
                    }
                }
                None => out.push(CoreAudioLevel {
                    participant: u.publisher.clone(),
                    level,
                    active,
                }),
            }
        }
        if !out.is_empty() {
            self.events.push(MediaEvent::AudioLevels(out));
        }
    }

    pub(crate) fn emit_quality(&mut self, now: Instant) {
        // Keep the direction and SID so the room can exclude a retired
        // track from a subscription probe between two scoring windows.
        let mut samples = Vec::new();
        let mut record = |participant: &ParticipantSid, track, score| {
            samples.push(quality_sample(participant, track, score));
        };
        let Self {
            ups,
            downs,
            up_by_sid,
            ..
        } = self;
        for (ui, u) in ups.iter_mut() {
            // Each Go WebRTCReceiver runs ConnectionStats independently.
            // Keep alternate codecs' packet baselines and smoothing current,
            // but expose only MediaTrack.ActiveReceiver to the room.
            let s = u.update_ingress_quality(now);
            if up_by_sid.get(&u.sid) != Some(&ui) {
                continue;
            }
            record(&u.publisher, QualityTrack::Published(u.sid.clone()), s);
        }
        for (_, d) in downs.iter_mut() {
            if !d.negotiated {
                continue;
            }
            let s = d.feedback.update(&mut d.scorer, now);
            record(
                &d.spec.subscriber,
                QualityTrack::Subscribed(d.spec.track_sid.clone()),
                s,
            );
        }
        // An empty window still probes all active participants.
        self.events.push(MediaEvent::Quality(samples));
    }

    pub(crate) fn on_ingress_stats(
        &mut self,
        tid: TransportId,
        s: MediaIngressStats,
        _now: Instant,
    ) {
        let Some(&ui) = self.up_by_mid.get(&(tid, s.mid)) else {
            return;
        };
        let Some(u) = self.ups.get_mut(ui) else {
            return;
        };
        // A queued snapshot may predate a restart on the same SSRC.
        let Some(t) = self.transports.get_mut(&tid) else { return };
        // SDP may have changed while the stats event waited for delivery.
        if s.primary_expected == 0
            || t.remote_info.get(&s.mid).is_some_and(|info| !info.accepts_source(s.primary_ssrc, s.rid))
            || t.rtc.direct_api().stream_rx(&s.primary_ssrc.into()).is_none_or(|stream| {
                stream.receive_source_id() != s.primary_source_id
                    || stream.mid() != s.mid || stream.rid() != s.rid
            })
        {
            return;
        }
        u.observe_ingress_stats(
            s.rid,
            s.primary_source_id,
            s.primary_expected,
            s.primary_received,
            s.primary_padding,
        );
    }

    pub(crate) fn on_egress_stats(&mut self, tid: TransportId, s: MediaEgressStats, _now: Instant) {
        let Some(&di) = self.down_by_mid.get(&(tid, s.mid)) else {
            return;
        };
        let Some(d) = self.downs.get_mut(di) else {
            return;
        };
        // A queued stats event may outlive a MID binding. Check the native
        // lifetime just as we do for immediate receiver-report feedback.
        if !d.bound_emitted || d.transport != Some(tid) || d.mid != Some(s.mid) {
            return;
        }
        let Some(t) = self.transports.get_mut(&tid) else {
            return;
        };
        if t.rtc.direct_api().stream_tx_by_mid(s.mid, s.rid)
            .is_none_or(|stream| stream.receiver_report_source_id() != s.report_source_id)
        {
            return;
        }
        if d.rr_source_id != Some(s.report_source_id) {
            d.reset_report_source(Some(s.report_source_id));
        }
        let delta = s.primary_packets.saturating_sub(d.egress_packets);
        d.egress_packets = s.primary_packets;
        self.io.nacks += s.nacks.saturating_sub(d.egress_nacks);
        d.egress_nacks = s.nacks;
        d.feedback.observe_local_range(s.primary_range);
        d.feedback.observe(delta, s.quality_report, s.repair_delta);
    }
}

fn h26x_recovery_key(ext: &str0m::rtp::ExtensionValues) -> bool {
    ext.user_values.get::<str0m::FecKeyFrame>().is_some()
        || ext.user_values.get::<str0m::rtp::FrameUserExtensions>().is_some_and(|packets| {
            packets.0.iter().any(|values| values.get::<str0m::FecKeyFrame>().is_some())
        })
}

#[test]
fn h26x_recovery_uses_parameter_sets_even_before_the_final_rtp_fragment() {
    use str0m::{format::Codec, rtp::VideoAdmission};
    for (codec, parameter, idr) in [
        (Codec::H264, [0x67, 1], [0x65, 1]),
        (Codec::H265, [0x42, 1], [0x26, 1]),
    ] {
        let mut admission = crate::av1::Admission::default();
        let mut packet = |payload: &[u8]| {
            let mut header = str0m::rtp::RtpHeader::default();
            assert!(admission.admit(codec, &mut header, payload, None));
            header.ext_vals
        };
        let mut frame = packet(&idr);
        assert!(!h26x_recovery_key(&frame));
        let first = packet(&parameter);
        assert!(h26x_recovery_key(&first));
        frame.user_values.set(str0m::rtp::FrameUserExtensions(vec![first.user_values]));
        assert!(h26x_recovery_key(&frame));
    }
}
