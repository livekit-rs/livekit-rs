// Copyright 2026 livekit-rs contributors. Apache-2.0.
//! Per-stream downstream FlexFEC-03 send state: the sender-side encoder a negotiated repair pair
//! belongs to, the subscriber's requested protection, and the loss aggregation an adaptive
//! protection reads (SPEC-0079 U1d).
//!
//! Go keeps this on the `DownTrack`: the encoder is created at bind
//! (`pkg/sfu/downtrack_fec.go:29-52`), its protection comes from the subscriber's
//! `FECProtection` setting (`downtrack_fec.go:186-212`), the pacer hands it every primary media
//! packet after writing it (`pkg/sfu/pacer/base.go:84-136`) and reception reports of the media SSRC
//! feed a per-track `LossAggregator` (`pkg/sfu/downtrack.go:2192-2205`). The Rust media engine owns
//! neither the write nor the RTCP parse — str0m does — so the send path exposes the cleartext wire
//! of each outbound packet through [`str0m::Rtc::take_fec_send_samples`] and this module turns those
//! samples into repair packets that go back in through [`str0m::Rtc::push_fec_repairs`].
//!
//! [`crate::flexfec_tx`] deliberately stays free of str0m types, so the wiring lives here.

use std::collections::{HashMap, VecDeque};

use str0m::FecSendSample;

use crate::flexfec::zero_extensions_with;
use crate::flexfec_tx::{
    EncoderState, FecEncoder, LossAggregator, NetworkStats, OverheadEstimate, Protection,
    ProtectionMode, RtpHeader,
};

/// How many packet timestamps a flow remembers for the key-frame flag of a frame. Go reads
/// `IsKeyFrame` off the packet it forwards (`pkg/sfu/downtrack.go:1140`); str0m assigns the sequence
/// numbers inside the send stream, so the correlation here is by RTP timestamp, which every packet
/// of one frame shares.
const MAX_TRACKED_FRAME_TIMESTAMPS: usize = 512;

/// What a negotiated pair says about the stream it protects, resolved from the sections this
/// server sent and the peer answered.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct FecSendCfg {
    /// The media SSRC this server sends, i.e. Go's `d.ssrc`.
    pub(crate) media: u32,
    /// The repair SSRC the pair was declared with, i.e. Go's `t.SSRCForwardErrorCorrection()`.
    pub(crate) repair: u32,
    /// The negotiated flexfec-03 payload type, i.e. `codec.PayloadType` in
    /// `downtrack_fec.go:38-40`.
    pub(crate) payload_type: u8,
    /// The negotiated abs-send-time id of the sending m-line, or 0 when the sender does not write
    /// it. Go inherits `p.AbsSendTimeExtID` onto the repair packet
    /// (`pkg/sfu/pacer/base.go:106`), so the reservation follows the media.
    pub(crate) abs_send_time_ext_id: u8,
    /// Space to reserve for TWCC on repair packets, including the value
    /// Pion adds after pacing in interceptor mode.
    pub(crate) twcc_ext_id: u8,
    /// Always clear the negotiated TWCC field before computing parity,
    /// even if the pacer does not stamp the sequence itself.
    pub(crate) fec_twcc_ext_id: u8,
}

impl FecSendCfg {
    pub(crate) fn with_timing(mut self, mode: rtc_core::config::FeedbackMode, ast: u8, twcc: u8) -> Self {
        self.abs_send_time_ext_id = if mode.sends_abs_time() { ast } else { 0 };
        self.twcc_ext_id = if mode.sends_transport_cc() { twcc } else { 0 };
        self.fec_twcc_ext_id = twcc;
        self
    }
}

/// Repairs a transport actually handed to the send path, i.e. the arguments Go's
/// `OnFECSent` sink receives (`pkg/rtc/subscribedtrack.go:173` ->
/// `pkg/telemetry/prometheus/packets.go:293-301`). The byte count is the RTP payload, not the
/// datagram, exactly as `(*Encoder).RecordSent` passes it to `onSent`
/// (`pkg/sfu/flexfec/encoder.go:395-415`).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct FecSendStats {
    pub(crate) packets_sent: u64,
    pub(crate) bytes_sent: u64,
}

impl std::ops::AddAssign for FecSendStats {
    fn add_assign(&mut self, rhs: Self) {
        self.packets_sent += rhs.packets_sent;
        self.bytes_sent += rhs.bytes_sent;
    }
}

/// One protected down track's send-side FlexFEC state.
pub(crate) struct FecSendFlow {
    cfg: FecSendCfg,
    encoder: FecEncoder,
    /// Go: `d.fecLoss` (`downtrack.go:2192-2205`), which turns cumulative counters into the
    /// per-interval fraction that adaptive protection reads.
    loss: LossAggregator,
    /// Go: `d.fecProtection` — kept even while no encoder exists, so a repeated setting is a no-op.
    protection: Protection,
    /// `timestamp -> IsKeyFrame` of the frames this flow forwarded.
    key_frames: HashMap<u32, bool>,
    key_order: VecDeque<u32>,
    /// Whether the overhead a listener was last told about differs from the current estimate by
    /// enough to re-run allocation (`downtrack_fec.go:112-118`).
    notified: OverheadEstimate,
    /// A pending `OnSubscriptionChanged` that the transport has not folded up yet.
    alloc_due: bool,
}

impl FecSendFlow {
    /// Go: `bindFEC` — a new encoder for the pair, seeded with the state the previous binding of
    /// this track saved, with the track's current protection and forwarded layer applied. `loss` is
    /// the track's own aggregator, which Go keeps on the `DownTrack` across `bindFEC`
    /// (`pkg/sfu/downtrack.go:297`, `downtrack_fec.go:31-51`) rather than restarting it.
    pub(crate) fn new(
        cfg: FecSendCfg,
        seed: Option<EncoderState>,
        loss: LossAggregator,
        protection: Protection,
        measurement_layer: i32,
        now_ns: i64,
    ) -> Self {
        let mut encoder = FecEncoder::new(
            cfg.payload_type,
            cfg.repair,
            FecEncoder::random_initial_sequence_number(),
            // Go wires the sink unconditionally for every subscriber track
            // (`pkg/rtc/subscribedtrack.go:173` -> `downtrack_fec.go:37`), so a bound encoder
            // always reports its repairs; `livekit_fec_{total,bytes}{direction="outgoing"}`
            // consume them.
            true,
            now_ns,
        );
        if let Some(state) = seed {
            encoder.seed_state(state);
        }
        encoder.set_protection(protection);
        encoder.set_measurement_layer(measurement_layer);
        let notified = encoder.overhead();
        Self {
            cfg,
            encoder,
            loss,
            protection,
            key_frames: HashMap::new(),
            key_order: VecDeque::new(),
            notified,
            alloc_due: false,
        }
    }

    pub(crate) fn cfg(&self) -> &FecSendCfg {
        &self.cfg
    }

    #[cfg(test)]
    pub(crate) fn protection(&self) -> Protection {
        self.protection
    }

    /// Go: `DownTrack.SetFECProtection` (`downtrack_fec.go:216-240`). Reports whether the
    /// *stored* protection changed, which is what a re-allocation is keyed on.
    pub(crate) fn set_protection(&mut self, protection: Protection) -> bool {
        if self.protection == protection {
            return false;
        }
        self.protection = protection;
        self.encoder.set_protection(protection);
        if !self.enabled() {
            self.key_frames.clear();
            self.key_order.clear();
        }
        self.notified = self.encoder.overhead();
        true
    }

    /// Remember that the frame with `timestamp` is a key frame, as the forwarding pass knows it.
    pub(crate) fn note_frame(&mut self, timestamp: u32, key: bool) {
        if !self.enabled() {
            return;
        }
        // Match Go Encoder.encode's frameKey latch even if several
        // fragments are queued before the pacer reads their timestamp.
        if let Some(known) = self.key_frames.get_mut(&timestamp) {
            *known |= key;
            return;
        }
        self.key_frames.insert(timestamp, key);
        self.key_order.push_back(timestamp);
        if self.key_order.len() > MAX_TRACKED_FRAME_TIMESTAMPS {
            if let Some(oldest) = self.key_order.pop_front() {
                self.key_frames.remove(&oldest);
            }
        }
    }

    /// Whether outbound media of this flow has to be protected at all. Go hands the pacer the
    /// encoder only when it is enabled (`downtrack.go:1139` -> `downtrack_fec.go:59-66`), so a
    /// disabled flow never sees media: no repairs, no overhead measurement, no group storage.
    pub(crate) fn enabled(&self) -> bool {
        self.encoder.enabled()
    }

    /// Protect the media str0m wrote since the last call and return the repair packets to send,
    /// in the order Go's pacer writes them.
    ///
    /// Each sample is offered as the *cleartext wire* it left as, with the sender's own mutable
    /// extension values zeroed first: libwebrtc generates protection before the sender fills
    /// abs-send-time and the transport-wide sequence number in, and a receiver zeroes both before
    /// recovery, so protecting them as zeros is what makes a recovered packet byte-identical to the
    /// original (`pkg/sfu/pacer/base.go:92-105`).
    pub(crate) fn encode(&mut self, samples: &[FecSendSample], now_ns: i64) -> Vec<Vec<u8>> {
        if !self.enabled() {
            return Vec::new();
        }
        let mut out = Vec::new();
        for sample in samples {
            if *sample.ssrc != self.cfg.media {
                continue;
            }
            let Some((wire, timing)) = cleared_media(sample, &self.cfg) else {
                continue;
            };
            let timestamp = u32::from_be_bytes([
                wire.get(4).copied().unwrap_or(0),
                wire.get(5).copied().unwrap_or(0),
                wire.get(6).copied().unwrap_or(0),
                wire.get(7).copied().unwrap_or(0),
            ]);
            // Go carries the key flag on the packet. Retire our timestamp
            // correlation on the marker so a later frame cannot inherit it.
            let key = if wire[1] & 0x80 != 0 {
                let key = self.key_frames.remove(&timestamp);
                if key.is_some()
                    && let Some(index) = self.key_order.iter().position(|&ts| ts == timestamp)
                {
                    self.key_order.remove(index);
                }
                key
            } else {
                self.key_frames.get(&timestamp).copied()
            }
            .unwrap_or(false);
            for repair in self.encoder.encode_at(now_ns, &wire, key) {
                let stamped = reserve_extensions(&repair.wire, &timing);
                out.push(stamped);
            }
        }
        out
    }

    /// The pacer accounts for successful writes together after sending a repair group.
    pub(crate) fn record_sent(
        &mut self,
        now_ns: i64,
        count: usize,
        payload_bytes: usize,
        rtp_bytes: usize,
        sent: &mut FecSendStats,
    ) {
        if let Some((packets, bytes)) =
            self.encoder.record_sent_at(now_ns, count, payload_bytes, rtp_bytes)
        {
            sent.packets_sent += packets as u64;
            sent.bytes_sent += bytes as u64;
        }
        if count != 0 {
            self.overhead_changed();
        }
    }

    /// In encoder-only tests the in-memory sink accepts every generated packet.
    #[cfg(test)]
    pub(crate) fn protect(
        &mut self,
        samples: &[FecSendSample],
        now_ns: i64,
        sent: &mut FecSendStats,
    ) -> Vec<Vec<u8>> {
        let out = self.encode(samples, now_ns);
        let bytes = out.iter().map(Vec::len).sum();
        let payload = out
            .iter()
            .map(|wire| wire.len() - RtpHeader::unmarshal(wire).unwrap().consumed)
            .sum();
        self.record_sent(now_ns, out.len(), payload, bytes, sent);
        out
    }

    /// Go: `d.fecLoss.Update` then `onFECReceiverReport` (`downtrack.go:2192-2205`,
    /// `downtrack_fec.go:249-262`). Returns whether the allocation-relevant overhead moved.
    pub(crate) fn on_receiver_report(
        &mut self,
        extended_highest: u32,
        cumulative_lost: u32,
        rtt_ns: i64,
        width: u32,
        height: u32,
        now_ns: i64,
    ) -> bool {
        let Some(fraction_lost) = self.loss.update(extended_highest, cumulative_lost) else {
            return false;
        };
        self.encoder.on_receiver_report_at(
            now_ns,
            &NetworkStats::from_rtt_ns(fraction_lost, rtt_ns, width, height),
        );
        self.overhead_changed()
    }

    /// Go: `maybeNotifyFECOverhead` (`downtrack_fec.go:121-137`) — a layer change, or a percent
    /// that moved by at least `fecOverheadNotifyThreshold` points, or turning on or off.
    fn overhead_changed(&mut self) -> bool {
        let overhead = self.encoder.overhead();
        let changed = overhead.layer != self.notified.layer
            || overhead_percent_changed(
                self.notified.configured_percent,
                overhead.configured_percent,
            )
            || overhead_percent_changed(self.notified.layer_percent, overhead.layer_percent);
        if changed {
            self.notified = overhead;
            self.alloc_due = true;
        }
        changed
    }

    /// Whether the reserved repair overhead moved since the last take, i.e. whether Go would have
    /// called `OnSubscriptionChanged` (`pkg/sfu/downtrack_fec.go:135-137`).
    pub(crate) fn take_alloc_due(&mut self) -> bool {
        std::mem::take(&mut self.alloc_due)
    }

    /// Go: `setFECNotifiedOverhead` — a change that is applied directly rather than re-detected
    /// (`downtrack_fec.go:45`, `:100-106`). Bind already applies it, so only the tests call it.
    #[cfg(test)]
    pub(crate) fn reset_notified_overhead(&mut self) {
        self.notified = self.encoder.overhead();
    }

    #[cfg(test)]
    pub(crate) fn overhead(&self) -> OverheadEstimate {
        self.encoder.overhead()
    }

    /// Go: `encoder.Overhead().PercentForLayer(spatial)` inside
    /// `getLayeredBitrateWithFEC` (`downtrack_fec.go:143-160`).
    pub(crate) fn percent_for_layer(&self, layer: i32) -> u32 {
        self.encoder.overhead().percent_for_layer(layer)
    }

    /// Go: `(*Encoder).SelEncoderAdaptiveFactors` — the Q8 ratios the reception-report estimate settled
    /// on, which in `Adaptive` mode decide whether a group gets a repair at all
    /// (`protection.go:148-150`: zero loss means zero protection).
    #[cfg(test)]
    pub(crate) fn adaptive_factors(&self) -> (u8, u8) {
        self.encoder.adaptive_factors()
    }

    /// Go: `setFECMeasurementLayer` — attribute the overhead of the layer now forwarded.
    pub(crate) fn set_measurement_layer(&mut self, layer: i32) -> bool {
        self.encoder.set_measurement_layer(layer);
        self.overhead_changed()
    }

    /// Go: `(*Encoder).GetState` (`downtrack_fec.go:80-88`). `close` saves the same bytes for the
    /// next bind, so this read-only form is only used by the tests.
    #[cfg(test)]
    pub(crate) fn state(&self) -> EncoderState {
        self.encoder.get_state()
    }

    /// Go: `closeFECLocked` — `Close` first so queued media cannot advance the saved sequence.
    pub(crate) fn close(&mut self) -> EncoderState {
        self.encoder.close();
        self.encoder.get_state()
    }

    /// The track's loss aggregation window, which outlives this binding: Go's `d.fecLoss` stays on
    /// the `DownTrack` while `bindFEC` replaces the encoder and its filters
    /// (`pkg/sfu/downtrack_fec.go:31-51`).
    pub(crate) fn loss(&self) -> LossAggregator {
        self.loss
    }
}

/// Go: `fecOverheadChanged` (`downtrack_fec.go:139-146`).
fn overhead_percent_changed(from: u32, to: u32) -> bool {
    if (from == 0) != (to == 0) {
        return true;
    }
    from.max(to) - from.min(to) >= crate::flexfec_tx::FEC_OVERHEAD_NOTIFY_THRESHOLD
}

/// The media header as the encoder must see it: the same bytes that went out, with the mutable
/// extension values cleared in place. `None` when the sample is too short to carry a header, which
/// str0m cannot produce.
fn cleared_media(sample: &FecSendSample, cfg: &FecSendCfg) -> Option<(Vec<u8>, FecSendCfg)> {
    if sample.wire.len() < 12 {
        return None;
    }
    let mut wire = sample.wire.clone();
    let ids = [
        cfg.abs_send_time_ext_id,
        cfg.twcc_ext_id,
        cfg.fec_twcc_ext_id,
    ];
    // Estimation can change after binding. Inherit only the timing fields
    // present on the packet that triggered repair, without resetting the encoder.
    let mut timing = *cfg;
    timing.abs_send_time_ext_id = 0;
    timing.twcc_ext_id = 0;
    zero_extensions_with(&mut wire, &ids, |id| {
        if id == cfg.abs_send_time_ext_id {
            timing.abs_send_time_ext_id = id;
        }
        if id == cfg.twcc_ext_id {
            timing.twcc_ext_id = id;
        }
    });
    Some((wire, timing))
}

/// Go: the pacer re-adds the abs-send-time and transport-wide-cc entries to each repair packet
/// before writing it, with zero values that the sender then patches
/// (`pkg/sfu/pacer/base.go:105-115`). The reservation happens here because the repair bytes are
/// built by the encoder, which knows nothing about the sender's extensions; the values are stamped
/// by str0m's send path, which owns the transport-wide counter and the send time.
fn reserve_extensions(wire: &[u8], cfg: &FecSendCfg) -> Vec<u8> {
    let Some(mut header) = RtpHeader::unmarshal(wire) else {
        return wire.to_vec();
    };
    let payload = &wire[header.consumed.min(wire.len())..];
    if cfg.abs_send_time_ext_id != 0 {
        header.set_extension(cfg.abs_send_time_ext_id, &[0, 0, 0]);
    }
    if cfg.twcc_ext_id != 0 {
        header.set_extension(cfg.twcc_ext_id, &[0, 0]);
    }
    let mut out = header.marshal();
    out.extend_from_slice(payload);
    out
}

/// Go: `fecProtectionFromProto` (`downtrack_fec.go:171-190`) — the subscriber's `FECProtection`
/// message mapped onto encoder protection. A nil message and an unknown mode both disable, and an
/// unknown level is treated as `FEC_LEVEL_UNSPECIFIED`.
pub(crate) fn protection_from_proto(mode: i32, level: i32) -> Protection {
    // livekit.FECProtectionMode: ADAPTIVE=1, FIXED=2, MINIMUM=3. An unset or unknown mode is Go's
    // `default` arm, which returns the zero Protection rather than a factor-less disabled one.
    let mode = match mode {
        1 => {
            return Protection {
                mode: ProtectionMode::Adaptive,
                factor: 0,
            };
        }
        2 => ProtectionMode::Fixed,
        3 => ProtectionMode::Minimum,
        _ => return Protection::default(),
    };
    // livekit.FECProtectionLevel: UNSPECIFIED=0, LOW=1, MEDIUM=2, HIGH=3 (`fecLevelPercent`).
    let percent = match level {
        0 | 1 => 15,
        2 => 25,
        3 => 35,
        _ => 15,
    };
    Protection {
        mode,
        factor: crate::flexfec_tx::protection_factor_from_percent(percent),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cfg() -> FecSendCfg {
        FecSendCfg {
            media: 1001,
            repair: 5000,
            payload_type: 115,
            abs_send_time_ext_id: 4,
            twcc_ext_id: 3,
            fec_twcc_ext_id: 3,
        }
    }

    /// A media packet with the one-byte extension block a str0m sender writes: transport-wide-cc
    /// (id 3, two bytes) then abs-send-time (id 4, three bytes), then one padding byte.
    fn media(seq: u16, ts: u32, marker: bool, payload: &[u8]) -> FecSendSample {
        let mut wire = vec![
            0b1001_0000,
            if marker { 0x80 | 98 } else { 98 },
            (seq >> 8) as u8,
            seq as u8,
            (ts >> 24) as u8,
            (ts >> 16) as u8,
            (ts >> 8) as u8,
            ts as u8,
            0,
            0,
            3,
            233,
            0xbe,
            0xde,
            0,
            2,
            (3 << 4) | 1,
            0x11,
            0x22,
            (4 << 4) | 2,
            0xaa,
            0xbb,
            0xcc,
            0,
        ];
        wire.extend_from_slice(payload);
        FecSendSample {
            ssrc: 1001u32.into(),
            seq,
            wire,
        }
    }

    fn fixed(flow: &mut FecSendFlow) {
        flow.set_protection(Protection {
            mode: ProtectionMode::Fixed,
            factor: 255,
        });
    }

    /// A disabled flow is not offered media at all, which is how Go keeps the default
    /// "no protection" track from taking the encoder lock (`downtrack_fec.go:59-66`).
    #[test]
    fn a_disabled_flow_protects_nothing() {
        let mut flow = FecSendFlow::new(cfg(), None, LossAggregator::default(), Protection::default(), 0, 0);
        assert!(!flow.enabled());
        let drive = [media(1, 1000, true, b"abc"), media(2, 1000, true, b"def")];
        assert!(
            flow.protect(&drive, 0, &mut FecSendStats::default())
                .is_empty()
        );
        assert!(
            flow.set_protection(Protection {
                mode: ProtectionMode::Adaptive,
                factor: 0
            }),
            "a setting the subscriber asked for must be applied"
        );
        assert!(
            flow.enabled(),
            "adaptive protection is enabled without a factor"
        );
    }

    #[test]
    fn set_protection_reports_only_a_real_change() {
        let mut flow = FecSendFlow::new(cfg(), None, LossAggregator::default(), Protection::default(), 0, 0);
        let want = Protection {
            mode: ProtectionMode::Adaptive,
            factor: 0,
        };
        assert!(flow.set_protection(want));
        assert!(!flow.set_protection(want), "the same setting is a no-op");
        assert_eq!(flow.protection(), want);
    }

    #[test]
    fn disabled_frames_do_not_mark_reused_timestamps_as_keyframes() {
        let mut flow = FecSendFlow::new(cfg(), None, LossAggregator::default(), Protection::default(), 0, 0);
        fixed(&mut flow);
        flow.note_frame(1000, true);
        flow.set_protection(Protection::default());
        flow.note_frame(4000, true);
        fixed(&mut flow);
        for (seq, timestamp) in [(1, 1000), (2, 4000)] {
            flow.note_frame(timestamp, false);
            let _ = flow.encode(&[media(seq, timestamp, true, &[1; 400])], 0);
            assert_eq!(flow.encoder.frame(), (timestamp, false));
        }
    }

    #[test]
    fn completed_key_frame_does_not_mark_a_later_packet_with_reused_timestamp() {
        let mut flow = FecSendFlow::new(cfg(), None, LossAggregator::default(), Protection::default(), 0, 0);
        fixed(&mut flow);
        for (seq, timestamp, key) in [(1, 1000, true), (2, 4000, false), (3, 1000, false)] {
            flow.note_frame(timestamp, key);
            let _ = flow.encode(&[media(seq, timestamp, true, &[1; 400])], 0);
            assert_eq!(flow.encoder.frame(), (timestamp, key));
        }
        assert!(flow.key_order.is_empty());
        assert!(flow.key_frames.is_empty());
    }

    #[test]
    fn queued_keyframe_fragments_keep_the_start_flag_until_the_next_frame() {
        let mut flow = FecSendFlow::new(cfg(), None, LossAggregator::default(), Protection::default(), 0, 0);
        fixed(&mut flow);
        // Packet forwarding can queue the continuation before the pacer
        // drains the start packet. Only the start identifies the keyframe.
        flow.note_frame(1000, true);
        flow.note_frame(1000, false);
        flow.note_frame(4000, false);
        let frame = [media(1, 1000, false, &[1; 400]), media(2, 1000, true, &[2; 400])];
        let _ = flow.encode(&frame, 0);
        assert_eq!(flow.encoder.frame(), (1000, true));
        let _ = flow.encode(&[media(3, 4000, true, &[3; 400])], 33_000_000);
        assert_eq!(flow.encoder.frame(), (4000, false));
    }

    #[test]
    fn repair_timing_follows_media_feedback_mode() {
        use rtc_core::config::FeedbackMode::*;
        for (mode, ast, twcc) in [
            (InterceptorEstimate, true, true),
            (NativeSendSide, false, true),
            (ReceiverEstimate, true, false),
        ] {
            let cfg = cfg().with_timing(mode, 4, 3);
            let mut packet = media(1, 1000, true, &[1; 400]);
            if !ast {
                packet.wire[19..24].fill(0);
            }
            if !twcc {
                packet.wire[16..24].copy_from_slice(&[0x42, 1, 2, 3, 0, 0, 0, 0]);
            }
            if !ast || !twcc {
                packet.wire[15] = 1;
                packet.wire.drain(20..24);
            }
            let (cleared, _) = cleared_media(&packet, &cfg).unwrap();
            if twcc {
                assert_eq!(&cleared[17..19], &[0; 2], "{mode:?}");
            }
            if ast {
                let start = if twcc { 20 } else { 17 };
                assert_eq!(&cleared[start..start + 3], &[0; 3], "{mode:?}");
            }
            let mut flow = FecSendFlow::new(cfg, None, LossAggregator::default(), Protection::default(), 0, 0);
            fixed(&mut flow);
            flow.note_frame(1000, true);
            let repairs = flow.encode(&[packet], 0);
            let header = RtpHeader::unmarshal(&repairs[0]).unwrap();
            assert_eq!(header.extensions.iter().any(|e| e.0 == 4), ast, "{mode:?}");
            assert_eq!(header.extensions.iter().any(|e| e.0 == 3), twcc, "{mode:?}");

            // Withhold the only member and recover it entirely from parity.
            let mut decoder = crate::flexfec::FlexFecDecoder::new(cfg.repair, cfg.media, vec![3, 4]);
            let (head, body) = repairs[0].split_at(header.marshal_size());
            let recovered = decoder.decode_fec(head, body, &mut |_: u16, _: &mut [u8]| None);
            assert_eq!(recovered.len(), 1, "{mode:?}");
            assert_eq!(recovered[0].wire(), cleared, "{mode:?}");
        }
    }

    #[test]
    fn repair_timing_tracks_estimation_changes_without_rebinding() {
        let mut flow = FecSendFlow::new(cfg(), None, LossAggregator::default(), Protection::default(), 0, 0);
        fixed(&mut flow);
        for (index, estimated) in [true, false, true].into_iter().enumerate() {
            let ts = 1000 + index as u32 * 3000;
            flow.note_frame(ts, true);
            let mut packet = media(index as u16 + 1, ts, true, &[1; 400]);
            if !estimated {
                // Remove the two timing entries, retaining an unrelated extension.
                packet.wire[16..24].copy_from_slice(&[0x50, 1, 0, 0, 0, 0, 0, 0]);
            }
            let repairs = flow.encode(&[packet], index as i64 * 33_000_000);
            assert_eq!(repairs.len(), 1);
            let header = RtpHeader::unmarshal(&repairs[0]).unwrap();
            assert_eq!(header.extensions.len(), if estimated { 2 } else { 0 });
        }
    }

    /// The repairs of a protected frame leave as complete packets whose header carries the two
    /// reserved entries in pion's order, so the sender can patch the values without moving bytes.
    #[test]
    fn a_repair_carries_the_reserved_sender_extensions() {
        let mut flow = FecSendFlow::new(cfg(), None, LossAggregator::default(), Protection::default(), 0, 0);
        fixed(&mut flow);
        let seed = flow.state();
        flow.note_frame(1000, true);
        let drive = [
            media(1, 1000, false, &[1u8; 400]),
            media(2, 1000, false, &[2u8; 400]),
            media(3, 1000, true, &[3u8; 400]),
        ];
        let mut sent = FecSendStats::default();
        let repairs = flow.protect(&drive, 0, &mut sent);
        // numRepair = max(1, (3*255+128)>>8) = 3 for a three packet block at 100 %.
        assert_eq!(repairs.len(), 3, "a three packet block at factor 255");
        for wire in &repairs {
            let header = RtpHeader::unmarshal(wire).expect("repair header");
            assert_eq!(header.ssrc, 5000, "the repair stream is its own SSRC");
            assert_eq!(header.payload_type, 115, "the negotiated flexfec-03 type");
            assert_eq!(
                header.extensions,
                vec![(4, vec![0, 0, 0]), (3, vec![0, 0])],
                "abs-send-time then transport-wide-cc, both reserved with zeros"
            );
            assert_eq!(header.consumed, 24, "12 fixed + 4 block header + 8 block");
            assert!(
                wire.len() <= 1500,
                "a repair must fit the media MTU: {}",
                wire.len()
            );
        }
        // The same numbers Go hands to `RecordFECDownstream`: one count per repair and the RTP
        // payload bytes, not the datagram (`pkg/sfu/flexfec/encoder.go:411-413`).
        assert_eq!(sent.packets_sent, repairs.len() as u64);
        assert_eq!(
            sent.bytes_sent,
            repairs.iter().map(|w| w.len() as u64 - 24).sum::<u64>(),
            "the metric leg counts payload bytes only"
        );

        // One repair per block member round, continuously numbered from the encoder's seed, and
        // stamped with the media packet's own timestamp rather than pion's constant
        // (`encoder.go:214-219`).
        let seqs: Vec<u16> = repairs
            .iter()
            .map(|w| RtpHeader::unmarshal(w).unwrap().sequence_number)
            .collect();
        assert_eq!(
            seqs,
            vec![
                seed.next_sequence_number,
                seed.next_sequence_number + 1,
                seed.next_sequence_number + 2
            ]
        );
        for wire in &repairs {
            let header = RtpHeader::unmarshal(wire).unwrap();
            assert_eq!(
                header.timestamp, 1000,
                "a repair carries its media's timestamp"
            );
            assert_eq!(
                header.marker, false,
                "the pacer's packet is not a frame end"
            );
        }
        assert_eq!(
            flow.state().next_sequence_number,
            seed.next_sequence_number + 3
        );
    }

    /// Go's HIGH preset is the Q8 factor 89 (35 % truncated, `protection.go:63-67`), and a group
    /// closes at the RTP marker with `max(1, (count * 89 + 128) >> 8)` repairs
    /// (`encoder.go:206-214`). A frame whose marker never arrives is discarded rather than flushed
    /// (`encoder.go:176-184`), so a truncated frame costs no repair overhead.
    #[test]
    fn the_high_preset_rounds_repairs_per_group_like_go() {
        let mut flow = FecSendFlow::new(cfg(), None, LossAggregator::default(), protection_from_proto(2, 3), 0, 0);
        assert_eq!(
            flow.protection().factor,
            89,
            "FIXED + HIGH is the 35 % preset"
        );
        let mut seq = 1u16;
        let mut ts = 1000u32;
        for (count, want) in [(1usize, 1usize), (2, 1), (3, 1), (4, 1), (7, 2), (8, 3)] {
            let mut drive = Vec::new();
            for idx in 0..count {
                drive.push(media(seq, ts, idx + 1 == count, &[seq as u8; 400]));
                seq += 1;
            }
            flow.note_frame(ts, true);
            let repairs = flow.protect(&drive, 0, &mut FecSendStats::default());
            assert_eq!(repairs.len(), want, "a {count} packet group at factor 89");
            ts += 3000;
        }
        flow.note_frame(ts, true);
        assert!(
            flow.protect(
                &[media(seq, ts, false, &[1u8; 400])],
                0,
                &mut FecSendStats::default()
            )
            .is_empty(),
            "no marker yet, so nothing is protected"
        );
        seq += 1;
        let closed = ts + 3000;
        flow.note_frame(closed, true);
        let next: Vec<FecSendSample> = (0..4u16)
            .map(|idx| media(seq + idx, closed, idx == 3, &[2u8; 400]))
            .collect();
        let repairs = flow.protect(&next, 0, &mut FecSendStats::default());
        assert_eq!(
            repairs.len(),
            1,
            "the abandoned block neither joins the new group nor adds its own repair"
        );
        assert_eq!(
            RtpHeader::unmarshal(&repairs[0]).unwrap().timestamp,
            closed,
            "a repair belongs to the frame that closed its group"
        );
    }

    /// A media packet's own abs-send-time and transport-wide values must not reach the XOR: a
    /// receiver zeroes both before comparing, so protecting them would corrupt the payload when the
    /// header lengths of a block differ.
    #[test]
    fn the_senders_mutable_values_are_protected_as_zeros() {
        let sample = media(7, 1000, true, b"payload");
        let (cleared, _) = cleared_media(&sample, &cfg()).unwrap();
        assert_eq!(
            cleared.len(),
            sample.wire.len(),
            "clearing must not move bytes"
        );
        assert_eq!(&cleared[17..19], &[0, 0], "the transport-wide value");
        assert_eq!(&cleared[20..23], &[0, 0, 0], "the abs-send-time value");
        assert_eq!(&cleared[24..], &sample.wire[24..], "the payload");
        // Without an id there is nothing to clear, so the wire is offered unchanged.
        let none = FecSendCfg {
            abs_send_time_ext_id: 0,
            twcc_ext_id: 0,
            fec_twcc_ext_id: 0,
            ..cfg()
        };
        assert_eq!(cleared_media(&sample, &none).unwrap().0, sample.wire);
    }

    #[test]
    fn a_foreign_ssrcs_sample_is_not_protected_by_this_flow() {
        let mut flow = FecSendFlow::new(cfg(), None, LossAggregator::default(), Protection::default(), 0, 0);
        fixed(&mut flow);
        let seed = flow.state();
        flow.note_frame(1000, true);
        let mut other = media(1, 1000, true, b"abc");
        other.ssrc = 2002u32.into();
        assert!(
            flow.protect(&[other], 0, &mut FecSendStats::default())
                .is_empty()
        );
        assert_eq!(
            flow.state(),
            seed,
            "a foreign stream moves no repair sequence"
        );
    }

    /// The overhead listener fires on the thresholds Go uses, not on every measurement.
    #[test]
    fn overhead_renotifies_past_the_threshold_only() {
        let mut flow = FecSendFlow::new(cfg(), None, LossAggregator::default(), Protection::default(), 0, 0);
        assert!(!flow.overhead_changed());
        fixed(&mut flow);
        let overhead = flow.overhead();
        assert_ne!(overhead.configured_percent, 0, "a preset reserves overhead");
        flow.notified = OverheadEstimate {
            configured_percent: overhead.configured_percent - 5,
            ..overhead
        };
        assert!(
            flow.overhead_changed(),
            "a five point move must re-run allocation"
        );
        flow.notified = OverheadEstimate {
            configured_percent: overhead.configured_percent - 1,
            ..overhead
        };
        assert!(!flow.overhead_changed(), "a one point move must not");
        // Turning protection on or off always counts, whatever the delta.
        flow.set_protection(Protection::default());
        flow.reset_notified_overhead();
        assert!(!flow.overhead_changed());
        flow.notified = OverheadEstimate {
            configured_percent: 1,
            layer_percent: 1,
            layer: 0,
        };
        assert!(
            flow.overhead_changed(),
            "one percent to zero is on/off, not a delta"
        );
    }

    #[test]
    fn closing_saves_the_sequence_space_the_next_bind_seeds_from() {
        let mut flow = FecSendFlow::new(cfg(), None, LossAggregator::default(), Protection::default(), 0, 0);
        fixed(&mut flow);
        let seed = flow.state();
        assert_eq!(seed.ssrc, 5000);
        flow.note_frame(1000, true);
        let repairs = flow.protect(
            &[media(1, 1000, true, &[1u8; 400])],
            0,
            &mut FecSendStats::default(),
        );
        assert!(!repairs.is_empty());
        let state = flow.close();
        assert_eq!(
            state.next_sequence_number,
            seed.next_sequence_number.wrapping_add(repairs.len() as u16),
            "the saved state is where the repairs left off"
        );
        let resumed = FecSendFlow::new(cfg(), Some(state), LossAggregator::default(), Protection::default(), 0, 0);
        assert_eq!(resumed.state(), state);
        // A foreign repair SSRC never inherits the sequence space (`SeedState`, encoder.go:122-130).
        let mut other = cfg();
        other.repair = 5001;
        let foreign = FecSendFlow::new(other, Some(state), LossAggregator::default(), Protection::default(), 0, 0);
        assert_ne!(foreign.state(), state);
    }

    /// Go keeps the aggregation window on the down track while a bind replaces the encoder
    /// (`pkg/sfu/downtrack.go:297`, `pkg/sfu/downtrack_fec.go:31-51`, `:71-79`), and feeds that window
    /// from every reception report whether or not protection is on (`downtrack.go:2203`,
    /// `flexfec/encoder.go:75-81`). So the window a binding hands over is what lets the next binding
    /// protect on its very first report, instead of spending that report re-establishing a baseline.
    #[test]
    fn a_binding_hands_its_partial_loss_window_to_the_next_one() {
        let rtt_ns = 40_000_000;
        let mut idle = FecSendFlow::new(
            cfg(),
            None,
            LossAggregator::default(),
            Protection::default(),
            0,
            0,
        );
        // Two reports of a stream that is losing a quarter of its packets. `LossAggregator` needs
        // `MIN_LOSS_SAMPLE_PACKETS` of expected sequence spread before it emits, so the window is
        // still open when this binding ends.
        assert!(
            !idle.on_receiver_report(0, 0, rtt_ns, 640, 480, 0),
            "the first report only names the baseline"
        );
        assert!(
            !idle.on_receiver_report(15, 4, rtt_ns, 640, 480, 0),
            "15 expected packets is below the sample bound"
        );
        let window = idle.loss();

        // Both successors see the same three seconds of media and the same reports, so only the
        // window they start with differs. Eight 1200-byte frames a second clears both the 20-packet
        // sampling bound and `bitRateTooLowForFec`'s 700 bytes per frame.
        fn trajectory(loss: LossAggregator) -> Vec<(u8, u8)> {
            let mut flow = FecSendFlow::new(
                cfg(),
                None,
                loss,
                Protection {
                    mode: ProtectionMode::Adaptive,
                    factor: 0,
                },
                0,
                0,
            );
            let mut out = Vec::new();
            let mut seq = 1u16;
            for second in 0..3i64 {
                let now_ns = (second + 1) * 1_000_000_000;
                for frame in 0..8u32 {
                    let ts = (second as u32 * 8 + frame + 1) * 3750;
                    flow.note_frame(ts, true);
                    for packet in 0..3 {
                        flow.protect(
                            &[media(seq, ts, packet == 2, &[seq as u8; 400])],
                            now_ns,
                            &mut FecSendStats::default(),
                        );
                        seq += 1;
                    }
                }
                flow.on_receiver_report(
                    15 + (second as u32 + 1) * 24,
                    4 + (second as u32 + 1) * 6,
                    40_000_000,
                    640,
                    480,
                    now_ns,
                );
                out.push(flow.adaptive_factors());
            }
            out
        }
        let carried = trajectory(window);
        let restarted = trajectory(LossAggregator::default());
        let first = |traj: &[(u8, u8)]| traj.iter().position(|&(_, key)| key > 0);
        assert_eq!(
            first(&carried),
            Some(0),
            "a carried window is already full, so the first report of the new binding samples: {carried:?}"
        );
        assert_eq!(
            first(&restarted),
            Some(1),
            "a restarted window spends its first report naming a baseline: {restarted:?}"
        );
        assert_eq!(
            carried.last(),
            restarted.last(),
            "the carry is one report of lead, not a different estimate"
        );
        if std::env::var_os("FEC_SEND_FLOW_DEBUG").is_some() {
            eprintln!("carried={carried:?} restarted={restarted:?}");
        }
    }

    #[test]
    fn proto_protection_matches_the_go_mapping() {
        assert_eq!(protection_from_proto(0, 0), Protection::default());
        assert_eq!(protection_from_proto(9, 3), Protection::default());
        assert_eq!(
            protection_from_proto(1, 3),
            Protection {
                mode: ProtectionMode::Adaptive,
                factor: 0
            },
            "adaptive ignores the level"
        );
        for (mode, want) in [(2, ProtectionMode::Fixed), (3, ProtectionMode::Minimum)] {
            for (level, percent) in [(0, 15), (1, 15), (2, 25), (3, 35), (7, 15)] {
                let got = protection_from_proto(mode, level);
                assert_eq!(got.mode, want, "mode {mode} level {level}");
                assert_eq!(
                    got.factor,
                    crate::flexfec_tx::protection_factor_from_percent(percent),
                    "mode {mode} level {level}"
                );
            }
        }
    }
}
