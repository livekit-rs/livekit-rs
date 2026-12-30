//! Process-lifetime media and external signaling counters, independent of room directory membership.
//! A room reports deltas while alive, including its terminal sample. Removing or
//! replacing that room cannot erase traffic already handled by this process.
use crate::{api::NodeStats, room_task::RoomSnapshot};
use rtc_core::session::SdkKind;
use std::sync::{Arc, Mutex};

#[derive(Clone, Default)]
pub(crate) struct ProcessStats(Arc<Mutex<NodeStats>>);
impl ProcessStats {
    pub(crate) fn record_rtc_init(&self) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .lifecycle
            .participant_rtc_init += 1;
    }
    pub(crate) fn record_rtc_canceled(&self, count: u64, sdk: SdkKind, warp: bool) {
        let mut stats = self.0.lock().unwrap_or_else(|p| p.into_inner());
        stats.lifecycle.participant_rtc_canceled += count;
        *stats
            .lifecycle
            .rtc_labels
            .canceled
            .entry((sdk, warp))
            .or_default() += count;
    }
    pub(crate) fn record_signal_connected(&self, protocol: Option<i32>, ms: u64) {
        let mut stats = self.0.lock().unwrap_or_else(|p| p.into_inner());
        stats.lifecycle.participant_signal_connected += 1;
        stats.join_latency.entry(protocol).or_default().observe(ms);
    }
    pub(crate) fn record_signal_validation_failed(&self, server_error: bool) {
        let mut stats = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if server_error {
            stats.participant_signal_validation_server_failed += 1;
        } else {
            stats.participant_signal_validation_failed += 1;
        }
    }
    pub(crate) fn record_signal_failed(&self) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .participant_signal_failed += 1;
    }
    pub(crate) fn record_signal_write_initial_response_failed(&self) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .participant_signal_write_initial_response_failed += 1;
    }
    pub(crate) fn record_signal_upgrade_failed(&self) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .participant_signal_upgrade_failed += 1;
    }
    pub(crate) fn snapshot(&self) -> NodeStats {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).clone()
    }
    /// `prometheus.RoomEnded` (`pkg/telemetry/prometheus/rooms.go:200-206`): the closed room's
    /// lifetime as one observation of `livekit_room_duration_seconds`. The node histogram keeps
    /// the observation even though the room is gone.
    pub(crate) fn record_room_close(&self, seconds: f64) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .room_duration
            .observe(seconds);
    }
    pub(crate) fn record_signaling(&self, bytes: usize, outgoing: bool) {
        let mut total = self.0.lock().unwrap_or_else(|p| p.into_inner());
        if outgoing {
            total.bytes_out = total.bytes_out.saturating_add(bytes as u64);
            total.packets_out = total.packets_out.saturating_add(1);
        } else {
            total.bytes_in = total.bytes_in.saturating_add(bytes as u64);
            total.packets_in = total.packets_in.saturating_add(1);
        }
    }
    pub(crate) fn reporter(&self) -> Reporter {
        Reporter {
            total: self.clone(),
            previous: NodeStats::default(),
        }
    }
}
pub(crate) struct Reporter {
    total: ProcessStats,
    previous: NodeStats,
}
impl Reporter {
    pub(crate) fn sample(
        &mut self,
        room: &RoomSnapshot,
        lifecycle: rtc_core::room::LifecycleCounters,
    ) {
        let mut total = self.total.0.lock().unwrap_or_else(|p| p.into_inner());
        total
            .lifecycle
            .accumulate_delta(lifecycle, &mut self.previous.lifecycle);
        macro_rules! delta {
            ($($field:ident),+ $(,)?) => {$(
                total.$field = total.$field.saturating_add(room.$field.saturating_sub(self.previous.$field));
                self.previous.$field = room.$field;
            )+};
        }
        delta!(
            bytes_in,
            bytes_out,
            packets_in,
            packets_out,
            nacks_incoming,
            nacks_outgoing,
            retransmit_bytes_out,
            retransmit_packets_out,
            rtx_capped_audio,
            rtx_capped_video,
            probe_attempts,
            probe_successes,
            probe_failures,
            congestion_events
        );
        total
            .fec
            .accumulate_delta(&room.fec, &mut self.previous.fec);
    }

    /// The room's lifetime, booked once when it closes. Go's `RoomEnded` runs from the close
    /// callback the manager registers, so the observation outlives the room object.
    pub(crate) fn record_room_close(&self, seconds: f64) {
        self.total.record_room_close(seconds);
    }
}

#[cfg(test)]
mod nack_direction_tests {
    use super::*;
    use rtc_core::model::RoomInfo;

    fn room() -> RoomInfo {
        RoomInfo {
            turn_password: String::new(),
            sid: "RM_nack".into(),
            name: "nack".into(),
            empty_timeout_s: 0,
            departure_timeout_s: 0,
            max_participants: 0,
            creation_time_s: 0,
            creation_time_ms: 0,
            metadata: String::new(),
            num_participants: 0,
            num_publishers: 0,
            active_recording: false,
            enabled_codecs: Vec::new(),
            version: rtc_core::model::TimedVersion {
                unix_micro: 0,
                ticks: 0,
            },
        }
    }

    fn snapshot(nacks_incoming: u64, nacks_outgoing: u64) -> RoomSnapshot {
        let info = room();
        RoomSnapshot {
            stored: info.clone(),
            info,
            participants: 0,
            tracks_in: 0,
            tracks_out: 0,
            tracks_in_kinds: Default::default(),
            tracks_out_kinds: Default::default(),
            bytes_in: 0,
            bytes_out: 0,
            packets_in: 0,
            packets_out: 0,
            nacks_incoming,
            nacks_outgoing,
            retransmit_bytes_out: 0,
            retransmit_packets_out: 0,
            fec: Default::default(),
            rtx_capped_audio: 0,
            rtx_capped_video: 0,
            packet_trailers: Default::default(),
            estimated_capacity_bps: 0,
            allocated_bps: 0,
            allocation_overshoot_bps: 0,
            paused_video_tracks: 0,
            probe_attempts: 0,
            probe_successes: 0,
            probe_failures: 0,
            congestion_events: 0,
        }
    }

    #[test]
    fn signal_join_counts_are_independent_and_survive_room_reporters() {
        let process = ProcessStats::default();
        process.record_signal_connected(Some(17), 10);
        process.record_signal_connected(Some(17), 10);
        process.record_signal_validation_failed(false);
        process.record_signal_validation_failed(true);
        process.record_signal_failed();
        for _ in 0..2 {
            let mut reporter = process.reporter();
            reporter.sample(&snapshot(0, 0), Default::default());
            drop(reporter);
            let stats = process.snapshot();
            assert_eq!(stats.lifecycle.participant_signal_connected, 2);
            assert_eq!(stats.participant_signal_validation_failed, 1);
            assert_eq!(stats.participant_signal_validation_server_failed, 1);
            assert_eq!(stats.participant_signal_failed, 1);
        }
    }

    #[test]
    fn shared_process_signal_counters_do_not_lose_concurrent_updates() {
        let process = ProcessStats::default();
        let threads = (0..4)
            .map(|_| {
                let process = process.clone();
                std::thread::spawn(move || {
                    for _ in 0..100 {
                        process.record_signal_connected(Some(17), 10);
                        process.record_signal_validation_failed(false);
                        process.record_signal_validation_failed(true);
                        process.record_signal_failed();
                    }
                })
            })
            .collect::<Vec<_>>();
        for thread in threads {
            thread.join().unwrap();
        }
        let stats = process.snapshot();
        assert_eq!(stats.lifecycle.participant_signal_connected, 400);
        assert_eq!(stats.participant_signal_validation_failed, 400);
        assert_eq!(stats.participant_signal_validation_server_failed, 400);
        assert_eq!(stats.participant_signal_failed, 400);
    }

    /// Upstream keeps the two `livekit_nack_total` directions as separate children
    /// (`packets.go:88-93`), so each must accumulate on its own and the process totals
    /// must survive the room that produced them. `node_stats.rs` reports the node RPC
    /// `nack_total` as their sum, so that sum is the one number any NACK may enter.
    #[test]
    fn directions_accumulate_apart_and_survive_the_room() {
        let process = ProcessStats::default();
        let idle = process.snapshot();
        assert_eq!(
            (idle.nacks_incoming, idle.nacks_outgoing),
            (0, 0),
            "nothing is counted before the first sample"
        );
        let mut reporter = process.reporter();
        reporter.sample(&snapshot(0, 7), Default::default());
        let s = process.snapshot();
        assert_eq!(
            (s.nacks_incoming, s.nacks_outgoing),
            (0, 7),
            "a subscriber-only room must leave the publisher direction untouched"
        );
        reporter.sample(&snapshot(0, 7), Default::default());
        assert_eq!(
            process.snapshot().nacks_outgoing,
            7,
            "re-reporting an unchanged snapshot adds nothing"
        );
        reporter.sample(&snapshot(3, 9), Default::default());
        let s = process.snapshot();
        assert_eq!((s.nacks_incoming, s.nacks_outgoing), (3, 9));
        assert_eq!(
            s.nacks_incoming + s.nacks_outgoing,
            12,
            "the node RPC total counts each NACK once"
        );
        // The room ends and its snapshot is replaced by a fresh one: the deltas are
        // saturated, so the process-lifetime totals cannot retreat.
        let mut next = process.reporter();
        next.sample(&snapshot(0, 0), Default::default());
        let s = process.snapshot();
        assert_eq!(
            (s.nacks_incoming, s.nacks_outgoing),
            (3, 9),
            "removing the room must not erase traffic this process already handled"
        );
    }

    /// The manager's direct capacity writes and a room's own close both land in the
    /// same process-lifetime `(sdk, warp)` map, so a `MaxParticipants` rejection that
    /// records two cancellations per attempt plus a later held-close sums correctly.
    #[test]
    fn direct_cancellations_share_the_process_label_map() {
        use rtc_core::session::SdkKind;
        let process = ProcessStats::default();
        process.record_rtc_canceled(6, SdkKind::Unknown, false);
        process.record_rtc_canceled(1, SdkKind::Unknown, false);
        process.record_rtc_canceled(2, SdkKind::Unknown, true);
        let stats = process.snapshot();
        assert_eq!(stats.lifecycle.participant_rtc_canceled, 9);
        assert_eq!(
            stats
                .lifecycle
                .rtc_labels
                .canceled
                .get(&(SdkKind::Unknown, false))
                .copied(),
            Some(7),
            "the two non-warp producers merge into one child"
        );
        assert_eq!(
            stats
                .lifecycle
                .rtc_labels
                .canceled
                .get(&(SdkKind::Unknown, true))
                .copied(),
            Some(2),
            "warp is a distinct child from non-warp"
        );
        assert_eq!(stats.lifecycle.rtc_labels.canceled.values().sum::<u64>(), 9);
    }

    /// `livekit_quality_{rating,score}` are process-lifetime histograms whose observations come from
    /// a room's cumulative tally, so the fold must be per-bucket growth: an unchanged room adds
    /// nothing, a tick with no observation for a child adds nothing, and a room that disappears
    /// keeps the observations it already made.
    #[test]
    fn quality_tallies_fold_by_bucket_and_survive_the_room() {
        use rtc_core::model::ConnectionQuality;
        use rtc_core::room::LifecycleCounters;
        let process = ProcessStats::default();
        let mut reporter = process.reporter();
        let mut room = LifecycleCounters::default();
        room.quality.observe(ConnectionQuality::Excellent, 4.5);
        reporter.sample(&snapshot(0, 0), room.clone());
        let folded = process.snapshot().lifecycle.quality;
        assert_eq!(
            folded, room.quality,
            "the first sample books the whole tally"
        );
        reporter.sample(&snapshot(0, 0), room.clone());
        assert_eq!(process.snapshot().lifecycle.quality, folded);
        room.quality.observe(ConnectionQuality::Lost, 1.0);
        reporter.sample(&snapshot(0, 0), room.clone());
        let s = process.snapshot().lifecycle.quality;
        assert_eq!((s.rating_count, s.rating_sum, s.score_sum), (2, 5.0, 5.5));
        assert_eq!(s.rating_buckets, [0, 0, 1, 2]);
        let mut next = process.reporter();
        next.sample(&snapshot(0, 0), LifecycleCounters::default());
        assert_eq!(
            process.snapshot().lifecycle.quality.rating_count,
            2,
            "the next generation of the room cannot un-count a probe this process already made"
        );
    }

    fn fec(
        packets_received: u64,
        packets_recovered: u64,
        packets_discarded: u64,
        bytes_received: u64,
        packets_sent: u64,
        bytes_sent: u64,
    ) -> rtc_media::FecCounters {
        rtc_media::FecCounters {
            packets_received,
            packets_recovered,
            packets_discarded,
            bytes_received,
            packets_sent,
            bytes_sent,
        }
    }

    /// `livekit_fec_*` is a process-lifetime counter pair, so each of the six fields folds
    /// through its own delta: growth adds exactly the growth, an unchanged sample adds nothing,
    /// and a snapshot reset — a transport replaced or a room's last sample — cannot erase what
    /// the node already forwarded.
    #[test]
    fn fec_fields_fold_independently_and_survive_a_reset() {
        let process = ProcessStats::default();
        let mut room = snapshot(0, 0);
        room.fec = fec(5, 2, 1, 300, 4, 220);
        let mut reporter = process.reporter();
        reporter.sample(&room, Default::default());
        let s = process.snapshot();
        assert_eq!(
            (
                s.fec.packets_received,
                s.fec.packets_recovered,
                s.fec.packets_discarded,
                s.fec.bytes_received,
                s.fec.packets_sent,
                s.fec.bytes_sent
            ),
            (5, 2, 1, 300, 4, 220),
            "the first sample books the whole room value"
        );
        reporter.sample(&room, Default::default());
        assert_eq!(
            (
                process.snapshot().fec.packets_received,
                process.snapshot().fec.bytes_sent
            ),
            (5, 220),
            "re-reporting an unchanged snapshot adds nothing"
        );
        room.fec = fec(8, 3, 1, 480, 6, 340);
        reporter.sample(&room, Default::default());
        let s = process.snapshot();
        assert_eq!(
            (
                s.fec.packets_received,
                s.fec.packets_recovered,
                s.fec.packets_discarded,
                s.fec.bytes_received,
                s.fec.packets_sent,
                s.fec.bytes_sent
            ),
            (8, 3, 1, 480, 6, 340),
            "only the growth is added to each field"
        );
        room.fec = Default::default();
        reporter.sample(&room, Default::default());
        let s = process.snapshot();
        assert_eq!(
            (
                s.fec.packets_received,
                s.fec.packets_recovered,
                s.fec.packets_discarded,
                s.fec.bytes_received,
                s.fec.packets_sent,
                s.fec.bytes_sent
            ),
            (8, 3, 1, 480, 6, 340),
            "a reset sample must not retreat the exported counters"
        );
    }

    /// A room's labelled lifecycle folds into the process through the reporter by
    /// delta, so re-sampling an unchanged room cannot double-count a child.
    #[test]
    fn room_label_deltas_fold_once_and_preserve_keys_across_sampling() {
        use rtc_core::room::LifecycleCounters;
        use rtc_core::session::SdkKind;
        let process = ProcessStats::default();
        let mut reporter = process.reporter();
        let mut room = LifecycleCounters::default();
        *room.rtc_labels.connected.entry(SdkKind::Js).or_default() = 1;
        *room
            .rtc_labels
            .success
            .entry((SdkKind::Go, true))
            .or_default() = 1;
        reporter.sample(&snapshot(0, 0), room.clone());
        reporter.sample(&snapshot(0, 0), room.clone());
        let s = process.snapshot();
        assert_eq!(
            s.lifecycle.rtc_labels.connected.get(&SdkKind::Js).copied(),
            Some(1),
            "the second identical sample adds nothing"
        );
        assert_eq!(
            s.lifecycle
                .rtc_labels
                .success
                .get(&(SdkKind::Go, true))
                .copied(),
            Some(1)
        );
        // A new generation of the same room continues from the recorded previous,
        // so only the growth adds to the process child.
        *room.rtc_labels.connected.entry(SdkKind::Js).or_default() = 3;
        reporter.sample(&snapshot(0, 0), room);
        let s = process.snapshot();
        assert_eq!(
            s.lifecycle.rtc_labels.connected.get(&SdkKind::Js).copied(),
            Some(3)
        );
    }
}
