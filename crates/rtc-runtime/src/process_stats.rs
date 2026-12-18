//! Process-lifetime media and external signaling counters, independent of room directory membership.
//! A room reports deltas while alive, including its terminal sample. Removing or
//! replacing that room cannot erase traffic already handled by this process.
use crate::{api::NodeStats, room_task::RoomSnapshot};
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
    pub(crate) fn record_rtc_canceled(&self, count: u64) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .lifecycle
            .participant_rtc_canceled += count;
    }
    pub(crate) fn record_signal_connected(&self) {
        self.0
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .lifecycle
            .participant_signal_connected += 1;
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
    pub(crate) fn snapshot(&self) -> NodeStats {
        self.0.lock().unwrap_or_else(|p| p.into_inner()).clone()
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
            probe_attempts,
            probe_successes,
            probe_failures,
            congestion_events
        );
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
        process.record_signal_connected();
        process.record_signal_connected();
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
                        process.record_signal_connected();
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
}
