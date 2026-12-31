//! Process-projectable cumulative source lifecycle outcomes. These are actual
//! room state transitions, never counts of HTTP/API calls or stored labels.
use std::collections::BTreeMap;

use crate::model::QualityStats;
use crate::session::SdkKind;

// Go prometheus.ExponentialBucketsRange with 15 buckets, starting at 100 ms.
pub const START_MS: [f64; 15] = [
    100.0,
    138.94954943731378,
    193.06977288832502,
    268.2695795279726,
    372.7593720314941,
    517.9474679231213,
    719.6856730011522,
    1000.0000000000002,
    1389.4954943731382,
    1930.6977288832509,
    2682.695795279727,
    3727.593720314942,
    5179.474679231214,
    7196.8567300115255,
    10000.000000000005,
];
pub const DURATION_MS: [f64; 15] = [
    100.0,
    233.59011674382418,
    545.6434264039341,
    1274.5691167419518,
    2977.267487778254,
    6954.602600477145,
    16245.264333523593,
    37947.33192202059,
    88641.21693781434,
    207057.12212818698,
    483664.9733056345,
    1.1297935757936179e+06,
    2.639086132660537e+06,
    6.164644378251824e+06,
    1.440000000000003e+07,
];

pub const STREAM_MS: [f64; 7] = [100., 200., 500., 700., 1000., 5000., 10000.];

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct StreamLabels {
    pub direction: &'static str,
    pub source: String,
    pub media: String,
    pub sdk: SdkKind,
    pub participant: &'static str,
    pub count: u8,
}

pub const OUTCOME_MS: [f64; 8] = [100., 200., 500., 1000., 2000., 5000., 10000., 15000.];

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SessionTiming<const N: usize = 15> {
    pub buckets: [u64; N],
    pub count: u64,
    pub sum_ms: u64,
}

impl<const N: usize> Default for SessionTiming<N> {
    fn default() -> Self {
        Self { buckets: [0; N], count: 0, sum_ms: 0 }
    }
}

impl<const N: usize> SessionTiming<N> {
    fn observe(&mut self, elapsed: std::time::Duration, bounds: &[f64; N]) {
        let ms = elapsed.as_millis() as u64;
        self.count += 1;
        self.sum_ms += ms;
        for (bucket, bound) in self.buckets.iter_mut().zip(bounds) {
            *bucket += u64::from(ms as f64 <= *bound);
        }
    }

    fn fold<K: Clone + Ord>(
        target: &mut BTreeMap<K, Self>,
        current: &BTreeMap<K, Self>,
        previous: &BTreeMap<K, Self>,
    ) {
        let zero = Self::default();
        for (key, h) in current {
            let old = previous.get(key).unwrap_or(&zero);
            if h.count == old.count {
                continue;
            }
            let total = target.entry(key.clone()).or_default();
            total.count += h.count.saturating_sub(old.count);
            total.sum_ms += h.sum_ms.saturating_sub(old.sum_ms);
            for (i, bucket) in total.buckets.iter_mut().enumerate() {
                *bucket += h.buckets[i].saturating_sub(old.buckets[i]);
            }
        }
    }
}

// ProtocolVersion.MetricLabel bounds untrusted client input before aggregation.
pub const MAX_METRIC_PROTOCOL: i32 = 20 + 32;
fn protocol_label(v: i32) -> Option<i32> {
    (0..MAX_METRIC_PROTOCOL).contains(&v).then_some(v)
}

/// Per-`(sdk, warp)` decomposition of the RTC join outcomes exported by
/// `livekit_participant_join_total`. `connected` carries no warp dimension
/// (upstream records it with an empty `warp` label), so it is keyed by SDK only;
/// `success`, `canceled` and `failure` carry the resolved per-session warp bit.
/// `canceled`/`failure` are the mutually exclusive halves of one decision per
/// participant close (`participant.go:1652-1658`): a session that never connected
/// ICE lands in exactly one of them. `active` is the reverse of `connected`:
/// upstream emits it from `IncrementParticipantRtcActive`
/// with `sdk=""` and the participant's own `IsWarpEnabled()` bit (`events.go:141` via
/// `room.go:1314`, and `roommanager.go:412` for resume), so it is keyed by warp only.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct RtcJoinLabels {
    pub connected: BTreeMap<SdkKind, u64>,
    pub success: BTreeMap<(SdkKind, bool), u64>,
    pub canceled: BTreeMap<(SdkKind, bool), u64>,
    pub failure: BTreeMap<(SdkKind, bool), u64>,
    pub active: BTreeMap<bool, u64>,
}

impl RtcJoinLabels {
    fn fold<K: Ord>(
        self_map: &mut BTreeMap<K, u64>,
        current: &BTreeMap<K, u64>,
        previous: &BTreeMap<K, u64>,
    ) where
        K: Clone,
    {
        for (key, value) in current {
            let delta = value.saturating_sub(*previous.get(key).unwrap_or(&0));
            if delta != 0 {
                *self_map.entry(key.clone()).or_default() += delta;
            }
        }
    }

    /// Add the growth of `current` over `previous` for every label key. Counter
    /// maps only grow within an actor, so keys absent from `current` contribute
    /// nothing and a retiring actor can never subtract an earlier outcome.
    pub fn accumulate_from(&mut self, current: &Self, previous: &Self) {
        Self::fold(&mut self.connected, &current.connected, &previous.connected);
        Self::fold(&mut self.success, &current.success, &previous.success);
        Self::fold(&mut self.canceled, &current.canceled, &previous.canceled);
        Self::fold(&mut self.failure, &current.failure, &previous.failure);
        Self::fold(&mut self.active, &current.active, &previous.active);
    }
}

#[derive(Clone, Debug, Default, PartialEq)]
pub struct LifecycleCounters {
    pub stream_times: BTreeMap<StreamLabels, SessionTiming<7>>,
    pub pubsub_outcomes: BTreeMap<(&'static str, String, &'static str), SessionTiming<8>>,
    pub session_start: BTreeMap<(Option<i32>, SdkKind, bool), SessionTiming>,
    pub session_duration: BTreeMap<Option<i32>, SessionTiming>,
    /// Prometheus children keyed by track kind and publication outcome.
    pub publish_outcomes: BTreeMap<(String, &'static str), u64>,
    pub track_publish_attempts: u64,
    pub track_publish_success: u64,
    pub track_publish_cancels: u64,
    pub subscribe_failures: BTreeMap<(&'static str, bool), u64>,
    pub track_subscribe_attempts: u64,
    pub track_subscribe_success: u64,
    pub track_subscribe_cancels: u64,
    pub participant_signal_connected: u64,
    pub participant_rtc_init: u64,
    pub participant_rtc_connected: u64,
    pub participant_rtc_canceled: u64,
    pub participant_rtc_active: u64,
    /// Label decomposition of the RTC counters above; the scalar totals remain
    /// the protobuf-projection source and must equal the sums of these maps.
    pub rtc_labels: RtcJoinLabels,
    /// The room's share of the two node quality histograms, one observation per ACTIVE
    /// participant per 5 s probe. Cumulative like every other field here, so it folds by delta.
    pub quality: QualityStats,
}
impl LifecycleCounters {
    pub(super) fn record_start(
        &mut self,
        client: &crate::session::ClientMeta,
        warp: bool,
        elapsed: std::time::Duration,
    ) {
        self.session_start
            .entry((protocol_label(client.protocol), client.sdk, warp))
            .or_default()
            .observe(elapsed, &START_MS);
    }

    pub(super) fn record_duration(&mut self, protocol: i32, elapsed: std::time::Duration) {
        self.session_duration
            .entry(protocol_label(protocol))
            .or_default()
            .observe(elapsed, &DURATION_MS);
    }

    /// Go includes user errors in the node cancellation total, but exposes
    /// them as failures rather than cancellations in the Prometheus vector.
    pub fn node_subscribe_cancels(&self) -> u64 {
        self.subscribe_failures
            .iter()
            .filter(|((_, user), _)| *user)
            .fold(self.track_subscribe_cancels, |n, (_, count)| {
                n.saturating_add(*count)
            })
    }

    pub(super) fn record_stream_time(
        &mut self,
        direction: &'static str,
        track: &crate::model::TrackInfo,
        sdk: SdkKind,
        kind: crate::model::ParticipantKind,
        count: u8,
        elapsed: std::time::Duration,
    ) {
        use crate::model::{ParticipantKind as P, TrackSource as S};
        let source = match track.source {
            S::Unknown => "UNKNOWN".into(),
            S::Camera => "CAMERA".into(),
            S::Microphone => "MICROPHONE".into(),
            S::ScreenShare => "SCREEN_SHARE".into(),
            S::ScreenShareAudio => "SCREEN_SHARE_AUDIO".into(),
            other => other.as_i32().to_string(),
        };
        let participant = match kind {
            P::Standard => "STANDARD",
            P::Ingress => "INGRESS",
            P::Egress => "EGRESS",
            P::Sip => "SIP",
            P::Agent => "AGENT",
            P::Connector => "CONNECTOR",
            P::Bridge => "BRIDGE",
        };
        self.stream_times.entry(StreamLabels {
            direction, source, media: track.kind.prom_label(), sdk, participant,
            count: count.min(100),
        }).or_default().observe(elapsed, &STREAM_MS);
    }

    pub(super) fn record_pubsub_time(
        &mut self,
        direction: &'static str,
        kind: crate::model::TrackKind,
        success: bool,
        elapsed: std::time::Duration,
    ) {
        let outcome = if success { "success" } else { "failure" };
        self.pubsub_outcomes
            .entry((direction, kind.prom_label(), outcome))
            .or_default()
            .observe(elapsed, &OUTCOME_MS);
    }

    pub(super) fn publish_outcome(
        &mut self,
        kind: crate::model::TrackKind,
        state: &'static str,
        n: u64,
    ) {
        *self
            .publish_outcomes
            .entry((kind.prom_label(), state))
            .or_default() += n;
        match state {
            "attempt" => self.track_publish_attempts += n,
            "success" => self.track_publish_success += n,
            "cancel" => self.track_publish_cancels += n,
            "failure" => {}
            _ => unreachable!(),
        }
    }

    /// Each actor is sampled independently. Retiring it cannot subtract its
    /// earlier outcomes or reset another same-name generation's counters.
    pub fn accumulate_delta(&mut self, current: Self, previous: &mut Self) {
        macro_rules! delta { ($($field:ident),+ $(,)?) => {$(
            self.$field = self.$field.saturating_add(current.$field.saturating_sub(previous.$field));
        )+}; }
        delta!(
            track_publish_attempts,
            track_publish_success,
            track_publish_cancels,
            track_subscribe_attempts,
            track_subscribe_success,
            track_subscribe_cancels,
            participant_signal_connected,
            participant_rtc_init,
            participant_rtc_connected,
            participant_rtc_canceled,
            participant_rtc_active
        );
        RtcJoinLabels::fold(
            &mut self.publish_outcomes,
            &current.publish_outcomes,
            &previous.publish_outcomes,
        );
        RtcJoinLabels::fold(
            &mut self.subscribe_failures,
            &current.subscribe_failures,
            &previous.subscribe_failures,
        );
        self.rtc_labels
            .accumulate_from(&current.rtc_labels, &previous.rtc_labels);
        self.quality
            .accumulate_delta(&current.quality, &mut previous.quality);
        SessionTiming::fold(
            &mut self.stream_times,
            &current.stream_times,
            &previous.stream_times,
        );
        SessionTiming::fold(
            &mut self.pubsub_outcomes,
            &current.pubsub_outcomes,
            &previous.pubsub_outcomes,
        );
        SessionTiming::fold(
            &mut self.session_start,
            &current.session_start,
            &previous.session_start,
        );
        SessionTiming::fold(
            &mut self.session_duration,
            &current.session_duration,
            &previous.session_duration,
        );
        *previous = current;
    }
}
