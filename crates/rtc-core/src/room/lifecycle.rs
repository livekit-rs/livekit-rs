//! Process-projectable cumulative source lifecycle outcomes. These are actual
//! room state transitions, never counts of HTTP/API calls or stored labels.
use std::collections::BTreeMap;

use crate::model::QualityStats;
use crate::session::SdkKind;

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
        *previous = current;
    }
}
