//! Fixed transportmanager.go ICE preference state and process-local TTL cache.
//! Protocol-neutral policy; only genuine signaling/network observations feed it.
use crate::ids::{Identity, RoomKey, TransportId};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum IcePreference {
    #[default]
    Any,
    Tcp,
    Tls,
}
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, PartialOrd, Ord)]
pub enum IceConnection {
    #[default]
    Unknown,
    Udp,
    Tcp,
    Turn,
}
#[derive(Debug, Default)]
struct Cache(Mutex<BTreeMap<(RoomKey, Identity), (Instant, IcePreference)>>);
#[derive(Clone, Debug)]
pub struct FallbackPolicy {
    pub allow_tcp: bool,
    pub rtt_threshold_ms: i64,
    pub allow_udp_unstable: bool,
    pub turns_enabled: bool,
    /// Go `tcpEnabled := r.config.RTC.TCPPort != 0` (`roommanager.go:1262`): the node listens for
    /// ICE/TCP, so a client preference for TCP or TLS can be honoured at all. The same predicate is
    /// Go's `TCPMuxListener != nil` clause inside `canUseICETCP` (`transportmanager.go:1136`), which
    /// gates the failure-driven step to TCP as well as the join-time lowering. Distinct from
    /// `allow_tcp`, which is Go's `rtc.allow_tcp_fallback` gate on the failure-driven ladder.
    /// Defaulted true because Go ships `TCPPort: 7881` (`config.go:661`), only disabled explicitly.
    pub node_tcp: bool,
    cache: Arc<Cache>,
}
impl Default for FallbackPolicy {
    fn default() -> Self {
        Self {
            allow_tcp: true,
            rtt_threshold_ms: 0,
            allow_udp_unstable: false,
            turns_enabled: false,
            node_tcp: true,
            cache: Arc::new(Cache::default()),
        }
    }
}
// Policy equality is configuration equality, independent of runtime cache state.
impl PartialEq for FallbackPolicy {
    fn eq(&self, other: &Self) -> bool {
        self.allow_tcp == other.allow_tcp
            && self.rtt_threshold_ms == other.rtt_threshold_ms
            && self.allow_udp_unstable == other.allow_udp_unstable
            && self.turns_enabled == other.turns_enabled
            && self.node_tcp == other.node_tcp
    }
}
impl FallbackPolicy {
    pub fn new(
        allow_tcp: bool,
        rtt_threshold_ms: i64,
        allow_udp_unstable: bool,
        turns_enabled: bool,
        node_tcp: bool,
    ) -> Self {
        Self {
            allow_tcp,
            rtt_threshold_ms,
            allow_udp_unstable,
            turns_enabled,
            node_tcp,
            ..Self::default()
        }
    }
    /// Go `supportedCandidateProtocol` (`roommanager.go:1261-1270`): lower a client preference to a
    /// transport this node actually offers, because preferring TCP drops the UDP candidates the
    /// server would otherwise gather. TLS survives only with TURN/TLS; TCP (or a TLS preference
    /// without TURN/TLS) needs the ICE/TCP listener; anything else is no preference.
    pub fn supported(&self, want: IcePreference) -> IcePreference {
        match want {
            IcePreference::Tls if self.turns_enabled => IcePreference::Tls,
            IcePreference::Tcp | IcePreference::Tls if self.node_tcp => IcePreference::Tcp,
            _ => IcePreference::Any,
        }
    }
    /// Go `getIceConfig` (`roommanager.go:1246-1258`): the stronger of the learned fallback and the
    /// client preference, where `Any < Tcp < Tls` mirrors `ICT_NONE < ICT_TCP < ICT_TLS`.
    pub fn resolve(&self, cached: IcePreference, client: IcePreference) -> IcePreference {
        let preferred = self.supported(client);
        if preferred <= cached {
            cached
        } else {
            preferred
        }
    }
    /// Go `resumeCandidateProtocol` (`roommanager.go:1340-1345`): a resume without a preference
    /// keeps the one the participant joined with.
    pub fn resume_preference(requested: IcePreference, joined: IcePreference) -> IcePreference {
        if requested != IcePreference::Any {
            requested
        } else {
            joined
        }
    }
    pub fn cached(&self, room: &RoomKey, identity: &Identity, now: Instant) -> IcePreference {
        let mut cache = self.cache.0.lock().expect("ICE config cache poisoned");
        cache.retain(|_, (expires, _)| *expires > now);
        cache
            .get(&(room.clone(), identity.clone()))
            .map_or(IcePreference::Any, |(_, p)| *p)
    }
    pub fn remember(
        &self,
        room: &RoomKey,
        identity: &Identity,
        preference: IcePreference,
        now: Instant,
    ) {
        let mut cache = self.cache.0.lock().expect("ICE config cache poisoned");
        cache.retain(|_, (expires, _)| *expires > now);
        cache.insert(
            (room.clone(), identity.clone()),
            (now + Duration::from_secs(300), preference),
        );
    }
}
#[derive(Debug)]
pub struct TransportFallback {
    pub preference: IcePreference,
    paths: BTreeMap<TransportId, (IceConnection, Option<Instant>)>,
    pub last_signal: Instant,
    failed_transports: BTreeSet<TransportId>,
    signal_rtt: u32,
    udp_rtt: u32,
    failures: u32,
    last_failure: Option<Instant>,
    reconfigured: bool,
    loss_bits: u32,
    loss_max: u8,
    loss_at: Option<Instant>,
    loss_enabled: bool,
}
impl TransportFallback {
    pub fn new(preference: IcePreference, now: Instant) -> Self {
        Self {
            preference,
            paths: BTreeMap::new(),
            last_signal: now,
            failed_transports: BTreeSet::new(),
            signal_rtt: 0,
            udp_rtt: 0,
            failures: 0,
            last_failure: None,
            reconfigured: false,
            loss_bits: 0,
            loss_max: 0,
            loss_at: None,
            loss_enabled: preference == IcePreference::Any,
        }
    }
    pub fn resume(&mut self, preference: IcePreference, now: Instant) {
        self.preference = preference;
        self.failures = 0;
        self.last_failure = None;
        self.reconfigured = false;
        self.loss_bits = 0;
        self.failed_transports.clear();
        let _ = now;
        if preference != IcePreference::Any {
            self.loss_enabled = false;
        }
    }
    pub fn signal(&mut self, now: Instant) {
        self.last_signal = now;
    }
    pub fn signal_rtt(&mut self, rtt: u32) {
        self.signal_rtt = rtt;
    }
    pub fn media_rtt(&mut self, rtt: u32) {
        self.udp_rtt = if self.udp_rtt == 0 {
            rtt
        } else {
            (i64::from(self.udp_rtt) + (i64::from(rtt) - i64::from(self.udp_rtt)) / 2) as u32
        };
    }
    pub fn path(
        &mut self,
        transport: TransportId,
        connection: IceConnection,
        first_connected: Option<Instant>,
    ) {
        self.paths.insert(transport, (connection, first_connected));
    }
    /// Engines that only emit a connected event still establish ICE. Keep
    /// the earlier ICE timestamp when the selected path was already reported.
    pub(crate) fn connected(&mut self, transport: TransportId, now: Instant) {
        let (_, first) = self.paths.entry(transport).or_default();
        first.get_or_insert(now);
    }

    /// Go ICEHasEverConnected uses each PC's iceFirstConnectedAt, which
    /// resetShortConn clears independently on a failure-driven ICE restart.
    pub(crate) fn has_ice_connection_history(&self) -> bool {
        self.paths.values().any(|(_, first)| first.is_some())
    }

    fn fresh(&self, now: Instant) -> bool {
        now.checked_duration_since(self.last_signal)
            .is_some_and(|d| d < Duration::from_secs(15))
    }
    /// Go passes `iceConnectionInfo.Type` of the transport that failed
    /// (`transportmanager.go:64-68`); the engine records the same thing per transport as its ICE path.
    pub(crate) fn kind(&self, transport: TransportId) -> IceConnection {
        self.paths
            .get(&transport)
            .map_or(IceConnection::Unknown, |(kind, _)| *kind)
    }
    pub fn failed(
        &mut self,
        policy: &FallbackPolicy,
        transport: TransportId,
        signal_valid: bool,
        one_shot: bool,
        ice_tcp: bool,
        now: Instant,
    ) -> Option<IcePreference> {
        if !self.failed_transports.insert(transport) {
            return None;
        }
        let short = self
            .paths
            .get(&transport)
            .and_then(|(_, at)| *at)
            .is_some_and(|at| {
                now.checked_duration_since(at)
                    .is_some_and(|d| d < Duration::from_secs(90))
            });
        let failed = self.kind(transport);
        self.failed_inner(policy, failed, short, signal_valid, one_shot, ice_tcp, now)
    }
    pub fn tcp_timed_out(
        &mut self,
        policy: &FallbackPolicy,
        transport: TransportId,
        signal_valid: bool,
        one_shot: bool,
        ice_tcp: bool,
        now: Instant,
    ) -> Option<IcePreference> {
        if !self.failed_transports.insert(transport) {
            return None;
        }
        let failed = self.kind(transport);
        self.failed_inner(policy, failed, true, signal_valid, one_shot, ice_tcp, now)
    }

    /// A short connection can be reported by both the server and the client.
    /// Keep the server's choice until resume applies the next ICE configuration.
    pub fn client_reconnect(
        &mut self,
        policy: &FallbackPolicy,
        transport: TransportId,
        signal_valid: bool,
        one_shot: bool,
        ice_tcp: bool,
        now: Instant,
    ) -> Option<IcePreference> {
        let short = self
            .paths
            .get(&transport)
            .and_then(|(_, at)| *at)
            .is_some_and(|at| {
                now.checked_duration_since(at)
                    .is_some_and(|d| d < Duration::from_secs(90))
            });
        if !short {
            return None;
        }
        let failed = self.kind(transport);
        self.failed_inner(policy, failed, true, signal_valid, one_shot, ice_tcp, now)
    }

    fn failed_inner(
        &mut self,
        policy: &FallbackPolicy,
        failed: IceConnection,
        short: bool,
        signal_valid: bool,
        one_shot: bool,
        ice_tcp: bool,
        now: Instant,
    ) -> Option<IcePreference> {
        if !policy.allow_tcp || one_shot || self.reconfigured {
            return None;
        }
        if !signal_valid || !self.fresh(now) {
            self.failures = 0;
            self.last_failure = None;
            return None;
        }
        // Go `transportmanager.go:874-877`: a transport that never established a connection type
        // cannot date itself, so with a preference in force it is treated as a short connection.
        let short =
            short || (failed == IceConnection::Unknown && self.preference != IcePreference::Any);
        let lowest = self
            .paths
            .values()
            .map(|(kind, _)| *kind)
            .max()
            .unwrap_or_default();
        if !short {
            self.failures = self.failures.wrapping_add(1);
            let previous = self.last_failure.replace(now);
            if self.failures < 2
                || previous.is_none_or(|last| {
                    now.saturating_duration_since(last) > Duration::from_secs(60)
                })
            {
                return None;
            }
        }
        let next = if failed == IceConnection::Udp && self.preference != IcePreference::Any {
            // Go `getNext` (`transportmanager.go:887-889`, absent from v1.13.10): the failed UDP pair
            // is older than the preference in force, which this transport's ICE restart applies, so
            // the ladder does not move.
            self.preference
        } else if failed == IceConnection::Unknown
            && self.preference == IcePreference::Tcp
            && policy.turns_enabled
        {
            // Go `transportmanager.go:891-893`: the transport never connected in TCP mode, so try
            // TURN/TLS exactly as for a failed ICE/TCP connection.
            IcePreference::Tls
        } else {
            match lowest {
                IceConnection::Udp if self.preference == IcePreference::Any => {
                    // Go `canUseICETCP` (`transportmanager.go:1134-1140`): TCP mode drops the UDP
                    // candidates, so the node has to offer ICE/TCP itself, not merely the client.
                    // The listener clause gates only this step; TURN/TLS stays reachable below.
                    if ice_tcp
                        && policy.node_tcp
                        && (policy.rtt_threshold_ms == 0
                            || i64::from(self.signal_rtt) < policy.rtt_threshold_ms)
                    {
                        IcePreference::Tcp
                    } else if policy.turns_enabled {
                        IcePreference::Tls
                    } else {
                        IcePreference::Any
                    }
                }
                IceConnection::Tcp if policy.turns_enabled => IcePreference::Tls,
                IceConnection::Tcp | IceConnection::Turn => self.preference,
                _ => IcePreference::Any,
            }
        };
        if next == self.preference {
            return None;
        }
        self.preference = next;
        self.reconfigured = true;
        self.failures = 0;
        self.last_failure = None;
        self.loss_bits = 0;
        if next != IcePreference::Any {
            self.loss_enabled = false
        }
        Some(next)
    }
    /// Genuine RR fraction loss. Preserve MediaLossProxy's max aggregation and
    /// strict >1s callback interval; periodic averaged PeerStats are not a substitute.
    pub fn receiver_loss(
        &mut self,
        policy: &FallbackPolicy,
        loss: u8,
        signal_valid: bool,
        one_shot: bool,
        ice_tcp: bool,
        now: Instant,
    ) -> bool {
        if !self.loss_enabled {
            return false;
        }
        self.loss_max = self.loss_max.max(loss);
        if self
            .loss_at
            .is_some_and(|last| now.saturating_duration_since(last) <= Duration::from_secs(1))
        {
            return false;
        }
        let loss = std::mem::take(&mut self.loss_max);
        self.loss_at = Some(now);
        if policy.rtt_threshold_ms == 0 || !policy.allow_udp_unstable {
            return false;
        }
        self.loss_bits = self.loss_bits.wrapping_shl(1);
        if loss < 63 {
            return false;
        }
        self.loss_bits |= 1;
        if self.loss_bits.count_ones() < 20
            || self.udp_rtt == 0
            || self.signal_rtt >= ((self.udp_rtt as f32) * 1.3) as u32
            || i64::from(self.signal_rtt) >= policy.rtt_threshold_ms
            || !self.fresh(now)
        {
            return false;
        }
        self.loss_bits = 0;
        // Go `onMediaLossUpdate` names the failing type itself: `handleConnectionFailed(true,
        // ICEConnectionTypeUDP)` (`transportmanager.go:1077`).
        self.failed_inner(
            policy,
            IceConnection::Udp,
            true,
            signal_valid,
            one_shot,
            ice_tcp,
            now,
        );
        // Go always invokes its participant failure callback after this condition,
        // even if AllowTCPFallback disabled prevents a preference change.
        true
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn connected(now: Instant, connection: IceConnection) -> (TransportFallback, TransportId) {
        let mut state = TransportFallback::new(IcePreference::Any, now);
        let id = TransportId::next();
        state.path(id, connection, Some(now));
        (state, id)
    }
    #[test]
    fn source_fallback_short_failure_exact_rtt_capability_turn_and_signal_gates() {
        let now = Instant::now();
        // Each row is the pre-existing eight ladder inputs, then `node_tcp` (Go's `TCPMuxListener !=
        // nil` half of `canUseICETCP`, absent from v1.13.10) and the expected ladder move.
        for (case, node_tcp, expected) in [
            (
                (0, 999, true, false, true, true, false, 0),
                true,
                Some(IcePreference::Tcp),
            ),
            (
                (50, 49, true, false, true, true, false, 0),
                true,
                Some(IcePreference::Tcp),
            ),
            ((50, 50, true, false, true, true, false, 0), true, None),
            ((-1, 0, true, false, true, true, false, 0), true, None),
            (
                (50, 50, true, true, true, true, false, 0),
                true,
                Some(IcePreference::Tls),
            ),
            (
                (0, 0, false, true, true, true, false, 0),
                true,
                Some(IcePreference::Tls),
            ),
            ((0, 0, false, false, true, true, false, 0), true, None),
            ((0, 0, true, true, false, true, false, 0), true, None),
            ((0, 0, true, true, true, false, false, 0), true, None),
            ((0, 0, true, true, true, true, true, 0), true, None),
            ((0, 0, true, true, true, true, false, 15), true, None),
            // A node without an ICE/TCP listener cannot step onto TCP, so `getNext` falls through to
            // `ICT_NONE` even though the client supports ICE/TCP and the threshold clause passes: the
            // two halves of `canUseICETCP` are conjunctive.
            ((0, 999, true, false, true, true, false, 0), false, None),
            ((50, 49, true, false, true, true, false, 0), false, None),
            // The listener removes only the TCP step, never the TURN/TLS fallback.
            (
                (0, 0, true, true, true, true, false, 0),
                false,
                Some(IcePreference::Tls),
            ),
            // Same inputs as the previous row with the listener back, so the refusal above is the
            // listener's absence rather than this table's TURN or RTT values.
            (
                (0, 0, true, true, true, true, false, 0),
                true,
                Some(IcePreference::Tcp),
            ),
        ] {
            let (threshold, rtt, ice_tcp, turns, allow, signal_valid, one_shot, age) = case;
            let policy = FallbackPolicy::new(allow, threshold, false, turns, node_tcp);
            let (mut state, id) = connected(now, IceConnection::Udp);
            state.signal_rtt(rtt);
            assert_eq!(
                state.failed(
                    &policy,
                    id,
                    signal_valid,
                    one_shot,
                    ice_tcp,
                    now + Duration::from_secs(age)
                ),
                expected
            );
            assert_eq!(
                state.failed(
                    &policy,
                    id,
                    signal_valid,
                    one_shot,
                    ice_tcp,
                    now + Duration::from_secs(age)
                ),
                None,
                "one physical failure cannot be counted twice"
            );
        }
    }
    #[test]
    fn source_lowest_priority_of_both_pcs_and_long_connection_two_failure_window() {
        let now = Instant::now();
        let policy = FallbackPolicy::new(true, 0, false, true, true);
        let (mut state, udp) = connected(now, IceConnection::Udp);
        let tcp = TransportId::next();
        state.path(tcp, IceConnection::Tcp, Some(now));
        assert_eq!(
            state.failed(&policy, udp, true, false, true, now),
            Some(IcePreference::Tls),
            "both PC path types determine the next choice"
        );
        let (mut state, a) = connected(now, IceConnection::Udp);
        let b = TransportId::next();
        state.path(b, IceConnection::Udp, Some(now));
        let at = now + Duration::from_secs(90);
        state.signal(at);
        assert_eq!(
            state.failed(&policy, a, true, false, true, at),
            None,
            "90s exactly is not short"
        );
        assert_eq!(state.failed(&policy, a, true, false, true, at), None);
        assert_eq!(
            state.failed(&policy, b, true, false, true, at),
            Some(IcePreference::Tcp)
        );
    }
    #[test]
    fn source_cache_expires_at_five_minutes_no_touch_on_hit_and_room_project_identity_isolation() {
        let now = Instant::now();
        let policy = FallbackPolicy::default();
        let clone = policy.clone();
        let room = RoomKey::new(crate::ids::ProjectId::local(), "cache");
        let identity = Identity::from("one");
        policy.remember(&room, &identity, IcePreference::Tcp, now);
        assert_eq!(
            clone.cached(&room, &identity, now + Duration::from_secs(299)),
            IcePreference::Tcp
        );
        assert_eq!(
            clone.cached(&room, &identity, now + Duration::from_secs(300)),
            IcePreference::Any
        );
        assert_eq!(
            clone.cached(&room, &Identity::from("other"), now),
            IcePreference::Any
        );
        assert_eq!(
            clone.cached(
                &RoomKey::new(crate::ids::ProjectId::local(), "other"),
                &identity,
                now
            ),
            IcePreference::Any
        );
    }
    #[test]
    fn source_actual_rr_loss_max_aggregation_twenty_of_thirtytwo_rtt_and_resume_reset() {
        let now = Instant::now();
        let policy = FallbackPolicy::new(true, 100, true, false, true);
        let (mut state, _) = connected(now, IceConnection::Udp);
        state.signal_rtt(10);
        state.media_rtt(100);
        assert!(!state.receiver_loss(&policy, 62, true, false, true, now));
        for i in 1..20 {
            let at = now + Duration::from_millis(i * 1001);
            state.signal(at);
            assert!(!state.receiver_loss(&policy, 63, true, false, true, at));
        }
        let at = now + Duration::from_millis(20 * 1001);
        state.signal(at);
        assert!(state.receiver_loss(&policy, 63, true, false, true, at));
        assert_eq!(state.preference, IcePreference::Tcp);
        assert!(
            !state.receiver_loss(&policy, 255, true, false, true, at + Duration::from_secs(2)),
            "nondefault ICE preference disconnects MediaLossProxy callback"
        );
        state.resume(IcePreference::Tcp, at);
        assert!(!state.reconfigured);
        let (mut state, _) = connected(now, IceConnection::Udp);
        state.media_rtt(100);
        state.signal_rtt(130);
        for i in 0..32 {
            let at = now + Duration::from_millis(i * 1001);
            state.signal(at);
            assert!(!state.receiver_loss(&policy, 255, true, false, true, at));
        }
        assert_eq!(
            state.preference,
            IcePreference::Any,
            "strict relative RTT comparison excludes equality"
        );
    }
    #[test]
    fn source_the_loss_driven_fallback_also_needs_the_node_listener() {
        // Go reaches the same `getNext` arm from `onMediaLossUpdate` (`transportmanager.go:1059-1085`,
        // which calls `handleConnectionFailed(true, ICEConnectionTypeUDP)`), so the v1.14.1 listener
        // clause gates the loss-driven step too. The callback itself is Go's
        // `OnSubscriberConnectionFailed`-equivalent invocation, which happens regardless of whether the
        // ladder moved, so a refusal has to report `true` while leaving the preference alone.
        let now = Instant::now();
        for (node_tcp, turns, expected) in [
            (true, false, IcePreference::Tcp),
            (false, false, IcePreference::Any),
            (false, true, IcePreference::Tls),
        ] {
            let policy = FallbackPolicy::new(true, 100, true, turns, node_tcp);
            let (mut state, _) = connected(now, IceConnection::Udp);
            state.signal_rtt(10);
            state.media_rtt(100);
            for i in 1..20 {
                let at = now + Duration::from_millis(i * 1001);
                state.signal(at);
                assert!(
                    !state.receiver_loss(&policy, 63, true, false, true, at),
                    "node_tcp {node_tcp}: {i}th sample cannot fire yet"
                );
            }
            let at = now + Duration::from_millis(20 * 1001);
            state.signal(at);
            assert!(
                state.receiver_loss(&policy, 63, true, false, true, at),
                "node_tcp {node_tcp}: the loss callback fires whatever the ladder decides"
            );
            assert_eq!(
                state.preference, expected,
                "node_tcp {node_tcp} turns {turns}"
            );
        }
    }
    #[test]
    fn source_supported_candidate_protocol_lowers_to_a_transport_this_node_offers() {
        // Go `supportedCandidateProtocol` (`roommanager.go:1261-1270`): the switch is ordered, so a
        // TLS preference is honoured only by `IsTURNSEnabled` and otherwise degrades to ICE/TCP
        // whenever the listener exists; an unknown or absent preference reaches the fall-through and
        // is indistinguishable from no preference. The lowering is idempotent, which is why Go's
        // resume path can lower an already-lowered value (`roommanager.go:1241`) without effect.
        let now = Instant::now();
        let room = RoomKey::new(crate::ids::ProjectId::local(), "supported");
        let identity = Identity::from("one");
        for (want, turns, node_tcp, expected) in [
            (IcePreference::Any, false, false, IcePreference::Any),
            (IcePreference::Any, true, true, IcePreference::Any),
            (IcePreference::Tcp, false, false, IcePreference::Any),
            (IcePreference::Tcp, false, true, IcePreference::Tcp),
            (IcePreference::Tcp, true, true, IcePreference::Tcp),
            (IcePreference::Tls, true, false, IcePreference::Tls),
            (IcePreference::Tls, true, true, IcePreference::Tls),
            (IcePreference::Tls, false, false, IcePreference::Any),
            (IcePreference::Tls, false, true, IcePreference::Tcp),
        ] {
            let policy = FallbackPolicy::new(true, 0, false, turns, node_tcp);
            assert_eq!(
                policy.supported(want),
                expected,
                "want {want:?} turns {turns} node_tcp {node_tcp}"
            );
            assert_eq!(policy.supported(policy.supported(want)), expected);
            // A join seeds the transport state through `resolve`, so the lowered value is what the
            // client is configured with, never the raw request.
            policy.remember(&room, &identity, IcePreference::Any, now);
            assert_eq!(
                policy.resolve(policy.cached(&room, &identity, now), want),
                expected
            );
        }
    }
    #[test]
    fn source_get_ice_config_returns_the_cache_untouched_unless_the_client_is_stronger() {
        // Go `getIceConfig` (`roommanager.go:1246-1258`): the comparison is against
        // `PreferenceSubscriber` with `<=`, so an equal preference keeps the cached row (and its
        // identity-scoped lifetime) rather than re-deriving one, and only a strictly stronger
        // *lowered* client preference replaces it.
        let now = Instant::now();
        let room = RoomKey::new(crate::ids::ProjectId::local(), "get-ice-config");
        let identity = Identity::from("one");
        use crate::transport_fallback::IcePreference::{Any, Tcp, Tls};
        for (cached, client, turns, node_tcp, expected) in [
            (Any, Any, true, true, Any),
            (Tcp, Any, true, true, Tcp),
            (Any, Tcp, false, false, Any),
            (Any, Tcp, false, true, Tcp),
            (Tcp, Tls, false, true, Tcp),
            (Tcp, Tls, true, true, Tls),
            (Tls, Tcp, true, true, Tls),
            (Tls, Any, true, true, Tls),
        ] {
            let policy = FallbackPolicy::new(true, 0, false, turns, node_tcp);
            policy.remember(&room, &identity, cached, now);
            let seen = policy.cached(&room, &identity, now);
            assert_eq!(
                seen, cached,
                "the cache stores the learned preference verbatim"
            );
            assert_eq!(
                policy.resolve(seen, client),
                expected,
                "cache {cached:?} client {client:?} turns {turns} node_tcp {node_tcp}"
            );
        }
    }
    #[test]
    fn source_resume_preference_only_falls_back_to_the_join_value_for_udp() {
        // Go `resumeCandidateProtocol` (`roommanager.go:1340-1345`) tests `requested != UDP`, so any
        // named preference a resume carries wins, and only the zero value resurrects the one this
        // participant joined with (`participant.GetCandidateProtocol()`, stored raw at
        // `roommanager.go:567` and never lowered or overwritten).
        for (requested, joined, expected) in [
            (IcePreference::Any, IcePreference::Any, IcePreference::Any),
            (IcePreference::Any, IcePreference::Tcp, IcePreference::Tcp),
            (IcePreference::Any, IcePreference::Tls, IcePreference::Tls),
            (IcePreference::Tcp, IcePreference::Tls, IcePreference::Tcp),
            (IcePreference::Tls, IcePreference::Tcp, IcePreference::Tls),
        ] {
            assert_eq!(
                FallbackPolicy::resume_preference(requested, joined),
                expected,
                "requested {requested:?} joined {joined:?}"
            );
        }
    }
    #[test]
    fn source_never_connected_transport_is_short_only_with_a_preference_in_force() {
        // Go `handleConnectionFailed` (`transportmanager.go:874-877`): `failed == Unknown` with a
        // preference in force forces `isShortLived`, because a transport that never connected cannot
        // date itself. Without a preference the same failure is long, so the first one only counts.
        let now = Instant::now();
        let policy = FallbackPolicy::new(true, 0, false, false, true);
        let never = TransportId::next();
        let at = now + Duration::from_secs(600);
        let mut plain = TransportFallback::new(IcePreference::Any, at);
        assert_eq!(
            plain.failed(&policy, never, true, false, true, at),
            None,
            "the pre-existing rule still needs two failures inside a minute"
        );
        assert_eq!(plain.preference, IcePreference::Any);
        assert_eq!(plain.failures, 1, "the counted failure is the only effect");
        // The same failure with TLS in force moves immediately: `lowest` is Unknown too, so
        // `getNext` falls through to `ICT_NONE` (`transportmanager.go:899, 925`).
        let mut preferred = TransportFallback::new(IcePreference::Tls, at);
        assert_eq!(
            preferred.failed(&policy, never, true, false, true, at),
            Some(IcePreference::Any),
            "one never-connected failure is enough once a preference is in force"
        );
        assert!(preferred.reconfigured);
    }
    #[test]
    fn source_failed_udp_pair_older_than_a_preference_leaves_the_ladder_alone() {
        // Go `getNext` (`transportmanager.go:887-889`, absent from v1.13.10): the failing transport
        // reached UDP and a preference is already in force, so the ladder answers with that
        // preference and the caller sees no move, even though this failure is short and ICE/TCP plus
        // TURN/TLS are both available.
        let now = Instant::now();
        let policy = FallbackPolicy::new(true, 0, false, true, true);
        for preference in [IcePreference::Tcp, IcePreference::Tls] {
            let (mut state, udp) = connected(now, IceConnection::Udp);
            state.preference = preference;
            assert_eq!(
                state.failed(&policy, udp, true, false, true, now),
                None,
                "{preference:?} must survive a UDP failure"
            );
            assert!(
                !state.reconfigured,
                "{preference:?} must not consume the one restart per session"
            );
        }
        // Same transport, no preference: the ladder does move, which is what makes the two rows
        // above a decision rather than an absence of candidates.
        let (mut control, udp) = connected(now, IceConnection::Udp);
        control.signal_rtt(10);
        assert_eq!(
            control.failed(&policy, udp, true, false, true, now),
            Some(IcePreference::Tcp)
        );
    }
    #[test]
    fn client_report_cannot_undo_server_fallback_before_ice_restart() {
        // Go TestClientReconnectFallback: publisher still has its old UDP
        // pair, subscriber never established a pair in TCP mode.
        let now = Instant::now();
        let policy = FallbackPolicy::new(true, 0, false, true, true);
        let publisher = TransportId::next();
        let subscriber = TransportId::next();
        let mut state = TransportFallback::new(IcePreference::Tcp, now);
        state.path(publisher, IceConnection::Udp, Some(now));
        state.path(subscriber, IceConnection::Unknown, Some(now));
        assert_eq!(
            state.failed(&policy, subscriber, true, false, true, now),
            Some(IcePreference::Tls)
        );
        assert_eq!(
            state.client_reconnect(&policy, subscriber, true, false, true, now),
            None,
            "the same failure already selected TLS"
        );
        assert_eq!(state.preference, IcePreference::Tls);

        // Once the restart applies the preference, a new failure can
        // select a different transport again.
        state.resume(IcePreference::Tls, now);
        assert_eq!(
            state.client_reconnect(&policy, subscriber, true, false, true, now),
            Some(IcePreference::Any)
        );
    }

    #[test]
    fn source_never_connected_tcp_preference_escalates_to_turn_tls() {
        // Go `getNext` (`transportmanager.go:891-893`): a transport that never connected while
        // preferring TCP tries TURN/TLS exactly as a failed ICE/TCP pair does. Without TURN the
        // same failure falls through to `ICT_NONE`, so the escalation is the gate being graded.
        let now = Instant::now();
        let never = TransportId::next();
        let turn = FallbackPolicy::new(true, 0, false, true, true);
        let no_turn = FallbackPolicy::new(true, 0, false, false, true);
        let mut state = TransportFallback::new(IcePreference::Tcp, now);
        assert_eq!(
            state.failed(&turn, never, true, false, true, now),
            Some(IcePreference::Tls),
            "never connected + TCP preference + TURN means TLS"
        );
        let mut state = TransportFallback::new(IcePreference::Tcp, now);
        assert_eq!(
            state.failed(&no_turn, never, true, false, true, now),
            Some(IcePreference::Any),
            "no TURN means the ladder falls through to no preference"
        );
        // An Any preference cannot take that branch even with TURN available.
        let mut plain = TransportFallback::new(IcePreference::Any, now);
        assert_eq!(
            plain.failed(&turn, never, true, false, true, now),
            None,
            "no preference in force, so no escalation and no move to report"
        );
    }
}
