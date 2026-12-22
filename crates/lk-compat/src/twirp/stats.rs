//! `livekit_node_twirp_request_status` / `livekit_node_twirp_request_latency_ms`.
//!
//! Upstream records both from chained twirp server hooks (`pkg/service/twirp.go:174-237`,
//! installed at `pkg/service/server.go:109-113`) into the vectors declared at
//! `pkg/telemetry/prometheus/node.go:75-93`. A request is counted once, at `ResponseSent`,
//! and only for a path the mux routed to one of the five registered services: the auth
//! middleware's 401 and the mux default 404 never reach a hook.

use std::sync::Mutex;
use std::time::Duration;

/// `promTwirpRequestLatency` buckets, in milliseconds (`node.go:91`).
pub const LATENCY_BUCKETS_MS: [u64; 13] = [
    5, 10, 25, 50, 100, 250, 500, 1000, 2500, 5000, 10000, 30000, 60000,
];

/// `httpStatusFamily` (`pkg/service/twirp.go:216-228`): 4xx and 5xx are collapsed, every
/// other numeric status is its own family, and a non-numeric status yields an empty label.
pub fn status_family(status: u16) -> String {
    match status {
        400..=499 => "4xx".to_string(),
        500..=599 => "5xx".to_string(),
        _ => status.to_string(),
    }
}

#[derive(Default)]
struct Latency {
    /// One count per bucket, the trailing slot standing for `+Inf`.
    buckets: [u64; LATENCY_BUCKETS_MS.len() + 1],
    sum_ms: u64,
    count: u64,
}

impl Latency {
    fn observe(&mut self, millis: u64) {
        for (idx, bound) in LATENCY_BUCKETS_MS.iter().enumerate() {
            if millis <= *bound {
                self.buckets[idx] += 1;
            }
        }
        self.buckets[LATENCY_BUCKETS_MS.len()] += 1;
        self.sum_ms = self.sum_ms.wrapping_add(millis);
        self.count += 1;
    }
}

/// Key order matches the label sort of the exposition (`code, method, service, status` and
/// `method, service, status`), so a snapshot renders without further sorting.
#[derive(Default)]
struct Inner {
    status: std::collections::BTreeMap<(String, String, String, String), u64>,
    latency: std::collections::BTreeMap<(String, String, String), Latency>,
}

pub struct TwirpStats {
    inner: Mutex<Inner>,
}

/// One rendered child of `livekit_node_twirp_request_status`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StatusChild {
    pub code: String,
    pub method: String,
    pub service: String,
    pub status: String,
    pub count: u64,
}

/// One rendered child of `livekit_node_twirp_request_latency_ms`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LatencyChild {
    pub method: String,
    pub service: String,
    pub status: String,
    /// Cumulative counts, aligned with `LATENCY_BUCKETS_MS`, plus the `+Inf` total.
    pub buckets: Vec<u64>,
    pub sum_ms: u64,
    pub count: u64,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct TwirpSnapshot {
    pub status: Vec<StatusChild>,
    pub latency: Vec<LatencyChild>,
}

impl TwirpSnapshot {
    pub fn is_empty(&self) -> bool {
        self.status.is_empty() && self.latency.is_empty()
    }
}

impl Default for TwirpStats {
    fn default() -> Self {
        Self::new()
    }
}

impl TwirpStats {
    pub fn new() -> Self {
        Self {
            inner: Mutex::new(Inner::default()),
        }
    }

    /// `RecordTwirpRequestStatus` + `RecordTwirpRequestLatency`, which upstream calls once per
    /// response from the two hooks. `method` is `None` while the request is unrouted: the
    /// generated handler sets `MethodName` inside the per-method sub-handler, after the POST,
    /// service, prefix, known-method and Content-Type checks (`livekit_room.twirp.go:1564-1583`,
    /// `:1641-1656`, `:1682`).
    pub fn record(
        &self,
        service: &str,
        method: Option<&str>,
        status: u16,
        code: &str,
        elapsed: Duration,
    ) {
        let family = status_family(status);
        let method = method.unwrap_or_default().to_string();
        // `Duration.Milliseconds()` truncates toward zero.
        let millis = elapsed.as_millis().try_into().unwrap_or(u64::MAX);
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        *inner
            .status
            .entry((
                code.to_string(),
                method.clone(),
                service.to_string(),
                family.clone(),
            ))
            .or_default() += 1;
        inner
            .latency
            .entry((method, service.to_string(), family))
            .or_default()
            .observe(millis);
    }

    pub fn snapshot(&self) -> TwirpSnapshot {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        TwirpSnapshot {
            status: inner
                .status
                .iter()
                .map(|((code, method, service, status), count)| StatusChild {
                    code: code.clone(),
                    method: method.clone(),
                    service: service.clone(),
                    status: status.clone(),
                    count: *count,
                })
                .collect(),
            latency: inner
                .latency
                .iter()
                .map(|((method, service, status), h)| LatencyChild {
                    method: method.clone(),
                    service: service.clone(),
                    status: status.clone(),
                    buckets: h.buckets.to_vec(),
                    sum_ms: h.sum_ms,
                    count: h.count,
                })
                .collect(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn status_families_follow_http_status_family() {
        assert_eq!(status_family(200), "200");
        assert_eq!(status_family(204), "204");
        assert_eq!(status_family(400), "4xx");
        assert_eq!(status_family(404), "4xx");
        assert_eq!(status_family(429), "4xx");
        assert_eq!(status_family(500), "5xx");
        assert_eq!(status_family(503), "5xx");
        assert_eq!(status_family(301), "301");
    }

    #[test]
    fn an_unrouted_request_keeps_the_method_label_empty() {
        let stats = TwirpStats::new();
        stats.record(
            "RoomService",
            None,
            404,
            "bad_route",
            Duration::from_millis(2),
        );
        let snap = stats.snapshot();
        assert_eq!(
            snap.status,
            vec![StatusChild {
                code: "bad_route".into(),
                method: String::new(),
                service: "RoomService".into(),
                status: "4xx".into(),
                count: 1,
            }]
        );
        assert_eq!(snap.latency[0].method, "");
        assert_eq!(snap.latency[0].count, 1);
    }

    #[test]
    fn counts_and_milliseconds_accumulate_per_label_set() {
        let stats = TwirpStats::new();
        for _ in 0..3 {
            stats.record(
                "RoomService",
                Some("CreateRoom"),
                200,
                "",
                Duration::from_micros(900),
            );
        }
        stats.record(
            "RoomService",
            Some("ListRooms"),
            401,
            "unauthenticated",
            Duration::ZERO,
        );
        let snap = stats.snapshot();
        assert_eq!(
            snap.status,
            vec![
                StatusChild {
                    code: String::new(),
                    method: "CreateRoom".into(),
                    service: "RoomService".into(),
                    status: "200".into(),
                    count: 3,
                },
                StatusChild {
                    code: "unauthenticated".into(),
                    method: "ListRooms".into(),
                    service: "RoomService".into(),
                    status: "4xx".into(),
                    count: 1,
                },
            ],
            "children sort by code, then method, as the exposition orders label pairs"
        );
        // 900 us truncates to 0 ms, so every observation lands in the first bucket only.
        assert_eq!(snap.latency[0].buckets[0], 3);
        assert_eq!(snap.latency[0].sum_ms, 0);
        assert_eq!(snap.latency[0].count, 3);
    }

    #[test]
    fn buckets_are_cumulative_and_the_last_slot_holds_every_observation() {
        let stats = TwirpStats::new();
        stats.record(
            "Egress",
            Some("StartEgress"),
            200,
            "",
            Duration::from_millis(7),
        );
        stats.record(
            "Egress",
            Some("StartEgress"),
            200,
            "",
            Duration::from_millis(120_000),
        );
        let snap = stats.snapshot();
        let child = &snap.latency[0];
        assert_eq!(child.buckets.len(), LATENCY_BUCKETS_MS.len() + 1);
        assert_eq!(child.buckets[..3], [0, 1, 1], "7 ms is in le=10 and above");
        assert_eq!(*child.buckets.last().unwrap(), 2);
        assert_eq!(child.sum_ms, 120_007);
        assert_eq!(child.count, 2);
    }
}
