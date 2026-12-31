//! Participant token revocation (`pkg/service/{revoketokenclient,auth,localstore,redisstore}.go`).
//!
//! A revocation is one wall-clock cutoff per (room, participant) pair, kept for a TTL. A token
//! whose `nbf` (or `iat` when `nbf` is absent) predates the cutoff by more than a minute of leeway
//! stops authenticating, in every chain that runs the API-key middleware.

use std::collections::{BTreeMap, HashMap};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use crate::redis_endpoint::{ManagedLease, SharedConnection};

/// `tokenRevocationLeeway` (`auth.go:140`): tolerance for clock skew between issuer and server.
pub const REVOCATION_LEEWAY_SECS: i64 = 60;
/// `tokenRevocationDefaultTTL` (`revoketokenclient.go:26`): `tokenDefaultTTL` (10 m,
/// `roommanager.go:65`) plus 70 s.
pub const DEFAULT_TTL: Duration = Duration::from_secs(11 * 60 + 10);
/// `tokenRevocationCleanupInterval` (`localstore.go:31`).
const CLEANUP_INTERVAL: Duration = Duration::from_secs(60);
/// `participantRevocationPrefix` (`utils.go:547`).
const REVOCATION_PREFIX: &str = "token_revocation";
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// `GenRoomParticipantRevocationIdentifier` (`utils.go:549-551`). Both names are query-escaped,
/// which is what keeps `("b:participant:c", "a")` apart from `("c", "a:participant:b")`.
pub fn revocation_key(identity: &str, room: &str) -> String {
    format!(
        "{REVOCATION_PREFIX}:room:{}:participant:{}",
        go_query_escape(room),
        go_query_escape(identity)
    )
}

/// Go `net/url.QueryEscape` (`encodeQueryComponent`): alphanumerics and `-_.~` pass through, a
/// space becomes `+`, every other byte is `%XX` with uppercase hex. Unlike path escaping, `/` and
/// `:` are escaped, which is the property the key format above relies on.
fn go_query_escape(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    for b in raw.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            b' ' => out.push('+'),
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

/// Store failures. The middleware never shows them to the caller (`auth.go:116-122` writes a
/// fixed body), so this text only reaches the log line.
#[derive(Clone, Debug, thiserror::Error)]
pub enum RevocationError {
    #[error("{context}: {source}")]
    Redis {
        context: &'static str,
        source: redis::RedisError,
    },
}

/// `TokenRevocationStore` (`interfaces.go:124-127`). `not_before` is truncated to whole seconds
/// where Go's `LocalStore` does it (`localstore.go:326`); the Redis leg carries seconds either
/// way because the Lua script stores `ARGV[1]` numerically.
pub trait TokenRevocationStore: Send + Sync + 'static {
    fn revoke_room_participant(
        &self,
        room: String,
        identity: String,
        not_before: SystemTime,
        ttl: Duration,
    ) -> BoxFuture<'_, Result<(), RevocationError>>;

    /// `IsRoomParticipantRevoked`'s bool plus time, folded into one option: `Some(cutoff unix
    /// seconds)` means revoked.
    fn is_room_participant_revoked(
        &self,
        identity: String,
        room: String,
    ) -> BoxFuture<'_, Result<Option<i64>, RevocationError>>;
}

struct LocalRevocation {
    not_before: i64,
    expires_at: Duration,
    /// Expiry-queue tie-break: two revocations expiring together keep insertion order, like
    /// `queueTokenRevocationLocked` inserting after the first element that is not later.
    seq: u64,
}

/// Keep the wall-clock JWT cutoff separate from elapsed TTL and cleanup
/// time, as Go's time.Now().Add(ttl) does with its monotonic reading.
pub struct LocalRevocationStore {
    epoch: Instant,
    state: RwLock<LocalRevocations>,
}

impl Default for LocalRevocationStore {
    fn default() -> Self {
        Self {
            epoch: Instant::now(),
            state: RwLock::default(),
        }
    }
}

#[derive(Default)]
struct LocalRevocations {
    revocations: HashMap<String, LocalRevocation>,
    queue: BTreeMap<(Duration, u64), String>,
    next_seq: u64,
    last_cleanup: Option<Duration>,
}

impl LocalRevocations {
    fn cleanup_due(&self, now: Duration) -> bool {
        !self.queue.is_empty()
            && self
                .last_cleanup
                .is_none_or(|last| now.saturating_sub(last) >= CLEANUP_INTERVAL)
    }

    fn cleanup(&mut self, now: Duration) {
        // Another reader may have completed the sweep before we got the write lock.
        if !self.cleanup_due(now) {
            return;
        }
        self.last_cleanup = Some(now);
        while self
            .queue
            .first_key_value()
            .is_some_and(|((at, _), _)| *at <= now)
        {
            if let Some((_, key)) = self.queue.pop_first() {
                self.revocations.remove(&key);
            }
        }
    }

    fn revoke(&mut self, key: String, mut cutoff: i64, now: Duration, ttl: Duration) {
        self.cleanup(now);
        let expires_at = now.saturating_add(ttl);
        if let Some(existing) = self.revocations.get_mut(&key) {
            // An expired, unswept record must not extend an old cutoff.
            if now < existing.expires_at {
                cutoff = cutoff.max(existing.not_before);
            }
            if expires_at <= existing.expires_at {
                existing.not_before = cutoff;
                return;
            }
            self.queue.remove(&(existing.expires_at, existing.seq));
        }
        let seq = self.next_seq;
        self.next_seq = seq.wrapping_add(1);
        self.queue.insert((expires_at, seq), key.clone());
        self.revocations.insert(
            key,
            LocalRevocation {
                not_before: cutoff,
                expires_at,
                seq,
            },
        );
    }
}

#[cfg(test)]
impl LocalRevocationStore {
    pub(crate) fn contains(&self, identity: &str, room: &str) -> bool {
        self.state
            .read()
            .unwrap()
            .revocations
            .contains_key(&revocation_key(identity, room))
    }

    pub(crate) fn queued_identities(&self) -> Vec<String> {
        self.state
            .read()
            .unwrap()
            .queue
            .values()
            .map(|key| key.rsplit(':').next().unwrap_or_default().to_owned())
            .collect()
    }

    pub(crate) fn make_cleanup_due(&self) {
        self.state.write().unwrap().last_cleanup = None;
    }

    pub(crate) fn make_cleanup_not_due(&self) {
        self.state.write().unwrap().last_cleanup = Some(self.epoch.elapsed());
    }
}

impl TokenRevocationStore for LocalRevocationStore {
    fn revoke_room_participant(
        &self,
        room: String,
        identity: String,
        not_before: SystemTime,
        ttl: Duration,
    ) -> BoxFuture<'_, Result<(), RevocationError>> {
        Box::pin(async move {
            let key = revocation_key(&identity, &room);
            let cutoff = unix_seconds(not_before);
            let mut state = self.state.write().unwrap();
            state.revoke(key, cutoff, self.epoch.elapsed(), ttl);
            Ok(())
        })
    }

    fn is_room_participant_revoked(
        &self,
        identity: String,
        room: String,
    ) -> BoxFuture<'_, Result<Option<i64>, RevocationError>> {
        Box::pin(async move {
            let key = revocation_key(&identity, &room);
            let state = self.state.read().unwrap();
            let now = self.epoch.elapsed();
            let cutoff = state
                .revocations
                .get(&key)
                .filter(|r| now < r.expires_at)
                .map(|r| r.not_before);
            if state.cleanup_due(now) {
                drop(state);
                self.state.write().unwrap().cleanup(now);
            }
            Ok(cutoff)
        })
    }
}

/// `revokeRoomParticipantScript` (`redisstore.go:965-978`), verbatim: keep the later cutoff and
/// the longer remaining TTL, then write the winner with `PX`.
const REVOKE_SCRIPT: &str = r#"
local notBefore = tonumber(ARGV[1])
local ttl = tonumber(ARGV[2])
local current = tonumber(redis.call("GET", KEYS[1]))
if current ~= nil and current > notBefore then
	notBefore = current
end
local currentTTL = redis.call("PTTL", KEYS[1])
if currentTTL > ttl then
	ttl = currentTTL
end
redis.call("SET", KEYS[1], notBefore, "PX", ttl)
return 1
"#;

/// `RedisStore`'s revocation half (`redisstore.go:980-996`), riding the process-wide pooled
/// command connection like the registry and the room catalog.
pub struct RedisRevocationStore {
    connection: SharedConnection,
}

impl RedisRevocationStore {
    pub fn new(connection: SharedConnection) -> Self {
        Self { connection }
    }

    fn lease(&self) -> ManagedLease<'_> {
        self.connection.begin()
    }
}

impl TokenRevocationStore for RedisRevocationStore {
    fn revoke_room_participant(
        &self,
        room: String,
        identity: String,
        not_before: SystemTime,
        ttl: Duration,
    ) -> BoxFuture<'_, Result<(), RevocationError>> {
        Box::pin(async move {
            // Match go-redis Script.Run. Redis identifies cached Lua by its
            // SHA-1 digest, shared by Go and Rust on each serving node.
            static SCRIPT_ID: std::sync::LazyLock<String> = std::sync::LazyLock::new(|| {
                use sha1::{Digest, Sha1};
                format!("{:x}", Sha1::digest(REVOKE_SCRIPT.as_bytes()))
            });
            let key = revocation_key(&identity, &room);
            let cutoff = unix_seconds(not_before);
            let ttl_ms = i64::try_from(ttl.as_millis()).unwrap_or(i64::MAX);
            let command = |name: &str, script: &str| {
                let mut cmd = redis::cmd(name);
                cmd.arg(script).arg(1).arg(&key).arg(cutoff).arg(ttl_ms);
                cmd
            };
            let mut lease = self.lease();
            let cached = command("EVALSHA", &SCRIPT_ID)
                .query_async::<i64>(&mut lease)
                .await;
            // Fall back only on NOSCRIPT, as in go-redis. Never replay
            // a timeout or a script error, which could extend the expiry.
            match cached {
                Err(error)
                    if error.kind() == redis::ErrorKind::Server(redis::ServerErrorKind::NoScript) =>
                {
                    command("EVAL", REVOKE_SCRIPT)
                        .query_async::<i64>(&mut lease)
                        .await
                }
                result => result,
            }
            .map_err(|source| RevocationError::Redis {
                context: "could not revoke participant tokens",
                source,
            })?;
            Ok(())
        })
    }

    fn is_room_participant_revoked(
        &self,
        identity: String,
        room: String,
    ) -> BoxFuture<'_, Result<Option<i64>, RevocationError>> {
        Box::pin(async move {
            let mut lease = self.lease();
            // Go's `Get(key).Int64()`: a missing key is "not revoked", a value that is not an
            // integer is an error rather than a pass.
            let value: Option<i64> = redis::cmd("GET")
                .arg(revocation_key(&identity, &room))
                .query_async(&mut lease)
                .await
                .map_err(|source| RevocationError::Redis {
                    context: "could not check token revocation",
                    source,
                })?;
            Ok(value)
        })
    }
}

/// `RevokeTokenClient` (`interfaces.go:119-122`). `store: None` is `NilRevokeTokenClient`: every
/// gate answers "not enabled" and nothing is ever written.
pub struct TokenRevocation {
    store: Option<Arc<dyn TokenRevocationStore>>,
    ttl: Duration,
}

impl Default for TokenRevocation {
    fn default() -> Self {
        Self::disabled()
    }
}

impl TokenRevocation {
    pub fn disabled() -> Self {
        Self {
            store: None,
            ttl: DEFAULT_TTL,
        }
    }

    /// `newStoreRevokeTokenClient` (`revoketokenclient.go:44-49`): a non-positive configured TTL
    /// becomes 11m10s there rather than in the config layer, which is why the configured
    /// nanoseconds arrive here untouched.
    pub fn with_store(store: Arc<dyn TokenRevocationStore>, ttl_nanos: i64) -> Self {
        let ttl = if ttl_nanos <= 0 {
            DEFAULT_TTL
        } else {
            Duration::from_nanos(ttl_nanos as u64)
        };
        Self {
            store: Some(store),
            ttl,
        }
    }

    /// `IsRevokeTokenEnabled`: the store's presence is the whole check.
    pub fn is_enabled(&self) -> bool {
        self.store.is_some()
    }

    pub fn ttl(&self) -> Duration {
        self.ttl
    }

    /// `RevokeToken` (`revoketokenclient.go:55-61`). Upstream logs the failure and returns it;
    /// each caller decides whether it replaces the RPC outcome.
    pub async fn revoke_token(
        &self,
        room: &str,
        identity: &str,
        not_before: SystemTime,
    ) -> Result<(), RevocationError> {
        let Some(store) = self.store.as_ref() else {
            return Ok(());
        };
        // `revoketokenclient.go:55-61`: the client, not the caller, warns about a store failure.
        let result = store
            .revoke_room_participant(
                room.to_owned(),
                identity.to_owned(),
                not_before,
                self.ttl,
            )
            .await;
        if let Err(error) = &result {
            tracing::warn!(%error, room, participant = identity, "could not revoke participant tokens");
        }
        result
    }

    pub async fn revoked_at(&self, identity: &str, room: &str) -> Result<Option<i64>, RevocationError> {
        let Some(store) = self.store.as_ref() else {
            return Ok(None);
        };
        store
            .is_room_participant_revoked(identity.to_owned(), room.to_owned())
            .await
    }
}

/// `time.Unix(v, 0)`: every stored cutoff loses its sub-second part.
fn unix_seconds(value: SystemTime) -> i64 {
    match value.duration_since(UNIX_EPOCH) {
        Ok(elapsed) => elapsed.as_secs() as i64,
        // time.Time.Unix returns the containing second, including before 1970.
        Err(error) => {
            let before = error.duration();
            -(before.as_secs() as i128 + i128::from(before.subsec_nanos() != 0)) as i64
        }
    }
}

/// `isTokenRevoked` (`auth.go:139-156`). `nbf` wins over `iat`; a token with neither cannot be
/// placed in time and counts as revoked. Both sides compare as whole seconds, matching the two
/// `.Unix()` calls, and `NumericDate` truncates toward the epoch.
pub fn is_token_revoked(nbf: Option<i64>, iat: Option<i64>, cutoff_unix: i64) -> bool {
    let Some(issued) = nbf.or(iat) else {
        return true;
    };
    // Go's issuedAt.Add(time.Minute).Unix() wraps at the signed Unix
    // second boundary. Keep debug and release builds consistent there.
    cutoff_unix > issued.wrapping_add(REVOCATION_LEEWAY_SECS)
}

/// Bodies the middleware writes; Go's `HandleError`/`handleError` pair (`auth.go:116-124`).
pub const STORE_ERROR_BODY: &str = "could not check token revocation";
pub const REVOKED_BODY: &str = "invalid token: revoked";

/// The middleware's verdict for a verified token (`auth.go:113-125`). The HTTP chain and the
/// WebTransport chain run the same middleware instance, so both render the same two refusals and
/// only the response formatting differs per caller.
#[derive(Debug)]
pub enum RevocationOutcome {
    /// No live store, or a token the gate does not look at (`auth.go:114`).
    Skipped,
    /// The request proceeds.
    Allowed,
    /// 401 `invalid token: revoked`.
    Revoked,
    /// 503 `could not check token revocation`. The detail stays in the log: a store error can
    /// carry internal addresses (`auth.go:117`).
    StoreError(RevocationError),
}

/// `auth.go:113-125` in full: precondition, store lookup, then the leeway comparison.
pub async fn check(
    revocations: &TokenRevocation,
    token: &crate::auth::VerifiedToken,
) -> RevocationOutcome {
    if !revocation_applies(revocations, token) {
        return RevocationOutcome::Skipped;
    }
    match revocations
        .revoked_at(&token.grants.identity, &token.grants.video.room)
        .await
    {
        Err(error) => RevocationOutcome::StoreError(error),
        Ok(None) => RevocationOutcome::Allowed,
        Ok(Some(cutoff)) if is_token_revoked(token.not_before, token.issued_at, cutoff) => {
            RevocationOutcome::Revoked
        }
        Ok(Some(_)) => RevocationOutcome::Allowed,
    }
}

/// The middleware precondition (`auth.go:114`): an enabled store, a non-empty identity, a present
/// video grant, and a non-empty room inside it.
pub fn revocation_applies(store: &TokenRevocation, token: &crate::auth::VerifiedToken) -> bool {
    store.is_enabled()
        && !token.grants.identity.is_empty()
        && token.extra.has_video
        && !token.grants.video.room.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hours(n: u64) -> Duration {
        Duration::from_secs(n * 3600)
    }

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    /// These stores are in-process state with no real awaits, so one poll with a no-op waker
    /// resolves them; that keeps the assertions synchronous instead of making every case a
    /// `tokio::test`. A `Pending` here means the local store grew an await.
    fn ready<F: Future>(future: F) -> F::Output {
        let mut future = std::pin::pin!(future);
        let mut cx = std::task::Context::from_waker(std::task::Waker::noop());
        match future.as_mut().poll(&mut cx) {
            std::task::Poll::Ready(value) => value,
            std::task::Poll::Pending => panic!("the local revocation store never awaits"),
        }
    }

    fn revoked_at(store: &LocalRevocationStore, identity: &str, room: &str) -> Option<i64> {
        ready(store.is_room_participant_revoked(identity.into(), room.into())).unwrap()
    }

    #[test]
    fn key_uses_go_query_escape_and_cannot_collide() {
        assert_eq!(
            revocation_key("identity", "room"),
            "token_revocation:room:room:participant:identity"
        );
        assert_ne!(
            revocation_key("b:participant:c", "a"),
            revocation_key("c", "a:participant:b")
        );
        // Query escaping, not path escaping: space is `+`, the marks `-_.~` survive, and the
        // reserved `/ ? = :` plus `%` are escaped (probe-verified against Go `url.QueryEscape`).
        assert_eq!(
            revocation_key("a b~c%d", "e/f?g=h:i"),
            "token_revocation:room:e%2Ff%3Fg%3Dh%3Ai:participant:a+b~c%25d"
        );
        assert_eq!(
            revocation_key("a-b_c.d~e", "f"),
            "token_revocation:room:f:participant:a-b_c.d~e"
        );
        assert_eq!(
            revocation_key("+&=#", "r"),
            "token_revocation:room:r:participant:%2B%26%3D%23"
        );
        // Go escapes UTF-8 per byte, which is what keeps two spellings of one name apart.
        assert_eq!(
            revocation_key("中文/x", "r"),
            "token_revocation:room:r:participant:%E4%B8%AD%E6%96%87%2Fx"
        );
    }

    #[test]
    fn revocation_moves_forward_only_and_scopes_to_one_participant() {
        let store = LocalRevocationStore::default();
        let base = SystemTime::now();
        ready(store.revoke_room_participant("room".into(), "alice".into(), base, hours(1)))
            .unwrap();
        assert_eq!(revoked_at(&store, "alice", "room"), Some(unix_seconds(base)));

        // A later cutoff wins.
        ready(store.revoke_room_participant(
            "room".into(),
            "alice".into(),
            base + Duration::from_secs(30),
            hours(1),
        ))
        .unwrap();
        assert_eq!(
            revoked_at(&store, "alice", "room"),
            Some(unix_seconds(base) + 30)
        );

        // An earlier one never moves it back.
        ready(store.revoke_room_participant("room".into(), "alice".into(), base, hours(1)))
            .unwrap();
        assert_eq!(
            revoked_at(&store, "alice", "room"),
            Some(unix_seconds(base) + 30)
        );

        // Another identity, or the same identity elsewhere, is untouched.
        assert_eq!(revoked_at(&store, "bob", "room"), None);
        assert_eq!(revoked_at(&store, "alice", "other"), None);
    }

    #[test]
    fn expiry_queue_orders_by_expiry_and_requeues_a_longer_ttl() {
        let store = LocalRevocationStore::default();
        let now = SystemTime::now();
        for (identity, ttl) in [("a", hours(24)), ("b", hours(1)), ("c", hours(12))] {
            ready(store.revoke_room_participant(
                "room".into(),
                identity.into(),
                now,
                ttl,
            ))
            .unwrap();
        }
        assert_eq!(store.queued_identities(), vec!["b", "c", "a"]);

        // A longer TTL moves the entry back and keeps the newer cutoff.
        ready(store.revoke_room_participant(
            "room".into(),
            "b".into(),
            now + Duration::from_secs(99),
            hours(48),
        ))
        .unwrap();
        assert_eq!(store.queued_identities(), vec!["c", "a", "b"]);
        assert_eq!(
            revoked_at(&store, "b", "room"),
            Some(unix_seconds(now) + 99)
        );

        // A shorter one does not cut the existing expiry short.
        ready(store.revoke_room_participant("room".into(), "b".into(), now, hours(1))).unwrap();
        assert_eq!(store.queued_identities(), vec!["c", "a", "b"]);
    }

    #[test]
    fn delayed_sweep_cannot_rewind_the_cleanup_clock() {
        let mut state = LocalRevocations::default();
        state.revoke("a".into(), i64::MAX, secs(0), secs(120));
        // Both readers see the first sweep as due. The later reader wins
        // the write lock and the earlier one must recheck its stale decision.
        assert!(state.cleanup_due(secs(1)));
        state.cleanup(secs(60));
        state.cleanup(secs(1));
        assert!(!state.cleanup_due(secs(61)));
        state.cleanup(secs(120));
        assert!(state.revocations.is_empty());
        assert!(state.queue.is_empty());
    }

    #[test]
    fn expired_record_stops_revoking_and_is_swept_once_per_interval() {
        let store = LocalRevocationStore::default();
        let now = SystemTime::now();
        ready(store.revoke_room_participant("room".into(), "fresh".into(), now, hours(1)))
            .unwrap();
        // Zero TTL: already expired, but the sweep that would drop it is not due yet.
        ready(store.revoke_room_participant("room".into(), "gone".into(), now, Duration::ZERO))
            .unwrap();

        assert_eq!(revoked_at(&store, "gone", "room"), None);
        assert!(store.contains("gone", "room"));

        store.make_cleanup_due();
        assert_eq!(revoked_at(&store, "fresh", "room"), Some(unix_seconds(now)));
        assert!(!store.contains("gone", "room"));
        assert_eq!(store.queued_identities(), vec!["fresh"]);
    }

    #[test]
    fn an_expired_record_is_replaced_instead_of_merged() {
        let store = LocalRevocationStore::default();
        let now = SystemTime::now();
        // Occupy the sweep cadence, then write a record whose cutoff is far in the future.
        ready(store.revoke_room_participant("room".into(), "keep".into(), now, hours(1)))
            .unwrap();
        ready(store.revoke_room_participant(
            "room".into(),
            "alice".into(),
            now + Duration::from_secs(1000),
            Duration::ZERO,
        ))
        .unwrap();
        store.make_cleanup_not_due();
        assert_eq!(revoked_at(&store, "alice", "room"), None);
        assert!(store.contains("alice", "room"));

        // The new cutoff is earlier, yet it still lands: the stale record was expired.
        ready(store.revoke_room_participant("room".into(), "alice".into(), now, hours(1)))
            .unwrap();
        assert_eq!(revoked_at(&store, "alice", "room"), Some(unix_seconds(now)));
        // `keep` was written first and expires a hair earlier, so it stays at the head.
        assert_eq!(store.queued_identities(), vec!["keep", "alice"]);
    }

    #[test]
    fn a_pre_epoch_cutoff_still_revokes() {
        // Go accepts `time.Unix(-62, 0)` and reports it as revoked; the store truncates seconds
        // with the same sign handling rather than clamping to the epoch.
        assert_eq!(unix_seconds(UNIX_EPOCH - Duration::from_secs(62)), -62);
        assert_eq!(unix_seconds(UNIX_EPOCH - Duration::from_nanos(1)), -1);
        assert_eq!(unix_seconds(UNIX_EPOCH), 0);
        let store = LocalRevocationStore::default();
        let past = UNIX_EPOCH - Duration::from_secs(62);
        ready(store.revoke_room_participant("room".into(), "old".into(), past, hours(1))).unwrap();
        assert_eq!(revoked_at(&store, "old", "room"), Some(-62));
        assert!(is_token_revoked(Some(1_700_000_000), None, -62) == false);
    }

    #[test]
    fn leeway_is_one_minute_and_an_unplaceable_token_is_revoked() {
        let cutoff = 1_700_000_000;
        assert!(!is_token_revoked(None, Some(i64::MAX - 60), cutoff));
        assert!(is_token_revoked(None, Some(i64::MAX - 59), cutoff));
        assert!(!is_token_revoked(Some(cutoff - 60), None, cutoff));
        assert!(is_token_revoked(Some(cutoff - 61), None, cutoff));
        // `nbf` is preferred even when `iat` is much older.
        assert!(!is_token_revoked(Some(cutoff), Some(cutoff - 3600), cutoff));
        // Without `nbf`, `iat` decides.
        assert!(is_token_revoked(None, Some(cutoff - 120), cutoff));
        assert!(!is_token_revoked(None, Some(cutoff - 60), cutoff));
        // Neither claim: the token cannot be placed in time.
        assert!(is_token_revoked(None, None, cutoff));
        // `VerifiedToken` floors both claims at decode, which is where Go's two `Unix()` calls
        // land: `nbf = cutoff - 60.9` becomes `cutoff - 61` and is revoked, while the `iat`
        // fallback is only consulted when `nbf` is absent.
        assert!(is_token_revoked(Some((cutoff as f64 - 60.9).floor() as i64), None, cutoff));
        assert!(!is_token_revoked(Some((cutoff as f64 - 59.5).floor() as i64), None, cutoff));
        assert!(is_token_revoked(None, Some((cutoff as f64 - 60.9).floor() as i64), cutoff));
    }

    #[test]
    fn configured_ttl_falls_back_to_eleven_minutes_ten_seconds() {
        let store = Arc::new(LocalRevocationStore::default());
        for ttl_nanos in [0, -1] {
            let client = TokenRevocation::with_store(store.clone(), ttl_nanos);
            assert_eq!(client.ttl(), secs(11 * 60 + 10));
        }
        let client = TokenRevocation::with_store(store.clone(), hours(48).as_nanos() as i64);
        assert_eq!(client.ttl(), hours(48));
        assert!(client.is_enabled());

        let client = TokenRevocation::disabled();
        assert!(!client.is_enabled());
        assert_eq!(ready(client.revoked_at("alice", "room")).unwrap(), None);
        ready(client.revoke_token("room", "alice", SystemTime::now())).unwrap();
    }

    #[test]
    fn middleware_precondition_mirrors_the_go_gate() {
        let mut token = crate::auth::VerifiedToken::default();
        let store = TokenRevocation::with_store(Arc::new(LocalRevocationStore::default()), 0);
        // Empty identity, no video grant, empty room, and a disabled store all skip the check.
        assert!(!revocation_applies(&store, &token));
        token.grants.identity = "alice".into();
        assert!(!revocation_applies(&store, &token));
        token.extra.has_video = true;
        assert!(!revocation_applies(&store, &token));
        token.grants.video.room = "room".into();
        assert!(revocation_applies(&store, &token));
        assert!(!revocation_applies(&TokenRevocation::disabled(), &token));
    }

    /// Go's `refreshToken` mints a *brand new* AccessToken (`roommanager.go:1212-1222`), so the
    /// refreshed token's `nbf`/`iat` are the mint second, and the gate compares the presented
    /// token's own placement (`auth.go:114-125`). The consequence is upstream behaviour on both
    /// engines: a participant revoked at T stays out with its original token, but is admitted again
    /// once the server has pushed a refresh minted after T. Pinned so a future "carry the original
    /// claims" optimisation in the mint cannot silently change either direction.
    #[test]
    fn a_refreshed_token_carries_its_own_mint_second_not_the_join_tokens() {
        use crate::auth::{KeyStore, TokenClaims, TokenMinter, verify_token};
        let keys = Arc::new(KeyStore::new(vec![("api".into(), "secret".into())]));
        let minter = TokenMinter::new(keys.clone());
        let join = minter
            .mint(
                "api",
                &TokenClaims {
                    identity: "alice".into(),
                    video: Some(rtc_core::permission::VideoGrant {
                        room: "room".into(),
                        room_join: true,
                        ..Default::default()
                    }),
                    ..Default::default()
                },
                Duration::from_secs(10 * 60),
                1_000,
            )
            .unwrap();
        let joined = verify_token(&keys, &join, 1_060.0).unwrap();
        assert_eq!(joined.not_before, Some(1_000));

        let refreshed = minter
            .refresh_token_at(&joined.grants, None, 1_300)
            .unwrap();
        let minted = verify_token(&keys, &refreshed, 1_300.0).unwrap();
        assert_eq!(minted.not_before, Some(1_300));
        assert_eq!(minted.issued_at, Some(1_300));
        assert_eq!(minted.grants.identity, "alice");

        // `RemoveParticipant` with revoke_token_ts = 1_260 stores cutoff 1_260 + 60 (`roomservice.go:266-274`).
        let cutoff = 1_320;
        assert!(is_token_revoked(
            joined.not_before,
            joined.issued_at,
            cutoff
        ));
        assert!(!is_token_revoked(
            minted.not_before,
            minted.issued_at,
            cutoff
        ));
    }
}
