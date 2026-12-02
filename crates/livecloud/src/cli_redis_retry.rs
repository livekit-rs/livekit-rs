//! Scoped simple-client phase/retry implementation. Sentinel/cluster remain
//! independent unclosed consumers. TLS (`redis.use_tls`/`redis.tls`) is dialed by
//! this same simple client: the handshake runs inside the emulated go-redis dial,
//! so attempts, `redis:` diagnostics and error texts are shared with plaintext
//! (SPEC-0074 C10, SPEC-0076 workline A target 2).
use super::{
    NodeListError,
    cli_redis_session::{Options, Session},
    cli_redis_wire::{self as wire, Fault},
};
use lk_config::official::RedisConfig;
use std::time::Duration;
/// The simple-client settings `GetRedisClient`'s address branch ends up with, kept
/// visible so a config leg can show `redis.username`/`password`/`db`/`pool_*` reaching
/// the dial instead of only that they parse.
pub(crate) fn simple_options(settings: &RedisConfig) -> Result<Options, String> {
    Ok(Options {
        username: settings.username.clone(),
        password: settings.password.clone(),
        db: settings.db,
        pool_size: settings.pool_size,
        pool_timeout: settings.pool_timeout.to_std(),
        retries: 3,
        dial: Some(Duration::from_secs(5)),
        read: Some(Duration::from_secs(5)),
        write: Some(Duration::from_secs(5)),
        tls: crate::redis_tls::session_tls(settings)?,
    })
}

/// `redis.GetRedisClient` for the simple client: NewUniversalClient + Ping.
/// A TLS request (`redis.use_tls` / `redis.tls.enabled`) dials the same way, with
/// the handshake inside the go-redis dial so its attempts, diagnostics and error
/// texts stay identical to the plaintext path (SPEC-0076 workline A target 2).
async fn connect(settings: &RedisConfig) -> Result<Session, NodeListError> {
    let options = simple_options(settings).map_err(bare_failure)?;
    // The mode line belongs to building the client (`redis.go:145`), which is what
    // `GetRedisClient` is; `redis_endpoint` logs the same line for the clients that
    // go through it. Order matters: TLS material first, log second, dial last.
    crate::redis_tls::log_redis_mode(settings);
    ping_session(settings, options).await
}

/// The dial and `Ping` of the simple client over already-loaded TLS material.
async fn ping_session(settings: &RedisConfig, options: Options) -> Result<Session, NodeListError> {
    let mut session = Session::new(settings.address.clone(), options)?;
    session
        .query(wire::command("ping", &[]))
        .await
        .map_err(|e| command_error("unable to connect to redis: ", e))?;
    Ok(session)
}

/// Server start (`InitializeServer` -> `createRedisClient`): the same
/// GetRedisClient Ping over the endpoint the caller already built — `redis_endpoint`
/// loaded the TLS material and logged the mode, so this must not log a second time.
/// Upstream branches in the order Sentinel, Cluster, Address
/// (`references/protocol-stable/redis/redis.go:100-155`), so a cluster-only
/// configuration pings the cluster seeds instead of an empty `redis.address`.
/// The two non-simple branches differ in their timeout budget on purpose: the
/// Sentinel branch gets `redis.dial_timeout`/`read_timeout` (defaulting to 2s and
/// 200ms), while the Cluster branch passes no timeouts at all and therefore runs
/// on go-redis' own defaults, as upstream does. The budget follows that *branch*,
/// not the client the branch ended up building: with an empty `sentinel_master_name`
/// upstream still applies the Sentinel defaults to the simple/cluster client.
pub(crate) async fn ping_with(
    endpoint: &lk_compat::redis_endpoint::RedisEndpoint,
    settings: &RedisConfig,
) -> Result<(), NodeListError> {
    if !settings.sentinel_addresses.is_empty() {
        let (dial, read) = lk_compat::redis_endpoint::sentinel_timeouts(
            settings.dial_timeout,
            settings.read_timeout,
        );
        return ping_existing(endpoint, dial, read).await.map(drop);
    }
    if !settings.cluster_addresses.is_empty() {
        // `options.go:485-532`: an unset dial/read budget is go-redis' own 5s.
        return ping_existing(endpoint, Duration::from_secs(5), Duration::from_secs(5))
            .await
            .map(drop);
    }
    let options = simple_options(settings).map_err(bare_failure)?;
    ping_session(settings, options).await.map(drop)
}

/// `GetRedisClient` returns `xtls.ClientTLSConfig`'s error **before** the Ping, so
/// the CLI prints it with no `unable to connect to redis:` wrapper.
fn bare_failure(reason: String) -> NodeListError {
    NodeListError::OrdinaryBytes(reason.into_bytes())
}

/// Server start, simple/plaintext branch: the `GetRedisClient` Ping (`redis.go:158-161`)
/// rides the SAME pooled command connection the bus borrows — upstream returns one
/// `redis.UniversalClient` that `redisbus.New` shares, so the Ping does not dial a
/// throwaway second connection. The pool was already dialled with the bus's 5s
/// `io_timeout`; the simple branch's go-redis default read budget (5s) is imposed
/// per-command so a slow Ping still fails on the branch budget without constraining
/// the shared pool. A dial that reached the wire is wrapped in `unable to connect to
/// redis:` with go-redis' own error rendering, exactly as the Sentinel/Cluster branch.
pub(crate) async fn ping_base(
    connection: lk_compat::redis_endpoint::SharedConnection,
    _settings: &RedisConfig,
) -> Result<(), NodeListError> {
    let fail = |reason: String| {
        NodeListError::OrdinaryBytes(format!("unable to connect to redis: {reason}").into_bytes())
    };
    wire::command("ping", &[])
        .query_async::<()>(&mut connection.begin_with_timeout(Duration::from_secs(5)))
        .await
        .map_err(|e| fail(lk_compat::redis_endpoint::go_error_text(&e)))?;
    Ok(())
}

/// The `Ping` of `GetRedisClient` over an endpoint the caller already built: the
/// Sentinel failover client, the Cluster client or the simple client chosen by
/// `redis_endpoint` (SPEC-0074 C11/C12).
///
/// Two failure shapes stay distinct here because upstream's are distinct: material
/// `xtls.ClientTLSConfig` cannot load is returned **before** the Ping and therefore
/// prints bare, while a dial that reached the wire is wrapped in
/// `unable to connect to redis:` (`references/protocol-stable/redis/redis.go:158-161`).
async fn ping_existing(
    endpoint: &lk_compat::redis_endpoint::RedisEndpoint,
    dial: Duration,
    read: Duration,
) -> Result<lk_compat::redis_endpoint::SharedConnection, NodeListError> {
    // SPEC-0074 §2.5-B: the aggregate Sentinel-unreachable family must surface
    // as go-redis' bare line (`redis: all sentinels … : <joined attempts>`),
    // not redis-rs' `"{trace} - Client: {detail}"` rendering.
    let fail = |reason: String| {
        NodeListError::OrdinaryBytes(format!("unable to connect to redis: {reason}").into_bytes())
    };
    let config = redis::AsyncConnectionConfig::new()
        .set_connection_timeout(Some(dial))
        .set_response_timeout(Some(read));
    // `connect`, not `dial`: a Cluster endpoint cannot yield a `MultiplexedConnection`
    // at all, so dialing one fails with `InvalidClientConfig` before a single byte is
    // written, even though `IsConfigured()` accepts a cluster-only configuration
    // (`redis.go:48-64`, `:131-143`). `SharedConnection::connect` is what every
    // server-side consumer already uses for the same endpoint.
    // A dial that reached the wire renders Go's `net.OpError`
    // (`dial tcp <seed>: connect: <cause>`) for the static Simple/Cluster address,
    // exactly as the bus pool's `connect_endpoint` does; a Sentinel endpoint has
    // no single static dial address, so it keeps the aggregate-unreachable reply
    // text (`redis: all sentinels … : <joined attempts>`) instead of redis-rs'
    // `"{trace} - Client: {detail}"` rendering (SPEC-0074 §2.5-B, SPEC-0077 C43).
    let connection = endpoint.connect(&config).await.map_err(|e| {
        fail(match endpoint.dial_address() {
            Some(address) => lk_compat::redis_endpoint::go_dial_error_text(&e, &address),
            None => lk_compat::redis_endpoint::go_error_text(&e),
        })
    })?;
    wire::command("ping", &[])
        .query_async::<()>(&mut connection.begin())
        .await
        .map_err(|e| fail(lk_compat::redis_endpoint::go_error_text(&e)))?;
    Ok(connection)
}

pub(crate) async fn read_nodes(settings: &RedisConfig) -> Result<Vec<Vec<u8>>, NodeListError> {
    // SPEC-0074 C10/C11/C12: Sentinel and Cluster node listing dial through the
    // same endpoint the server uses (Sentinel master discovery, cluster slot
    // routing). A TLS request is *not* an endpoint case any more: the simple
    // client's handshake belongs to the go-redis dial emulated below, which is
    // what makes its attempts, `redis:` diagnostics and error texts comparable to
    // the official binary at all (SPEC-0076 workline A target 2).
    if !settings.sentinel_addresses.is_empty() || !settings.cluster_addresses.is_empty() {
        return read_nodes_endpoint(settings).await;
    }
    let mut session = connect(settings).await?;
    // `getMessageBus` runs after `createRedisClient`'s Ping and before `ListNodes`:
    // the message-bus read worker dials the second (pubsub) connection here. The
    // dial is awaited so the connection is established before the node table is
    // rendered and the process exits — on the CLI's current-thread runtime this
    // emulates the head start the official `go readWorker()` goroutine gets from
    // running on its own OS thread.
    let _ = spawn_message_bus(settings).await;
    let values = session
        .query(wire::command("hvals", &["nodes"]))
        .await
        .map_err(|e| command_error("could not list nodes: ", e))?;
    redis::from_redis_value(values)
        .map_err(|e| command_error("could not list nodes: ", Fault::Protocol(e.to_string())))
}

/// `service.InitializeRouter` -> `getMessageBus` -> `redisbus.New(rc)` (psrpc
/// v0.8.2 `redisbus.go:63-83`): the message bus spawns a `readWorker` goroutine
/// whose first `ReceiveMessage` eagerly dials a dedicated pubsub connection — the
/// official binary's SECOND Redis connection for one successful `list-nodes`. It
/// dials with the same go-redis `initConn` handshake and then blocks receiving
/// pushes. `list-nodes` runs `InitializeRouter` + `ListNodes` but never
/// `router.Start()`, so `SubscribePing` never runs and no channel is subscribed:
/// the read connection carries only the init handshake, never a command.
///
/// The worker is a detached task: the CLI's current-thread runtime aborts it when
/// `block_on` returns and the process exits, the same cutoff that ends the official
/// goroutine. The returned receiver fires once the dial attempt finishes (success
/// or failure) so `read_nodes` can establish the connection before rendering; a
/// failed bus dial is logged-and-dropped by the worker, never propagated, exactly
/// as `readWorker`'s retry loop is independent of `ListNodes`.
fn spawn_message_bus(settings: &RedisConfig) -> tokio::sync::oneshot::Receiver<()> {
    let (ready, dialled) = tokio::sync::oneshot::channel();
    let options = simple_options(settings);
    let address = settings.address.clone();
    tokio::spawn(async move {
        let mut bus_wire = None;
        if let Ok(options) = options
            && let Ok(mut session) = Session::new(address, options)
            && let Ok(opened) = session.open_message_bus().await
        {
            bus_wire = Some(opened);
        }
        let _ = ready.send(());
        // readWorker: receive pushes until the connection closes. With no
        // subscription no frame ever arrives, so this parks here; a received frame
        // would be dispatched to subscribers, of which the read-only CLI has none.
        if let Some(mut bus_wire) = bus_wire {
            while bus_wire.read_push().await.is_ok() {}
        }
    });
    dialled
}

/// `HVALS nodes` over the endpoint transport (Sentinel or Cluster), mirroring the
/// plaintext session's `unable to connect to redis` / `could not list nodes` prefixes
/// and the same bare-vs-wrapped split as [`ping_existing`].
async fn read_nodes_endpoint(settings: &RedisConfig) -> Result<Vec<Vec<u8>>, NodeListError> {
    let endpoint = crate::redis_tls::redis_endpoint(settings).map_err(bare_failure)?;
    let (dial, read) = if settings.sentinel_addresses.is_empty() {
        (Duration::from_secs(5), Duration::from_secs(5))
    } else {
        lk_compat::redis_endpoint::sentinel_timeouts(settings.dial_timeout, settings.read_timeout)
    };
    let connection = ping_existing(&endpoint, dial, read).await?;
    let values: redis::Value = wire::command("hvals", &["nodes"])
        .query_async(&mut connection.begin())
        .await
        .map_err(|e| {
            command_error(
                "could not list nodes: ",
                Fault::Protocol(lk_compat::redis_endpoint::go_error_text(&e)),
            )
        })?;
    redis::from_redis_value(values)
        .map_err(|e| command_error("could not list nodes: ", Fault::Protocol(e.to_string())))
}
fn command_error(prefix: &str, error: Fault) -> NodeListError {
    let mut bytes = prefix.as_bytes().to_vec();
    bytes.extend(error.bytes());
    NodeListError::OrdinaryBytes(bytes)
}
pub(super) fn command_backoff(attempt: u32) -> Duration {
    let min = 10_000_000u64;
    let span = min
        .checked_shl(attempt)
        .filter(|n| *n >= min)
        .unwrap_or(u64::MAX);
    if span == u64::MAX {
        return Duration::from_secs(1);
    }
    Duration::from_nanos(
        min.saturating_add(rand::random_range(0..span))
            .min(1_000_000_000),
    )
}
pub(super) fn pool_diagnostic(cause: &[u8]) {
    let mut message = b"redis: connection pool: failed to dial after 5 attempts: ".to_vec();
    message.extend(cause);
    lk_compat::redis_endpoint::write_redis_diagnostic("pool.go:762", &message)
}

#[cfg(test)]
mod tests {
    use super::{NodeListError, ping_existing};
    use lk_compat::redis_endpoint::RedisEndpoint;
    use redis::IntoConnectionInfo;
    use std::time::Duration;

    /// The cluster discovery Ping is the server-start producer path
    /// (`InitializeServer` topology branch -> `ping_with` -> `ping_existing`), and
    /// the same `ping_existing` backs the CLI `read_nodes_endpoint`. A refused
    /// first seed must surface as Go's wrapped `net.OpError`, not redis-rs' raw
    /// `Connection refused (os error 61)` (SPEC-0077 C43). No Redis is needed: the
    /// port is bound then dropped so the seed dial is refused.
    #[tokio::test]
    async fn cluster_refused_discovery_ping_renders_the_go_net_operror() {
        let refused = {
            let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            listener.local_addr().unwrap()
        };
        let endpoint = RedisEndpoint::cluster(
            vec![
                format!("redis://{refused}/")
                    .into_connection_info()
                    .unwrap(),
            ],
            2,
        );
        let Err(error) =
            ping_existing(&endpoint, Duration::from_secs(5), Duration::from_secs(5)).await
        else {
            panic!("a refused cluster seed must fail the discovery Ping");
        };
        assert_eq!(
            error,
            NodeListError::OrdinaryBytes(
                format!(
                    "unable to connect to redis: dial tcp {refused}: connect: connection refused"
                )
                .into_bytes()
            )
        );
    }

    /// Upstream meaning of the fixed oracle's `port`, in the pinned Go1.26.3
    /// checkout (`references/go-stdlib-go1.26.3/src/net/`, BSD-3-Clause):
    /// `ResolveTCPAddr` (tcpsock.go:84) delegates to `internetAddrList`, which
    /// splits the literal at ipsock.go:258 and resolves the service half at
    /// ipsock.go:261 through `Resolver.LookupPort` (lookup.go:415 ->
    /// port.go:15 `parsePort`; the empty-service legacy zero is documented at
    /// port.go:16-20, overflow bounds at port.go:21-24). The result is
    /// `TCPAddr.Port` (tcpsock.go:106), and `(*TCPAddr).sockaddr` hands exactly
    /// that number to `ipToSockaddr` (tcpsock_posix.go:36-40) — so `port` is the
    /// destination port the official binary dials, not a decorative echo of the
    /// string it already parsed.
    ///
    /// The Rust counterpart is the typed `ConnectionAddr::Tcp(_, port)` redis-rs
    /// dials. The sealed reader compares accepted/endpoint/error only, so
    /// corrupting `port` on every row still passed; this helper is the per-row
    /// coupling that was missing.
    fn compare_go_port(id: &str, actual: u16, row: &serde_json::Value) {
        assert!(
            row["accepted"].as_bool().unwrap(),
            "{id}: a rejected row has no upstream port to couple"
        );
        let Some(expected) = row.get("port").and_then(|port| port.as_u64()) else {
            panic!("{id}: an accepted Go row must report TCPAddr.Port")
        };
        assert_eq!(
            u64::from(actual),
            expected,
            "{id}: typed dial port must equal Go TCPAddr.Port"
        );
    }

    #[tokio::test]
    #[ignore = "requires independently executed fixed Go18 ResolveTCPAddr rows"]
    async fn actual_go_port_field_couples_the_typed_dial_port() {
        let path = std::env::var_os("LIVEKIT_REDIS_PORT_GO_ACTUAL").expect("actual Go18 output");
        let rows: Vec<serde_json::Value> = std::fs::read_to_string(path)
            .unwrap()
            .lines()
            .filter(|line| !line.is_empty())
            .map(|line| serde_json::from_str(line).expect("actual Go18 JSONL row"))
            .collect();
        assert_eq!(rows.len(), 18, "complete actual Go18 inventory");
        let mut coupled = 0;
        for row in &rows {
            let id = row["id"].as_str().unwrap();
            let accepted = row["accepted"].as_bool().unwrap();
            // The fixed oracle assigns `port` on its success branch only, so
            // presence is itself part of the compared contract.
            assert_eq!(
                row.get("port").is_some(),
                accepted,
                "{id}: upstream port emitted iff the address resolved"
            );
            let actual =
                crate::cli_nodes::redis_address::parse(row["address"].as_str().unwrap()).await;
            match (accepted, actual) {
                (true, Ok(address)) => {
                    let redis::ConnectionAddr::Tcp(_, port) = address.connection else {
                        panic!("{id}: a tcp literal must yield a typed Tcp port")
                    };
                    compare_go_port(id, port, row);
                    assert_eq!(address.network, "tcp", "{id}: tcp network selection");
                    coupled += 1;
                }
                (false, Err(_)) => {}
                (true, Err(error)) => panic!("{id}: Go resolved but Rust rejected: {error}"),
                (false, Ok(address)) => {
                    panic!("{id}: Go rejected but Rust accepted {}", address.endpoint)
                }
            }
        }
        assert_eq!(coupled, 10, "ten of eighteen rows resolve a numeric port");
        // Falsification, in-test: the coupling must trip on a single-row tamper
        // and on a missing field, not only when every row is corrupted.
        let trips = |row: serde_json::Value| {
            std::panic::catch_unwind(|| compare_go_port("synthetic", 80, &row)).is_err()
        };
        assert!(trips(serde_json::json!({"accepted":true,"port":81})));
        assert!(trips(serde_json::json!({"accepted":true,"port":79})));
        assert!(trips(serde_json::json!({"accepted":true})));
        assert!(!trips(serde_json::json!({"accepted":true,"port":80})));
    }
}
