//! HTTPS transport with an explicit verified rustls configuration. No platform
//! verifier, native crypto backend or global default provider is involved.
//!
//! TLS hops negotiate ALPN `["h2", "http/1.1"]` in that preference order, which is
//! what go-cleanhttp's `ForceAttemptHTTP2` transport offers; a hop that selects
//! `h2` is spoken to in HTTP/2, every other hop in HTTP/1.1. Each handshake carries the
//! baseline's 10 s `TLSHandshakeTimeout`, disarmed the moment the handshake completes, so
//! an endpoint that stalls the negotiation costs one bound rather than the request total.
use std::{
    borrow::Cow,
    fmt,
    future::Future,
    pin::Pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Incoming};
use hyper::http::{HeaderMap, Method, Request, Uri, header};
use hyper_rustls::MaybeHttpsStream;
use hyper_util::client::legacy::connect::dns::{GaiResolver, Name};
use hyper_util::client::legacy::{Builder, Client, connect::HttpConnector};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use rustls_pki_types::ServerName;
use std::net::SocketAddr;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

type BoxError = Box<dyn std::error::Error + Send + Sync>;
/// What the verified connector hands hyper: a TLS stream, or the plain socket for a hop
/// that did not ask for one.
type VerifiedStream = MaybeHttpsStream<TokioIo<TcpStream>>;
type VerifiedClient = Client<Verified, Full<Bytes>>;
type GuardedConnector = HttpConnector<Guarded>;

/// A caller's verdict on one dial target.
///
/// Returning `Err` keeps the connector from opening a socket to that address: an address the
/// resolver reported and refused is simply not dialed, and a name whose every answer is refused
/// fails the dial with the resolver's error. The port rides along because the baseline hands
/// the connector's target to the policy whole (`webhook/dial_guard.go:95-112` reads
/// `host:port`), which lets a caller report the address it actually refused.
pub type DialCheck = Arc<dyn Fn(SocketAddr) -> Result<(), std::io::Error> + Send + Sync + 'static>;

/// `GaiResolver` with the caller's dial policy applied to its answers.
///
/// With no policy the resolution and the answer list are exactly what `GaiResolver` produced,
/// so every client that was built without a guard keeps the behaviour it had before this type
/// existed. The addresses a URL spells literally never reach a resolver
/// (`hyper-util client/legacy/connect/http.rs:558-561`), so `post` consults the policy for
/// those itself.
#[derive(Clone)]
struct Guarded {
    inner: GaiResolver,
    check: Option<DialCheck>,
}

impl Guarded {
    fn new(check: Option<DialCheck>) -> Self {
        Self {
            inner: GaiResolver::new(),
            check,
        }
    }
}

impl tower_service::Service<Name> for Guarded {
    type Response = std::vec::IntoIter<SocketAddr>;
    type Error = std::io::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.inner.poll_ready(cx)
    }

    fn call(&mut self, name: Name) -> Self::Future {
        let checking = self.inner.call(name);
        let check = self.check.clone();
        Box::pin(async move {
            let all: Vec<SocketAddr> = checking.await?.collect();
            let Some(check) = check else {
                return Ok(all.into_iter());
            };
            let mut allowed = Vec::with_capacity(all.len());
            let mut refused = None;
            for addr in all {
                match check(addr) {
                    Ok(()) => allowed.push(addr),
                    // The first refusal is the one reported, which is the address the
                    // baseline dialed first (`net.Dialer` walks the answers in order).
                    Err(error) => {
                        refused.get_or_insert(error);
                    }
                }
            }
            if allowed.is_empty() {
                return Err(
                    refused.unwrap_or_else(|| std::io::Error::other("no addresses resolved"))
                );
            }
            Ok(allowed.into_iter())
        })
    }
}

#[derive(Clone)]
pub struct HttpsClient {
    plain: Client<GuardedConnector, Full<Bytes>>,
    tls: Arc<OnceLock<Result<VerifiedClient, String>>>,
    connect_timeout: Duration,
    /// A total over one exchange, which is what `http.Client.Timeout` is. The webhook notifier always
    /// has one: `defaultClientTimeout` is 10 s (`webhook/resource_url_notifier.go:46`) and is assigned
    /// unconditionally at `:154`, with the `params.ClientTimeout > 0` override at `:155-156` set by no
    /// caller in the server. The transport underneath it is still the pooled one, because the client
    /// comes from `retryablehttp.NewClient()`'s `cleanhttp.DefaultPooledClient()`
    /// (`go-retryablehttp@v0.7.8/client.go:442`, `go-cleanhttp@v0.5.2/cleanhttp.go:54-58`), whose
    /// `http.Client` carries no total of its own until `:154` puts one on it. `None` remains available
    /// for a caller that wants the unbounded shape: an endpoint that answers late is then waited out, so
    /// one event reaches the customer once.
    total: Option<Duration>,
    limits: TransportLimits,
    /// `Some` only for a client built with a dial policy. Every hop parses to a `url::Url`
    /// before it is sent, so this is where an address literal - a hop that skips the resolver -
    /// meets the policy.
    guard: Option<DialCheck>,
    /// A guarded client reports a redirect as the receiver's answer instead of dialing the
    /// `Location` target, which is what the baseline's guard does
    /// (`webhook/resource_url_notifier.go:176-181`).
    follow_redirects: bool,
}

#[derive(Debug, thiserror::Error)]
pub enum HttpsError {
    #[error("invalid HTTPS request: {0}")]
    Request(String),
    #[error("HTTPS request timed out")]
    Timeout,
    #[error("TLS handshake timeout: {0}")]
    Handshake(String),
    #[error("HTTPS certificate verification failed: {0}")]
    Tls(String),
    #[error("HTTPS request failed: {0}")]
    Transport(String),
}

/// net/url preserves valid RawPath bytes, including dot segments. If
/// RawPath needs escaping it instead escapes the decoded path as a whole.
fn escaped_path(path: &str) -> Option<Cow<'_, str>> {
    use std::fmt::Write;
    if path
        .bytes()
        .all(|b| b.is_ascii_alphanumeric() || b"/-._~!$&'()*+,;=:@%[]".contains(&b))
    {
        return Some(Cow::Borrowed(path));
    }
    let mut output = String::with_capacity(path.len());
    let mut bytes = path.bytes();
    while let Some(mut b) = bytes.next() {
        if b == b'%' {
            let hi = char::from(bytes.next()?).to_digit(16)?;
            let lo = char::from(bytes.next()?).to_digit(16)?;
            b = (hi * 16 + lo) as u8;
        }
        if b.is_ascii_alphanumeric() || b"/-._~$&+,;=:@".contains(&b) {
            output.push(char::from(b));
        } else {
            write!(output, "%{b:02X}").ok()?;
        }
    }
    Some(Cow::Owned(output))
}

/// Use only the validated destination authority. Host case, scheme case
/// and an explicit default port must not change the path or RawQuery.
fn initial_target<'a>(raw: &'a str, parsed: &url::Url) -> Option<Cow<'a, str>> {
    let raw = raw.split('#').next()?;
    let authority = &parsed[..url::Position::BeforePath];
    let (_, rest) = raw.split_once("://")?;
    let (host_path, query) = rest
        .split_once('?')
        .map_or((rest, None), |(p, q)| (p, Some(q)));
    let (host, path) = host_path.split_at(host_path.find('/').unwrap_or(host_path.len()));
    if host.is_empty() || host.contains(['@', '\\']) || authority.contains('@') {
        return None;
    }
    let path = escaped_path(if path.is_empty() { "/" } else { path })?;
    if raw
        .strip_prefix(authority)
        .is_some_and(|tail| tail.starts_with('/'))
        && matches!(path, Cow::Borrowed(_))
        && raw.is_ascii()
        && raw.parse::<Uri>().is_ok()
    {
        return Some(Cow::Borrowed(raw));
    }
    let mut target = format!("{authority}{path}");
    if let Some(query) = query {
        target.push('?');
        target.push_str(query);
    }
    target.parse::<Uri>().ok()?;
    Some(Cow::Owned(target))
}

/// Go resolves relative Location paths before unescaping them. Protect
/// percent escapes during the join so encoded dots stay literal, including
/// in the base path of a later hop. Only use the parsed destination authority.
fn redirect_target(previous: &str, location: &str, next: &url::Url) -> Option<String> {
    let previous = previous.split('#').next()?;
    let reference = location.split('#').next()?;
    let (path, query) = match reference.split_once('?') {
        Some((path, query)) => (path, Some(query)),
        None if reference.is_empty() => ("", previous.split_once('?').map(|(_, q)| q)),
        None => (reference, None),
    };
    let base = url::Url::parse(&previous.replace('%', "%25")).ok()?;
    let resolved = base.join(&path.replace('%', "%25")).ok()?;
    if resolved.origin() != next.origin() {
        return None;
    }
    let mut target = next[..url::Position::BeforePath].to_owned();
    target.push_str(&resolved.path().replace("%25", "%"));
    if let Some(query) = query {
        target.push('?');
        target.push_str(query);
    }
    target.parse::<Uri>().ok()?;
    if next[..url::Position::BeforePath].contains('@') {
        return None;
    }
    Some(target)
}

/// Derive the previous hop for same-origin webhook redirects. Never forward
/// the receiver's query parameters or an explicit referrer across origins.
fn redirect_referer(
    previous: &url::Url,
    next: &url::Url,
    explicit: Option<&header::HeaderValue>,
) -> Option<header::HeaderValue> {
    if previous.origin() != next.origin() {
        return None;
    }
    if let Some(value) = explicit.filter(|value| !value.is_empty()) {
        return Some(value.clone());
    }
    let mut source = previous.clone();
    source.set_password(None).ok()?;
    source.set_username("").ok()?;
    source.set_fragment(None);
    source.as_str().parse().ok()
}

/// Go net/url treats the redirect path as bytes. Escape undecodable
/// octets individually so distinct resource names never collapse to U+FFFD.
fn redirect_location(raw: &[u8]) -> Cow<'_, str> {
    if let Ok(text) = std::str::from_utf8(raw) {
        return Cow::Borrowed(text);
    }
    use std::fmt::Write;
    let mut encoded = String::with_capacity(raw.len());
    for chunk in raw.utf8_chunks() {
        encoded.push_str(chunk.valid());
        for byte in chunk.invalid() {
            write!(encoded, "%{byte:02X}").expect("writing to String");
        }
    }
    Cow::Owned(encoded)
}

/// Check the raw spelling before URL normalization. Go net/url unescapes
/// paths and fragments but keeps RawQuery opaque. Never echo credentials.
pub fn validate_url_encoding(raw: &str) -> Result<(), &'static str> {
    let (base, fragment) = raw.split_once('#').unwrap_or((raw, ""));
    if base.bytes().any(|b| b.is_ascii_control()) {
        return Err("invalid control character in URL");
    }
    let path = base.split_once('?').map_or(base, |(path, _)| path);
    for part in [path, fragment] {
        let mut bytes = part.bytes();
        while let Some(byte) = bytes.next() {
            if byte == b'%'
                && !(bytes.next().is_some_and(|b| b.is_ascii_hexdigit())
                    && bytes.next().is_some_and(|b| b.is_ascii_hexdigit()))
            {
                return Err("invalid URL escape");
            }
        }
    }
    Ok(())
}

/// Any `T` in a hyper failure chain.
///
/// The verifier's verdict arrives two `io::Error` boxes below
/// `client error (Connect)`, and `io::Error::source` stops at the first box, so
/// the custom payloads are walked too.
fn chained<'a, T: std::error::Error + 'static>(
    error: &'a (dyn std::error::Error + 'static),
) -> Option<&'a T> {
    let mut pending: Vec<&'a (dyn std::error::Error + 'static)> = vec![error];
    while let Some(current) = pending.pop() {
        if let Some(found) = current.downcast_ref::<T>() {
            return Some(found);
        }
        if let Some(io) = current.downcast_ref::<std::io::Error>()
            && let Some(payload) = io.get_ref()
        {
            let payload: &(dyn std::error::Error + 'static) = payload;
            pending.push(payload);
        }
        pending.extend(current.source());
    }
    None
}

/// Every distinct message in a failure chain, outermost first.
///
/// The outermost level names only the phase: the verdict itself arrives below it. A dial
/// policy's refusal reaches `post` as the resolver error the connector wrapped
/// (`ConnectError { msg: "dns error", cause }` whose `source` is that `io::Error`,
/// hyper-util-0.1.21 `src/client/legacy/connect/http.rs:665-721`), so a two-level rendering
/// reports a blocked destination as a name lookup failure.
fn chain_text(error: &(dyn std::error::Error + 'static)) -> String {
    let mut parts: Vec<String> = Vec::new();
    let mut pending: Vec<&(dyn std::error::Error + 'static)> = vec![error];
    while let Some(current) = pending.pop() {
        let message = current.to_string();
        if !message.is_empty() && !parts.contains(&message) {
            parts.push(message);
        }
        if let Some(io) = current.downcast_ref::<std::io::Error>()
            && let Some(payload) = io.get_ref()
        {
            pending.push(payload);
        }
        pending.extend(current.source());
    }
    parts.join(": ")
}

/// The chain the verifier rejected, in Go's terms: `*tls.CertificateVerificationError`
/// is terminal for the retry policy (`client.go:513-519`, `cert_error_go120.go:11-14`),
/// while an alert or a truncated handshake is an ordinary transport failure.
fn rejects_certificate(error: &(dyn std::error::Error + 'static)) -> bool {
    matches!(
        chained::<rustls::Error>(error),
        Some(rustls::Error::InvalidCertificate(_))
    )
}

/// `cleanhttp.DefaultPooledTransport`'s `TLSHandshakeTimeout: 10 * time.Second`
/// (`cleanhttp.go:33`).
pub const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// The expiry net/http raises for that bound: `tlsHandshakeTimeoutError`
/// (`transport.go:3207-3211`) reports `Timeout() == true` with the text
/// `net/http: TLS handshake timeout`, so `baseRetryPolicy` falls through to its
/// "likely recoverable" branch (`client.go:522-524`) instead of ending the sequence the
/// way a rejected chain does.
#[derive(Debug)]
struct HandshakeTimeout;

impl fmt::Display for HandshakeTimeout {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("TLS handshake timed out")
    }
}

impl std::error::Error for HandshakeTimeout {}

/// The connect service's own handshake deadline, which is the only way this reaches a
/// hyper failure chain as a distinct verdict: the payload survives the `io::Error` boxes
/// the same way the rustls verdict does.
fn handshake_expired(error: &(dyn std::error::Error + 'static)) -> bool {
    chained::<HandshakeTimeout>(error).is_some()
}

/// Idle-socket policy of the pooled transports. `cleanhttp.DefaultPooledTransport`
/// (`cleanhttp.go:23-39`), the transport every webhook POST runs on, is the pinned
/// source of both fields.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PoolLimits {
    pub max_idle_per_host: usize,
    pub idle_timeout: Duration,
}

impl Default for PoolLimits {
    fn default() -> Self {
        Self {
            // `runtime.GOMAXPROCS(0) + 1` (`cleanhttp.go:36`), whose Go default is the
            // number of logical CPUs the process may use.
            max_idle_per_host: std::thread::available_parallelism().map_or(1, |cpus| cpus.get())
                + 1,
            // `IdleConnTimeout: 90 * time.Second` (`cleanhttp.go:32`).
            idle_timeout: Duration::from_secs(90),
        }
    }
}

/// Every time and size bound the baseline transport puts on its own sockets, which is how
/// one `http.Transport` is configured: the idle policy of `PoolLimits` plus the handshake
/// deadline of `HANDSHAKE_TIMEOUT` (`cleanhttp.go:32`, `:33`, `:36`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct TransportLimits {
    pub pool: PoolLimits,
    pub handshake_timeout: Duration,
}

impl Default for TransportLimits {
    fn default() -> Self {
        Self {
            pool: PoolLimits::default(),
            handshake_timeout: HANDSHAKE_TIMEOUT,
        }
    }
}

/// The verified client's connect service.
///
/// hyper-rustls cannot express the handshake bound: its `call` awaits
/// `TlsConnector::connect` to completion (`connector.rs:117-119`) and exposes no timer
/// knob, and wrapping that whole future would also cap the dial, which the baseline gives
/// its own 30 s (`cleanhttp.go:27`). So the sequence is restated here with the deadline
/// where net/http puts it: the dialed socket is already in hand (`transport.go:1723-1724`),
/// only `HandshakeContext` races the timer (`:1726-1731`), the timer is disarmed once the
/// handshake completes (`:1737-1739`), and an expiry closes the plain socket instead of
/// pooling it (`:1742-1747`).
#[derive(Clone)]
struct Verified {
    tcp: GuardedConnector,
    tls: Arc<rustls::ClientConfig>,
    handshake: Duration,
}

impl tower_service::Service<Uri> for Verified {
    type Response = VerifiedStream;
    type Error = BoxError;
    type Future = Pin<Box<dyn Future<Output = Result<VerifiedStream, BoxError>> + Send>>;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.tcp.poll_ready(cx).map_err(Into::into)
    }

    fn call(&mut self, dst: Uri) -> Self::Future {
        // The same name hyper-rustls' default resolver derives: the URI host, with the
        // brackets an IPv6 URL carries removed (`connector.rs:157-167`).
        let host = dst.host().unwrap_or_default();
        let host = host
            .strip_prefix('[')
            .and_then(|host| host.strip_suffix(']'))
            .unwrap_or(host);
        let name = match ServerName::try_from(host.to_owned()) {
            Ok(name) => name,
            Err(error) => return Box::pin(async move { Err(Box::new(error) as BoxError) }),
        };
        let https = dst
            .scheme()
            .is_some_and(|scheme| scheme == &hyper::http::uri::Scheme::HTTPS);
        let tls = self.tls.clone();
        let handshake = self.handshake;
        let connecting = self.tcp.call(dst);
        Box::pin(async move {
            let tcp = connecting.await?;
            if !https {
                return Ok(MaybeHttpsStream::Http(tcp));
            }
            let stream = tokio::time::timeout(
                handshake,
                TlsConnector::from(tls).connect(name, TokioIo::new(tcp)),
            )
            .await
            .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, HandshakeTimeout))?
            .map_err(std::io::Error::other)?;
            Ok(MaybeHttpsStream::from(stream))
        })
    }
}

async fn drain_response(mut body: Incoming, mut remaining: usize) {
    while remaining > 0 {
        let Some(Ok(frame)) = body.frame().await else {
            break;
        };
        if let Some(data) = frame.data_ref() {
            remaining = remaining.saturating_sub(data.len());
        }
    }
}

impl HttpsClient {
    pub fn new(connect_timeout: Duration, timeout: Duration) -> Result<Self, super::TlsError> {
        Ok(Self::with_limits(
            None,
            connect_timeout,
            timeout,
            TransportLimits::default(),
        ))
    }

    pub fn with_config(
        config: rustls::ClientConfig,
        connect_timeout: Duration,
        timeout: Duration,
    ) -> Self {
        Self::with_limits(
            Some(config),
            connect_timeout,
            timeout,
            TransportLimits::default(),
        )
    }

    /// `config` is `None` for Go's lazy trust initialization: plain HTTP works on hosts
    /// without a CA store; only an actual HTTPS hop needs trust anchors.
    pub fn with_limits(
        config: Option<rustls::ClientConfig>,
        connect_timeout: Duration,
        timeout: Duration,
        limits: TransportLimits,
    ) -> Self {
        Self::build(config, connect_timeout, Some(timeout), limits, None)
    }

    /// A client that bounds the exchange by `total`, or by nothing at all when it is `None`. The
    /// webhook notifier passes 10 s, which is the only total the oracle's client has
    /// (`webhook/resource_url_notifier.go:46`, `:154`); with it a patient endpoint is cut off per
    /// attempt and the attempt is retried, without it the endpoint is waited out and one event is
    /// delivered once.
    pub fn with_optional_request_total(
        connect_timeout: Duration,
        total: Option<Duration>,
    ) -> Result<Self, super::TlsError> {
        Ok(Self::build(
            None,
            connect_timeout,
            total,
            TransportLimits::default(),
            None,
        ))
    }

    /// A client that refuses every dial `check` rejects, on every hop and on both schemes.
    ///
    /// Installing a policy also stops redirect following, because that is what the baseline does
    /// with the same knob: the transport that carries a `DialControl` gets `Proxy = nil` and a
    /// `CheckRedirect` of `http.ErrUseLastResponse`, so a 3xx is handed back as the receiver's
    /// answer rather than dialed again (`webhook/resource_url_notifier.go:166-181`). The two
    /// decisions are one constructor so a caller cannot install one without the other.
    pub fn with_dial_guard(
        connect_timeout: Duration,
        total: Option<Duration>,
        check: DialCheck,
    ) -> Result<Self, super::TlsError> {
        Ok(Self::build(
            None,
            connect_timeout,
            total,
            TransportLimits::default(),
            Some(check),
        ))
    }

    /// The guarded client with a caller's trust anchors, for an endpoint that answers with a test
    /// certificate. The notifier uses `with_dial_guard`, which trusts the platform roots.
    pub fn with_config_and_dial_guard(
        config: rustls::ClientConfig,
        connect_timeout: Duration,
        timeout: Duration,
        check: DialCheck,
    ) -> Self {
        Self::build(
            Some(config),
            connect_timeout,
            Some(timeout),
            TransportLimits::default(),
            Some(check),
        )
    }

    fn build(
        config: Option<rustls::ClientConfig>,
        connect_timeout: Duration,
        total: Option<Duration>,
        limits: TransportLimits,
        check: Option<DialCheck>,
    ) -> Self {
        let mut tcp = HttpConnector::new_with_resolver(Guarded::new(check.clone()));
        tcp.set_connect_timeout(Some(connect_timeout));
        let client = Self {
            plain: Self::pooled(Client::builder(TokioExecutor::new()), limits.pool).build(tcp),
            tls: Arc::new(OnceLock::new()),
            connect_timeout,
            total,
            limits,
            follow_redirects: check.is_none(),
            guard: check,
        };
        if let Some(config) = config {
            let _ = client.tls.set(Ok(Self::tls_client(
                config,
                connect_timeout,
                limits.pool,
                limits.handshake_timeout,
                client.guard.clone(),
            )));
        }
        client
    }

    /// hyper keeps an idle connection until a checkout finds it expired, so without a
    /// pool timer its 90 s default never reclaims a socket from a quiet endpoint, and
    /// its default per-host ceiling is unbounded. The baseline closes a socket that
    /// cannot enter the idle list (`transport.go:1044-1048`, `:1141-1143`) and arms a
    /// per-socket idle timer for both protocols (`transport.go:1160-1166`,
    /// `h2_bundle.go:9388-9391`, `:10644-10655`).
    fn pooled(mut builder: Builder, pool: PoolLimits) -> Builder {
        // LiveKit ResourceURLNotifier sets MaxResponseHeaderBytes to 64 KiB.
        // Go's HTTP/2 transport adds ten fields of header-list accounting overhead.
        // Adaptive buffers may have excess capacity and parse a complete oversized
        // head before checking the limit. Use an exact HTTP/1 read buffer instead.
        const HEADER_BYTES: usize = 64 * 1024;
        builder
            // Hyper defaults to 100 fields. Allow as many as fit in the
            // byte budget, including LF-terminated empty fields ("X:\n").
            .http1_max_headers(HEADER_BYTES / 3)
            .http1_read_buf_exact_size(HEADER_BYTES)
            .http2_max_header_list_size(HEADER_BYTES as u32 + 10 * 32)
            .pool_timer(TokioTimer::new())
            .pool_idle_timeout(pool.idle_timeout)
            .pool_max_idle_per_host(pool.max_idle_per_host);
        builder
    }

    fn tls_client(
        config: rustls::ClientConfig,
        connect_timeout: Duration,
        pool: PoolLimits,
        handshake_timeout: Duration,
        check: Option<DialCheck>,
    ) -> VerifiedClient {
        let mut tcp = HttpConnector::new_with_resolver(Guarded::new(check));
        tcp.enforce_http(false);
        tcp.set_connect_timeout(Some(connect_timeout));
        // `ForceAttemptHTTP2` (cleanhttp.go:35) makes the oracle offer ALPN
        // ["h2", "http/1.1"] (h2_bundle.go:7539-7543) and switch transports on a
        // negotiated h2 (transport.go:1953-1965). Without `h2` first, an
        // HTTP/2-only endpoint rejects the request line as an invalid version.
        // hyper-rustls' `enable_http2` writes that same pair onto the config it is handed
        // (`connector/builder.rs:346`); the connector owns the config now, so it is set
        // here.
        let mut tls = config;
        tls.alpn_protocols = vec![b"h2".to_vec(), b"http/1.1".to_vec()];
        let connector = Verified {
            tcp,
            tls: Arc::new(tls),
            handshake: handshake_timeout,
        };
        Self::pooled(Client::builder(TokioExecutor::new()), pool).build(connector)
    }

    fn verified_client(&self) -> Result<&VerifiedClient, HttpsError> {
        let limits = self.limits;
        let check = self.guard.clone();
        self.tls
            .get_or_init(|| {
                super::client_config()
                    .map(|config| {
                        Self::tls_client(
                            config,
                            self.connect_timeout,
                            limits.pool,
                            limits.handshake_timeout,
                            check,
                        )
                    })
                    .map_err(|error| error.to_string())
            })
            .as_ref()
            .map_err(|error| HttpsError::Request(format!("TLS trust configuration: {error}")))
    }

    /// The dial policy applied to a host that is an address literal.
    ///
    /// A literal never reaches a resolver (`hyper-util client/legacy/connect/http.rs:558-561`
    /// parses it and dials), so the resolver-side filter in `Guarded` cannot see it and this is
    /// the equivalent of the baseline's control function, which is handed the dial target whole
    /// (`webhook/dial_guard.go:95-112`). `url::Url` has already normalized every IPv4 spelling a
    /// WHATWG parser accepts into dotted form, so the two variants below are the whole literal
    /// surface; a scoped IPv6 is not a host this parser produces.
    fn check_literal(&self, url: &url::Url) -> Result<(), HttpsError> {
        let Some(check) = &self.guard else {
            return Ok(());
        };
        let ip = match url.host() {
            Some(url::Host::Ipv4(addr)) => std::net::IpAddr::V4(addr),
            Some(url::Host::Ipv6(addr)) => std::net::IpAddr::V6(addr),
            _ => return Ok(()),
        };
        let port = url.port_or_known_default().unwrap_or(80);
        match check(SocketAddr::new(ip, port)) {
            Ok(()) => Ok(()),
            Err(error) => Err(HttpsError::Transport(error.to_string())),
        }
    }

    /// Follow at most ten requests using net/http's 301/302/303 GET conversion
    /// and 307/308 replay semantics. Across origins, authorization/cookies are
    /// removed permanently. Every HTTPS hop verifies the new host/chain and
    /// re-negotiates ALPN, so a hop to an HTTP/2 endpoint is spoken to in HTTP/2.
    /// A client built with `with_dial_guard` reports its first response instead of
    /// following, which is what that transport does with a dial control installed.
    pub async fn post(
        &self,
        url: &str,
        headers: HeaderMap,
        body: Bytes,
    ) -> Result<(u16, HeaderMap), HttpsError> {
        let raw = url;
        let mut url = url::Url::parse(url).map_err(|e| HttpsError::Request(e.to_string()))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(HttpsError::Request(
                "initial endpoint must use http or https".into(),
            ));
        }
        let mut target = initial_target(raw, &url);
        // Boxed so the two arms below await the same future: with no total there is no timer to
        // wrap it in, and `async` blocks cannot be named at this position.
        let exchange = Box::pin(async {
            let mut method = Method::POST;
            let mut body = body;
            let mut headers = headers;
            let mut explicit_referer = headers.get(header::REFERER).cloned();
            for hop in 0..10 {
                self.check_literal(&url)?;
                let wire = target.take();
                let original = wire.as_deref();
                let mut request = Request::builder()
                    .method(method.clone())
                    .uri(original.unwrap_or(url.as_str()))
                    .body(Full::new(body.clone()))
                    .map_err(|e| HttpsError::Request(e.to_string()))?;
                *request.headers_mut() = headers.clone();
                let response = if url.scheme() == "https" {
                    self.verified_client()?.request(request).await
                } else {
                    self.plain.request(request).await
                }
                .map_err(|e| {
                    let detail = chain_text(&e);
                    if rejects_certificate(&e) {
                        HttpsError::Tls(detail)
                    } else if handshake_expired(&e) {
                        HttpsError::Handshake(detail)
                    } else {
                        HttpsError::Transport(detail)
                    }
                })?;
                let status = response.status().as_u16();
                if !matches!(status, 301 | 302 | 303 | 307 | 308) {
                    return Ok(response);
                }
                // Like Go net/http, treat an empty Location as absent. Joining
                // an empty URL would replay a 307/308 POST to the same receiver.
                let Some(location) = response
                    .headers()
                    .get(header::LOCATION)
                    .filter(|value| !value.is_empty())
                else {
                    return Ok(response);
                };
                let location = redirect_location(location.as_bytes());
                validate_url_encoding(&location)
                    .map_err(|reason| HttpsError::Transport(format!("{reason} in redirect")))?;
                let next = url
                    .join(&location)
                    .map_err(|e| HttpsError::Transport(format!("invalid redirect URL: {e}")))?;
                // net/http parses Location before calling CheckRedirect. Even
                // guarded clients retry malformed responses at the original URL,
                // but must never dial a redirect target.
                if !self.follow_redirects {
                    return Ok(response);
                }
                target = redirect_target(original.unwrap_or(url.as_str()), &location, &next)
                    .map(Cow::Owned);
                // net/http drains small or unknown-length redirect bodies
                // before following Location, within the same exchange deadline.
                const REDIRECT_LIMIT: usize = 2 << 10;
                let body_len = response.body().size_hint().exact();
                if body_len.is_none_or(|len| len <= REDIRECT_LIMIT as u64) {
                    drain_response(response.into_body(), REDIRECT_LIMIT).await;
                } else {
                    drop(response);
                }
                if hop == 9 {
                    return Err(HttpsError::Request("stopped after 10 redirects".into()));
                }
                if !matches!(next.scheme(), "http" | "https") {
                    return Err(HttpsError::Request(
                        "redirect must use http or https".into(),
                    ));
                }
                headers.remove(header::REFERER);
                let original = original.and_then(|s| s.parse().ok());
                let referer = explicit_referer
                    .as_ref()
                    .filter(|v| !v.is_empty())
                    .or(original.as_ref());
                if let Some(value) = redirect_referer(&url, &next, referer) {
                    headers.insert(header::REFERER, value);
                }
                if url.origin() != next.origin() {
                    explicit_referer = None;
                    headers.remove(header::AUTHORIZATION);
                    headers.remove(header::COOKIE);
                    headers.remove(header::PROXY_AUTHORIZATION);
                }
                if matches!(status, 301..=303) && method != Method::GET && method != Method::HEAD {
                    method = Method::GET;
                    body = Bytes::new();
                    headers.remove(header::CONTENT_LENGTH);
                    headers.remove(header::TRANSFER_ENCODING);
                    // net/http drops representation headers when a redirect
                    // rewrites POST to GET. A 307/308 keeps the original body.
                    headers.remove(header::CONTENT_ENCODING);
                    headers.remove(header::CONTENT_LANGUAGE);
                    headers.remove(header::CONTENT_LOCATION);
                    headers.remove(header::CONTENT_TYPE);
                }
                url = next;
            }
            unreachable!("loop returns on its last hop")
        });
        let deadline = self
            .total
            .and_then(|d| tokio::time::Instant::now().checked_add(d));
        let response = match deadline {
            Some(end) => tokio::time::timeout_at(end, exchange)
                .await
                .map_err(|_| HttpsError::Timeout)??,
            None => exchange.await?,
        };
        let (parts, body) = response.into_parts();
        let status = parts.status.as_u16();
        if status == 429 || (status >= 500 && status != 501) {
            // go-retryablehttp drains small error responses before backoff
            // so a retry can reuse the connection. A slow or broken body
            // must not replace the status or discard Retry-After.
            let drain = drain_response(body, 4096);
            if let Some(end) = deadline {
                let _ = tokio::time::timeout_at(end, drain).await;
            } else {
                drain.await;
            }
        }
        Ok((status, parts.headers))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    /// The production policy of `PoolLimits::default()`, which every notifier
    /// transport gets: `IdleConnTimeout: 90 * time.Second` and
    /// `MaxIdleConnsPerHost: runtime.GOMAXPROCS(0) + 1` from go-cleanhttp's pooled
    /// transport (`cleanhttp.go:32`, `:36`). Go's `GOMAXPROCS` default is the number of
    /// logical CPUs the process may use, which is what `available_parallelism` reports.
    #[test]
    fn the_default_idle_policy_is_cleanhttp_s_pooled_transport() {
        let limits = PoolLimits::default();
        assert_eq!(limits.idle_timeout, Duration::from_secs(90));
        assert_eq!(
            limits.max_idle_per_host,
            std::thread::available_parallelism().map_or(1, |cpus| cpus.get()) + 1,
            "the idle ceiling is bounded per host, not unbounded"
        );
        // `TLSHandshakeTimeout: 10 * time.Second` (`cleanhttp.go:33`) rides the same
        // transport, so the client every notifier builds has all three bounds.
        assert_eq!(
            TransportLimits::default(),
            TransportLimits {
                pool: limits,
                handshake_timeout: Duration::from_secs(10),
            }
        );
    }
    #[tokio::test]
    async fn webhook_response_headers_are_bounded_before_delivery() {
        let client = HttpsClient::new(Duration::from_secs(1), Duration::from_secs(3)).unwrap();
        for size in [60 * 1024, 65536, 65537, 70 * 1024] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(stream.read_u8().await.unwrap());
                }
                let prefix = "HTTP/1.1 200 OK\r\nX-Test: ";
                let suffix = "\r\nContent-Length: 0\r\n\r\n";
                let value = "a".repeat(size - prefix.len() - suffix.len());
                let response = format!("{prefix}{value}{suffix}");
                if size == 65537 {
                    stream.write_all(&response.as_bytes()[..8192]).await.unwrap();
                    tokio::task::yield_now().await;
                    stream.write_all(&response.as_bytes()[8192..]).await.unwrap();
                } else {
                    stream.write_all(response.as_bytes()).await.unwrap();
                }
            });
            let result = client.post(&url, HeaderMap::new(), Bytes::new()).await;
            server.await.unwrap();
            assert_eq!(result.is_ok(), size <= 65536, "response head size {size}");
        }
    }

    #[tokio::test]
    async fn webhook_redirect_reuses_connection_after_small_or_chunked_body() {
        let client = HttpsClient::new(Duration::from_secs(1), Duration::from_secs(3)).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/start", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            for path in [
                "/start",
                "/hooks/%2E%2e/middle?tag='x'&sig=a%2Fb",
                "/hooks/%2E%2e/end?sig='a'+b",
            ] {
                let mut head = Vec::new();
                while !head.ends_with(b"\r\n\r\n") {
                    head.push(stream.read_u8().await.unwrap());
                }
                assert!(head.starts_with(format!("POST {path} HTTP/1.1").as_bytes()));
                let mut payload = [0; 12];
                stream.read_exact(&mut payload).await.unwrap();
                assert_eq!(&payload, b"egress_ended");
                let (headers, body) = match path {
                    "/start" => (
                        "307 Redirect\r\nLocation: /hooks/%2E%2e/middle?tag='x'&sig=a%2Fb#local\r\nContent-Length: 4",
                        "next",
                    ),
                    "/hooks/%2E%2e/middle?tag='x'&sig=a%2Fb" => (
                        "308 Redirect\r\nLocation: end?sig='a'+b\r\nTransfer-Encoding: chunked",
                        "4\r\nnext\r\n0\r\n\r\n",
                    ),
                    _ => ("200 OK\r\nContent-Length: 0", ""),
                };
                stream
                    .write_all(format!("HTTP/1.1 {headers}\r\n\r\n").as_bytes())
                    .await
                    .unwrap();
                if !body.is_empty() {
                    tokio::time::sleep(Duration::from_millis(20)).await;
                    stream.write_all(body.as_bytes()).await.unwrap();
                }
            }
        });
        let result = client
            .post(&url, HeaderMap::new(), Bytes::from_static(b"egress_ended"))
            .await;
        server.await.unwrap();
        assert_eq!(result.unwrap().0, 200);
    }

    #[tokio::test]
    async fn webhook_retry_drains_small_error_body_for_connection_reuse() {
        let client = HttpsClient::new(Duration::from_secs(1), Duration::from_secs(2)).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            for status in ["503 Unavailable", "200 OK"] {
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(stream.read_u8().await.unwrap());
                }
                if status == "200 OK" {
                    stream
                        .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                        .await
                        .unwrap();
                    break;
                }
                let head = format!("HTTP/1.1 {status}\r\nContent-Length: 4\r\n\r\n");
                stream.write_all(head.as_bytes()).await.unwrap();
                tokio::time::sleep(Duration::from_millis(20)).await;
                stream.write_all(b"body").await.unwrap();
            }
        });
        for status in [503, 200] {
            let result = client
                .post(&url, HeaderMap::new(), Bytes::new())
                .await
                .unwrap();
            assert_eq!(result.0, status);
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn webhook_stalled_retry_body_preserves_status_and_retry_after() {
        let client = HttpsClient::new(Duration::from_secs(1), Duration::from_millis(500)).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(stream.read_u8().await.unwrap());
            }
            stream
                .write_all(b"HTTP/1.1 429 Slow\r\nRetry-After: 3\r\nContent-Length: 8\r\n\r\nx")
                .await
                .unwrap();
            let _ = stream.read_u8().await;
        });
        let (status, headers) = tokio::time::timeout(
            Duration::from_secs(2),
            client.post(&url, HeaderMap::new(), Bytes::new()),
        )
        .await
        .unwrap()
        .unwrap();
        assert_eq!(status, 429);
        assert_eq!(headers[header::RETRY_AFTER], "3");
        server.await.unwrap();
    }

    #[tokio::test]
    async fn webhook_reused_connection_checks_each_response_head() {
        let client = HttpsClient::new(Duration::from_secs(1), Duration::from_secs(3)).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}/", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (mut stream, _) = listener.accept().await.unwrap();
            for fields in [
                "X-Test: ok\r\n".repeat(120),
                "X-Large: ".to_owned() + &"x".repeat(70000) + "\r\n",
            ] {
                let mut request = Vec::new();
                while !request.ends_with(b"\r\n\r\n") {
                    request.push(stream.read_u8().await.unwrap());
                }
                let response = format!("HTTP/1.1 200 OK\r\n{fields}Content-Length: 0\r\n\r\n");
                stream.write_all(response.as_bytes()).await.unwrap();
            }
        });
        let first = client
            .post(&url, HeaderMap::new(), Bytes::new())
            .await
            .unwrap();
        assert_eq!(first.1.get_all("x-test").iter().count(), 120);
        let second = client.post(&url, HeaderMap::new(), Bytes::new()).await;
        server.await.unwrap();
        assert!(
            matches!(second, Err(HttpsError::Transport(ref detail)) if detail.contains("message head is too large"))
        );
    }

    #[tokio::test]
    async fn webhook_redirect_checks_escapes_outside_the_raw_query() {
        let client = HttpsClient::new(Duration::from_secs(1), Duration::from_secs(3)).unwrap();
        let guarded_client = HttpsClient::with_dial_guard(
            Duration::from_secs(1),
            Some(Duration::from_secs(3)),
            Arc::new(|_| Ok(())),
        )
        .unwrap();
        for (client, guarded) in [(&guarded_client, true), (&client, false)] {
            for (location, valid) in [
                ("/bad%2", false),
                ("/ok?x=%zz", true),
                ("/ok#%zz", false),
                ("/ok%25", true),
                ("http://[bad", false),
                ("/a\tb", false),
            ] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let url = format!("http://{}/", listener.local_addr().unwrap());
                let server = tokio::spawn(async move {
                    for code in [307, 200]
                        .into_iter()
                        .take(if guarded || !valid { 1 } else { 2 })
                    {
                        let (mut stream, _) = listener.accept().await.unwrap();
                        let mut buf = Vec::new();
                        while !buf.ends_with(b"\r\n\r\n") {
                            buf.push(stream.read_u8().await.unwrap());
                        }
                        let reply = format!(
                            "HTTP/1.1 {code} Test\r\nLocation: {location}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        );
                        stream.write_all(reply.as_bytes()).await.unwrap();
                    }
                });
                let result = client.post(&url, HeaderMap::new(), Bytes::new()).await;
                if valid {
                    assert_eq!(result.unwrap().0, if guarded { 307 } else { 200 });
                    server.await.unwrap();
                } else {
                    server.await.unwrap();
                    assert!(
                        matches!(result, Err(HttpsError::Transport(ref msg)) if msg.contains("redirect")),
                        "{location}: {result:?}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn webhook_empty_location_returns_the_original_response_without_replay() {
        let client = HttpsClient::new(Duration::from_secs(1), Duration::from_secs(3)).unwrap();
        for status in [301, 302, 303, 307, 308] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let url = format!("http://{}/egress", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                // A second request gets a different response so a replay is observable.
                for code in [status, 200] {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut head = Vec::new();
                    while !head.ends_with(b"\r\n\r\n") {
                        head.push(stream.read_u8().await.unwrap());
                    }
                    if head.starts_with(b"POST ") {
                        let mut event = [0; 12];
                        stream.read_exact(&mut event).await.unwrap();
                        assert_eq!(&event, b"egress_ended");
                    }
                    let reply = format!(
                        "HTTP/1.1 {code} Test\r\nLocation: \r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                    );
                    stream.write_all(reply.as_bytes()).await.unwrap();
                }
            });
            let result = client
                .post(&url, HeaderMap::new(), Bytes::from_static(b"egress_ended"))
                .await
                .unwrap();
            server.abort();
            assert_eq!(result.0, status);
        }
    }

    #[test]
    fn webhook_redirect_referer_omits_credentials_and_stays_on_origin() {
        let source = url::Url::parse("https://user:pass@example.org/hook?x=1#local").unwrap();
        let target = source.join("/next").unwrap();
        let explicit = header::HeaderValue::from_static("https://example.org/custom");
        assert_eq!(
            redirect_referer(&source, &target, None).unwrap(),
            "https://example.org/hook?x=1"
        );
        assert_eq!(redirect_referer(&source, &target, Some(&explicit)), Some(explicit.clone()));
        for url in ["http://example.org/", "https://other.example.org/", "https://example.org:9443/"] {
            let target = url::Url::parse(url).unwrap();
            assert!(redirect_referer(&source, &target, None).is_none());
            assert!(redirect_referer(&source, &target, Some(&explicit)).is_none());
        }
    }

    #[test]
    fn webhook_initial_target_preserves_go_request_uri_after_authority_normalization() {
        for (suffix, expected) in [
            ("/hook/%2e%2e/call?sig='x'", "/hook/%2e%2e/call?sig='x'"),
            (
                "/录制/../事件?sig='a+b'",
                "/%E5%BD%95%E5%88%B6/../%E4%BA%8B%E4%BB%B6?sig='a+b'",
            ),
            (
                "/录制/a%2Fb!%3F?tag='ok'",
                "/%E5%BD%95%E5%88%B6/a/b%21%3F?tag='ok'",
            ),
            ("?tag='x'", "/?tag='x'"),
        ] {
            let raw = format!("https://EXAMPLE.org:443{suffix}#local");
            let parsed = url::Url::parse(&raw).unwrap();
            assert_eq!(
                initial_target(&raw, &parsed).unwrap(),
                format!("https://example.org{expected}")
            );
        }
    }

    #[tokio::test]
    async fn webhook_redirect_retains_body_headers_only_while_replaying_post() {
        let client = HttpsClient::new(Duration::from_secs(1), Duration::from_secs(3)).unwrap();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "HTTP://{}/bucket/%2e%2e/events?sig='a%2fb'#local",
            listener.local_addr().unwrap()
        );
        let server = tokio::spawn(async move {
            let mut previous = None;
            let host = listener.local_addr().unwrap();
            for (method, path, status) in [
                ("POST", "/bucket/%2e%2e/events?sig='a%2fb'", 307),
                ("POST", "/%e5%bd%95%e5%88%b6", 307),
                ("POST", "/record/%ff.mp4?x=1", 303),
                ("GET", "/%e5%bd%95%e5%88%b6", 200),
            ] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut buf = Vec::new();
                while !buf.ends_with(b"\r\n\r\n") {
                    buf.push(stream.read_u8().await.unwrap());
                }
                let head = String::from_utf8(buf).unwrap().to_ascii_lowercase();
                assert!(head.starts_with(&format!("{} {path} ", method.to_ascii_lowercase())));
                let referer = head.lines().find_map(|line| line.strip_prefix("referer: "));
                assert_eq!(referer, previous.as_deref());
                previous = Some(format!("http://{host}{path}"));
                for field in [
                    "content-type",
                    "content-language",
                    "content-location",
                    "content-encoding",
                ] {
                    assert_eq!(head.contains(field), method == "POST", "{head}");
                }
                if method == "POST" {
                    assert_eq!(stream.read_u8().await.unwrap(), b'x');
                }
                let location: &[u8] = if path == "/%e5%bd%95%e5%88%b6" && method == "POST" {
                    b"/record/\xff.mp4?x=1"
                } else {
                    "/录制".as_bytes()
                };
                let mut reply = format!("HTTP/1.1 {status} Test\r\nLocation: ").into_bytes();
                reply.extend_from_slice(location);
                reply.extend_from_slice(b"\r\nContent-Length: 0\r\nConnection: close\r\n\r\n");
                stream.write_all(&reply).await.unwrap();
            }
        });
        let mut headers = HeaderMap::new();
        headers.insert(
            header::CONTENT_TYPE,
            "application/webhook+json".parse().unwrap(),
        );
        headers.insert(header::CONTENT_LANGUAGE, "en".parse().unwrap());
        headers.insert(header::CONTENT_LOCATION, "/event".parse().unwrap());
        headers.insert(header::CONTENT_ENCODING, "identity".parse().unwrap());
        let result = client
            .post(&url, headers, Bytes::from_static(b"x"))
            .await
            .unwrap();
        assert_eq!(result.0, 200);
        server.await.unwrap();
    }

    #[tokio::test]
    async fn empty_trust_store_does_not_disable_plain_http_or_fail_until_https_hop() {
        let client = HttpsClient::new(Duration::from_secs(1), Duration::from_secs(2)).unwrap();
        assert!(client.tls.get().is_none());
        // Model a host whose first TLS trust-source load found no valid roots.
        assert!(
            client
                .tls
                .set(Err("no valid system trust anchors".into()))
                .is_ok()
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for redirect in [false, true] {
                let (mut stream, _) = listener.accept().await.unwrap();
                let mut bytes = [0; 2048];
                let n = stream.read(&mut bytes).await.unwrap();
                assert!(n > 0);
                let status = if redirect {
                    "307 Temporary Redirect\r\nLocation: https://localhost:9/"
                } else {
                    "200 OK"
                };
                stream
                    .write_all(
                        format!(
                            "HTTP/1.1 {status}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        )
                        .as_bytes(),
                    )
                    .await
                    .unwrap();
            }
        });
        let url = format!("http://{addr}/");
        assert_eq!(
            client
                .post(&url, HeaderMap::new(), Bytes::new())
                .await
                .unwrap()
                .0,
            200
        );
        assert!(matches!(
            client.post(&url, HeaderMap::new(), Bytes::new()).await,
            Err(HttpsError::Request(_))
        ));
        server.await.unwrap();
    }
}
