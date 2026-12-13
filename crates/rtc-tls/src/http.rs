//! HTTPS transport with an explicit verified rustls configuration. No platform
//! verifier, native crypto backend or global default provider is involved.
//!
//! TLS hops negotiate ALPN `["h2", "http/1.1"]` in that preference order, which is
//! what go-cleanhttp's `ForceAttemptHTTP2` transport offers; a hop that selects
//! `h2` is spoken to in HTTP/2, every other hop in HTTP/1.1. Each handshake carries the
//! baseline's 10 s `TLSHandshakeTimeout`, disarmed the moment the handshake completes, so
//! an endpoint that stalls the negotiation costs one bound rather than the request total.
use std::{
    fmt,
    future::Future,
    pin::Pin,
    sync::{Arc, OnceLock},
    task::{Context, Poll},
    time::Duration,
};

use bytes::Bytes;
use http_body_util::Full;
use hyper::http::{HeaderMap, Method, Request, Uri, header};
use hyper_rustls::MaybeHttpsStream;
use hyper_util::client::legacy::{Builder, Client, connect::HttpConnector};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use rustls_pki_types::ServerName;
use tokio::net::TcpStream;
use tokio_rustls::TlsConnector;

type BoxError = Box<dyn std::error::Error + Send + Sync>;
/// What the verified connector hands hyper: a TLS stream, or the plain socket for a hop
/// that did not ask for one.
type VerifiedStream = MaybeHttpsStream<TokioIo<TcpStream>>;
type VerifiedClient = Client<Verified, Full<Bytes>>;
#[derive(Clone)]
pub struct HttpsClient {
    plain: Client<HttpConnector, Full<Bytes>>,
    tls: Arc<OnceLock<Result<VerifiedClient, String>>>,
    connect_timeout: Duration,
    /// A total over one exchange, which is what `http.Client.Timeout` is. `None` is the shape the
    /// webhook notifier's client actually has: `cleanhttp.DefaultPooledClient()` builds a client with
    /// a transport and no total (`cleanhttp.go:54-58`), and the notifier applies one only when
    /// `ClientTimeout > 0` (`webhook/resource_url_notifier.go:134-135`) - a field no caller in the
    /// server sets. Without a total an endpoint that answers late is answered rather than retried, so
    /// one event reaches the customer once.
    total: Option<Duration>,
    limits: TransportLimits,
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
    tcp: HttpConnector,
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
        Self::build(config, connect_timeout, Some(timeout), limits)
    }

    /// A client that bounds the exchange by `total`, or by nothing at all when it is `None` — which is
    /// the shape of the oracle's webhook transport: `cleanhttp.DefaultPooledClient()` carries a
    /// transport and no `http.Client.Timeout` (`cleanhttp.go:54-58`). A patient endpoint is then waited
    /// out and one event is delivered once, instead of once per timed-out attempt.
    pub fn with_optional_request_total(
        connect_timeout: Duration,
        total: Option<Duration>,
    ) -> Result<Self, super::TlsError> {
        Ok(Self::build(
            None,
            connect_timeout,
            total,
            TransportLimits::default(),
        ))
    }

    fn build(
        config: Option<rustls::ClientConfig>,
        connect_timeout: Duration,
        total: Option<Duration>,
        limits: TransportLimits,
    ) -> Self {
        let mut tcp = HttpConnector::new();
        tcp.set_connect_timeout(Some(connect_timeout));
        let client = Self {
            plain: Self::pooled(Client::builder(TokioExecutor::new()), limits.pool).build(tcp),
            tls: Arc::new(OnceLock::new()),
            connect_timeout,
            total,
            limits,
        };
        if let Some(config) = config {
            let _ = client.tls.set(Ok(Self::tls_client(
                config,
                connect_timeout,
                limits.pool,
                limits.handshake_timeout,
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
        builder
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
    ) -> VerifiedClient {
        let mut tcp = HttpConnector::new();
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
        self.tls
            .get_or_init(|| {
                super::client_config()
                    .map(|config| {
                        Self::tls_client(
                            config,
                            self.connect_timeout,
                            limits.pool,
                            limits.handshake_timeout,
                        )
                    })
                    .map_err(|error| error.to_string())
            })
            .as_ref()
            .map_err(|error| HttpsError::Request(format!("TLS trust configuration: {error}")))
    }

    /// Follow at most ten requests using net/http's 301/302/303 GET conversion
    /// and 307/308 replay semantics. Across origins, authorization/cookies are
    /// removed permanently. Every HTTPS hop verifies the new host/chain and
    /// re-negotiates ALPN, so a hop to an HTTP/2 endpoint is spoken to in HTTP/2.
    pub async fn post(
        &self,
        url: &str,
        headers: HeaderMap,
        body: Bytes,
    ) -> Result<(u16, HeaderMap), HttpsError> {
        let mut url = url::Url::parse(url).map_err(|e| HttpsError::Request(e.to_string()))?;
        if !matches!(url.scheme(), "http" | "https") {
            return Err(HttpsError::Request(
                "initial endpoint must use http or https".into(),
            ));
        }
        // Boxed so the two arms below await the same future: with no total there is no timer to
        // wrap it in, and `async` blocks cannot be named at this position.
        let exchange = Box::pin(async {
            let mut method = Method::POST;
            let mut body = body;
            let mut headers = headers;
            for hop in 0..10 {
                let mut request = Request::builder()
                    .method(method.clone())
                    .uri(url.as_str())
                    .body(Full::new(body.clone()))
                    .map_err(|e| HttpsError::Request(e.to_string()))?;
                *request.headers_mut() = headers.clone();
                let response = if url.scheme() == "https" {
                    self.verified_client()?.request(request).await
                } else {
                    self.plain.request(request).await
                }
                .map_err(|e| {
                    let detail = format!(
                        "{e}: {}",
                        std::error::Error::source(&e)
                            .map(ToString::to_string)
                            .unwrap_or_default()
                    );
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
                    return Ok((status, response.headers().clone()));
                }
                let Some(location) = response.headers().get(header::LOCATION) else {
                    return Ok((status, response.headers().clone()));
                };
                if hop == 9 {
                    return Err(HttpsError::Request("stopped after 10 redirects".into()));
                }
                let location = location
                    .to_str()
                    .map_err(|e| HttpsError::Request(e.to_string()))?;
                let next = url
                    .join(location)
                    .map_err(|e| HttpsError::Request(e.to_string()))?;
                if !matches!(next.scheme(), "http" | "https") {
                    return Err(HttpsError::Request(
                        "redirect must use http or https".into(),
                    ));
                }
                if url.origin() != next.origin() {
                    headers.remove(header::AUTHORIZATION);
                    headers.remove(header::COOKIE);
                    headers.remove(header::PROXY_AUTHORIZATION);
                }
                if matches!(status, 301..=303) && method != Method::GET && method != Method::HEAD {
                    method = Method::GET;
                    body = Bytes::new();
                    headers.remove(header::CONTENT_LENGTH);
                    headers.remove(header::TRANSFER_ENCODING);
                }
                url = next;
            }
            unreachable!("loop returns on its last hop")
        });
        match self.total {
            Some(total) => tokio::time::timeout(total, exchange)
                .await
                .map_err(|_| HttpsError::Timeout)?,
            // `http.Client.Timeout` is zero, so net/http arms no timer over the round trip at all:
            // the exchange runs to whatever the transport's own dial and handshake bounds allow
            // (`transport.go:1546-1560`), which is why a patient endpoint gets one request.
            None => exchange.await,
        }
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
