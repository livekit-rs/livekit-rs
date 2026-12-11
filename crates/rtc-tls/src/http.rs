//! HTTPS transport with an explicit verified rustls configuration. No platform
//! verifier, native crypto backend or global default provider is involved.
//!
//! TLS hops negotiate ALPN `["h2", "http/1.1"]` in that preference order, which is
//! what go-cleanhttp's `ForceAttemptHTTP2` transport offers; a hop that selects
//! `h2` is spoken to in HTTP/2, every other hop in HTTP/1.1.
use std::{
    sync::{Arc, OnceLock},
    time::Duration,
};

use bytes::Bytes;
use http_body_util::Full;
use hyper::http::{HeaderMap, Method, Request, header};
use hyper_rustls::{HttpsConnector, HttpsConnectorBuilder};
use hyper_util::client::legacy::{Builder, Client, connect::HttpConnector};
use hyper_util::rt::{TokioExecutor, TokioTimer};

type VerifiedClient = Client<HttpsConnector<HttpConnector>, Full<Bytes>>;
#[derive(Clone)]
pub struct HttpsClient {
    plain: Client<HttpConnector, Full<Bytes>>,
    tls: Arc<OnceLock<Result<VerifiedClient, String>>>,
    connect_timeout: Duration,
    timeout: Duration,
    pool: PoolLimits,
}

#[derive(Debug, thiserror::Error)]
pub enum HttpsError {
    #[error("invalid HTTPS request: {0}")]
    Request(String),
    #[error("HTTPS request timed out")]
    Timeout,
    #[error("HTTPS certificate verification failed: {0}")]
    Tls(String),
    #[error("HTTPS request failed: {0}")]
    Transport(String),
}

/// The `rustls` error anywhere in a hyper failure chain.
///
/// The verifier's verdict arrives two `io::Error` boxes below
/// `client error (Connect)`, and `io::Error::source` stops at the first box, so
/// the custom payloads are walked too.
fn rustls_error<'a>(error: &'a (dyn std::error::Error + 'static)) -> Option<&'a rustls::Error> {
    let mut pending: Vec<&'a (dyn std::error::Error + 'static)> = vec![error];
    while let Some(current) = pending.pop() {
        if let Some(tls) = current.downcast_ref::<rustls::Error>() {
            return Some(tls);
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
        rustls_error(error),
        Some(rustls::Error::InvalidCertificate(_))
    )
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

impl HttpsClient {
    pub fn new(connect_timeout: Duration, timeout: Duration) -> Result<Self, super::TlsError> {
        Ok(Self::with_pool(
            None,
            connect_timeout,
            timeout,
            PoolLimits::default(),
        ))
    }

    pub fn with_config(
        config: rustls::ClientConfig,
        connect_timeout: Duration,
        timeout: Duration,
    ) -> Self {
        Self::with_pool(
            Some(config),
            connect_timeout,
            timeout,
            PoolLimits::default(),
        )
    }

    /// `config` is `None` for Go's lazy trust initialization: plain HTTP works on hosts
    /// without a CA store; only an actual HTTPS hop needs trust anchors.
    pub fn with_pool(
        config: Option<rustls::ClientConfig>,
        connect_timeout: Duration,
        timeout: Duration,
        pool: PoolLimits,
    ) -> Self {
        let mut tcp = HttpConnector::new();
        tcp.set_connect_timeout(Some(connect_timeout));
        let client = Self {
            plain: Self::pooled(Client::builder(TokioExecutor::new()), pool).build(tcp),
            tls: Arc::new(OnceLock::new()),
            connect_timeout,
            timeout,
            pool,
        };
        if let Some(config) = config {
            let _ = client
                .tls
                .set(Ok(Self::tls_client(config, connect_timeout, pool)));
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
    ) -> VerifiedClient {
        let mut tcp = HttpConnector::new();
        tcp.enforce_http(false);
        tcp.set_connect_timeout(Some(connect_timeout));
        // `ForceAttemptHTTP2` (cleanhttp.go:35) makes the oracle offer ALPN
        // ["h2", "http/1.1"] (h2_bundle.go:7539-7543) and switch transports on a
        // negotiated h2 (transport.go:1953-1965). Without `h2` first, an
        // HTTP/2-only endpoint rejects the request line as an invalid version.
        let connector = HttpsConnectorBuilder::new()
            .with_tls_config(config)
            .https_or_http()
            .enable_http1()
            .enable_http2()
            .wrap_connector(tcp);
        Self::pooled(Client::builder(TokioExecutor::new()), pool).build(connector)
    }

    fn verified_client(&self) -> Result<&VerifiedClient, HttpsError> {
        self.tls
            .get_or_init(|| {
                super::client_config()
                    .map(|config| Self::tls_client(config, self.connect_timeout, self.pool))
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
        tokio::time::timeout(self.timeout, async {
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
        })
        .await
        .map_err(|_| HttpsError::Timeout)?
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
            std::thread::available_parallelism()
                .map_or(1, |cpus| cpus.get())
                + 1,
            "the idle ceiling is bounded per host, not unbounded"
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
