use bytes::Bytes;
use hyper::http::{HeaderMap, header};
use rtc_tls::tokio_rustls::TlsAcceptor;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};

async fn endpoint(responses: Vec<String>) -> (String, tokio::task::JoinHandle<Vec<String>>) {
    endpoint_with_alpn(responses, None).await
}

/// An HTTPS endpoint that answers each connection with one raw HTTP/1.1
/// `responses` entry. `alpn` pins what the server is willing to negotiate, so a
/// test can state whether HTTP/2 support was available on the wire.
async fn endpoint_with_alpn(
    responses: Vec<String>,
    alpn: Option<Vec<Vec<u8>>>,
) -> (String, tokio::task::JoinHandle<Vec<String>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "https://localhost:{}",
        listener.local_addr().unwrap().port()
    );
    let mut config = rtc_tls::server_config_from_pem(
        include_bytes!("fixtures/server.pem"),
        include_bytes!("fixtures/server-key.pem"),
    )
    .unwrap();
    config.alpn_protocols = alpn.unwrap_or_default();
    let task = tokio::spawn(async move {
        let mut requests = Vec::new();
        for response in responses {
            let (tcp, _) = listener.accept().await.unwrap();
            let mut tls = TlsAcceptor::from(Arc::new(config.clone()))
                .accept(tcp)
                .await
                .unwrap();
            let mut request = Vec::new();
            loop {
                let mut buffer = [0; 1024];
                let count = tls.read(&mut buffer).await.unwrap();
                assert!(count > 0);
                request.extend_from_slice(&buffer[..count]);
                assert!(request.len() <= 65536);
                if let Some(split) = request.windows(4).position(|chunk| chunk == b"\r\n\r\n") {
                    let head = String::from_utf8_lossy(&request[..split]);
                    let len: usize = head
                        .lines()
                        .find_map(|line| {
                            line.to_ascii_lowercase()
                                .strip_prefix("content-length:")
                                .map(|value| value.trim().parse().unwrap())
                        })
                        .unwrap_or(0);
                    if request.len() >= split + 4 + len {
                        break;
                    }
                }
            }
            requests.push(String::from_utf8(request).unwrap());
            tls.write_all(response.as_bytes()).await.unwrap();
            let _ = tls.shutdown().await;
        }
        requests
    });
    (url, task)
}
fn client() -> rtc_tls::http::HttpsClient {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/root.pem");
    rtc_tls::http::HttpsClient::with_config(
        rtc_tls::client_config_with_ca_file(&path).unwrap(),
        Duration::from_secs(2),
        Duration::from_secs(5),
    )
}
fn headers() -> HeaderMap {
    let mut headers = HeaderMap::new();
    headers.insert(
        header::AUTHORIZATION,
        "signed-webhook-token".parse().unwrap(),
    );
    headers.insert(
        header::CONTENT_TYPE,
        "application/webhook+json".parse().unwrap(),
    );
    headers
}
#[tokio::test]
async fn https_post_and_307_keep_method_body_and_same_origin_authorization() {
    let (url, server) = endpoint(vec!["HTTP/1.1 307 Temporary Redirect\r\nLocation: /next\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into(), "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into()]).await;
    let (status, _) = client()
        .post(&url, headers(), Bytes::from_static(b"event-body"))
        .await
        .unwrap();
    assert_eq!(status, 200);
    let requests = server.await.unwrap();
    assert!(requests[0].starts_with("POST / HTTP/1.1"));
    assert!(requests[1].starts_with("POST /next HTTP/1.1"));
    for request in requests {
        assert!(request.contains("authorization: signed-webhook-token"));
        assert!(request.ends_with("event-body"));
    }
}
#[tokio::test]
async fn redirect_to_another_origin_removes_authorization_and_302_changes_to_get() {
    let (destination, dest_server) = endpoint(vec![
        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into(),
    ])
    .await;
    let (url, server) = endpoint(vec![format!("HTTP/1.1 302 Found\r\nLocation: {destination}/next\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")]).await;
    assert_eq!(
        client()
            .post(&url, headers(), Bytes::from_static(b"event-body"))
            .await
            .unwrap()
            .0,
        200
    );
    assert_eq!(server.await.unwrap().len(), 1);
    let requests = dest_server.await.unwrap();
    assert!(requests[0].starts_with("GET /next HTTP/1.1"));
    assert!(!requests[0].contains("authorization:"));
    assert!(!requests[0].contains("event-body"));
}
#[tokio::test]
async fn redirects_have_a_finite_hop_limit() {
    let redirect = "HTTP/1.1 307 Temporary Redirect\r\nLocation: /again\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
    let (url, server) = endpoint(vec![redirect.into(); 10]).await;
    let error = client()
        .post(&url, headers(), Bytes::new())
        .await
        .unwrap_err();
    assert!(matches!(error, rtc_tls::http::HttpsError::Request(_)));
    assert_eq!(server.await.unwrap().len(), 10);
}

#[tokio::test]
async fn http_upgrade_redirect_uses_verified_https_and_preserves_307_body() {
    let (destination, server) = endpoint(vec![
        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into(),
    ])
    .await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let origin = format!("HTTP://127.0.0.1:{}", listener.local_addr().unwrap().port());
    let redirect = tokio::spawn(async move {
        let (mut tcp, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        loop {
            let mut buffer = [0; 1024];
            let count = tcp.read(&mut buffer).await.unwrap();
            assert!(count > 0);
            request.extend_from_slice(&buffer[..count]);
            if request.windows(4).any(|part| part == b"\r\n\r\n") {
                break;
            }
        }
        tcp.write_all(format!("HTTP/1.1 307 Temporary Redirect\r\nLocation: {destination}/upgraded\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").as_bytes()).await.unwrap();
    });
    assert_eq!(
        client()
            .post(&origin, headers(), Bytes::from_static(b"event-body"))
            .await
            .unwrap()
            .0,
        200
    );
    redirect.await.unwrap();
    let requests = server.await.unwrap();
    assert!(requests[0].starts_with("POST /upgraded HTTP/1.1"));
    assert!(requests[0].ends_with("event-body"));
    assert!(!requests[0].contains("authorization:"));
}

/// The retry policy reads the variant, so the verdict is pinned where it is
/// made: a chain the verifier rejected is not a transport failure, while a
/// handshake that dies on the wire still is.
#[tokio::test]
async fn a_rejected_certificate_is_reported_apart_from_a_transport_failure() {
    let rejecting = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let rejecting_addr = rejecting.local_addr().unwrap();
    let config = Arc::new(
        rtc_tls::server_config_from_pem(
            include_bytes!("fixtures/server.pem"),
            include_bytes!("fixtures/server-key.pem"),
        )
        .unwrap(),
    );
    let handshake = tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = rejecting.accept().await else {
                return;
            };
            let _ = TlsAcceptor::from(config.clone()).accept(tcp).await;
        }
    });
    let abrupt = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let abrupt_addr = abrupt.local_addr().unwrap();
    let drop_connections = tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = abrupt.accept().await else {
                return;
            };
            drop(tcp);
        }
    });
    let untrusted = rtc_tls::http::HttpsClient::with_config(
        rtc_tls::client_config_with_roots(rustls::RootCertStore::empty()).unwrap(),
        Duration::from_secs(2),
        Duration::from_secs(5),
    );
    let error = untrusted
        .post(
            &format!("https://localhost:{}/", rejecting_addr.port()),
            headers(),
            Bytes::new(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, rtc_tls::http::HttpsError::Tls(_)),
        "an unknown issuer must not look recoverable: {error:?}"
    );
    assert!(error.to_string().contains("UnknownIssuer"), "{error}");
    let error = untrusted
        .post(
            &format!("https://localhost:{}/", abrupt_addr.port()),
            headers(),
            Bytes::new(),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, rtc_tls::http::HttpsError::Transport(_)),
        "a socket closed under the handshake stays retryable: {error:?}"
    );
    handshake.abort();
    drop_connections.abort();
}

/// What an HTTP/2 endpoint observed on one stream.
#[derive(Clone, Debug)]
struct H2Request {
    version: hyper::Version,
    method: hyper::Method,
    uri: String,
    headers: Vec<(String, String)>,
    body: String,
}

/// An HTTPS endpoint whose only ALPN offer is `alpn`, serving HTTP/2 with
/// `statuses` in stream order.
async fn h2_endpoint(
    alpn: Vec<&'static [u8]>,
    statuses: Vec<u16>,
) -> (
    String,
    Arc<std::sync::Mutex<Vec<H2Request>>>,
    tokio::task::JoinHandle<()>,
) {
    use hyper::service::service_fn;
    use hyper_util::rt::{TokioExecutor, TokioIo};

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "https://localhost:{}/hook",
        listener.local_addr().unwrap().port()
    );
    let mut config = rtc_tls::server_config_from_pem(
        include_bytes!("fixtures/server.pem"),
        include_bytes!("fixtures/server-key.pem"),
    )
    .unwrap();
    config.alpn_protocols = alpn.into_iter().map(<[u8]>::to_vec).collect();
    let config = Arc::new(config);
    let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
    let returned = seen.clone();
    let statuses = Arc::new(statuses);
    let task = tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            let Ok(tls) = TlsAcceptor::from(config.clone()).accept(tcp).await else {
                continue;
            };
            let seen = seen.clone();
            let statuses = statuses.clone();
            let builder = hyper::server::conn::http2::Builder::new(TokioExecutor::new());
            let served = builder.serve_connection(
                TokioIo::new(tls),
                service_fn(move |request| {
                    let seen = seen.clone();
                    let statuses = statuses.clone();
                    async move {
                        let observed = H2Request {
                            version: request.version(),
                            method: request.method().clone(),
                            uri: request.uri().to_string(),
                            headers: request
                                .headers()
                                .iter()
                                .map(|(name, value)| {
                                    (
                                        name.as_str().to_string(),
                                        String::from_utf8_lossy(value.as_bytes()).to_string(),
                                    )
                                })
                                .collect(),
                            body: String::new(),
                        };
                        let body = http_body_util::BodyExt::collect(request.into_body())
                            .await
                            .map(|collected| {
                                String::from_utf8_lossy(&collected.to_bytes()).to_string()
                            })
                            .unwrap_or_default();
                        let mut seen = seen.lock().unwrap();
                        let index = seen.len().min(statuses.len() - 1);
                        let status = statuses[index];
                        let mut observed = observed;
                        observed.body = body;
                        seen.push(observed);
                        drop(seen);
                        let mut response =
                            hyper::Response::new(http_body_util::Full::new(Bytes::new()));
                        *response.status_mut() = hyper::http::StatusCode::from_u16(status).unwrap();
                        Ok::<_, std::convert::Infallible>(response)
                    }
                }),
            );
            let _ = served.await;
        }
    });
    (url, returned, task)
}

/// go-cleanhttp's transport sets `ForceAttemptHTTP2` (`cleanhttp.go:35`), which
/// makes `net/http` offer ALPN `["h2","http/1.1"]` (`h2_bundle.go:7539-7543`) and
/// switch to the h2 round tripper once the handshake selects h2
/// (`transport.go:1953-1965`). An ALPN-`h2`-only endpoint is therefore reachable
/// for the oracle and unreachable for a client that only offers HTTP/1.1.
#[tokio::test]
async fn an_http2_only_endpoint_receives_the_signed_post() {
    let (url, seen, server) = h2_endpoint(vec![b"h2"], vec![200]).await;
    let (status, _) = client()
        .post(&url, headers(), Bytes::from_static(b"event-body"))
        .await
        .expect("an endpoint that only speaks HTTP/2 is a supported endpoint");
    assert_eq!(status, 200);
    let observed = seen.lock().unwrap()[0].clone();
    server.abort();
    assert_eq!(observed.version, hyper::Version::HTTP_2, "{observed:?}");
    assert_eq!(observed.method, hyper::Method::POST);
    // `:scheme` and `:authority` carry the target onto the stream, as in Go's h2.
    assert!(
        observed.uri.starts_with("https://localhost:") && observed.uri.ends_with("/hook"),
        "{observed:?}"
    );
    assert_eq!(observed.body, "event-body");
    for name in ["authorization", "content-type"] {
        assert!(
            observed.headers.iter().any(|(key, _)| key == name),
            "{name} must survive onto the h2 stream: {observed:?}"
        );
    }
}

/// The offer order carries the preference: against an endpoint that supports
/// both, Go uses HTTP/2, so the client must list `h2` before `http/1.1`.
#[tokio::test]
async fn http2_is_preferred_over_http1_when_the_endpoint_supports_both() {
    let (url, seen, server) = h2_endpoint(vec![b"h2", b"http/1.1"], vec![200]).await;
    let (status, _) = client()
        .post(&url, headers(), Bytes::from_static(b"event-body"))
        .await
        .expect("a dual-protocol endpoint is reachable");
    assert_eq!(status, 200);
    let observed = seen.lock().unwrap()[0].clone();
    server.abort();
    assert_eq!(
        observed.version,
        hyper::Version::HTTP_2,
        "h2 must be offered first: {observed:?}"
    );
}

/// Enabling HTTP/2 must not cost the common case: an endpoint that only offers
/// `http/1.1` keeps getting the HTTP/1.1 request.
#[tokio::test]
async fn an_http1_only_endpoint_still_receives_the_http1_post() {
    let (url, server) = endpoint_with_alpn(
        vec!["HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into()],
        Some(vec![b"http/1.1".to_vec()]),
    )
    .await;
    assert_eq!(
        client()
            .post(&url, headers(), Bytes::from_static(b"event-body"))
            .await
            .unwrap()
            .0,
        200
    );
    let requests = server.await.unwrap();
    assert!(
        requests[0].starts_with("POST / HTTP/1.1"),
        "{}",
        &requests[0]
    );
}

/// Plaintext hops stay HTTP/1.1: Go reaches unencrypted HTTP/2 only when
/// `Protocols` explicitly drops HTTP/1 (`transport.go:1946-1951`), which the
/// webhook client never configures.
#[tokio::test]
async fn a_plaintext_hop_stays_on_http1() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        let (mut tcp, _) = listener.accept().await.unwrap();
        let mut request = Vec::new();
        loop {
            let mut buffer = [0; 1024];
            let count = tcp.read(&mut buffer).await.unwrap();
            request.extend_from_slice(&buffer[..count]);
            if request.windows(4).any(|part| part == b"\r\n\r\n") {
                break;
            }
        }
        tcp.write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        String::from_utf8(request).unwrap()
    });
    let client =
        rtc_tls::http::HttpsClient::new(Duration::from_secs(2), Duration::from_secs(5)).unwrap();
    assert_eq!(
        client
            .post(
                &format!("http://{addr}/hook"),
                headers(),
                Bytes::from_static(b"event-body"),
            )
            .await
            .unwrap()
            .0,
        200
    );
    let request = server.await.unwrap();
    assert!(
        request.starts_with("POST /hook HTTP/1.1"),
        "prior-knowledge HTTP/2 on plaintext is not the baseline: {request}"
    );
}

/// A keep-alive HTTP/1 endpoint that counts the sockets it holds, which is how a
/// test observes what the client's connection pool does after a delivery settles.
struct PoolEcho {
    url: String,
    accepted: Arc<std::sync::atomic::AtomicUsize>,
    open: Arc<std::sync::atomic::AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

struct Held(Arc<std::sync::atomic::AtomicUsize>);
impl Drop for Held {
    fn drop(&mut self) {
        self.0.fetch_sub(1, std::sync::atomic::Ordering::SeqCst);
    }
}

impl PoolEcho {
    async fn start() -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://127.0.0.1:{}/hook",
            listener.local_addr().unwrap().port()
        );
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let open = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let task = tokio::spawn({
            let (accepted, open) = (accepted.clone(), open.clone());
            async move {
                loop {
                    let Ok((mut tcp, _)) = listener.accept().await else {
                        return;
                    };
                    accepted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    open.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    let held = Held(open.clone());
                    tokio::spawn(async move {
                        let _held = held;
                        let mut request = Vec::new();
                        loop {
                            let mut buffer = [0; 1024];
                            let Ok(count) = tcp.read(&mut buffer).await else {
                                return;
                            };
                            if count == 0 {
                                return;
                            }
                            request.extend_from_slice(&buffer[..count]);
                            if request.windows(4).any(|part| part == b"\r\n\r\n") {
                                request.clear();
                                if tcp
                                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                                    .await
                                    .is_err()
                                {
                                    return;
                                }
                            }
                        }
                    });
                }
            }
        });
        Self {
            url,
            accepted,
            open,
            task,
        }
    }
    fn accepted(&self) -> usize {
        self.accepted.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn open(&self) -> usize {
        self.open.load(std::sync::atomic::Ordering::SeqCst)
    }
    /// Wait until the held-socket count stops moving, so a verdict is taken after the
    /// pool has finished returning (or dropping) every connection from the burst.
    async fn settled(&self) -> usize {
        let mut stable = self.open();
        let mut unchanged = 0;
        for _ in 0..60 {
            tokio::time::sleep(Duration::from_millis(50)).await;
            let now = self.open();
            if now == stable {
                unchanged += 1;
                if unchanged >= 6 {
                    return now;
                }
            } else {
                unchanged = 0;
                stable = now;
            }
        }
        stable
    }
}

impl Drop for PoolEcho {
    fn drop(&mut self) {
        self.task.abort();
    }
}

/// `cleanhttp.DefaultPooledTransport` (the transport `retryablehttp.NewClient` installs
/// for every webhook POST, go-retryablehttp v0.7.8 `client.go:440-450`) caps idle
/// sockets per host at `runtime.GOMAXPROCS(0) + 1` (`cleanhttp.go:36`), and net/http
/// closes a socket that cannot enter the idle list instead of keeping it
/// (`transport.go:1044-1048`, `:1141-1143`). A burst larger than the cap therefore
/// settles back down rather than pinning one socket per concurrent delivery.
#[tokio::test]
async fn a_burst_larger_than_the_idle_cap_closes_its_surplus_sockets() {
    let server = PoolEcho::start().await;
    let client = rtc_tls::http::HttpsClient::with_limits(
        None,
        Duration::from_secs(2),
        Duration::from_secs(10),
        rtc_tls::http::TransportLimits {
            pool: rtc_tls::http::PoolLimits {
                max_idle_per_host: 2,
                idle_timeout: Duration::from_secs(60),
            },
            ..Default::default()
        },
    );
    let mut calls = Vec::new();
    for _ in 0..6 {
        let client = client.clone();
        let url = server.url.clone();
        calls.push(tokio::spawn(async move {
            client
                .post(&url, HeaderMap::new(), Bytes::new())
                .await
                .map(|(status, _)| status)
        }));
    }
    for call in calls {
        assert_eq!(call.await.unwrap().unwrap(), 200);
    }
    let accepted = server.accepted();
    let open = server.settled().await;
    eprintln!("pool surplus witness {{\"accepted\":{accepted},\"open\":{open}}}");
    assert!(
        accepted > 2,
        "six concurrent deliveries must exceed the injected cap to exercise it: {accepted}"
    );
    assert_eq!(open, 2, "the surplus sockets are closed, not parked");
}

/// The same transport also arms a per-socket idle timer when a connection returns to
/// the pool (`transport.go:1160-1166`, with h2 following `h2_bundle.go:9388-9391` and
/// `:10644-10655`), so an endpoint that goes quiet loses its sockets without waiting for
/// another request.
#[tokio::test]
async fn an_idle_socket_is_closed_without_another_request() {
    let server = PoolEcho::start().await;
    let client = rtc_tls::http::HttpsClient::with_limits(
        None,
        Duration::from_secs(2),
        Duration::from_secs(10),
        rtc_tls::http::TransportLimits {
            pool: rtc_tls::http::PoolLimits {
                max_idle_per_host: 4,
                idle_timeout: Duration::from_millis(200),
            },
            ..Default::default()
        },
    );
    assert_eq!(
        client
            .post(&server.url, HeaderMap::new(), Bytes::new())
            .await
            .unwrap()
            .0,
        200
    );
    assert_eq!(
        server.accepted(),
        1,
        "a keep-alive delivery opens one socket"
    );
    let deadline = Instant::now() + Duration::from_secs(5);
    while server.open() > 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let open = server.open();
    eprintln!("pool idle witness {{\"accepted\":1,\"open\":{open}}}");
    assert_eq!(open, 0, "an idle socket is reaped with no further request");
    assert_eq!(
        client
            .post(&server.url, HeaderMap::new(), Bytes::new())
            .await
            .unwrap()
            .0,
        200,
        "the next delivery still works after the reap"
    );
    assert_eq!(server.accepted(), 2);
}

/// A TLS endpoint that either never enters the handshake, the way a wedged customer
/// listener does, or completes it and withholds the response. `accepted`/`open` are how a
/// leg sees whether a timed-out handshake abandoned its socket.
struct StalledTls {
    url: String,
    accepted: Arc<std::sync::atomic::AtomicUsize>,
    open: Arc<std::sync::atomic::AtomicUsize>,
    task: tokio::task::JoinHandle<()>,
}

impl StalledTls {
    async fn start(stalled: bool, thinking: Duration) -> Self {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "https://localhost:{}",
            listener.local_addr().unwrap().port()
        );
        let accepted = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let open = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let mut config = rtc_tls::server_config_from_pem(
            include_bytes!("fixtures/server.pem"),
            include_bytes!("fixtures/server-key.pem"),
        )
        .unwrap();
        // The legs are about where the deadline sits, not about which protocol the
        // negotiation picks, so the server settles on the protocol this fixture speaks.
        config.alpn_protocols = vec![b"http/1.1".to_vec()];
        let task = tokio::spawn({
            let (accepted, open) = (accepted.clone(), open.clone());
            async move {
                let Ok((tcp, _)) = listener.accept().await else {
                    return;
                };
                accepted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                open.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let _held = Held(open.clone());
                if stalled {
                    let mut tcp = tcp;
                    let mut buffer = [0; 256];
                    loop {
                        match tcp.read(&mut buffer).await {
                            Ok(0) | Err(_) => return,
                            Ok(_) => {}
                        }
                    }
                }
                let Ok(mut tls) = TlsAcceptor::from(Arc::new(config)).accept(tcp).await else {
                    return;
                };
                tokio::time::sleep(thinking).await;
                let _ = tls
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n")
                    .await;
            }
        });
        Self {
            url,
            accepted,
            open,
            task,
        }
    }
    fn accepted(&self) -> usize {
        self.accepted.load(std::sync::atomic::Ordering::SeqCst)
    }
    fn open(&self) -> usize {
        self.open.load(std::sync::atomic::Ordering::SeqCst)
    }
}

impl Drop for StalledTls {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn verified(handshake: Duration, timeout: Duration) -> rtc_tls::http::HttpsClient {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/root.pem");
    rtc_tls::http::HttpsClient::with_limits(
        Some(rtc_tls::client_config_with_ca_file(&path).unwrap()),
        Duration::from_secs(2),
        timeout,
        rtc_tls::http::TransportLimits {
            handshake_timeout: handshake,
            ..Default::default()
        },
    )
}

/// go-cleanhttp gives every webhook transport a 10 s `TLSHandshakeTimeout`
/// (`cleanhttp.go:33`), and net/http puts it on the handshake alone: the socket is already
/// dialed (`transport.go:1723-1724`), only the handshake races the timer (`:1726-1731`),
/// and an expiry closes that socket instead of pooling it (`:1742-1747`). hyper-rustls
/// offers no such bound, so a listener that accepts and then says nothing held the
/// delivery until the caller's overall timeout.
#[tokio::test]
async fn a_stalled_tls_handshake_ends_on_the_handshake_bound() {
    let server = StalledTls::start(true, Duration::from_secs(0)).await;
    let client = verified(Duration::from_millis(300), Duration::from_secs(5));
    let started = Instant::now();
    let error = client
        .post(&server.url, HeaderMap::new(), Bytes::new())
        .await
        .unwrap_err();
    let elapsed = started.elapsed();
    eprintln!(
        "handshake witness {{\"verdict\":\"{error}\",\"elapsed_ms\":{}}}",
        elapsed.as_millis()
    );
    assert!(
        matches!(error, rtc_tls::http::HttpsError::Handshake(_)),
        "an expired handshake is its own verdict, unlike the request total: {error}"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "the handshake bound must fire long before the 5 s total: {elapsed:?}"
    );
    assert_eq!(
        server.accepted(),
        1,
        "one handshake-bound attempt is one connection"
    );
    let deadline = Instant::now() + Duration::from_secs(3);
    while server.open() > 0 && Instant::now() < deadline {
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert_eq!(
        server.open(),
        0,
        "the timed-out socket is closed, not carried into the pool"
    );
}

/// The other half of the same line of Go: the timer is stopped once the handshake has
/// completed (`transport.go:1737-1739`), so an endpoint that is slow to *answer* is not a
/// handshake failure. A deadline placed around the whole connect would turn every patient
/// customer into a transport fault.
#[tokio::test]
async fn a_slow_response_is_not_reported_as_a_handshake_timeout() {
    let server = StalledTls::start(false, Duration::from_millis(1_200)).await;
    let client = verified(Duration::from_millis(300), Duration::from_secs(5));
    let started = Instant::now();
    let status = client
        .post(&server.url, HeaderMap::new(), Bytes::new())
        .await
        .map(|(status, _)| status);
    eprintln!(
        "slow response witness {{\"verdict\":{:?},\"elapsed_ms\":{}}}",
        status.as_ref().err(),
        started.elapsed().as_millis()
    );
    assert_eq!(
        status.unwrap(),
        200,
        "four handshake bounds' worth of thinking is still inside the request total"
    );
}

/// What a request total still does when a caller asks for one: it is the outer bound, so a handshake
/// bound longer than it cannot stretch the attempt. The webhook notifier asks for exactly this shape at
/// 10 s (`webhook::REQUEST_TOTAL`, the baseline's `defaultClientTimeout` at
/// `webhook/resource_url_notifier.go:46`, `:154`), so the constructor path below is the one the notifier
/// uses; the test shrinks the total so the leg stays fast and grades which bound wins the race.
#[tokio::test]
async fn the_request_total_still_bounds_a_handshake_longer_than_it() {
    let server = StalledTls::start(true, Duration::from_secs(0)).await;
    let client = verified(Duration::from_secs(30), Duration::from_millis(400));
    let started = Instant::now();
    let error = client
        .post(&server.url, HeaderMap::new(), Bytes::new())
        .await
        .unwrap_err();
    eprintln!(
        "request total witness {{\"verdict\":\"{error}\",\"elapsed_ms\":{}}}",
        started.elapsed().as_millis()
    );
    assert!(
        matches!(error, rtc_tls::http::HttpsError::Timeout),
        "the request total must win that race: {error}"
    );
}

/// A plain-HTTP endpoint that answers 200 for every request it has finished reading, `thinking` later,
/// and counts how many requests it took. Plain because that is the scheme a configured webhook URL
/// carries, and counted because the finding this file's last two tests make is about a duplicate
/// delivery rather than about a latency figure.
async fn stalling_http(thinking: Duration) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "http://127.0.0.1:{}/egress",
        listener.local_addr().unwrap().port()
    );
    let took = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let served = took.clone();
    tokio::spawn(async move {
        loop {
            let Ok((mut tcp, _)) = listener.accept().await else {
                return;
            };
            served.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let mut request = Vec::new();
            let mut bytes = [0; 1024];
            while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                match tcp.read(&mut bytes).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => request.extend_from_slice(&bytes[..n]),
                }
            }
            tokio::time::sleep(thinking).await;
            let _ = tcp
                .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
                .await;
        }
    });
    (url, took)
}

/// The control half: a caller that *asks* for a request total still gets one, so the witness below
/// cannot pass because a timer quietly stopped working.
#[tokio::test]
async fn a_request_total_still_cuts_an_exchange_the_endpoint_has_not_answered() {
    let (url, took) = stalling_http(Duration::from_millis(1_200)).await;
    let client =
        rtc_tls::http::HttpsClient::new(Duration::from_secs(2), Duration::from_millis(400))
            .unwrap();
    let error = client
        .post(&url, HeaderMap::new(), Bytes::from_static(b"body"))
        .await
        .unwrap_err();
    eprintln!(
        "total cut witness {{\"verdict\":\"{error}\",\"requests\":{}}}",
        took.load(std::sync::atomic::Ordering::SeqCst)
    );
    assert!(
        matches!(error, rtc_tls::http::HttpsError::Timeout),
        "a total of 400ms must cut an exchange the endpoint is still thinking about: {error}"
    );
}

/// The counterfactual for the two tests above: a client built with `None` keeps only the dial bound, so
/// an endpoint that answers late is answered once. The notifier no longer builds that shape - it passes
/// the baseline's 10 s (`webhook/resource_url_notifier.go:46`, `:154`) - and this leg is what shows the
/// two shapes differ: with a total in front of the same endpoint the customer is asked again instead of
/// being waited out.
#[tokio::test]
async fn without_a_request_total_a_patient_endpoint_is_answered_and_asks_once() {
    let (url, took) = stalling_http(Duration::from_millis(1_200)).await;
    let client =
        rtc_tls::http::HttpsClient::with_optional_request_total(Duration::from_secs(2), None)
            .unwrap();
    let started = Instant::now();
    let (status, _) = client
        .post(&url, HeaderMap::new(), Bytes::from_static(b"body"))
        .await
        .expect("the endpoint answers, just not at once");
    let requests = took.load(std::sync::atomic::Ordering::SeqCst);
    eprintln!(
        "no total witness {{\"status\":{status},\"requests\":{requests},\"elapsed_ms\":{}}}",
        started.elapsed().as_millis()
    );
    assert_eq!(status, 200);
    assert_eq!(
        requests, 1,
        "one event reached the endpoint {requests} times"
    );
}

/// The sink half of a dial-guard leg: an HTTPS endpoint that answers every connection with
/// `response` and counts the connections it accepted. `Connection: close` keeps the two counts
/// equal, so a witness can state how many times the customer's receiver was reached.
async fn counted_endpoint(response: String) -> (String, Arc<std::sync::atomic::AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let url = format!(
        "https://localhost:{}",
        listener.local_addr().unwrap().port()
    );
    let hits = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = hits.clone();
    let config = Arc::new(
        rtc_tls::server_config_from_pem(
            include_bytes!("fixtures/server.pem"),
            include_bytes!("fixtures/server-key.pem"),
        )
        .unwrap(),
    );
    tokio::spawn(async move {
        loop {
            let Ok((tcp, _)) = listener.accept().await else {
                return;
            };
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            let Ok(mut tls) = TlsAcceptor::from(config.clone()).accept(tcp).await else {
                continue;
            };
            let _ = tls.write_all(response.as_bytes()).await;
            let _ = tls.shutdown().await;
        }
    });
    (url, hits)
}

/// A plain listener that only counts the sockets a client opens, which is what a refusal has to
/// leave at zero.
async fn counted_socket() -> (u16, Arc<std::sync::atomic::AtomicUsize>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let accepts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
    let counted = accepts.clone();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            counted.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
            drop(socket);
        }
    });
    (port, accepts)
}

fn refuses_loopback() -> rtc_tls::http::DialCheck {
    Arc::new(|addr: std::net::SocketAddr| {
        if addr.ip().is_loopback() {
            Err(std::io::Error::new(
                std::io::ErrorKind::PermissionDenied,
                format!("blocked destination address: {}", addr.ip()),
            ))
        } else {
            Ok(())
        }
    })
}

fn permits_everything() -> rtc_tls::http::DialCheck {
    Arc::new(|_: std::net::SocketAddr| Ok(()))
}

fn guarded(check: rtc_tls::http::DialCheck) -> rtc_tls::http::HttpsClient {
    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/root.pem");
    rtc_tls::http::HttpsClient::with_config_and_dial_guard(
        rtc_tls::client_config_with_ca_file(&root).unwrap(),
        Duration::from_secs(2),
        Duration::from_secs(5),
        check,
    )
}

/// An address spelled as a literal never reaches a resolver, so the client consults the policy for
/// it before the request is built; the refusal is the caller's text and no socket is opened.
#[tokio::test]
async fn a_guard_refuses_a_literal_destination_without_dialling_it() {
    let (port, accepts) = counted_socket().await;
    let client = rtc_tls::http::HttpsClient::with_dial_guard(
        Duration::from_secs(2),
        Some(Duration::from_secs(5)),
        refuses_loopback(),
    )
    .unwrap();
    for url in [
        format!("http://127.0.0.1:{port}/hook"),
        format!("http://[::1]:{port}/hook"),
        format!("http://2130706433:{port}/hook"),
        format!("http://127.1:{port}/hook"),
    ] {
        let error = client
            .post(&url, headers(), Bytes::from_static(b"event-body"))
            .await
            .unwrap_err();
        let text = error.to_string();
        assert!(
            matches!(error, rtc_tls::http::HttpsError::Transport(_)),
            "{url} failed as {text}"
        );
        assert!(
            text.contains("blocked destination address"),
            "{url} failed as {text}"
        );
    }
    assert_eq!(
        accepts.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "a refused literal must not open a socket"
    );
}

/// The other half of the same rule: a destination that is a name is judged on what it resolves to,
/// inside the resolver the connector asks.
#[tokio::test]
async fn a_guard_refuses_a_name_whose_only_answers_are_refused() {
    let (port, accepts) = counted_socket().await;
    let client = rtc_tls::http::HttpsClient::with_dial_guard(
        Duration::from_secs(2),
        Some(Duration::from_secs(5)),
        refuses_loopback(),
    )
    .unwrap();
    let error = client
        .post(
            &format!("http://localhost:{port}/hook"),
            headers(),
            Bytes::from_static(b"event-body"),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(error, rtc_tls::http::HttpsError::Transport(_)),
        "the refusal surfaces as a failed dial: {error}"
    );
    assert!(
        error.to_string().contains("blocked destination address"),
        "a refused name must report the policy, not a lookup failure: {error}"
    );
    assert_eq!(
        accepts.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "every answer was refused, so nothing was dialled"
    );
}

/// Installing the policy also stops redirect following, which is the coupling the baseline's
/// transport has: a 3xx is the receiver's answer, and the `Location` target is never dialled
/// (`webhook/resource_url_notifier.go:176-181`).
#[tokio::test]
async fn a_guard_reports_a_redirect_as_the_answer_instead_of_following_it() {
    let (destination, dest_hits) = counted_endpoint(
        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into(),
    )
    .await;
    let (origin, origin_hits) = counted_endpoint(format!(
        "HTTP/1.1 302 Found\r\nLocation: {destination}/next\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    ))
    .await;
    let (status, _) = guarded(permits_everything())
        .post(&origin, headers(), Bytes::from_static(b"event-body"))
        .await
        .expect("a guarded client still reports the answer it got");
    assert_eq!(status, 302, "the redirect is the answer, not a hop");
    assert_eq!(origin_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(
        dest_hits.load(std::sync::atomic::Ordering::SeqCst),
        0,
        "the redirect target must not be dialled"
    );

    // The control half: the same pair of endpoints reached by a client built without a policy
    // still gets its redirect followed, so the difference above is the guard's doing.
    let (destination, dest_hits) = counted_endpoint(
        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into(),
    )
    .await;
    let (origin, origin_hits) = counted_endpoint(format!(
        "HTTP/1.1 302 Found\r\nLocation: {destination}/next\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
    ))
    .await;
    let (status, _) = client()
        .post(&origin, headers(), Bytes::from_static(b"event-body"))
        .await
        .unwrap();
    assert_eq!(status, 200);
    assert_eq!(origin_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
    assert_eq!(dest_hits.load(std::sync::atomic::Ordering::SeqCst), 1);
}

/// A policy that permits the answer leaves the exchange exactly as it found it: one request, the
/// signed headers, the same status. This is the witness that the connector-side wrapper is inert
/// for every client that was not built to refuse anything.
#[tokio::test]
async fn a_guard_that_permits_every_answer_sends_the_same_request() {
    let (url, server) = endpoint(vec![
        "HTTP/1.1 200 OK\r\nContent-Length: 0\r\nConnection: close\r\n\r\n".into(),
    ])
    .await;
    assert_eq!(
        guarded(permits_everything())
            .post(&url, headers(), Bytes::from_static(b"event-body"))
            .await
            .unwrap()
            .0,
        200
    );
    let requests = server.await.unwrap();
    assert_eq!(requests.len(), 1);
    assert!(requests[0].starts_with("POST / HTTP/1.1"));
    assert!(requests[0].contains("authorization: signed-webhook-token"));
    assert!(requests[0].ends_with("event-body"));
}
