use bytes::Bytes;
use hyper::http::{HeaderMap, header};
use rtc_tls::tokio_rustls::TlsAcceptor;
use std::sync::Arc;
use std::time::Duration;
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
                            version: request.version().clone(),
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
