//! One webhook POST with go-retryablehttp v0.7.8 default semantics
//! (impl-notes/api-auth-webhook.md §4.3-4.4): `RetryMax = 4` (5 attempts),
//! exponential backoff `1s·2^n` capped at 30 s, explicit `Retry-After` delays
//! capped at the same limit on 429/503. Retry on transport errors, 429 and 5xx except 501, never
//! on other statuses and never on a certificate the verifier rejected. The same
//! body and JWT are reused for every attempt.

use std::time::{Duration, SystemTime};

use super::address::DialGuard;
use bytes::Bytes;
use reqwest::header::{
    ACCEPT_ENCODING, AUTHORIZATION, CONTENT_TYPE, HeaderMap, RETRY_AFTER, USER_AGENT,
};

pub const RETRY_MAX: u32 = 4;
pub const BACKOFF_MIN: Duration = Duration::from_secs(1);
pub const BACKOFF_MAX: Duration = Duration::from_secs(30);
pub const CONTENT_TYPE_WEBHOOK: &str = "application/webhook+json";
pub const USER_AGENT_LIVEKIT: &str = "LiveKit";

/// Result of a delivery attempt sequence.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DeliveryOutcome {
    /// A response was received and not retried (2xx, or a non-retryable status;
    /// upstream logs 4xx as "sent webhook" too).
    Delivered(u16),
    /// Retries exhausted or a non-retryable transport error.
    Failed(String),
}

/// `DefaultRetryPolicy` for a received status.
pub fn should_retry_status(status: u16) -> bool {
    status == 429 || (status >= 500 && status != 501)
}

/// `DefaultBackoff(min=1s, max=30s, attemptNum, resp)`.
pub fn backoff(attempt: u32, status: Option<u16>, headers: Option<&HeaderMap>) -> Duration {
    if matches!(status, Some(429) | Some(503))
        && let Some(d) = headers.and_then(retry_after)
    {
        // ResourceURLNotifier.cappedBackoff also bounds receiver-supplied
        // delays, so one endpoint cannot stall a resource queue indefinitely.
        return d.min(BACKOFF_MAX);
    }
    let mult = 1u64.checked_shl(attempt).unwrap_or(u64::MAX);
    let secs = BACKOFF_MIN.as_secs().saturating_mul(mult);
    Duration::from_secs(secs).min(BACKOFF_MAX)
}

/// `Retry-After` as signed decimal seconds or an RFC1123 date.
pub fn retry_after(headers: &HeaderMap) -> Option<Duration> {
    let value = headers.get(RETRY_AFTER)?.to_str().ok()?;
    super::retry_after::parse(value, SystemTime::now())
}

/// The URL as it reaches a log line or a recorded send error: `redactURL`
/// (`webhook/resource_url_notifier.go:212-223`).
///
/// Upstream masks the userinfo of a destination and every query value, because the receiver's own
/// URL may carry credentials that the failure text would otherwise repeat. The masking runs on the
/// raw string, so a URL the parser would reject is masked too. `logFields` passes
/// `redactURL(url)` for the `url` field (`webhook/notifier.go:243-250`), and the retry give-up
/// text carries the masked URL because `redactedErrorHandler` wraps a `redactURLError` of the
/// transport's `*url.Error` (`webhook/resource_url_notifier.go:191-202`).
pub(crate) fn redact_url(raw: &str) -> String {
    if let Some((scheme, rest)) = raw.split_once("://") {
        let authority_end = rest.find(['/', '?', '#']).unwrap_or(rest.len());
        if let Some(at) = rest[..authority_end].rfind('@') {
            // A malformed URL can have its first '?' before '://'. Go still
            // masks userinfo first, then processes the entire resulting query.
            if scheme.contains('?') {
                return redact_query_values(&format!("{scheme}://{{...}}{}", &rest[at..]));
            }
            let mut out = String::with_capacity(raw.len());
            out.push_str(scheme);
            out.push_str("://{...}");
            append_masked_query(&mut out, &rest[at..]);
            return out;
        }
    }
    redact_query_values(raw)
}

pub(crate) fn redact_query_values(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    append_masked_query(&mut out, raw);
    out
}

// Match utils.RedactUrlQueryValues without collecting a String per field.
// Preserve raw separators, bare keys, empty values and duplicate names.
fn append_masked_query(out: &mut String, raw: &str) {
    let Some((base, query)) = raw.split_once('?') else {
        out.push_str(raw);
        return;
    };
    out.push_str(base);
    for (index, param) in query.split('&').enumerate() {
        out.push(if index == 0 { '?' } else { '&' });
        match param.split_once('=') {
            Some((key, value)) if !value.is_empty() => {
                out.push_str(key);
                out.push_str("={...}");
            }
            _ => out.push_str(param),
        }
    }
}

/// POST `body` to `url` with the webhook headers, retrying per policy.
pub async fn deliver(
    client: &reqwest::Client,
    url: &str,
    jwt: &str,
    body: Bytes,
) -> DeliveryOutcome {
    deliver_impl(client, None, url, jwt, body, DialGuard::OFF).await
}

/// The notifier's delivery path, which carries the dial policy the notifier's clients were
/// built with so a destination that is an address literal is refused before a request is made.
pub(crate) async fn deliver_with_https(
    client: &reqwest::Client,
    https: &rtc_tls::http::HttpsClient,
    url: &str,
    jwt: &str,
    body: Bytes,
    guard: DialGuard,
) -> DeliveryOutcome {
    deliver_impl(client, Some(https), url, jwt, body, guard).await
}

async fn deliver_impl(
    client: &reqwest::Client,
    https: Option<&rtc_tls::http::HttpsClient>,
    url: &str,
    jwt: &str,
    body: Bytes,
    guard: DialGuard,
) -> DeliveryOutcome {
    // retryablehttp.NewRequest parses the configured receiver before the
    // first dial. Only errors in a response Location can retry this URL.
    if let Err(reason) = rtc_tls::http::validate_url_encoding(url) {
        return DeliveryOutcome::Failed(reason.into());
    }
    // Invalid schemes cannot reach the dialer. In particular a literal host
    // on an unsupported scheme must not turn into a retryable guard refusal.
    if let Err(super::WebhookError::InvalidUrl { reason, .. }) = super::validate_url(url) {
        return DeliveryOutcome::Failed(reason);
    }
    for attempt in 0..=RETRY_MAX {
        let result: Result<(u16, HeaderMap), (String, bool)> = match guard.refuse_literal(url) {
            // A destination the policy refuses is a failed dial, which is the class of error the
            // baseline keeps retrying rather than a terminal one: the recorded outcome is the
            // same `giving up after 5 attempt(s)` the guarded oracle reports
            // (`webhook/resource_url_notifier.go:402-410`).
            Some(reason) => Err((reason, false)),
            None => {
                if let Some(https) = https {
                    // One parser/connector handles both schemes and every redirect hop.
                    // Raw prefix checks misroute legal case-insensitive HTTPS schemes,
                    // and a plaintext-only client cannot follow HTTP -> HTTPS redirects.
                    let mut headers = HeaderMap::new();
                    let Ok(auth) = jwt.parse() else {
                        return DeliveryOutcome::Failed("invalid Authorization header".into());
                    };
                    headers.insert(AUTHORIZATION, auth);
                    headers.insert(
                        CONTENT_TYPE,
                        CONTENT_TYPE_WEBHOOK.parse().expect("static header"),
                    );
                    headers.insert(
                        USER_AGENT,
                        USER_AGENT_LIVEKIT.parse().expect("static header"),
                    );
                    // Go's http.Transport advertises gzip on every request it sends.
                    headers.insert(ACCEPT_ENCODING, "gzip".parse().expect("static header"));
                    https.post(url, headers, body.clone()).await.map_err(|e| {
                        // A rejected chain is terminal: `DefaultRetryPolicy` stops the
                        // sequence on `*tls.CertificateVerificationError` rather than
                        // running the same verification four more times. An expired
                        // handshake is the opposite case — `tlsHandshakeTimeoutError`
                        // reports `Timeout() == true` (`transport.go:3207-3211`), so the
                        // policy falls through to "likely recoverable" and the next
                        // attempt dials again (`client.go:522-524`).
                        let terminal = matches!(
                            e,
                            rtc_tls::http::HttpsError::Request(_)
                                | rtc_tls::http::HttpsError::Tls(_)
                        );
                        (e.to_string(), terminal)
                    })
                } else {
                    client
                        .post(url)
                        .header(AUTHORIZATION, jwt)
                        .header(CONTENT_TYPE, CONTENT_TYPE_WEBHOOK)
                        .header(USER_AGENT, USER_AGENT_LIVEKIT)
                        // Go's http.Transport advertises gzip on every request it sends.
                        .header(ACCEPT_ENCODING, "gzip")
                        .body(body.clone())
                        .send()
                        .await
                        .map(|response| (response.status().as_u16(), response.headers().clone()))
                        .map_err(|e| {
                            let terminal = e.is_builder() || e.is_redirect();
                            // reqwest includes the raw request or redirect URL in Display.
                            (e.without_url().to_string(), terminal)
                        })
                }
            }
        };
        let wait = match result {
            Ok((status, headers)) => {
                if !should_retry_status(status) {
                    return DeliveryOutcome::Delivered(status);
                }
                if attempt == RETRY_MAX {
                    // DefaultRetryPolicy suppresses the status error. Go's
                    // redactedErrorHandler receives nil even after a prior dial failure.
                    return DeliveryOutcome::Failed(format!(
                        "giving up after {} attempt(s)",
                        attempt + 1
                    ));
                }
                backoff(attempt, Some(status), Some(&headers))
                // the response body is dropped unread
            }
            Err((error, terminal)) => {
                // retryablehttp calls redactedErrorHandler even when the
                // policy stops immediately (for example, an untrusted chain).
                if terminal || attempt == RETRY_MAX {
                    return DeliveryOutcome::Failed(format!(
                        "giving up after {} attempt(s): Post \"{}\": {error}",
                        attempt + 1,
                        redact_url(url)
                    ));
                }
                backoff(attempt, None, None)
            }
        };
        tokio::time::sleep(wait).await;
    }
    unreachable!("the final attempt always returns a delivery outcome")
}

#[cfg(test)]
mod tests {
    use super::*;
    use reqwest::header::HeaderValue;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicUsize, Ordering};

    #[test]
    fn retry_policy() {
        assert!(should_retry_status(429));
        assert!(should_retry_status(500));
        assert!(should_retry_status(503));
        assert!(!should_retry_status(501));
        assert!(!should_retry_status(404));
        assert!(!should_retry_status(200));
    }

    #[test]
    fn backoff_schedule() {
        let secs: Vec<u64> = (0..7).map(|n| backoff(n, None, None).as_secs()).collect();
        assert_eq!(secs, vec![1, 2, 4, 8, 16, 30, 30]);
        assert_eq!(backoff(200, None, None), BACKOFF_MAX);
    }

    #[test]
    fn retry_after_on_429_and_503_only() {
        let mut h = HeaderMap::new();
        h.insert(RETRY_AFTER, HeaderValue::from_static("7"));
        assert_eq!(backoff(0, Some(429), Some(&h)), Duration::from_secs(7));
        assert_eq!(backoff(0, Some(503), Some(&h)), Duration::from_secs(7));
        assert_eq!(backoff(0, Some(500), Some(&h)), Duration::from_secs(1));
        h.insert(
            RETRY_AFTER,
            HeaderValue::from_static("Wed, 21 Oct 2015 07:28:00 GMT"),
        );
        assert_eq!(backoff(2, Some(429), Some(&h)), Duration::ZERO);
        assert_eq!(backoff(2, Some(500), Some(&h)), Duration::from_secs(4));
        h.insert(RETRY_AFTER, HeaderValue::from_static("9223372036854775808"));
        assert_eq!(backoff(0, Some(503), Some(&h)), Duration::from_secs(1));
    }

    #[test]
    fn retry_after_caps_receiver_delays_and_exponential_backoff() {
        for value in [29, 30, 31, 300, 99_999] {
            let mut headers = HeaderMap::new();
            headers.insert(
                RETRY_AFTER,
                HeaderValue::from_str(&value.to_string()).unwrap(),
            );
            headers.append(RETRY_AFTER, HeaderValue::from_static("0"));
            let delay = Duration::from_secs(value).min(BACKOFF_MAX);
            assert_eq!(backoff(20, Some(429), Some(&headers)), delay);
            assert_eq!(backoff(20, Some(503), Some(&headers)), delay);
            assert_eq!(backoff(20, Some(500), Some(&headers)), BACKOFF_MAX);
        }

        let mut headers = HeaderMap::new();
        headers.insert(
            RETRY_AFTER,
            HeaderValue::from_static("Tue, 01 Jan 9999 00:00:00 GMT"),
        );
        assert_eq!(backoff(0, Some(503), Some(&headers)), BACKOFF_MAX);
    }

    #[tokio::test]
    async fn https_delivery_preserves_signed_headers_and_retries_503() {
        use rtc_tls::rustls::pki_types::{CertificateDer, pem::PemObject};
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let cert = include_bytes!("../../../rtc-tls/tests/fixtures/server.pem");
        let key = include_bytes!("../../../rtc-tls/tests/fixtures/server-key.pem");
        let root = include_bytes!("../../../rtc-tls/tests/fixtures/root.pem");
        let server_config = Arc::new(rtc_tls::server_config_from_pem(cert, key).unwrap());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "HTTPS://localhost:{}/hook",
            listener.local_addr().unwrap().port()
        );
        let body = Bytes::from_static(br#"{"event":"room_started"}"#);
        let keys = Arc::new(crate::auth::KeyStore::new(vec![(
            "key".into(),
            "secret".into(),
        )]));
        let jwt = crate::auth::TokenMinter::new(keys.clone())
            .webhook_token("key", &body, rtc_core::util::unix_s())
            .unwrap();
        let expected_body = body.clone();
        let expected_jwt = jwt.clone();
        let server = tokio::spawn(async move {
            for attempt in 0..2 {
                let (tcp, _) = listener.accept().await.unwrap();
                let mut tls = rtc_tls::tokio_rustls::TlsAcceptor::from(server_config.clone())
                    .accept(tcp)
                    .await
                    .unwrap();
                let mut request = Vec::new();
                loop {
                    let mut bytes = [0; 1024];
                    let count = tls.read(&mut bytes).await.unwrap();
                    assert!(count > 0);
                    request.extend_from_slice(&bytes[..count]);
                    assert!(request.len() < 65536);
                    if let Some(end) = request.windows(4).position(|part| part == b"\r\n\r\n")
                        && request.len() >= end + 4 + expected_body.len()
                    {
                        break;
                    }
                }
                let request = String::from_utf8(request).unwrap();
                assert!(request.starts_with("POST /hook HTTP/1.1"));
                assert!(request.contains(&format!("authorization: {expected_jwt}")));
                assert!(request.contains("content-type: application/webhook+json"));
                assert!(request.ends_with(std::str::from_utf8(&expected_body).unwrap()));
                let token = crate::auth::verify_token(
                    &keys,
                    &expected_jwt,
                    rtc_core::util::unix_s() as f64,
                )
                .unwrap();
                assert_eq!(
                    token.grants.sha256,
                    crate::auth::minter::body_sha256(&expected_body)
                );
                let status = if attempt == 0 {
                    "503 Service Unavailable"
                } else {
                    "200 OK"
                };
                let response = format!(
                    "HTTP/1.1 {status}\r\nRetry-After: 0\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                );
                tls.write_all(response.as_bytes()).await.unwrap();
                let _ = tls.shutdown().await;
            }
        });
        let mut roots = rtc_tls::rustls::RootCertStore::empty();
        roots
            .add(CertificateDer::from_pem_slice(root).unwrap())
            .unwrap();
        let https = rtc_tls::http::HttpsClient::with_config(
            rtc_tls::client_config_with_roots(roots).unwrap(),
            Duration::from_secs(2),
            Duration::from_secs(5),
        );
        let plain = reqwest::Client::new();
        assert_eq!(
            deliver_with_https(&plain, &https, &url, &jwt, body, DialGuard::OFF).await,
            DeliveryOutcome::Delivered(200)
        );
        server.await.unwrap();
    }

    /// One HTTP/2 stream as the customer endpoint saw it.
    #[derive(Clone, Debug)]
    struct Seen {
        version: hyper::Version,
        method: hyper::Method,
        uri: String,
        headers: Vec<(String, String)>,
        body: String,
    }

    /// A customer endpoint whose TLS listener only offers ALPN `h2`.
    ///
    /// go-cleanhttp sets `ForceAttemptHTTP2` (`cleanhttp.go:35`), so upstream
    /// dials it with ALPN `["h2","http/1.1"]` (`h2_bundle.go:7539-7543`) and hands
    /// the connection to the h2 round tripper once the handshake selects h2
    /// (`transport.go:1953-1965`).
    async fn h2_endpoint(
        statuses: Vec<u16>,
    ) -> (
        String,
        tokio::sync::mpsc::UnboundedReceiver<Seen>,
        tokio::task::JoinHandle<()>,
    ) {
        use http_body_util::BodyExt;
        use hyper::service::service_fn;
        use hyper_util::rt::{TokioExecutor, TokioIo};
        use rtc_tls::tokio_rustls::TlsAcceptor;

        let mut config = rtc_tls::server_config_from_pem(
            include_bytes!("../../../rtc-tls/tests/fixtures/server.pem"),
            include_bytes!("../../../rtc-tls/tests/fixtures/server-key.pem"),
        )
        .unwrap();
        config.alpn_protocols = vec![b"h2".to_vec()];
        let config = Arc::new(config);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "HTTPS://localhost:{}/hook",
            listener.local_addr().unwrap().port()
        );
        let statuses = Arc::new(statuses);
        let streams = Arc::new(AtomicUsize::new(0));
        let (sender, receiver) = tokio::sync::mpsc::unbounded_channel();
        let task = tokio::spawn(async move {
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    return;
                };
                let Ok(tls) = TlsAcceptor::from(config.clone()).accept(tcp).await else {
                    continue;
                };
                let sender = sender.clone();
                let statuses = statuses.clone();
                let streams = streams.clone();
                let connection = hyper::server::conn::http2::Builder::new(TokioExecutor::new())
                    .serve_connection(
                        TokioIo::new(tls),
                        service_fn(move |request| {
                            let sender = sender.clone();
                            let statuses = statuses.clone();
                            let streams = streams.clone();
                            async move {
                                let mut observed = Seen {
                                    version: request.version(),
                                    method: request.method().clone(),
                                    uri: request.uri().to_string(),
                                    headers: request
                                        .headers()
                                        .iter()
                                        .map(|(name, value)| {
                                            (
                                                name.as_str().to_string(),
                                                String::from_utf8_lossy(value.as_bytes())
                                                    .to_string(),
                                            )
                                        })
                                        .collect(),
                                    body: String::new(),
                                };
                                observed.body = BodyExt::collect(request.into_body())
                                    .await
                                    .map(|collected| {
                                        String::from_utf8_lossy(&collected.to_bytes()).to_string()
                                    })
                                    .unwrap_or_default();
                                let index = streams
                                    .fetch_add(1, Ordering::SeqCst)
                                    .min(statuses.len() - 1);
                                let status = statuses[index];
                                let _ = sender.send(observed);
                                let mut response =
                                    hyper::Response::new(http_body_util::Full::new(Bytes::new()));
                                *response.status_mut() =
                                    hyper::http::StatusCode::from_u16(status).unwrap();
                                if status == 503 {
                                    response
                                        .headers_mut()
                                        .insert(RETRY_AFTER, HeaderValue::from_static("0"));
                                }
                                Ok::<_, std::convert::Infallible>(response)
                            }
                        }),
                    );
                let _ = connection.await;
            }
        });
        (url, receiver, task)
    }

    /// An endpoint that only negotiates HTTP/2 is a normal LiveKit customer
    /// topology, and upstream delivers to it. Before this fix the signed body was
    /// framed as HTTP/1.1 against an h2 stream, so the event burned all five
    /// attempts on `invalid HTTP version parsed` and was logged as failed.
    #[tokio::test]
    async fn https_delivery_reaches_an_http2_only_endpoint_and_retries_there() {
        use rtc_tls::rustls::pki_types::{CertificateDer, pem::PemObject};

        let (url, mut receiver, endpoint) = h2_endpoint(vec![503, 200]).await;
        let keys = Arc::new(crate::auth::KeyStore::new(vec![(
            "key".into(),
            "secret".into(),
        )]));
        let body = Bytes::from_static(br#"{"event":"room_started"}"#);
        let jwt = crate::auth::TokenMinter::new(keys.clone())
            .webhook_token("key", &body, rtc_core::util::unix_s())
            .unwrap();
        let mut roots = rtc_tls::rustls::RootCertStore::empty();
        roots
            .add(
                CertificateDer::from_pem_slice(include_bytes!(
                    "../../../rtc-tls/tests/fixtures/root.pem"
                ))
                .unwrap(),
            )
            .unwrap();
        let https = rtc_tls::http::HttpsClient::with_config(
            rtc_tls::client_config_with_roots(roots).unwrap(),
            Duration::from_secs(2),
            Duration::from_secs(5),
        );
        assert_eq!(
            deliver_with_https(
                &reqwest::Client::new(),
                &https,
                &url,
                &jwt,
                body.clone(),
                DialGuard::OFF,
            )
            .await,
            DeliveryOutcome::Delivered(200)
        );
        let mut seen = vec![receiver.recv().await.unwrap()];
        seen.push(receiver.recv().await.unwrap());
        endpoint.abort();

        for (attempt, observed) in seen.iter().enumerate() {
            assert_eq!(
                observed.version,
                hyper::Version::HTTP_2,
                "attempt {attempt} was framed as HTTP/1.1: {observed:?}"
            );
            assert_eq!(observed.method, hyper::Method::POST);
            assert!(observed.uri.ends_with("/hook"), "{observed:?}");
            assert_eq!(observed.body, std::str::from_utf8(&body).unwrap());
            for (name, value) in [
                ("authorization", jwt.as_str()),
                ("content-type", CONTENT_TYPE_WEBHOOK),
                ("user-agent", USER_AGENT_LIVEKIT),
                ("accept-encoding", "gzip"),
            ] {
                assert_eq!(
                    observed
                        .headers
                        .iter()
                        .find(|(key, _)| key == name)
                        .map(|(_, value)| value.as_str()),
                    Some(value),
                    "attempt {attempt} lost {name}: {:?}",
                    observed.headers
                );
            }
        }
        let token =
            crate::auth::verify_token(&keys, &jwt, rtc_core::util::unix_s() as f64).unwrap();
        assert_eq!(
            token.grants.sha256,
            crate::auth::minter::body_sha256(&body),
            "the reused JWT must bind the bytes the h2 endpoint received"
        );
    }

    /// An endpoint that counts the TCP connections a delivery opens.
    ///
    /// `close_immediately` drops the socket before the handshake so the client
    /// sees a transport failure instead of a certificate verdict.
    async fn counted_endpoint(close_immediately: bool) -> (String, Arc<AtomicUsize>) {
        use rtc_tls::tokio_rustls::TlsAcceptor;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "https://localhost:{}/hook",
            listener.local_addr().unwrap().port()
        );
        let connects = Arc::new(AtomicUsize::new(0));
        let counted = connects.clone();
        tokio::spawn(async move {
            let config = Arc::new(
                rtc_tls::server_config_from_pem(
                    include_bytes!("../../../rtc-tls/tests/fixtures/server.pem"),
                    include_bytes!("../../../rtc-tls/tests/fixtures/server-key.pem"),
                )
                .unwrap(),
            );
            loop {
                let Ok((tcp, _)) = listener.accept().await else {
                    return;
                };
                counted.fetch_add(1, Ordering::SeqCst);
                if close_immediately {
                    drop(tcp);
                    continue;
                }
                let _ = TlsAcceptor::from(config.clone()).accept(tcp).await;
            }
        });
        (url, connects)
    }

    fn untrusted_https() -> rtc_tls::http::HttpsClient {
        rtc_tls::http::HttpsClient::with_config(
            rtc_tls::client_config_with_roots(rtc_tls::rustls::RootCertStore::empty()).unwrap(),
            Duration::from_secs(2),
            Duration::from_secs(5),
        )
    }

    /// A certificate the verifier rejected can never become acceptable, so
    /// go-retryablehttp ends the sequence on the first attempt
    /// (`client.go:513-519`, `cert_error_go120.go:11-14`): no backoff sleep and
    /// one connection to the customer's endpoint per event.
    #[tokio::test]
    async fn rejected_certificate_ends_the_attempt_sequence() {
        let (url, connects) = counted_endpoint(false).await;
        let plain = reqwest::Client::new();
        let https = untrusted_https();
        let outcome = tokio::time::timeout(
            Duration::from_millis(900),
            deliver_with_https(
                &plain,
                &https,
                &format!("{url}?token=private-value"),
                "eyJhbGciOiJIUzI1NiJ9.e30.signature",
                Bytes::from_static(br#"{"event":"room_finished"}"#),
                DialGuard::OFF,
            ),
        )
        .await
        .expect("a rejected certificate must not sit through the 1 s backoff");
        let DeliveryOutcome::Failed(reason) = outcome else {
            panic!("an untrusted chain never delivers: {outcome:?}")
        };
        assert!(
            reason.starts_with("giving up after 1 attempt(s): Post "),
            "{reason}"
        );
        assert!(reason.contains("token={...}"), "{reason}");
        assert!(!reason.contains("private-value"));
        assert!(reason.contains("certificate"), "reason was {reason}");
        assert_eq!(
            connects.load(Ordering::SeqCst),
            1,
            "retrying a verification failure only re-runs the same rejection"
        );
    }

    /// The other half of `baseRetryPolicy`: a connection that dies during the
    /// handshake is "likely recoverable" and keeps the retry budget
    /// (`client.go:522-523`).
    #[tokio::test]
    async fn a_connection_closed_mid_handshake_is_retried() {
        let (url, connects) = counted_endpoint(true).await;
        let delivery = tokio::spawn(async move {
            let plain = reqwest::Client::new();
            deliver_with_https(
                &plain,
                &untrusted_https(),
                &url,
                "eyJhbGciOiJIUzI1NiJ9.e30.signature",
                Bytes::from_static(br#"{"event":"room_finished"}"#),
                DialGuard::OFF,
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        assert!(
            connects.load(Ordering::SeqCst) >= 2,
            "the first attempt must not be the last one"
        );
        delivery.abort();
    }

    /// A listener that takes the connection and never answers the ClientHello, which is
    /// what a saturated customer endpoint looks like from the notifier's side.
    async fn stalled_tls_endpoint() -> (String, Arc<AtomicUsize>) {
        use tokio::io::AsyncReadExt;
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "https://localhost:{}/hook",
            listener.local_addr().unwrap().port()
        );
        let connects = Arc::new(AtomicUsize::new(0));
        let counted = connects.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut tcp, _)) = listener.accept().await else {
                    return;
                };
                counted.fetch_add(1, Ordering::SeqCst);
                let mut buffer = [0; 256];
                loop {
                    match tcp.read(&mut buffer).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                }
            }
        });
        (url, connects)
    }

    /// A handshake expiry is the retryable half of that split, and the 10 s
    /// `TLSHandshakeTimeout` is what keeps it a per-attempt cost: with only the 30 s
    /// request total the first attempt would still be stalling when this leg looks, so it
    /// would see one connection instead of the retry the baseline performs.
    #[tokio::test]
    async fn a_stalled_handshake_is_a_bounded_retryable_attempt() {
        use rtc_tls::rustls::pki_types::{CertificateDer, pem::PemObject};

        let (url, connects) = stalled_tls_endpoint().await;
        let mut roots = rtc_tls::rustls::RootCertStore::empty();
        roots
            .add(
                CertificateDer::from_pem_slice(include_bytes!(
                    "../../../rtc-tls/tests/fixtures/root.pem"
                ))
                .unwrap(),
            )
            .unwrap();
        let https = rtc_tls::http::HttpsClient::with_limits(
            Some(rtc_tls::client_config_with_roots(roots).unwrap()),
            Duration::from_secs(2),
            Duration::from_secs(5),
            rtc_tls::http::TransportLimits {
                handshake_timeout: Duration::from_millis(200),
                ..Default::default()
            },
        );
        let delivery = tokio::spawn(async move {
            let plain = reqwest::Client::new();
            deliver_with_https(
                &plain,
                &https,
                &url,
                "eyJhbGciOiJIUzI1NiJ9.e30.signature",
                Bytes::from_static(br#"{"event":"room_finished"}"#),
                DialGuard::OFF,
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let seen = connects.load(Ordering::SeqCst);
        eprintln!("webhook handshake witness {{\"connects\":{seen}}}");
        assert!(
            seen >= 2,
            "a handshake expiry is recoverable, so it must be retried: {seen} connections"
        );
        delivery.abort();
    }

    /// An endpoint that is slow rather than broken must be waited out, and it must be handed the event
    /// once — as long as its patience fits inside the attempt total. The notifier carries the baseline's
    /// 10 s (`webhook/resource_url_notifier.go:46`, assigned unconditionally at `:154`; the
    /// `ClientTimeout` override at `:155-156` is set by no caller in the server), and 1.2 s stays inside
    /// it, which is the S6 `w11-hang9` control: one arrival on both engines. The clients come from
    /// `WebhookNotifier::attempt_clients`, the constructor the notifier itself uses, so this grades the
    /// wiring rather than a locally built client that happens to be patient.
    #[tokio::test]
    async fn a_patient_endpoint_is_waited_out_and_takes_the_event_once() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://127.0.0.1:{}/egress",
            listener.local_addr().unwrap().port()
        );
        let took = Arc::new(AtomicUsize::new(0));
        let served = took.clone();
        tokio::spawn(async move {
            loop {
                let Ok((mut tcp, _)) = listener.accept().await else {
                    return;
                };
                served.fetch_add(1, Ordering::SeqCst);
                let mut request = Vec::new();
                let mut bytes = [0; 1024];
                while !request.windows(4).any(|w| w == b"\r\n\r\n") {
                    match tcp.read(&mut bytes).await {
                        Ok(0) | Err(_) => break,
                        Ok(n) => request.extend_from_slice(&bytes[..n]),
                    }
                }
                tokio::time::sleep(Duration::from_millis(1_200)).await;
                let _ = tcp
                    .write_all(b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n{}")
                    .await;
            }
        });
        let (plain, https) =
            crate::webhook::WebhookNotifier::attempt_clients(DialGuard::OFF).unwrap();
        let outcome = deliver_with_https(
            &plain,
            &https,
            &url,
            "eyJhbGciOiJIUzI1NiJ9.e30.signature",
            Bytes::from_static(br#"{"event":"egress_ended"}"#),
            DialGuard::OFF,
        )
        .await;
        let requests = took.load(Ordering::SeqCst);
        eprintln!(
            "webhook patience witness {{\"outcome\":\"{outcome:?}\",\"requests\":{requests}}}"
        );
        assert_eq!(outcome, DeliveryOutcome::Delivered(200));
        assert_eq!(
            requests, 1,
            "one event reached the endpoint {requests} times"
        );
    }

    /// The bound itself is the parity claim, so it is asserted where the attempts read it: 10 s, the
    /// baseline's `defaultClientTimeout` (`webhook/resource_url_notifier.go:46`), assigned unconditionally
    /// at `:154` because no caller sets `params.ClientTimeout` (`:155-156`). `None` is the shape the
    /// older pin had, and the S6 `w5-hang` cell grades the difference as five arrivals versus one.
    #[test]
    fn the_attempt_total_is_the_pinned_default_client_timeout() {
        assert_eq!(
            crate::webhook::REQUEST_TOTAL,
            Some(Duration::from_secs(10)),
            "protocol@74479d5d bounds every webhook attempt at defaultClientTimeout"
        );
    }

    /// The other half of the bound: an attempt the total cuts is a *timeout*, and a timeout is the
    /// retryable class, so a receiver that accepts the connection and never answers is asked again
    /// instead of being waited out. The terminal half - a chain the verifier rejects - is graded by the
    /// rejection leg above, which stays one connection. The total is shortened to 250 ms so the leg stays
    /// fast; what is graded is the class of the error, not its length.
    #[tokio::test]
    async fn an_endpoint_that_never_answers_is_cut_and_asked_again() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://127.0.0.1:{}/hook",
            listener.local_addr().unwrap().port()
        );
        let took = Arc::new(AtomicUsize::new(0));
        let served = took.clone();
        tokio::spawn(async move {
            use tokio::io::AsyncReadExt;
            let mut buffer = [0; 1024];
            loop {
                let Ok((mut tcp, _)) = listener.accept().await else {
                    return;
                };
                served.fetch_add(1, Ordering::SeqCst);
                loop {
                    match tcp.read(&mut buffer).await {
                        Ok(0) | Err(_) => break,
                        Ok(_) => {}
                    }
                }
            }
        });
        let delivery = tokio::spawn(async move {
            let plain = reqwest::Client::builder()
                .connect_timeout(crate::webhook::CONNECT_TIMEOUT)
                .timeout(Duration::from_millis(250))
                .build()
                .unwrap();
            let https = rtc_tls::http::HttpsClient::with_optional_request_total(
                crate::webhook::CONNECT_TIMEOUT,
                Some(Duration::from_millis(250)),
            )
            .unwrap();
            deliver_with_https(
                &plain,
                &https,
                &url,
                "eyJhbGciOiJIUzI1NiJ9.e30.signature",
                Bytes::from_static(br#"{"event":"room_started"}"#),
                DialGuard::OFF,
            )
            .await
        });
        tokio::time::sleep(Duration::from_millis(1_500)).await;
        let requests = took.load(Ordering::SeqCst);
        eprintln!("webhook cut witness {{\"requests\":{requests}}}");
        delivery.abort();
        assert!(
            requests >= 2,
            "an attempt the total cuts must be retryable, so one event is asked for again: {requests}"
        );
    }

    /// A loopback HTTP sink: it answers every request with `status`, counts the sockets it
    /// accepted and records the bytes of each request, which is what a delivery leg has to leave
    /// untouched when the guard refuses the destination.
    async fn plain_sink(
        status: u16,
    ) -> (String, Arc<AtomicUsize>, Arc<std::sync::Mutex<Vec<String>>>) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!(
            "http://127.0.0.1:{}/hook",
            listener.local_addr().unwrap().port()
        );
        let hits = Arc::new(AtomicUsize::new(0));
        let seen = Arc::new(std::sync::Mutex::new(Vec::new()));
        let (counted, recorded) = (hits.clone(), seen.clone());
        tokio::spawn(async move {
            loop {
                let Ok((mut tcp, _)) = listener.accept().await else {
                    return;
                };
                counted.fetch_add(1, Ordering::SeqCst);
                let mut request = Vec::new();
                let mut buffer = [0; 1024];
                while !request.windows(4).any(|part| part == b"\r\n\r\n") {
                    match tcp.read(&mut buffer).await {
                        Ok(0) | Err(_) => break,
                        Ok(count) => request.extend_from_slice(&buffer[..count]),
                    }
                }
                recorded
                    .lock()
                    .unwrap()
                    .push(String::from_utf8_lossy(&request).to_string());
                let location = if status == 307 {
                    "Location: /bad%2\r\n"
                } else {
                    ""
                };
                let response = format!(
                    "HTTP/1.1 {status} Status\r\n{location}Content-Length: 0\r\nConnection: close\r\n\r\n"
                );
                let _ = tcp.write_all(response.as_bytes()).await;
                let _ = tcp.shutdown().await;
            }
        });
        (url, hits, seen)
    }

    #[tokio::test]
    async fn receiver_url_errors_precede_dial_and_redirect_errors_retry_the_original() {
        let guard =
            DialGuard::configured(true, &["127.0.0.0/8".into()], &["127.0.0.1/32".into()]).unwrap();
        let (plain, https) =
            crate::webhook::WebhookNotifier::attempt_clients(guard.clone()).unwrap();
        let (url, hits, _) = plain_sink(200).await;
        for suffix in ["/bad%2", "/bad#%zz", "/a\tb"] {
            let outcome = deliver_with_https(
                &plain,
                &https,
                &format!("{url}{suffix}"),
                "signed",
                Bytes::from_static(b"{}"),
                guard.clone(),
            )
            .await;
            assert_eq!(hits.load(Ordering::SeqCst), 0, "{suffix}: {outcome:?}");
            assert!(matches!(outcome, DeliveryOutcome::Failed(_)));
        }
        let (url, hits, seen) = plain_sink(307).await;
        let outcome = deliver_with_https(
            &plain,
            &https,
            &format!("{url}%25?x=%zz"),
            "signed",
            Bytes::from_static(b"{}"),
            guard,
        )
        .await;
        assert!(matches!(outcome, DeliveryOutcome::Failed(ref msg) if msg.contains("5 attempt(s)")));
        assert_eq!(hits.load(Ordering::SeqCst), 5);
        assert!(seen.lock().unwrap().iter().all(|r| r.starts_with("POST /hook%25?x=%zz ")));
    }

    /// With `webhook.block_private_addresses` set, a loopback destination is refused at the
    /// connection layer: the sink never sees a socket, and the recorded outcome is the give-up the
    /// guarded oracle reports, carrying the sentinel refusal and the address it named
    /// (`webhook/dial_guard.go:109` inside `redactedErrorHandler`,
    /// `webhook/resource_url_notifier.go:191-202`). A blocked dial is a retryable transport failure,
    /// so the attempt budget is spent exactly as the baseline spends it.
    #[tokio::test]
    async fn a_blocked_destination_is_refused_before_the_receiver_is_dialled() {
        tokio::time::pause();
        let (url, hits, seen) = plain_sink(200).await;
        let (plain, https) =
            crate::webhook::WebhookNotifier::attempt_clients(DialGuard::new(true)).unwrap();
        let outcome = deliver_with_https(
            &plain,
            &https,
            &url,
            "eyJhbGciOiJIUzI1NiJ9.e30.signature",
            Bytes::from_static(br#"{"event":"room_finished"}"#),
            DialGuard::new(true),
        )
        .await;
        let DeliveryOutcome::Failed(reason) = outcome else {
            panic!("a loopback destination cannot be delivered with the guard on: {outcome:?}")
        };
        assert!(
            reason.contains("blocked destination address: 127.0.0.1"),
            "reason was {reason}"
        );
        assert!(
            reason.contains("giving up after 5 attempt(s)"),
            "reason was {reason}"
        );
        assert_eq!(
            hits.load(Ordering::SeqCst),
            0,
            "a refused dial opens no socket"
        );
        assert!(seen.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cidr_exception_delivers_to_the_permitted_receiver() {
        let (url, hits, _) = plain_sink(200).await;
        let guard =
            DialGuard::configured(true, &["127.0.0.0/8".into()], &["127.0.0.1/32".into()]).unwrap();
        let (plain, https) =
            crate::webhook::WebhookNotifier::attempt_clients(guard.clone()).unwrap();
        let outcome = deliver_with_https(
            &plain,
            &https,
            &url,
            "signed",
            Bytes::from_static(b"{}"),
            guard,
        )
        .await;
        assert_eq!(outcome, DeliveryOutcome::Delivered(200));
        assert_eq!(hits.load(Ordering::SeqCst), 1);
    }

    /// The control half, which is also the default: the same sink on the same code path is reached
    /// once, signed, when the leaf is unset. Enabling the guard is the only thing that changed the
    /// outcome above.
    #[tokio::test]
    async fn an_unblocked_destination_still_receives_the_signed_event() {
        let (url, hits, seen) = plain_sink(200).await;
        let (plain, https) =
            crate::webhook::WebhookNotifier::attempt_clients(DialGuard::OFF).unwrap();
        assert_eq!(
            deliver_with_https(
                &plain,
                &https,
                &url,
                "eyJhbGciOiJIUzI1NiJ9.e30.signature",
                Bytes::from_static(br#"{"event":"room_finished"}"#),
                DialGuard::OFF,
            )
            .await,
            DeliveryOutcome::Delivered(200)
        );
        assert_eq!(hits.load(Ordering::SeqCst), 1);
        let requests = seen.lock().unwrap().join("\n");
        assert!(requests.contains("POST /hook HTTP/1.1"), "got {requests}");
        assert!(
            requests.contains("authorization: eyJ"),
            "the event was not signed: {requests}"
        );
        assert!(requests.contains("accept-encoding: gzip"), "got {requests}");
    }

    /// Upstream masks the destination before it reaches a log line or a recorded send error, because
    /// a webhook URL can carry the receiver's own credentials
    /// (`webhook/notifier.go:249`, `resource_url_notifier.go:204-223`).
    #[test]
    fn a_failure_text_does_not_repeat_the_receivers_credentials() {
        assert_eq!(
            // `RedactUrlQueryValues` cuts at the first `?` and rebuilds from there, so a fragment
            // that trails the last value goes with it (`utils/redact.go:48-59`).
            redact_url("https://user:pass@hooks.example.com/path?token=secret&team=42#frag"),
            "https://{...}@hooks.example.com/path?token={...}&team={...}"
        );
        // the last `@` of the authority starts the credentials, and only within it
        assert_eq!(
            redact_url("https://name@host/hook"),
            "https://{...}@host/hook"
        );
        assert_eq!(redact_url("https://host/at@path"), "https://host/at@path");
        // an empty value, a bare key and an empty query are left as written
        assert_eq!(
            redact_url("https://host/h?a=&b&c=1"),
            "https://host/h?a=&b&c={...}"
        );
        assert_eq!(redact_url("https://host/h?"), "https://host/h?");
        assert_eq!(redact_url("not a url at all"), "not a url at all");
        assert_eq!(redact_url("localhost:8080/hook"), "localhost:8080/hook");
        // masking is stable, so a reason that already carries a URL cannot lose its host
        assert_eq!(
            redact_url("https://u:p@host/h?&x=a=b&&x=&x=1&=v&"),
            "https://{...}@host/h?&x={...}&&x=&x={...}&={...}&"
        );
        assert_eq!(redact_url("bad?key=https://a:b@host"), "bad?key={...}");
        let once = redact_url("https://u:p@host/h?a=b");
        assert_eq!(redact_url(&once), once);
    }

    /// The masked URL is what the give-up line repeats, so the failure a node logs and the
    /// `WebhookInfo.SendError` an operator reads cannot carry the secret.
    #[tokio::test]
    async fn fallback_error_does_not_repeat_raw_query_credentials() {
        tokio::time::pause();
        let client = reqwest::Client::builder().no_proxy().build().unwrap();
        let outcome = deliver(
            &client,
            "http://127.0.0.1:1/hook?token=private-value",
            "test",
            Bytes::new(),
        )
        .await;
        let DeliveryOutcome::Failed(reason) = outcome else {
            panic!("expected a failed local connection")
        };
        assert!(reason.contains("token={...}"), "{reason}");
        assert!(!reason.contains("private-value"), "{reason}");
    }

    #[tokio::test]
    async fn a_give_up_reports_the_destination_only_masked() {
        tokio::time::pause();
        let (plain, https) =
            crate::webhook::WebhookNotifier::attempt_clients(DialGuard::OFF).unwrap();
        // Nothing listens on the reserved port, so every attempt fails at the dial.
        let outcome = deliver_with_https(
            &plain,
            &https,
            "http://user:secret@127.0.0.1:1/hook?token=abcd",
            "eyJhbGciOiJIUzI1NiJ9.e30.signature",
            Bytes::from_static(br#"{"event":"room_finished"}"#),
            DialGuard::OFF,
        )
        .await;
        let DeliveryOutcome::Failed(reason) = outcome else {
            panic!("nothing answers port 1: {outcome:?}")
        };
        assert!(reason.contains("giving up after 5 attempt(s)"), "{reason}");
        assert!(
            !reason.contains("user:secret") && !reason.contains("token=abcd"),
            "the destination leaked: {reason}"
        );
        assert!(reason.contains("{...}"), "{reason}");
    }
}
