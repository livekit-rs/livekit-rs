//! The vendored `livekit-server-go-request-limits` feature at the transport, over a real loopback socket.
//!
//! Go's `net/http` accepts a request head up to `Server.initialReadLimitSize()`
//! (`DefaultMaxHeaderBytes` (1 << 20) + 4096 bufio slop, `net/http/server.go:935,957`) and up to
//! `DefaultMaxHeaderValueCount` = 500 values (`server.go:940`). hyper's own defaults are far lower
//! (~417 KiB buffer, 100 header lines), which used to hide every handler-side gate above that band --
//! including LiveKit's own 1 MiB agent-head check -- behind a transport 431. The vendored axum passes
//! hyper the Go numbers, and the vendored hyper stops a read from filling the doubling buffer past
//! `max_buf_size` so that number is an exact bound rather than a soft one.
//!
//! Only `axum::serve` exhibits this: the crate-internal tests build `Request`s directly and never let the
//! transport decide, so this guard drives bytes on a socket.
use std::io::{Read as _, Write as _};
use std::net::{TcpListener, TcpStream};
use std::time::Duration;

const GO_HEAD_LIMIT: usize = (1 << 20) + 4096;

/// `net/http`'s raw pre-handler writes (`server.go:2088`) share this header block, which carries neither
/// `Date` nor `Content-Length`: the body ends the stream.
const GO_ERROR_HEADERS: &str = "\r\nContent-Type: text/plain; charset=utf-8\r\nConnection: close\r\n\r\n";

/// One of Go's raw refusals, byte for byte.
fn go_refusal(status_line: &str, body: &str) -> String {
    format!("HTTP/1.1 {status_line}{GO_ERROR_HEADERS}{body}")
}

/// The status line, whether the handler ran, the whole reply, and whether the reply ended at a FIN.
fn exchange(port: u16, request: &[u8]) -> (Option<u16>, bool, String, bool) {
    let mut socket = TcpStream::connect(("127.0.0.1", port)).unwrap();
    socket
        .set_read_timeout(Some(Duration::from_secs(10)))
        .unwrap();
    // A refused head is closed mid-write, so a partial `write` is the expected outcome, not a failure.
    let _ = socket.write_all(request);
    let _ = socket.flush();
    let mut raw = Vec::new();
    let mut chunk = [0u8; 8192];
    let mut eof = false;
    loop {
        match socket.read(&mut chunk) {
            Ok(0) => {
                eof = true;
                break;
            }
            Ok(n) => {
                raw.extend_from_slice(&chunk[..n]);
                if raw.len() > (1 << 16) {
                    break;
                }
            }
            // A reset is what the parity feature is meant to prevent; report it as `eof == false`.
            Err(_) => break,
        }
    }
    let text = String::from_utf8_lossy(&raw).to_string();
    let status = text
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok());
    (status, text.contains("hit"), text, eof)
}

/// A head of exactly `total` wire bytes: request line, three fixed fields, one giant value.
fn giant_head(total: usize) -> Vec<u8> {
    let fixed = "GET /h HTTP/1.1\r\nHost: 127.0.0.1\r\nAccept: */*\r\nConnection: close\r\n";
    let name = "X-Giant: ";
    // `fixed` + the giant field (name, value, its CRLF) + the head-terminating CRLF.
    let value = total - fixed.len() - name.len() - 4;
    assert!(value > 0, "{total} is below the fixed headers");
    let head = format!("{fixed}{name}{}\r\n\r\n", "g".repeat(value));
    assert_eq!(head.len(), total);
    head.into_bytes()
}

/// A head with exactly `lines` header fields of one byte each. The first is `Host`, which Go's HTTP/1.1
/// validation requires: without it the refusal is the missing-Host 400, not the count.
fn line_head(lines: usize) -> Vec<u8> {
    let mut head = String::from("GET /h HTTP/1.1\r\nHost: 127.0.0.1\r\n");
    for i in 0..lines.saturating_sub(1) {
        head.push_str(&format!("X-{i}: v\r\n"));
    }
    head.push_str("\r\n");
    head.into_bytes()
}

/// A request line whose target is exactly `uri_len` bytes.
fn long_uri(uri_len: usize) -> Vec<u8> {
    let path = format!("/{}", "z".repeat(uri_len.saturating_sub(1)));
    format!("GET {path} HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n").into_bytes()
}

fn serve() -> u16 {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = listener.local_addr().unwrap().port();
    let std_listener = listener;
    std_listener.set_nonblocking(true).unwrap();
    std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async move {
            let listener = tokio::net::TcpListener::from_std(std_listener).unwrap();
            let app = axum::Router::new().route("/h", axum::routing::get(|| async { "hit" }));
            let _ = axum::serve(listener, app).await;
        });
    });
    // Wait until the listener is actually accepting.
    for _ in 0..100 {
        if TcpStream::connect(("127.0.0.1", port)).is_ok() {
            return port;
        }
        std::thread::sleep(Duration::from_millis(20));
    }
    panic!("test server never accepted");
}

#[test]
fn go_request_head_limits_are_enforced_at_the_transport() {
    let port = serve();
    // A small head is the control for the socket plumbing itself.
    let (status, hit, _, _) = exchange(
        port,
        b"GET /h HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
    );
    assert_eq!((status, hit), (Some(200), true));

    // 600 000 bytes is past hyper's un-clipped acceptance edge (524 288) and inside Go's limit.
    for total in [600_000usize, 1_000_000, GO_HEAD_LIMIT] {
        let (status, hit, _, _) = exchange(port, &giant_head(total));
        assert_eq!(
            (status, hit),
            (Some(200), true),
            "a {total}-byte head is within Go's read limit, so the handler must see it"
        );
    }

    // One byte past Go's limit is the transport's answer, not the handler's.
    let (status, hit, _, _) = exchange(port, &giant_head(GO_HEAD_LIMIT + 1));
    assert_eq!(status, Some(431));
    assert!(!hit, "the handler must not run for an over-limit head");

    // `DefaultMaxHeaderValueCount`: 500 values reach the handler, 501 do not. The byte totals here are far
    // below the head limit, so only the value count can be refusing them.
    for lines in [3usize, 100, 101, 500] {
        let (status, hit, _, _) = exchange(port, &line_head(lines));
        assert_eq!(
            (status, hit),
            (Some(200), true),
            "{lines} header fields are within Go's 500-value allowance"
        );
    }
    let (status, hit, _, _) = exchange(port, &line_head(501));
    assert_eq!(status, Some(431));
    assert!(
        !hit,
        "501 header fields exceed Go's DefaultMaxHeaderValueCount"
    );

    // The request target has a *stricter* ceiling than Go's, and it is not tunable at this layer:
    // `http::uri` stores its authority/path offsets as `u16` (`MAX_LEN = u16::MAX - 1` in
    // `http-1.6.0/src/uri/mod.rs:145`, checked in `src/uri/path.rs:478`), which is why hyper's
    // `MAX_URI_LEN` is the same number. Go answers at the application layer up to its head limit.
    // These legs pin the Rust band so a future dependency bump cannot silently widen or narrow it.
    let (status, hit, _, _) = exchange(port, &long_uri(65_534));
    assert_eq!(
        (status, hit),
        (Some(404), false),
        "a 65 534-byte target is exactly at hyper's MAX_URI_LEN, so the router must be the one answering"
    );
    // Past the ceiling the transport refuses it, and Go has no 414 arm at all, so the reply carries Go's
    // default 400 bytes instead of hyper's own status line.
    let (status, hit, text, _) = exchange(port, &long_uri(65_535));
    assert_eq!((status, hit), (Some(400), false));
    assert_eq!(
        text,
        go_refusal("400 Bad Request", "400 Bad Request"),
        "one byte past the target ceiling is refused by the transport with Go's default bytes"
    );
}

/// The vendored `livekit-server-go-refusal-writes` feature: Go writes a refused head straight to the
/// socket from `conn.serve`'s error branch (`net/http/server.go:2091`), so the reply has no `Date`, no
/// `Content-Length`, a body that repeats the status text, and a FIN rather than a reset after it. The
/// 431 arm additionally goes through `closeWriteAndWait`, which holds the socket open for
/// `rstAvoidanceDelay` (`server.go:1830`) after its half-close.
#[test]
fn go_transport_refusals_are_raw_writes_not_encoded_responses() {
    let port = serve();

    let (status, hit, text, eof) = exchange(port, &giant_head(GO_HEAD_LIMIT + 1));
    assert_eq!((status, hit), (Some(431), false));
    assert_eq!(
        text,
        go_refusal("431 Request Header Fields Too Large", "431 Request Header Fields Too Large")
    );
    assert!(eof, "Go's 431 arm is a half-close plus the rst-avoidance wait");

    // `DefaultMaxHeaderValueCount` reaches the same writer, so the bytes are identical.
    let (status, _, text, eof) = exchange(port, &line_head(501));
    assert_eq!(status, Some(431));
    assert_eq!(
        text,
        go_refusal("431 Request Header Fields Too Large", "431 Request Header Fields Too Large")
    );
    assert!(eof);

    // `isUnsupportedTEError`: 501 with fixed text, and unlike the 431 arm no half-close wait -- the FIN
    // still has to reach the client ahead of the close, or the reply is lost to a reset.
    let (status, hit, text, eof) = exchange(
        port,
        b"GET /h HTTP/1.1\r\nHost: 127.0.0.1\r\nTransfer-Encoding: chunked, magic\r\nConnection: close\r\n\r\n",
    );
    assert_eq!((status, hit), (Some(501), false));
    assert_eq!(text, go_refusal("501 Not Implemented", "Unsupported transfer encoding"));
    assert!(eof);

    // `http1ServerSupportsRequest` (`server.go:1125`) only serves major version 1, so 9.9 is a
    // `statusError` 505 whose reason appears on the status line *and* in the body.
    let (status, hit, text, eof) = exchange(
        port,
        b"GET /h HTTP/9.9\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n",
    );
    assert_eq!((status, hit), (Some(505), false));
    assert_eq!(
        text,
        go_refusal(
            "505 HTTP Version Not Supported: unsupported protocol version",
            "505 HTTP Version Not Supported: unsupported protocol version"
        )
    );
    assert!(eof, "a request-line failure must not lose the reply to a reset");

    // The two Host faults are `statusError` 400s with Go's own reason text; an unnamed field is the
    // plain-400 default. All three are decided ahead of the router.
    for (request, line) in [
        (
            &b"GET /h HTTP/1.1\r\nAccept: */*\r\nConnection: close\r\n\r\n"[..],
            "400 Bad Request: missing required Host header",
        ),
        (
            &b"GET /h HTTP/1.1\r\nHost: a b\r\nConnection: close\r\n\r\n"[..],
            "400 Bad Request: malformed Host header",
        ),
    ] {
        let (status, hit, text, eof) = exchange(port, request);
        assert_eq!(status, Some(400), "{line}");
        assert!(!hit, "{line} is decided before routing");
        assert_eq!(text, go_refusal(line, line), "{line}");
        assert!(eof, "{line}");
    }

    // A space inside a field name is Go's `invalid header name` statusError, which the plain-400 bytes
    // would otherwise be confused with: `Error::Header` cannot tell the two apart, so the head is
    // re-scanned for a field name `httpguts` would reject.
    let (status, hit, text, eof) = exchange(
        port,
        b"GET /h HTTP/1.1\r\nHost: 127.0.0.1\r\nBad Header: v\r\nConnection: close\r\n\r\n",
    );
    assert_eq!((status, hit), (Some(400), false));
    assert_eq!(
        text,
        go_refusal("400 Bad Request: invalid header name", "400 Bad Request: invalid header name")
    );
    assert!(eof);

    // A control character in a field *value* is refused by `textproto` before Go reaches its own
    // validation loop, so that one really is the default arm.
    let (status, hit, text, _) = exchange(
        port,
        b"GET /h HTTP/1.1\r\nHost: 127.0.0.1\r\nX-Esc: a\x7fb\r\nConnection: close\r\n\r\n",
    );
    assert_eq!((status, hit), (Some(400), false));
    assert_eq!(text, go_refusal("400 Bad Request", "400 Bad Request"));
}
