// Rust adaptation of Go response content sniffing.
// Copyright 2011 The Go Authors. All rights reserved.
// Copyright 2009 The Go Authors.
//
// Redistribution and use in source and binary forms, with or without
// modification, are permitted provided that the following conditions are
// met:
//
//    * Redistributions of source code must retain the above copyright
// notice, this list of conditions and the following disclaimer.
//    * Redistributions in binary form must reproduce the above
// copyright notice, this list of conditions and the following disclaimer
// in the documentation and/or other materials provided with the
// distribution.
//    * Neither the name of Google LLC nor the names of its
// contributors may be used to endorse or promote products derived from
// this software without specific prior written permission.
//
// THIS SOFTWARE IS PROVIDED BY THE COPYRIGHT HOLDERS AND CONTRIBUTORS
// "AS IS" AND ANY EXPRESS OR IMPLIED WARRANTIES, INCLUDING, BUT NOT
// LIMITED TO, THE IMPLIED WARRANTIES OF MERCHANTABILITY AND FITNESS FOR
// A PARTICULAR PURPOSE ARE DISCLAIMED. IN NO EVENT SHALL THE COPYRIGHT
// OWNER OR CONTRIBUTORS BE LIABLE FOR ANY DIRECT, INDIRECT, INCIDENTAL,
// SPECIAL, EXEMPLARY, OR CONSEQUENTIAL DAMAGES (INCLUDING, BUT NOT
// LIMITED TO, PROCUREMENT OF SUBSTITUTE GOODS OR SERVICES; LOSS OF USE,
// DATA, OR PROFITS; OR BUSINESS INTERRUPTION) HOWEVER CAUSED AND ON ANY
// THEORY OF LIABILITY, WHETHER IN CONTRACT, STRICT LIABILITY, OR TORT
// (INCLUDING NEGLIGENCE OR OTHERWISE) ARISING IN ANY WAY OUT OF THE USE
// OF THIS SOFTWARE, EVEN IF ADVISED OF THE POSSIBILITY OF SUCH DAMAGE.

//
// `net/http` fills in a `Content-Type` when a handler leaves it unset, using the mimesniff table in
// `GOROOT/src/net/http/internal/sniff.go` (Go 1.27.4) reached through `http.DetectContentType`. The agent
// HTTP front copies a worker's headers and removes `Transfer-Encoding` as a hop-by-hop header
// (`pkg/agent/endpoint/attempt.go:338-341`), so a worker that answers without `Content-Type` still gets one
// on the wire from Go. Every byte-level rule here mirrors that table, including the ordering, because the
// first matching signature wins.

/// `internal.SniffLen`: the decision never looks past this many bytes.
pub(crate) const SNIFF_LEN: usize = 512;

const TEXT: &str = "text/plain; charset=utf-8";
const OCTET: &str = "application/octet-stream";

fn is_ws(b: u8) -> bool {
    matches!(b, b'\t' | b'\n' | 0x0c | b'\r' | b' ')
}

fn is_tt(b: u8) -> bool {
    matches!(b, b' ' | b'>')
}

fn exact(data: &[u8], sig: &[u8], ct: &'static str) -> Option<&'static str> {
    data.starts_with(sig).then_some(ct)
}

// `maskedSig.match`: `view` is either the whole data or the data from the first non-whitespace byte,
// which is how `skipWS` is expressed in the Go table.
fn masked(view: &[u8], pat: &[u8], mask: &[u8], ct: &'static str) -> Option<&'static str> {
    if pat.len() != mask.len() || view.len() < pat.len() {
        return None;
    }
    (0..pat.len())
        .all(|i| view[i] & mask[i] == pat[i])
        .then_some(ct)
}

// `htmlSig.match`: case-folded prefix plus a tag-terminating byte, and the extra byte must exist.
fn html(view: &[u8], pat: &[u8]) -> Option<&'static str> {
    if view.len() < pat.len() + 1 {
        return None;
    }
    for (i, b) in pat.iter().enumerate() {
        let mut db = view[i];
        if b.is_ascii_uppercase() {
            db &= 0xDF;
        }
        if *b != db {
            return None;
        }
    }
    is_tt(view[pat.len()]).then_some("text/html; charset=utf-8")
}

fn mp4(data: &[u8]) -> Option<&'static str> {
    if data.len() < 12 {
        return None;
    }
    let box_size = u32::from_be_bytes([data[0], data[1], data[2], data[3]]) as usize;
    if data.len() < box_size || box_size % 4 != 0 {
        return None;
    }
    if &data[4..8] != b"ftyp" {
        return None;
    }
    let mut st = 8;
    while st < box_size {
        if st == 12 {
            // the four "major brand" version bytes are not a compatible-brand slot
            st += 4;
            continue;
        }
        if &data[st..st + 3] == b"mp4" {
            return Some("video/mp4");
        }
        st += 4;
    }
    None
}

// `textSig.match`, which is last in the Go table: no disallowed control byte anywhere in the view.
fn text(view: &[u8]) -> &'static str {
    for b in view {
        if matches!(b, 0x00..=0x08 | 0x0b | 0x0e..=0x1a | 0x1c..=0x1f) {
            return OCTET;
        }
    }
    TEXT
}

/// `http.DetectContentType` for a body prefix; the caller must not pass more than the head of a body.
pub(crate) fn detect_content_type(data: &[u8]) -> &'static str {
    let data = &data[..data.len().min(SNIFF_LEN)];
    let first_non_ws = data.iter().position(|b| !is_ws(*b)).unwrap_or(data.len());
    let after_ws = &data[first_non_ws..];

    for pat in [
        b"<!DOCTYPE HTML".as_slice(),
        b"<HTML",
        b"<HEAD",
        b"<SCRIPT",
        b"<IFRAME",
        b"<H1",
        b"<DIV",
        b"<FONT",
        b"<TABLE",
        b"<A",
        b"<STYLE",
        b"<TITLE",
        b"<B",
        b"<BODY",
        b"<BR",
        b"<P",
        b"<!--",
    ] {
        if let Some(ct) = html(after_ws, pat) {
            return ct;
        }
    }
    if let Some(ct) = masked(after_ws, b"<?xml", b"\xff\xff\xff\xff\xff", "text/xml; charset=utf-8") {
        return ct;
    }
    for (sig, ct) in [
        (b"%PDF-".as_slice(), "application/pdf"),
        (b"%!PS-Adobe-".as_slice(), "application/postscript"),
    ] {
        if let Some(ct) = exact(data, sig, ct) {
            return ct;
        }
    }
    // UTF byte-order marks.
    for (pat, mask, ct) in [
        (
            b"\xfe\xff\x00\x00".as_slice(),
            b"\xff\xff\x00\x00".as_slice(),
            "text/plain; charset=utf-16be",
        ),
        (
            b"\xff\xfe\x00\x00",
            b"\xff\xff\x00\x00",
            "text/plain; charset=utf-16le",
        ),
        (
            b"\xef\xbb\xbf\x00",
            b"\xff\xff\xff\x00",
            "text/plain; charset=utf-8",
        ),
    ] {
        if let Some(ct) = masked(data, pat, mask, ct) {
            return ct;
        }
    }
    // Image types.
    for (sig, ct) in [
        (b"\x00\x00\x01\x00".as_slice(), "image/x-icon"),
        (b"\x00\x00\x02\x00".as_slice(), "image/x-icon"),
        (b"BM".as_slice(), "image/bmp"),
        (b"GIF87a".as_slice(), "image/gif"),
        (b"GIF89a".as_slice(), "image/gif"),
    ] {
        if let Some(ct) = exact(data, sig, ct) {
            return ct;
        }
    }
    if let Some(ct) = masked(
        data,
        b"RIFF\x00\x00\x00\x00WEBPVP".as_slice(),
        b"\xff\xff\xff\xff\x00\x00\x00\x00\xff\xff\xff\xff\xff\xff".as_slice(),
        "image/webp",
    ) {
        return ct;
    }
    for (sig, ct) in [
        (
            b"\x89PNG\x0d\x0a\x1a\x0a".as_slice(),
            "image/png",
        ),
        (b"\xff\xd8\xff".as_slice(), "image/jpeg"),
    ] {
        if let Some(ct) = exact(data, sig, ct) {
            return ct;
        }
    }
    // Audio and video, in the order the mimesniff pattern-matching algorithm prescribes.
    for (pat, mask, ct) in [
        (
            b"FORM\x00\x00\x00\x00AIFF".as_slice(),
            b"\xff\xff\xff\xff\x00\x00\x00\x00\xff\xff\xff\xff".as_slice(),
            "audio/aiff",
        ),
        (b"ID3".as_slice(), b"\xff\xff\xff".as_slice(), "audio/mpeg"),
        (
            b"OggS\x00".as_slice(),
            b"\xff\xff\xff\xff\xff".as_slice(),
            "application/ogg",
        ),
        (
            b"MThd\x00\x00\x00\x06".as_slice(),
            b"\xff\xff\xff\xff\xff\xff\xff\xff".as_slice(),
            "audio/midi",
        ),
        (
            b"RIFF\x00\x00\x00\x00AVI ".as_slice(),
            b"\xff\xff\xff\xff\x00\x00\x00\x00\xff\xff\xff\xff".as_slice(),
            "video/avi",
        ),
        (
            b"RIFF\x00\x00\x00\x00WAVE",
            b"\xff\xff\xff\xff\x00\x00\x00\x00\xff\xff\xff\xff",
            "audio/wave",
        ),
    ] {
        if let Some(ct) = masked(data, pat, mask, ct) {
            return ct;
        }
    }
    if let Some(ct) = mp4(data) {
        return ct;
    }
    if let Some(ct) = exact(data, b"\x1a\x45\xdf\xa3", "video/webm") {
        return ct;
    }
    // Embedded OpenType: 34 NULs followed by "LP", so only the last two bytes are compared.
    {
        const NULS: usize = 34;
        let mut pat = [0u8; NULS + 2];
        let mut mask = [0u8; NULS + 2];
        pat[NULS] = b'L';
        pat[NULS + 1] = b'P';
        mask[NULS] = 0xff;
        mask[NULS + 1] = 0xff;
        if let Some(ct) = masked(data, &pat, &mask, "application/vnd.ms-fontobject") {
            return ct;
        }
    }
    for (sig, ct) in [
        (b"\x00\x01\x00\x00".as_slice(), "font/ttf"),
        (b"OTTO".as_slice(), "font/otf"),
        (b"ttcf".as_slice(), "font/collection"),
        (b"wOFF".as_slice(), "font/woff"),
        (b"wOF2".as_slice(), "font/woff2"),
        (b"\x1f\x8b\x08".as_slice(), "application/x-gzip"),
        (b"PK\x03\x04".as_slice(), "application/zip"),
        (
            b"Rar!\x1a\x07\x00".as_slice(),
            "application/x-rar-compressed",
        ),
        (
            b"Rar!\x1a\x07\x01\x00".as_slice(),
            "application/x-rar-compressed",
        ),
        (b"\x00\x61\x73\x6d".as_slice(), "application/wasm"),
    ] {
        if let Some(ct) = exact(data, sig, ct) {
            return ct;
        }
    }
    text(after_ws)
}

/// Go's `bodyAllowedForStatus`: these codes carry no body, so `writeHeader` never sniffs one.
pub(crate) fn body_allowed_for_status(status: u16) -> bool {
    !(status < 200 || status == 204 || status == 304)
}

#[cfg(test)]
mod tests {
    use super::*;

    // The table is `GOROOT/src/net/http/sniff_test.go` (Go 1.27.4), verbatim, so the port is graded
    // against the upstream expectations rather than against a reading of the algorithm.
    #[test]
    fn go_sniff_table() {
        for (desc, data, want) in [
            ("Empty", b"".as_slice(), TEXT),
            ("Binary", b"\x01\x02\x03".as_slice(), OCTET),
            (
                "HTML document #1",
                b"<HtMl><bOdY>blah blah blah</body></html>".as_slice(),
                "text/html; charset=utf-8",
            ),
            (
                "HTML document #2",
                b"<HTML></HTML>".as_slice(),
                "text/html; charset=utf-8",
            ),
            (
                "HTML document #3 (leading whitespace)",
                b"   <!DOCTYPE HTML>...".as_slice(),
                "text/html; charset=utf-8",
            ),
            (
                "HTML document #4 (leading CRLF)",
                b"\r\n<html>...".as_slice(),
                "text/html; charset=utf-8",
            ),
            (
                "Plain text",
                "This is not HTML. It has \u{2603} though.".as_bytes(),
                TEXT,
            ),
            ("XML", b"\n<?xml!".as_slice(), "text/xml; charset=utf-8"),
            ("Windows icon", b"\x00\x00\x01\x00".as_slice(), "image/x-icon"),
            ("Windows cursor", b"\x00\x00\x02\x00".as_slice(), "image/x-icon"),
            ("BMP image", b"BM...".as_slice(), "image/bmp"),
            ("GIF 87a", b"GIF87a".as_slice(), "image/gif"),
            ("GIF 89a", b"GIF89a...".as_slice(), "image/gif"),
            (
                "WEBP image",
                b"RIFF\x00\x00\x00\x00WEBPVP".as_slice(),
                "image/webp",
            ),
            (
                "PNG image",
                b"\x89PNG\x0d\x0a\x1a\x0a".as_slice(),
                "image/png",
            ),
            ("JPEG image", b"\xff\xd8\xff".as_slice(), "image/jpeg"),
            (
                "MIDI audio",
                b"MThd\x00\x00\x00\x06\x00\x01".as_slice(),
                "audio/midi",
            ),
            (
                "MP3 audio/MPEG audio",
                b"ID3\x03\x00\x00\x00\x00\x0f".as_slice(),
                "audio/mpeg",
            ),
            (
                "WAV audio #1",
                b"RIFFb\xb8\x00\x00WAVEfmt \x12\x00\x00\x00\x06".as_slice(),
                "audio/wave",
            ),
            (
                "WAV audio #2",
                b"RIFF,\x00\x00\x00WAVEfmt \x12\x00\x00\x00\x06".as_slice(),
                "audio/wave",
            ),
            (
                "AIFF audio #1",
                b"FORM\x00\x00\x00\x00AIFFCOMM\x00\x00\x00\x12\x00\x01\x00\x00\x57\x55\x00\x10\x40\x0d\xf3\x34"
                    .as_slice(),
                "audio/aiff",
            ),
            (
                "OGG audio",
                b"OggS\x00\x02\x00\x00\x00\x00\x00\x00\x00\x00\x7e\x46\x00\x00\x00\x00\x00\x00\x1f\xf6\xb4\xfc\x01\x1e\x01\x76\x6f\x72"
                    .as_slice(),
                "application/ogg",
            ),
            ("Must not match OGG 1", b"owow\x00".as_slice(), OCTET),
            ("Must not match OGG 2", b"oooS\x00".as_slice(), OCTET),
            ("Must not match OGG 3", b"oggS\x00".as_slice(), OCTET),
            (
                "MP4 video",
                b"\x00\x00\x00\x18ftypmp42\x00\x00\x00\x00mp42isom<\x06t\xbfmdat".as_slice(),
                "video/mp4",
            ),
            ("AVI video #1", b"RIFF,O\n\x00AVI LIST\xe0".as_slice(), "video/avi"),
            ("AVI video #2", b"RIFF,\n\x00\x00AVI LIST\xe0".as_slice(), "video/avi"),
            (
                "TTF sample I",
                b"\x00\x01\x00\x00\x00\x17\x01\x00\x00\x04\x01\x60\x4f".as_slice(),
                "font/ttf",
            ),
            (
                "TTF sample II",
                b"\x00\x01\x00\x00\x00\x0e\x00\x80\x00\x03\x00\x60\x46".as_slice(),
                "font/ttf",
            ),
            (
                "OTTO sample I",
                b"\x4f\x54\x54\x4f\x00\x0e\x00\x80\x00\x03\x00\x60\x42\x41\x53\x45".as_slice(),
                "font/otf",
            ),
            (
                "woff sample I",
                b"\x77\x4f\x46\x46\x00\x01\x00\x00\x00\x00\x30\x54\x00\x0d\x00\x00".as_slice(),
                "font/woff",
            ),
            (
                "woff2 sample",
                b"\x77\x4f\x46\x32\x00\x01\x00\x00\x00".as_slice(),
                "font/woff2",
            ),
            ("wasm sample", b"\x00\x61\x73\x6d\x01\x00".as_slice(), "application/wasm"),
            (
                "RAR v1.5-v4.0",
                b"Rar!\x1a\x07\x00".as_slice(),
                "application/x-rar-compressed",
            ),
            (
                "RAR v5+",
                b"Rar!\x1a\x07\x01\x00".as_slice(),
                "application/x-rar-compressed",
            ),
            (
                "Incorrect RAR v1.5-v4.0",
                b"Rar \x1a\x07\x00".as_slice(),
                OCTET,
            ),
            (
                "Incorrect RAR v5+",
                b"Rar \x1a\x07\x01\x00".as_slice(),
                OCTET,
            ),
        ] {
            assert_eq!(detect_content_type(data), want, "{desc}");
        }
    }

    #[test]
    fn signature_order_and_boundaries() {
        // The 512-byte window: a control byte beyond it cannot veto the text decision.
        let mut padded = vec![b'a'; SNIFF_LEN];
        padded.push(0x01);
        assert_eq!(detect_content_type(&padded), TEXT);
        assert_eq!(detect_content_type(&padded[..SNIFF_LEN - 1]), TEXT);
        // A pattern needs its tag-terminating byte, and a short body cannot finish one.
        assert_eq!(detect_content_type(b"<HTML"), TEXT);
        assert_eq!(
            detect_content_type(b"<HTML>"),
            "text/html; charset=utf-8",
            "tag-terminating '>'"
        );
        assert_eq!(detect_content_type(b"<HTML\x00"), OCTET);
        // `skipWS` only applies to the XML pattern; a leading space cannot rescue an exact signature.
        assert_eq!(detect_content_type(b"  %PDF-1.4"), TEXT);
        assert_eq!(detect_content_type(b"%PDF-1.4"), "application/pdf");
        // The BOM patterns are masked, so only the first three bytes of the UTF-8 mark are fixed.
        assert_eq!(
            detect_content_type(b"\xef\xbb\xbfhi"),
            TEXT,
            "UTF-8 BOM keeps the text type"
        );
        assert_eq!(
            detect_content_type(b"\xfe\xff\x00A"),
            "text/plain; charset=utf-16be"
        );
        assert_eq!(
            detect_content_type(b"\xff\xfeA\x00"),
            "text/plain; charset=utf-16le"
        );
        assert_eq!(detect_content_type(&[0u8; 4]), OCTET, "no exact signature fits");
        let mut eot = vec![0u8; 34];
        eot.extend_from_slice(&[b'L', b'P', 0x01, 0x02]);
        assert_eq!(
            detect_content_type(&eot),
            "application/vnd.ms-fontobject",
            "34 NULs then LP"
        );
        // mp4: a 4-aligned `ftyp` box whose declared size fits the data, scanned from offset 8 in 4-byte
        // slots, with offset 12 (the major-brand version) deliberately skipped.
        assert_eq!(
            detect_content_type(b"\x00\x00\x00\x0cftypmp42"),
            "video/mp4",
            "offset 8 is the first brand slot"
        );
        assert_eq!(
            detect_content_type(b"\x00\x00\x00\x08ftyp"),
            OCTET,
            "box size 8 leaves no slot"
        );
        assert_eq!(
            detect_content_type(b"\x00\x00\x00\x14ftypisommp4\x00aaaa"),
            OCTET,
            "offset 12 is the version number, not a brand"
        );
        assert_eq!(
            detect_content_type(b"\x00\x00\x00\x18ftypiso1\x00\x00\x00\x00mp41avc1"),
            "video/mp4"
        );
        // Whitespace-only and control-byte bodies.
        assert_eq!(detect_content_type(b"\t\n \r"), TEXT);
        assert_eq!(detect_content_type(b"ok\x0b"), OCTET);
        assert_eq!(detect_content_type(b"ok\x1c"), OCTET);
        assert_eq!(detect_content_type(b"ok\x7f"), TEXT);
    }

    /// Replays a corpus produced by the pinned Go toolchain: `LIVEKIT_SNIFF_CORPUS` points at a file of
    /// `hex<TAB>content-type` lines, where the content type is what `http.DetectContentType` returned for
    /// those bytes. This is the only check that the port agrees with upstream beyond the cases Go itself
    /// asserts, so it runs in the acceptance phase rather than by default.
    #[test]
    #[ignore = "needs the pinned Go oracle corpus (LIVEKIT_SNIFF_CORPUS)"]
    fn go_oracle_corpus() {
        let path = std::env::var("LIVEKIT_SNIFF_CORPUS").expect("LIVEKIT_SNIFF_CORPUS");
        let text = std::fs::read_to_string(&path).expect("corpus");
        let mut rows = 0usize;
        let mut bad = Vec::new();
        for line in text.lines() {
            let Some((hex, want)) = line.split_once('\t') else {
                continue;
            };
            let bytes = (0..hex.len())
                .step_by(2)
                .map(|i| u8::from_str_radix(&hex[i..i + 2], 16).expect("hex"))
                .collect::<Vec<u8>>();
            let got = detect_content_type(&bytes);
            rows += 1;
            if got != want.trim() {
                bad.push((hex.chars().take(80).collect::<String>(), got, want.trim()));
            }
        }
        assert!(bad.is_empty(), "{} of {} rows differ: {:#?}", bad.len(), rows, bad);
        assert!(rows > 500, "corpus only had {rows} rows");
    }

    #[test]
    fn body_allowed_for_status_matches_go() {
        for code in [100u16, 101, 199, 204, 304] {
            assert!(!body_allowed_for_status(code), "{code} carries no body");
        }
        for code in [200u16, 201, 203, 205, 300, 301, 305, 400, 404, 431, 500, 503] {
            assert!(body_allowed_for_status(code), "{code} carries a body");
        }
    }
}
