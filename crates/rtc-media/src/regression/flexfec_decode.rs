//! FlexFEC-03 收流恢复对封存的 Go 输出（SPEC-0079 U1d 阶段二）。
//!
//! 语料来自 `tests/oracles/flexfec-03`：媒体包计划与丢包/到达脚本是新写的，
//! repair 包由固定版本 pion `FlexEncoder03`（真实发布端用的编码器）产出，而每一行
//! 期望输出——恢复包的逐字节线路文本、恢复次序、以及四个计数——都是从 v1.14.1
//! 提交 `8a74bad9` 的 `pkg/sfu/flexfec/decoder.go`（逐字复制后独立编译）读回来的。
//! 因此这里断言的是 Go 文本本身，而不是本模块自行推导的向量。

use std::collections::HashMap;

use crate::flexfec::{
    FlexFecDecoder, FlexFecError, MediaPacketLookup, RecoveredPacket, parse_reject_reason,
    split_recovered,
};

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn tohex(raw: &[u8]) -> String {
    raw.iter().map(|b| format!("{b:02x}")).collect()
}

/// Go marshals `MutableExtIDs []uint8` as a base64 string, so that is how the corpus carries it.
fn unbase64(text: &str) -> Vec<u8> {
    let val = |c: u8| match c {
        b'A'..=b'Z' => c - b'A',
        b'a'..=b'z' => c - b'a' + 26,
        b'0'..=b'9' => c - b'0' + 52,
        b'+' => 62,
        b'/' => 63,
        _ => panic!("not base64: {c}"),
    };
    let mut acc: u32 = 0;
    let mut bits = 0;
    let mut out = Vec::new();
    for &c in text.as_bytes() {
        if c == b'=' {
            break;
        }
        acc = (acc << 6) | u32::from(val(c));
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((acc >> bits) as u8);
        }
    }
    out
}

/// The store the decoder reads protected media from. A sequence number only becomes readable
/// once it is fed and a dropped one is never fed, which is `buffer_base.go:1086-1101` refusing
/// an absent or RTX-repaired entry.
impl MediaPacketLookup for HashMap<u16, Vec<u8>> {
    fn lookup(&mut self, seq: u16, dst: &mut [u8]) -> Option<usize> {
        let raw = self.get(&seq)?;
        if raw.len() > dst.len() {
            return None;
        }
        let n = raw.len();
        dst[..n].copy_from_slice(raw);
        Some(n)
    }
}

struct Row {
    name: String,
    media: Vec<Vec<u8>>,
    fec: Vec<Vec<u8>>,
    feed: Vec<(bool, usize)>,
    mutable: Vec<u8>,
    recovered: Vec<(usize, u16, u32, Vec<u8>)>,
    stats: (u64, u64, u64, u64),
}

fn load_rows() -> Vec<Row> {
    let text = include_str!("../../../../tests/oracles/flexfec-03/vectors.jsonl");
    text.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|line| {
            let v: serde_json::Value = serde_json::from_str(line).unwrap();
            let wire = |arr: &str| {
                v[arr]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|h| unhex(h.as_str().unwrap()))
                    .collect::<Vec<_>>()
            };
            let recovered = v["recovered"]
                .as_array()
                .cloned()
                .unwrap_or_default()
                .iter()
                .map(|r| {
                    (
                        r["after"].as_u64().unwrap() as usize,
                        r["seq"].as_u64().unwrap() as u16,
                        r["timestamp"].as_u64().unwrap() as u32,
                        unhex(r["wire"].as_str().unwrap()),
                    )
                })
                .collect();
            let s = &v["stats"];
            Row {
                name: v["name"].as_str().unwrap().to_string(),
                media: wire("media_wire"),
                fec: wire("fec_wire"),
                feed: v["feed"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .map(|f| {
                        (
                            f["src"].as_str().unwrap() == "media",
                            f["idx"].as_u64().unwrap() as usize,
                        )
                    })
                    .collect(),
                mutable: match &v["mutable_ext_ids"] {
                    serde_json::Value::Null => Vec::new(),
                    serde_json::Value::String(s) => unbase64(s),
                    serde_json::Value::Array(a) => {
                        a.iter().map(|i| i.as_u64().unwrap() as u8).collect()
                    }
                    other => panic!("unexpected mutable_ext_ids: {other}"),
                },
                recovered,
                stats: (
                    s["fec_packets_received"].as_u64().unwrap(),
                    s["fec_bytes_received"].as_u64().unwrap(),
                    s["fec_packets_discarded"].as_u64().unwrap(),
                    s["packets_recovered"].as_u64().unwrap(),
                ),
            }
        })
        .collect()
}

fn seq_of(raw: &[u8]) -> u16 {
    u16::from_be_bytes([raw[2], raw[3]])
}

fn ssrc_of(raw: &[u8]) -> u32 {
    u32::from_be_bytes([raw[8], raw[9], raw[10], raw[11]])
}

/// pion's fixed-plus-variable header boundary for a wire packet: 12 octets, the CSRC list, and
/// the extension block whose size is the length word times four (`header.go` reads the same
/// word for both profiles).
fn header_len_of(raw: &[u8]) -> usize {
    let mut n = 12 + usize::from(raw[0] & 0x0f) * 4;
    if raw[0] & 0x10 != 0 {
        n += 4 + usize::from(u16::from_be_bytes([raw[n + 2], raw[n + 3]])) * 4;
    }
    n
}

/// Sequence numbers a repair protects, expanding the three mask chunks the way
/// `appendMaskSequences` does (decoder.go:471-479): most significant bit first, relative to
/// the sequence-number base.
fn protected_seqs(fec_payload: &[u8]) -> Vec<u16> {
    let base = u16::from_be_bytes([fec_payload[16], fec_payload[17]]);
    let k0 = fec_payload[18] & 0x80 != 0;
    let mask0 = u16::from_be_bytes([fec_payload[18], fec_payload[19]]) & 0x7fff;
    let (mask1, mask2) = if k0 {
        (0, 0)
    } else {
        let k1 = fec_payload[20] & 0x80 != 0;
        let m1 = u32::from_be_bytes([fec_payload[20], fec_payload[21], fec_payload[22], fec_payload[23]])
            & 0x7fff_ffff;
        if k1 {
            (m1, 0)
        } else {
            let m2 = u64::from_be_bytes(fec_payload[24..32].try_into().unwrap()) & 0x7fff_ffff_ffff_ffff;
            (m1, m2)
        }
    };
    let mut out = Vec::new();
    for (bits, width, offset) in [
        (u64::from(mask0), 15u16, 0u16),
        (u64::from(mask1), 31, 15),
        (mask2, 63, 46),
    ] {
        if bits == 0 {
            continue;
        }
        for i in 0..width {
            if (bits >> (width - 1 - i)) & 1 == 1 {
                out.push(base.wrapping_add(offset + i));
            }
        }
    }
    out
}

fn wire_of(r: &RecoveredPacket) -> Vec<u8> {
    r.header.iter().chain(r.payload.iter()).copied().collect()
}

/// Where the repair bit string starts inside a FlexFEC-03 payload, following the K bits the way
/// `parseFlexFEC03Header` does (decoder.go:528-548).
fn repair_payload_start(fec_payload: &[u8]) -> usize {
    if fec_payload[18] & 0x80 != 0 {
        20
    } else if fec_payload[20] & 0x80 != 0 {
        24
    } else {
        32
    }
}

/// Replays one sealed row. `tamper` XORs `0x40` into the given octet of the RTP payload of the
/// first fed packet matching `(is_fec, index)`.
fn replay(row: &Row, tamper: Option<(bool, usize, usize)>) -> (Vec<(usize, u16, u32, Vec<u8>)>, (u64, u64, u64, u64)) {
    let mut dec = FlexFecDecoder::new(ssrc_of(&row.fec[0]), ssrc_of(&row.media[0]), row.mutable.clone());
    let mut store: HashMap<u16, Vec<u8>> = HashMap::new();
    let mut out = Vec::new();
    for (i, (is_media, idx)) in row.feed.iter().enumerate() {
        let mut raw = if *is_media { row.media[*idx].clone() } else { row.fec[*idx].clone() };
        if let Some((want_fec, want_idx, octet)) = tamper {
            if want_fec != *is_media && want_idx == *idx {
                let at = header_len_of(&raw) + octet;
                raw[at] ^= 0x40;
            }
        }
        let (header, payload) = split_recovered(&raw).unwrap();
        if *is_media {
            store.insert(seq_of(&raw), raw.clone());
        }
        for r in dec.decode_fec(&header, &payload, &mut store) {
            out.push((i, r.seq, r.timestamp, wire_of(&r)));
        }
    }
    let s = dec.stats();
    (
        out,
        (
            s.fec_packets_received,
            s.fec_bytes_received,
            s.fec_packets_discarded,
            s.packets_recovered,
        ),
    )
}

#[test]
fn rust_decoder_reproduces_every_sealed_go_row() {
    let rows = load_rows();
    assert_eq!(rows.len(), 12, "sealed corpus row count moved");
    assert_eq!(
        rows.iter().map(|r| r.recovered.len()).sum::<usize>(),
        15,
        "sealed corpus recovery count moved"
    );
    let mut failures = vec![];
    for row in &rows {
        let (got, stats) = replay(row, None);
        if got != row.recovered {
            failures.push(format!(
                "{}: recoveries\n  rust      {:?}\n  sealed go {:?}",
                row.name,
                got.iter()
                    .map(|(a, s, t, w)| (*a, *s, *t, tohex(w)))
                    .collect::<Vec<_>>(),
                row.recovered
                    .iter()
                    .map(|(a, s, t, w)| (*a, *s, *t, tohex(w)))
                    .collect::<Vec<_>>(),
            ));
        }
        if stats != row.stats {
            failures.push(format!(
                "{}: stats rust {:?} sealed {:?}",
                row.name, stats, row.stats
            ));
        }
    }
    assert!(
        failures.is_empty(),
        "flexfec rows differ from Go:\n{}",
        failures.join("\n")
    );
}

/// A row whose expected text did not depend on its inputs would grade nothing. Two controls:
/// the output must move when a repair octet inside the recovery's bit string is flipped, and
/// again when a member that the recovery XORs is flipped. The dropped packet never enters the
/// store, so neither output could have been copied from it.
#[test]
fn sealed_expectations_depend_on_the_repair_and_media_octets() {
    let rows = load_rows();
    let mut controls = 0;
    for row in rows.iter().filter(|r| !r.recovered.is_empty()) {
        let rseq = row.recovered[0].1;
        // The recovery is emitted on whichever arrival completed its group, so pick the repair
        // that covers the recovered sequence number rather than the feed entry that emitted it.
        let fec_idx = row
            .fec
            .iter()
            .position(|f| protected_seqs(&f[12..]).contains(&rseq))
            .unwrap_or_else(|| panic!("{}: no repair covers {rseq}", row.name));
        let covered = protected_seqs(&row.fec[fec_idx][12..]);
        let ps = repair_payload_start(&row.fec[fec_idx][12..]);
        let (got, _) = replay(row, Some((true, fec_idx, ps)));
        assert_ne!(
            got,
            row.recovered,
            "{}: flipping a repair octet left the sealed output intact",
            row.name
        );

        let member = row
            .feed
            .iter()
            .find(|(is_media, idx)| *is_media && covered.contains(&seq_of(&row.media[*idx])))
            .map(|(_, idx)| *idx)
            .unwrap_or_else(|| panic!("{}: no fed member of the recovered group", row.name));
        let (got, _) = replay(row, Some((false, member, 0)));
        assert_ne!(
            got,
            row.recovered,
            "{}: flipping a member octet left the sealed output intact",
            row.name
        );
        controls += 2;
    }
    assert_eq!(controls, 22, "the corpus lost a graded row");
}

/// Go hands every rejection to `logger.Debugw`/`Debugw`-equivalent as an error string, and the
/// strings are built from the format verbs quoted in each site's comment. The parse classes are
/// produced by feeding real bytes; the remaining classes are pinned as text because Go only
/// reaches them through `insertFECPacket`/`recoverPacket`, which report a counter rather than an
/// error (`decoder.go:225-238`, `:416-418`, `:434`, `:440-443`, `:455-457`).
#[test]
fn rejection_text_matches_the_sealed_go_format_strings() {
    let mut base = [0u8; 40];
    base[8] = 1; // one protected SSRC
    base[18] = 0x80; // K bit of the first mask chunk, so parsing stops there
    let with = |f: &dyn Fn(&mut Vec<u8>)| {
        let mut d = base.to_vec();
        f(&mut d);
        d
    };
    let cases: Vec<(Vec<u8>, &str)> = vec![
        // decoder.go:508-510, :540-542, :550-552
        (vec![0u8; 12], "packet truncated: length 12"),
        (
            with(&|d| {
                d[18] = 0;
                d.truncate(20);
            }),
            "packet truncated: length 20",
        ),
        (
            with(&|d| {
                d[18] = 0;
                d[20] = 0;
                d.truncate(24);
            }),
            "packet truncated: length 24",
        ),
        // decoder.go:512-515
        (
            with(&|d| d[0] = 0x80),
            "packet with retransmission bit set not supported",
        ),
        // decoder.go:517-520
        (
            with(&|d| d[0] = 0x40),
            "packet with inflexible generator matrix not supported",
        ),
        // decoder.go:522-525
        (
            with(&|d| d[8] = 2),
            "multiple ssrc protection not supported: count 2",
        ),
        // decoder.go:558-561: K bit cleared on all three optional chunks
        (
            with(&|d| {
                d[18] = 0;
                d[20] = 0;
                d[24] = 0;
            }),
            "k-bit of last optional mask is set to false",
        ),
    ];
    for (i, (data, want)) in cases.iter().enumerate() {
        let got = parse_reject_reason(data);
        assert_eq!(got.unwrap_err().to_string(), *want, "parse class {i}");
    }
    // A mask chunk with K set and no bits is accepted by the parser and rejected later as an
    // empty mask, which Go reports through the counter path only (decoder.go:234-237).
    assert!(parse_reject_reason(&base).is_ok());
    assert_eq!(
        FlexFecError::EmptyMask.to_string(),
        "empty fec packet mask",
        "errEmptyMask sentinel text (decoder.go:50)"
    );
    assert_eq!(
        FlexFecError::UnknownProtectedSsrc {
            expected: 1,
            protected: 2,
        }
        .to_string(),
        "fec is protecting unknown ssrc",
        "Go prints the sentinel alone; the SSRCs are separate log fields (decoder.go:226-232)"
    );
    assert_eq!(
        FlexFecError::ProtectedPacketSize { len: 8 }.to_string(),
        "invalid recovered packet size: protected packet length 8",
        "decoder.go:417"
    );
    assert_eq!(
        FlexFecError::RecoveredPacketLength { len: 1512 }.to_string(),
        "invalid recovered packet size: recovered packet length 1512",
        "decoder.go:442"
    );
    assert_eq!(
        FlexFecError::NotSingleMissing { missing: 2 }.to_string(),
        "cannot recover with 2 missing packets",
        "decoder.go:434"
    );
    assert_eq!(
        FlexFecError::RecoveredHeaderInvalid("header size insufficient").to_string(),
        "unmarshal recovered: header size insufficient",
        "decoder.go:465"
    );
}
