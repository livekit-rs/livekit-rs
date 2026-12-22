//! FlexFEC-03 发送端保护对封存的 Go 输出（SPEC-0079 U1d 阶段三）。
//!
//! 语料来自 [`tests/oracles/flexfec-03-encode`](file:///Users/brian/projects/livekit/livekit-rs/tests/oracles/flexfec-03-encode/SOURCE.json)：
//! 媒体包计划、虚拟时钟脚本和预设脚本是新写的，而每一行期望值——repair 包的逐字节线路文本、
//! 保护因子、overhead 估算、组状态、遥测回调计数、过滤后的丢包率、查表结果——都是从 v1.14.1
//! 提交 `8a74bad9` 的 `pkg/sfu/flexfec` 发送端（逐字复制后独立编译）读回来的。因此这里断言的是
//! Go 文本本身，而不是本模块推导出来的向量。
//!
//! 门分成六块：计划重建必须命中语料的 `wire_hash`；74 条驱动逐步比对 28 个观测列和位置对应的
//! repair 列表；标量行（预设、转换、保护因子、稠密扫描、逐帧比特、速率表、覆盖图、常量）逐个
//! 比对；私有滤波器（10×1 s 最大值窗口、指数滤波器、丢包聚合器）逐步比对状态；`powprobe.txt`
//! 逐词比对 `go_pow` 并证明宿主 libm 与 Go 不一致；59 条 roundtrip 行用本 crate 的接收端恢复
//! Go 自己产生的 repair 线路，并复现 `mask_erases`：被声明为可变的扩展在恢复包里是零，所以原始包
//! 要按同样规则清零才能逐字节相等。

use std::collections::{HashMap, HashSet};
use std::sync::OnceLock;

use serde_json::Value;

use crate::flexfec::{
    FEC_MASK0_BITS, FEC_MASK1_BITS, FEC_MASK2_BITS, FlexFecDecoder, MAX_PROTECTED_PACKETS,
    zero_extensions,
};
use crate::flexfec_rate_table::{FEC_RATE_TABLE, FEC_RATE_TABLE_SIZE, fec_rate_at};
use crate::flexfec_tx::{
    ADAPTIVE_DEFAULT_HEIGHT, ADAPTIVE_DEFAULT_WIDTH, ADAPTIVE_MAX_PAYLOAD_SIZE,
    ADAPTIVE_NUM_LAYERS, AdaptiveParams, BASE_FEC03_HEADER_SIZE, BASE_RTP_HEADER_SIZE,
    EXP_FILTER_VALUE_UNDEFINED, EXTENSION_PROFILE_ONE_BYTE, EXTENSION_PROFILE_TWO_BYTE,
    EncoderState, ExpFilter, FecEncoder, INVALID_LAYER, LOSS_PR_HISTORY_SIZE,
    LOSS_PR_SHORT_FILTER_WIN_MS, LOW_RTT_NACK_MS, LossAggregator, LossFilter,
    MAX_BYTES_PER_FRAME_FOR_FEC, MAX_BYTES_PER_FRAME_FOR_FEC_HIGH, MAX_BYTES_PER_FRAME_FOR_FEC_LOW,
    MAX_ENCODER_GROUP_AGE_NS, MAX_ENCODER_MEDIA_PACKET_SIZE, MAX_FEC_PACKETS,
    MAX_LOSS_SAMPLE_SEQUENCE_JUMP, MAX_MEDIA_PACKET_SIZE, MAX_MEDIA_PACKETS,
    MAX_MEDIA_PACKETS_PER_GROUP, MAX_PROTECTION_PERCENT, MAX_RTT_TURN_OFF_FEC_MS,
    MIN_LOSS_SAMPLE_PACKETS, MIN_RATE_WINDOW_NS, NetworkStats, OVERHEAD_UPDATE_INTERVAL_NS,
    PACKET_LOSS_MAX, PACKETS_PER_FRAME_ALPHA, Protection, ProtectionCoverage, ProtectionMode,
    adaptive_protection_factors, bit_rate_too_low_for_fec, bits_per_frame, convert_fec_rate,
    go_pow, protection_factor, protection_factor_from_percent, protection_factor_to_percent,
};

/// The producer's own plan defaults (`main.go`: `mediaSSRC`, `mediaPT`), applied when a plan leaves
/// the field at zero.
const MEDIA_SSRC: u32 = 0x2468_ace1;
const MEDIA_PT: u8 = 96;

const VECTORS: &str = include_str!("../../../../tests/oracles/flexfec-03-encode/vectors.jsonl");
const POWPROBE: &str = include_str!("../../../../tests/oracles/flexfec-03-encode/powprobe.txt");

fn unhex(s: &str) -> Vec<u8> {
    (0..s.len())
        .step_by(2)
        .map(|i| u8::from_str_radix(&s[i..i + 2], 16).unwrap())
        .collect()
}

fn tohex(raw: &[u8]) -> String {
    raw.iter().map(|b| format!("{b:02x}")).collect()
}

/// Go marshals `[]uint8` as base64, so that is how the corpus carries extension id lists and the
/// dense sweep's answer arrays.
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

fn sha256(raw: &[u8]) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(raw);
    h.finalize().into()
}

/// Parse the 1.34 MB corpus once: every gate below reads the same rows.
fn corpus() -> &'static [Value] {
    static C: OnceLock<Vec<Value>> = OnceLock::new();
    C.get_or_init(|| {
        VECTORS
            .lines()
            .filter(|l| !l.trim().is_empty())
            .map(|line| serde_json::from_str(line).unwrap())
            .collect()
    })
}

fn kind(name: &str) -> Vec<&'static Value> {
    corpus()
        .iter()
        .filter(|r| r["kind"] == name)
        .map(|r| &r["data"])
        .collect()
}

/// The single payload row of a scalar kind.
fn sheet(name: &str) -> &'static Value {
    let mut rows = kind(name);
    assert_eq!(rows.len(), 1, "expected exactly one {name} row");
    rows.pop().unwrap()
}

/// A corpus number, widened the way Go's marshalling of the narrow integer types lands: `bool`
/// becomes 0/1 and a negative `int`/`int32` keeps its two's-complement bits.
fn num(v: &Value) -> u64 {
    if let Some(b) = v.as_bool() {
        return u64::from(b);
    }
    if let Some(u) = v.as_u64() {
        return u;
    }
    v.as_i64().unwrap_or_else(|| panic!("not an integer: {v}")) as u64
}

fn arr<'a>(v: &'a Value, key: &str) -> &'a [Value] {
    v[key]
        .as_array()
        .unwrap_or_else(|| panic!("expected an array at {key}"))
        .as_slice()
}

/// A value that is itself a JSON array, which is how every scalar sheet arrives.
/// A field of a corpus object that Go wrote with `json:",omitempty"`: an absent key is the zero
/// value of its type, which is how `SOURCE.json` documents the columnar `obs` block.
fn fld(v: &Value, key: &str) -> u64 {
    v.get(key).map(num).unwrap_or(0)
}

fn sfld(v: &Value, key: &str) -> i64 {
    v.get(key).and_then(Value::as_i64).unwrap_or(0)
}

fn bfld(v: &Value, key: &str) -> bool {
    v.get(key).and_then(Value::as_bool).unwrap_or(false)
}

fn list<'a>(v: &'a Value) -> &'a [Value] {
    v.as_array()
        .unwrap_or_else(|| panic!("expected an array, got {v}"))
        .as_slice()
}

fn bits(bits: u64) -> f64 {
    f64::from_bits(bits)
}

// ------------------------------------------------------------------ media plan rebuild

/// Rebuild the exact wire bytes Go's `mediaSpec.build` plus pion's `MarshalTo` produce for one plan
/// (`SOURCE.json`: `media_plan_encoding`). The payload pattern, the per-packet extension values and
/// the appended padding block are all part of the sealed contract, and each step's `wire_hash`
/// gates the result, so a rebuild bug cannot masquerade as an encoder bug.
fn media_wire(plan: &Value) -> Vec<u8> {
    let seq = fld(plan, "seq") as u16;
    let ts = fld(plan, "ts") as u32;
    let pt = match fld(plan, "pt") {
        0 => MEDIA_PT,
        p => p as u8,
    };
    let ssrc = match fld(plan, "ssrc") {
        0 => MEDIA_SSRC,
        s => s as u32,
    };
    let payload_len = fld(plan, "payload_len") as usize;
    let marker = bfld(plan, "marker");
    let pad = fld(plan, "pad") as usize;
    let ext_len = fld(plan, "ext_len") as usize;
    let two_byte = bfld(plan, "two_byte");
    let mut ext_ids: Vec<u8> = match plan.get("ext_ids") {
        Some(Value::String(s)) => unbase64(s),
        Some(Value::Array(a)) => a.iter().map(|i| num(i) as u8).collect(),
        _ => Vec::new(),
    };
    ext_ids.sort_unstable();
    let csrc: Vec<u32> = plan["csrc"]
        .as_array()
        .map(|a| a.iter().map(|c| num(c) as u32).collect())
        .unwrap_or_default();

    let mut wire = Vec::new();
    let mut first = 0x80 | csrc.len() as u8;
    if pad > 0 {
        first |= 0x20;
    }
    if !ext_ids.is_empty() {
        first |= 0x10;
    }
    wire.push(first);
    wire.push(if marker { 0x80 } else { 0 } | pt);
    wire.extend_from_slice(&seq.to_be_bytes());
    wire.extend_from_slice(&ts.to_be_bytes());
    wire.extend_from_slice(&ssrc.to_be_bytes());
    for c in &csrc {
        wire.extend_from_slice(&c.to_be_bytes());
    }
    if !ext_ids.is_empty() {
        let profile = if two_byte {
            EXTENSION_PROFILE_TWO_BYTE
        } else {
            EXTENSION_PROFILE_ONE_BYTE
        };
        let mut body = Vec::new();
        for id in &ext_ids {
            // The value depends on the packet's own sequence number, so two packets of one frame
            // carry different extension bytes.
            let value: Vec<u8> = (0..ext_len)
                .map(|k| (0xa0 + (u32::from(seq) % 7) as u8 + k as u8) as u8)
                .collect();
            if two_byte {
                body.push(*id);
                body.push(value.len() as u8);
            } else {
                body.push((id << 4) | (value.len() as u8 - 1));
            }
            body.extend_from_slice(&value);
        }
        let rounded = body.len().div_ceil(4) * 4;
        wire.extend_from_slice(&profile.to_be_bytes());
        wire.extend_from_slice(&((rounded / 4) as u16).to_be_bytes());
        wire.extend_from_slice(&body);
        wire.resize(wire.len() + rounded - body.len(), 0);
    }
    for k in 0..payload_len {
        wire.push((u32::from(seq) + 7 * k as u32 + 3) as u8);
    }
    for _ in 0..pad {
        wire.push(pad as u8);
    }
    if pad > 0 {
        // `marshalPayloadAndPaddingTo` (packet.go:551-567) clears the block it appends and writes
        // the padding length into its last octet, on top of the filler the payload buffer carries.
        wire.resize(wire.len() + pad - 1, 0);
        wire.push(pad as u8);
    }
    wire
}

fn seq_of(raw: &[u8]) -> u16 {
    u16::from_be_bytes([raw[2], raw[3]])
}

/// pion's `Packet.Unmarshal` split (packet.go:230-256): the header is what `Header.Unmarshal`
/// consumed, and for a padded packet the payload excludes the block the marshalling appended.
fn split_wire(raw: &[u8]) -> Option<(&[u8], &[u8])> {
    let mut n = BASE_RTP_HEADER_SIZE + usize::from(raw.first()? & 0x0f) * 4;
    if raw.len() < n {
        return None;
    }
    if raw[0] & 0x10 != 0 {
        if raw.len() < n + 4 {
            return None;
        }
        n += 4 + usize::from(u16::from_be_bytes([raw[n + 2], raw[n + 3]])) * 4;
        if raw.len() < n {
            return None;
        }
    }
    let mut end = raw.len();
    if raw[0] & 0x20 != 0 {
        let pad = usize::from(raw[end - 1]);
        if pad == 0 || end - n < pad {
            return None;
        }
        end -= pad;
    }
    Some((&raw[..n], &raw[n..end]))
}

// ------------------------------------------------------------------ drive replay

/// One step's read-back of the encoder state, keyed by the column names `obsColumns` emits.
type Step = Vec<(&'static str, u64)>;

struct Drive {
    obs: Vec<Step>,
    repairs: Vec<Vec<Vec<u8>>>,
}

const OBS_COLUMNS: &[&str] = &[
    "delta_factor",
    "key_factor",
    "adaptive_delta",
    "adaptive_key",
    "enabled",
    "overhead_percent",
    "configured_percent",
    "layer_percent",
    "layer",
    "state_ssrc",
    "state_sn",
    "group_count",
    "storage_allocated",
    "protection_mode",
    "protection_factor",
    "frame_timestamp",
    "frame_key",
    "sent_media_bytes",
    "sent_repair_bytes",
    "measured_percent",
    "callback_packets",
    "callback_bytes",
    "bitrate_kbps_bits",
    "frame_rate_bits",
    "packets_per_frame_bits",
    "packets_per_frame_key_bits",
    "frame_bytes",
    "window_bytes",
];

/// A control mutation applied to one media plan before it reaches the encoder.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Tamper {
    None,
    /// Flip one payload octet, which is the byte a repair XORs.
    Payload,
    /// Bump the RTP timestamp, which is one of the ten group-reset causes.
    Timestamp,
}

/// Replay one sealed drive: rebuild the media packets, call the same public API in the same order
/// on the same virtual clock, and read back what Go reads back after every step.
///
/// `initial_sn` is Go's `uint16(rand.Uint32())`; every row seeds its own repair SSRC before
/// forwarding media, and [`rust_repairs_are_independent_of_the_random_start`] proves it.
fn replay(row: &Value, initial_sn: u16, tamper: Tamper, tamper_at: Option<usize>) -> Drive {
    let fec_ssrc = fld(row, "fec_ssrc") as u32;
    let mut enc = FecEncoder::new(
        fld(row, "fec_pt") as u8,
        fec_ssrc,
        initial_sn,
        true,
        sfld(row, "start_ns"),
    );
    enc.seed_state(EncoderState {
        ssrc: fec_ssrc,
        next_sequence_number: fld(row, "seed_sn") as u16,
    });
    let mut cb = (0u64, 0u64);
    let mut obs = Vec::new();
    let mut repairs = Vec::new();
    for (i, step) in arr(row, "steps").iter().enumerate() {
        let now = sfld(step, "at_ns");
        let hit = tamper != Tamper::None && tamper_at == Some(i);
        let out = match step["kind"].as_str().unwrap() {
            "media" => {
                let plan = &step["media"];
                let mut raw = media_wire(plan);
                if hit {
                    match tamper {
                        Tamper::Payload => {
                            let payload = fld(plan, "payload_len") as usize;
                            let pad = fld(plan, "pad") as usize;
                            let at = raw.len() - payload - pad;
                            raw[at] ^= 0xa5;
                        }
                        Tamper::Timestamp => {
                            let ts = fld(plan, "ts") as u32 + 1;
                            raw[4..8].copy_from_slice(&ts.to_be_bytes());
                        }
                        Tamper::None => unreachable!(),
                    }
                }
                let out = enc.encode_at(now, &raw, bfld(step, "key"));
                if bfld(step, "record") {
                    let mut payload_sum = 0usize;
                    let mut rtp_sum = 0usize;
                    for r in &out {
                        payload_sum += r.payload_len;
                        rtp_sum += r.wire.len();
                    }
                    if let Some((p, b)) = enc.record_sent_at(now, out.len(), payload_sum, rtp_sum) {
                        cb.0 += p as u64;
                        cb.1 += b as u64;
                    }
                }
                out
            }
            "report" => {
                enc.on_receiver_report_at(
                    now,
                    &NetworkStats {
                        fraction_lost: fld(step, "fraction_lost") as u8,
                        rtt_ms: sfld(step, "rtt_ms"),
                        width: fld(step, "width") as u32,
                        height: fld(step, "height") as u32,
                    },
                );
                Vec::new()
            }
            "protection" => {
                enc.set_protection(Protection {
                    mode: ProtectionMode::from_i32(sfld(step, "mode") as i32),
                    factor: fld(step, "factor") as u8,
                });
                Vec::new()
            }
            "percent" => {
                enc.set_protection_percent(fld(step, "percent") as u32);
                Vec::new()
            }
            "layer" => {
                enc.set_measurement_layer(sfld(step, "layer") as i32);
                Vec::new()
            }
            "record" => {
                if let Some((p, b)) = enc.record_sent_at(
                    now,
                    fld(step, "packets") as usize,
                    fld(step, "payload_bytes") as usize,
                    fld(step, "rtp_bytes") as usize,
                ) {
                    cb.0 += p as u64;
                    cb.1 += b as u64;
                }
                Vec::new()
            }
            "seed" => {
                enc.seed_state(EncoderState {
                    ssrc: fld(step, "seed_ssrc") as u32,
                    next_sequence_number: fld(step, "seed_sn") as u16,
                });
                Vec::new()
            }
            "close" => {
                enc.close();
                Vec::new()
            }
            other => panic!("unknown step kind {other}"),
        };
        let (delta, key) = enc.protection_factors();
        let (adaptive_delta, adaptive_key) = enc.adaptive_factors();
        let oh = enc.overhead();
        let state = enc.get_state();
        let protection = enc.protection();
        let (frame_timestamp, frame_key) = enc.frame();
        let (sent_media, sent_repair, _, measured) = enc.measurement();
        let rates = enc.adaptive_rates();
        obs.push(vec![
            ("delta_factor", u64::from(delta)),
            ("key_factor", u64::from(key)),
            ("adaptive_delta", u64::from(adaptive_delta)),
            ("adaptive_key", u64::from(adaptive_key)),
            ("enabled", u64::from(enc.enabled())),
            ("overhead_percent", u64::from(enc.overhead_percent())),
            ("configured_percent", u64::from(oh.configured_percent)),
            ("layer_percent", u64::from(oh.layer_percent)),
            ("layer", oh.layer as u64),
            ("state_ssrc", u64::from(state.ssrc)),
            ("state_sn", u64::from(state.next_sequence_number)),
            ("group_count", enc.group_count() as u64),
            ("storage_allocated", u64::from(enc.storage_allocated())),
            ("protection_mode", protection.mode.as_i32() as u64),
            ("protection_factor", u64::from(protection.factor)),
            ("frame_timestamp", u64::from(frame_timestamp)),
            ("frame_key", u64::from(frame_key)),
            ("sent_media_bytes", sent_media),
            ("sent_repair_bytes", sent_repair),
            ("measured_percent", u64::from(measured)),
            ("callback_packets", cb.0),
            ("callback_bytes", cb.1),
            ("bitrate_kbps_bits", rates.bitrate_kbps_bits),
            ("frame_rate_bits", rates.frame_rate_bits),
            ("packets_per_frame_bits", rates.packets_per_frame_bits),
            (
                "packets_per_frame_key_bits",
                rates.packets_per_frame_key_bits,
            ),
            ("frame_bytes", rates.frame_bytes as u64),
            ("window_bytes", rates.window_bytes),
        ]);
        repairs.push(out.into_iter().map(|r| r.wire).collect());
    }
    Drive { obs, repairs }
}

fn sealed_repair_wires(row: &Value, at: usize) -> Vec<Vec<u8>> {
    list(&row["repairs"][at])
        .iter()
        .map(|r| unhex(r["wire"].as_str().unwrap()))
        .collect()
}

fn compare_repairs(
    name: &str,
    i: usize,
    want: &[Value],
    got: &[Vec<u8>],
    failures: &mut Vec<String>,
) {
    if want.len() != got.len() {
        failures.push(format!(
            "{name}[{i}]: repair count rust {} sealed {}",
            got.len(),
            want.len()
        ));
    }
    for (j, exp) in want.iter().enumerate() {
        let Some(raw) = got.get(j) else { break };
        let numeric = [
            ("seq", u64::from(seq_of(raw)), num(&exp["seq"])),
            (
                "ts",
                u64::from(u32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]])),
                num(&exp["ts"]),
            ),
            (
                "ssrc",
                u64::from(u32::from_be_bytes([raw[8], raw[9], raw[10], raw[11]])),
                num(&exp["ssrc"]),
            ),
            ("pt", u64::from(raw[1] & 0x7f), num(&exp["pt"])),
            (
                "payload_len",
                (raw.len() - 12) as u64,
                num(&exp["payload_len"]),
            ),
            ("size", raw.len() as u64, num(&exp["size"])),
        ];
        for (field, rust, sealed) in numeric {
            if rust != sealed {
                failures.push(format!(
                    "{name}[{i}].repair[{j}].{field}: rust {rust} sealed {sealed}"
                ));
            }
        }
        if tohex(raw) != exp["wire"].as_str().unwrap() {
            failures.push(format!(
                "{name}[{i}].repair[{j}].wire:\n    rust      {}\n    sealed    {}",
                tohex(raw),
                exp["wire"].as_str().unwrap()
            ));
        }
    }
}

// ------------------------------------------------------------------ the gates

#[test]
fn media_plans_rebuild_the_sealed_wire() {
    let mut plans = 0;
    let mut failures = vec![];
    for row in kind("encode") {
        let name = row["name"].as_str().unwrap();
        for (i, step) in arr(row, "steps").iter().enumerate() {
            if step["kind"] != "media" {
                continue;
            }
            let raw = media_wire(&step["media"]);
            let want = step["wire_hash"].as_str().unwrap();
            plans += 1;
            if tohex(&sha256(&raw)[..8]) != want {
                failures.push(format!(
                    "{name}[{i}]: rebuilt {} hashes to {}, sealed {want}",
                    tohex(&raw),
                    tohex(&sha256(&raw)[..8])
                ));
            }
        }
    }
    assert!(
        failures.is_empty(),
        "plan rebuild differs:\n{}",
        failures.join("\n")
    );
    assert_eq!(plans, 1946, "the corpus lost or gained a media plan");
}

#[test]
fn encoder_replays_every_sealed_drive() {
    let mut step_total = 0;
    let mut cell_total = 0;
    let mut repair_total = 0;
    let mut failures = vec![];
    for row in kind("encode") {
        let name = row["name"].as_str().unwrap();
        let drive = replay(row, 0, Tamper::None, None);
        let steps = arr(row, "steps").len();
        assert_eq!(drive.obs.len(), steps, "{name}: step count moved");
        assert_eq!(drive.repairs.len(), steps, "{name}: repair column moved");
        step_total += steps;
        for i in 0..steps {
            let got = &drive.obs[i];
            assert_eq!(
                got.len(),
                OBS_COLUMNS.len(),
                "{name}[{i}]: column set moved"
            );
            for (col, rust) in got {
                if let Some(arr) = row["obs"].get(*col).and_then(Value::as_array) {
                    let sealed = num(&arr[i]);
                    cell_total += 1;
                    if *rust != sealed {
                        failures.push(format!("{name}[{i}].{col}: rust {rust} sealed {sealed}"));
                    }
                }
            }
            let want = list(&row["repairs"][i]);
            repair_total += want.len();
            compare_repairs(name, i, want, &drive.repairs[i], &mut failures);
        }
    }
    assert!(
        failures.is_empty(),
        "flexfec sender drives differ from Go ({} of them):\n{}",
        failures.len(),
        failures[..failures.len().min(25)].join("\n")
    );
    assert_eq!(step_total, 2086, "the corpus lost a graded encoder step");
    assert_eq!(cell_total, 46_036, "the observation cell census moved");
    assert_eq!(repair_total, 675, "the corpus lost a graded repair packet");
}

#[test]
fn rust_repairs_are_independent_of_the_random_start() {
    // Go draws `uint16(rand.Uint32())` in `NewEncoder`, and every row overwrites it with its own
    // `SeedState` before forwarding media, so no column of the corpus can depend on it. Two
    // different starts must therefore give a byte-identical replay.
    let mut rows = 0;
    for row in kind("encode") {
        let name = row["name"].as_str().unwrap();
        let a = replay(row, 0, Tamper::None, None);
        let b = replay(row, 0xbeef, Tamper::None, None);
        assert_eq!(
            a.obs, b.obs,
            "{name}: the random start leaked into the state"
        );
        assert_eq!(
            a.repairs, b.repairs,
            "{name}: the random start leaked onto the wire"
        );
        rows += 1;
    }
    assert_eq!(rows, 74, "the corpus lost an encode row");
}

#[test]
fn sealed_expectations_depend_on_the_media_octets() {
    // A drive whose sealed text did not depend on its inputs would grade nothing. The control step
    // is the last one that flushed a repair, so its packet is an XOR member of that block by
    // construction and the two mutations probe different halves of the contract: the repair bytes
    // carry the payload octets, while the group state behind them keys on the timestamp.
    let mut drives = 0;
    for row in kind("encode") {
        let name = row["name"].as_str().unwrap();
        let Some(at) = arr(row, "repairs")
            .iter()
            .rposition(|s| !list(s).is_empty())
        else {
            continue;
        };
        let clean = replay(row, 0, Tamper::None, None);
        assert_eq!(
            clean.repairs[at],
            sealed_repair_wires(row, at),
            "{name}: the untampered replay already disagrees with Go"
        );
        let flipped = replay(row, 0, Tamper::Payload, Some(at));
        assert_ne!(
            flipped.repairs[at], clean.repairs[at],
            "{name}: flipping a payload octet of the protected packet left its repair bytes intact"
        );
        let shifted = replay(row, 0, Tamper::Timestamp, Some(at));
        assert_ne!(
            shifted.obs, clean.obs,
            "{name}: moving the protected packet's timestamp left every observation intact"
        );
        drives += 1;
    }
    assert_eq!(drives, 65, "the corpus lost a drive with a protected block");
}

// ------------------------------------------------------------------ scalar rows

fn params(bits_row: &Value, loss: u8, rtt_ms: i64, width: i64, height: i64) -> AdaptiveParams {
    AdaptiveParams {
        loss,
        rtt_ms,
        bitrate_kbps: bits(num(&bits_row["bitrate_kbps"])),
        frame_rate: bits(num(&bits_row["frame_rate"])),
        packets_per_frame: bits(num(&bits_row["packets_per_frame"])),
        packets_per_frame_key: bits(num(&bits_row["packets_per_frame_key"])),
        width,
        height,
    }
}

#[test]
fn adaptive_scalars_match_the_sealed_protection_port() {
    let mut failures = vec![];
    let mut cells = 0;

    for r in list(sheet("percent")) {
        let percent = num(&r["percent"]) as u32;
        let factor = num(&r["factor"]) as u8;
        cells += 2;
        if protection_factor_from_percent(percent) != factor {
            failures.push(format!(
                "percent {percent}: factor {} sealed {factor}",
                protection_factor_from_percent(percent)
            ));
        }
        if protection_factor_to_percent(factor) != num(&r["back"]) as u32 {
            failures.push(format!(
                "percent {percent}: back {} sealed {}",
                protection_factor_to_percent(factor),
                num(&r["back"])
            ));
        }
    }

    for r in list(sheet("factor-conv")) {
        let factor = num(&r["factor"]) as u8;
        cells += 2;
        if protection_factor_to_percent(factor) != num(&r["percent"]) as u32 {
            failures.push(format!("factor {factor}: percent back"));
        }
        if convert_fec_rate(factor) != num(&r["convert_fec_rate"]) as u8 {
            failures.push(format!(
                "factor {factor}: convertFECRate {} sealed {}",
                convert_fec_rate(factor),
                num(&r["convert_fec_rate"])
            ));
        }
    }

    for (i, r) in list(sheet("factors")).iter().enumerate() {
        let p = params(
            &r["bits"],
            num(&r["loss"]) as u8,
            r["rtt_ms"].as_i64().unwrap(),
            r["width"].as_i64().unwrap(),
            r["height"].as_i64().unwrap(),
        );
        let (raw_d, raw_k) = protection_factor(&p);
        let (d, k) = adaptive_protection_factors(p);
        cells += 6;
        if raw_d != num(&r["raw_delta"]) as u8 || raw_k != num(&r["raw_key"]) as u8 {
            failures.push(format!(
                "factors raw {:?} sealed {:?}",
                (raw_d, raw_k),
                (num(&r["raw_delta"]), num(&r["raw_key"]))
            ));
        }
        if d != num(&r["delta"]) as u8 || k != num(&r["key"]) as u8 {
            failures.push(format!(
                "factors {:?} sealed {:?}",
                (d, k),
                (num(&r["delta"]), num(&r["key"]))
            ));
        }
        if bit_rate_too_low_for_fec(&p) != r["too_low"].as_bool().unwrap() {
            failures.push(format!("factors too_low {:?}", &r["bits"]));
        }
        if bits_per_frame(&p) != r["bits_per_frame"].as_i64().unwrap() {
            failures.push(format!(
                "factors[{i}] bits={} w/h {}/{} sealed {} rust {}",
                r["bits"],
                r["width"],
                r["height"],
                r["bits_per_frame"].as_i64().unwrap(),
                bits_per_frame(&p)
            ));
        }
    }

    // The dense sweep is columnar with base64 answer arrays, and the nesting order is the one the
    // producer walks: loss, then rtt, then bitrate, then resolution.
    let sweep = sheet("factors-sweep");
    let losses = unbase64(sweep["losses"].as_str().unwrap());
    let rates: Vec<u64> = arr(sweep, "bitrate_kbps_bits").iter().map(num).collect();
    let rtts: Vec<i64> = arr(sweep, "rtt_ms")
        .iter()
        .map(|v| v.as_i64().unwrap())
        .collect();
    let raw_delta = unbase64(sweep["raw_delta"].as_str().unwrap());
    let raw_key = unbase64(sweep["raw_key"].as_str().unwrap());
    let delta = unbase64(sweep["delta"].as_str().unwrap());
    let key = unbase64(sweep["key"].as_str().unwrap());
    let too_low = unbase64(sweep["too_low"].as_str().unwrap());
    let mut at = 0;
    for loss in &losses {
        for rtt in &rtts {
            for rate in &rates {
                for res in arr(sweep, "resolutions") {
                    let p = AdaptiveParams {
                        loss: *loss,
                        rtt_ms: *rtt,
                        bitrate_kbps: bits(*rate),
                        frame_rate: bits(num(&sweep["frame_rate_bits"])),
                        packets_per_frame: bits(num(&sweep["packets_per_frame_bits"])),
                        packets_per_frame_key: bits(num(&sweep["packets_per_frame_key_bits"])),
                        width: res[0].as_i64().unwrap(),
                        height: res[1].as_i64().unwrap(),
                    };
                    let (rd, rk) = protection_factor(&p);
                    let (d, k) = adaptive_protection_factors(p);
                    let low = bit_rate_too_low_for_fec(&p);
                    cells += 5;
                    if [rd, rk, d, k] != [raw_delta[at], raw_key[at], delta[at], key[at]]
                        || too_low[at] != u8::from(low)
                    {
                        failures.push(format!(
                            "sweep[{at}] loss={loss} rtt={rtt} rate={rate} res={res:?}: rust {:?} sealed {:?}",
                            (rd, rk, d, k, low),
                            (raw_delta[at], raw_key[at], delta[at], key[at], too_low[at] == 1)
                        ));
                    }
                    at += 1;
                }
            }
        }
    }
    assert_eq!(at, raw_delta.len(), "the sweep cell count moved");

    for r in list(sheet("bits-per-frame")) {
        let p = params(&r["bits"], 0, 0, 704, 576);
        cells += 1;
        if bits_per_frame(&p) != r["bits_per_frame"].as_i64().unwrap() {
            failures.push(format!(
                "bpf bits={} sealed {} rust {}",
                r["bits"],
                r["bits_per_frame"].as_i64().unwrap(),
                bits_per_frame(&p)
            ));
        }
    }

    let table = sheet("table");
    let sealed = unbase64(table["rows"].as_str().unwrap());
    cells += sealed.len();
    if num(&table["len"]) as usize != FEC_RATE_TABLE_SIZE || FEC_RATE_TABLE.len() != sealed.len() {
        failures.push(format!(
            "rate table length rust {} declared {} sealed {}",
            FEC_RATE_TABLE.len(),
            FEC_RATE_TABLE_SIZE,
            sealed.len()
        ));
    } else {
        for i in 0..sealed.len() {
            if FEC_RATE_TABLE[i] != sealed[i] {
                failures.push(format!(
                    "fecRateTable[{i}]: rust {} sealed {}",
                    FEC_RATE_TABLE[i], sealed[i]
                ));
            }
        }
    }
    assert_eq!(table["sha256"].as_str().unwrap(), tohex(&sha256(&sealed)));
    // `columns` is the authored loss set the sweep reads rather than a sealed expectation: it is
    // here to prove the row/loss indexing helper agrees with the flat array Go produced.
    for row_index in 0..FEC_RATE_TABLE_SIZE / PACKET_LOSS_MAX {
        for col in arr(table, "columns") {
            let loss = num(col) as usize;
            cells += 1;
            if fec_rate_at(row_index, loss) != sealed[row_index * PACKET_LOSS_MAX + loss] {
                failures.push(format!(
                    "fec_rate_at({row_index}, {loss}) disagrees with the table"
                ));
            }
        }
    }

    let mut sets = 0;
    for set in list(sheet("coverage")) {
        let num_media = num(&set["num_media"]) as u32;
        let num_fec = num(&set["num_fec"]) as u32;
        let mut cov = ProtectionCoverage::new();
        cov.update_coverage(num_media, num_fec);
        sets += 1;
        for r in arr(set, "rows") {
            let index = num(&r["index"]) as u32;
            let covered: Vec<u32> = arr(r, "covered").iter().map(|c| num(c) as u32).collect();
            cells += 4;
            if cov.covered_by(index) != covered {
                failures.push(format!(
                    "coverage {num_media}x{num_fec}[{index}]: covered {:?} sealed {covered:?}",
                    cov.covered_by(index)
                ));
            }
            if u64::from(cov.mask1(index)) != num(&r["mask1"]) {
                failures.push(format!(
                    "coverage {num_media}x{num_fec}[{index}]: mask1 {} sealed {}",
                    cov.mask1(index),
                    num(&r["mask1"])
                ));
            }
            if u64::from(cov.mask2(index)) != num(&r["mask2"]) {
                failures.push(format!(
                    "coverage {num_media}x{num_fec}[{index}]: mask2 {} sealed {}",
                    cov.mask2(index),
                    num(&r["mask2"])
                ));
            }
            if cov.mask3(index) != num(&r["mask3"]) {
                failures.push(format!(
                    "coverage {num_media}x{num_fec}[{index}]: mask3 {:016x} sealed {num:016x}",
                    cov.mask3(index),
                    num = num(&r["mask3"])
                ));
            }
        }
    }
    assert_eq!(sets, 98, "the corpus lost a coverage set");

    assert!(
        failures.is_empty(),
        "flexfec scalars differ from Go ({} of them):\n{}",
        failures.len(),
        failures[..failures.len().min(25)].join("\n")
    );
    assert_eq!(cells, 102_250, "the scalar gate shrank");
}

#[test]
fn declared_constants_match_the_sealed_declarations() {
    let c = sheet("constants");
    let mut handled = 0;
    for (name, want) in c["ints"].as_object().unwrap() {
        let got: i64 = match name.as_str() {
            "MaxProtectionPercent" => i64::from(MAX_PROTECTION_PERCENT),
            "MaxMediaPacketsPerGroup" => MAX_MEDIA_PACKETS_PER_GROUP as i64,
            "maxEncoderGroupAgeNs" => MAX_ENCODER_GROUP_AGE_NS,
            "overheadUpdateIntervalNs" => OVERHEAD_UPDATE_INTERVAL_NS,
            "maxEncoderMediaPacketSize" => MAX_ENCODER_MEDIA_PACKET_SIZE as i64,
            "InvalidLayer" => i64::from(INVALID_LAYER),
            "minRateWindowNs" => MIN_RATE_WINDOW_NS,
            "packetLossMax" => PACKET_LOSS_MAX as i64,
            "fecRateTableSize" => FEC_RATE_TABLE_SIZE as i64,
            "adaptiveNumLayers" => ADAPTIVE_NUM_LAYERS,
            "adaptiveMaxPayloadSize" => ADAPTIVE_MAX_PAYLOAD_SIZE as i64,
            "adaptiveDefaultWidth" => ADAPTIVE_DEFAULT_WIDTH,
            "adaptiveDefaultHeight" => ADAPTIVE_DEFAULT_HEIGHT,
            "lowRttNackMs" => LOW_RTT_NACK_MS,
            "maxRttTurnOffFecMs" => MAX_RTT_TURN_OFF_FEC_MS,
            "maxBytesPerFrameForFec" => MAX_BYTES_PER_FRAME_FOR_FEC,
            "maxBytesPerFrameForFecLow" => MAX_BYTES_PER_FRAME_FOR_FEC_LOW,
            "maxBytesPerFrameForFecHigh" => MAX_BYTES_PER_FRAME_FOR_FEC_HIGH,
            "lossPrHistorySize" => LOSS_PR_HISTORY_SIZE as i64,
            "lossPrShortFilterWinMs" => LOSS_PR_SHORT_FILTER_WIN_MS,
            "minLossSamplePackets" => MIN_LOSS_SAMPLE_PACKETS,
            "maxLossSampleSequenceJump" => MAX_LOSS_SAMPLE_SEQUENCE_JUMP,
            "maxMediaPacketSize" => MAX_MEDIA_PACKET_SIZE as i64,
            "maxProtectedPackets" => MAX_PROTECTED_PACKETS as i64,
            "fecMask0Bits" => i64::from(FEC_MASK0_BITS),
            "fecMask1Bits" => i64::from(FEC_MASK1_BITS),
            "fecMask2Bits" => i64::from(FEC_MASK2_BITS),
            "pionBaseFec03HeaderSize" => BASE_FEC03_HEADER_SIZE as i64,
            "pionMaxMediaPackets" => i64::from(MAX_MEDIA_PACKETS),
            "pionMaxFecPackets" => MAX_FEC_PACKETS as i64,
            // A new sealed constant needs a Rust counterpart before this gate widens.
            other => panic!("no Rust claim for the sealed constant {other}"),
        };
        assert_eq!(got, want.as_i64().unwrap(), "constant {name}");
        handled += 1;
    }
    assert_eq!(handled, 30, "the sealed constant map moved");
    for (name, want) in c["floats"].as_object().unwrap() {
        let got = match name.as_str() {
            "packetsPerFrameAlpha" => PACKETS_PER_FRAME_ALPHA.to_bits(),
            "expFilterValueUndefined" => EXP_FILTER_VALUE_UNDEFINED.to_bits(),
            other => panic!("no Rust claim for the sealed float {other}"),
        };
        assert_eq!(got, num(want), "float constant {name}");
    }
    for (mode, want) in [
        ("disabled", ProtectionMode::Disabled),
        ("adaptive", ProtectionMode::Adaptive),
        ("fixed", ProtectionMode::Fixed),
        ("minimum", ProtectionMode::Minimum),
    ] {
        assert_eq!(num(&c["modes"][mode]), want.as_i32() as u64, "mode {mode}");
    }
    assert_eq!(
        num(&c["strings"]["disabled"]),
        ProtectionMode::Disabled.to_string().len() as u64
    );
}

// ------------------------------------------------------------------ private filters

#[test]
fn loss_and_exp_filters_match_the_sealed_state() {
    let mut failures = vec![];
    let mut steps = 0;
    for case in list(sheet("lossfilter")) {
        let name = case["name"].as_str().unwrap();
        let mut f = LossFilter::new();
        for (i, st) in arr(case, "steps").iter().enumerate() {
            let loss = f.filtered_loss(st["now_ms"].as_i64().unwrap(), num(&st["sample"]) as u8);
            let (losses, times, short_max) = f.state();
            steps += 1;
            if loss != num(&st["loss"]) as u8
                || u64::from(short_max) != num(&st["state"]["short_max"])
            {
                failures.push(format!(
                    "lossfilter {name}[{i}]: rust loss={loss} short_max={short_max} sealed loss={} short_max={}",
                    num(&st["loss"]),
                    num(&st["state"]["short_max"])
                ));
            }
            let want_times: Vec<i64> = arr(&st["state"], "times")
                .iter()
                .map(|t| t.as_i64().unwrap())
                .collect();
            if times != want_times.as_slice() {
                failures.push(format!(
                    "lossfilter {name}[{i}]: times {times:?} sealed {want_times:?}"
                ));
            }
            let want_losses = unbase64(st["state"]["losses"].as_str().unwrap());
            if losses != want_losses.as_slice() {
                failures.push(format!(
                    "lossfilter {name}[{i}]: losses {losses:?} sealed {want_losses:?}"
                ));
            }
        }
    }

    for case in list(sheet("expfilter")) {
        let mut f = ExpFilter::new(bits(num(&case["alpha_bits"])));
        for (i, s) in arr(case, "samples").iter().enumerate() {
            f.apply(bits(num(&s["exp_bits"])), bits(num(&s["sample_bits"])));
            steps += 1;
            if f.filtered.to_bits() != num(&s["filtered_bits"])
                || f.alpha.to_bits() != num(&s["alpha_bits"])
            {
                failures.push(format!(
                    "expfilter alpha={:016x}[{i}]: rust {:016x} sealed {:016x}",
                    num(&case["alpha_bits"]),
                    f.filtered.to_bits(),
                    num(&s["filtered_bits"])
                ));
            }
        }
    }

    for case in list(sheet("lossagg")) {
        let name = case["name"].as_str().unwrap();
        let mut agg = LossAggregator::default();
        for (i, st) in arr(case, "steps").iter().enumerate() {
            let got = agg.update(num(&st["seq"]) as u32, num(&st["total_lost"]) as u32);
            steps += 1;
            let sealed = if st["ok"].as_bool().unwrap() {
                Some(num(&st["fraction"]) as u8)
            } else {
                None
            };
            if got != sealed {
                failures.push(format!(
                    "lossagg {name}[{i}]: rust {got:?} sealed {sealed:?}"
                ));
            }
        }
    }

    assert!(
        failures.is_empty(),
        "flexfec filter state differs from Go ({} of them):\n{}",
        failures.len(),
        failures[..failures.len().min(25)].join("\n")
    );
    assert_eq!(steps, 111, "the filter gate shrank");
}

// ------------------------------------------------------------------ pinned math

#[test]
fn go_pow_matches_the_pinned_toolchain_word_for_word() {
    let mut rows = 0;
    let mut kinds: HashMap<&str, usize> = HashMap::new();
    let mut libm_differs = 0;
    let mut failures = vec![];
    for line in POWPROBE.lines() {
        let f: Vec<&str> = line.split_whitespace().collect();
        assert_eq!(f.len(), 4, "malformed probe row: {line}");
        let x = bits(u64::from_str_radix(f[1], 16).unwrap());
        let y = bits(u64::from_str_radix(f[2], 16).unwrap());
        let want = u64::from_str_radix(f[3], 16).unwrap();
        let got = go_pow(x, y);
        rows += 1;
        *kinds.entry(f[0]).or_default() += 1;
        if f[0] == "resoln32" {
            // The row pins the float32 word of the reciprocal, which is what indexes the table row.
            let r = 1.0f32 / (got as f32);
            if u64::from(r.to_bits()) != want {
                failures.push(format!("{line}: rust {:08x}", r.to_bits()));
            }
        } else {
            if got.to_bits() != want {
                failures.push(format!("{line}: rust {:016x}", got.to_bits()));
            }
            if f64::powf(x, y).to_bits() != want {
                libm_differs += 1;
            }
        }
    }
    assert!(
        failures.is_empty(),
        "go_pow disagrees with the pinned toolchain on {} of {rows} rows:\n{}",
        failures.len(),
        failures[..failures.len().min(15)].join("\n")
    );
    assert_eq!(rows, 7531, "the pinned math probe table moved");
    for (kind, want) in [
        ("alpha", 7253),
        ("alpha-edge", 192),
        ("resoln", 18),
        ("resoln32", 18),
        ("special", 50),
    ] {
        assert_eq!(
            kinds.get(kind).copied().unwrap_or(0),
            want,
            "probe kind {kind}"
        );
    }
    // The reason the port exists: this machine's libm is not Go's `pow`. Measured on the sealing host
    // (macOS 27.2, arm64) 7248 of the 7513 graded rows disagree, some by hundreds of ulps, and the
    // divergence includes the exponent the sealed drive actually reaches. The census is deliberately
    // not pinned to the exact count: it belongs to the host C library, so the gate requires the
    // majority of the probe to diverge plus the one documented word, which is what a libm-backed
    // `go_pow` would fail.
    assert!(
        libm_differs * 2 > rows,
        "libm agrees with the pinned toolchain on {} of {rows} probe rows, so go_pow is not \
         independent of the host libm any more",
        rows - libm_differs
    );
    assert_ne!(f64::powf(0.9999, 3.0).to_bits(), 0x3fef_fd8a_ead4_fd55);
    assert_eq!(go_pow(0.9999, 3.0).to_bits(), 0x3fef_fd8a_ead4_fd55);
}

// ------------------------------------------------------------------ roundtrip leg

/// One arrival pass of `verifyRow`: all media, then the repairs generated from them, with the
/// withheld sequence numbers absent from the store the way `buffer_base.go:1086-1101` refuses an
/// entry that never arrived.
struct Pass {
    order: Vec<u16>,
    stats: crate::flexfec::FecStats,
    errors: Vec<String>,
    /// Go's `differed`: some recovery moved the wire at all, before the declared clearing.
    differed: bool,
}

fn roundtrip_pass(
    name: &str,
    fec_ssrc: u32,
    media_ssrc: u32,
    media: &[Vec<u8>],
    drops: &[u16],
    repairs: &[Vec<u8>],
    mutable: &[u8],
) -> Pass {
    let dropped: HashSet<u16> = drops.iter().copied().collect();
    // Go keeps two maps: `bySeq` holds every original for grading, while the decoder's own store is
    // refused the withheld sequence numbers, which is what makes a repair genuinely recoverable.
    let mut store: HashMap<u16, Vec<u8>> = HashMap::new();
    let mut originals: HashMap<u16, Vec<u8>> = HashMap::new();
    for raw in media {
        originals.insert(seq_of(raw), raw.clone());
        if !dropped.contains(&seq_of(raw)) {
            store.insert(seq_of(raw), raw.clone());
        }
    }
    let mut dec = FlexFecDecoder::new(fec_ssrc, media_ssrc, mutable.iter().copied());
    let mut order = Vec::new();
    let mut errors = Vec::new();
    let mut differed = false;
    let mut feed = |raw: &Vec<u8>, is_repair: bool, dec: &mut FlexFecDecoder| {
        let Some((header, payload)) = split_wire(raw) else {
            if is_repair {
                errors.push(format!("{name}: repair packet would not parse"));
            }
            return;
        };
        let recs = dec.decode_fec(header, payload, &mut store);
        for rec in recs {
            let got = rec.wire();
            order.push(rec.seq);
            let want = match originals.get(&rec.seq) {
                Some(w) => w.clone(),
                None => {
                    errors.push(format!("{name}: recovered unknown seq {}", rec.seq));
                    continue;
                }
            };
            if mutable.is_empty() {
                if got != *want {
                    errors.push(format!(
                        "{name}: seq {} recovered with different bytes: rust {} sealed {}",
                        rec.seq,
                        tohex(&got),
                        tohex(&want)
                    ));
                }
            } else {
                if got != *want {
                    differed = true;
                }
                let (mut a, mut b) = (got.clone(), want.clone());
                zero_extensions(&mut a, mutable);
                zero_extensions(&mut b, mutable);
                if a != b {
                    errors.push(format!(
                        "{name}: seq {} recovered with bytes that differ outside the mutable extensions",
                        rec.seq
                    ));
                }
            }
        }
    };
    for raw in media {
        if !dropped.contains(&seq_of(raw)) {
            feed(raw, false, &mut dec);
        }
    }
    for raw in repairs {
        feed(raw, true, &mut dec);
    }
    for seq in drops {
        if !order.contains(seq) {
            errors.push(format!("{name}: seq {seq} was never recovered"));
        }
    }
    Pass {
        order,
        stats: dec.stats(),
        errors,
        differed,
    }
}

#[test]
fn sealed_repairs_recover_through_the_rust_decoder() {
    let mut checked = 0;
    let mut failures = vec![];
    let mut erasing = 0;
    let encodes = kind("encode");
    for rt in kind("roundtrip") {
        let name = rt["name"].as_str().unwrap();
        let row = encodes
            .iter()
            .find(|e| e["name"] == name)
            .unwrap_or_else(|| panic!("{name}: no encode row behind the roundtrip row"));
        let media: Vec<Vec<u8>> = arr(row, "steps")
            .iter()
            .filter(|s| s["kind"] == "media")
            .map(|s| media_wire(&s["media"]))
            .collect();
        let repairs: Vec<Vec<u8>> = arr(row, "repairs")
            .iter()
            .flat_map(|l| list(l).iter())
            .map(|r| unhex(r["wire"].as_str().unwrap()))
            .collect();
        let drops: Vec<u16> = arr(rt, "expected").iter().map(|d| num(d) as u16).collect();
        let fec_ssrc = row["fec_ssrc"].as_u64().unwrap() as u32;
        let media_ssrc = row["media_ssrc"].as_u64().unwrap() as u32;
        // The producer declares extension ids 3 and 5 mutable for every row, so the masked pass is
        // the one that reports `mask_erases`; the unmasked pass has to reproduce the original bytes.
        let masked = roundtrip_pass(
            name,
            fec_ssrc,
            media_ssrc,
            &media,
            &drops,
            &repairs,
            &[3, 5],
        );
        let unmasked = roundtrip_pass(name, fec_ssrc, media_ssrc, &media, &drops, &repairs, &[]);
        let want_stats = |s: &Value| {
            (
                num(&s["fec_packets_received"]),
                num(&s["fec_bytes_received"]),
                num(&s["fec_packets_discarded"]),
                num(&s["packets_recovered"]),
            )
        };
        let stats = |p: &Pass| {
            (
                p.stats.fec_packets_received,
                p.stats.fec_bytes_received,
                p.stats.fec_packets_discarded,
                p.stats.packets_recovered,
            )
        };
        let want_order: Vec<u16> = arr(rt, "order").iter().map(|o| num(o) as u16).collect();
        checked += 1;
        if masked.order != want_order {
            failures.push(format!(
                "{name}: recovery order {:?} sealed {want_order:?}",
                masked.order
            ));
        }
        if stats(&masked) != want_stats(&rt["stats"]) {
            failures.push(format!(
                "{name}: masked stats {:?} sealed {:?}",
                stats(&masked),
                want_stats(&rt["stats"])
            ));
        }
        if stats(&unmasked) != want_stats(&rt["stats_unmasked"]) {
            failures.push(format!(
                "{name}: unmasked stats {:?} sealed {:?}",
                stats(&unmasked),
                want_stats(&rt["stats_unmasked"])
            ));
        }
        if masked.differed != rt["mask_erases"].as_bool().unwrap() {
            failures.push(format!(
                "{name}: mask_erases rust {} sealed {}",
                masked.differed,
                rt["mask_erases"].as_bool().unwrap()
            ));
        }
        if masked.differed {
            erasing += 1;
        }
        // `verifyRow` composes one verdict out of both passes: the masked pass's own complaints, the
        // unmasked pass's prefixed with `unmasked: `, and a disagreement check that the declared
        // clearing never changes how many times a sequence number comes back. Rebuilding that verdict
        // and matching Go's is the whole claim, so a recovery that silently stops happening in one of
        // the two passes cannot pass.
        let mut verdict = masked.errors.clone();
        for e in &unmasked.errors {
            verdict.push(format!("unmasked: {e}"));
        }
        let mut seen: HashMap<u16, usize> = HashMap::new();
        for s in &masked.order {
            *seen.entry(*s).or_default() += 1;
        }
        let mut raw_seen: HashMap<u16, usize> = HashMap::new();
        for s in &unmasked.order {
            *raw_seen.entry(*s).or_default() += 1;
        }
        for (s, n) in &raw_seen {
            if seen.get(s).copied().unwrap_or(0) != *n {
                verdict.push(format!(
                    "masking disagreement on seq {s}: {} vs {n} recoveries",
                    seen.get(s).copied().unwrap_or(0)
                ));
            }
        }
        let missing: Vec<u16> = drops
            .iter()
            .copied()
            .filter(|s| seen.get(s).copied().unwrap_or(0) == 0)
            .collect();
        if missing
            != rt["missing"]
                .as_array()
                .map(|a| a.iter().map(|m| num(m) as u16).collect::<Vec<u16>>())
                .unwrap_or_default()
        {
            failures.push(format!(
                "{name}: missing {missing:?} sealed {:?}",
                rt["missing"]
            ));
        }
        let sealed_errors: Vec<String> = rt["errors"]
            .as_array()
            .map(|a| a.iter().map(|e| e.as_str().unwrap().to_string()).collect())
            .unwrap_or_default();
        if verdict != sealed_errors || rt["ok"].as_bool().unwrap() != verdict.is_empty() {
            failures.push(format!(
                "{name}: rust verdict {verdict:?} ok {} sealed {sealed_errors:?} ok {}",
                verdict.is_empty(),
                rt["ok"].as_bool().unwrap()
            ));
        }
    }
    assert_eq!(checked, 59, "the corpus lost a roundtrip row");
    assert_eq!(
        erasing, 23,
        "the corpus lost a row whose extensions the decoder erases"
    );
    assert!(
        failures.is_empty(),
        "flexfec roundtrip differs from Go ({} of them):\n{}",
        failures.len(),
        failures[..failures.len().min(15)].join("\n")
    );
}

/// The oracle's second leg: `-mode=verify` reads these rows and grades the *Rust* repair packets
/// with the sealed Go decoder, so a Rust repair is accepted by Go's receiver rather than being only
/// equal to Go's sender output. From a fresh stage:
///
/// ```text
/// FLEXFEC_VERIFY_OUT=$PWD/rust-repairs.jsonl cargo test -p rtc-media --lib flexfec_encode -- --ignored
/// GOFLAGS=-mod=mod GOTOOLCHAIN=local GOPROXY=off go run . -mode=verify -in rust-repairs.jsonl
/// ```
#[test]
#[ignore = "writes FLEXFEC_VERIFY_OUT for the sealed Go decoder leg"]
fn rust_repair_rows_for_the_go_verify_leg() {
    use std::io::Write;
    let path = std::env::var_os("FLEXFEC_VERIFY_OUT").expect("FLEXFEC_VERIFY_OUT");
    let mut out = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
        .unwrap();
    let mut rows = 0;
    let encodes = kind("encode");
    for rt in kind("roundtrip") {
        let name = rt["name"].as_str().unwrap();
        let row = encodes.iter().find(|e| e["name"] == name).unwrap();
        let media: Vec<String> = arr(row, "steps")
            .iter()
            .filter(|s| s["kind"] == "media")
            .map(|s| tohex(&media_wire(&s["media"])))
            .collect();
        let drive = replay(row, 0, Tamper::None, None);
        let repairs: Vec<String> = drive.repairs.iter().flatten().map(|r| tohex(r)).collect();
        let sealed: Vec<String> = arr(row, "repairs")
            .iter()
            .flat_map(|l| list(l).iter())
            .map(|r| r["wire"].as_str().unwrap().to_string())
            .collect();
        assert_eq!(
            repairs, sealed,
            "{name}: Rust did not reproduce the sealed repairs"
        );
        let drops: Vec<u16> = arr(rt, "expected").iter().map(|d| num(d) as u16).collect();
        writeln!(
            out,
            "{}",
            serde_json::json!({
                "name": name,
                "media_ssrc": num(&row["media_ssrc"]),
                "fec_ssrc": num(&row["fec_ssrc"]),
                "fec_pt": num(&row["fec_pt"]),
                "mutable_ext_ids": [3, 5],
                "media_wire": media,
                "drops": drops,
                "repair_wire": repairs,
            })
        )
        .unwrap();
        rows += 1;
    }
    out.sync_all().unwrap();
    assert_eq!(rows, 59);
}
