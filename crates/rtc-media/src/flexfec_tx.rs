// Copyright 2023 LiveKit, Inc.
// SPDX-License-Identifier: Apache-2.0
//! Port of the sealed v1.14.1 **sender** side of `pkg/sfu/flexfec`:
//! `protection.go` (libwebrtc's `VCMFecMethod`/`VCMLossProtectionLogic`), `encoder.go`
//! (the LiveKit `Encoder` and its `adaptiveState`), `loss_aggregator.go`, and the
//! `FlexEncoder03`/`ProtectionCoverage` pair of `github.com/pion/interceptor@v0.1.51`
//! that `encoder.go` drives.
//!
//! Upstream pins every expected value in
//! [`tests/oracles/flexfec-03-encode`](file:///Users/brian/projects/livekit/livekit-rs/tests/oracles/flexfec-03-encode/vectors.jsonl);
//! the graded replay lives in [`regression/flexfec_encode`](file:///Users/brian/projects/livekit/livekit-rs/crates/rtc-media/src/regression/flexfec_encode.rs),
//! so nothing here is derived from a re-reading of the RFC — each constant cites the
//! Go line it came from.
//!
//! Three things a casual port gets wrong, and how this file handles them:
//!
//! * **`math.Pow`.** Two call sites, and only one of them is host-independent. The
//!   resolution factor raises a *float32* to `0.3`, so the rounding into float32 hides
//!   any libm difference; the exponential packets-per-frame filter raises the constant
//!   `0.9999` to a millisecond count, where macOS libm lands one ulp away from Go's
//!   pure-Go `pow` on 3 of the first 4 integer exponents. An ulp of that filter is an
//!   ulp of `packetsPerFrameKey / packetsPerFrameDelta`, which is the key-frame rate
//!   boost index. So [`go_pow`] ports Go's `pow` — including the arm64 `Exp` and the
//!   pure-Go `Log` it calls, both already sealed and graded in
//!   [`send_side_bwe::traffic`](file:///Users/brian/projects/livekit/livekit-rs/crates/rtc-media/src/send_side_bwe/traffic.rs)
//!   — and the replay of `powprobe.txt` grades it word for word.
//! * **float32 arithmetic.** `protectionFactor` computes the spatial size ratio and the
//!   effective rate in float32 (`protection.go:169-181`). Promoting those to `f64`
//!   changes `rateIndexTable`, which is a table *row index*: a wrong row, not a slightly
//!   wrong number. Every float32 site below is marked and uses `f32` operators.
//! * **`int` is 64 bits.** `bitsPerFrame` returns a Go `int` and `1000 * bitsPerFrame / 8`
//!   is done in that width; the port uses `i64` so the saturating clamps land on the same
//!   values.
//!
//! Concurrency: Go guards the encoder with a mutex because the pacer writes from
//! concurrent pass-through goroutines while the allocator reads the overhead atomics.
//! The Rust engine owns one encoder per subscribed track on a single execution
//! strand, so the state is plain fields behind `&mut self` and the three allocator-facing
//! reads ([`FecEncoder::overhead`]) are snapshots taken by the owner.

// reason: the sender is landed in one batch — the graded replay of
// `tests/oracles/flexfec-03-encode/vectors.jsonl` is the first consumer, the subscriber
// encode path the second. Items still unused after both are removed rather than kept
// allowed.
#![allow(dead_code)]

use crate::flexfec_rate_table::{FEC_RATE_TABLE, FEC_RATE_TABLE_SIZE, fec_rate_at};

/// Match protocol/utils/mono.UnixNano. Anchor once so clock corrections
/// cannot age a repair group or stretch the loss and overhead windows.
pub(crate) fn now_ns() -> i64 {
    use std::sync::LazyLock;
    use std::time::Instant;

    static EPOCH: LazyLock<(Instant, i64)> =
        LazyLock::new(|| (Instant::now(), rtc_core::util::unix_ns()));
    let (origin, unix_ns) = *EPOCH;
    unix_ns.saturating_add(origin.elapsed().as_nanos() as i64)
}

// ------------------------------------------------------------------ constants

/// Go: `MaxProtectionPercent` (encoder.go:31).
pub(crate) const MAX_PROTECTION_PERCENT: u32 = 100;
/// Go: `MaxMediaPacketsPerGroup` (encoder.go:34) — libwebrtc protects at most 48 media
/// packets in one block.
pub(crate) const MAX_MEDIA_PACKETS_PER_GROUP: usize = 48;
/// Go: `maxEncoderGroupAge` (encoder.go:35), in nanoseconds.
pub(crate) const MAX_ENCODER_GROUP_AGE_NS: i64 = 200_000_000;
/// Go: `overheadUpdateInterval` (encoder.go:36), in nanoseconds.
pub(crate) const OVERHEAD_UPDATE_INTERVAL_NS: i64 = 1_000_000_000;
/// Go: `maxEncoderMediaPacketSize` (encoder.go:39) =
/// `maxMediaPacketSize - BaseFec03HeaderSize - 12 - 16`, i.e. the outer RTP header and
/// up to 16 bytes of AST/TWCC extensions are reserved on top of the three FEC masks.
pub(crate) const MAX_ENCODER_MEDIA_PACKET_SIZE: usize =
    MAX_MEDIA_PACKET_SIZE - BASE_FEC03_HEADER_SIZE - 12 - 16;
/// Go: `InvalidLayer` (encoder.go:265).
pub(crate) const INVALID_LAYER: i32 = -1;
/// Go: `fecOverheadNotifyThreshold` (downtrack_fec.go:112) — a repair overhead only re-runs
/// allocation once it moved by this many percentage points, so a per-second measurement cannot
/// flip layers near a capacity boundary.
pub(crate) const FEC_OVERHEAD_NOTIFY_THRESHOLD: u32 = 5;

/// Go: `packetLossMax` (protection.go:83) — the number of table columns.
pub(crate) const PACKET_LOSS_MAX: usize = 129;
/// Go: `adaptiveNumLayers` (protection.go:88). The SFU protects every forwarded frame, so
/// all temporal layers count as one; the `< 3` test in `bitRateTooLowForFec` is therefore
/// always true and kept for the citation.
pub(crate) const ADAPTIVE_NUM_LAYERS: i64 = 1;
/// Go: `adaptiveMaxPayloadSize` (protection.go:90, `VCMProtectionMethod::_maxPayloadSize`).
pub(crate) const ADAPTIVE_MAX_PAYLOAD_SIZE: f64 = 1460.0;
/// Go: `adaptiveDefaultWidth`/`adaptiveDefaultHeight` (protection.go:92-93).
pub(crate) const ADAPTIVE_DEFAULT_WIDTH: i64 = 704;
pub(crate) const ADAPTIVE_DEFAULT_HEIGHT: i64 = 576;
/// Go: `lowRttNackMs` (protection.go:96, `kLowRttNackMs`).
pub(crate) const LOW_RTT_NACK_MS: i64 = 20;
/// Go: `maxRttTurnOffFecMs` (protection.go:98).
pub(crate) const MAX_RTT_TURN_OFF_FEC_MS: i64 = 200;
/// Go: the bytes-per-frame thresholds of protection.go:101-103.
pub(crate) const MAX_BYTES_PER_FRAME_FOR_FEC: i64 = 700;
pub(crate) const MAX_BYTES_PER_FRAME_FOR_FEC_LOW: i64 = 400;
pub(crate) const MAX_BYTES_PER_FRAME_FOR_FEC_HIGH: i64 = 1000;
/// Go: `lossPrHistorySize`/`lossPrShortFilterWinMs` (protection.go:106-107).
pub(crate) const LOSS_PR_HISTORY_SIZE: usize = 10;
pub(crate) const LOSS_PR_SHORT_FILTER_WIN_MS: i64 = 1000;
/// Go: `packetsPerFrameAlpha` (protection.go:108).
pub(crate) const PACKETS_PER_FRAME_ALPHA: f64 = 0.9999;
/// Go: `expFilterValueUndefined` (protection.go:109).
pub(crate) const EXP_FILTER_VALUE_UNDEFINED: f64 = -1.0;
/// Go: `minRateWindow` (encoder.go:447), in nanoseconds.
pub(crate) const MIN_RATE_WINDOW_NS: i64 = 500_000_000;

/// Go: `maxMediaPacketSize` (decoder.go:64, the package const `encoder.go:39` reserves
/// from). Restated rather than imported from the receive-side port so the sender keeps its
/// own citations.
pub(crate) const MAX_MEDIA_PACKET_SIZE: usize = 1500;
/// The fixed RTP header before the CSRC list, i.e. `pion/rtp.Header` at `csrcOffset = 12`.
pub(crate) const BASE_RTP_HEADER_SIZE: usize = 12;
/// `pion/rtp.ExtensionProfileOneByte` and `ExtensionProfileTwoByte` (packet.go:59-64). The
/// two-byte profile is 0x1000, not RFC 8285's 0xABAC, and the corpus is built under pion's
/// value.
pub(crate) const EXTENSION_PROFILE_ONE_BYTE: u16 = 0xBEDE;
pub(crate) const EXTENSION_PROFILE_TWO_BYTE: u16 = 0x1000;

/// Go: `pionflexfec.BaseFec03HeaderSize` (flexfec_encoder_03.go:17).
pub(crate) const BASE_FEC03_HEADER_SIZE: usize = 20;
/// Go: `MaxMediaPackets`/`MaxFecPackets` (flexfec_coverage.go:13-14) — the span the three
/// packet masks represent is 15 + 31 + 63 = 109 bits, plus the RFC's own limit of 110.
pub(crate) const MAX_MEDIA_PACKETS: u32 = 110;
pub(crate) const MAX_FEC_PACKETS: usize = 110;
/// Go: `NewFlexEncoder03` seeds `fecBaseSn` at 1000 (flexfec_encoder_03.go:55) and
/// `encodeFlexFecPacket` stamps `Timestamp: 54243243` (flexfec_encoder_03.go:232). Both are
/// overwritten by LiveKit (encoder.go:217-223) before the packet reaches a peer, so the
/// repair stream is indistinguishable from a media stream in either field; only the base
/// sequence number has an observable port site, as the counter below.
const PION_FEC_BASE_SN: u16 = 1000;

/// Go: `minLossSamplePackets` (loss_aggregator.go:19, libwebrtc's `kLimitNumPackets`).
pub(crate) const MIN_LOSS_SAMPLE_PACKETS: i64 = 20;
/// Go: `maxLossSampleSequenceJump` (loss_aggregator.go:23).
pub(crate) const MAX_LOSS_SAMPLE_SEQUENCE_JUMP: i64 = 1 << 15;

// ------------------------------------------------------------------ protection mode

/// Go: `ProtectionMode` (protection.go:23), the libwebrtc `RtpFecProtection::Mode` mirror.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
#[repr(i32)]
pub(crate) enum ProtectionMode {
    Disabled = 0,
    Adaptive = 1,
    Fixed = 2,
    Minimum = 3,
}

impl ProtectionMode {
    /// Go's `ProtectionMode(s.Mode)` conversion accepts any `int`; `SetProtection` then
    /// normalises anything outside `Disabled..Minimum` to the zero value (encoder.go:235).
    pub(crate) fn from_i32(v: i32) -> Self {
        match v {
            0 => Self::Disabled,
            1 => Self::Adaptive,
            2 => Self::Fixed,
            3 => Self::Minimum,
            _ => Self::Disabled,
        }
    }

    pub(crate) fn as_i32(self) -> i32 {
        self as i32
    }
}

impl std::fmt::Display for ProtectionMode {
    /// Go: `ProtectionMode.String` (protection.go:37-50). The `unknown` arm is reachable
    /// only through a converted out-of-range value, which `SetProtection` refuses.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            Self::Disabled => "disabled",
            Self::Adaptive => "adaptive",
            Self::Fixed => "fixed",
            Self::Minimum => "minimum",
        })
    }
}

/// Go: `Protection` (protection.go:53-58).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Protection {
    pub(crate) mode: ProtectionMode,
    /// The Q8 repair-to-media packet ratio used by `Fixed` and `Minimum` for both delta and
    /// key frames; ignored otherwise, and *cleared* by `SetProtection` otherwise.
    pub(crate) factor: u8,
}

impl Default for Protection {
    fn default() -> Self {
        Self {
            mode: ProtectionMode::Disabled,
            factor: 0,
        }
    }
}

impl Protection {
    /// Go: `Protection.usesAdaptive` (protection.go:60-62).
    pub(crate) fn uses_adaptive(self) -> bool {
        matches!(
            self.mode,
            ProtectionMode::Adaptive | ProtectionMode::Minimum
        )
    }
}

/// Go: `ProtectionFactorFromPercent` (protection.go:67-69). Truncating, which is why the
/// publish presets are 38/63/89 for 15/25/35 %.
pub(crate) fn protection_factor_from_percent(percent: u32) -> u8 {
    let p = percent.min(MAX_PROTECTION_PERCENT);
    (p * 255 / 100) as u8
}

/// Go: `protectionFactorToPercent` (protection.go:73-75). Rounds to nearest so a
/// percent → factor → percent round trip is stable.
pub(crate) fn protection_factor_to_percent(factor: u8) -> u32 {
    (u32::from(factor) * 100 + 127) / 255
}

// ------------------------------------------------------------------ pinned Go math

/// `math.NaN()`'s word, which Go's arithmetic propagates: payload 1, not the architecture
/// default quiet NaN. Shared with the traffic-stat port for the same reason.
pub(crate) use crate::send_side_bwe::traffic::GO_NAN;

/// `math.Trunc` as Go computes it (`floor.go:69-84`): keep the top `12+e` mantissa bits.
/// Written as the bit surgery rather than `f64::trunc` so a NaN keeps the payload Go's
/// arm64 `FRINTZ` leaves on it.
fn go_trunc(x: f64) -> f64 {
    if x.abs() < 1.0 {
        return 0.0f64.copysign(x);
    }
    let mut b = x.to_bits();
    let e = ((b >> 52) & 0x7ff) as i32 - 1023;
    if e < 64 - 12 {
        b &= !((1u64 << (64 - 12 - e)) - 1);
    }
    f64::from_bits(b)
}

/// `math.Modf` (`modf.go:18-21`): the integer and fractional parts, both signed like `f`.
fn go_modf(f: f64) -> (f64, f64) {
    let i = go_trunc(f);
    (i, (f - i).copysign(f))
}

/// `math.Ldexp` (`ldexp.go:27-59`), the inverse of the `go_frexp` the traffic port sealed.
fn go_ldexp(frac: f64, exp: i32) -> f64 {
    if frac == 0.0 || frac.is_infinite() || frac.is_nan() {
        return frac; // including -0
    }
    let (frac, e) = crate::send_side_bwe::traffic::go_normalize(frac);
    let mut exp = exp + e;
    let mut x = frac.to_bits();
    exp += ((x >> 52) & 0x7ff) as i32 - 1023;
    if exp < -1075 {
        return 0.0f64.copysign(frac);
    }
    if exp > 1023 {
        return if frac < 0.0 {
            f64::NEG_INFINITY
        } else {
            f64::INFINITY
        };
    }
    let mut m = 1.0f64;
    if exp < -1022 {
        exp += 53;
        m = 1.0 / (1i64 << 53) as f64;
    }
    x &= !(0x7ffu64 << 52);
    x |= ((exp + 1023) as u64) << 52;
    m * f64::from_bits(x)
}

/// `math.isOddInt` (`pow.go:7-19`). The `1 << 53` guard is load-bearing: without it the
/// `int64` conversion truncates differently on arm64 (Go issue 57465).
fn go_is_odd_int(x: f64) -> bool {
    if x.abs() >= (1u64 << 53) as f64 {
        return false;
    }
    let (xi, xf) = go_modf(x);
    xf == 0.0 && (xi as i64) & 1 == 1
}

/// `math.Sqrt` (`sqrt.go:78-86`): the compiler may use the hardware root, which is
/// correctly rounded and agrees with `f64::sqrt`; only the NaN *word* needs pinning.
fn go_sqrt(x: f64) -> f64 {
    if x == 0.0 || x.is_nan() || x == f64::INFINITY {
        return x;
    }
    if x < 0.0 {
        return GO_SQRT_NAN;
    }
    x.sqrt()
}

/// The word `math.Sqrt` answers for a negative operand on arm64, where `sqrt.go:85` takes the
/// hardware path and `FSQRT` yields the *default* NaN. Its payload is 0, unlike [`GO_NAN`]'s 1, and
/// `pow.go:96` routes `Pow(x, 0.5)` and `Pow(x, -0.5)` through it, so the two are observably
/// different results.
const GO_SQRT_NAN: f64 = f64::from_bits(0x7ff8_0000_0000_0000);

/// `math.Pow` as the pinned toolchain computes it. `math/stubs.go:126` sets
/// `haveArchPow = false` for every architecture but s390x, so `pow` (`math/pow.go:55-166`)
/// is the whole function: the special-case ladder, then `Exp(yf * Log(x))` for the
/// fractional part and an exact squaring loop for the integer part. `Exp` is arm64
/// assembly and `Log` is the pure-Go fdlibm transcription on this architecture, which is
/// why the two are reused rather than re-derived.
pub(crate) fn go_pow(x: f64, y: f64) -> f64 {
    // pow.go:56-99, in source order: the first match wins.
    if y == 0.0 || x == 1.0 {
        return 1.0;
    }
    if y == 1.0 {
        return x;
    }
    if x.is_nan() || y.is_nan() {
        return GO_NAN;
    }
    if x == 0.0 {
        if y < 0.0 {
            return if x.is_sign_negative() && go_is_odd_int(y) {
                f64::NEG_INFINITY
            } else {
                f64::INFINITY
            };
        } else if y > 0.0 {
            return if x.is_sign_negative() && go_is_odd_int(y) {
                x // -0
            } else {
                0.0
            };
        }
    }
    if y.is_infinite() {
        if x == -1.0 {
            return 1.0;
        }
        return if (x.abs() < 1.0) == (y > 0.0) {
            0.0
        } else {
            f64::INFINITY
        };
    }
    if x.is_infinite() {
        if x < 0.0 {
            return go_pow(1.0 / x, -y); // Pow(-Inf, y) = Pow(-0, -y)
        }
        if y < 0.0 {
            return 0.0;
        } else if y > 0.0 {
            return f64::INFINITY;
        }
    }
    if y == 0.5 {
        return go_sqrt(x);
    }
    if y == -0.5 {
        return 1.0 / go_sqrt(x);
    }

    let (mut yi, mut yf) = go_modf(y.abs());
    if yf != 0.0 && x < 0.0 {
        return GO_NAN;
    }
    if yi >= (1u64 << 63) as f64 {
        // yi is a large even integer: it overflows (or underflows to 0) for every x
        // except -1, and x == 1 returned above.
        if x == -1.0 {
            return 1.0;
        }
        return if (x.abs() < 1.0) == (y > 0.0) {
            0.0
        } else {
            f64::INFINITY
        };
    }

    // ans = a1 * 2**ae, starting at 1.
    let mut a1 = 1.0f64;
    let mut ae = 0i32;

    if yf != 0.0 {
        if yf > 0.5 {
            yf -= 1.0;
            yi += 1.0;
        }
        a1 = crate::send_side_bwe::traffic::go_exp(yf * crate::send_side_bwe::traffic::go_log(x));
    }

    // ans *= x**yi by successive squaring, accumulating powers of two into ae.
    let (mut x1, mut xe) = crate::send_side_bwe::traffic::go_frexp(x);
    let mut i = yi as i64;
    while i != 0 {
        if xe < -(1 << 12) || (1 << 12) < xe {
            // Catch xe before the left shift below overflows it: `i` has at least one bit
            // set, so `ae += xe` on this iteration is a lower bound that already leaves the
            // float64 exponent range, and Ldexp will produce the under/overflow.
            ae += xe;
            break;
        }
        if i & 1 == 1 {
            a1 *= x1;
            ae += xe;
        }
        x1 *= x1;
        xe <<= 1;
        if x1 < 0.5 {
            x1 += x1;
            xe -= 1;
        }
        // Go's `for i := int64(yi); i != 0; i >>= 1`. yi is non-negative and below 2**63, so
        // the arithmetic shift is the logical one.
        i >>= 1;
    }

    if y < 0.0 {
        a1 = 1.0 / a1;
        ae = -ae;
    }
    go_ldexp(a1, ae)
}

// ------------------------------------------------------------------ saturating casts

/// Go: `saturateUint8` (protection.go:335-344). NaN and anything at or below zero both
/// answer 0, so the undefined `-1.0` packet statistic needs no special case.
fn saturate_uint8(v: f64) -> u8 {
    if v.is_nan() || v <= 0.0 {
        0
    } else if v >= u8::MAX as f64 {
        u8::MAX
    } else {
        v as u8
    }
}

/// Go: `saturateUint16` (protection.go:346-355).
fn saturate_uint16(v: f64) -> u16 {
    if v.is_nan() || v <= 0.0 {
        0
    } else if v >= u16::MAX as f64 {
        u16::MAX
    } else {
        v as u16
    }
}

/// Go: `saturateInt` (protection.go:357-366). The clamp is `MaxInt32` even though the
/// return type is a 64-bit `int`, so the port keeps both facts.
fn saturate_int(v: f64) -> i64 {
    if v.is_nan() || v <= 0.0 {
        0
    } else if v >= i32::MAX as f64 {
        i32::MAX as i64
    } else {
        v as i64
    }
}

// ------------------------------------------------------------------ libwebrtc protection

/// Go: `adaptiveParams` (protection.go:111-122).
#[derive(Clone, Copy, Debug)]
pub(crate) struct AdaptiveParams {
    /// Filtered loss, Q8.
    pub(crate) loss: u8,
    pub(crate) rtt_ms: i64,
    pub(crate) bitrate_kbps: f64,
    pub(crate) frame_rate: f64,
    /// Average packets per delta and key frame, or [`EXP_FILTER_VALUE_UNDEFINED`].
    pub(crate) packets_per_frame: f64,
    pub(crate) packets_per_frame_key: f64,
    pub(crate) width: i64,
    pub(crate) height: i64,
}

impl Default for AdaptiveParams {
    fn default() -> Self {
        Self {
            loss: 0,
            rtt_ms: 0,
            bitrate_kbps: 0.0,
            frame_rate: 0.0,
            packets_per_frame: EXP_FILTER_VALUE_UNDEFINED,
            packets_per_frame_key: EXP_FILTER_VALUE_UNDEFINED,
            width: 0,
            height: 0,
        }
    }
}

/// Go: the `width <= 0 || height <= 0` fallback that both `protectionFactor`
/// (protection.go:166-168) and `bitRateTooLowForFec` (protection.go:244-246) repeat.
fn effective_resolution(p: &AdaptiveParams) -> (i64, i64) {
    if p.width <= 0 || p.height <= 0 {
        (ADAPTIVE_DEFAULT_WIDTH, ADAPTIVE_DEFAULT_HEIGHT)
    } else {
        (p.width, p.height)
    }
}

/// Go: `(*adaptiveParams).bitsPerFrame` (protection.go:125-128) — average kbits per frame.
/// Go's builtin `max` answers NaN when *either* operand is NaN, which `f64::max` does not: an
/// undefined frame rate therefore divides into NaN and `saturate_int` reports 0, the value the
/// sealed corpus gives for `FrameRate: NaN`.
pub(crate) fn bits_per_frame(p: &AdaptiveParams) -> i64 {
    let frame_rate = go_f64_max(p.frame_rate, 1.0);
    saturate_int(p.bitrate_kbps / frame_rate)
}

/// Go's builtin `max` for two `float64` operands (protection.go:126, :182, :205).
fn go_f64_max(a: f64, b: f64) -> f64 {
    if a.is_nan() {
        a
    } else if b.is_nan() {
        b
    } else if a > b {
        a
    } else {
        b
    }
}

/// Go: `boostCodeRateKey` (protection.go:228-236). The ratio is computed in `uint8`, so a
/// key frame of 3 packets against a delta frame of 5 reads as 0 and the boost stays 2.
fn boost_code_rate_key(packet_frame_delta: u8, packet_frame_key: u8) -> i64 {
    const BOOST_RATE_KEY: i64 = 2;
    let ratio = if packet_frame_delta > 0 {
        (packet_frame_key / packet_frame_delta) as i64
    } else {
        1
    };
    BOOST_RATE_KEY.max(ratio)
}

/// Go: `bitRateTooLowForFec` (protection.go:240-254).
pub(crate) fn bit_rate_too_low_for_fec(p: &AdaptiveParams) -> bool {
    let estimate_bytes_per_frame = 1000 * bits_per_frame(p) / 8;
    let (width, height) = effective_resolution(p);
    let num_pixels = width.wrapping_mul(height);
    let mut max_bytes_per_frame = MAX_BYTES_PER_FRAME_FOR_FEC;
    if num_pixels <= 352 * 288 {
        max_bytes_per_frame = MAX_BYTES_PER_FRAME_FOR_FEC_LOW;
    } else if num_pixels > 640 * 480 {
        max_bytes_per_frame = MAX_BYTES_PER_FRAME_FOR_FEC_HIGH;
    }
    estimate_bytes_per_frame < max_bytes_per_frame
        && ADAPTIVE_NUM_LAYERS < 3
        && p.rtt_ms < MAX_RTT_TURN_OFF_FEC_MS
}

/// Go: `convertFECRate` (protection.go:258-260). The table rates are relative to source
/// *plus repair* packets; the encoder wants repairs relative to source packets.
pub(crate) fn convert_fec_rate(code_rate: u8) -> u8 {
    let v = 0.5 + 255.0 * f64::from(code_rate) / f64::from(255 - code_rate);
    saturate_uint8(v.min(255.0))
}

/// Go: `protectionFactor` (protection.go:148-225), the transcription of
/// `VCMFecMethod::ProtectionFactor`. The returned factors are relative to the total of
/// source and repair packets; [`adaptive_protection_factors`] converts them.
pub(crate) fn protection_factor(p: &AdaptiveParams) -> (u8, u8) {
    let packet_loss = p.loss as i64;
    if packet_loss == 0 {
        return (0, 0);
    }

    // protection.go:155-162
    const FIRST_PARTITION_PROT: i64 = 51; // 255 * 0.20
    const LOSS_THR: i64 = 0;
    const PACKET_NUM_THR: i64 = 1;
    const RATE_PAR1: i64 = 5;
    const RATE_PAR2: i64 = 49;

    let (width, height) = effective_resolution(p);
    // float32 site (protection.go:169): the ratio is a float32 divide of two float32
    // conversions of the pixel counts.
    let spatial_size_to_ref = (width.wrapping_mul(height) as f32) / (704.0f32 * 576.0f32);
    // float32 site (protection.go:172): the reciprocal is taken in float32, and it is the
    // float32 word that scales the table index below.
    let resoln_fac = 1.0f32 / (go_pow(f64::from(spatial_size_to_ref), 0.3) as f32);

    let bit_rate_per_frame = bits_per_frame(p);

    let avg_tot_packets = saturate_uint8(
        1.5 + bit_rate_per_frame as f64 * 1000.0 / (8.0 * ADAPTIVE_MAX_PAYLOAD_SIZE),
    );

    // float32 site (protection.go:181): `resolnFac * float32(bitRatePerFrame)`.
    let eff_rate_fec_table =
        saturate_uint16(f64::from(resoln_fac * bit_rate_per_frame as f32)) as i64;
    let mut rate_index_table = (eff_rate_fec_table - RATE_PAR1) / RATE_PAR1;
    rate_index_table = rate_index_table.clamp(0, RATE_PAR2);

    // The table is defined for loss up to 50 %.
    let mut packet_loss = packet_loss;
    if packet_loss >= PACKET_LOSS_MAX as i64 {
        packet_loss = PACKET_LOSS_MAX as i64 - 1;
    }

    let mut delta = fec_rate_at(rate_index_table as usize, packet_loss as usize) as i64;
    if packet_loss > LOSS_THR && i64::from(avg_tot_packets) > PACKET_NUM_THR {
        delta = delta.max(FIRST_PARTITION_PROT);
    }
    if delta >= PACKET_LOSS_MAX as i64 {
        delta = PACKET_LOSS_MAX as i64 - 1;
    }

    let packet_frame_delta = saturate_uint8(0.5 + p.packets_per_frame);
    let packet_frame_key = saturate_uint8(0.5 + p.packets_per_frame_key);
    let boost_key = boost_code_rate_key(packet_frame_delta, packet_frame_key);

    rate_index_table =
        (1 + (boost_key * eff_rate_fec_table - RATE_PAR1) / RATE_PAR1).clamp(0, RATE_PAR2);
    let index_table_key = (rate_index_table * PACKET_LOSS_MAX as i64 + packet_loss)
        .min(FEC_RATE_TABLE_SIZE as i64 - 1);

    // Go indexes the flat array here (`fecRateTable[indexTableKey]`), unlike the row/loss
    // indexing used for `delta` two arguments earlier.
    let mut key = FEC_RATE_TABLE[index_table_key as usize] as i64;

    // _scaleProtKey = 2.0
    let mut boost_key_prot = 2 * delta;
    if boost_key_prot >= PACKET_LOSS_MAX as i64 {
        boost_key_prot = PACKET_LOSS_MAX as i64 - 1;
    }
    key = packet_loss.max(boost_key_prot).max(key);
    if key >= PACKET_LOSS_MAX as i64 {
        key = PACKET_LOSS_MAX as i64 - 1;
    }
    (delta as u8, key as u8)
}

/// Go: `adaptiveProtectionFactors` (protection.go:133-144) — the Q8 repair-to-media packet
/// ratios the encoder consumes.
pub(crate) fn adaptive_protection_factors(p: AdaptiveParams) -> (u8, u8) {
    let (mut delta, mut key) = protection_factor(&p);
    if p.rtt_ms < LOW_RTT_NACK_MS {
        delta = 0;
    }
    if bit_rate_too_low_for_fec(&p) {
        delta = 0;
        key = 0;
    }
    (convert_fec_rate(delta), convert_fec_rate(key))
}

// ------------------------------------------------------------------ loss filter

/// Go: `lossSample` (protection.go:262-265).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
struct LossSample {
    loss_pr255: u8,
    time_ms: i64,
}

/// Go: `lossFilter` (protection.go:270-314) — the `kMaxFilter` of
/// `VCMLossProtectionLogic`: the max loss over one-second windows, for the last ten.
#[derive(Clone, Debug)]
pub(crate) struct LossFilter {
    history: [LossSample; LOSS_PR_HISTORY_SIZE],
    short_max: u8,
}

impl Default for LossFilter {
    fn default() -> Self {
        Self::new()
    }
}

impl LossFilter {
    /// Go: `newLossFilter` (protection.go:275-281) — every slot starts *unused*, marked by
    /// the sentinel time `-1`.
    pub(crate) fn new() -> Self {
        Self {
            history: [LossSample {
                loss_pr255: 0,
                time_ms: -1,
            }; LOSS_PR_HISTORY_SIZE],
            short_max: 0,
        }
    }

    /// Go: `(*lossFilter).filteredLoss` (protection.go:284-287).
    pub(crate) fn filtered_loss(&mut self, now_ms: i64, loss_pr255: u8) -> u8 {
        self.update(loss_pr255, now_ms);
        self.max(now_ms)
    }

    /// Go: `(*lossFilter).update` (protection.go:289-302). Like libwebrtc except that the
    /// sample closing a window is *kept* rather than dropped, so a spike that lands on the
    /// boundary still raises the max.
    fn update(&mut self, loss_pr255: u8, now_ms: i64) {
        if self.history[0].time_ms >= 0
            && now_ms - self.history[0].time_ms < LOSS_PR_SHORT_FILTER_WIN_MS
        {
            self.short_max = self.short_max.max(loss_pr255);
            return;
        }
        if self.history[0].time_ms != -1 {
            // `copy(history[1:], history[:9])` — shift right, dropping the oldest slot.
            for i in (1..LOSS_PR_HISTORY_SIZE).rev() {
                self.history[i] = self.history[i - 1];
            }
        }
        self.history[0] = LossSample {
            loss_pr255: self.short_max.max(loss_pr255),
            time_ms: now_ms,
        };
        self.short_max = 0;
    }

    /// Go: `(*lossFilter).max` (protection.go:304-314).
    fn max(&self, now_ms: i64) -> u8 {
        let mut max_found = self.short_max;
        for s in self.history {
            if s.time_ms == -1
                || now_ms - s.time_ms > (LOSS_PR_HISTORY_SIZE as i64) * LOSS_PR_SHORT_FILTER_WIN_MS
            {
                // This sample, and every later one, is too old.
                break;
            }
            max_found = max_found.max(s.loss_pr255);
        }
        max_found
    }

    /// The slot contents, for the `lossfilter` rows of the corpus
    /// (`lkflex.LossFilterState`, exported by the shim as `SelLossFilterState`).
    pub(crate) fn state(&self) -> ([u8; LOSS_PR_HISTORY_SIZE], [i64; LOSS_PR_HISTORY_SIZE], u8) {
        let mut loss = [0u8; LOSS_PR_HISTORY_SIZE];
        let mut times = [0i64; LOSS_PR_HISTORY_SIZE];
        for (i, s) in self.history.iter().enumerate() {
            loss[i] = s.loss_pr255;
            times[i] = s.time_ms;
        }
        (loss, times, self.short_max)
    }
}

// ------------------------------------------------------------------ exponential filter

/// Go: `expFilter` (protection.go:317-333), `rtc_base::ExpFilter` with no max limit.
#[derive(Clone, Copy, Debug)]
pub(crate) struct ExpFilter {
    pub(crate) alpha: f64,
    pub(crate) filtered: f64,
}

impl ExpFilter {
    /// Go: `newExpFilter` (protection.go:322-324).
    pub(crate) fn new(alpha: f64) -> Self {
        Self {
            alpha,
            filtered: EXP_FILTER_VALUE_UNDEFINED,
        }
    }

    /// Go: `(*expFilter).apply` (protection.go:326-333). The first sample replaces the
    /// undefined sentinel outright; after that `exp` is the elapsed milliseconds since the
    /// previous sample, and the only transcendental is the pinned [`go_pow`].
    pub(crate) fn apply(&mut self, exp: f64, sample: f64) {
        if self.filtered == EXP_FILTER_VALUE_UNDEFINED {
            self.filtered = sample;
            return;
        }
        let alpha = go_pow(self.alpha, exp);
        self.filtered = alpha * self.filtered + (1.0 - alpha) * sample;
    }
}

// ------------------------------------------------------------------ pion coverage

/// `util.BitArray` (`interceptor/pkg/flexfec/util/bitarray.go`): 110 bits across two words,
/// MSB-first, so bit index 0 is the *high* bit of `lo`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct BitArray {
    lo: u64,
    hi: u64,
}

impl BitArray {
    fn set_bit(&mut self, bit_index: u32) {
        if bit_index < 64 {
            self.lo |= 1u64 << (63 - bit_index);
        } else {
            self.hi |= 1u64 << (63 - (bit_index - 64));
        }
    }

    fn reset(&mut self) {
        self.lo = 0;
        self.hi = 0;
    }

    fn get_bit(&self, bit_index: u32) -> u8 {
        let word = if bit_index < 64 {
            self.lo & (1u64 << (63 - bit_index))
        } else {
            self.hi & (1u64 << (63 - (bit_index - 64)))
        };
        u8::from(word > 0)
    }
}

/// `flexfec.extractMask1` (flexfec_coverage.go:129-134): media indices 0..14.
pub(crate) fn extract_mask1(mask: BitArray) -> u16 {
    (mask.lo >> 49) as u16
}

/// `flexfec.extractMask2` (flexfec_coverage.go:136-143): indices 15..45.
pub(crate) fn extract_mask2(mask: BitArray) -> u32 {
    ((mask.lo << 15) >> 33) as u32
}

/// `flexfec.extractMask3_03` (flexfec_coverage.go:158-167): indices 46..108, one shift for
/// the `k` bit. The `-03` variant, not `extractMask3`, is what the LiveKit encoder calls.
pub(crate) fn extract_mask3_03(mask: BitArray) -> u64 {
    ((mask.lo << 46) | (mask.hi >> 18)) >> 1
}

/// `flexfec.ProtectionCoverage` (flexfec_coverage.go:20-29). `mediaPackets` is not mirrored:
/// the LiveKit encoder owns the group buffer and hands it to each call, and Go's
/// `UpdateCoverage` refreshes that slice even when it keeps the previous masks.
#[derive(Clone, Debug)]
pub(crate) struct ProtectionCoverage {
    packet_masks: [BitArray; MAX_FEC_PACKETS],
    num_fec_packets: u32,
    num_media_packets: u32,
}

impl ProtectionCoverage {
    /// Go: the fresh value `NewCoverage` (flexfec_coverage.go:39-52) builds before its own
    /// `UpdateCoverage` runs.
    pub(crate) fn new() -> Self {
        Self {
            packet_masks: [BitArray::default(); MAX_FEC_PACKETS],
            num_fec_packets: 0,
            num_media_packets: 0,
        }
    }

    /// Go: `UpdateCoverage` (flexfec_coverage.go:67-102).
    pub(crate) fn update_coverage(&mut self, num_media_packets: u32, num_fec_packets: u32) {
        if num_media_packets == 0 || num_media_packets > MAX_MEDIA_PACKETS {
            return;
        }
        if num_fec_packets == self.num_fec_packets && num_media_packets == self.num_media_packets {
            return;
        }
        self.num_fec_packets = num_fec_packets;
        self.num_media_packets = num_media_packets;
        for m in &mut self.packet_masks {
            m.reset();
        }
        // Interleaved: with N FEC packets, media packet X is covered by slot X % N.
        for fec_packet_index in 0..num_fec_packets {
            let mut covered = fec_packet_index;
            while covered < num_media_packets {
                self.packet_masks[fec_packet_index as usize].set_bit(covered);
                covered += num_fec_packets;
            }
        }
    }

    /// Go: `GetCoveredBy` (flexfec_coverage.go:107-116) — the covered media indices in order.
    pub(crate) fn covered_by(&self, fec_packet_index: u32) -> Vec<u32> {
        let mut out = Vec::with_capacity(self.num_media_packets as usize);
        for media_packet_index in 0..self.num_media_packets {
            if self.packet_masks[fec_packet_index as usize].get_bit(media_packet_index) == 1 {
                out.push(media_packet_index);
            }
        }
        out
    }

    pub(crate) fn mask1(&self, fec_packet_index: u32) -> u16 {
        extract_mask1(self.packet_masks[fec_packet_index as usize])
    }

    pub(crate) fn mask2(&self, fec_packet_index: u32) -> u32 {
        extract_mask2(self.packet_masks[fec_packet_index as usize])
    }

    pub(crate) fn mask3(&self, fec_packet_index: u32) -> u64 {
        extract_mask3_03(self.packet_masks[fec_packet_index as usize])
    }
}

/// `pionflexfec.FlexEncoder03` (flexfec_encoder_03.go:33-39).
#[derive(Debug)]
pub(crate) struct PionFlexEncoder03 {
    fec_base_sn: u16,
    payload_type: u8,
    ssrc: u32,
    coverage: Option<ProtectionCoverage>,
}

impl PionFlexEncoder03 {
    /// Go: `NewFlexEncoder03` (flexfec_encoder_03.go:48-55).
    fn new(payload_type: u8, ssrc: u32) -> Self {
        Self {
            fec_base_sn: PION_FEC_BASE_SN,
            payload_type,
            ssrc,
            coverage: None,
        }
    }

    /// Go: `(*FlexEncoder03).EncodeFec` (flexfec_encoder_03.go:60-95), with the media group
    /// as canonical wire bytes rather than `[]rtp.Packet`.
    ///
    /// Returns one payload-plus-header buffer per repair, in generation order; a repair that
    /// covers nothing is skipped rather than emitted empty, which is why the count can come
    /// back below `num_fec_packets`.
    fn encode_fec(&mut self, media: &[Vec<u8>], num_fec_packets: u32) -> Vec<(Vec<u8>, u16)> {
        if media.is_empty() {
            return Vec::new();
        }
        // Packets out of order, or a hole in the block: pion refuses the whole group.
        for i in 1..media.len() {
            if seq_of(&media[i]) != seq_of(&media[i - 1]).wrapping_add(1) {
                return Vec::new();
            }
        }
        // Destructuring keeps the coverage map and pion's own sequence counter as separate
        // places, which is what the per-repair call needs: it reads the former and advances
        // the latter.
        let Self {
            fec_base_sn,
            coverage,
            ..
        } = self;
        // Go: `if flex.coverage == nil { NewCoverage } else { UpdateCoverage }`. NewCoverage
        // zeroes the mask array first, so a lazily created map starts empty either way.
        let coverage = coverage.get_or_insert_with(ProtectionCoverage::new);
        coverage.update_coverage(media.len() as u32, num_fec_packets);

        let media_base_sn = seq_of(&media[0]);
        let mut out = Vec::with_capacity(num_fec_packets as usize);
        for fec_packet_index in 0..num_fec_packets {
            if let Some((payload, seq)) = Self::encode_fec_packet(
                fec_base_sn,
                fec_packet_index,
                media_base_sn,
                media,
                coverage,
            ) {
                out.push((payload, seq));
            }
        }
        out
    }

    /// Go: `(*FlexEncoder03).encodeFlexFecPacket` (flexfec_encoder_03.go:97-200). Returns
    /// the FEC payload (the repair packet's RTP payload) and pion's own sequence number,
    /// which the LiveKit encoder overwrites.
    fn encode_fec_packet(
        fec_base_sn: &mut u16,
        fec_packet_index: u32,
        media_base_sn: u16,
        media: &[Vec<u8>],
        coverage: &ProtectionCoverage,
    ) -> Option<(Vec<u8>, u16)> {
        let covered = coverage.covered_by(fec_packet_index);
        let mask1 = coverage.mask1(fec_packet_index);
        let optional_mask2 = coverage.mask2(fec_packet_index);
        let optional_mask3 = coverage.mask3(fec_packet_index);

        if covered.is_empty() {
            return None;
        }

        // The header length depends on which optional masks are non-zero.
        let mut header_size = BASE_FEC03_HEADER_SIZE;
        if optional_mask2 > 0 || optional_mask3 > 0 {
            header_size += 4;
        }
        if optional_mask3 > 0 {
            header_size += 8;
        }

        let mut sizes = Vec::with_capacity(covered.len());
        let mut max_payload_size = 0usize;
        for &i in &covered {
            let packet_size = media[i as usize].len();
            if packet_size < BASE_RTP_HEADER_SIZE {
                return None;
            }
            sizes.push(packet_size);
            max_payload_size = max_payload_size.max(packet_size - BASE_RTP_HEADER_SIZE);
        }

        let mut payload = vec![0u8; header_size + max_payload_size];
        for (&i, &packet_size) in covered.iter().zip(&sizes) {
            let buf = &media[i as usize];

            // XOR the V/P/X/CC/M/PT fields.
            payload[0] ^= buf[0];
            payload[1] ^= buf[1];
            payload[0] &= 0b0011_1111;

            // XOR the length recovery field: the payload-region length of this packet.
            let length_recovery = (packet_size - BASE_RTP_HEADER_SIZE) as u16;
            payload[2] ^= (length_recovery >> 8) as u8;
            payload[3] ^= length_recovery as u8;

            // XOR the timestamp field.
            for b in 4..8 {
                payload[b] ^= buf[b];
            }

            // XOR the FEC repair payload region.
            let repair = &mut payload[header_size..];
            for byte_index in 0..packet_size - BASE_RTP_HEADER_SIZE {
                repair[byte_index] ^= buf[BASE_RTP_HEADER_SIZE + byte_index];
            }
        }

        // One protected SSRC, reserved bytes zero.
        payload[8] = 1;
        payload[9] = 0;
        payload[10] = 0;
        payload[11] = 0;
        payload[12..16].copy_from_slice(&ssrc_of(&media[covered[0] as usize]).to_be_bytes());
        payload[16..18].copy_from_slice(&media_base_sn.to_be_bytes());
        payload[18..20].copy_from_slice(&mask1.to_be_bytes());
        if optional_mask2 == 0 && optional_mask3 == 0 {
            payload[18] |= 0b1000_0000;
        } else {
            payload[20..24].copy_from_slice(&optional_mask2.to_be_bytes());
            if optional_mask3 == 0 {
                payload[20] |= 0b1000_0000;
            } else {
                payload[24..32].copy_from_slice(&optional_mask3.to_be_bytes());
                payload[24] |= 0b1000_0000;
            }
        }

        let seq = *fec_base_sn;
        *fec_base_sn = fec_base_sn.wrapping_add(1);
        Some((payload, seq))
    }

    fn payload_type(&self) -> u8 {
        self.payload_type
    }

    fn ssrc(&self) -> u32 {
        self.ssrc
    }
}

/// The 16-bit sequence number of a canonical RTP packet, i.e. what pion reads as
/// `Packet.SequenceNumber` after `Unmarshal`.
fn seq_of(raw: &[u8]) -> u16 {
    u16::from_be_bytes([raw[2], raw[3]])
}

/// `Packet.SSRC` of a canonical RTP packet: always at bytes 8..12 of the fixed header.
fn ssrc_of(raw: &[u8]) -> u32 {
    u32::from_be_bytes([raw[8], raw[9], raw[10], raw[11]])
}

/// `Packet.PayloadType`: the low 7 bits of the second byte, marker excluded.
fn pt_of(raw: &[u8]) -> u8 {
    raw[1] & 0x7f
}

/// `Packet.Timestamp`: always at bytes 4..7 of the fixed header.
fn ts_of(raw: &[u8]) -> u32 {
    u32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]])
}

// ------------------------------------------------------------------ rtp header round trip

/// The parts of `rtp.Header` (pion/rtp@v1.10.6 `packet.go`) the sender needs, plus the two
/// lengths LiveKit compares: what `Unmarshal` consumed and what `MarshalTo` writes.
///
/// LiveKit stores each protected packet by marshalling the caller's header into its own
/// buffer and re-reading it (`encoder.go:194-204`), and Pion then marshals that parsed
/// packet again for the XOR. Re-marshalling is the identity for a well-formed header, but
/// not for one whose extension walk stops early (reserved one-byte id 15) — the port
/// therefore keeps the canonical bytes rather than the caller's.
#[derive(Clone, Debug)]
pub(crate) struct RtpHeader {
    /// The 2-bit version field, kept because `MarshalTo` writes it back verbatim.
    pub(crate) version: u8,
    pub(crate) marker: bool,
    pub(crate) payload_type: u8,
    pub(crate) sequence_number: u16,
    pub(crate) timestamp: u32,
    pub(crate) ssrc: u32,
    pub(crate) padding: bool,
    pub(crate) extension: bool,
    pub(crate) extension_profile: u16,
    /// `(id, payload)` of every extension the walk accepted, in wire order.
    pub(crate) extensions: Vec<(u8, Vec<u8>)>,
    pub(crate) csrc: Vec<u32>,
    /// `Header.Unmarshal`'s return value: where the payload starts. For an extension header
    /// that is the end of the *declared* block, not where the walk stopped, so a header whose
    /// walk broke early re-marshals shorter than it consumed.
    pub(crate) consumed: usize,
}

/// `pion.Header.ErrorHeaderSize` equivalent: a buffer shorter than the fixed header.
pub(crate) const RTP_HEADER_MIN_SIZE: usize = 4;

impl RtpHeader {
    /// `rtp.Header.Unmarshal` (packet.go:107-227). `Err` on the same truncations pion
    /// reports; a header that fails to parse cannot be handed to `Encode` at all.
    pub(crate) fn unmarshal(raw: &[u8]) -> Option<Self> {
        if raw.len() < RTP_HEADER_MIN_SIZE {
            return None;
        }
        let csrc_count = usize::from(raw[0] & 0x0f);
        let mut n = 12 + 4 * csrc_count;
        if raw.len() < n {
            return None;
        }
        let mut header_len = n;
        let version = raw[0] >> 6;
        let padding = raw[0] & 0x20 != 0;
        let extension = raw[0] & 0x10 != 0;
        let marker = raw[1] & 0x80 != 0;
        let payload_type = raw[1] & 0x7f;
        let sequence_number = u16::from_be_bytes([raw[2], raw[3]]);
        let timestamp = u32::from_be_bytes([raw[4], raw[5], raw[6], raw[7]]);
        let ssrc = u32::from_be_bytes([raw[8], raw[9], raw[10], raw[11]]);
        let mut csrc = Vec::with_capacity(csrc_count);
        for i in 0..csrc_count {
            let at = 12 + 4 * i;
            csrc.push(u32::from_be_bytes([
                raw[at],
                raw[at + 1],
                raw[at + 2],
                raw[at + 3],
            ]));
        }
        let mut extensions = Vec::new();
        let mut extension_profile = 0u16;
        if extension {
            if raw.len() < n + 4 {
                return None;
            }
            extension_profile = u16::from_be_bytes([raw[n], raw[n + 1]]);
            let words = usize::from(u16::from_be_bytes([raw[n + 2], raw[n + 3]])) * 4;
            n += 4;
            let extension_end = n + words;
            header_len = extension_end;
            if raw.len() < extension_end {
                return None;
            }
            let one_byte = extension_profile == EXTENSION_PROFILE_ONE_BYTE;
            let two_byte = extension_profile == EXTENSION_PROFILE_TWO_BYTE;
            if one_byte || two_byte {
                while n < extension_end {
                    if raw[n] == 0 {
                        n += 1;
                        continue;
                    }
                    let id;
                    let size;
                    if one_byte {
                        id = raw[n] >> 4;
                        size = usize::from(raw[n] & 0x0f) + 1;
                        n += 1;
                        // packet.go:195-198 — stop at the reserved id or at padding that
                        // carries a length.
                        if id == 15 || id == 0 {
                            break;
                        }
                    } else {
                        id = raw[n];
                        n += 1;
                        if extension_end <= n {
                            return None;
                        }
                        size = usize::from(raw[n]);
                        n += 1;
                    }
                    if extension_end < n + size {
                        return None;
                    }
                    extensions.push((id, raw[n..n + size].to_vec()));
                    n += size;
                }
            } else {
                // packet.go:219-224: an opaque RFC 3550 block is one extension.
                extensions.push((0, raw[n..extension_end].to_vec()));
            }
        }
        Some(Self {
            version,
            marker,
            payload_type,
            sequence_number,
            timestamp,
            ssrc,
            padding,
            extension,
            extension_profile,
            extensions,
            csrc,
            consumed: header_len,
        })
    }

    /// `rtp.Header.MarshalSize` (packet.go:374-398). The whole extension block, including its
    /// 4-byte preamble, is rounded up to a 4-byte word.
    pub(crate) fn marshal_size(&self) -> usize {
        let mut size = BASE_RTP_HEADER_SIZE + 4 * self.csrc.len();
        if self.extension {
            let mut ext_size = 4;
            for (_, payload) in &self.extensions {
                ext_size += if self.extension_profile == EXTENSION_PROFILE_ONE_BYTE {
                    1 + payload.len()
                } else if self.extension_profile == EXTENSION_PROFILE_TWO_BYTE {
                    2 + payload.len()
                } else {
                    // packet.go:392: only the first extension of an opaque RFC 3550 block counts.
                    payload.len()
                };
            }
            size += (ext_size + 3) / 4 * 4;
        }
        size
    }

    /// `rtp.Header.SetExtension` (packet.go:406-437). An entry of the same id is updated in place,
    /// otherwise the payload is appended, and the first one turns the extension bit on with the
    /// profile the payload length requires. A one-byte profile refuses an id outside 1..=14 and a
    /// payload over 16 bytes, and such a refusal leaves the header untouched, which is why the
    /// caller gets a verdict rather than a silent rewrite.
    pub(crate) fn set_extension(&mut self, id: u8, payload: &[u8]) -> bool {
        if self.extension {
            if !header_extension_check(self.extension_profile, id, payload.len()) {
                return false;
            }
            if let Some(existing) = self.extensions.iter_mut().find(|(e, _)| *e == id) {
                existing.1 = payload.to_vec();
                return true;
            }
        } else {
            self.extension = true;
            // packet.go:427-432: the profile follows the length of the first payload.
            self.extension_profile = if payload.len() <= 16 {
                EXTENSION_PROFILE_ONE_BYTE
            } else if payload.len() < 256 {
                EXTENSION_PROFILE_TWO_BYTE
            } else {
                self.extension = false;
                return false;
            };
        }
        self.extensions.push((id, payload.to_vec()));
        true
    }

    /// `rtp.Header.MarshalTo` (packet.go:272-371), into a fresh buffer. The `RTP_HEADER_
    /// ERROR_SHORT_BUFFER` case cannot arise because the caller sizes from `marshal_size`.
    pub(crate) fn marshal(&self) -> Vec<u8> {
        let mut out = vec![0u8; self.marshal_size()];
        out[0] = (self.version << 6) | (self.csrc.len() as u8 & 0x0f);
        if self.padding {
            out[0] |= 1 << 5;
        }
        if self.extension {
            out[0] |= 1 << 4;
        }
        out[1] = self.payload_type;
        if self.marker {
            out[1] |= 1 << 7;
        }
        out[2..4].copy_from_slice(&self.sequence_number.to_be_bytes());
        out[4..8].copy_from_slice(&self.timestamp.to_be_bytes());
        out[8..12].copy_from_slice(&self.ssrc.to_be_bytes());
        let mut n = 12;
        for c in &self.csrc {
            out[n..n + 4].copy_from_slice(&c.to_be_bytes());
            n += 4;
        }
        if self.extension {
            let ext_header_pos = n;
            out[n..n + 2].copy_from_slice(&self.extension_profile.to_be_bytes());
            n += 4;
            let start = n;
            if self.extension_profile == EXTENSION_PROFILE_ONE_BYTE {
                for (id, payload) in &self.extensions {
                    out[n] = (id << 4) | (payload.len() as u8 - 1);
                    n += 1;
                    out[n..n + payload.len()].copy_from_slice(payload);
                    n += payload.len();
                }
            } else if self.extension_profile == EXTENSION_PROFILE_TWO_BYTE {
                for (id, payload) in &self.extensions {
                    out[n] = *id;
                    out[n + 1] = payload.len() as u8;
                    n += 2;
                    out[n..n + payload.len()].copy_from_slice(payload);
                    n += payload.len();
                }
            } else {
                if let Some((_, payload)) = self.extensions.first() {
                    out[n..n + payload.len()].copy_from_slice(payload);
                    n += payload.len();
                }
            }
            let ext_size = n - start;
            let rounded = (ext_size + 3) / 4 * 4;
            out[ext_header_pos + 2..ext_header_pos + 4]
                .copy_from_slice(&((rounded / 4) as u16).to_be_bytes());
            n = start + rounded;
        }
        out.truncate(n);
        out
    }
}

/// `rtp.headerExtensionCheck` (header_extension.go:477-502): the id and length range the profile in
/// use allows. Any other profile is an opaque RFC 3550 block, which carries no ids at all.
fn header_extension_check(profile: u16, id: u8, len: usize) -> bool {
    match profile {
        EXTENSION_PROFILE_ONE_BYTE => (1..=14).contains(&id) && len <= 16,
        EXTENSION_PROFILE_TWO_BYTE => id >= 1 && len <= 255,
        _ => id == 0,
    }
}

// ------------------------------------------------------------------ adaptive state

/// Go: `adaptiveState` (encoder.go:429-444) — the inputs of the libwebrtc loss protection
/// logic that the sender measures itself: sent bit rate, frame rate, packets per frame.
#[derive(Clone, Debug)]
pub(crate) struct AdaptiveState {
    loss: LossFilter,
    packets_per_frame: ExpFilter,
    packets_per_frame_key: ExpFilter,
    packets_per_frame_at: i64,
    packets_per_frame_key_at: i64,
    frame_bytes: i64,
    window_start: i64,
    window_bytes: u64,
    window_frames: u64,
    bitrate_kbps: f64,
    frame_rate: f64,
    delta_factor: u8,
    key_factor: u8,
}

impl AdaptiveState {
    /// Go: `newAdaptiveState` (encoder.go:449-458).
    fn new(now_ns: i64) -> Self {
        Self {
            loss: LossFilter::new(),
            packets_per_frame: ExpFilter::new(PACKETS_PER_FRAME_ALPHA),
            packets_per_frame_key: ExpFilter::new(PACKETS_PER_FRAME_ALPHA),
            packets_per_frame_at: now_ns,
            packets_per_frame_key_at: now_ns,
            frame_bytes: 0,
            window_start: now_ns,
            window_bytes: 0,
            window_frames: 0,
            bitrate_kbps: 0.0,
            frame_rate: 0.0,
            delta_factor: 0,
            key_factor: 0,
        }
    }

    /// Go: `(*adaptiveState).onMediaPacket` (encoder.go:460-478). Only a marked frame
    /// advances a packet-per-frame filter, and which one advances is the frame's *latched*
    /// key flag, not this packet's.
    fn on_media_packet(&mut self, now_ns: i64, payload_size: usize, marker: bool, key_frame: bool) {
        let payload_size = payload_size as i64;
        self.window_bytes = self.window_bytes.wrapping_add(payload_size as u64);
        self.frame_bytes += payload_size;
        if !marker {
            return;
        }
        self.window_frames += 1;
        // FecControllerDefault::UpdateWithEncodedData estimates the packet count from the
        // frame size, so the key/delta ratio does not depend on packetization.
        let packets = self.frame_bytes as f64 / ADAPTIVE_MAX_PAYLOAD_SIZE;
        self.frame_bytes = 0;
        if key_frame {
            self.packets_per_frame_key.apply(
                (now_ns - self.packets_per_frame_key_at) as f64 / 1e6,
                packets,
            );
            self.packets_per_frame_key_at = now_ns;
        } else {
            self.packets_per_frame
                .apply((now_ns - self.packets_per_frame_at) as f64 / 1e6, packets);
            self.packets_per_frame_at = now_ns;
        }
    }

    /// Go: `(*adaptiveState).update` (encoder.go:480-500).
    fn update(&mut self, now_ns: i64, stats: &NetworkStats) {
        if now_ns - self.window_start >= MIN_RATE_WINDOW_NS {
            let elapsed_ms = (now_ns - self.window_start) as f64 / 1e6;
            // bits per millisecond is kbps
            self.bitrate_kbps = self.window_bytes as f64 * 8.0 / elapsed_ms;
            self.frame_rate = self.window_frames as f64 * 1000.0 / elapsed_ms;
            self.window_start = now_ns;
            self.window_bytes = 0;
            self.window_frames = 0;
        }
        let (delta, key) = adaptive_protection_factors(AdaptiveParams {
            loss: self
                .loss
                .filtered_loss(now_ns / 1_000_000, stats.fraction_lost),
            rtt_ms: stats.rtt_ms(),
            bitrate_kbps: self.bitrate_kbps,
            frame_rate: self.frame_rate,
            packets_per_frame: self.packets_per_frame.filtered,
            packets_per_frame_key: self.packets_per_frame_key.filtered,
            width: stats.width as i64,
            height: stats.height as i64,
        });
        self.delta_factor = delta;
        self.key_factor = key;
    }
}

/// Go: `NetworkStats` (encoder.go:293-300). `rtt` is milliseconds, which is what
/// `time.Duration.Milliseconds()` of the report already gives; the RTCP leg of the engine
/// converts nanoseconds with the same truncation toward zero.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct NetworkStats {
    /// Q8 loss fraction from an RTCP reception report.
    pub(crate) fraction_lost: u8,
    pub(crate) rtt_ms: i64,
    /// Forwarded video size, zero when unknown.
    pub(crate) width: u32,
    pub(crate) height: u32,
}

impl NetworkStats {
    /// `time.Duration.Milliseconds()` (truncating toward zero) for a caller that holds
    /// nanoseconds.
    pub(crate) fn from_rtt_ns(fraction_lost: u8, rtt_ns: i64, width: u32, height: u32) -> Self {
        Self {
            fraction_lost,
            rtt_ms: rtt_ns / 1_000_000,
            width,
            height,
        }
    }

    fn rtt_ms(&self) -> i64 {
        self.rtt_ms
    }
}

/// Go: the fields `SelEncoderAdaptiveRates` reads back, for the corpus's per-step columns.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub(crate) struct AdaptiveRates {
    pub(crate) bitrate_kbps_bits: u64,
    pub(crate) frame_rate_bits: u64,
    pub(crate) packets_per_frame_bits: u64,
    pub(crate) packets_per_frame_key_bits: u64,
    pub(crate) frame_bytes: i64,
    pub(crate) window_bytes: u64,
}

// ------------------------------------------------------------------ the encoder

/// Go: `EncoderState` (encoder.go:44-47). Only the repair sequence survives a rebind; a
/// partial media group never does.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct EncoderState {
    pub(crate) ssrc: u32,
    pub(crate) next_sequence_number: u16,
}

/// Go: `OverheadEstimate` (encoder.go:364-371).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct OverheadEstimate {
    /// The nominal repair-to-media rate of every layer.
    pub(crate) configured_percent: u32,
    /// The rate reserved for [`layer`][OverheadEstimate::layer], at least the configured
    /// percent and raised by what was measured while forwarding it.
    pub(crate) layer_percent: u32,
    pub(crate) layer: i32,
}

impl OverheadEstimate {
    /// Go: `OverheadEstimate.PercentForLayer` (encoder.go:374-379).
    pub(crate) fn percent_for_layer(&self, layer: i32) -> u32 {
        if layer == self.layer {
            self.layer_percent
        } else {
            self.configured_percent
        }
    }
}

/// One generated repair, already renumbered and re-stamped by the LiveKit encoder.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct RepairPacket {
    /// The complete packet as it goes to the wire (or to SRTP): 12 header bytes plus the
    /// FEC payload, exactly what `pion.Packet.MarshalTo` produces.
    pub(crate) wire: Vec<u8>,
    pub(crate) sequence_number: u16,
    pub(crate) timestamp: u32,
    pub(crate) ssrc: u32,
    pub(crate) payload_type: u8,
    /// `len(packet.Payload)`, the number the telemetry callback reports.
    pub(crate) payload_len: usize,
}

/// Go: `flexfec.Encoder` (encoder.go:64-100).
///
/// The caller hands it the *final* media packet bytes, after any interceptor has rewritten
/// headers or extensions, exactly as `pkg/sfu/buffer` hands the sealed Go encoder the pacer's
/// output. Media is never delayed: a group is protected when its marker arrives, when it
/// reaches 48 packets, or not at all.
#[derive(Debug)]
pub(crate) struct FecEncoder {
    encoder: Option<PionFlexEncoder03>,
    /// Go: `e.media` — the group storage, allocated on the first packet that will actually be
    /// protected (encoder.go:166-168) and dropped again by `Close`. Each slot holds canonical
    /// wire bytes, i.e. what Go's own marshal/`Unmarshal` round trip through the
    /// `maxEncoderMediaPacketSize`-sized buffer keeps. `None` is Go's nil pointer, which the
    /// overhead observation reads directly (`SelEncoderStorageAllocated`).
    media: Option<Vec<Vec<u8>>>,
    count: usize,
    started_at: i64,
    sequence_number: u16,
    ssrc: u32,
    closed: bool,
    on_sent: bool,

    protection: Protection,
    adaptive: AdaptiveState,
    /// Effective Q8 repair-to-media ratios for delta and key frames.
    delta_factor: u8,
    key_factor: u8,
    /// Whether the frame with `frame_timestamp` contains key frame packets.
    frame_timestamp: u32,
    frame_key: bool,

    /// The larger of `configured_percent` and `measured_percent`.
    overhead_percent: u32,
    configured_overhead: u32,
    /// The forwarded spatial layer `measured_percent` belongs to.
    measured_layer: i32,
    configured_percent: u32,
    measured_percent: u32,
    overhead_updated_at: i64,
    sent_media_bytes: u64,
    sent_repair_bytes: u64,
}

impl FecEncoder {
    /// Go: `NewEncoder` (encoder.go:102-112). `initial_sequence_number` is the value Go
    /// draws from `rand/v2` (`uint16(rand.Uint32())`); the caller supplies it so the port is
    /// reproducible, and [`random_initial_sequence_number`] gives the production value.
    pub(crate) fn new(
        payload_type: u8,
        ssrc: u32,
        initial_sequence_number: u16,
        on_sent: bool,
        now_ns: i64,
    ) -> Self {
        Self {
            encoder: Some(PionFlexEncoder03::new(payload_type, ssrc)),
            media: None,
            count: 0,
            started_at: 0,
            sequence_number: initial_sequence_number,
            ssrc,
            closed: false,
            on_sent,
            protection: Protection::default(),
            adaptive: AdaptiveState::new(now_ns),
            delta_factor: 0,
            key_factor: 0,
            frame_timestamp: 0,
            frame_key: false,
            overhead_percent: 0,
            configured_overhead: 0,
            measured_layer: INVALID_LAYER,
            configured_percent: 0,
            measured_percent: 0,
            overhead_updated_at: 0,
            sent_media_bytes: 0,
            sent_repair_bytes: 0,
        }
    }

    /// `uint16(rand.Uint32())` from a CSPRNG, the production argument of
    /// [`FecEncoder::new`]'s `initial_sequence_number`.
    pub(crate) fn random_initial_sequence_number() -> u16 {
        let mut buf = [0u8; 4];
        rtc_core::util::fill_random(&mut buf);
        (u32::from_le_bytes(buf) & 0xffff) as u16
    }

    /// Go: `(*Encoder).GetState` (encoder.go:114-118).
    pub(crate) fn get_state(&self) -> EncoderState {
        EncoderState {
            ssrc: self.ssrc,
            next_sequence_number: self.sequence_number,
        }
    }

    /// Go: `(*Encoder).SeedState` (encoder.go:122-130). Only reuse sequencing for the same
    /// non-zero repair SSRC; a foreign SSRC keeps its randomized start, and a closed
    /// encoder keeps whatever the last repair consumed.
    pub(crate) fn seed_state(&mut self, state: EncoderState) {
        if self.closed || state.ssrc == 0 || state.ssrc != self.ssrc {
            return;
        }
        self.sequence_number = state.next_sequence_number;
        self.count = 0;
    }

    /// Go: `(*Encoder).Encode` (encoder.go:140-142) — the clock-reading wrapper.
    pub(crate) fn encode(&mut self, wire: &[u8], key_frame: bool) -> Vec<RepairPacket> {
        self.encode_at(now_ns(), wire, key_frame)
    }

    /// Go: `(*Encoder).encode` (encoder.go:144-225).
    pub(crate) fn encode_at(
        &mut self,
        now: i64,
        wire: &[u8],
        key_frame: bool,
    ) -> Vec<RepairPacket> {
        if self.closed {
            return Vec::new();
        }
        let Some(header) = RtpHeader::unmarshal(wire) else {
            return Vec::new();
        };
        // Go reaches here with the caller's already-parsed header; the payload is what
        // `rtp.Packet.Unmarshal` slices after the header, which for a padded packet excludes the
        // padding block the marshalling appended (packet.go:236-254). A packet pion refuses cannot
        // reach `Encode` at all, so it is dropped rather than protected.
        let mut payload_len = wire.len().saturating_sub(header.consumed);
        if header.padding {
            if wire.is_empty() || payload_len == 0 {
                return Vec::new();
            }
            let pad = usize::from(wire[wire.len() - 1]);
            if pad == 0 || pad > payload_len {
                return Vec::new();
            }
            payload_len -= pad;
        }
        let size = header.marshal_size() + payload_len;

        if header.timestamp != self.frame_timestamp {
            self.frame_timestamp = header.timestamp;
            self.frame_key = false;
        }
        self.frame_key |= key_frame;
        self.adaptive
            .on_media_packet(now, payload_len, header.marker, self.frame_key);

        let mut factor = self.delta_factor;
        if self.frame_key {
            factor = self.key_factor;
        }
        if (self.delta_factor != 0 || self.key_factor != 0) && !header.padding && payload_len != 0 {
            // Overhead is measured against *all* media, protected or not: the allocator
            // scales the whole media bitrate, and with key-frame-only protection most
            // media is unprotected.
            self.sent_media_bytes += size as u64;
        }
        if factor == 0 || header.padding || payload_len == 0 || size > MAX_ENCODER_MEDIA_PACKET_SIZE
        {
            self.count = 0;
            return Vec::new();
        }
        // Go allocates `e.media` on the first packet that will actually be protected
        // (encoder.go:166-168), so a negotiated-but-unused track stays small. The group is
        // taken out for the duration of the call and put back, which is what Go's pointer
        // field amounts to.
        let mut group = self
            .media
            .take()
            .unwrap_or_else(|| Vec::with_capacity(MAX_MEDIA_PACKETS_PER_GROUP));
        if self.count != 0 {
            let previous = &group[self.count - 1];
            if header.sequence_number != seq_of(previous).wrapping_add(1)
                || header.ssrc != ssrc_of(previous)
                || header.payload_type != pt_of(previous)
                || header.timestamp != ts_of(previous)
                || now - self.started_at > MAX_ENCODER_GROUP_AGE_NS
            {
                self.count = 0;
            }
        }
        if self.count == 0 {
            self.started_at = now;
        }

        // Retain the canonical bytes, which is what Go stores after its own marshal/unmarshal
        // round trip through `maxEncoderMediaPacketSize`-sized buffers.
        let mut raw = header.marshal();
        raw.extend_from_slice(&wire[header.consumed..header.consumed + payload_len]);
        if self.count == group.len() {
            group.push(raw);
        } else {
            group[self.count] = raw;
        }
        self.count += 1;
        if !header.marker && self.count < MAX_MEDIA_PACKETS_PER_GROUP {
            self.media = Some(group);
            return Vec::new();
        }

        let count = self.count;
        self.count = 0;
        // ForwardErrorCorrection::NumFecPackets: round the Q8 factor, with at least one
        // repair per protected block, so a one-packet frame is protected at every preset.
        let num_repair = 1u32.max(((count as u32) * u32::from(factor) + 128) >> 8);
        let generated = match self.encoder.as_mut() {
            Some(enc) => enc.encode_fec(&group[..count], num_repair),
            None => {
                self.media = Some(group);
                return Vec::new();
            }
        };
        self.media = Some(group);
        let mut repairs = Vec::with_capacity(generated.len());
        let payload_type = self.encoder_payload_type();
        let repair_ssrc = self.encoder_ssrc();
        for (payload, _pion_sn) in generated {
            // Pion's own constants, then LiveKit's overwrite (encoder.go:217-223): the repair
            // carries the last media packet's timestamp and this stream's continuous repair
            // sequence, so nothing on the wire identifies it as a FEC stream.
            let sequence_number = self.sequence_number;
            self.sequence_number = self.sequence_number.wrapping_add(1);
            let timestamp = header.timestamp;
            let payload_len = payload.len();
            let mut wire = Vec::with_capacity(BASE_RTP_HEADER_SIZE + payload_len);
            wire.extend_from_slice(&repair_header(
                payload_type,
                sequence_number,
                timestamp,
                repair_ssrc,
            ));
            wire.extend_from_slice(&payload);
            repairs.push(RepairPacket {
                wire,
                sequence_number,
                timestamp,
                ssrc: repair_ssrc,
                payload_type,
                payload_len,
            });
        }
        repairs
    }

    fn encoder_payload_type(&self) -> u8 {
        self.encoder.as_ref().map(|e| e.payload_type()).unwrap_or(0)
    }

    fn encoder_ssrc(&self) -> u32 {
        self.encoder.as_ref().map(|e| e.ssrc()).unwrap_or(0)
    }

    /// Go: `(*Encoder).SetProtection` (encoder.go:232-248). An out-of-range mode becomes the
    /// zero value and `Factor` survives only in the modes that read it. A group that is
    /// already accumulating is kept and protected at the new rate, and the adaptive history
    /// is kept in every mode so a switch to adaptive starts from the current loss.
    pub(crate) fn set_protection(&mut self, protection: Protection) {
        let mut protection = protection;
        let mode = protection.mode.as_i32();
        if !(ProtectionMode::Disabled.as_i32()..=ProtectionMode::Minimum.as_i32()).contains(&mode) {
            protection = Protection::default();
        }
        if protection.mode != ProtectionMode::Fixed && protection.mode != ProtectionMode::Minimum {
            protection.factor = 0;
        }
        if self.protection == protection {
            return;
        }
        self.protection = protection;
        self.reset_measurement();
        let (delta, key) = self.effective_factors();
        self.set_factors(delta, key);
    }

    /// Go: `(*Encoder).Enabled` (encoder.go:253-255). Callers may skip `Encode` while it is
    /// false — no repairs are generated, but receiver reports still keep the loss history.
    pub(crate) fn enabled(&self) -> bool {
        self.protection.mode != ProtectionMode::Disabled
    }

    /// Go: `(*Encoder).resetMeasurementLocked` (encoder.go:257-262).
    fn reset_measurement(&mut self) {
        self.measured_percent = 0;
        self.overhead_updated_at = 0;
        self.sent_media_bytes = 0;
        self.sent_repair_bytes = 0;
    }

    /// Go: `(*Encoder).SetMeasurementLayer` (encoder.go:271-280). Frames of different
    /// spatial layers have different packet counts, so a layer change restarts the
    /// measurement.
    pub(crate) fn set_measurement_layer(&mut self, layer: i32) {
        if self.measured_layer == layer {
            return;
        }
        self.measured_layer = layer;
        self.reset_measurement();
        self.overhead_percent = self.configured_percent;
    }

    /// Go: `(*Encoder).SetProtectionPercent` (encoder.go:284-290). Zero is the disabled
    /// path, so "0 %" and "no preset" are the same state.
    pub(crate) fn set_protection_percent(&mut self, percent: u32) {
        if percent == 0 {
            self.set_protection(Protection::default());
            return;
        }
        self.set_protection(Protection {
            mode: ProtectionMode::Fixed,
            factor: protection_factor_from_percent(percent),
        });
    }

    /// Go: `(*Encoder).OnReceiverReport` (encoder.go:305-307).
    pub(crate) fn on_receiver_report(&mut self, stats: &NetworkStats) {
        self.on_receiver_report_at(now_ns(), stats);
    }

    /// Go: `(*Encoder).onReceiverReport` (encoder.go:309-317).
    pub(crate) fn on_receiver_report_at(&mut self, now: i64, stats: &NetworkStats) {
        if self.closed {
            return;
        }
        self.adaptive.update(now, stats);
        let (delta, key) = self.effective_factors();
        self.set_factors(delta, key);
    }

    /// Go: `(*Encoder).ProtectionFactors` (encoder.go:321-325).
    pub(crate) fn protection_factors(&self) -> (u8, u8) {
        (self.delta_factor, self.key_factor)
    }

    /// Go: `(*Encoder).effectiveFactorsLocked` (encoder.go:329-340) — the requested mode
    /// applied on top of the adaptive factors, like libwebrtc's `ApplyProtectionOverride`.
    fn effective_factors(&self) -> (u8, u8) {
        match self.protection.mode {
            ProtectionMode::Fixed => (self.protection.factor, self.protection.factor),
            ProtectionMode::Adaptive => (self.adaptive.delta_factor, self.adaptive.key_factor),
            ProtectionMode::Minimum => (
                self.adaptive.delta_factor.max(self.protection.factor),
                self.adaptive.key_factor.max(self.protection.factor),
            ),
            ProtectionMode::Disabled => (0, 0),
        }
    }

    /// Go: `(*Encoder).setFactorsLocked` (encoder.go:342-353).
    fn set_factors(&mut self, delta: u8, key: u8) {
        self.delta_factor = delta;
        self.key_factor = key;
        if delta == 0 && key == 0 {
            // Nothing will be sent, so the measurement would never refresh.
            self.count = 0;
            self.reset_measurement();
        }
        // Reserve for delta frames; key frames are rare and are not reserved for.
        self.configured_percent = protection_factor_to_percent(delta);
        self.configured_overhead = self.configured_percent;
        self.overhead_percent = self.configured_percent.max(self.measured_percent);
    }

    /// Go: `(*Encoder).OverheadPercent` (encoder.go:359-361).
    pub(crate) fn overhead_percent(&self) -> u32 {
        self.overhead_percent
    }

    /// Go: `(*Encoder).Overhead` (encoder.go:383-389).
    pub(crate) fn overhead(&self) -> OverheadEstimate {
        OverheadEstimate {
            configured_percent: self.configured_overhead,
            layer_percent: self.overhead_percent,
            layer: self.measured_layer,
        }
    }

    /// Go: `(*Encoder).RecordSent` (encoder.go:395-415). Returns the telemetry callback's
    /// arguments when the encoder has a sink, i.e. when Go would call `onSent` — which
    /// happens even when protection is disabled and the accounting below was refused.
    pub(crate) fn record_sent(
        &mut self,
        packets: usize,
        payload_bytes: usize,
        rtp_bytes: usize,
    ) -> Option<(usize, usize)> {
        self.record_sent_at(now_ns(), packets, payload_bytes, rtp_bytes)
    }

    /// [`FecEncoder::record_sent`] with the clock supplied, for the graded replay.
    pub(crate) fn record_sent_at(
        &mut self,
        now: i64,
        packets: usize,
        payload_bytes: usize,
        rtp_bytes: usize,
    ) -> Option<(usize, usize)> {
        if packets == 0 {
            return None;
        }
        if !self.closed && self.protection.mode != ProtectionMode::Disabled {
            self.sent_repair_bytes = self.sent_repair_bytes.wrapping_add(rtp_bytes as u64);
            if self.sent_media_bytes != 0
                && (self.overhead_updated_at == 0
                    || now - self.overhead_updated_at >= OVERHEAD_UPDATE_INTERVAL_NS)
            {
                self.measured_percent = ((self.sent_repair_bytes * 100 + self.sent_media_bytes - 1)
                    / self.sent_media_bytes) as u32;
                self.overhead_percent = self.configured_percent.max(self.measured_percent);
                self.overhead_updated_at = now;
                self.sent_media_bytes = 0;
                self.sent_repair_bytes = 0;
            }
        }
        self.on_sent.then_some((packets, payload_bytes))
    }

    /// Go: `(*Encoder).Close` (encoder.go:418-425). Queued packets generate no repairs after
    /// an unbind; the sequence state stays readable so the next binding can seed from it.
    pub(crate) fn close(&mut self) {
        self.closed = true;
        self.count = 0;
        self.media = None;
        self.encoder = None;
    }

    pub(crate) fn closed(&self) -> bool {
        self.closed
    }

    /// The requested protection, as `SelEncoderProtection` reads it back.
    pub(crate) fn protection(&self) -> Protection {
        self.protection
    }

    /// The accumulating group length, as `SelEncoderGroupCount` reads it back.
    pub(crate) fn group_count(&self) -> usize {
        self.count
    }

    /// Whether repair storage exists yet, as `SelEncoderStorageAllocated` reads it back
    /// (`e.media != nil`).
    pub(crate) fn storage_allocated(&self) -> bool {
        self.media.is_some()
    }

    /// The frame latch, as `SelEncoderFrame` reads it back.
    pub(crate) fn frame(&self) -> (u32, bool) {
        (self.frame_timestamp, self.frame_key)
    }

    /// The overhead counters, as `SelEncoderMeasurement` reads them back:
    /// `(sentMediaBytes, sentRepairBytes, overheadUpdatedAt, measuredPercent)`.
    pub(crate) fn measurement(&self) -> (u64, u64, i64, u32) {
        (
            self.sent_media_bytes,
            self.sent_repair_bytes,
            self.overhead_updated_at,
            self.measured_percent,
        )
    }

    /// The rate window, as `SelEncoderAdaptiveRates` reads it back.
    pub(crate) fn adaptive_rates(&self) -> AdaptiveRates {
        AdaptiveRates {
            bitrate_kbps_bits: self.adaptive.bitrate_kbps.to_bits(),
            frame_rate_bits: self.adaptive.frame_rate.to_bits(),
            packets_per_frame_bits: self.adaptive.packets_per_frame.filtered.to_bits(),
            packets_per_frame_key_bits: self.adaptive.packets_per_frame_key.filtered.to_bits(),
            frame_bytes: self.adaptive.frame_bytes,
            window_bytes: self.adaptive.window_bytes,
        }
    }

    /// The adaptive factors before the protection override, as `SelEncoderAdaptiveFactors`
    /// reads them back.
    pub(crate) fn adaptive_factors(&self) -> (u8, u8) {
        (self.adaptive.delta_factor, self.adaptive.key_factor)
    }
}

/// The 12-byte fixed RTP header of a repair packet, i.e. the `rtp.Header` literal of
/// encoder.go:217-223 after both overwrites. `RtpHeader::marshal` would work too, but a
/// repair has no CSRC list or extensions to size, and pinning the layout here keeps every
/// allocation at `12 + payload`.
fn repair_header(
    payload_type: u8,
    sequence_number: u16,
    timestamp: u32,
    ssrc: u32,
) -> [u8; BASE_RTP_HEADER_SIZE] {
    let mut out = [0u8; BASE_RTP_HEADER_SIZE];
    out[0] = 2 << 6; // Version 2, no padding, no extension, empty CSRC list
    out[1] = payload_type; // Marker stays clear
    out[2..4].copy_from_slice(&sequence_number.to_be_bytes());
    out[4..8].copy_from_slice(&timestamp.to_be_bytes());
    out[8..12].copy_from_slice(&ssrc.to_be_bytes());
    out
}

// ------------------------------------------------------------------ loss aggregator

/// Go: `LossAggregator` (loss_aggregator.go:36-79).
///
/// A receiver can report every few packets — with each NACK, say — and the fraction lost
/// of such a report is very noisy: one loss in four reads as 25 %. Fed straight into the
/// max-window filter those samples overestimate loss several times over, so the aggregator
/// derives expected and lost packets from the cumulative counters instead and answers only
/// once it covers at least [`MIN_LOSS_SAMPLE_PACKETS`] expected packets.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct LossAggregator {
    initialized: bool,
    highest_seq: u32,
    total_lost: u32,
    expected: i64,
    lost: i64,
}

impl LossAggregator {
    /// Go: `(*LossAggregator).Update` (loss_aggregator.go:48-75). `None` is Go's `false`
    /// second result: no sample yet, or the stream was treated as reset.
    pub(crate) fn update(&mut self, highest_seq: u32, total_lost: u32) -> Option<u8> {
        if !self.initialized {
            self.reset(highest_seq, total_lost);
            return None;
        }
        let expected =
            i32::wrapping_sub(highest_seq.wrapping_sub(self.highest_seq) as i32, 0) as i64;
        if expected < 0 || expected > MAX_LOSS_SAMPLE_SEQUENCE_JUMP {
            self.reset(highest_seq, total_lost);
            return None;
        }
        // The cumulative number of packets lost is a signed 24-bit value.
        let lost = ((((total_lost.wrapping_sub(self.total_lost) as u32) << 8) as i32) >> 8) as i64;
        self.highest_seq = highest_seq;
        self.total_lost = total_lost;
        self.expected += expected;
        // Duplicates can make the cumulative loss decrease.
        self.lost = (self.lost + lost).max(0);
        if self.expected < MIN_LOSS_SAMPLE_PACKETS {
            return None;
        }
        let fraction = ((self.lost.min(self.expected) << 8) / self.expected).min(255) as u8;
        self.expected = 0;
        self.lost = 0;
        Some(fraction)
    }

    /// Go: `(*LossAggregator).reset` (loss_aggregator.go:77-79).
    fn reset(&mut self, highest_seq: u32, total_lost: u32) {
        *self = Self {
            initialized: true,
            highest_seq,
            total_lost,
            expected: 0,
            lost: 0,
        };
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn reserved_limit_keeps_every_repair_inside_the_media_bound() {
        // encoder.go:39 — the reservation is the FEC header plus a bare RTP header plus the
        // widest extension block, so a media packet at the limit still yields a repair that
        // fits `maxMediaPacketSize`, which is the receiver's own buffer size.
        assert_eq!(MAX_ENCODER_MEDIA_PACKET_SIZE, 1452);
        assert!(
            MAX_ENCODER_MEDIA_PACKET_SIZE + BASE_FEC03_HEADER_SIZE + 12 + 16
                <= MAX_MEDIA_PACKET_SIZE
        );
        // The group cap is what forces the third mask, and 110 bits is what the three
        // masks can represent.
        assert_eq!(MAX_MEDIA_PACKETS, 110);
        assert_eq!(15 + 31 + 63, 109);
    }

    #[test]
    fn percent_round_trips_to_itself() {
        // protection.go:71-75 — the forward conversion truncates, the reverse rounds.
        for percent in 0..=140u32 {
            let factor = protection_factor_from_percent(percent);
            let back = protection_factor_to_percent(factor);
            if percent <= MAX_PROTECTION_PERCENT {
                assert_eq!(back, percent, "round trip of {percent}");
            }
        }
        // The publish presets are the truncating values, not the rounded ones.
        assert_eq!(protection_factor_from_percent(15), 38);
        assert_eq!(protection_factor_from_percent(25), 63);
        assert_eq!(protection_factor_from_percent(35), 89);
        assert_eq!(protection_factor_from_percent(101), 255);
    }

    #[test]
    fn interleaved_coverage_matches_pion() {
        // flexfec_coverage.go:88-97: with 48 media and 7 repairs, slot j covers j, j+7, ...
        let mut cov = ProtectionCoverage::new();
        cov.update_coverage(48, 7);
        assert_eq!(cov.covered_by(0), vec![0, 7, 14, 21, 28, 35, 42]);
        // Index 48 is past the 48-packet block, so the last slot covers six packets.
        assert_eq!(cov.covered_by(6), vec![6, 13, 20, 27, 34, 41]);
        // The three wire chunks split the 110-bit span at 15 and 46, so an interleaved slot
        // of a 48-packet block reaches into the second chunk but not the third: slot 0 covers
        // indices 0, 7, 14 in chunk one and 21, 28, 35, 42 in chunk two.
        let m = cov.packet_masks[0];
        assert_eq!(extract_mask1(m), 0b0100_0000_1000_0001);
        // Chunk two numbers its bits from index 15 downwards, so index 21 lands on 45-21.
        assert_eq!(
            extract_mask2(m),
            (1 << 24) | (1 << 17) | (1 << 10) | (1 << 3)
        );
        assert_eq!(extract_mask3_03(m), 0);
        // A single repair covering the whole 48-packet block is what needs the third chunk,
        // which is the `size-limit-48x-mask3` row's claim (encoder.go:189, mask 32 bytes).
        cov.update_coverage(48, 1);
        let wide = cov.packet_masks[0];
        assert_eq!(extract_mask1(wide), 0x7fff);
        assert_eq!(extract_mask2(wide), 0x7fff_ffff);
        // Chunk three is likewise most-significant-first: indices 46 and 47 are its top
        // two bits after the K bit, i.e. 0b0110... of a uint64.
        assert_eq!(extract_mask3_03(wide), 0x6000_0000_0000_0000);
        // Re-asking with the same shape keeps the map (flexfec_coverage.go:72-76). The reuse
        // is observable rather than assumed: a mutation to slot 0 survives a same-shape
        // re-ask and is wiped by a reshaped one.
        cov.packet_masks[0].lo ^= 1;
        cov.update_coverage(48, 1);
        assert_eq!(cov.packet_masks[0].lo, wide.lo ^ 1);
        cov.update_coverage(48, 7);
        assert_eq!(cov.packet_masks[0], m);
    }

    #[test]
    fn bit_array_is_msb_first() {
        let mut b = BitArray::default();
        b.set_bit(0);
        assert_eq!(b.lo, 1u64 << 63);
        b.set_bit(64);
        assert_eq!(b.hi, 1u64 << 63);
        assert_eq!(b.get_bit(0), 1);
        assert_eq!(b.get_bit(1), 0);
        assert_eq!(b.get_bit(64), 1);
        b.reset();
        assert_eq!(b, BitArray::default());
    }

    #[test]
    fn loss_filter_keeps_the_boundary_spike() {
        // protection.go:298-300 — unlike libwebrtc, the sample that closes a window is kept.
        let mut f = LossFilter::new();
        assert_eq!(f.filtered_loss(0, 10), 10);
        assert_eq!(f.filtered_loss(999, 200), 200);
        assert_eq!(f.filtered_loss(1000, 3), 200);
        let (loss, times, short) = f.state();
        assert_eq!(short, 0);
        assert_eq!(times[0], 1000);
        // The window that closed stores max(shortMax, 3), i.e. the spike, which is the
        // divergence from libwebrtc this comment marks.
        assert_eq!(loss[0], 200);
        assert_eq!(times[1], 0);
        assert_eq!(loss[1], 10);
    }

    #[test]
    fn loss_aggregator_waits_for_twenty_expected() {
        // loss_aggregator.go:67 — fewer than 20 expected packets never produce a sample.
        let mut a = LossAggregator::default();
        assert_eq!(a.update(100, 0), None);
        assert_eq!(a.update(104, 1), None);
        // 20 expected, 5 lost, so the Q8 fraction is min(5 * 256 / 20, 255) = 64.
        assert_eq!(a.update(120, 5), Some(64));
        // A backward step is a stream reset, not a negative sample.
        assert_eq!(a.update(110, 5), None);
        assert_eq!(a.update(110, 5), None);
    }

    #[test]
    fn protection_normalises_out_of_range_modes() {
        // encoder.go:235-240.
        let mut e = FecEncoder::new(115, 0x1357_9bdf, 7000, false, 1_700_000_000_000_000_000);
        e.set_protection(Protection {
            mode: ProtectionMode::Fixed,
            factor: 63,
        });
        assert_eq!(
            e.protection(),
            Protection {
                mode: ProtectionMode::Fixed,
                factor: 63
            }
        );
        e.set_protection(Protection {
            mode: ProtectionMode::Adaptive,
            factor: 63,
        });
        assert_eq!(e.protection().factor, 0, "adaptive clears the factor");
        e.set_protection(Protection {
            mode: ProtectionMode::Minimum,
            factor: 200,
        });
        assert_eq!(e.protection().factor, 200);
        assert!(e.enabled());
        e.set_protection_percent(0);
        assert_eq!(e.protection().mode, ProtectionMode::Disabled);
        assert!(!e.enabled());
    }

    #[test]
    fn saturating_casts_follow_go() {
        assert_eq!(saturate_uint8(f64::NAN), 0);
        assert_eq!(saturate_uint8(-0.5), 0);
        assert_eq!(saturate_uint8(255.5), 255);
        assert_eq!(saturate_uint8(0.99), 0);
        assert_eq!(saturate_uint16(65535.5), 65535);
        assert_eq!(saturate_int(f64::INFINITY), i32::MAX as i64);
        assert_eq!(saturate_int(-1.0), 0);
        // convertFECRate(0) is 0.5 truncated, not 1.
        assert_eq!(convert_fec_rate(0), 0);
        assert_eq!(convert_fec_rate(255), 255);
        assert_eq!(convert_fec_rate(128), 255);
    }

    #[test]
    fn boost_code_rate_key_uses_the_uint8_ratio() {
        assert_eq!(boost_code_rate_key(5, 20), 4);
        assert_eq!(boost_code_rate_key(3, 15), 5);
        assert_eq!(boost_code_rate_key(0, 60), 2);
        // A key count below the delta count truncates to 0, so the floor wins.
        assert_eq!(boost_code_rate_key(20, 3), 2);
    }
}
