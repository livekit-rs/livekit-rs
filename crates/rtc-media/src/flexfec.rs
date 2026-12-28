// Copyright 2026 livekit-rs contributors. Apache-2.0.
//! FlexFEC-03 收流恢复解码器（移植 `pkg/sfu/flexfec/decoder.go` + `protection.go`）。
//!
//! 见 SPEC-0079 U1d。该模块刻意只处理**字节**：输入是被保护包与修复包的完整 RTP 头字节 +
//! payload，输出重建后的 RTP 头字节 + payload，因此不依赖 str0m 或 pion 的包头表示，也能与
//! `pion/interceptor` 生成的跨语言字节向量逐字节对照。
//!
//! # 源与行号引用
//! 逐行对应 LiveKit Server v1.14.1 `pkg/sfu/flexfec/decoder.go`；下文注释里的 `decoder.go:NN`
//! 就是它的行号，`packet.go:NN` 是 pinned `pion/rtp@v1.10.6`。恢复算法本身源自
//! pion/interceptor `pkg/flexfec/flexfec_decoder_03.go`（MIT）。Go 版声明的与 pion 的差异
//! （decoder.go:22-29）在这里同样成立：只在真正保留时拷贝修复包、掩码按需展开、直接异或存储的
//! RTP 线格式字节、失败的恢复不产出空包、保留计数指标。
//!
//! # 两处刻意的接口差异（行为不变）
//! * Go 用 `MediaPacketLookup func(seq uint16, dst []byte) (int, error)`（decoder.go:100）；
//!   这里是 [`MediaPacketLookup`] trait：`Some(n)` 等价于 Go 的 `(n, nil)`，`None` 等价于任何
//!   error —— 也就是 `errMediaPacketNotFound`（decoder.go:52、332-340）以及
//!   `buffer_base.go:1086-1101` 里桶中不存在、序号无法映射、**被 RTX 修复过**的三种情况。
//!   被 RTX 修复的序号因此不参与异或，这与 Go 一致。查找器在 `decode_fec` 调用时以
//!   `&mut dyn` 传入，而不是像 Go 那样存在 `Decoder` 字段里：解码器要活在被它查询的包存储内部，
//!   Rust 不能自引用。
//! * Go 的 `DecodeFEC(*rtp.Packet)` 是单入口并按 SSRC 分派（decoder.go:150-166）。这里同样保留
//!   单入口 [`FlexFecDecoder::decode_fec`]：SSRC/seq 直接读头字节 8..12 与 2..4，媒体包也从这里
//!   进（对应 Go 的 `case d.protectedSSRC`），没有单独的 observe 公共方法。
//!
//! # 明确不做的事
//! * `repair-window=10000000` 在 Go 里既不被解析也不被约束（只作为 SDP 属性透传），这里同样
//!   不发明任何窗口。
//! * 没有 odd-R / 动态掩码 / FlexFrameNumber 奇偶处理：Go 没有（decoder.go:507-573 直接拒绝
//!   R 与 F 位），所以这里也没有。
//! * 不引入日志 crate；Go 的 `logger.Debugw/Infow` 行以注释保留在原位置。

use std::fmt;

/// Go: `mediaPacketsBeforeGapCheck` (decoder.go:58) — number of media arrivals before
/// sequence gaps trigger a state reset.
const MEDIA_PACKETS_BEFORE_GAP_CHECK: usize = 100;

/// Go: `maxFECPackets` (decoder.go:60) — maximum number of FEC packets retained.
const MAX_FEC_PACKETS: usize = 100;

/// Go: `maxMediaPacketSize` (decoder.go:64) — matches the maximum packet size of the
/// primary RTP packet bucket, and the size of `Decoder.mediaPacketBuf`.
const MAX_MEDIA_PACKET_SIZE: usize = 1500;

/// Go: packet-mask data-bit widths (decoder.go:75-77).
pub(crate) const FEC_MASK0_BITS: u16 = 15;
pub(crate) const FEC_MASK1_BITS: u16 = 31;
pub(crate) const FEC_MASK2_BITS: u16 = 63;

/// Go: `maxProtectedPackets` (decoder.go:62) — sequence numbers represented by the three masks.
pub(crate) const MAX_PROTECTED_PACKETS: usize =
    (FEC_MASK0_BITS + FEC_MASK1_BITS + FEC_MASK2_BITS) as usize;

/// Go: FlexFEC-03 header bit constants (decoder.go:70-72).
/// <https://datatracker.ietf.org/doc/html/draft-ietf-payload-flexible-fec-scheme-03#section-6.1>
const FEC_RETRANSMISSION_BIT: u8 = 0x80; // R bit, first FEC header byte
const FEC_INFLEXIBLE_BIT: u8 = 0x40; // F bit, first FEC header byte
const FEC_MASK_K_BIT: u8 = 0x80; // K bit, terminates the run of packet-mask chunks

/// Go: value masks that clear the K bit of each packet-mask chunk (decoder.go:80-82).
const FEC_MASK0_VALUE: u16 = 0x7FFF;
const FEC_MASK1_VALUE: u32 = 0x7FFF_FFFF;
const FEC_MASK2_VALUE: u64 = 0x7FFF_FFFF_FFFF_FFFF;

/// Go: the inline `0x3fff` bound in `discardOldFECPackets` (decoder.go:194). The retained
/// sequence span stays well below half of the sequence space, which keeps ordering unambiguous
/// across wrap-around and reduces the chance of decoding against stale state.
const OLD_FEC_SEQ_DIFF: u16 = 0x3FFF;

/// Go: `rtp.ExtensionProfileOneByte` / `ExtensionProfileTwoByte` (pion packet.go:56-59).
const EXTENSION_PROFILE_ONE_BYTE: u16 = 0xBEDE;
const EXTENSION_PROFILE_TWO_BYTE: u16 = 0x1000;

/// Go: `ExtensionProfileTwoByte` is matched with a `& 0xfff0` mask inside `zeroExtensions` only
/// (decoder.go:372); pion's own `Header.Unmarshal`/`MarshalTo` compare it exactly.
const EXTENSION_PROFILE_TWO_BYTE_MASK: u16 = 0xFFF0;

/// Go: the error sentinels of decoder.go:44-54. Every variant cites the line that produces it;
/// `MediaPacketNotFound` (decoder.go:52) has no variant here because the Rust lookup signals it
/// with `None` (see the module header).
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)] // reason: error classes surface once the upstream receive path logs them.
pub(crate) enum FlexFecError {
    /// Go: `errPacketTruncated` (decoder.go:45; produced at :509, :541, :551).
    PacketTruncated { len: usize },
    /// Go: `errRetransmissionBitSet` (decoder.go:46; produced at :514).
    RetransmissionBitSet,
    /// Go: `errInflexibleGeneratorMatrix` (decoder.go:47; produced at :519).
    InflexibleGeneratorMatrix,
    /// Go: `errMultipleSSRCProtection` (decoder.go:48; produced at :524).
    MultipleSsrcProtection { count: u8 },
    /// Go: `errLastOptionalMaskKBitSetToFalse` (decoder.go:49; produced at :560).
    LastOptionalMaskKBitSetToFalse,
    /// Go: `errEmptyMask` (decoder.go:50; logged at :236).
    EmptyMask,
    /// Go: `errUnknownProtectedSSRC` (decoder.go:51; logged at :227 with `expectedSSRC` and
    /// `protectedSSRC` as separate structured fields, never inside the error text).
    UnknownProtectedSsrc { expected: u32, protected: u32 },
    /// Go: `fmt.Errorf("%w: protected packet length %d", errInvalidRecoveredPacketSize, n)`
    /// (decoder.go:417 and :456) — a looked-up member shorter than a fixed RTP header.
    ProtectedPacketSize { len: usize },
    /// Go: `fmt.Errorf("%w: recovered packet length %d", errInvalidRecoveredPacketSize, n)`
    /// (decoder.go:442) — `payloadLength` is the whole recovered packet length plus 12.
    RecoveredPacketLength { len: usize },
    /// Go: the plain `fmt.Errorf("cannot recover with %d missing packets", missing)` (:434),
    /// which is not a sentinel error. Unreachable from `attemptRecovery` because it re-checks the
    /// count first, but kept for byte-for-byte control flow parity.
    NotSingleMissing { missing: usize },
    /// Go: `fmt.Errorf("unmarshal recovered: %w", err)` (:465) — pion `rtp.Packet.Unmarshal`
    /// rejected the reconstructed bytes.
    RecoveredHeaderInvalid(&'static str),
}

impl fmt::Display for FlexFecError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            // Messages mirror the Go format strings cited above.
            Self::PacketTruncated { len } => write!(f, "packet truncated: length {len}"),
            Self::RetransmissionBitSet => {
                write!(f, "packet with retransmission bit set not supported")
            }
            Self::InflexibleGeneratorMatrix => {
                write!(f, "packet with inflexible generator matrix not supported")
            }
            Self::MultipleSsrcProtection { count } => {
                write!(f, "multiple ssrc protection not supported: count {count}")
            }
            Self::LastOptionalMaskKBitSetToFalse => {
                write!(f, "k-bit of last optional mask is set to false")
            }
            Self::EmptyMask => write!(f, "empty fec packet mask"),
            Self::UnknownProtectedSsrc { .. } => {
                write!(f, "fec is protecting unknown ssrc")
            }
            Self::ProtectedPacketSize { len } => {
                write!(f, "invalid recovered packet size: protected packet length {len}")
            }
            Self::RecoveredPacketLength { len } => {
                write!(f, "invalid recovered packet size: recovered packet length {len}")
            }
            Self::NotSingleMissing { missing } => {
                write!(f, "cannot recover with {missing} missing packets")
            }
            Self::RecoveredHeaderInvalid(reason) => {
                write!(f, "unmarshal recovered: {reason}")
            }
        }
    }
}

/// Go: `DecoderStats` (decoder.go:85-96). Snapshot through [`FlexFecDecoder::stats`]
/// (Go's `Decoder.Stats`, decoder.go:143).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct FecStats {
    /// FEC packets fed to the decoder (decoder.go:88).
    pub(crate) fec_packets_received: u64,
    /// FEC bytes fed to the decoder, i.e. RTP payload sizes (decoder.go:90).
    pub(crate) fec_bytes_received: u64,
    /// FEC packets that could not be used: parse failures, foreign protected SSRC, empty masks
    /// and duplicates (decoder.go:91-93).
    pub(crate) fec_packets_discarded: u64,
    /// Media packets reconstructed from FEC (decoder.go:95).
    pub(crate) packets_recovered: u64,
}

/// Go: `MediaPacketLookup func(sequenceNumber uint16, dst []byte) (int, error)`
/// (decoder.go:100). The caller serializes access with writes to the underlying packet store.
///
/// Contract, taken from Go's implementation at `buffer_base.go:1086-1101`:
/// * `dst` is 1500 bytes ([`MAX_MEDIA_PACKET_SIZE`]), the size of Go's `mediaPacketBuf`.
/// * The returned length is the length of the **complete wire packet** (RTP header followed by
///   payload), because the recovery XOR reads header bytes 0..8 and payload from offset 12 of the
///   same buffer (decoder.go:423-431, :458-460). Go reads it from `bucket.GetPacket`, which
///   returns exactly what was stored.
/// * `None` means "not usable": unknown sequence number, unresolvable sequence-number adjustment,
///   or a sequence number that was repaired by RTX. Returning `None` for RTX-repaired packets is
///   what keeps them out of the XOR.
/// * Implementations must not write more than `dst.len()` bytes nor report more.
pub(crate) trait MediaPacketLookup {
    fn lookup(&mut self, seq: u16, dst: &mut [u8]) -> Option<usize>;
}

/// Lets callers hand the decoder a closure, which is the closest Rust form of Go's func value.
impl<F: FnMut(u16, &mut [u8]) -> Option<usize>> MediaPacketLookup for F {
    fn lookup(&mut self, seq: u16, dst: &mut [u8]) -> Option<usize> {
        self(seq, dst)
    }
}

/// A media packet reconstructed from FEC. Go returns `*rtp.Packet` (decoder.go:150); the caller
/// serializes it with `Header.MarshalTo` before injecting it into the pipeline
/// (`buffer_base.go:1209`), so `header` here holds exactly those bytes and `payload` holds
/// `Packet.Payload`, i.e. everything after the header length pion's `Unmarshal` reports.
#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(dead_code)] // reason: `seq`/`timestamp` are asserted by the sealed-corpus test; the pipeline only ingests `wire()`.
pub(crate) struct RecoveredPacket {
    /// Complete RTP header as it appears on the wire: 12 fixed bytes, CSRC list, and the
    /// extension profile block plus extension bytes when the X bit is set.
    pub(crate) header: Vec<u8>,
    /// Recovered RTP payload.
    pub(crate) payload: Vec<u8>,
    /// The missing sequence number that was written into header bytes 2..4 (decoder.go:444).
    pub(crate) seq: u16,
    /// The timestamp recovered from the TS-recovery field (decoder.go:410-431).
    pub(crate) timestamp: u32,
}

impl RecoveredPacket {
    /// Go: `rtp.Packet.MarshalTo` on a recovered packet, which is what `getMediaPacket` feeds
    /// back into the XOR when a later FEC mask references it (decoder.go:327-331). It is also the
    /// form the pipeline ingests a recovery through (`buffer_base.go:1209-1216`).
    pub(crate) fn wire(&self) -> Vec<u8> {
        let mut out = Vec::with_capacity(self.header.len() + self.payload.len());
        out.extend_from_slice(&self.header);
        out.extend_from_slice(&self.payload);
        out
    }
}

/// Go: `flexFEC` (decoder.go:486-493). Go keeps `payload []byte` aliasing the retained packet;
/// Rust keeps the offset into [`FecPacketState::payload`] instead, which is what Go's re-slice at
/// decoder.go:248 computes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct FlexFec {
    protected_ssrc: u32,
    seq_num_base: u16,
    mask0: u16,
    mask1: u32,
    mask2: u64,
    /// Offset of the repair payload inside the FEC packet's RTP payload. Go slices at
    /// `rawPacketMask[2..]` / `[6..]` / `[14..]` with `rawPacketMask = data[18..]`
    /// (decoder.go:529, :538, :548, :558), i.e. 20 / 24 / 32.
    payload_start: usize,
}

impl FlexFec {
    /// Go: `flexFEC.protectedSequences` (decoder.go:495-505) into a fixed array, mirroring the
    /// `[maxProtectedPackets]uint16` stack buffer at decoder.go:307 and :404. Returns the array
    /// and the number of valid entries.
    fn protected_sequences(&self) -> ([u16; MAX_PROTECTED_PACKETS], usize) {
        let mut out = [0u16; MAX_PROTECTED_PACKETS];
        let mut n = append_mask_sequences(
            &mut out,
            0,
            u64::from(self.mask0),
            FEC_MASK0_BITS,
            self.seq_num_base,
        );
        if self.mask1 != 0 {
            n = append_mask_sequences(
                &mut out,
                n,
                u64::from(self.mask1),
                FEC_MASK1_BITS,
                self.seq_num_base.wrapping_add(FEC_MASK0_BITS),
            );
        }
        if self.mask2 != 0 {
            n = append_mask_sequences(
                &mut out,
                n,
                self.mask2,
                FEC_MASK2_BITS,
                self.seq_num_base
                    .wrapping_add(FEC_MASK0_BITS + FEC_MASK1_BITS),
            );
        }
        (out, n)
    }
}

/// Go: `fecPacketState` (decoder.go:481-484). Go retains the whole cloned `*rtp.Packet`; only
/// `packet.SequenceNumber` (:210, :252-258) and `packet.Payload` (:403, :450) are ever read, so
/// the Rust state keeps the sequence number and the cloned payload bytes.
#[derive(Debug, Clone)]
struct FecPacketState {
    seq: u16,
    /// Go: `fecPkt.Clone().Payload` (decoder.go:246).
    payload: Vec<u8>,
    flex: FlexFec,
}

/// Go: `Decoder` (decoder.go:105-117). Recovers lost media packets of a single protected SSRC
/// from a FlexFEC-03 repair stream. Not safe for concurrent use; the owning buffer serializes
/// access (decoder.go:103-104).
pub(crate) struct FlexFecDecoder {
    fec_ssrc: u32,
    protected_ssrc: u32,
    /// Go: `SetMutableExtensionIDs` (decoder.go:133-141).
    mutable_ext_ids: Vec<u8>,
    /// Go: `mediaPacketBuf [maxMediaPacketSize]byte` (decoder.go:111).
    media_packet_buf: [u8; MAX_MEDIA_PACKET_SIZE],
    newest_media_seq: u16,
    media_packets_seen: usize,
    has_newest_media_seq: bool,
    /// Go: `receivedFECPackets []fecPacketState`, kept sorted by sequence number (decoder.go:115).
    received_fec_packets: Vec<FecPacketState>,
    stats: FecStats,
}

impl FlexFecDecoder {
    /// Go: `NewDecoder(fecSSRC, protectedSSRC, mediaPacketLookup, logger)` (decoder.go:119-131)
    /// plus `SetMutableExtensionIDs` (:139). The mutable-extension list is a constructor argument
    /// here because the module takes the lookup at call time instead of storing it.
    pub(crate) fn new(
        fec_ssrc: u32,
        protected_ssrc: u32,
        mutable_ext_ids: impl IntoIterator<Item = u8>,
    ) -> Self {
        Self {
            fec_ssrc,
            protected_ssrc,
            mutable_ext_ids: mutable_ext_ids.into_iter().collect(),
            media_packet_buf: [0u8; MAX_MEDIA_PACKET_SIZE],
            newest_media_seq: 0,
            media_packets_seen: 0,
            has_newest_media_seq: false,
            received_fec_packets: Vec::new(),
            stats: FecStats::default(),
        }
    }

    /// Go: `SetMutableExtensionIDs` (decoder.go:139-141). These are the header extensions the
    /// sender writes *after* generating FEC (abs-send-time, transport-wide sequence number);
    /// libwebrtc protects them as zeros and zeroes them again before recovery, otherwise the
    /// recovered packet gets wrong bytes when header layouts in a group differ, e.g. when one
    /// packet uses two-byte extension headers.
    #[allow(dead_code)] // reason: alternative to the constructor argument, kept for parity.
    pub(crate) fn set_mutable_extension_ids(&mut self, ids: impl IntoIterator<Item = u8>) {
        self.mutable_ext_ids = ids.into_iter().collect();
    }

    /// Go: `Decoder.Stats` (decoder.go:143-145).
    pub(crate) fn stats(&self) -> FecStats {
        self.stats
    }

    /// Go: `Decoder.DecodeFEC` (decoder.go:150-166). Ingests a packet of either the FEC stream
    /// (`fec_ssrc`) or the protected media stream (`protected_ssrc`) and returns the media
    /// packets that became recoverable. Ownership of the returned packets transfers to the caller
    /// (decoder.go:149); the decoder never retains references to the caller's buffers
    /// (decoder.go:244-248).
    pub(crate) fn decode_fec(
        &mut self,
        header: &[u8],
        payload: &[u8],
        lookup: &mut dyn MediaPacketLookup,
    ) -> Vec<RecoveredPacket> {
        // Go switches on `receivedPacket.SSRC` (:151); the byte API reads the fields straight from
        // the wire header, at pion's offsets (packet.go:147-149). A header shorter than 12 bytes
        // cannot exist for a parsed `rtp.Packet`, so it is ignored silently.
        let (Some(seq), Some(ssrc)) = (be_u16_at(header, 2), be_u32_at(header, 8)) else {
            return Vec::new();
        };

        if ssrc == self.fec_ssrc {
            self.stats.fec_packets_received += 1; // decoder.go:153
            self.stats.fec_bytes_received += payload.len() as u64; // decoder.go:154
            self.discard_old_fec_packets(seq); // decoder.go:155
            // Go only uses the returned error for a `logger.Debugw` line; the counters move
            // inside `insert_fec_packet` exactly where Go moves them.
            let _ = self.insert_fec_packet(seq, payload, lookup); // decoder.go:156
        } else if ssrc == self.protected_ssrc {
            self.observe_media_packet(seq); // decoder.go:158
        } else {
            // Go: `default: return nil` (decoder.go:159-160) — no counters, no recovery pass.
            return Vec::new();
        }

        let recovered = self.attempt_recovery(lookup); // decoder.go:163
        self.stats.packets_recovered += recovered.len() as u64; // decoder.go:164
        recovered
    }

    /// Go: `observeMediaPacket` (decoder.go:168-185).
    fn observe_media_packet(&mut self, sequence_number: u16) {
        if self.has_newest_media_seq
            && self.media_packets_seen >= MEDIA_PACKETS_BEFORE_GAP_CHECK
            && is_newer_seq(self.newest_media_seq, sequence_number)
            && seq_diff(sequence_number, self.newest_media_seq)
                > MEDIA_PACKETS_BEFORE_GAP_CHECK as u16
        {
            // Go: logger.Infow("flexfec: big gap in media sequence numbers - resetting buffers")
            // (decoder.go:172).
            self.received_fec_packets.clear(); // Go: d.receivedFECPackets = nil (:173)
            self.media_packets_seen = 0; // :174
            self.newest_media_seq = sequence_number; // :175
        }

        if !self.has_newest_media_seq || is_newer_seq(self.newest_media_seq, sequence_number) {
            self.newest_media_seq = sequence_number; // :179
            self.has_newest_media_seq = true; // :180
        }
        if self.media_packets_seen < MEDIA_PACKETS_BEFORE_GAP_CHECK {
            self.media_packets_seen += 1; // :182-184
        }
    }

    /// Go: `discardOldFECPackets` (decoder.go:187-206).
    fn discard_old_fec_packets(&mut self, sequence_number: u16) {
        if self.received_fec_packets.is_empty() {
            return;
        }
        let mut to_remove = 0;
        for fec_pkt in &self.received_fec_packets {
            if seq_diff(sequence_number, fec_pkt.seq) > OLD_FEC_SEQ_DIFF {
                to_remove += 1;
            } else {
                // Go: "no need to keep iterating, since receivedFECPackets is sorted" (:197).
                break;
            }
        }
        if to_remove > 0 {
            // Go: clear(list[:toRemove]) then reslice (decoder.go:202-203); `drain` is the same.
            self.received_fec_packets.drain(..to_remove);
        }
    }

    /// Go: `insertFECPacket` (decoder.go:208-266). Returns the Go log error when the packet was
    /// rejected as unusable; every such path has already counted `FECPacketsDiscarded`. The two
    /// silent paths (duplicate sequence number, fully present mask) keep Go's distinction: the
    /// duplicate counts a discard (decoder.go:211) and the complete mask does not (decoder.go:240).
    fn insert_fec_packet(
        &mut self,
        seq: u16,
        payload: &[u8],
        lookup: &mut dyn MediaPacketLookup,
    ) -> Option<FlexFecError> {
        // Go: dedup by sequence number, counted as discarded (decoder.go:209-214).
        if self.received_fec_packets.iter().any(|p| p.seq == seq) {
            self.stats.fec_packets_discarded += 1;
            return None;
        }

        // Go: parse header, discard on error (decoder.go:216-221).
        let flex = match parse_flexfec03_header(payload) {
            Err(err) => {
                self.stats.fec_packets_discarded += 1;
                // Go: logger.Debugw("flexfec: failed to parse header", "error", err) (:219)
                return Some(err);
            }
            Ok(flex) => flex,
        };

        // Go: foreign protected SSRC, discard (decoder.go:223-232).
        if flex.protected_ssrc != self.protected_ssrc {
            self.stats.fec_packets_discarded += 1;
            // Go: logger.Debugw("flexfec: discarding packet protecting foreign ssrc", ...) (:225)
            return Some(FlexFecError::UnknownProtectedSsrc {
                expected: self.protected_ssrc,
                protected: flex.protected_ssrc,
            });
        }

        // Go: empty mask, discard (decoder.go:234-238).
        if flex.mask0 == 0 && flex.mask1 == 0 && flex.mask2 == 0 {
            self.stats.fec_packets_discarded += 1;
            // Go: logger.Debugw("flexfec: discarding packet", "error", errEmptyMask) (:236)
            return Some(FlexFecError::EmptyMask);
        }

        // Go: a mask with nothing missing is dropped *without* counting a discard
        // (decoder.go:240-242), because the packet is not malformed.
        if self.count_missing_packets(&flex, &[], lookup) == 0 {
            return None;
        }

        // Go: "The caller may reuse packet memory after DecodeFEC returns. Take ownership only
        // now that this FEC state needs to be retained." (decoder.go:244-250). The clone is the
        // payload copy plus the sequence number; see `FecPacketState`.
        let state = FecPacketState {
            seq,
            payload: payload.to_vec(),
            flex,
        };
        let state_seq = state.seq;

        // Go: append, then move it into place when it is not newer than its predecessor
        // (decoder.go:251-261). `Vec::remove` + `Vec::insert` reproduce the shift.
        self.received_fec_packets.push(state);
        let len = self.received_fec_packets.len();
        if len > 1 && !is_newer_seq(self.received_fec_packets[len - 2].seq, state_seq) {
            let insert_at = sort_search(len - 1, |i| {
                is_newer_seq(state_seq, self.received_fec_packets[i].seq)
            });
            let state = self
                .received_fec_packets
                .pop()
                .expect("pushed one element above");
            self.received_fec_packets.insert(insert_at, state);
        }

        // Go: cap the retained list (decoder.go:263-265).
        if self.received_fec_packets.len() > MAX_FEC_PACKETS {
            self.remove_fec_packet_at(0);
        }

        None
    }

    /// Go: `attemptRecovery` (decoder.go:268-304). Loops until a full pass recovers nothing, so a
    /// recovery that completes the mask of a FEC packet already passed over fires in the same
    /// call.
    fn attempt_recovery(&mut self, lookup: &mut dyn MediaPacketLookup) -> Vec<RecoveredPacket> {
        let mut recovered_packets: Vec<RecoveredPacket> = Vec::new();
        loop {
            let mut packets_recovered = 0;
            let mut i = 0;
            while i < self.received_fec_packets.len() {
                // Go reads the parsed header in place; `FlexFec` is `Copy`, so take it out of the
                // borrow of the list.
                let flex = self.received_fec_packets[i].flex;
                let packets_missing = self.count_missing_packets(&flex, &recovered_packets, lookup);
                if packets_missing == 0 {
                    // Go: the mask is satisfied, retire it (decoder.go:275-278).
                    self.remove_fec_packet_at(i);
                    continue;
                }
                if packets_missing != 1 {
                    // Go: recovery only ever fires for exactly one missing packet (:280-283).
                    i += 1;
                    continue;
                }

                // Go calls `recoverPacket(&d.receivedFECPackets[i], ...)` and then removes the
                // entry on *both* the success and the failure path (decoder.go:285-295), so taking
                // it out of the list first is equivalent and avoids aliasing `self`.
                let state = self.received_fec_packets.remove(i);
                match self.recover_packet(&state, &recovered_packets, lookup) {
                    Err(_err) => {
                        // Go: logger.Debugw("flexfec: failed to recover packet", "error", err)
                        // then a discard and the removal (decoder.go:286-291). `_err` carries the
                        // Go error class for the wiring's debug log.
                        self.stats.fec_packets_discarded += 1;
                    }
                    Ok(packet) => {
                        // Go: removeFECPacketAt(i) then append (decoder.go:293-295).
                        recovered_packets.push(packet);
                        packets_recovered += 1;
                    }
                }
            }

            if packets_recovered == 0 {
                break; // decoder.go:298-300
            }
        }

        recovered_packets
    }

    /// Go: `countMissingPackets` (decoder.go:306-320). Stops counting above one because every
    /// caller only distinguishes 0 / 1 / more.
    fn count_missing_packets(
        &mut self,
        flex: &FlexFec,
        recovered_packets: &[RecoveredPacket],
        lookup: &mut dyn MediaPacketLookup,
    ) -> usize {
        let (protected_seqs, count) = flex.protected_sequences();
        let mut missing = 0;
        for i in 0..count {
            if self
                .get_media_packet(protected_seqs[i], recovered_packets, lookup)
                .is_none()
            {
                missing += 1;
                if missing > 1 {
                    break; // decoder.go:313-315
                }
            }
        }
        missing
    }

    /// Go: `getMediaPacket` (decoder.go:322-341). Returns the length of the packet copied into
    /// `self.media_packet_buf`, or `None` for any Go error.
    fn get_media_packet(
        &mut self,
        sequence_number: u16,
        recovered_packets: &[RecoveredPacket],
        lookup: &mut dyn MediaPacketLookup,
    ) -> Option<usize> {
        // Go scans the packets recovered in this call first and re-serializes them with
        // `MarshalTo` (decoder.go:327-331). `RecoveredPacket::wire` is that byte string, so a
        // packet recovered earlier in the same call participates in the XOR.
        if let Some(recovered) = recovered_packets.iter().find(|p| p.seq == sequence_number) {
            let raw = recovered.wire();
            // Go: `MarshalTo` returns io.ErrShortBuffer when the packet exceeds dst, which the
            // caller treats as missing (decoder.go:311).
            if raw.len() > self.media_packet_buf.len() {
                return None;
            }
            let n = raw.len();
            self.media_packet_buf[..n].copy_from_slice(&raw);
            return Some(n);
        }

        // Go: `if d.mediaPacketLookup == nil { return 0, errMediaPacketNotFound }` (:332-334) —
        // the caller always supplies a lookup here; a store without the packet returns None.
        let n = lookup.lookup(sequence_number, &mut self.media_packet_buf)?;
        if n > self.media_packet_buf.len() {
            // Go would panic slicing `dst[:n]` (:338); treat a contract violation as missing.
            return None;
        }
        // Go: zero the mutable extensions of the *copy* in mediaPacketBuf (:337-339).
        zero_extensions(&mut self.media_packet_buf[..n], &self.mutable_ext_ids);
        Some(n)
    }

    /// Go: `removeFECPacketAt` (decoder.go:390-395) — order-preserving removal.
    fn remove_fec_packet_at(&mut self, index: usize) {
        self.received_fec_packets.remove(index);
    }

    /// Go: `recoverPacket` (decoder.go:397-469).
    /// <https://datatracker.ietf.org/doc/html/draft-ietf-payload-flexible-fec-scheme-03#section-6.3.2>
    fn recover_packet(
        &mut self,
        state: &FecPacketState,
        recovered_packets: &[RecoveredPacket],
        lookup: &mut dyn MediaPacketLookup,
    ) -> Result<RecoveredPacket, FlexFecError> {
        // "2. For the repair packet in T, extract the FEC bit string as the first 80 bits of the
        // FEC header." (decoder.go:400-403). `parse` already required a 20-byte payload.
        let mut header_recovery = [0u8; 12];
        header_recovery[..10].copy_from_slice(&state.payload[..10]);
        let (protected_seqs, count) = state.flex.protected_sequences();
        // Go's `fec.flexFEC.payload` aliases the retained packet (decoder.go:248); Rust borrows a
        // slice of the caller-visible state instead so `&mut self` stays free for the lookups.
        let fec_payload = state.payload[state.flex.payload_start..].to_vec();

        let mut missing = 0;
        let mut sequence_number = 0u16;
        // "1. For each source packet received in T, XOR the first 64 header bits with the
        // sequence-number field replaced by the packet length after the fixed 12-byte RTP
        // header." (decoder.go:420-431).
        for i in 0..count {
            let protected_seq = protected_seqs[i];
            let n = match self.get_media_packet(protected_seq, recovered_packets, lookup) {
                Some(n) => n,
                None => {
                    missing += 1;
                    sequence_number = protected_seq; // decoder.go:411-415
                    continue;
                }
            };
            if n < 12 {
                // Go: errInvalidRecoveredPacketSize "protected packet length %d" (decoder.go:416-418)
                return Err(FlexFecError::ProtectedPacketSize { len: n });
            }

            let packet = &self.media_packet_buf[..n];
            header_recovery[0] ^= packet[0];
            header_recovery[1] ^= packet[1];
            // Go: `packetLength := uint16(n - 12)` (:426).
            let packet_length = (n - 12) as u16;
            header_recovery[2] ^= (packet_length >> 8) as u8;
            header_recovery[3] ^= packet_length as u8;
            for idx in 4..8 {
                header_recovery[idx] ^= packet[idx]; // :429-431
            }
        }
        if missing != 1 {
            // Go: fmt.Errorf("cannot recover with %d missing packets", missing) (:433-435)
            return Err(FlexFecError::NotSingleMissing { missing });
        }

        // Set version to 2 (decoder.go:437-439). As a side effect this clears the padding bit,
        // exactly like Go's `&= 0xbf`.
        header_recovery[0] |= 0x80;
        header_recovery[0] &= 0xbf;

        let payload_length = u16::from_be_bytes([header_recovery[2], header_recovery[3]]);
        if usize::from(payload_length) > fec_payload.len()
            || usize::from(payload_length) + 12 > MAX_MEDIA_PACKET_SIZE
        {
            // Go: errInvalidRecoveredPacketSize "recovered packet length %d" for the whole
            // packet, i.e. payloadLength + 12 (decoder.go:440-443).
            return Err(FlexFecError::RecoveredPacketLength {
                len: usize::from(payload_length) + 12,
            });
        }
        // Go: the missing sequence number into bytes 2-3 and the protected SSRC into 8-12
        // (:444-445).
        header_recovery[2..4].copy_from_slice(&sequence_number.to_be_bytes());
        header_recovery[8..12].copy_from_slice(&self.protected_ssrc.to_be_bytes());

        let mut recovered_raw = vec![0u8; 12 + usize::from(payload_length)];
        recovered_raw[..12].copy_from_slice(&header_recovery);
        // Go: `copy(recoveredRaw[12:], fec.flexFEC.payload)` truncates at the destination length
        // (decoder.go:447-449); the check above makes it exact.
        recovered_raw[12..].copy_from_slice(&fec_payload[..usize::from(payload_length)]);

        // Go: XOR the payloads of every present protected packet (:450-461).
        for i in 0..count {
            let protected_seq = protected_seqs[i];
            let n = match self.get_media_packet(protected_seq, recovered_packets, lookup) {
                Some(n) => n,
                None => continue, // :452-454
            };
            if n < 12 {
                // Go repeats the length check on the second pass (:455-457).
                return Err(FlexFecError::ProtectedPacketSize { len: n });
            }
            let limit = usize::from(payload_length).min(n - 12); // :458
            for idx in 0..limit {
                recovered_raw[12 + idx] ^= self.media_packet_buf[12 + idx]; // :459
            }
        }

        // Go: `packet.Unmarshal(recoveredRaw)` (:463-466). Splitting reproduces pion's header
        // walk, and the delivered header is what `Header.MarshalTo` re-emits for those bytes.
        let (packet_header, packet_payload) =
            split_recovered(&recovered_raw).map_err(FlexFecError::RecoveredHeaderInvalid)?;
        Ok(RecoveredPacket {
            seq: sequence_number,
            timestamp: be_u32_at(&packet_header, 4).unwrap_or(0),
            header: packet_header,
            payload: packet_payload,
        })
    }
}

/// Go: `appendMaskSequences` (decoder.go:471-479). Mask bits map to sequence numbers MSB-first;
/// `seqNumBase + i` wraps like Go's uint16 arithmetic.
fn append_mask_sequences(
    dst: &mut [u16; MAX_PROTECTED_PACKETS],
    n: usize,
    mask: u64,
    bit_count: u16,
    seq_num_base: u16,
) -> usize {
    let mut n = n;
    for i in 0..bit_count {
        if (mask >> (bit_count - 1 - i)) & 1 == 1 {
            dst[n] = seq_num_base.wrapping_add(i);
            n += 1;
        }
    }
    n
}

/// Go: `parseFlexFEC03Header` (decoder.go:507-573) reduced to its rejection class, so the
/// parity test can assert Go's error text without leaking [`FlexFec`] out of this module.
#[cfg(test)]
pub(crate) fn parse_reject_reason(data: &[u8]) -> Result<(), FlexFecError> {
    parse_flexfec03_header(data).map(|_| ())
}

/// Go: `parseFlexFEC03Header` (decoder.go:507-573). `data` is the FEC packet's RTP payload.
fn parse_flexfec03_header(data: &[u8]) -> Result<FlexFec, FlexFecError> {
    if data.len() < 20 {
        // Go: errPacketTruncated "length %d" (:508-510)
        return Err(FlexFecError::PacketTruncated { len: data.len() });
    }

    // Go: rejects the R bit outright (:512-515). No odd-R / dynamic-mask / FlexFrameNumber
    // handling exists in Go, so none is added here.
    if data[0] & FEC_RETRANSMISSION_BIT != 0 {
        return Err(FlexFecError::RetransmissionBitSet);
    }

    // Go: rejects the F bit, i.e. the inflexible generator matrix (:517-520).
    if data[0] & FEC_INFLEXIBLE_BIT != 0 {
        return Err(FlexFecError::InflexibleGeneratorMatrix);
    }

    // Go: only single-SSRC protection is supported (:522-525).
    let ssrc_count = data[8];
    if ssrc_count != 1 {
        return Err(FlexFecError::MultipleSsrcProtection { count: ssrc_count });
    }

    let protected_ssrc = u32::from_be_bytes([data[12], data[13], data[14], data[15]]); // :527
    let seq_num_base = u16::from_be_bytes([data[16], data[17]]); // :528
    let raw_packet_mask = &data[18..]; // :529

    let k_bit0 = raw_packet_mask[0] & FEC_MASK_K_BIT != 0; // :532
    let mask0 = u16::from_be_bytes([raw_packet_mask[0], raw_packet_mask[1]]) & FEC_MASK0_VALUE; // :533
    let mut mask1 = 0u32; // :534
    let mut mask2 = 0u64; // :535
    let payload_start;

    if k_bit0 {
        payload_start = 18 + 2; // Go: payload = rawPacketMask[2:] (:538)
    } else {
        if data.len() < 24 {
            // Go: errPacketTruncated (:540-542)
            return Err(FlexFecError::PacketTruncated { len: data.len() });
        }
        let k_bit1 = raw_packet_mask[2] & FEC_MASK_K_BIT != 0; // :544
        mask1 = u32::from_be_bytes([
            raw_packet_mask[2],
            raw_packet_mask[3],
            raw_packet_mask[4],
            raw_packet_mask[5],
        ]) & FEC_MASK1_VALUE; // :545
        if k_bit1 {
            payload_start = 18 + 6; // Go: payload = rawPacketMask[6:] (:548)
        } else {
            if data.len() < 32 {
                // Go: errPacketTruncated (:550-552)
                return Err(FlexFecError::PacketTruncated { len: data.len() });
            }
            let k_bit2 = raw_packet_mask[6] & FEC_MASK_K_BIT != 0; // :554
            mask2 = u64::from_be_bytes([
                raw_packet_mask[6],
                raw_packet_mask[7],
                raw_packet_mask[8],
                raw_packet_mask[9],
                raw_packet_mask[10],
                raw_packet_mask[11],
                raw_packet_mask[12],
                raw_packet_mask[13],
            ]) & FEC_MASK2_VALUE; // :555
            if k_bit2 {
                payload_start = 18 + 14; // Go: payload = rawPacketMask[14:] (:558)
            } else {
                // Go: errLastOptionalMaskKBitSetToFalse (:559-561)
                return Err(FlexFecError::LastOptionalMaskKBitSetToFalse);
            }
        }
    }

    Ok(FlexFec {
        protected_ssrc,
        seq_num_base,
        mask0,
        mask1,
        mask2,
        payload_start,
    })
}

/// Go: `zeroExtensions` (decoder.go:343-388). Clears the values of the given RFC 8285 header
/// extensions in a raw RTP packet. A malformed extension block is left as it is. Mutates `raw` in
/// place, which in Go is the copy inside `mediaPacketBuf` (decoder.go:338).
pub(crate) fn zero_extensions(raw: &mut [u8], ids: &[u8]) {
    zero_extensions_with(raw, ids, |_| {});
}

/// Report the entries actually cleared without a second RTP header parse.
pub(crate) fn zero_extensions_with(raw: &mut [u8], ids: &[u8], mut cleared: impl FnMut(u8)) {
    if ids.is_empty() || raw.len() < 12 || raw[0] & 0x10 == 0 {
        return; // decoder.go:346-348
    }
    let offset = 12 + 4 * usize::from(raw[0] & 0x0f); // :349
    if raw.len() < offset + 4 {
        return; // :350-352
    }
    let profile = u16::from_be_bytes([raw[offset], raw[offset + 1]]); // :353
    let words = u16::from_be_bytes([raw[offset + 2], raw[offset + 3]]);
    let end = offset + 4 + 4 * usize::from(words); // :354
    if end > raw.len() {
        return; // :355-357
    }
    let ext = &mut raw[offset + 4..end]; // :358
    let mut i = 0; // :359
    while i < ext.len() {
        if ext[i] == 0 {
            // padding (:360-363)
            i += 1;
            continue;
        }
        let id: u8;
        let header_size: usize;
        let size: usize;
        if profile == EXTENSION_PROFILE_ONE_BYTE {
            id = ext[i] >> 4; // :368
            header_size = 1;
            size = usize::from(ext[i] & 0x0f) + 1;
            if id == 15 {
                // reserved, stops parsing (:369-371)
                return;
            }
        } else if profile & EXTENSION_PROFILE_TWO_BYTE_MASK == EXTENSION_PROFILE_TWO_BYTE {
            if i + 1 >= ext.len() {
                return; // :373-375
            }
            id = ext[i]; // :376
            header_size = 2;
            size = usize::from(ext[i + 1]);
        } else {
            return; // :377-378
        }
        if i + header_size + size > ext.len() {
            return; // :380-382
        }
        if ids.contains(&id) {
            cleared(id);
            ext[i + header_size..i + header_size + size].fill(0); // :383-385
        }
        i += header_size + size; // :386
    }
}

/// Go: `rtp.Packet.Unmarshal(recoveredRaw)` (decoder.go:463-466) with pion `Header.Unmarshal`
/// (packet.go:107-227), then the header bytes pion `Header.MarshalTo` (packet.go:272-371) emits
/// for the parsed header, which is what the caller serializes (`buffer_base.go:1209`) and what
/// `getMediaPacket` feeds back into a later XOR (decoder.go:329).
///
/// Returns `(marshaled header, payload)`; the payload starts at the length `Unmarshal` reports,
/// which is `MarshalSize` except when the extension walk stopped early (reserved one-byte id 15,
/// or padding bytes between extensions) and re-serialization is shorter.
pub(crate) fn split_recovered(raw: &[u8]) -> Result<(Vec<u8>, Vec<u8>), &'static str> {
    if raw.len() < 4 {
        return Err("header size insufficient"); // packet.go:108-110
    }
    let csrc_count = usize::from(raw[0] & 0x0f); // packet.go:130
    let mut n = 12 + 4 * csrc_count; // packet.go:137
    if raw.len() < n {
        return Err("header size insufficient for csrc"); // packet.go:138-141
    }
    let mut header_len = n; // packet.go:142
    // The fixed 12 bytes and the CSRC list re-serialize identically: `recoverPacket` forced
    // version 2 and cleared the padding bit (decoder.go:437-439), and MarshalTo rebuilds byte 0
    // from version/padding/extension/CC and byte 1 from marker/PT (packet.go:295-308).
    let mut out = raw[..n].to_vec();

    if raw[0] & 0x10 != 0 {
        // packet.go:129, :158
        if raw.len() < n + 4 {
            return Err("header size insufficient for extension"); // packet.go:159-164
        }
        let profile = u16::from_be_bytes([raw[n], raw[n + 1]]); // packet.go:166
        let words = usize::from(u16::from_be_bytes([raw[n + 2], raw[n + 3]])) * 4; // packet.go:168
        n += 4; // packet.go:167, :169
        let extension_end = n + words; // packet.go:170
        header_len = extension_end; // packet.go:171
        if raw.len() < extension_end {
            return Err("header size insufficient for extension body"); // packet.go:173-175
        }

        let one_byte = profile == EXTENSION_PROFILE_ONE_BYTE;
        let two_byte = profile == EXTENSION_PROFILE_TWO_BYTE;
        let block_start = n; // start of the extension body, packet.go:178
        let mut items: Vec<(u8, usize, usize)> = Vec::new(); // (id, payload start, payload len)
        if one_byte || two_byte {
            while n < extension_end {
                if raw[n] == 0 {
                    // padding (packet.go:184-188)
                    n += 1;
                    continue;
                }
                let id;
                let size;
                if one_byte {
                    id = raw[n] >> 4; // packet.go:191
                    size = usize::from(raw[n] & 0x0f) + 1; // packet.go:192
                    n += 1; // packet.go:193
                    // Stop parsing at the reserved id or padding with non-zero length
                    // (packet.go:195-198).
                    if id == 15 || id == 0 {
                        break;
                    }
                } else {
                    id = raw[n]; // packet.go:200
                    n += 1;
                    if extension_end <= n {
                        return Err("header size insufficient for two byte extension"); // :203-205
                    }
                    size = usize::from(raw[n]); // packet.go:207
                    n += 1;
                }
                if extension_end < n + size {
                    return Err("header size insufficient for extension payload"); // packet.go:211-213
                }
                items.push((id, n, size)); // packet.go:215-216
                n += size; // packet.go:217
            }
        }

        out.extend_from_slice(&profile.to_be_bytes()); // packet.go:322
        let length_pos = out.len();
        out.extend_from_slice(&[0, 0]); // packet.go:361 fills this in
        // pion measures the extension size from `startExtensionsPos`, i.e. *after* the profile and
        // length words (packet.go:320-321), and the length word counts only those body words.
        let body_start = out.len();
        if one_byte {
            for (id, start, size) in &items {
                out.push((id << 4) | (*size as u8 - 1)); // packet.go:330
                out.extend_from_slice(&raw[*start..*start + *size]); // packet.go:331-332
            }
        } else if two_byte {
            for (id, start, size) in &items {
                out.push(*id); // packet.go:337
                out.push(*size as u8); // packet.go:338-339
                out.extend_from_slice(&raw[*start..*start + *size]);
            }
        } else {
            // packet.go:343-353: the whole block is one opaque extension. It is a multiple of four
            // bytes by construction, so MarshalTo cannot fail with io.ErrShortBuffer.
            out.extend_from_slice(&raw[block_start..extension_end]);
        }

        // packet.go:356-367: round the extension body up to a 4-byte boundary, write the word count
        // into the length field and zero the pad.
        let ext_size = out.len() - body_start;
        let rounded = (ext_size + 3) / 4 * 4;
        out[length_pos..length_pos + 2].copy_from_slice(&((rounded / 4) as u16).to_be_bytes());
        out.resize(body_start + rounded, 0);
    }

    // packet.go:236-254: with the padding bit forced off, `end` is the whole packet.
    Ok((out, raw[header_len..].to_vec()))
}

/// Go: `seqDiff` (decoder.go:575-577) — the unsigned distance between two sequence numbers,
/// ignoring direction, in wrapping uint16 arithmetic.
fn seq_diff(a: u16, b: u16) -> u16 {
    let forward = a.wrapping_sub(b);
    let backward = b.wrapping_sub(a);
    forward.min(backward)
}

/// Go: `isNewerSeq` (decoder.go:579-587) — half-way mark 0x8000, ties broken on the raw value.
fn is_newer_seq(prev_value: u16, value: u16) -> bool {
    let breakpoint: u16 = 0x8000;
    let delta = value.wrapping_sub(prev_value);
    if delta == breakpoint {
        return value > prev_value; // decoder.go:582-584
    }
    value != prev_value && delta < breakpoint // decoder.go:586
}

/// Go: `sort.Search` (decoder.go:256) — the smallest index in `0..n` for which `f` is true, or
/// `n`. Only used for the insertion position of a FEC packet.
fn sort_search<F: FnMut(usize) -> bool>(n: usize, mut f: F) -> usize {
    let mut i = 0;
    let mut j = n;
    while i < j {
        let h = i + (j - i) / 2;
        if f(h) {
            j = h;
        } else {
            i = h + 1;
        }
    }
    i
}

fn be_u16_at(raw: &[u8], at: usize) -> Option<u16> {
    let a = raw.get(at..at + 2)?;
    Some(u16::from_be_bytes([a[0], a[1]]))
}

fn be_u32_at(raw: &[u8], at: usize) -> Option<u32> {
    let a = raw.get(at..at + 4)?;
    Some(u32::from_be_bytes([a[0], a[1], a[2], a[3]]))
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use std::collections::HashMap;

    // decoder_test.go:31-36
    const TEST_FEC_SSRC: u32 = 1234;
    const TEST_MEDIA_SSRC: u32 = 5678;
    const TEST_FEC_PT: u8 = 115;
    const TEST_MEDIA_PT: u8 = 96;
    // decoder_test.go:627-631
    const TEST_ABS_SEND_TIME_EXT_ID: u8 = 2;
    const TEST_TRANSPORT_CC_EXT_ID: u8 = 4;
    const TEST_DEPENDENCY_DESC_ID: u8 = 7;

    /// A packet as the decoder API takes it: complete wire header + payload.
    type Pkt = (Vec<u8>, Vec<u8>);

    /// Deterministic stand-in for `rand.New(rand.NewSource(int64(baseSN)))` in Go's
    /// `makeMediaPackets` (decoder_test.go:83-103), which the crate cannot use (no RNG dep).
    struct Lcg(u32);

    impl Lcg {
        fn next(&mut self) -> u32 {
            self.0 = self.0.wrapping_mul(1_103_515_245).wrapping_add(12_345);
            self.0 >> 8
        }
    }

    /// RFC 8285 one-byte header extension block, profile + length + items + zero padding.
    fn one_byte_ext(items: &[(u8, &[u8])]) -> Vec<u8> {
        let mut body = Vec::new();
        for (id, value) in items {
            assert!(*id != 0 && *id != 15 && !value.is_empty() && value.len() <= 16);
            body.push((id << 4) | (value.len() - 1) as u8);
            body.extend_from_slice(value);
        }
        extension_block(EXTENSION_PROFILE_ONE_BYTE, &mut body)
    }

    /// RFC 8285 two-byte header extension block (profile 0x1000, as `extensionProfile2Byte` in
    /// decoder_test.go:631).
    fn two_byte_ext(items: &[(u8, &[u8])]) -> Vec<u8> {
        let mut body = Vec::new();
        for (id, value) in items {
            body.push(*id);
            body.push(value.len() as u8);
            body.extend_from_slice(value);
        }
        extension_block(EXTENSION_PROFILE_TWO_BYTE, &mut body)
    }

    /// An extension block: profile, length in 32-bit words, then the body zero-padded to a word
    /// boundary. `body` is padded in place so callers can reuse it.
    fn extension_block(profile: u16, body: &mut Vec<u8>) -> Vec<u8> {
        let rounded = (body.len() + 3) / 4 * 4;
        body.resize(rounded, 0);
        let mut out = Vec::with_capacity(4 + body.len());
        out.extend_from_slice(&profile.to_be_bytes());
        out.extend_from_slice(&((body.len() / 4) as u16).to_be_bytes());
        out.extend_from_slice(body);
        out
    }

    /// Full wire bytes of an RTP packet, i.e. what Go's `packet.Marshal()` produces and what the
    /// media store holds.
    fn rtp_raw(
        seq: u16,
        ts: u32,
        ssrc: u32,
        pt: u8,
        marker: bool,
        csrc: &[u32],
        ext: Option<&[u8]>,
        payload: &[u8],
    ) -> Vec<u8> {
        let mut raw = Vec::with_capacity(12 + 4 * csrc.len() + payload.len());
        raw.push(0x80 | ((csrc.len() as u8) & 0x0f) | if ext.is_some() { 0x10 } else { 0 });
        raw.push(if marker { pt | 0x80 } else { pt });
        raw.extend_from_slice(&seq.to_be_bytes());
        raw.extend_from_slice(&ts.to_be_bytes());
        raw.extend_from_slice(&ssrc.to_be_bytes());
        for c in csrc {
            raw.extend_from_slice(&c.to_be_bytes());
        }
        if let Some(ext) = ext {
            raw.extend_from_slice(ext);
        }
        raw.extend_from_slice(payload);
        raw
    }

    /// The same packet split the way the decoder API wants it.
    fn split_at_header(raw: &[u8]) -> Pkt {
        let header_len = header_len_of(raw);
        (raw[..header_len].to_vec(), raw[header_len..].to_vec())
    }

    /// Header length of a well-formed test packet: 12 + CSRC + extension block.
    fn header_len_of(raw: &[u8]) -> usize {
        let mut n = 12 + 4 * usize::from(raw[0] & 0x0f);
        if raw[0] & 0x10 != 0 {
            let words = usize::from(u16::from_be_bytes([raw[n + 2], raw[n + 3]]));
            n += 4 + 4 * words;
        }
        n
    }

    /// Go: `makeMediaPackets` (decoder_test.go:83-103) — version 2, `testMediaPT`, timestamp
    /// `3000 * i`, marker on the last packet, 100..1000 random payload bytes.
    fn make_media_packets(base: u16, count: usize) -> Vec<Vec<u8>> {
        make_media_packets_with(base, count, |_i| None)
    }

    fn make_media_packets_with(
        base: u16,
        count: usize,
        ext_for: impl Fn(usize) -> Option<Vec<u8>>,
    ) -> Vec<Vec<u8>> {
        let mut rng = Lcg(u32::from(base));
        let mut packets = Vec::with_capacity(count);
        for i in 0..count {
            let len = 100 + (rng.next() % 900) as usize;
            let mut payload = vec![0u8; len];
            for byte in payload.iter_mut() {
                *byte = (rng.next() & 0xff) as u8;
            }
            let ext = ext_for(i);
            packets.push(rtp_raw(
                base.wrapping_add(i as u16),
                3000 * i as u32,
                TEST_MEDIA_SSRC,
                TEST_MEDIA_PT,
                i == count - 1,
                &[],
                ext.as_deref(),
                &payload,
            ));
        }
        packets
    }

    /// Builds a FlexFEC-03 repair payload over `srcs`, byte for byte like pion's
    /// `FlexEncoder03.createFecPacket` (flexfec_encoder_03.go:128-241): XOR of header bytes 0-1,
    /// the length-after-fixed-header into 2-3, the timestamp into 4-7, then the payload region
    /// from byte 12; SSRC count 1 at byte 8; protected SSRC at 12; SN base at 16; masks from 18
    /// with the K bit set on the last chunk.
    pub(crate) fn build_fec_payload(
        srcs: &[&[u8]],
        base: u16,
        mask0: u16,
        mask1: u32,
        mask2: u64,
        protected_ssrc: u32,
    ) -> Vec<u8> {
        // The K-bit convention of the decoder: a set K terminates the run (decoder.go:532-563).
        let header_size = if mask2 != 0 {
            32
        } else if mask1 != 0 {
            24
        } else {
            20
        };
        let max_payload = srcs.iter().map(|s| s.len() - 12).max().unwrap_or(0);
        let mut out = vec![0u8; header_size + max_payload];
        for src in srcs {
            out[0] ^= src[0];
            out[1] ^= src[1];
            out[0] &= 0b0011_1111; // clear R and F, as pion does (flexfec_encoder_03.go:175)
            let len = (src.len() - 12) as u16;
            out[2] ^= (len >> 8) as u8;
            out[3] ^= len as u8;
            for i in 4..8 {
                out[i] ^= src[i];
            }
            for (i, byte) in src.iter().enumerate().skip(12) {
                out[header_size + i - 12] ^= byte;
            }
        }
        out[8] = 1; // ssrc count (flexfec_encoder_03.go:195)
        out[12..16].copy_from_slice(&protected_ssrc.to_be_bytes()); // :203
        out[16..18].copy_from_slice(&base.to_be_bytes()); // :206
        out[18..20].copy_from_slice(&mask0.to_be_bytes()); // :209
        if header_size == 20 {
            out[18] |= 0x80; // :212
        } else {
            out[20..24].copy_from_slice(&mask1.to_be_bytes()); // :214
            if header_size == 24 {
                out[20] |= 0x80; // :217
            } else {
                out[24..32].copy_from_slice(&mask2.to_be_bytes()); // :219
                out[24] |= 0x80; // :220
            }
        }
        out
    }

    /// A FlexFEC-03 repair packet: its own RTP header (Go's `rtp.Packet` header carrying
    /// `testFECKSsrc`/`testFECPT`, decoder_test.go:105-111) plus the FEC block from
    /// [`build_fec_payload`]. The first bytes of an FEC block are *not* an RTP header, so every
    /// test that feeds a repair packet has to go through here.
    fn fec_packet(seq: u16, fec_payload: Vec<u8>) -> Pkt {
        (
            rtp_raw(
                seq,
                54_243_243,
                TEST_FEC_SSRC,
                TEST_FEC_PT,
                false,
                &[],
                None,
                &[],
            ),
            fec_payload,
        )
    }

    /// Mask value covering `count` consecutive sequence numbers starting at bit index 0, i.e.
    /// `base .. base + count - 1`, leaving the K bit at 15 clear.
    pub(crate) fn mask0_for(count: usize) -> u16 {
        assert!(count <= FEC_MASK0_BITS as usize);
        if count == 0 {
            return 0;
        }
        (((1u32 << count) - 1) << (FEC_MASK0_BITS as usize - count)) as u16
    }

    /// Go: `testDecoder` (decoder_test.go:40-81) — a decoder plus the media store its lookup
    /// reads, where every media packet and every recovered packet is stored before/after the
    /// decoder sees it.
    struct TestDecoder {
        decoder: FlexFecDecoder,
        media: HashMap<u16, Vec<u8>>,
    }

    impl TestDecoder {
        fn new(fec_ssrc: u32, protected_ssrc: u32, mutable_ext_ids: &[u8]) -> Self {
            Self {
                decoder: FlexFecDecoder::new(
                    fec_ssrc,
                    protected_ssrc,
                    mutable_ext_ids.iter().copied(),
                ),
                media: HashMap::new(),
            }
        }

        /// Feeds complete wire bytes, storing media packets first like the Go harness does.
        fn decode_raw(&mut self, raw: &[u8]) -> Vec<RecoveredPacket> {
            let (header, payload) = split_at_header(raw);
            self.decode(&header, &payload)
        }

        fn decode(&mut self, header: &[u8], payload: &[u8]) -> Vec<RecoveredPacket> {
            let ssrc = be_u32_at(header, 8).unwrap();
            let seq = be_u16_at(header, 2).unwrap();
            let mut raw = header.to_vec();
            raw.extend_from_slice(payload);
            if ssrc == self.decoder.protected_ssrc {
                self.media.insert(seq, raw);
            }
            let recovered = {
                let media = &self.media;
                let mut lookup = |seq: u16, dst: &mut [u8]| -> Option<usize> {
                    let pkt = media.get(&seq)?;
                    if pkt.len() > dst.len() {
                        return None; // Go: bucket.GetPacket with a too-small dst errors
                    }
                    dst[..pkt.len()].copy_from_slice(pkt);
                    Some(pkt.len())
                };
                self.decoder.decode_fec(header, payload, &mut lookup)
            };
            for packet in &recovered {
                let ssrc = be_u32_at(&packet.header, 8).unwrap();
                assert_eq!(ssrc, self.decoder.protected_ssrc);
                self.media.insert(packet.seq, packet.wire());
            }
            recovered
        }

        fn retained(&self) -> Vec<u16> {
            self.decoder
                .received_fec_packets
                .iter()
                .map(|p| p.seq)
                .collect()
        }
    }

    /// Go: `requirePacketEqual` (decoder_test.go:113-121) plus the byte-level assertion of
    /// `TestDecoderRecoversPacketWithExtendedHeader` (:170-174): the recovered packet must rebuild
    /// the original wire bytes exactly.
    fn assert_recovers(expected: &[u8], recovered: &[RecoveredPacket]) {
        assert_eq!(recovered.len(), 1, "expected exactly one recovered packet");
        let packet = &recovered[0];
        let seq = u16::from_be_bytes([expected[2], expected[3]]);
        assert_eq!(packet.seq, seq);
        assert_eq!(
            packet.timestamp,
            u32::from_be_bytes([expected[4], expected[5], expected[6], expected[7]])
        );
        assert_eq!(
            packet.wire(),
            expected,
            "recovered bytes differ from the wire packet"
        );
    }

    /// Go: `TestDecoderRecoversSingleLoss` (decoder_test.go:123-151).
    #[test]
    fn recovers_single_loss() {
        let media = make_media_packets(100, 5);
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let fec = fec_packet(
            900,
            build_fec_payload(&refs, 100, mask0_for(5), 0, 0, TEST_MEDIA_SSRC),
        );

        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        let mut recovered = Vec::new();
        for (i, pkt) in media.iter().enumerate() {
            if i == 2 {
                continue; // drop media[2]
            }
            recovered.extend(d.decode_raw(pkt).into_iter());
        }
        assert!(recovered.is_empty(), "no FEC has arrived yet");

        recovered.extend(d.decode(&fec.0, &fec.1).into_iter());

        assert_recovers(&media[2], &recovered);
        assert!(d.retained().is_empty(), "the satisfied mask is retired");
        let stats = d.decoder.stats();
        assert_eq!(stats.fec_packets_received, 1);
        assert_eq!(stats.fec_bytes_received, fec.1.len() as u64);
        assert_eq!(stats.packets_recovered, 1);
        // decoder.go:211/:218/:224/:236/:288 are the only discard sites; none fired.
        assert_eq!(stats.fec_packets_discarded, 0);
    }

    /// Go: `TestDecoderRecoversPacketWithExtendedHeader` (decoder_test.go:153-175) — header
    /// extensions survive the XOR, byte for byte.
    #[test]
    fn recovers_packet_with_extended_header() {
        let media = make_media_packets_with(150, 5, |i| {
            Some(one_byte_ext(&[(
                TEST_DEPENDENCY_DESC_ID,
                &[i as u8, i as u8 + 1],
            )]))
        });
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let fec = fec_packet(
            901,
            build_fec_payload(&refs, 150, mask0_for(5), 0, 0, TEST_MEDIA_SSRC),
        );

        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        for (i, pkt) in media.iter().enumerate() {
            if i != 2 {
                assert!(d.decode_raw(pkt).is_empty());
            }
        }
        let recovered = d.decode(&fec.0, &fec.1);
        assert_recovers(&media[2], &recovered);
    }

    /// The same with a CSRC list (Go sets one CSRC per packet at decoder_test.go:156): the CSRC
    /// bytes sit after the fixed header, so they participate in the payload XOR and must come back
    /// in the re-serialized header.
    #[test]
    fn recovers_packet_with_csrc_list() {
        let mut rng = Lcg(150);
        let mut media = Vec::new();
        for i in 0..5usize {
            let len = 100 + (rng.next() % 900) as usize;
            let mut payload = vec![0u8; len];
            for byte in payload.iter_mut() {
                *byte = (rng.next() & 0xff) as u8;
            }
            media.push(rtp_raw(
                (150 + i) as u16,
                3000 * i as u32,
                TEST_MEDIA_SSRC,
                TEST_MEDIA_PT,
                i == 4,
                &[1000 + i as u32],
                None,
                &payload,
            ));
        }
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let fec = fec_packet(
            902,
            build_fec_payload(&refs, 150, mask0_for(5), 0, 0, TEST_MEDIA_SSRC),
        );

        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        for (i, pkt) in media.iter().enumerate() {
            if i != 2 {
                assert!(d.decode_raw(pkt).is_empty());
            }
        }
        let recovered = d.decode(&fec.0, &fec.1);
        assert_recovers(&media[2], &recovered);
        assert_eq!(recovered[0].header.len(), 16);
    }

    /// Go: `TestDecoderRecoversWithLateMedia` (decoder_test.go:177-201) — FEC is retained while two
    /// packets are missing and recovers as soon as a late arrival leaves exactly one gap.
    #[test]
    fn recovers_with_late_media() {
        let media = make_media_packets(200, 5);
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let fec = fec_packet(
            903,
            build_fec_payload(&refs, 200, mask0_for(5), 0, 0, TEST_MEDIA_SSRC),
        );

        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        for i in [0usize, 3, 4] {
            assert!(d.decode_raw(&media[i]).is_empty());
        }
        assert!(d.decode(&fec.0, &fec.1).is_empty());
        assert_eq!(d.retained(), vec![be_u16_at(&fec.0, 2).unwrap()]);

        // Late arrival of media[1] leaves only media[2] missing.
        let recovered = d.decode_raw(&media[1]);
        assert_recovers(&media[2], &recovered);
        assert!(d.retained().is_empty());
    }

    /// Two FEC packets whose masks overlap: the second only becomes recoverable after the first
    /// one is. Goes through `attemptRecovery`'s loop until no progress (decoder.go:268-304) and
    /// through `getMediaPacket`'s recovered-packet path (decoder.go:327-331).
    #[test]
    fn recovers_chained_masks_across_progress_rounds() {
        let media = make_media_packets(300, 4); // 300..303
        let at = |i: usize| media[i].as_slice();
        // A covers 300,301,302 -> 302 is the single loss.
        let fec_a = fec_packet(
            9,
            build_fec_payload(
                &[at(0), at(1), at(2)],
                300,
                mask0_for(3),
                0,
                0,
                TEST_MEDIA_SSRC,
            ),
        );
        // B covers 301,302,303 -> 302 and 303 are missing until A recovers 302.
        let fec_b = fec_packet(
            5,
            build_fec_payload(
                &[at(1), at(2), at(3)],
                301,
                mask0_for(3),
                0,
                0,
                TEST_MEDIA_SSRC,
            ),
        );

        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        for i in [0usize, 1] {
            assert!(d.decode_raw(&media[i]).is_empty());
        }

        // B arrives first and is retained with two gaps; A arriving afterwards recovers 302, which
        // completes B's mask inside the same call. The FEC sequence numbers sort B before A, so B
        // is passed over in the first pass and only reached when the loop comes back to it.
        assert!(d.decode(&fec_b.0, &fec_b.1).is_empty());
        assert_eq!(d.retained(), vec![5]);
        let recovered = d.decode(&fec_a.0, &fec_a.1);
        assert_eq!(recovered.len(), 2);
        assert_eq!(recovered[0].wire(), media[2], "A recovers 302");
        assert_eq!(
            recovered[1].wire(),
            media[3],
            "B recovers 303 from A's output"
        );
        assert_eq!(d.decoder.stats().packets_recovered, 2);
        assert_eq!(d.decoder.stats().fec_packets_discarded, 0);
        assert!(d.retained().is_empty());
    }

    /// Go: `TestDecoderTwoFECPacketsTwoLosses` (decoder_test.go:568-599) — two losses in different
    /// coverage groups are both recoverable.
    #[test]
    fn two_losses_in_two_masks_both_recovered() {
        // Mask bit for source index `i` is `1 << (15 - 1 - i)`, MSB first (appendMaskSequences,
        // decoder.go:471-479).
        let mask_for =
            |idxs: &[usize]| -> u16 { idxs.iter().fold(0, |acc, i| acc | (0x4000 >> i)) };
        let even = [0usize, 2, 4, 6, 8];
        let odd = [1usize, 3, 5, 7, 9];

        let media = make_media_packets(600, 10);
        let at = |i: usize| media[i].as_slice();
        let fec_1 = fec_packet(
            700,
            build_fec_payload(
                &even.iter().map(|i| at(*i)).collect::<Vec<_>>(),
                600,
                mask_for(&even),
                0,
                0,
                TEST_MEDIA_SSRC,
            ),
        );
        let fec_2 = fec_packet(
            701,
            build_fec_payload(
                &odd.iter().map(|i| at(*i)).collect::<Vec<_>>(),
                600,
                mask_for(&odd),
                0,
                0,
                TEST_MEDIA_SSRC,
            ),
        );

        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        let mut recovered = Vec::new();
        for i in 0..10 {
            if i == 2 || i == 3 {
                continue;
            }
            recovered.extend(d.decode_raw(&media[i]).into_iter());
        }
        for fec in [fec_1, fec_2] {
            recovered.extend(d.decode(&fec.0, &fec.1).into_iter());
        }

        assert_eq!(recovered.len(), 2);
        assert_eq!(recovered[0].wire(), media[2]);
        assert_eq!(recovered[1].wire(), media[3]);
        assert_eq!(d.decoder.stats().packets_recovered, 2);
        assert!(d.retained().is_empty());
    }

    /// Go: `TestDecoderSequenceNumberWrap` (decoder_test.go:238-257).
    #[test]
    fn recovers_across_sequence_number_wrap() {
        let media = make_media_packets(65533, 5); // 65533..1
        assert_eq!(u16::from_be_bytes([media[3][2], media[3][3]]), 0);
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let fec = fec_packet(
            500,
            build_fec_payload(&refs, 65533, mask0_for(5), 0, 0, TEST_MEDIA_SSRC),
        );

        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        for (i, pkt) in media.iter().enumerate() {
            if i == 3 {
                continue; // sequence number 0
            }
            assert!(d.decode_raw(pkt).is_empty());
        }
        let recovered = d.decode(&fec.0, &fec.1);
        assert_recovers(&media[3], &recovered);
    }

    /// Go: `TestDecoderFECSequenceNumberWrap` (decoder_test.go:278-299) — 65535 stays before 0.
    #[test]
    fn fec_sequence_number_wrap_orders_newer_last() {
        let media = make_media_packets(75, 5);
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let payload = build_fec_payload(&refs, 75, mask0_for(5), 0, 0, TEST_MEDIA_SSRC);

        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        for i in [0usize, 3, 4] {
            assert!(d.decode_raw(&media[i]).is_empty());
        }
        for seq in [65535u16, 0] {
            let fec = fec_packet(seq, payload.clone());
            assert!(d.decode(&fec.0, &fec.1).is_empty());
        }
        assert_eq!(d.retained(), vec![65535, 0]);

        let recovered = d.decode_raw(&media[1]);
        assert_recovers(&media[2], &recovered);
        assert!(d.retained().is_empty());
    }

    /// Go: `TestDecoderFECWindowOrder` (decoder_test.go:259-276) — the retained list stays sorted.
    #[test]
    fn inserts_fec_packets_sorted_by_sequence_number() {
        let media = make_media_packets(50, 5);
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let payload = build_fec_payload(&refs, 50, mask0_for(5), 0, 0, TEST_MEDIA_SSRC);

        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        for i in [0usize, 3, 4] {
            assert!(d.decode_raw(&media[i]).is_empty());
        }
        for seq in [102u16, 100, 101] {
            let fec = fec_packet(seq, payload.clone());
            assert!(d.decode(&fec.0, &fec.1).is_empty());
        }
        assert_eq!(d.retained(), vec![100, 101, 102]);
    }

    /// Go: `TestDecoderDiscardsStaleFECState` (decoder_test.go:319-334): seqDiff > 0x3fff drops the
    /// old retained packets (decoder.go:187-206).
    #[test]
    fn discards_stale_fec_state_beyond_half_window() {
        let media = make_media_packets(95, 5);
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let payload = build_fec_payload(&refs, 95, mask0_for(5), 0, 0, TEST_MEDIA_SSRC);

        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        for i in [0usize, 3, 4] {
            assert!(d.decode_raw(&media[i]).is_empty());
        }
        for seq in [1u16, 0x4001] {
            let fec = fec_packet(seq, payload.clone());
            assert!(d.decode(&fec.0, &fec.1).is_empty());
        }
        assert_eq!(d.retained(), vec![0x4001]);
    }

    /// Go: `TestDecoderBoundsRetainedFECState` (decoder_test.go:301-317) — the list caps at
    /// `maxFECPackets` by dropping the oldest.
    #[test]
    fn caps_retained_fec_packets_at_one_hundred() {
        let media = make_media_packets(90, 5);
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let payload = build_fec_payload(&refs, 90, mask0_for(5), 0, 0, TEST_MEDIA_SSRC);

        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        for i in [0usize, 3, 4] {
            assert!(d.decode_raw(&media[i]).is_empty());
        }
        // Go: `for sequenceNumber := range uint16(maxFECPackets + 5)` (decoder_test.go:310).
        for seq in 0..=(MAX_FEC_PACKETS as u16 + 4) {
            let fec = fec_packet(seq, payload.clone());
            assert!(d.decode(&fec.0, &fec.1).is_empty());
        }

        let retained = d.retained();
        assert_eq!(retained.len(), MAX_FEC_PACKETS);
        assert_eq!(retained.first(), Some(&5));
        assert_eq!(retained.last(), Some(&(MAX_FEC_PACKETS as u16 + 4)));
    }

    /// Go: `TestDecoderDiscardsDuplicateFEC` (decoder_test.go:476-490) — the second copy counts a
    /// discard and is not retained twice.
    #[test]
    fn dedups_duplicate_fec_sequence_numbers() {
        let media = make_media_packets(400, 5);
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let payload = build_fec_payload(&refs, 400, mask0_for(5), 0, 0, TEST_MEDIA_SSRC);

        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        for i in [0usize, 3, 4] {
            d.decode_raw(&media[i]);
        }
        let fec = fec_packet(910, payload);
        assert!(d.decode(&fec.0, &fec.1).is_empty());
        assert!(d.decode(&fec.0, &fec.1).is_empty());
        assert_eq!(d.retained().len(), 1);

        let stats = d.decoder.stats();
        assert_eq!(stats.fec_packets_received, 2);
        assert_eq!(stats.fec_packets_discarded, 1);
    }

    /// Go: `TestDecoderDoesNotRetainCompleteFECState` (decoder_test.go:492-503) — a fully present
    /// mask is ignored *silently*: no discard counter (decoder.go:240-242).
    #[test]
    fn ignores_fec_packet_with_complete_mask() {
        let media = make_media_packets(450, 5);
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let payload = build_fec_payload(&refs, 450, mask0_for(5), 0, 0, TEST_MEDIA_SSRC);

        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        for pkt in &media {
            assert!(d.decode_raw(pkt).is_empty());
        }
        let fec = fec_packet(920, payload);
        assert!(d.decode(&fec.0, &fec.1).is_empty());
        assert!(d.retained().is_empty());
        let stats = d.decoder.stats();
        assert_eq!(stats.fec_packets_received, 1);
        assert_eq!(
            stats.fec_packets_discarded, 0,
            "Go does not count this as a discard"
        );
    }

    /// Go: `TestDecoderDiscardsForeignProtectedSSRC` (decoder_test.go:336-348).
    #[test]
    fn discards_fec_protecting_foreign_ssrc() {
        let media = make_media_packets(300, 5);
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let payload = build_fec_payload(&refs, 300, mask0_for(5), 0, 0, TEST_MEDIA_SSRC);

        // Decoder bound to a different protected stream.
        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC + 1, &[]);
        let fec = fec_packet(930, payload);
        assert!(d.decode(&fec.0, &fec.1).is_empty());

        let stats = d.decoder.stats();
        assert_eq!(stats.fec_packets_received, 1);
        assert_eq!(stats.fec_packets_discarded, 1);
        assert!(d.retained().is_empty());
    }

    /// Go: `TestDecoderDiscardsMalformedFEC` (decoder_test.go:350-393) — six unusable payloads, all
    /// received, all discarded, no panic.
    #[test]
    fn discards_malformed_fec_packets() {
        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        let media_ssrc = TEST_MEDIA_SSRC.to_be_bytes();

        let mut payloads: Vec<Vec<u8>> = vec![
            Vec::new(),
            vec![0x00],
            vec![0u8; 10],
            {
                // R bit set
                let mut p = vec![0u8; 24];
                p[0] = 0x80;
                p[8] = 1;
                p
            },
            {
                // multiple protected ssrcs
                let mut p = vec![0u8; 24];
                p[8] = 2;
                p
            },
            {
                // empty mask
                let mut p = vec![0u8; 24];
                p[8] = 1;
                p[12..16].copy_from_slice(&media_ssrc);
                p[18..20].copy_from_slice(&0x8000u16.to_be_bytes());
                p
            },
        ];
        // Truncated variants and the unterminated third mask (decoder.go:540, :550, :559).
        payloads.push(vec![0u8; 19]);
        payloads.push({
            let mut p = vec![0u8; 23];
            p[8] = 1;
            p
        });
        payloads.push({
            let mut p = vec![0u8; 31];
            p[8] = 1;
            p
        });
        payloads.push({
            let mut p = vec![0u8; 32];
            p[8] = 1;
            p
        });
        payloads.push({
            // F bit set
            let mut p = vec![0u8; 24];
            p[0] = FEC_INFLEXIBLE_BIT;
            p[8] = 1;
            p
        });

        for (i, payload) in payloads.iter().enumerate() {
            let fec = fec_packet(1000 + i as u16, payload.clone());
            assert!(d.decode(&fec.0, &fec.1).is_empty());
        }

        let stats = d.decoder.stats();
        assert_eq!(stats.fec_packets_received, payloads.len() as u64);
        assert_eq!(stats.fec_packets_discarded, payloads.len() as u64);
        assert!(d.retained().is_empty());
    }

    /// Go: `TestDecoderInputMemoryReuse` / `TestDecoderRetainedFECMemoryReuse`
    /// (decoder_test.go:505-566) — the decoder keeps no reference to caller memory and deep-copies
    /// when it retains state, so a later recovery still works after the caller reuses its buffers.
    #[test]
    fn does_not_alias_caller_memory() {
        let media = make_media_packets(550, 5);
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let payload = build_fec_payload(&refs, 550, mask0_for(5), 0, 0, TEST_MEDIA_SSRC);

        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        for i in [0usize, 3, 4] {
            assert!(d.decode_raw(&media[i]).is_empty());
        }
        let fec = fec_packet(940, payload);
        let mut header = fec.0.clone();
        let mut body = fec.1.clone();
        assert!(d.decode(&header, &body).is_empty());
        assert_eq!(d.retained(), vec![940]);

        // Clobber both buffers the decoder was handed; the retained copy must survive it.
        for byte in body.iter_mut() {
            *byte = 0xde;
        }
        for byte in header.iter_mut() {
            *byte = 0xad;
        }
        assert_ne!(
            d.decoder.received_fec_packets[0].payload, body,
            "the retained payload is a copy, not an alias of the caller's buffer"
        );
        assert_eq!(
            d.decoder.received_fec_packets[0].payload, fec.1,
            "and it still holds the original bytes"
        );

        // media[1] leaves only media[2] missing: the recovery uses the copied FEC bytes.
        let recovered = d.decode_raw(&media[1]);
        assert_recovers(&media[2], &recovered);
        assert_eq!(d.decoder.stats().fec_packets_received, 1);
    }

    /// Go: `TestDecoderResetsOnBigSequenceGap` (decoder_test.go:601-625), plus the direct
    /// assertion that the retained FEC list is cleared.
    #[test]
    fn resets_buffers_on_big_media_gap() {
        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        let media = make_media_packets(100, 110);
        for pkt in &media {
            d.decode_raw(pkt);
        }
        assert_eq!(d.decoder.media_packets_seen, MEDIA_PACKETS_BEFORE_GAP_CHECK);

        // Jump far ahead: the reset happens on the *first* packet of the new range, which counts
        // the gap against newestMediaSeq = 209.
        let far = make_media_packets(30000, 5);
        let refs: Vec<&[u8]> = far.iter().map(Vec::as_slice).collect();
        let fec = fec_packet(
            950,
            build_fec_payload(&refs, 30000, mask0_for(5), 0, 0, TEST_MEDIA_SSRC),
        );
        for (i, pkt) in far.iter().enumerate() {
            if i == 1 {
                continue;
            }
            assert!(d.decode_raw(pkt).is_empty());
        }
        let recovered = d.decode(&fec.0, &fec.1);
        assert_recovers(&far[1], &recovered);
    }

    /// The gap reset itself, asserted on the retained list (decoder.go:169-176).
    #[test]
    fn big_media_gap_clears_retained_fec_packets() {
        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        let media = make_media_packets(100, 100); // newest = 199, seen = 100
        for pkt in &media {
            d.decode_raw(pkt);
        }
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let payload = build_fec_payload(&refs, 100, mask0_for(15), 0, 0, TEST_MEDIA_SSRC);
        // Two of the protected packets are absent so the FEC packet is retained rather than
        // recovered on the spot.
        d.media.remove(&105);
        d.media.remove(&106);
        let fec = fec_packet(960, payload);
        assert!(d.decode(&fec.0, &fec.1).is_empty());
        assert_eq!(d.retained(), vec![960]);

        // A media packet more than 100 ahead resets the buffers.
        let mut header = vec![0x80, TEST_MEDIA_PT, 0u8, 0u8, 0, 0, 0, 0, 0, 0, 0, 0];
        header[2..4].copy_from_slice(&1000u16.to_be_bytes());
        header[8..12].copy_from_slice(&TEST_MEDIA_SSRC.to_be_bytes());
        assert!(d.decode(&header, &[0u8; 20]).is_empty());
        assert!(
            d.retained().is_empty(),
            "decoder.go:173 clears receivedFECPackets on a gap over 100"
        );
        assert_eq!(d.decoder.media_packets_seen, 1);
        assert_eq!(d.decoder.newest_media_seq, 1000);
    }

    /// Go: `TestParseFlexFEC03HeaderOptionalMasks` (decoder_test.go:395-444) — mask chunk walk and
    /// the MSB-first sequence expansion (decoder.go:471-505).
    #[test]
    fn parses_optional_masks_and_expands_sequences() {
        let make_header = |size: usize| -> Vec<u8> {
            let mut data = vec![0u8; size];
            data[8] = 1;
            data[12..16].copy_from_slice(&TEST_MEDIA_SSRC.to_be_bytes());
            data[16..18].copy_from_slice(&500u16.to_be_bytes());
            data
        };

        // First mask: K0 set => payload at offset 20.
        let mut data = make_header(21);
        data[18..20].copy_from_slice(&0x8001u16.to_be_bytes());
        data[20] = 0xaa;
        let fec = parse_flexfec03_header(&data).unwrap();
        assert_eq!(fec.mask0, 1);
        assert_eq!(fec.mask1, 0);
        assert_eq!(fec.mask2, 0);
        assert_eq!(fec.payload_start, 20);
        assert_eq!(&data[fec.payload_start..], &[0xaa]);
        let (seqs, n) = fec.protected_sequences();
        assert_eq!(&seqs[..n], &[514]);

        // Second mask.
        let mut data = make_header(24);
        data[18..20].copy_from_slice(&1u16.to_be_bytes());
        data[20..24].copy_from_slice(&0x8000_0001u32.to_be_bytes());
        let fec = parse_flexfec03_header(&data).unwrap();
        assert_eq!(fec.mask0, 1);
        assert_eq!(fec.mask1, 1);
        assert_eq!(fec.payload_start, 24);
        let (seqs, n) = fec.protected_sequences();
        assert_eq!(&seqs[..n], &[514, 545]);

        // Third mask.
        let mut data = make_header(32);
        data[18..20].copy_from_slice(&1u16.to_be_bytes());
        data[20..24].copy_from_slice(&1u32.to_be_bytes());
        data[24..32].copy_from_slice(&0x8000_0000_0000_0001u64.to_be_bytes());
        let fec = parse_flexfec03_header(&data).unwrap();
        assert_eq!(fec.mask0, 1);
        assert_eq!(fec.mask1, 1);
        assert_eq!(fec.mask2, 1);
        assert_eq!(fec.payload_start, 32);
        let (seqs, n) = fec.protected_sequences();
        assert_eq!(&seqs[..n], &[514, 545, 608]);

        // A zero `mask1`/`mask2` chunk contributes no sequence numbers, and the walk is skipped
        // entirely (decoder.go:496-502); the payload still starts after all three chunks.
        let mut data = make_header(32);
        data[18..20].copy_from_slice(&0u16.to_be_bytes());
        data[20..24].copy_from_slice(&0u32.to_be_bytes());
        data[24..32].copy_from_slice(&0x8000_0000_0000_0001u64.to_be_bytes());
        let fec = parse_flexfec03_header(&data).unwrap();
        assert_eq!((fec.mask0, fec.mask1, fec.mask2), (0, 0, 1));
        assert_eq!(fec.payload_start, 32);
        let (seqs, n) = fec.protected_sequences();
        assert_eq!(&seqs[..n], &[608]);
    }

    /// Go: `TestParseFlexFEC03HeaderRejectsInvalidOptionalMasks` (decoder_test.go:446-474) plus the
    /// remaining sentinels, asserting the exact Go error class per case.
    #[test]
    fn parse_rejects_invalid_headers_with_go_error_classes() {
        let make_header = |size: usize| -> Vec<u8> {
            let mut data = vec![0u8; size];
            data[8] = 1;
            data
        };

        // len < 20 (decoder.go:508)
        assert_eq!(
            parse_flexfec03_header(&make_header(19)),
            Err(FlexFecError::PacketTruncated { len: 19 })
        );
        // R bit (decoder.go:513)
        let mut data = make_header(24);
        data[0] = FEC_RETRANSMISSION_BIT;
        assert_eq!(
            parse_flexfec03_header(&data),
            Err(FlexFecError::RetransmissionBitSet)
        );
        // F bit (decoder.go:518)
        let mut data = make_header(20);
        data[0] = FEC_INFLEXIBLE_BIT;
        assert_eq!(
            parse_flexfec03_header(&data),
            Err(FlexFecError::InflexibleGeneratorMatrix)
        );
        // ssrc count != 1 (decoder.go:523)
        let mut data = make_header(24);
        data[8] = 2;
        assert_eq!(
            parse_flexfec03_header(&data),
            Err(FlexFecError::MultipleSsrcProtection { count: 2 })
        );
        // K0 clear, len < 24 (decoder.go:540)
        assert_eq!(
            parse_flexfec03_header(&make_header(23)),
            Err(FlexFecError::PacketTruncated { len: 23 })
        );
        // K0 and K1 clear, len < 32 (decoder.go:550)
        assert_eq!(
            parse_flexfec03_header(&make_header(31)),
            Err(FlexFecError::PacketTruncated { len: 31 })
        );
        // K0, K1 and K2 all clear (decoder.go:559)
        assert_eq!(
            parse_flexfec03_header(&make_header(32)),
            Err(FlexFecError::LastOptionalMaskKBitSetToFalse)
        );

        // An empty mask parses: `insertFECPacket` is what rejects it, and counts a discard there
        // (decoder.go:234-238).
        let mut data = make_header(20);
        data[18] = 0x80;
        let fec = parse_flexfec03_header(&data).unwrap();
        assert_eq!((fec.mask0, fec.mask1, fec.mask2), (0, 0, 0));
        let (seqs, n) = fec.protected_sequences();
        assert_eq!(n, 0, "an empty mask covers no sequence number");
        assert!(seqs.iter().all(|s| *s == 0));
    }

    /// Go: `TestDecoderRecoversWithMutableExtensions` (decoder_test.go:668-697) — the mutable
    /// extensions are protected as zeros, so the received copies must be zeroed before the XOR.
    /// Covers the same layout and the mixed one-byte/two-byte layout of both loss positions.
    #[test]
    fn zeroes_mutable_extensions_before_the_xor() {
        for (two_byte_idx, lost) in [(-1isize, 2usize), (0, 2), (0, 0)] {
            let base: u16 = 700;
            let count = 5usize;
            // Go: makeLibwebrtcStylePackets (decoder_test.go:641-666).
            let build = |mutable: bool| {
                let mut rng = Lcg(u32::from(base));
                let mut out = Vec::new();
                for i in 0..count {
                    let len = 100 + (rng.next() % 900) as usize;
                    let mut payload = vec![0u8; len];
                    for byte in payload.iter_mut() {
                        *byte = (rng.next() & 0xff) as u8;
                    }
                    let dd = if i as isize == two_byte_idx {
                        let mut dd = vec![0u8; 20];
                        dd[0] = i as u8;
                        dd
                    } else {
                        vec![i as u8, 0x01, 0x02]
                    };
                    let abs = if mutable {
                        [0xA0 + i as u8, 0xB0 + i as u8, 0xC0 + i as u8]
                    } else {
                        [0, 0, 0]
                    };
                    let twcc = if mutable {
                        [0x10 + i as u8, 0x80 + i as u8]
                    } else {
                        [0, 0]
                    };
                    let ext = if i as isize == two_byte_idx {
                        two_byte_ext(&[
                            (TEST_ABS_SEND_TIME_EXT_ID, &abs),
                            (TEST_TRANSPORT_CC_EXT_ID, &twcc),
                            (TEST_DEPENDENCY_DESC_ID, &dd),
                        ])
                    } else {
                        one_byte_ext(&[
                            (TEST_ABS_SEND_TIME_EXT_ID, &abs),
                            (TEST_TRANSPORT_CC_EXT_ID, &twcc),
                            (TEST_DEPENDENCY_DESC_ID, &dd),
                        ])
                    };
                    out.push(rtp_raw(
                        base.wrapping_add(i as u16),
                        3000 * i as u32,
                        TEST_MEDIA_SSRC,
                        TEST_MEDIA_PT,
                        i == count - 1,
                        &[],
                        Some(&ext),
                        &payload,
                    ));
                }
                out
            };
            let protected = build(false); // as libwebrtc generated FEC
            let received = build(true); // as the SFU receives them

            let refs: Vec<&[u8]> = protected.iter().map(Vec::as_slice).collect();
            let fec = fec_packet(
                970,
                build_fec_payload(&refs, base, mask0_for(count), 0, 0, TEST_MEDIA_SSRC),
            );
            let mut d = TestDecoder::new(
                TEST_FEC_SSRC,
                TEST_MEDIA_SSRC,
                &[TEST_ABS_SEND_TIME_EXT_ID, TEST_TRANSPORT_CC_EXT_ID],
            );
            for i in 0..count {
                if i != lost {
                    assert!(
                        d.decode_raw(&received[i]).is_empty(),
                        "two_byte_idx={two_byte_idx} lost={lost} i={i}"
                    );
                }
            }
            let recovered = d.decode(&fec.0, &fec.1);
            assert_eq!(
                recovered.len(),
                1,
                "two_byte_idx={two_byte_idx} lost={lost}"
            );
            // The recovered packet is the protected one, with zeroed mutable extensions.
            assert_eq!(
                recovered[0].wire(),
                protected[lost],
                "two_byte_idx={two_byte_idx} lost={lost}"
            );
        }
    }

    /// Without the mutable-extension list the same loss recovers *wrong* bytes, which is exactly
    /// what the list exists to prevent (decoder.go:343-388, set by `SetMutableExtensionIDs`
    /// decoder.go:133-141).
    #[test]
    fn empty_mutable_extension_list_corrupts_the_recovery() {
        let base = 780u16;
        let build = |mutable: bool| {
            (0..3usize)
                .map(|i| {
                    let abs = if mutable {
                        [0xA0 + i as u8, 0, 0]
                    } else {
                        [0, 0, 0]
                    };
                    let ext = one_byte_ext(&[(TEST_ABS_SEND_TIME_EXT_ID, &abs)]);
                    rtp_raw(
                        base.wrapping_add(i as u16),
                        1000 * i as u32,
                        TEST_MEDIA_SSRC,
                        TEST_MEDIA_PT,
                        false,
                        &[],
                        Some(&ext),
                        &[i as u8; 40],
                    )
                })
                .collect::<Vec<_>>()
        };
        let protected = build(false); // what the sender protected
        let received = build(true); // what the SFU holds
        let refs: Vec<&[u8]> = protected.iter().map(Vec::as_slice).collect();
        let fec = fec_packet(
            971,
            build_fec_payload(&refs, base, mask0_for(3), 0, 0, TEST_MEDIA_SSRC),
        );

        // No mutable extension ids: the abs-send-time byte of the surviving packets leaks in.
        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        for i in [0usize, 2] {
            assert!(d.decode_raw(&received[i]).is_empty());
        }
        let recovered = d.decode(&fec.0, &fec.1);
        assert_eq!(recovered.len(), 1);
        assert_ne!(
            recovered[0].wire(),
            protected[1],
            "the unprotected mutable extension must corrupt the recovery"
        );
        let at = 12 + 4 + 1; // value bytes of the one-byte extension item
        assert_eq!(
            &recovered[0].wire()[at..at + 3],
            &[0xA0 ^ 0xA2, 0, 0],
            "the surviving packets' abs-send-time leaks into the recovery"
        );

        // With the id listed the same packets recover exactly.
        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[TEST_ABS_SEND_TIME_EXT_ID]);
        for i in [0usize, 2] {
            assert!(d.decode_raw(&received[i]).is_empty());
        }
        let recovered = d.decode(&fec.0, &fec.1);
        assert_eq!(recovered.len(), 1);
        assert_eq!(recovered[0].wire(), protected[1]);
    }

    /// Go: `zeroExtensions` (decoder.go:343-388) — one-byte id 15 stops the walk, padding bytes are
    /// skipped, an unknown profile is left alone, values of non-mutable ids survive.
    #[test]
    fn zero_extensions_walk_details() {
        let ids = [TEST_ABS_SEND_TIME_EXT_ID, TEST_TRANSPORT_CC_EXT_ID];

        // id 15 terminates: the item after it must keep its bytes (decoder.go:369-371). The
        // reserved id is written by hand because `one_byte_ext` rejects it.
        let body = vec![
            (TEST_ABS_SEND_TIME_EXT_ID << 4) | 2,
            0xA0,
            0xB0,
            0xC0,
            (15 << 4) | 0, // reserved id, stops parsing
            0x20,
            0x30,
            0x40,
        ];
        let ext = extension_block(EXTENSION_PROFILE_ONE_BYTE, &mut body.clone());
        let mut raw = rtp_raw(
            1,
            2,
            TEST_MEDIA_SSRC,
            TEST_MEDIA_PT,
            false,
            &[],
            Some(&ext),
            b"x",
        );
        let before = raw.clone();
        zero_extensions(&mut raw, &ids);
        let at = 12 + 4; // start of the extension body
        assert_eq!(
            &raw[at + 1..at + 4],
            &[0, 0, 0],
            "the item before id 15 is zeroed"
        );
        assert_eq!(
            &raw[at + 4..],
            &before[at + 4..],
            "the walk stopped at the reserved id"
        );

        // Two-byte profile zeroes at its own offsets (decoder.go:372-376).
        let ext = two_byte_ext(&[
            (TEST_ABS_SEND_TIME_EXT_ID, &[1, 2, 3]),
            (TEST_DEPENDENCY_DESC_ID, &[9, 9, 9, 9]),
        ]);
        let mut raw = rtp_raw(
            1,
            2,
            TEST_MEDIA_SSRC,
            TEST_MEDIA_PT,
            false,
            &[],
            Some(&ext),
            b"y",
        );
        zero_extensions(&mut raw, &ids);
        let at = 12 + 4;
        assert_eq!(&raw[at + 2..at + 5], &[0, 0, 0], "abs-send-time");
        assert_eq!(
            &raw[at + 7..at + 11],
            &[9, 9, 9, 9],
            "id 7 is not in the mutable list"
        );

        // Zero padding bytes are skipped and the walk continues past them (decoder.go:360-363).
        let body = vec![
            0u8,
            0u8,
            (TEST_TRANSPORT_CC_EXT_ID << 4) | 1,
            0x11,
            0x22,
            0u8,
            0u8,
            0u8,
        ];
        let ext = extension_block(EXTENSION_PROFILE_ONE_BYTE, &mut body.clone());
        let mut raw = rtp_raw(
            1,
            2,
            TEST_MEDIA_SSRC,
            TEST_MEDIA_PT,
            false,
            &[],
            Some(&ext),
            b"z",
        );
        zero_extensions(&mut raw, &ids);
        assert_eq!(&raw[12 + 4 + 3..12 + 4 + 5], &[0, 0], "item after padding");

        // A non-RFC 8285 profile stops immediately (decoder.go:377-378).
        let body = vec![0x22, 0xA0, 0xB0, 0xC0];
        let ext = extension_block(0x1234, &mut body.clone());
        let mut raw = rtp_raw(
            1,
            2,
            TEST_MEDIA_SSRC,
            TEST_MEDIA_PT,
            false,
            &[],
            Some(&ext),
            b"w",
        );
        let before = raw.clone();
        zero_extensions(&mut raw, &ids);
        assert_eq!(raw, before, "an opaque extension block is left alone");

        // No extension bit: left alone (decoder.go:346).
        let mut raw = rtp_raw(1, 2, TEST_MEDIA_SSRC, TEST_MEDIA_PT, false, &[], None, b"z");
        let before = raw.clone();
        zero_extensions(&mut raw, &ids);
        assert_eq!(raw, before);

        // Empty id list: left alone (decoder.go:346).
        let ext = one_byte_ext(&[(TEST_ABS_SEND_TIME_EXT_ID, &[1, 2, 3])]);
        let mut raw = rtp_raw(
            1,
            2,
            TEST_MEDIA_SSRC,
            TEST_MEDIA_PT,
            false,
            &[],
            Some(&ext),
            b"z",
        );
        let before = raw.clone();
        zero_extensions(&mut raw, &[]);
        assert_eq!(raw, before);
    }

    /// Go's `getFECMediaPacketLocked` returns `errFECMediaPacketNotFound` for RTX-repaired sequence
    /// numbers (buffer_base.go:1096), so they never participate in the XOR: a mask holding one RTX
    /// packet plus one real loss counts as two missing and recovers nothing.
    #[test]
    fn rtx_repaired_sequences_do_not_participate() {
        let media = make_media_packets(800, 5);
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let fec = fec_packet(
            980,
            build_fec_payload(&refs, 800, mask0_for(5), 0, 0, TEST_MEDIA_SSRC),
        );

        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        for (i, pkt) in media.iter().enumerate() {
            let seq = u16::from_be_bytes([pkt[2], pkt[3]]);
            // 802 is genuinely lost; 801 arrived via RTX and must stay out of the XOR.
            if seq == 801 || seq == 802 {
                continue;
            }
            assert!(d.decode_raw(pkt).is_empty(), "i={i}");
        }
        let recovered = d.decode(&fec.0, &fec.1);
        assert!(
            recovered.is_empty(),
            "seq 801 (RTX) and 802 (lost) both count as missing"
        );
        assert_eq!(d.retained().len(), 1);
        assert_eq!(d.decoder.stats().fec_packets_discarded, 0);

        // Positive control: once 801 is readable the same retained packet recovers 802.
        let recovered = d.decode_raw(&media[1]);
        assert_recovers(&media[2], &recovered);
    }

    /// Go: `recoverPacket`'s payload-length sanity checks (decoder.go:440-443): the declared length
    /// must fit in the FEC payload and stay within `maxMediaPacketSize`. Both paths count a discard
    /// and retire the FEC packet (decoder.go:286-291).
    #[test]
    fn rejects_impossible_recovered_payload_length() {
        let media = make_media_packets(900, 5);
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let lost = 2usize;

        // The length the decoder derives is `fec[2..4] ^ XOR(len of each present packet)`, so
        // forcing a value means pre-XORing the lengths that stay in the group.
        let present_xor = media.iter().enumerate().fold(0u16, |acc, (i, pkt)| {
            if i == lost {
                acc
            } else {
                acc ^ (pkt.len() - 12) as u16
            }
        });

        for (want, fec_payload_len) in [
            (1400usize, 100usize), // longer than the FEC payload (decoder.go:441 first clause)
            (1489, 1489),          // 1489 + 12 > 1500 (decoder.go:441 second clause)
        ] {
            let mut payload = build_fec_payload(&refs, 900, mask0_for(5), 0, 0, TEST_MEDIA_SSRC);
            payload[2..4].copy_from_slice(&((want as u16) ^ present_xor).to_be_bytes());
            payload.truncate(20);
            payload.resize(20 + fec_payload_len, 0x5a);
            let fec = fec_packet(990, payload);

            let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
            for (i, pkt) in media.iter().enumerate() {
                if i != lost {
                    assert!(d.decode_raw(pkt).is_empty());
                }
            }
            let recovered = d.decode(&fec.0, &fec.1);
            assert!(
                recovered.is_empty(),
                "want {want} payload {fec_payload_len}"
            );
            assert_eq!(
                d.decoder.stats().fec_packets_discarded,
                1,
                "want {want} payload {fec_payload_len}"
            );
            assert!(
                d.retained().is_empty(),
                "an unusable FEC packet is retired (decoder.go:289)"
            );
        }
    }

    /// Go: `recoverPacket` rejects a looked-up protected packet shorter than the fixed header
    /// (decoder.go:416-418), which counts a discard (:288).
    #[test]
    fn rejects_truncated_protected_packet() {
        let media = make_media_packets(950, 4);
        let refs: Vec<&[u8]> = media.iter().map(Vec::as_slice).collect();
        let fec = fec_packet(
            995,
            build_fec_payload(&refs, 950, mask0_for(4), 0, 0, TEST_MEDIA_SSRC),
        );

        let mut d = TestDecoder::new(TEST_FEC_SSRC, TEST_MEDIA_SSRC, &[]);
        assert!(d.decode_raw(&media[0]).is_empty());
        // 951 "exists" in the store but only holds 10 bytes, so the lookup succeeds with n < 12
        // while 953 is the single genuinely missing packet.
        d.media.insert(951, vec![0u8; 10]);
        assert!(d.decode_raw(&media[2]).is_empty());

        assert!(d.decode(&fec.0, &fec.1).is_empty());
        assert_eq!(
            d.decoder.stats().fec_packets_discarded,
            1,
            "decoder.go:416-418 rejects the short protected packet"
        );
        assert!(d.retained().is_empty());
    }

    /// Go's `seqDiff`/`isNewerSeq` helpers (decoder.go:575-587).
    #[test]
    fn sequence_helpers_match_go() {
        assert_eq!(seq_diff(10, 4), 6);
        assert_eq!(seq_diff(4, 10), 6);
        assert_eq!(seq_diff(0, 0x8000), 0x8000);
        // The 0x3fff bound of discardOldFECPackets (decoder.go:194).
        assert!(seq_diff(0x4001, 1) > OLD_FEC_SEQ_DIFF);
        assert!(!(seq_diff(0x4000, 1) > OLD_FEC_SEQ_DIFF));

        assert!(is_newer_seq(1, 2));
        assert!(!is_newer_seq(2, 2));
        assert!(!is_newer_seq(2, 1));
        assert!(is_newer_seq(65535, 0)); // wrap
        assert!(!is_newer_seq(0, 65535));
        // Half-way mark: value > prev wins (decoder.go:582-584).
        assert!(is_newer_seq(0, 0x8000));
        assert!(!is_newer_seq(0x8000, 0));
    }

    /// `split_recovered` reproduces pion's Unmarshal/MarshalSize agreement for normal headers, the
    /// CSRC and RFC 3550 cases, and the `Unmarshal` errors Go turns into a failed recovery
    /// (decoder.go:463-466).
    #[test]
    fn split_recovered_reports_header_and_payload() {
        // One-byte profile: header is 12 + round4(4 + 1 + 4) = 24.
        let ext = one_byte_ext(&[(3, &[1, 2, 3, 4])]);
        let raw = rtp_raw(
            7,
            9,
            TEST_MEDIA_SSRC,
            TEST_MEDIA_PT,
            true,
            &[],
            Some(&ext),
            b"payload",
        );
        let (header, payload) = split_recovered(&raw).unwrap();
        assert_eq!(header.len(), 12 + 12);
        assert_eq!(header, raw[..header.len()]);
        assert_eq!(payload, b"payload");
        assert_eq!(
            u16::from_be_bytes([header[14], header[15]]),
            8 / 4,
            "the length word counts the padded body words, not the profile+length prefix"
        );

        // Two-byte profile: body = (2 + 2) + (2 + 4) = 10, padded to 12, block = 16.
        let ext = two_byte_ext(&[(3, &[1, 2]), (4, &[3, 4, 5, 6])]);
        let raw = rtp_raw(
            7,
            9,
            TEST_MEDIA_SSRC,
            TEST_MEDIA_PT,
            false,
            &[],
            Some(&ext),
            b"ab",
        );
        let (header, payload) = split_recovered(&raw).unwrap();
        assert_eq!(header, raw[..header.len()]);
        assert_eq!(header.len(), 12 + 16);
        assert_eq!(u16::from_be_bytes([header[14], header[15]]), 12 / 4);
        assert_eq!(payload, b"ab");

        // A CSRC list is part of the header, not of the payload.
        let raw = rtp_raw(
            7,
            9,
            TEST_MEDIA_SSRC,
            TEST_MEDIA_PT,
            false,
            &[1, 2],
            None,
            b"abc",
        );
        let (header, payload) = split_recovered(&raw).unwrap();
        assert_eq!(header.len(), 20);
        assert_eq!(payload, b"abc");

        // A non-RFC 8285 profile keeps the whole block as one opaque extension
        // (packet.go:219-223, :343-353).
        let mut raw = vec![
            0x90, 96, 0, 1, 0, 0, 0, 2, 0, 0, 0, 3, 0x12, 0x34, 0x00, 0x01,
        ];
        raw.extend_from_slice(&[7, 7, 7, 7]);
        let (header, payload) = split_recovered(&raw).unwrap();
        assert_eq!(header, raw);
        assert!(payload.is_empty());

        // An extension length word that overruns the packet is pion's
        // errHeaderSizeInsufficientForExtension, which Go reports as a failed recovery.
        let raw = vec![
            0x90, 96, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0xBE, 0xDE, 0x00, 0x04, b'x', b'y',
        ];
        assert_eq!(
            split_recovered(&raw),
            Err("header size insufficient for extension body")
        );
        // A one-byte item whose payload overruns the block errors the same way (packet.go:211-213).
        let raw = vec![
            0x90, 96, 0, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0xBE, 0xDE, 0x00, 0x01, 0x3F, 0, 0, 0,
        ];
        assert_eq!(
            split_recovered(&raw),
            Err("header size insufficient for extension payload")
        );
        // Too short for the fixed header at all (packet.go:108-110).
        assert_eq!(
            split_recovered(&[0x80, 96, 0]),
            Err("header size insufficient")
        );
    }
}
