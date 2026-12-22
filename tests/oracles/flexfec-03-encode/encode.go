// Sender-drive vectors: each "encode" row is one flexfec.Encoder lifetime, stepped through the
// public Go API on the virtual clock, with every repair packet and every expected value read back
// from the sealed code. The "lossfilter", "expfilter" and "lossagg" rows step the private loss
// filter, the exponential filter and the report aggregator the same way.

package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"math"
	"os"
	"strings"
	"time"

	"github.com/pion/rtp"

	"github.com/livekit/protocol/logger"
	"github.com/livekit/protocol/utils/mono"
	lkflex "livekit-rs-tests/flexfec03encodeoracle/lkflex"
)

func produce(emit func(string, any)) {
	scalars(emit)
	encodes(emit)
}

// ---------------------------------------------------------------------- rows

type encRepair struct {
	Wire       string `json:"wire"`
	Seq        uint16 `json:"seq"`
	TS         uint32 `json:"ts"`
	SSRC       uint32 `json:"ssrc"`
	PT         uint8  `json:"pt"`
	PayloadLen int    `json:"payload_len"`
	Size       int    `json:"size"`
}

// encStep is one public call on the encoder. The fields used depend on Kind.
type encStep struct {
	Kind string `json:"kind"`
	AtNs int64  `json:"at_ns"`

	// media: the plan of the packet handed to Encode, plus a prefix of the SHA-256 of its exact
	// wire bytes so a rebuilder can tell a wrong packet from a wrong encoder.
	Media    *mediaSpec `json:"media,omitempty"`
	WireHash string     `json:"wire_hash,omitempty"`
	Key      bool       `json:"key,omitempty"`
	Record   bool       `json:"record,omitempty"`

	FractionLost uint8  `json:"fraction_lost,omitempty"`
	RTTMs        int64  `json:"rtt_ms,omitempty"`
	Width        uint32 `json:"width,omitempty"`
	Height       uint32 `json:"height,omitempty"`

	Mode    int    `json:"mode,omitempty"`
	Factor  uint8  `json:"factor,omitempty"`
	Percent uint32 `json:"percent,omitempty"`
	Layer   int32  `json:"layer,omitempty"`

	Packets      int `json:"packets,omitempty"`
	PayloadBytes int `json:"payload_bytes,omitempty"`
	RTPBytes     int `json:"rtp_bytes,omitempty"`

	SeedSSRC uint32 `json:"seed_ssrc,omitempty"`
	SeedSN   uint16 `json:"seed_sn,omitempty"`
}

// encObs is the sealed encoder's state observed after the step at index I.
type encObs struct {
	I            int         `json:"i"`
	Repairs      []encRepair `json:"repairs"`
	DeltaFactor  uint8       `json:"delta_factor"`
	KeyFactor    uint8       `json:"key_factor"`
	AdaptDelta   uint8       `json:"adaptive_delta"`
	AdaptKey     uint8       `json:"adaptive_key"`
	Enabled      bool        `json:"enabled"`
	Overhead     uint32      `json:"overhead_percent"`
	Configured   uint32      `json:"configured_percent"`
	LayerPercent uint32      `json:"layer_percent"`
	Layer        int32       `json:"layer"`
	StateSSRC    uint32      `json:"state_ssrc"`
	StateSN      uint16      `json:"state_sn"`
	GroupCount   int         `json:"group_count"`
	Allocated    bool        `json:"storage_allocated"`
	Mode         int         `json:"protection_mode"`
	Factor       uint8       `json:"protection_factor"`
	FrameTS      uint32      `json:"frame_timestamp"`
	FrameKey     bool        `json:"frame_key"`
	SentMedia    uint64      `json:"sent_media_bytes"`
	SentRepair   uint64      `json:"sent_repair_bytes"`
	Measured     uint32      `json:"measured_percent"`
	CBPackets    int         `json:"callback_packets"`
	CBBytes      int         `json:"callback_bytes"`

	BitrateKbps        uint64 `json:"bitrate_kbps_bits"`
	FrameRate          uint64 `json:"frame_rate_bits"`
	PacketsPerFrame    uint64 `json:"packets_per_frame_bits"`
	PacketsPerFrameKey uint64 `json:"packets_per_frame_key_bits"`
	FrameBytes         int    `json:"frame_bytes"`
	WindowBytes        uint64 `json:"window_bytes"`
}

// MarshalJSON writes the drive with its per-step observations columnar: every present column is an
// array of exactly len(steps) entries, and a column that is absent is the zero value of its type at
// every step. Repairs stay positional in their own column. Thirty field names per step outweigh the
// values they carry, and most of them are zero in most rows.
func (e *encRow) MarshalJSON() ([]byte, error) {
	repairs := make([][]encRepair, len(e.Obs))
	for i := range e.Obs {
		repairs[i] = []encRepair{}
		if e.Obs[i].Repairs != nil {
			repairs[i] = e.Obs[i].Repairs
		}
	}
	return json.Marshal(map[string]any{
		"name": e.Name, "fec_ssrc": e.FECSSRC, "media_ssrc": e.MediaSSRC, "fec_pt": e.FECPT,
		"media_pt": e.MediaPT, "seed_sn": e.SeedSN, "start_ns": e.StartNs,
		"steps": e.Steps, "obs": obsColumns(e.Obs), "repairs": repairs,
	})
}

func obsColumns(obs []encObs) map[string]any {
	out := map[string]any{}
	add := func(name string, zero any, get func(*encObs) any) {
		vals := make([]any, 0, len(obs))
		nonzero := false
		for i := range obs {
			v := get(&obs[i])
			if v != zero {
				nonzero = true
			}
			vals = append(vals, v)
		}
		if nonzero {
			out[name] = vals
		}
	}
	add("delta_factor", uint8(0), func(o *encObs) any { return o.DeltaFactor })
	add("key_factor", uint8(0), func(o *encObs) any { return o.KeyFactor })
	add("adaptive_delta", uint8(0), func(o *encObs) any { return o.AdaptDelta })
	add("adaptive_key", uint8(0), func(o *encObs) any { return o.AdaptKey })
	add("enabled", false, func(o *encObs) any { return o.Enabled })
	add("overhead_percent", uint32(0), func(o *encObs) any { return o.Overhead })
	add("configured_percent", uint32(0), func(o *encObs) any { return o.Configured })
	add("layer_percent", uint32(0), func(o *encObs) any { return o.LayerPercent })
	add("layer", int32(0), func(o *encObs) any { return o.Layer })
	add("state_ssrc", uint32(0), func(o *encObs) any { return o.StateSSRC })
	add("state_sn", uint16(0), func(o *encObs) any { return o.StateSN })
	add("group_count", 0, func(o *encObs) any { return o.GroupCount })
	add("storage_allocated", false, func(o *encObs) any { return o.Allocated })
	add("protection_mode", 0, func(o *encObs) any { return o.Mode })
	add("protection_factor", uint8(0), func(o *encObs) any { return o.Factor })
	add("frame_timestamp", uint32(0), func(o *encObs) any { return o.FrameTS })
	add("frame_key", false, func(o *encObs) any { return o.FrameKey })
	add("sent_media_bytes", uint64(0), func(o *encObs) any { return o.SentMedia })
	add("sent_repair_bytes", uint64(0), func(o *encObs) any { return o.SentRepair })
	add("measured_percent", uint32(0), func(o *encObs) any { return o.Measured })
	add("callback_packets", 0, func(o *encObs) any { return o.CBPackets })
	add("callback_bytes", 0, func(o *encObs) any { return o.CBBytes })
	add("bitrate_kbps_bits", uint64(0), func(o *encObs) any { return o.BitrateKbps })
	add("frame_rate_bits", uint64(0), func(o *encObs) any { return o.FrameRate })
	add("packets_per_frame_bits", uint64(0), func(o *encObs) any { return o.PacketsPerFrame })
	add("packets_per_frame_key_bits", uint64(0), func(o *encObs) any { return o.PacketsPerFrameKey })
	add("frame_bytes", 0, func(o *encObs) any { return o.FrameBytes })
	add("window_bytes", uint64(0), func(o *encObs) any { return o.WindowBytes })
	return out
}

type encRow struct {
	Name      string    `json:"name"`
	FECSSRC   uint32    `json:"fec_ssrc"`
	MediaSSRC uint32    `json:"media_ssrc"`
	FECPT     uint8     `json:"fec_pt"`
	MediaPT   uint8     `json:"media_pt"`
	SeedSN    uint16    `json:"seed_sn"`
	StartNs   int64     `json:"start_ns"`
	Steps     []encStep `json:"steps"`
	Obs       []encObs  `json:"-"`

	// packets holds the built media packets for the drive; it is not serialised.
	packets []*rtp.Packet
}

// wireHashPrefix is the abbreviated digest carried on a media step.
func wireHashPrefix(raw []byte) string {
	sum := sha256Sum(raw)
	return tohex(sum[:8])
}

// ---------------------------------------------------------------------- script builder

// script accumulates steps with a monotonic virtual clock stepping dt nanoseconds per call.
type script struct {
	row *encRow
	ns  int64
	dt  int64
}

func newScript(name string) *script {
	return &script{
		row: &encRow{Name: name, FECSSRC: fecSSRC, MediaSSRC: mediaSSRC, FECPT: fecPT, MediaPT: mediaPT,
			SeedSN: 7000, StartNs: startNs},
		ns: startNs,
		dt: int64(time.Millisecond),
	}
}

func (s *script) step(kind string) {
	s.ns += s.dt
	s.row.Steps = append(s.row.Steps, encStep{Kind: kind, AtNs: s.ns})
}

func (s *script) last() *encStep { return &s.row.Steps[len(s.row.Steps)-1] }

func (s *script) at(ns int64) { s.ns = ns }

func (s *script) media(m mediaSpec, key, record bool) {
	p := m.build()
	raw := wireOf(p)
	// The encoder is handed a header and payload, exactly as the pacer hands it the marshalled
	// packet, so round-trip the wire first and describe what actually went over it.
	back := &rtp.Packet{}
	if err := back.Unmarshal(raw); err != nil {
		panic(err)
	}
	if back.MarshalSize() != len(raw) {
		panic("wire round-trip changed the packet length")
	}
	s.step("media")
	st := s.last()
	st.Media = &mediaSpec{Seq: back.Header.SequenceNumber, TS: back.Header.Timestamp,
		PT: back.Header.PayloadType, SSRC: back.Header.SSRC, Payload: m.Payload,
		Marker: m.Marker, Pad: m.Pad, ExtIDs: back.Header.GetExtensionIDs(), ExtLen: m.ExtLen,
		TwoByte: m.TwoByte, CSRC: back.Header.CSRC}
	st.WireHash = wireHashPrefix(raw)
	st.Key = key
	st.Record = record
	s.row.packets = append(s.row.packets, back)
}

// frame appends count media packets sharing one timestamp, the last with the marker set.
func (s *script) frame(fromSeq uint16, ts uint32, count, payload int, key bool, extIDs []uint8, twoByte bool) {
	for i := range count {
		s.media(mediaSpec{Seq: fromSeq + uint16(i), TS: ts, Payload: payload, Marker: i == count-1,
			ExtIDs: extIDs, ExtLen: 3, TwoByte: twoByte}, key, true)
	}
}

func (s *script) report(fraction uint8, rttMs int64, w, h uint32) {
	s.step("report")
	st := s.last()
	st.FractionLost, st.RTTMs, st.Width, st.Height = fraction, rttMs, w, h
}

func (s *script) percent(p uint32) { s.step("percent"); s.last().Percent = p }

func (s *script) protection(mode int, factor uint8) {
	s.step("protection")
	s.last().Mode, s.last().Factor = mode, factor
}

func (s *script) layer(l int32) { s.step("layer"); s.last().Layer = l }

func (s *script) record(packets, payloadBytes, rtpBytes int) {
	s.step("record")
	st := s.last()
	st.Packets, st.PayloadBytes, st.RTPBytes = packets, payloadBytes, rtpBytes
}

func (s *script) seed(ssrc uint32, sn uint16) {
	s.step("seed")
	s.last().SeedSSRC, s.last().SeedSN = ssrc, sn
}

func (s *script) close() { s.step("close") }

// ---------------------------------------------------------------------- the drive

func run(row *encRow) *encRow {
	mono.Set(row.StartNs)
	cbPackets, cbBytes := 0, 0
	mi := 0
	e := lkflex.NewEncoder(row.FECPT, row.FECSSRC, func(p, b int) { cbPackets += p; cbBytes += b })
	e.SeedState(lkflex.EncoderState{SSRC: row.FECSSRC, NextSequenceNumber: row.SeedSN})
	for i, s := range row.Steps {
		mono.Set(s.AtNs)
		repairs := []encRepair{}
		switch s.Kind {
		case "media":
			p := row.packets[mi]
			mi++
			out := e.Encode(&p.Header, p.Payload, s.Key)
			payloadSum, rtpSum := 0, 0
			for j := range out {
				raw := wireOf(&out[j])
				repairs = append(repairs, encRepair{Wire: tohex(raw), Seq: out[j].SequenceNumber,
					TS: out[j].Timestamp, SSRC: out[j].SSRC, PT: out[j].PayloadType,
					PayloadLen: len(out[j].Payload), Size: len(raw)})
				payloadSum += len(out[j].Payload)
				rtpSum += len(raw)
			}
			// Mirrors pkg/sfu/buffer/downtrack accounting at the pacer: repairs are recorded
			// against the media bytes the sealed encoder itself accumulated.
			if s.Record {
				e.RecordSent(len(out), payloadSum, rtpSum)
			}
		case "report":
			e.OnReceiverReport(lkflex.NetworkStats{FractionLost: s.FractionLost,
				RTT: time.Duration(s.RTTMs) * time.Millisecond, Width: s.Width, Height: s.Height})
		case "protection":
			e.SetProtection(lkflex.Protection{Mode: lkflex.ProtectionMode(s.Mode), Factor: s.Factor})
		case "percent":
			e.SetProtectionPercent(s.Percent)
		case "layer":
			e.SetMeasurementLayer(s.Layer)
		case "record":
			e.RecordSent(s.Packets, s.PayloadBytes, s.RTPBytes)
		case "seed":
			e.SeedState(lkflex.EncoderState{SSRC: s.SeedSSRC, NextSequenceNumber: s.SeedSN})
		case "close":
			e.Close()
		default:
			panic("unknown step kind " + s.Kind)
		}
		delta, key := e.ProtectionFactors()
		aDelta, aKey := lkflex.SelEncoderAdaptiveFactors(e)
		oh := e.Overhead()
		state := e.GetState()
		mode, factor := lkflex.SelEncoderProtection(e)
		frameTS, frameKey := lkflex.SelEncoderFrame(e)
		sentMedia, sentRepair, _, measured := lkflex.SelEncoderMeasurement(e)
		br, fr, ppf, ppk, frameBytes, windowBytes := lkflex.SelEncoderAdaptiveRates(e)
		row.Obs = append(row.Obs, encObs{
			I: i, Repairs: repairs, DeltaFactor: delta, KeyFactor: key,
			AdaptDelta: aDelta, AdaptKey: aKey, Enabled: e.Enabled(),
			Overhead: e.OverheadPercent(), Configured: oh.ConfiguredPercent,
			LayerPercent: oh.LayerPercent, Layer: oh.Layer,
			StateSSRC: state.SSRC, StateSN: state.NextSequenceNumber,
			GroupCount: lkflex.SelEncoderGroupCount(e), Allocated: lkflex.SelEncoderStorageAllocated(e),
			Mode: mode, Factor: factor, FrameTS: frameTS, FrameKey: frameKey,
			SentMedia: sentMedia, SentRepair: sentRepair, Measured: measured,
			CBPackets: cbPackets, CBBytes: cbBytes,
			BitrateKbps: math.Float64bits(br), FrameRate: math.Float64bits(fr),
			PacketsPerFrame: math.Float64bits(ppf), PacketsPerFrameKey: math.Float64bits(ppk),
			FrameBytes: frameBytes, WindowBytes: windowBytes,
		})
	}
	return row
}

// ---------------------------------------------------------------------- the drives

func encodes(emit func(string, any)) {
	emitRow := func(s *script) {
		r := run(s.done())
		emit("encode", r)
		// The same repair packets must satisfy Go's own receiver, or the corpus would only prove
		// that one sealed file agrees with another.
		if rt := roundtrip(r); rt != nil {
			emit("roundtrip", rt)
		}
	}

	// Negotiation alone must not allocate storage or emit a repair: the default mode is disabled
	// and protection storage is allocated lazily (encoder.go:168).
	s := newScript("defaults-no-protection")
	for f := range 10 {
		s.frame(uint16(1000+f*10), uint32(1000+f*3000), 10, 120, f == 0, nil, false)
	}
	emitRow(s)

	// The repair-count matrix: the presets LiveKit offers plus the rounding cases where a nominal
	// percentage alone differs, the minimum-one-repair rule and the disabled boundary. Each row is
	// a key frame of `count` packets followed by a delta frame of the same length.
	for _, count := range []int{1, 2, 3, 5, 6, 8, 20, 48} {
		for _, percent := range []uint32{0, 15, 25, 35, 100, 101} {
			s := newScript(fmt.Sprintf("frame-count-%d-pct-%d", count, percent))
			s.percent(percent)
			s.frame(2000, 45_000, count, 48, true, []uint8{3, 5}, false)
			s.frame(2000+uint16(count), 48_000, count, 48, false, []uint8{3}, false)
			emitRow(s)
		}
	}

	// A one-packet frame is protected immediately, with no wall-clock wait, and sparse frames
	// separated by more than the group age still each get their own repair.
	s = newScript("sparse-single-packet")
	s.percent(35)
	s.media(mediaSpec{Seq: 3000, TS: 90_000, Payload: 900, Marker: true}, true, true)
	s.dt = int64(5 * time.Millisecond)
	s.media(mediaSpec{Seq: 3001, TS: 91_500, Payload: 120, Marker: true}, false, true)
	s.at(s.ns + int64(300*time.Millisecond))
	s.media(mediaSpec{Seq: 3002, TS: 93_000, Payload: 120, Marker: true}, false, true)
	emitRow(s)

	// Repair sequence numbering across the 16-bit wrap, and SeedState for the same and for a
	// foreign repair SSRC (encoder.go:122).
	s = newScript("sequence-wrap-and-seed")
	s.row.SeedSN = 65535
	s.percent(35)
	for f := range 3 {
		s.frame(uint16(4000+f*2), uint32(30_000+f*3000), 2, 300, f == 0, nil, false)
	}
	s.seed(fecSSRC, 3)
	s.frame(4100, 40_000, 2, 300, false, nil, false)
	s.seed(0x0badf00d, 9)
	s.frame(4200, 41_000, 2, 300, false, nil, false)
	emitRow(s)

	// Retained storage reused across a wrapping sequence base, with CSRCs and one-byte
	// extensions, so a repair must reflect the second frame's headers rather than the first's.
	s = newScript("storage-reuse-csrc")
	s.row.SeedSN = 100
	s.percent(25)
	s.frame(65533, 20_000, 3, 60, true, []uint8{1, 3}, false)
	s.frame(0, 24_000, 3, 60, false, []uint8{1, 3, 7}, false)
	s.frame(3, 28_000, 2, 60, false, nil, true)
	emitRow(s)

	// Every group reset cause discards the partial block (encoder.go:175-183); the clean frame
	// that follows proves the reset rather than a mere absence of repairs.
	for _, c := range []struct {
		name string
		body func(s *script)
	}{
		{"gap", func(s *script) {
			s.media(mediaSpec{Seq: 5000, TS: 10_000, Payload: 100}, false, true)
			s.media(mediaSpec{Seq: 5001, TS: 10_000, Payload: 100}, false, true)
			s.media(mediaSpec{Seq: 5003, TS: 10_000, Payload: 100, Marker: true}, false, true)
		}},
		{"duplicate", func(s *script) {
			s.media(mediaSpec{Seq: 5000, TS: 10_000, Payload: 100}, false, true)
			s.media(mediaSpec{Seq: 5001, TS: 10_000, Payload: 100}, false, true)
			s.media(mediaSpec{Seq: 5001, TS: 10_000, Payload: 100, Marker: true}, false, true)
		}},
		{"out-of-order", func(s *script) {
			s.media(mediaSpec{Seq: 5000, TS: 10_000, Payload: 100}, false, true)
			s.media(mediaSpec{Seq: 5001, TS: 10_000, Payload: 100}, false, true)
			s.media(mediaSpec{Seq: 5000, TS: 10_000, Payload: 100, Marker: true}, false, true)
		}},
		{"codec", func(s *script) {
			s.media(mediaSpec{Seq: 5000, TS: 10_000, Payload: 100}, false, true)
			s.media(mediaSpec{Seq: 5001, TS: 10_000, PT: 98, Payload: 100, Marker: true}, false, true)
		}},
		{"ssrc", func(s *script) {
			s.media(mediaSpec{Seq: 5000, TS: 10_000, Payload: 100}, false, true)
			s.media(mediaSpec{Seq: 5001, TS: 10_000, SSRC: 0x5eed1234, Payload: 100, Marker: true}, false, true)
		}},
		{"timestamp", func(s *script) {
			s.media(mediaSpec{Seq: 5000, TS: 10_000, Payload: 100}, false, true)
			s.media(mediaSpec{Seq: 5001, TS: 13_500, Payload: 100, Marker: true}, false, true)
		}},
		{"stale", func(s *script) {
			s.media(mediaSpec{Seq: 5000, TS: 10_000, Payload: 100}, false, true)
			s.media(mediaSpec{Seq: 5001, TS: 10_000, Payload: 100}, false, true)
			s.at(s.ns + int64(201*time.Millisecond))
			s.media(mediaSpec{Seq: 5002, TS: 10_000, Payload: 100, Marker: true}, false, true)
		}},
		{"oversized", func(s *script) {
			s.media(mediaSpec{Seq: 5000, TS: 10_000, Payload: 100}, false, true)
			s.media(mediaSpec{Seq: 5001, TS: 10_000, Payload: lkflex.SelMaxEncoderMediaPacketSize() - 12 + 1,
				Marker: true}, false, true)
			s.media(mediaSpec{Seq: 5002, TS: 10_000, Payload: lkflex.SelMaxEncoderMediaPacketSize() - 12,
				Marker: true}, false, true)
		}},
		{"padding", func(s *script) {
			s.media(mediaSpec{Seq: 5000, TS: 10_000, Payload: 100}, false, true)
			s.media(mediaSpec{Seq: 5001, TS: 10_000, Payload: 8, Pad: 6, Marker: true}, false, true)
		}},
		{"empty", func(s *script) {
			s.media(mediaSpec{Seq: 5000, TS: 10_000, Payload: 100}, false, true)
			s.media(mediaSpec{Seq: 5001, TS: 10_000, Payload: 0, Marker: true}, false, true)
		}},
	} {
		s := newScript("reset-" + c.name)
		s.percent(35)
		c.body(s)
		s.frame(6000, 90_000, 3, 100, false, nil, false)
		emitRow(s)
	}

	// A large frame splits at MaxMediaPacketsPerGroup and the tail is still protected, so a
	// 99-packet frame yields repairs for 48, 48 and 3 packets (encoder.go:207).
	s = newScript("large-frame-99")
	s.percent(35)
	s.frame(7000, 500_000, 99, 96, true, []uint8{3}, false)
	emitRow(s)

	// Worst-case MTU headroom: a full 48-packet group at the reserved packet limit with
	// two-byte extensions, which is what forces all three masks (encoder.go:35). Every repair
	// must still fit maxMediaPacketSize, so the Rust port can assert the bound it inherits.
	s = newScript("size-limit-48x-mask3")
	s.percent(15)
	// The reservation is measured against a bare header, so an extension-heavy packet reaches the
	// limit at a smaller payload. Pick the payload that lands exactly on it, then overshoot once.
	hdr := len(wireOf(mediaSpec{Seq: 8000, TS: 700_000, Payload: 0,
		ExtIDs: []uint8{20, 22}, ExtLen: 3, TwoByte: true}.build()))
	limit := lkflex.SelMaxEncoderMediaPacketSize() - hdr
	for i := range 48 {
		s.media(mediaSpec{Seq: uint16(8000 + i), TS: 700_000, Payload: limit, Marker: i == 46,
			ExtIDs: []uint8{20, 22}, ExtLen: 3, TwoByte: true}, false, true)
		s.row.Steps[len(s.row.Steps)-1].Record = false
	}
	s.media(mediaSpec{Seq: 8048, TS: 700_000, Payload: limit + 1, Marker: true,
		ExtIDs: []uint8{20, 22}, ExtLen: 3, TwoByte: true}, false, true)
	emitRow(s)

	// A preset change keeps the group that is already accumulating and protects it at the new
	// rate; disabling protection discards it without a repair (encoder.go:232).
	s = newScript("percent-change-midframe")
	s.percent(15)
	s.media(mediaSpec{Seq: 9000, TS: 300_000, Payload: 200}, false, true)
	s.media(mediaSpec{Seq: 9001, TS: 300_000, Payload: 200}, false, true)
	s.percent(40)
	s.media(mediaSpec{Seq: 9002, TS: 300_000, Payload: 200}, false, true)
	s.media(mediaSpec{Seq: 9003, TS: 300_000, Payload: 200, Marker: true}, false, true)
	s.percent(0)
	s.media(mediaSpec{Seq: 9004, TS: 300_000, Payload: 200}, false, true)
	s.media(mediaSpec{Seq: 9005, TS: 300_000, Payload: 200, Marker: true}, false, true)
	s.percent(25)
	s.frame(9200, 320_000, 4, 200, false, nil, false)
	emitRow(s)

	// Measured overhead: one 1-packet frame of 112 RTP bytes with a 132-byte repair is 118 %,
	// clamped by the 1 s refresh interval, and falls back to the configured rate as frames grow
	// (encoder.go:395). RecordSent with zero packets is a no-op, and the telemetry callback still
	// runs for the repair packets that were handed out.
	s = newScript("measured-overhead")
	s.percent(15)
	s.media(mediaSpec{Seq: 9500, TS: 400_000, Payload: 112 - 12, Marker: true}, true, false)
	s.record(1, 132-12, 132)
	s.frame(9600, 410_000, 20, 1000, false, nil, false)
	s.record(4, 0, 0)
	s.percent(25)
	s.frame(9700, 420_000, 20, 1000, false, nil, false)
	emitRow(s)

	// Measurements belong to one spatial layer only (encoder.go:257): the reset on a layer change
	// clears the counters and the percent, and InvalidLayer attributes nothing to a layer.
	s = newScript("measurement-layer")
	s.percent(15)
	s.layer(0)
	s.frame(1000, 60_000, 1, 400, true, nil, false)
	s.record(1, 400, 500)
	s.layer(1)
	s.frame(1010, 61_000, 1, 400, false, nil, false)
	s.layer(lkflex.InvalidLayer)
	s.frame(1020, 62_000, 4, 400, false, nil, false)
	emitRow(s)

	// Adaptive protection: silent until a receiver report arrives, held by the 1 s max-window
	// filter for 10 s, decaying to zero as the reports clear, then key-frame-only protection
	// below the low-RTT NACK threshold (protection.go: adaptiveParams / lowRttNackMs).
	s = newScript("adaptive-lifecycle")
	s.protection(int(lkflex.ProtectionAdaptive), 0)
	s.dt = int64(33 * time.Millisecond)
	for f := range 3 {
		s.frame(uint16(11000+f*4), uint32(1_000_000+f*3000), 4, 1000, f == 0, nil, false)
	}
	s.report(26, 100, 1280, 720)
	for r := range 5 {
		for f := range 2 {
			s.frame(uint16(12000+r*8+f*4), uint32(2_000_000+r*10_000+f*3000), 4, 1000, false, nil, false)
		}
		s.report(26, 100, 1280, 720)
	}
	for range 12 {
		s.report(0, 100, 1280, 720)
	}
	for f := range 2 {
		s.frame(uint16(14000+f*4), uint32(3_000_000+f*3000), 4, 1000, false, nil, false)
	}
	s.report(26, 5, 1280, 720)
	s.frame(15000, 4_000_000, 4, 1000, true, nil, false)
	s.frame(15004, 4_030_000, 4, 1000, false, nil, false)
	emitRow(s)

	// Minimum protection keeps its configured floor with no loss at all, rises above it under
	// loss and returns to the floor as the loss filter ages out (protection.go: ProtectionMinimum).
	s = newScript("minimum-floor-and-rise")
	s.protection(int(lkflex.ProtectionMinimum), lkflex.SelProtectionFactorFromPercent(15))
	for f := range 12 {
		s.frame(uint16(20000+f*5), uint32(500_000+f*3000), 5, 800, f == 0, nil, false)
	}
	for r := range 2 {
		s.report(90, 100, 704, 576)
		for f := range 3 {
			s.frame(uint16(21000+r*15+f*5), uint32(700_000+r*20_000+f*3000), 5, 800, false, nil, false)
		}
	}
	for range 12 {
		s.report(0, 100, 704, 576)
	}
	for f := range 4 {
		s.frame(uint16(22000+f*5), uint32(900_000+f*3000), 5, 800, false, nil, false)
	}
	emitRow(s)

	// SetProtection normalisation: an out-of-range mode disables, Factor survives only in the
	// fixed and minimum modes, and a change while a group is accumulating keeps that group.
	s = newScript("mode-normalization")
	s.protection(int(lkflex.ProtectionFixed), 63)
	s.protection(int(lkflex.ProtectionDisabled), 63)
	s.protection(int(lkflex.ProtectionAdaptive), 63)
	s.protection(int(lkflex.ProtectionMinimum), 63)
	s.protection(99, 63)
	s.protection(-1, 63)
	s.protection(0, 0)
	s.frame(23000, 800_000, 5, 300, true, nil, false)
	// 33 ms per step is a 30 fps cadence, so twelve frames give the bitrate window its 500 ms.
	s.dt = int64(33 * time.Millisecond)
	for f := range 12 {
		s.frame(uint16(23040+f*5), uint32(800_000+f*3000), 5, 1000, false, nil, false)
	}
	s.protection(int(lkflex.ProtectionAdaptive), 200)
	s.report(80, 150, 640, 480)
	s.frame(23100, 810_000, 5, 300, true, nil, false)
	s.report(80, 5, 640, 480)
	s.frame(23110, 811_000, 5, 300, true, nil, false)
	emitRow(s)

	// RecordSent before any protection, after a preset change, and after Close; Encode after
	// Close returns nothing and the state keeps the last sequence number.
	s = newScript("record-sent-edge-cases")
	s.record(0, 100, 100)
	s.record(2, 200, 200)
	s.percent(25)
	s.frame(24000, 900_000, 3, 400, false, nil, false)
	s.record(2, 0, 0)
	s.record(0, 500, 500)
	s.close()
	s.record(3, 10, 10)
	s.seed(fecSSRC, 41000)
	s.media(mediaSpec{Seq: 24100, TS: 910_000, Payload: 100, Marker: true}, false, false)
	emitRow(s)

	// Key-only overhead: an adaptive state whose delta factor is zero protects only the key frame
	// while the media denominator still counts every byte sent (encoder.go:161).
	s = newScript("key-only-overhead")
	s.protection(int(lkflex.ProtectionAdaptive), 0)
	s.dt = int64(33 * time.Millisecond)
	for f := range 12 {
		s.frame(uint16(30000+f*5), uint32(3_000_000+f*3000), 5, 1000, false, []uint8{3, 5}, false)
	}
	s.report(26, 5, 704, 576)
	s.frame(uint16(30000+12*5), uint32(3_000_000+12*3000), 12, 1000, true, []uint8{3, 5}, false)
	for f := range 3 {
		s.frame(uint16(30100+f*4), uint32(3_100_000+f*3000), 4, 1000, false, []uint8{3, 5}, false)
	}
	s.dt = int64(1100 * time.Millisecond)
	s.record(8, 0, 1100*8)
	emitRow(s)

	// The shape a subscriber pacer actually produces: one-byte abs-send-time (3) and transport-wide
	// (5) extensions with live values, mixed frame sizes, a key frame then deltas, and a receiver
	// report switching the stream into minimum protection between them.
	s = newScript("realistic-subscriber-stream")
	s.percent(25)
	s.dt = int64(700 * time.Microsecond)
	for f := range 6 {
		pkts := 3 + f
		if f == 0 {
			pkts = 9
		}
		s.frame(uint16(40000+f*12), uint32(4_000_000+f*2700), pkts, 900+f*37, f == 0, []uint8{3, 5}, false)
		if f == 2 {
			s.report(43, 60, 1920, 1080)
		}
	}
	s.protection(int(lkflex.ProtectionMinimum), lkflex.SelProtectionFactorFromPercent(35))
	s.frame(41000, 5_000_000, 7, 1200, true, []uint8{3, 5}, false)
	s.report(128, 250, 1920, 1080)
	s.frame(41100, 5_100_000, 7, 1200, false, []uint8{3, 5}, false)
	emitRow(s)

	// The key-frame latch is per timestamp: marking the second packet protects the rest of that
	// frame as key, and the first packet of the next frame clears it (encoder.go:152-161).
	s = newScript("frame-key-latch")
	s.protection(int(lkflex.ProtectionAdaptive), 0)
	s.dt = int64(33 * time.Millisecond)
	for f := range 10 {
		s.frame(uint16(44000+f*5), uint32(5_900_000+f*3000), 5, 1000, false, nil, false)
	}
	s.report(26, 100, 704, 576)
	s.dt = int64(time.Millisecond)
	s.media(mediaSpec{Seq: 45000, TS: 6_000_000, Payload: 500}, false, true)
	s.media(mediaSpec{Seq: 45001, TS: 6_000_000, Payload: 500}, true, true)
	s.media(mediaSpec{Seq: 45002, TS: 6_000_000, Payload: 500, Marker: true}, false, true)
	s.media(mediaSpec{Seq: 45003, TS: 6_003_000, Payload: 500}, true, true)
	s.media(mediaSpec{Seq: 45004, TS: 6_003_000, Payload: 500, Marker: true}, false, true)
	emitRow(s)

	emit("lossfilter", lossFilters())
	emit("expfilter", expFilters())
	emit("lossagg", lossAggs())
}

func (s *script) done() *encRow { return s.row }

// roundtrip feeds a row's own repairs, with a block member deliberately withheld, back through the
// sealed decoder. It returns nil when the row emitted no repair.
func roundtrip(r *encRow) any {
	last := -1
	for i, o := range r.Obs {
		if len(o.Repairs) > 0 {
			last = i
		}
	}
	if last < 0 {
		return nil
	}
	// The protected block is the run of media steps ending at the flush, capped by the group length
	// the encoder recorded itself. A flush by Close leaves the last packet already counted there.
	end := last
	for end >= 0 && r.Steps[end].Kind != "media" {
		end--
	}
	if end < 0 {
		return nil
	}
	size := 1
	if end > 0 {
		size = r.Obs[end-1].GroupCount
		if r.Steps[last].Kind == "media" {
			size++
		}
	}
	block := []int{}
	for i := end; i >= 0 && len(block) < size; i-- {
		if r.Steps[i].Kind != "media" {
			break
		}
		if len(block) > 0 && r.Steps[i].Media.Seq != r.Steps[block[0]].Media.Seq-1 {
			break
		}
		block = append([]int{i}, block...)
	}
	if len(block) < 2 {
		return nil
	}
	// With numFec repairs, pion's interleaved map covers media index j, j+numFec, j+2*numFec in slot
	// j%numFec, so withholding the trailing n packets of the block leaves one unknown per equation.
	n := len(r.Obs[last].Repairs)
	if n > len(block)-1 {
		n = len(block) - 1
	}
	rr := &rustRow{Name: r.Name, MediaSSRC: r.MediaSSRC, FECSSRC: r.FECSSRC, FECPT: r.FECPT,
		Mutable: []uint8{3, 5}}
	for i := range r.packets {
		rr.MediaWire = append(rr.MediaWire, tohex(wireOf(r.packets[i])))
	}
	for _, o := range r.Obs {
		for _, rp := range o.Repairs {
			rr.RepairWire = append(rr.RepairWire, rp.Wire)
		}
	}
	dropped := map[uint16]bool{}
	for _, idx := range block[len(block)-n:] {
		sn := r.Steps[idx].Media.Seq
		if !dropped[sn] {
			dropped[sn] = true
			rr.Drops = append(rr.Drops, sn)
		}
	}
	out := verifyRow(rr)
	out.Recovered = nil
	return out
}

// ---------------------------------------------------------------------- loss filter

type lfStep struct {
	NowMs  int64                  `json:"now_ms"`
	Sample uint8                  `json:"sample"`
	Loss   uint8                  `json:"loss"`
	State  lkflex.LossFilterState `json:"state"`
}

func lossFilters() []any {
	scripts := []struct {
		name  string
		steps [][2]int64
	}{
		{"warmup", [][2]int64{{0, 0}, {100, 12}, {200, 4}}},
		{"window-rollover", [][2]int64{{1000, 50}, {1500, 0}, {1999, 7}, {2000, 0}, {11000, 0}, {11001, 0}, {12000, 0}}},
		{"spike-kept", [][2]int64{{0, 10}, {999, 200}, {1000, 3}, {1001, 1}, {2000, 0}}},
		{"monotonic-ramp", [][2]int64{{0, 1}, {1000, 2}, {2000, 4}, {3000, 8}, {4000, 16}, {5000, 32}}},
		{"history-then-expire", [][2]int64{{0, 250}, {1000, 200}, {2000, 150}, {3000, 100}, {4000, 90},
			{5000, 80}, {6000, 70}, {7000, 60}, {8000, 50}, {9000, 40}, {10000, 30}, {11000, 20},
			{12000, 10}, {20000, 0}, {30000, 0}}},
		{"clamp-max", [][2]int64{{0, 255}, {1000, 255}, {2000, 254}}},
		{"same-millisecond", [][2]int64{{5000, 20}, {5000, 60}, {5000, 5}}},
	}
	var out []any
	for _, sc := range scripts {
		f := lkflex.SelNewLossFilter()
		var steps []lfStep
		for _, sp := range sc.steps {
			loss := lkflex.SelFilteredLoss(f, sp[0], uint8(sp[1]))
			steps = append(steps, lfStep{NowMs: sp[0], Sample: uint8(sp[1]), Loss: loss,
				State: lkflex.SelLossFilterState(f)})
		}
		out = append(out, map[string]any{"name": sc.name, "steps": steps})
	}
	return out
}

func expFilters() []any {
	samples := [][2]float64{{0, 1}, {10, 2}, {20, 4}, {30, 8}, {1000, 40}, {0, 0}, {5, 255}}
	var out []any
	for _, alpha := range []float64{0.9999, 0.9, 0.5, 1.0, 0.0} {
		f := lkflex.SelNewExpFilter(alpha)
		var rows []map[string]any
		for _, sp := range samples {
			filtered := lkflex.SelExpApply(f, sp[0], sp[1])
			a, same := lkflex.SelExpFilterState(f)
			if same != filtered {
				panic("exp filter read-back disagrees with apply")
			}
			rows = append(rows, map[string]any{
				"exp_bits": math.Float64bits(sp[0]), "sample_bits": math.Float64bits(sp[1]),
				"filtered_bits": math.Float64bits(filtered), "alpha_bits": math.Float64bits(a),
			})
		}
		out = append(out, map[string]any{"alpha_bits": math.Float64bits(alpha), "samples": rows})
	}
	return out
}

// ---------------------------------------------------------------------- loss aggregator

type laStep struct {
	Seq       uint32 `json:"seq"`
	TotalLost uint32 `json:"total_lost"`
	Fraction  uint8  `json:"fraction"`
	OK        bool   `json:"ok"`
}

func lossAggs() []any {
	scripts := []struct {
		name  string
		steps [][2]uint32
	}{
		{"warmup-and-threshold", [][2]uint32{{100, 0}, {104, 1}, {108, 2}, {112, 3}, {116, 4}, {120, 5}, {121, 5}}},
		{"exact-twenty", [][2]uint32{{1000, 0}, {1020, 19}}},
		{"clamped-to-255", [][2]uint32{{600, 0}, {620, 100}}},
		{"duplicates-clamp-lost", [][2]uint32{{500, 10}, {510, 8}, {520, 5}, {530, 0}, {540, 0}, {560, 0}}},
		{"zero-expected", [][2]uint32{{700, 4}, {700, 4}, {720, 24}}},
		{"extended-seq-wrap", [][2]uint32{{0xfffffe00, 0x000010}, {0x00000100, 0x000020}, {0x00000200, 0x0000ff}}},
		{"24bit-sign-edge", [][2]uint32{{2000, 0xffffff80}, {2030, 0x000000}, {2060, 0x000001}}},
		{"forward-jump-reset", [][2]uint32{{700, 0}, {0x00010000, 1}, {0x00010008, 2}, {0x00010030, 20}}},
		{"backward-step-reset", [][2]uint32{{0x00020000, 0}, {0x0000ff00, 0}, {0x0000ff10, 2}, {0x0000ff30, 12}}},
	}
	var out []any
	for _, sc := range scripts {
		var agg lkflex.LossAggregator
		var steps []laStep
		for _, sp := range sc.steps {
			fraction, ok := agg.Update(sp[0], sp[1])
			steps = append(steps, laStep{Seq: sp[0], TotalLost: sp[1], Fraction: fraction, OK: ok})
		}
		out = append(out, map[string]any{"name": sc.name, "steps": steps})
	}
	return out
}

// ---------------------------------------------------------------------- verify mode

// rustRow is the shape the Rust test writes: the media plan it fed its encoder, which packets a
// receiver "lost", and the repair packets the Rust encoder emitted.
type rustRow struct {
	Name       string   `json:"name"`
	MediaSSRC  uint32   `json:"media_ssrc"`
	FECSSRC    uint32   `json:"fec_ssrc"`
	FECPT      uint8    `json:"fec_pt"`
	Mutable    []uint8  `json:"mutable_ext_ids"`
	MediaWire  []string `json:"media_wire"`
	Drops      []uint16 `json:"drops"`
	RepairWire []string `json:"repair_wire"`
}

type verifyOut struct {
	Name          string            `json:"name"`
	Recovered     []string          `json:"recovered,omitempty"`
	Order         []uint16          `json:"order"`
	Expected      []uint16          `json:"expected"`
	Missing       []uint16          `json:"missing"`
	Stats         map[string]uint64 `json:"stats"`
	StatsUnmasked map[string]uint64 `json:"stats_unmasked"`
	MaskErases    bool              `json:"mask_erases"`
	Errors        []string          `json:"errors"`
	OK            bool              `json:"ok"`
}

func verify(w *bufio.Writer, path string) {
	var src *os.File
	if path == "-" {
		src = os.Stdin
	} else {
		f, err := os.Open(path)
		if err != nil {
			panic(err)
		}
		defer f.Close()
		src = f
	}
	sc := bufio.NewScanner(src)
	sc.Buffer(make([]byte, 1<<22), 1<<22)
	enc := json.NewEncoder(w)
	total, bad := 0, 0
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		var r rustRow
		if err := json.Unmarshal([]byte(line), &r); err != nil {
			panic(err)
		}
		total++
		o := verifyRow(&r)
		if !o.OK {
			bad++
		}
		if err := enc.Encode(o); err != nil {
			panic(err)
		}
	}
	if err := sc.Err(); err != nil {
		panic(err)
	}
	if err := w.Flush(); err != nil {
		panic(err)
	}
	fmt.Fprintf(os.Stderr, "verified %d rows, %d failed\n", total, bad)
	if bad != 0 {
		os.Exit(1)
	}
}

// verifyRow grades one repair set with the sealed Go decoder in two arrival orders: media delivered
// first (late FEC) and repairs held first, which is the order that exercises the decoder's retained
// repair list. Both passes must reconstruct exactly the withheld packets, byte-identical to the
// originals, so a repair packet is accepted by Go's receiver rather than merely equal to Go's
// sender output.
// verifyRow grades one repair set with the sealed Go decoder, in two arrival orders: the media
// delivered before the repairs (late FEC) and the repairs held first, which is the order that
// exercises the decoder's retained-repair list. Both passes must reconstruct exactly the withheld
// packets with the original wire bytes, so a repair packet is accepted by Go's receiver rather than
// merely equal to Go's sender output.
// verifyRow grades one repair set with the sealed Go decoder, withholding the dropped sequence
// numbers from the packet store the way pkg/sfu/buffer/buffer_base.go withholds an absent entry. It
// runs twice with the same arrival order (all media, then the repairs that were generated from them):
// once with the row's mutable extension IDs declared, where the decoder zeroes those values in every
// looked-up packet, and once with none declared, where it must reproduce the original wire bytes
// exactly. The two passes together pin the sender contract: the sealed encoder protects whatever
// bytes it is handed, so declaring an ID mutable makes the receiver erase the value the sender
// carried rather than restore it.
func verifyRow(r *rustRow) verifyOut {
	store := map[uint16][]byte{}
	bySeq := map[uint16]*rtp.Packet{}
	for _, hx := range r.MediaWire {
		raw := unhex(hx)
		p := &rtp.Packet{}
		if err := p.Unmarshal(raw); err != nil {
			panic(err)
		}
		store[p.SequenceNumber] = raw
		bySeq[p.SequenceNumber] = p
	}
	drops := map[uint16]bool{}
	for _, s := range r.Drops {
		drops[s] = true
	}
	pass := func(mutable []uint8, keepWire bool) ([]uint16, []string, []string, lkflex.DecoderStats, bool) {
		var errs, wire []string
		var order []uint16
		differed := false
		arrived := map[uint16]bool{}
		lookup := func(seq uint16, dst []byte) (int, error) {
			raw, ok := store[seq]
			if !ok || !arrived[seq] {
				return 0, fmt.Errorf("not available")
			}
			if len(raw) > len(dst) {
				return 0, fmt.Errorf("too large")
			}
			copy(dst, raw)
			return len(raw), nil
		}
		dec := lkflex.NewDecoder(r.FECSSRC, r.MediaSSRC, lkflex.MediaPacketLookup(lookup), logger.Nop{})
		if len(mutable) > 0 {
			dec.SetMutableExtensionIDs(mutable...)
		}
		feed := func(hx string, isRepair bool) {
			p := &rtp.Packet{}
			if err := p.Unmarshal(unhex(hx)); err != nil {
				if isRepair {
					errs = append(errs, "repair unmarshal: "+err.Error())
				}
				return
			}
			if !isRepair {
				if drops[p.SequenceNumber] {
					return
				}
				arrived[p.SequenceNumber] = true
			}
			for _, rec := range dec.DecodeFEC(p) {
				raw := wireOf(rec)
				order = append(order, rec.SequenceNumber)
				if keepWire {
					wire = append(wire, tohex(raw))
				}
				want, ok := bySeq[rec.SequenceNumber]
				if !ok {
					errs = append(errs, fmt.Sprintf("recovered unknown seq %d", rec.SequenceNumber))
					continue
				}
				// Declaring an ID mutable makes the receiver erase it on both sides of the XOR, so
				// the recovered packet is the original outside those extension values and the XOR of
				// the group's raw values inside them. Without any declared ID the wire must match.
				expect, got := wireOf(want), raw
				if len(mutable) > 0 {
					expect = lkflex.SelZeroExtensions(expect, mutable)
					got = lkflex.SelZeroExtensions(got, mutable)
					if tohex(wireOf(want)) != tohex(raw) {
						differed = true
					}
				}
				if tohex(expect) != tohex(got) {
					errs = append(errs, fmt.Sprintf("seq %d recovered with bytes that differ outside the mutable extensions",
						rec.SequenceNumber))
				}
			}
		}
		for _, hx := range r.MediaWire {
			feed(hx, false)
		}
		for _, hx := range r.RepairWire {
			feed(hx, true)
		}
		seen := map[uint16]bool{}
		for _, s := range order {
			seen[s] = true
		}
		for _, s := range r.Drops {
			if !seen[s] {
				errs = append(errs, fmt.Sprintf("seq %d was never recovered", s))
			}
		}
		return order, wire, errs, dec.Stats(), differed
	}
	stats := func(st lkflex.DecoderStats) map[string]uint64 {
		return map[string]uint64{
			"fec_packets_received":  st.FECPacketsReceived,
			"fec_bytes_received":    st.FECBytesReceived,
			"fec_packets_discarded": st.FECPacketsDiscarded,
			"packets_recovered":     st.PacketsRecovered,
		}
	}

	order, wire, errs, st, differed := pass(r.Mutable, true)
	rawOrder, _, rawErrs, rawSt, _ := pass(nil, false)
	out := verifyOut{Name: r.Name, Recovered: wire, Order: order, Expected: r.Drops,
		Stats: stats(st), StatsUnmasked: stats(rawSt), MaskErases: differed}
	for _, e := range rawErrs {
		errs = append(errs, "unmasked: "+e)
	}
	seen := map[uint16]int{}
	for _, s := range order {
		seen[s]++
	}
	rawSeen := map[uint16]int{}
	for _, s := range rawOrder {
		rawSeen[s]++
	}
	for s, n := range rawSeen {
		if seen[s] != n {
			errs = append(errs, fmt.Sprintf("masking disagreement on seq %d: %d vs %d recoveries", s, seen[s], n))
		}
	}
	for _, s := range r.Drops {
		if seen[s] == 0 {
			out.Missing = append(out.Missing, s)
		}
	}
	out.Errors = errs
	out.OK = len(errs) == 0
	return out
}
