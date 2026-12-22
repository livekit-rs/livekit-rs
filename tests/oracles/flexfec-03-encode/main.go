// Command flexfec03encodeoracle seals cross-language FlexFEC-03 *sender* vectors.
//
// pkg/sfu/flexfec/{encoder,protection,loss_aggregator,fec_rate_table,decoder}.go are copied verbatim
// from the sealed LiveKit v1.14.1 checkout into ./lkflex and compiled there with two stubs:
// protocol/logger (decoder.go's only import beyond pion) and protocol/utils/mono, whose UnixNano reads
// a virtual clock this program advances. ./export.go adds in-package observation shims and nothing
// else. Every expected value below - the repair packets with their wire bytes, the protection factors,
// the overhead estimates, the carried sequence state, the filtered loss - is read back from that
// sealed code, so the Rust port is graded against Go text rather than against a derivation of it.
//
// The media plans, the time script and the preset script are authored here; that is the input side.
//
// -mode=verify is the second leg: it reads a JSONL of repair packets produced by the *Rust* encoder
// and feeds them, with the same media plan minus the drops, through the sealed Go decoder, so a Rust
// repair packet is graded by Go's receiver and not only by byte equality with Go's sender.
package main

import (
	"bufio"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"os"
	"sort"

	"github.com/pion/rtp"

	lkflex "livekit-rs-tests/flexfec03encodeoracle/lkflex"
)

const (
	fecSSRC   = uint32(0x13579bdf)
	mediaSSRC = uint32(0x2468ace1)
	fecPT     = uint8(115)
	mediaPT   = uint8(96)
	// startNs is the virtual clock origin for a row. mono.UnixNano only ever gets differenced or
	// divided by the sealed code, so any origin works; this one is mid-day in nanoseconds.
	startNs = int64(1_700_000_000_000_000_000)
)

func main() {
	mode := flag.String("mode", "produce", "produce|verify")
	out := flag.String("out", "-", "vectors JSONL path, - for stdout")
	in := flag.String("in", "-", "verify: Rust-produced JSONL path, - for stdin")
	flag.Parse()

	var w *os.File
	if *out == "-" {
		w = os.Stdout
	} else {
		f, err := os.Create(*out)
		if err != nil {
			panic(err)
		}
		defer f.Close()
		w = f
	}
	bw := bufio.NewWriter(w)
	defer bw.Flush()
	emit := func(kind string, data any) {
		if err := json.NewEncoder(bw).Encode(row{Kind: kind, Data: data}); err != nil {
			panic(err)
		}
	}
	var count int
	emitRow := func(kind string, data any) {
		emit(kind, data)
		count++
	}

	switch *mode {
	case "produce":
		produce(emitRow)
		fmt.Fprintf(os.Stderr, "produced %d vector rows\n", count)
	case "verify":
		verify(bw, *in)
	case "rebuild":
		rebuild(bw, *in)
	default:
		panic("unknown mode")
	}
}

type row struct {
	Kind string `json:"kind"`
	Data any    `json:"data"`
}

// ---------------------------------------------------------------- media building

// mediaSpec is both the producer's packet plan and, for an "encode" row, the JSON description of
// one media input: a consumer rebuilds the identical wire bytes from it with the same defaulting
// and payload rule, and checks them against the step's wire hash.
type mediaSpec struct {
	Seq     uint16   `json:"seq"`
	TS      uint32   `json:"ts"`
	PT      uint8    `json:"pt"`
	SSRC    uint32   `json:"ssrc"`
	Payload int      `json:"payload_len"`
	Marker  bool     `json:"marker"`
	Pad     int      `json:"pad,omitempty"`
	ExtIDs  []uint8  `json:"ext_ids,omitempty"`
	ExtLen  int      `json:"ext_len,omitempty"`
	TwoByte bool     `json:"two_byte,omitempty"`
	CSRC    []uint32 `json:"csrc,omitempty"`
}

func (m mediaSpec) build() *rtp.Packet {
	if m.PT == 0 {
		m.PT = mediaPT
	}
	if m.SSRC == 0 {
		m.SSRC = mediaSSRC
	}
	p := &rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			Marker:         m.Marker,
			PayloadType:    m.PT,
			SequenceNumber: m.Seq,
			Timestamp:      m.TS,
			SSRC:           m.SSRC,
			CSRC:           m.CSRC,
		},
		Payload: make([]byte, m.Payload+m.Pad),
	}
	for i := range m.Payload {
		p.Payload[i] = byte((int(m.Seq) + i*7 + 3) & 0xff)
	}
	if m.Pad > 0 {
		p.Header.Padding = true
		p.Header.PaddingSize = byte(m.Pad)
		for i := m.Payload; i < m.Payload+m.Pad; i++ {
			p.Payload[i] = byte(m.Pad)
		}
	}
	if len(m.ExtIDs) > 0 {
		profile := uint16(rtp.ExtensionProfileOneByte)
		if m.TwoByte {
			profile = rtp.ExtensionProfileTwoByte
		}
		ids := append([]uint8{}, m.ExtIDs...)
		sort.Slice(ids, func(i, j int) bool { return ids[i] < ids[j] })
		p.Header.Extension = true
		p.Header.ExtensionProfile = profile
		for _, id := range ids {
			v := make([]byte, m.ExtLen)
			for i := range v {
				v[i] = byte(0xa0 + int(m.Seq%7) + i)
			}
			if err := p.Header.SetExtensionWithProfile(id, v, profile); err != nil {
				panic(err)
			}
		}
	}
	return p
}

func wireOf(p *rtp.Packet) []byte {
	buf := make([]byte, p.MarshalSize())
	n, err := p.MarshalTo(buf)
	if err != nil || n != len(buf) {
		panic(fmt.Sprintf("marshal: n=%d err=%v", n, err))
	}
	return buf
}

func unhex(s string) []byte {
	raw, err := hex.DecodeString(s)
	if err != nil {
		panic(err)
	}
	return raw
}

func tohex(raw []byte) string { return hex.EncodeToString(raw) }

// ---------------------------------------------------------------- scalar vectors

type percentRow struct {
	Percent uint32 `json:"percent"`
	Factor  uint8  `json:"factor"`
	Back    uint32 `json:"back"`
}

type factorRow struct {
	Loss     uint8     `json:"loss"`
	RttMs    int64     `json:"rtt_ms"`
	Width    int       `json:"width"`
	Height   int       `json:"height"`
	Bits     paramBits `json:"bits"`
	RawDelta uint8     `json:"raw_delta"`
	RawKey   uint8     `json:"raw_key"`
	Delta    uint8     `json:"delta"`
	Key      uint8     `json:"key"`
	TooLow   bool      `json:"too_low"`
	BitsPerF int       `json:"bits_per_frame"`
}

// paramBits carries the float64 inputs as exact IEEE-754 bits so the corpus never depends on
// decimal formatting on either side.
type paramBits struct {
	BitrateKbps uint64 `json:"bitrate_kbps"`
	FrameRate   uint64 `json:"frame_rate"`
	Ppf         uint64 `json:"packets_per_frame"`
	Ppk         uint64 `json:"packets_per_frame_key"`
}

func bitsOf(v lkflex.ParamsView) paramBits {
	return paramBits{
		BitrateKbps: math.Float64bits(v.BitrateKbps),
		FrameRate:   math.Float64bits(v.FrameRate),
		Ppf:         math.Float64bits(v.PacketsPerFrame),
		Ppk:         math.Float64bits(v.PacketsPerFrameKey),
	}
}

func fromBits(b paramBits, loss uint8, rtt int64, w, h int) lkflex.ParamsView {
	return lkflex.ParamsView{
		Loss: loss, RttMs: rtt,
		BitrateKbps:        math.Float64frombits(b.BitrateKbps),
		FrameRate:          math.Float64frombits(b.FrameRate),
		PacketsPerFrame:    math.Float64frombits(b.Ppf),
		PacketsPerFrameKey: math.Float64frombits(b.Ppk),
		Width:              w, Height: h,
	}
}

func scalars(emit func(string, any)) {
	var percents []percentRow
	for percent := uint32(0); percent <= 140; percent++ {
		f := lkflex.SelProtectionFactorFromPercent(percent)
		percents = append(percents, percentRow{Percent: percent, Factor: f, Back: lkflex.SelProtectionFactorToPercent(f)})
	}
	emit("percent", percents)

	type factorConv struct {
		Factor    uint8  `json:"factor"`
		Percent   uint32 `json:"percent"`
		Converted uint8  `json:"convert_fec_rate"`
	}
	var convs []factorConv
	for f := 0; f <= 255; f++ {
		convs = append(convs, factorConv{
			Factor:    uint8(f),
			Percent:   lkflex.SelProtectionFactorToPercent(uint8(f)),
			Converted: lkflex.SelConvertFECRate(uint8(f)),
		})
	}
	emit("factor-conv", convs)

	const undefined = -1.0
	losses := []uint8{0, 1, 2, 3, 5, 8, 13, 21, 26, 34, 43, 51, 64, 77, 90, 103, 116, 128, 129, 200, 255}
	rtts := []int64{0, 5, 19, 20, 21, 50, 100, 199, 200, 201, 300, 1000}
	rates := []float64{0, 1, 50, 100, 300, 1000, 2500, 5000, 20000}
	frames := []float64{1, 5, 15, 30, 60}
	resolutions := [][2]int{{704, 576}, {320, 180}, {1280, 720}, {1920, 1080}, {0, 0}, {-1, 576}, {352, 288}, {640, 480}}
	ppfs := []float64{undefined, 1, 2.4, 5, 20}
	ppks := []float64{undefined, 1, 3, 10, 60}

	var rows []factorRow
	add := func(v lkflex.ParamsView) {
		rawD, rawK := lkflex.SelProtectionFactorRaw(v)
		d, k := lkflex.SelAdaptiveProtectionFactors(v)
		rows = append(rows, factorRow{
			Loss: v.Loss, RttMs: v.RttMs, Width: v.Width, Height: v.Height,
			Bits:     bitsOf(v),
			RawDelta: rawD, RawKey: rawK, Delta: d, Key: k,
			TooLow:   lkflex.SelBitRateTooLowForFec(v),
			BitsPerF: lkflex.SelBitsPerFrame(v),
		})
	}
	// The libwebrtc comparison rows from protection_test.go, verbatim.
	for _, t := range []struct {
		loss uint8
		rtt  int64
		br   float64
		fr   float64
		w, h int
		ppf  float64
		ppk  float64
	}{
		{26, 100, 1000, 30, 704, 576, 3, 15},
		{26, 10, 1000, 30, 704, 576, 3, 15},
		{26, 100, 100, 15, 320, 180, 3, 15},
		{0, 100, 1000, 30, 704, 576, 3, 15},
		{13, 50, 2500, 30, 1280, 720, 4, 20},
		{64, 300, 300, 15, 320, 180, 1, 4},
		{200, 100, 1000, 30, 704, 576, 3, 15},
		{26, 100, 1000, 30, 0, 0, 3, 15},
	} {
		add(lkflex.ParamsView{Loss: t.loss, RttMs: t.rtt, BitrateKbps: t.br, FrameRate: t.fr,
			PacketsPerFrame: t.ppf, PacketsPerFrameKey: t.ppk, Width: t.w, Height: t.h})
	}
	// Frame-statistic sweep at a fixed network point, which is what drives BoostCodeRateKey and
	// the saturateUint8(0.5 + packetsPerFrame) rounding of both packet counts.
	for _, ppf := range append(ppfs, 254.5, 255.5, math.Inf(1), math.NaN()) {
		for _, ppk := range append(ppks, 254.5, 255.5, math.Inf(1), math.NaN()) {
			add(lkflex.ParamsView{Loss: 40, RttMs: 100, BitrateKbps: 1500, FrameRate: 30,
				PacketsPerFrame: ppf, PacketsPerFrameKey: ppk, Width: 704, Height: 576})
		}
	}
	// Frame-rate sweep, which moves BitsPerFrame.
	for _, fr := range frames {
		for _, br := range rates {
			add(lkflex.ParamsView{Loss: 60, RttMs: 50, BitrateKbps: br, FrameRate: fr,
				PacketsPerFrame: 4, PacketsPerFrameKey: 40, Width: 1280, Height: 720})
		}
	}
	emit("factors", rows)

	// Dense sweep: loss x rtt x bitrate x resolution, with the frame statistics held. Columnar and
	// base64 because the inputs are the cross product of the arrays above, and the same four
	// uint8 answers per cell would otherwise outweigh every other row in the corpus. The order is
	// loss outer, then rtt, then bitrate, then resolution; a consumer walks the same nesting.
	sweep := struct {
		Losses      []uint8  `json:"losses"`
		RTTMs       []int64  `json:"rtt_ms"`
		RateBits    []uint64 `json:"bitrate_kbps_bits"`
		Resolutions [][2]int `json:"resolutions"`
		FrameRate   uint64   `json:"frame_rate_bits"`
		Ppf         uint64   `json:"packets_per_frame_bits"`
		Ppk         uint64   `json:"packets_per_frame_key_bits"`
		RawDelta    []byte   `json:"raw_delta"`
		RawKey      []byte   `json:"raw_key"`
		Delta       []byte   `json:"delta"`
		Key         []byte   `json:"key"`
		TooLow      []byte   `json:"too_low"`
	}{Losses: losses, RTTMs: rtts, Resolutions: resolutions,
		FrameRate: math.Float64bits(30), Ppf: math.Float64bits(5), Ppk: math.Float64bits(20)}
	for _, br := range rates {
		sweep.RateBits = append(sweep.RateBits, math.Float64bits(br))
	}
	for _, loss := range losses {
		for _, rtt := range rtts {
			for _, br := range rates {
				for _, res := range resolutions {
					v := lkflex.ParamsView{Loss: loss, RttMs: rtt, BitrateKbps: br, FrameRate: 30,
						PacketsPerFrame: 5, PacketsPerFrameKey: 20, Width: res[0], Height: res[1]}
					rawD, rawK := lkflex.SelProtectionFactorRaw(v)
					d, k := lkflex.SelAdaptiveProtectionFactors(v)
					sweep.RawDelta = append(sweep.RawDelta, rawD)
					sweep.RawKey = append(sweep.RawKey, rawK)
					sweep.Delta = append(sweep.Delta, d)
					sweep.Key = append(sweep.Key, k)
					if lkflex.SelBitRateTooLowForFec(v) {
						sweep.TooLow = append(sweep.TooLow, 1)
					} else {
						sweep.TooLow = append(sweep.TooLow, 0)
					}
				}
			}
		}
	}
	emit("factors-sweep", sweep)

	// BitsPerFrame reads only the bitrate and the frame rate (protection.go:125), so it is swept on
	// those two dimensions alone, including the NaN/Inf/huge edges that saturateInt clamps.
	var bpf []any
	framerates := append(append([]float64{}, frames...), 0, 0.5, 2, 120, 1e9, math.Inf(-1), math.NaN(), math.SmallestNonzeroFloat64)
	bitrates := append(append([]float64{}, rates...), 0.5, 1e9, math.Inf(1), math.Inf(-1), math.NaN())
	for _, fr := range framerates {
		for _, br := range bitrates {
			v := lkflex.ParamsView{BitrateKbps: br, FrameRate: fr, PacketsPerFrame: 5,
				PacketsPerFrameKey: 20, Width: 704, Height: 576}
			bpf = append(bpf, map[string]any{"bits": bitsOf(v), "bits_per_frame": lkflex.SelBitsPerFrame(v)})
		}
	}
	emit("bits-per-frame", bpf)

	// The rate table itself: its digest plus every entry the sweep can reach.
	table := lkflex.SelFecRateTable()
	emit("table", map[string]any{
		"len":     len(table),
		"sha256":  sha256Hex(table),
		"rows":    table,
		"columns": []int{0, 1, 2, 4, 8, 16, 32, 64, 96, 128},
	})

	var coverage []any
	for _, numMedia := range []int{1, 2, 3, 4, 5, 6, 8, 12, 15, 16, 20, 32, 45, 46, 47, 48, 60, 110} {
		for _, numFec := range []uint32{1, 2, 3, 5, 8, 13, 20, 48} {
			if numFec > uint32(numMedia) {
				continue
			}
			coverage = append(coverage, map[string]any{
				"num_media": numMedia, "num_fec": numFec,
				"rows": lkflex.SelCoverage(numMedia, numFec),
			})
		}
	}
	emit("coverage", coverage)
	emit("constants", map[string]any{
		"ints":    lkflex.SelConstants(),
		"floats":  lkflex.SelFloatConstants(),
		"modes":   map[string]int{"disabled": int(lkflex.ProtectionDisabled), "adaptive": int(lkflex.ProtectionAdaptive), "fixed": int(lkflex.ProtectionFixed), "minimum": int(lkflex.ProtectionMinimum)},
		"strings": map[string]int{"disabled": len(lkflex.ProtectionDisabled.String())},
	})
}

func sha256Sum(b []byte) [sha256.Size]byte { return sha256.Sum256(b) }

func sha256Hex(b []byte) string {
	sum := sha256.Sum256(b)
	return tohex(sum[:])
}

// rebuild reads one media plan per line, in the same JSON shape an "encode" row carries on its media
// steps, and writes the exact wire bytes Go's builder produces for it. It exists so a consumer that
// rebuilds media from a plan - the Rust test - can diff its own marshalling against Go's instead of
// against a re-reading of the header format.
func rebuild(w *bufio.Writer, path string) {
	var f *os.File
	if path == "-" {
		f = os.Stdin
	} else {
		var err error
		if f, err = os.Open(path); err != nil {
			panic(err)
		}
		defer f.Close()
	}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<22), 1<<22)
	enc := json.NewEncoder(w)
	n := 0
	for sc.Scan() {
		var m mediaSpec
		if err := json.Unmarshal(sc.Bytes(), &m); err != nil {
			panic(err)
		}
		if err := enc.Encode(map[string]any{"seq": m.Seq, "wire": tohex(wireOf(m.build()))}); err != nil {
			panic(err)
		}
		n++
	}
	if err := sc.Err(); err != nil {
		panic(err)
	}
	fmt.Fprintf(os.Stderr, "rebuilt %d plans\n", n)
}
