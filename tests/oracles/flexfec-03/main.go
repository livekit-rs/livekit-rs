// Command flexfec03oracle seals cross-language FlexFEC-03 decode vectors.
//
// Inputs are RTP packets this program builds, repair packets produced by the pinned
// github.com/pion/interceptor v0.1.51 FlexEncoder03 (the encoder a real publisher uses), and
// an arrival script. The expected output is what the sealed LiveKit v1.14.1 decoder emits for
// those same inputs: pkg/sfu/flexfec/decoder.go is copied verbatim into ./flexfec and compiled
// against a stub logger, and every recovered packet plus every counter is read back from it.
// Nothing here is hand-computed, so the Rust port is graded against Go text.
package main

import (
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"os"

	"github.com/pion/interceptor/pkg/flexfec"
	"github.com/pion/rtp"

	lkflexfec "livekit-rs-tests/flexfec03oracle/flexfec"
)

const (
	fecSSRC    = uint32(1229968511)
	mediaSSRC  = uint32(3056252050)
	fecPayload = uint8(115)
	mediaType  = uint8(96)
)

type mediaSpec struct {
	Seq       uint16
	Timestamp uint32
	Payload   int
	Marker    bool
	// Pad is the number of padding octets appended to the payload (0 for none).
	Pad int
	// ExtID/ExtLen declare a one-byte-profile extension; ExtTwoByte switches the whole
	// packet to the two-byte profile, which is the layout mismatch SetMutableExtensionIDs
	// exists for.
	ExtID      uint8
	ExtLen     int
	ExtTwoByte bool
}

type fed struct {
	Src string `json:"src"` // "media" | "fec"
	Idx int    `json:"idx"`
}

type recovered struct {
	After int    `json:"after"` // index into `feed` whose call emitted it
	Seq   uint16 `json:"seq"`
	TS    uint32 `json:"timestamp"`
	Wire  string `json:"wire"`
}

type row struct {
	Name          string      `json:"name"`
	FECSSRC       uint32      `json:"fec_ssrc"`
	MediaSSRC     uint32      `json:"media_ssrc"`
	FECPT         uint8       `json:"fec_pt"`
	MediaPT       uint8       `json:"media_pt"`
	MutableExtIDs []uint8     `json:"mutable_ext_ids"`
	MediaSeq      []uint16    `json:"media_seq"`
	MediaWire     []string    `json:"media_wire"`
	FECWire       []string    `json:"fec_wire"`
	Feed          []fed       `json:"feed"`
	Drops         []uint16    `json:"drops"`
	Recovered     []recovered `json:"recovered"`
	Stats         struct {
		Received  uint64 `json:"fec_packets_received"`
		Bytes     uint64 `json:"fec_bytes_received"`
		Discarded uint64 `json:"fec_packets_discarded"`
		Recovered uint64 `json:"packets_recovered"`
	} `json:"stats"`
}

func (m mediaSpec) build() *rtp.Packet {
	p := &rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			Marker:         m.Marker,
			PayloadType:    mediaType,
			SequenceNumber: m.Seq,
			Timestamp:      m.Timestamp,
			SSRC:           mediaSSRC,
		},
		Payload: make([]byte, m.Payload+m.Pad),
	}
	for i := range p.Payload {
		p.Payload[i] = byte((int(m.Seq) + i*7 + 3) & 0xff)
	}
	if m.Pad > 0 {
		p.Header.Padding = true
		p.Header.PaddingSize = byte(m.Pad)
		for i := m.Payload; i < m.Payload+m.Pad; i++ {
			p.Payload[i] = byte(m.Pad)
		}
	}
	if m.ExtID != 0 {
		v := make([]byte, m.ExtLen)
		for i := range v {
			v[i] = byte(0xa0 + int(m.Seq%7) + i)
		}
		profile := uint16(rtp.ExtensionProfileOneByte)
		if m.ExtTwoByte {
			profile = rtp.ExtensionProfileTwoByte
		}
		p.Header.Extension = true
		p.Header.ExtensionProfile = profile
		if err := p.Header.SetExtensionWithProfile(m.ExtID, v, profile); err != nil {
			panic(err)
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

func hexOf(p *rtp.Packet) string { return hex.EncodeToString(wireOf(p)) }

// deepCopy hands the encoder its own packets; pion mutates nothing today, but a vector must
// not depend on that.
// roundTrip clones a packet through its wire form, which is how the streaming path hands
// copies to an interceptor anyway.
func roundTrip(in []*rtp.Packet) []*rtp.Packet {
	out := make([]*rtp.Packet, 0, len(in))
	for _, p := range in {
		c := &rtp.Packet{}
		raw := wireOf(p)
		if err := c.Unmarshal(raw); err != nil {
			panic(err)
		}
		out = append(out, c)
	}
	return out
}

// block builds `count` contiguous media packets and `numFec` pion repair packets.
func block(base uint16, count int, numFec uint32, mk func(i int) mediaSpec) ([]*rtp.Packet, []*rtp.Packet) {
	media := make([]*rtp.Packet, 0, count)
	for i := 0; i < count; i++ {
		spec := mk(i)
		spec.Seq = base + uint16(i)
		if spec.Timestamp == 0 {
			spec.Timestamp = 90000 + uint32(i)*3000
		}
		media = append(media, spec.build())
	}
	vals := make([]rtp.Packet, 0, len(media))
	for _, p := range roundTrip(media) {
		vals = append(vals, *p)
	}
	out := flexfec.NewFlexEncoder03(fecPayload, fecSSRC).EncodeFec(vals, numFec)
	if len(out) == 0 {
		panic(fmt.Sprintf("base %d: pion produced no repair packets", base))
	}
	return media, ptrs(out)
}

func ptrs(in []rtp.Packet) []*rtp.Packet {
	out := make([]*rtp.Packet, 0, len(in))
	for i := range in {
		p := in[i]
		out = append(out, &p)
	}
	return out
}

// clone rebuilds a packet through its wire form so its payload can be edited without
// touching the original.
func clone(p *rtp.Packet) *rtp.Packet {
	c := &rtp.Packet{}
	if err := c.Unmarshal(wireOf(p)); err != nil {
		panic(err)
	}
	return c
}

// subrange hands one contiguous run of media to a fresh pion encoder and stamps the repair's
// own RTP sequence number, which is how two repair groups are made to overlap in coverage
// even though a single encoder only emits interleaved (disjoint) groups. Only the repair
// sequence number is authored; its payload is still pion's XOR.
func subrange(media []*rtp.Packet, from, to int, fecSeq uint16) *rtp.Packet {
	vals := make([]rtp.Packet, 0, to-from)
	for _, p := range roundTrip(media[from:to]) {
		vals = append(vals, *p)
	}
	out := flexfec.NewFlexEncoder03(fecPayload, fecSSRC).EncodeFec(vals, 1)
	if len(out) != 1 {
		panic(fmt.Sprintf("subrange %d:%d produced %d repairs", from, to, len(out)))
	}
	p := out[0]
	p.SequenceNumber = fecSeq
	return &p
}

// arrivals feeds media as they arrive and each repair packet right after the last media
// packet it covers, which is the order a real stream produces.
func arrivals(media []*rtp.Packet, fec []*rtp.Packet, drops []uint16, perGroup int) []fed {
	dropped := func(s uint16) bool {
		for _, d := range drops {
			if d == s {
				return true
			}
		}
		return false
	}
	out := make([]fed, 0, len(media)+len(fec))
	for i, p := range media {
		if !dropped(p.SequenceNumber) {
			out = append(out, fed{Src: "media", Idx: i})
		}
		if perGroup > 0 && (i+1)%perGroup == 0 {
			if j := (i+1)/perGroup - 1; j < len(fec) {
				out = append(out, fed{Src: "fec", Idx: j})
			}
		}
	}
	fedAlready := 0
	if perGroup > 0 {
		fedAlready = len(media) / perGroup
		if fedAlready > len(fec) {
			fedAlready = len(fec)
		}
	}
	for j := fedAlready; j < len(fec); j++ {
		out = append(out, fed{Src: "fec", Idx: j})
	}
	return out
}

type nopLogger struct{}

func (nopLogger) Debugw(string, ...any) {}
func (nopLogger) Infow(string, ...any)  {}

func run(name string, mutable []uint8, media, fec []*rtp.Packet, drops []uint16, feed []fed) row {
	// The lookup mirrors what a real media buffer holds at each arrival: a packet becomes
	// readable only once it is fed, and a dropped packet never becomes readable. Pre-staging
	// every media packet would let a repair close a gap before its own inputs arrived.
	store := map[uint16][]byte{}
	lookup := func(seq uint16, dst []byte) (int, error) {
		raw, ok := store[seq]
		if !ok || len(raw) > len(dst) {
			return 0, fmt.Errorf("media packet %d not found", seq)
		}
		return copy(dst, raw), nil
	}
	dec := lkflexfec.NewDecoder(fecSSRC, mediaSSRC, lookup, nopLogger{})
	dec.SetMutableExtensionIDs(mutable...)

	r := row{
		Name:          name,
		FECSSRC:       fecSSRC,
		MediaSSRC:     mediaSSRC,
		FECPT:         fecPayload,
		MediaPT:       mediaType,
		MutableExtIDs: mutable,
		Drops:         drops,
	}
	for _, p := range media {
		r.MediaSeq = append(r.MediaSeq, p.SequenceNumber)
		r.MediaWire = append(r.MediaWire, hexOf(p))
	}
	for _, p := range fec {
		r.FECWire = append(r.FECWire, hexOf(p))
	}
	// A dropped packet is never fed, so it never becomes readable: buffer_base.go:1086-1101
	// refuses an entry that is absent or was RTX-repaired.
	for i, f := range feed {
		var pkt *rtp.Packet
		switch f.Src {
		case "media":
			pkt = media[f.Idx]
			store[pkt.SequenceNumber] = wireOf(pkt)
		case "fec":
			pkt = fec[f.Idx]
		default:
			panic("bad feed source " + f.Src)
		}
		for _, got := range dec.DecodeFEC(pkt) {
			r.Recovered = append(r.Recovered, recovered{
				After: i,
				Seq:   got.SequenceNumber,
				TS:    got.Timestamp,
				Wire:  hexOf(got),
			})
		}
	}
	s := dec.Stats()
	r.Stats.Received = s.FECPacketsReceived
	r.Stats.Bytes = s.FECBytesReceived
	r.Stats.Discarded = s.FECPacketsDiscarded
	r.Stats.Recovered = s.PacketsRecovered
	r.Feed = feed
	return r
}

func plain(i int) mediaSpec {
	return mediaSpec{Payload: 40 + i*11, Marker: i == 0}
}

func main() {
	out := flag.String("out", "", "JSONL vector file to create (refused if it already exists)")
	flag.Parse()
	if *out == "" {
		panic("--out is required")
	}
	if _, err := os.Stat(*out); err == nil {
		panic("refusing to overwrite an existing vector file: " + *out)
	}
	f, err := os.Create(*out)
	if err != nil {
		panic(err)
	}
	defer f.Close()
	enc := json.NewEncoder(f)
	emit := func(r row) {
		if err := enc.Encode(r); err != nil {
			panic(err)
		}
	}

	// One loss inside a four-packet group.
	media, fec := block(450, 4, 1, plain)
	drops := []uint16{451}
	emit(run("baseline-4-1", nil, media, fec, drops, arrivals(media, fec, drops, 0)))

	// Two repairs over ten packets, one loss in each coverage group.
	media, fec = block(1000, 10, 2, plain)
	drops = []uint16{1002, 1007}
	emit(run("two-groups-10-2", nil, media, fec, drops, arrivals(media, fec, drops, 5)))

	// 26 packets in one group forces the 64-bit third mask (decoder.go:548).
	media, fec = block(2000, 26, 1, plain)
	drops = []uint16{2013}
	emit(run("mask2-26-1", nil, media, fec, drops, arrivals(media, fec, drops, 0)))

	// A loss across the sequence-number wrap.
	media, fec = block(65533, 5, 1, plain)
	drops = []uint16{65535}
	emit(run("seq-wrap", nil, media, fec, drops, arrivals(media, fec, drops, 0)))

	// Two losses inside one mask: a single repair cannot solve two unknowns.
	media, fec = block(6000, 6, 1, plain)
	drops = []uint16{6001, 6002}
	emit(run("two-losses-one-mask", nil, media, fec, drops, arrivals(media, fec, drops, 0)))

	// The repair arrives before any protected media, then the media catch up.
	media, fec = block(7000, 4, 1, plain)
	drops = []uint16{7001}
	feed := []fed{{Src: "fec", Idx: 0}}
	for i, p := range media {
		if p.SequenceNumber == 7001 {
			continue
		}
		feed = append(feed, fed{Src: "media", Idx: i})
	}
	emit(run("fec-first", nil, media, fec, drops, feed))

	// A one-byte extension profile on every packet, with ids outside and inside the mutable
	// set (decoder.go:367).
	media, fec = block(3000, 6, 1, func(i int) mediaSpec {
		return mediaSpec{Payload: 300 + i*97, ExtID: 2, ExtLen: 2, Marker: i%2 == 0}
	})
	drops = []uint16{3002}
	emit(run("ext-one-byte", []uint8{2, 4}, media, fec, drops, arrivals(media, fec, drops, 0)))

	// A mutable id whose extension is present on some packets and absent on others, so the
	// recovered header layout differs from the XOR inputs.
	media, fec = block(3400, 6, 1, func(i int) mediaSpec {
		return mediaSpec{Payload: 120 + i*13, ExtID: 3, ExtLen: 4}
	})
	media[2].Header.ClearExtensions()
	media[4].Header.ClearExtensions()
	drops = []uint16{3402}
	emit(run("ext-missing-on-some", []uint8{3}, media, fec, drops, arrivals(media, fec, drops, 0)))

	// Mixed profiles across the group: two-byte on even packets, one-byte on odd.
	media, fec = block(4000, 6, 2, func(i int) mediaSpec {
		return mediaSpec{Payload: 60 + i*40, ExtID: 4, ExtLen: 4, ExtTwoByte: i%2 == 0}
	})
	drops = []uint16{4001, 4004}
	emit(run("ext-mixed-profiles", []uint8{4}, media, fec, drops, arrivals(media, fec, drops, 3)))

	// MTU-sized payloads, a marker bit and an octet of padding on one member.
	media, fec = block(5000, 4, 1, func(i int) mediaSpec {
		return mediaSpec{Payload: 1200 - i*7, Pad: map[bool]int{true: 16, false: 0}[i == 2], Marker: i == 3}
	})
	drops = []uint16{5001}
	emit(run("mtu-and-padding", []uint8{2}, media, fec, drops, arrivals(media, fec, drops, 0)))

	// Two overlapping repair groups: 900 protects 8000..8002, 901 protects 8002..8004, and
	// 8001 plus 8002 are lost. Neither group is solvable on its own until the other's
	// recovery feeds back through recoveredPackets (decoder.go:262-297), so the expected
	// output order is 8002 then 8001 and both arrive on one DecodeFEC call.
	media, _ = block(8000, 5, 1, plain)
	fec = []*rtp.Packet{subrange(media, 0, 3, 900), subrange(media, 2, 5, 901)}
	drops = []uint16{8001, 8002}
	emit(run("chained-overlap", nil, media, fec, drops, arrivals(media, fec, drops, 0)))

	// Every reject path that changes a counter without recovering anything, plus the silent
	// all-present branch: 9000/9002 arrive, the group covering them is dropped without any
	// counter, then a truncated repair, a repair protecting a foreign SSRC and a repair whose
	// masks are all zero each increment fec_packets_discarded, then the last media packet and
	// the good repair recover 9001, and replaying that repair is a duplicate sequence number.
	media, good := block(9000, 4, 2, plain)
	trunc := clone(good[1])
	trunc.Payload = trunc.Payload[:12]
	trunc.SequenceNumber = good[1].SequenceNumber + 10
	foreign := clone(good[1])
	foreign.Payload[12] ^= 0xff
	foreign.SequenceNumber = good[1].SequenceNumber + 20
	zeroMask := clone(good[1])
	zeroMask.Payload[18] = 0x80
	zeroMask.Payload[19] = 0x00
	zeroMask.SequenceNumber = good[1].SequenceNumber + 30
	fec = []*rtp.Packet{good[0], good[1], trunc, foreign, zeroMask}
	drops = []uint16{9001}
	emit(run("reject-paths", nil, media, fec, drops, []fed{
		{Src: "media", Idx: 0}, {Src: "media", Idx: 2},
		{Src: "fec", Idx: 0},
		{Src: "fec", Idx: 2}, {Src: "fec", Idx: 3}, {Src: "fec", Idx: 4},
		{Src: "media", Idx: 3},
		{Src: "fec", Idx: 1}, {Src: "fec", Idx: 1},
	}))
}
