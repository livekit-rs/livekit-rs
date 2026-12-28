// Command rr-repair-loss seals the Go v1.14.1 expectation for one question: when a lost
// publisher packet is filled by a repair (an RTX retransmission or a FlexFEC recovery), does the
// RTCP Receiver Report the SFU sends back to the publisher still count it as lost?
//
// Every number in vectors.jsonl is produced by the pinned reference code, not hand-computed:
//   - pkg/sfu/buffer/buffer_base.go:919-925  the gate `isRTX && flowState.IsLossFilled &&
//     b.fecPayloadType != 0` -> rtpStats.UpdateRepaired(), where fecPayloadType is only set when
//     upstream FlexFEC is enabled and the negotiated parameters carry flexfec-03 (:359-365),
//   - pkg/sfu/rtpstats/rtpstats_receiver.go:441-456 IsLossFilled / packetsLost-- on a fill,
//   - pkg/sfu/rtpstats/rtpstats_receiver.go:722-733 UpdateRepaired,
//   - pkg/sfu/rtpstats/rtpstats_receiver.go:763/770 the RR numerator and 24-bit cumulative field.
//
// The arrival script is authored here (sequence numbers, timestamps, arrival spacing, which
// packets are withheld and which come back as repairs); the packets are fed through
// BufferBase.HandleIncomingPacket with isRTX set exactly the way Buffer.writeRTX (buffer.go
// 349-393) and the FlexFEC decoder injection (buffer_base.go:1220) set it. Reception reports are
// read with BufferBase.GetRtcpReceptionReportLocked, the same call buffer.go:604 uses to build
// the RR it puts on the wire.
package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strings"

	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	"github.com/pion/rtp"
	"github.com/pion/sdp/v3"
	"github.com/pion/webrtc/v4"
)

const (
	mediaSSRC = uint32(1001)
	mediaPT   = uint8(96)
	rtxPT     = uint8(97)
	flexfecPT = uint8(119)
	clockRate = uint32(90000)

	baseArrive = int64(1_000_000_000) // deterministic arrival clock, ns
	stepNS     = int64(33_000_000)    // ~33 ms between arrivals
)

type row struct {
	Label     string `json:"label"`
	IsRTX     bool   `json:"is_rtx"`
	HasRR     bool   `json:"has_rr"`
	Fraction  int    `json:"fraction_lost"`
	TotalLost int    `json:"total_lost"`
	LastSeq   int    `json:"last_sequence_number"`
	Jitter    int    `json:"jitter"`
	StatsLost int64  `json:"stats_packets_lost"`
	StatsRecv int64  `json:"stats_packets_received"`
	Err       string `json:"err,omitempty"`
}

type scenario struct {
	Scenario string `json:"scenario"`
	FlexFEC  bool   `json:"flexfec_negotiated"`
	Plan     string `json:"plan"`
	Rows     []row  `json:"rows"`
}

func parameters(fec bool) webrtc.RTPParameters {
	codecs := []webrtc.RTPCodecParameters{
		{
			RTPCodecCapability: webrtc.RTPCodecCapability{
				MimeType:  webrtc.MimeTypeVP8,
				ClockRate: clockRate,
			},
			PayloadType: webrtc.PayloadType(mediaPT),
		},
		{
			RTPCodecCapability: webrtc.RTPCodecCapability{
				MimeType:    "video/rtx",
				ClockRate:   clockRate,
				SDPFmtpLine: fmt.Sprintf("apt=%d", mediaPT),
			},
			PayloadType: webrtc.PayloadType(rtxPT),
		},
	}
	if fec {
		codecs = append(codecs, webrtc.RTPCodecParameters{
			RTPCodecCapability: webrtc.RTPCodecCapability{
				MimeType:  webrtc.MimeTypeFlexFEC03,
				ClockRate: clockRate,
			},
			PayloadType: webrtc.PayloadType(flexfecPT),
		})
	}
	return webrtc.RTPParameters{
		HeaderExtensions: []webrtc.RTPHeaderExtensionParameter{
			{URI: sdp.ABSSendTimeURI, ID: 3},
			{URI: sdp.TransportCCURI, ID: 5},
		},
		Codecs: codecs,
	}
}

func newBuffer(fec bool) *buffer.BufferBase {
	b := buffer.NewBufferBase(buffer.BufferBaseParams{
		SSRC:               mediaSSRC,
		MaxVideoPkts:       1200,
		MaxAudioPkts:       1200,
		LoggerComponents:   []string{"publisher", "sfu"},
		IsReportingEnabled: true,
		IsDDRestartEnabled: true,
		IsFlexFECEnabled:   fec,
	})
	if err := b.Bind(
		parameters(fec),
		webrtc.RTPCodecCapability{MimeType: webrtc.MimeTypeVP8, ClockRate: clockRate},
		0,
	); err != nil {
		panic(err)
	}
	return b
}

// feed delivers one packet. `rtx` marks it a repair: media SSRC, media payload type and media
// sequence number, arriving late, which is the shape buffer_base sees after Buffer.writeRTX
// un-RTXes the wire packet (buffer.go:349-393) or after the FlexFEC decoder rebuilds it
// (buffer_base.go:1220).
func feed(b *buffer.BufferBase, seq uint16, rtx bool, at int64) error {
	pkt := &rtp.Packet{
		Header: rtp.Header{
			Version:        2,
			PayloadType:    mediaPT,
			SequenceNumber: seq,
			Timestamp:      uint32(seq) * 3000,
			SSRC:           mediaSSRC,
		},
		Payload: []byte{0x10, 0x00, 0x00, byte(seq), byte(seq >> 8), 'a', 'b', 'c'},
	}
	raw, err := pkt.Marshal()
	if err != nil {
		return err
	}
	_, _, err = b.HandleIncomingPacket(raw, pkt, at, false, rtx, nil, 0)
	return err
}

func sample(b *buffer.BufferBase, label string, rtx bool) row {
	b.Lock()
	rr := b.GetRtcpReceptionReportLocked(0)
	b.Unlock()
	o := row{Label: label, IsRTX: rtx}
	if rr != nil {
		o.HasRR = true
		o.Fraction = int(rr.FractionLost)
		o.TotalLost = int(rr.TotalLost)
		o.LastSeq = int(rr.LastSequenceNumber)
		o.Jitter = int(rr.Jitter)
	}
	if st := b.GetStats(); st != nil {
		o.StatsLost = int64(st.PacketsLost)
		o.StatsRecv = int64(st.Packets)
	}
	return o
}

// run executes a plan of "m<seq>" media arrivals and "r<seq>" repairs, sampling the reception
// report after every arrival plus once more after the plan ends.
func run(name string, fec bool, tokens []string) scenario {
	b := newBuffer(fec)
	s := scenario{Scenario: name, FlexFEC: fec, Plan: strings.Join(tokens, ",")}
	at := baseArrive
	for _, tok := range tokens {
		var seq uint16
		if _, err := fmt.Sscanf(tok[1:], "%d", &seq); err != nil {
			panic(err)
		}
		rtx := tok[0] == 'r'
		err := feed(b, seq, rtx, at)
		at += stepNS
		row := sample(b, tok, rtx)
		if err != nil {
			row.Err = err.Error()
		}
		s.Rows = append(s.Rows, row)
	}
	s.Rows = append(s.Rows, sample(b, "final", false))
	return s
}

// seqs expands an inclusive media range, dropping the listed sequence numbers (the losses).
func seqs(from, to uint16, skip ...uint16) []string {
	out := []string{}
	for s := from; s <= to; s++ {
		drop := false
		for _, k := range skip {
			if s == k {
				drop = true
			}
		}
		if !drop {
			out = append(out, fmt.Sprintf("m%d", s))
		}
	}
	return out
}

func tail(from uint16) []string { return seqs(from, from+3) }

type plan struct {
	name   string
	tokens func() []string
}

var planTable = []plan{
	{"clean", func() []string { return seqs(10, 19) }},
	{"hole-unrepaired", func() []string { return append(seqs(10, 20, 15), tail(21)...) }},
	{"rtx-fills-hole", func() []string {
		return append(append(seqs(10, 20, 15), "r15"), tail(21)...)
	}},
	{"rtx-fills-hole-deep", func() []string {
		return append(append(seqs(10, 25, 15), "r15"), tail(26)...)
	}},
	{"rtx-not-a-loss", func() []string {
		return append(append(seqs(10, 20, 15), "r16"), tail(21)...)
	}},
	{"two-holes-one-repair", func() []string {
		return append(append(seqs(10, 20, 13, 15), "r13"), tail(21)...)
	}},
	{"two-holes-two-repairs", func() []string {
		return append(append(seqs(10, 20, 15, 16), "r15", "r16"), tail(21)...)
	}},
	{"rtx-before-first-media", func() []string { return append([]string{"r30"}, seqs(31, 35)...) }},
	{"rtx-very-late", func() []string {
		p := append(seqs(100, 200, 101), seqs(201, 260)...)
		return append(append(p, "r101"), tail(261)...)
	}},
	{"plain-out-of-order", func() []string {
		return append(append(seqs(10, 20, 15), "m15"), tail(21)...)
	}},
	{"ooo-then-repair", func() []string {
		p := append(seqs(10, 14, 15), "m17", "m16")
		return append(append(p, "r15"), tail(18)...)
	}},
}

func main() {
	enc := json.NewEncoder(os.Stdout)
	for _, fec := range []bool{false, true} {
		for _, p := range planTable {
			if err := enc.Encode(run(p.name, fec, p.tokens())); err != nil {
				panic(err)
			}
		}
	}
}
