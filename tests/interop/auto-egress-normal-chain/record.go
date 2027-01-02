package main

// The recording half of the probe worker: a real subscriber session that joins the room the
// server just asked us to record, reads the RTP the server forwards, and muxes it into an actual
// Ogg/Opus file on disk. `worker.go` reports the facts of that file through IOInfo, so the
// lifecycle the harness grades carries an artifact rather than a made-up filename.
//
// This is not upstream Egress. Upstream needs GStreamer and (for layouts) Chrome, and its own
// Linux VM runner under tests/interop/egress-linux cannot start on this host because QEMU is not
// installed. What is genuine here is the media path: an EGRESS-kind participant joins over the
// ordinary /rtc signaling, receives the server's forwarded stream, and the bytes written to disk
// are those frames. What is *not* verified anywhere in this slot is the audio *content*: the host
// has no Opus decoder, so no decoded-sample, RMS or tone assertion is made, and no claim is made
// that a media player accepts the file. The checks are container-level ones.

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"os"
	"path"
	"strings"
	"sync"
	"time"

	sdk "github.com/livekit/server-sdk-go/v2"
	"github.com/pion/webrtc/v4"
)

// joinBound is how long a recording session waits for its subscribe connection. A join that never
// completes is a media-path failure the harness must see, not a leg that hangs until the
// COMPLETE wait times out.
const joinBound = 20 * time.Second

// opusConfigSamples is RFC 6716 §3.1 Table 2's per-frame duration for each TOC config, in samples at
// 48 kHz. The three mode families have different ladders, which is the part that is easy to get wrong:
// the twelve SILK-only configs (0-11, narrowband then medium-band then wideband) run 10/20/40/60 ms,
// the four hybrid configs (12-15, super-wideband then fullband) run 10/20 ms, and the sixteen
// CELT-only configs (16-31, narrowband then wideband then super-wideband then fullband — there is no
// CELT-only medium-band row) run 2.5/5/10/20 ms. Every one of the 32 config values is assigned, so a
// config is never on its own a reason to drop a packet. `record_test.go` grades this table against the
// RFC; the first version of it was the CELT ladder repeated, which timed a SILK frame 4-6x short.
var opusConfigSamples = [32]int{
	480, 960, 1920, 2880, // SILK narrowband, 10/20/40/60 ms
	480, 960, 1920, 2880, // SILK medium-band
	480, 960, 1920, 2880, // SILK wideband
	480, 960, 480, 960, // hybrid, 10 and 20 ms
	120, 240, 480, 960, // CELT narrowband, 2.5/5/10/20 ms
	120, 240, 480, 960, // CELT wideband
	120, 240, 480, 960, // CELT super-wideband
	120, 240, 480, 960, // CELT fullband
}

// opusFrame reports the samples one Opus packet decodes to and whether it carries two channels. The
// TOC byte is five config bits, one stereo bit and two code bits; the code picks the framing.
//
// Code 2 (the constant-bitrate form) states its frame lengths as *octets* rather than durations, and
// this recorder does not decode them: the packet is timed from the RTP timestamp instead, which the
// server advances by exactly the samples the previous packet carried. `measured` says which route a
// duration came from, so a stream that leans on the clock instead of the TOC is visible in the witness
// rather than silently accepted.
func opusFrame(p []byte, tsDelta int) (samples int, stereo, measured bool, err error) {
	if len(p) < 1 {
		return 0, false, false, fmt.Errorf("empty packet")
	}
	toc := p[0]
	frame := opusConfigSamples[toc>>3]
	stereo = toc&0x04 != 0
	switch toc & 3 {
	case 0:
		return frame, stereo, false, nil
	case 1:
		return 2 * frame, stereo, false, nil
	case 2:
		if len(p) < 2 {
			return 0, stereo, false, fmt.Errorf("code 2 packet too short")
		}
		if tsDelta > 0 && tsDelta <= 5760 {
			return tsDelta, stereo, true, nil
		}
		return frame, stereo, true, nil
	default:
		if len(p) < 2 {
			return 0, stereo, false, fmt.Errorf("code 3 packet too short")
		}
		count := int(p[1] & 0x3f)
		if count == 0 {
			return 0, stereo, false, fmt.Errorf("code 3 declares zero frames")
		}
		return count * frame, stereo, false, nil
	}
}

var oggCRCTable = func() [256]uint32 {
	var t [256]uint32
	for i := 0; i < 256; i++ {
		r := uint32(i) << 24
		for j := 0; j < 8; j++ {
			if r&0x80000000 != 0 {
				r = (r << 1) ^ 0x04c11db7
			} else {
				r <<= 1
			}
		}
		t[i] = r
	}
	return t
}()

func oggChecksum(b []byte) uint32 {
	crc := uint32(0)
	for _, x := range b {
		crc = (crc << 8) ^ oggCRCTable[byte(crc>>24)^x]
	}
	return crc
}

// ogusPreSkip is the encoder lookahead this stream declares. It is a chosen constant rather than a
// value read from the encoder, because the frames arrive already encoded; the Ogg validator only
// checks that OpusHead carries it.
const ogusPreSkip = 312

// Keep each RTP payload on a single Ogg page, using as many lacing
// values as needed. finish can run concurrently with the reader.
type oggStream struct {
	mu       sync.Mutex
	f        *os.File
	lacing   []byte
	body     []byte
	serial   uint32
	seq      uint32
	granules int64
	pages    int
	packets  int
	bos      bool
}

func newOggStream(filePath string, serial uint32) (*oggStream, error) {
	f, err := os.Create(filePath)
	if err != nil {
		return nil, err
	}
	return &oggStream{f: f, serial: serial, granules: ogusPreSkip, bos: true}, nil
}

func (o *oggStream) writePacket(p []byte, samples int) error {
	o.mu.Lock()
	defer o.mu.Unlock()
	segments := len(p)/255 + 1
	if segments > 255 {
		return fmt.Errorf("Opus packet of %d bytes exceeds one Ogg page", len(p))
	}
	// Flush before the next packet so the final audio page always carries EOS.
	if len(o.lacing) >= 200 || len(o.lacing)+segments > 255 {
		if err := o.flush(false); err != nil {
			return err
		}
	}
	o.packets++
	o.granules += int64(samples)
	for n := len(p); n >= 255; n -= 255 {
		o.lacing = append(o.lacing, 255)
	}
	o.lacing = append(o.lacing, byte(len(p)%255))
	o.body = append(o.body, p...)
	// RFC 7845: OpusHead is alone on the BOS page and OpusTags must
	// finish its own page before the first audio packet.
	if o.packets <= 2 {
		return o.flush(false)
	}
	return nil
}

// flush writes the buffered packets as one page. `granules` counts decoded samples plus the
// pre-skip, so the last page's granulepos minus pre-skip is the sample total the stream carries.
func (o *oggStream) flush(eos bool) error {
	if len(o.lacing) > 255 {
		return fmt.Errorf("more than 255 segments in one page")
	}
	head := make([]byte, 27)
	copy(head[:4], "OggS")
	flags := byte(0)
	if o.bos {
		flags |= 0x02
	}
	if eos {
		flags |= 0x04
	}
	head[5] = flags
	if o.packets > 2 {
		binary.LittleEndian.PutUint64(head[6:14], uint64(o.granules))
	}
	binary.LittleEndian.PutUint32(head[14:18], o.serial)
	binary.LittleEndian.PutUint32(head[18:22], o.seq)
	head[26] = byte(len(o.lacing))
	page := append(append(head, o.lacing...), o.body...)
	binary.LittleEndian.PutUint32(page[22:26], oggChecksum(page))
	if _, err := o.f.Write(page); err != nil {
		return err
	}
	o.pages++
	o.seq++
	o.bos = false
	o.lacing = o.lacing[:0]
	o.body = o.body[:0]
	return nil
}

func (o *oggStream) finish() (int, int, error) {
	o.mu.Lock()
	defer o.mu.Unlock()
	err := o.flush(true)
	if cerr := o.f.Close(); err == nil {
		err = cerr
	}
	return o.pages, o.packets, err
}

// trackFacts is what one subscribed track produced.
type trackFacts struct {
	SID          string `json:"sid"`
	Mime         string `json:"mime"`
	PayloadType  uint8  `json:"payload_type"`
	SSRC         uint32 `json:"ssrc"`
	Kind         string `json:"kind"`
	Packets      int    `json:"packets"`
	PayloadBytes int    `json:"payload_bytes"`
	OpusSamples  int    `json:"opus_samples"`
	SeqFirst     uint16 `json:"seq_first"`
	SeqLast      uint16 `json:"seq_last"`
	SeqGaps      int    `json:"seq_gaps"`
	TSFirst      uint32 `json:"timestamp_first"`
	TSLast       uint32 `json:"timestamp_last"`
	BadTOC       int    `json:"bad_toc_packets"`
	// What the unparseable packets actually looked like. A difference in `bad_toc` between two
	// engines means nothing until the reason and the first bytes are named: a redundant-encoding
	// block, a blank frame the server injected, and a truncated packet all fail the TOC test in
	// different ways, and only one of them is a recording the harness should be angry about.
	BadReasons map[string]int `json:"bad_reasons"`
	BadSamples []string       `json:"bad_samples"`
	Markers    int            `json:"markers"`
	// The framing the track actually used and the channel count the header declares. A recorder that
	// only ever saw mono frames has no business writing `channels = 2`, and one that saw stereo frames
	// must not write `channels = 1`, so both the histogram and the declared count are filed beside them.
	Channels      int            `json:"channels"`
	StereoSeen    int            `json:"stereo_packets"`
	MonoSeen      int            `json:"mono_packets"`
	FromClock     int            `json:"code2_packets"`
	Framing       map[string]int `json:"framing"`
	OggPages      int            `json:"ogg_pages"`
	OggPackets    int            `json:"ogg_packets"`
	Path          string         `json:"path"`
	Filename      string         `json:"filename"`
	Size          int64          `json:"size"`
	SHA256        string         `json:"sha256"`
	CloseError    string         `json:"close_error"`
	SubscribedAt  int64          `json:"subscribed_at_unix_ns"`
	FirstPacketAt int64          `json:"first_packet_at_unix_ns"`
	LastPacketAt  int64          `json:"last_packet_at_unix_ns"`
}

// recording is one live subscribe session inside the worker.
type recording struct {
	worker   *worker
	egressID string
	mu       sync.Mutex
	facts    map[string]*trackFacts
	ogg      map[string]*oggStream
	names    map[string]bool
	room     *sdk.Room
	joinedAt int64
	stopped  bool
	errs     []string
	done     chan struct{}
	out      []trackFacts
}

// A failed join has no recording to finalize. Publish that terminal state
// before update calls stop, just as a completed recording would.
func (rec *recording) abortJoin() {
	rec.mu.Lock()
	defer rec.mu.Unlock()
	if !rec.stopped {
		rec.stopped = true
		close(rec.done)
	}
}

// record joins `roomName` as an EGRESS-kind participant over the ordinary /rtc signaling and
// records every track the server forwards into files under `WORKER_OUTPUT_DIR`. The join is
// synchronous so `stop` can never race a connection that has not landed yet, and the session is
// closed by `update`, which is what ties the recording window to the harness's ACTIVE hold.
func (w *worker) record(roomName, egressID, template string) *recording {
	rec := &recording{worker: w, egressID: egressID, facts: map[string]*trackFacts{},
		ogg: map[string]*oggStream{}, names: map[string]bool{}, done: make(chan struct{})}
	if err := os.MkdirAll(w.recDir, 0o755); err != nil {
		w.event(map[string]any{"phase": "record_dir_failed", "egress_id": egressID,
			"room": roomName, "error": err.Error()})
		rec.abortJoin()
		return rec
	}
	cb := &sdk.RoomCallback{}
	cb.OnTrackSubscribed = func(t *webrtc.TrackRemote, pub *sdk.RemoteTrackPublication, _ *sdk.RemoteParticipant) {
		f := &trackFacts{SID: pub.SID(), Mime: strings.ToLower(t.Codec().MimeType),
			PayloadType: uint8(t.Codec().PayloadType), SSRC: uint32(t.SSRC()),
			Kind: strings.ToLower(t.Kind().String()), SubscribedAt: time.Now().UnixNano(),
			BadReasons: map[string]int{}, Framing: map[string]int{}}
		// The answer the server gave names the channel count this subscription decodes to. Anything
		// other than two is recorded as one, because that is all an Opus stream can declare.
		if t.Codec().Channels == 2 {
			f.Channels = 2
		} else {
			f.Channels = 1
		}
		rec.mu.Lock()
		if rec.stopped {
			rec.mu.Unlock()
			return
		}
		var err error
		f.Path, f.Filename, err = rec.fileName(template, f.SID)
		if err == nil {
			rec.facts[f.SID] = f
		}
		rec.mu.Unlock()
		if err != nil {
			w.event(map[string]any{"phase": "record_name_failed", "egress_id": egressID,
				"room": roomName, "sid": f.SID, "template": template, "error": err.Error()})
			return
		}
		w.event(map[string]any{"phase": "record_subscribed", "egress_id": egressID, "room": roomName,
			"sid": f.SID, "mime": f.Mime, "payload_type": f.PayloadType, "ssrc": f.SSRC,
			"kind": f.Kind, "filename": f.Filename})
		go rec.consume(f, t)
	}
	type joinResult struct {
		room *sdk.Room
		err  error
	}
	ch := make(chan joinResult)
	go func() {
		room, err := sdk.ConnectToRoom(w.recURL, sdk.ConnectInfo{
			APIKey: w.recKey, APISecret: w.recSecret, RoomName: roomName,
			ParticipantIdentity: "EA_" + egressID, ParticipantKind: sdk.ParticipantEgress,
		}, cb, sdk.WithSinglePeerConnection())
		select {
		case ch <- joinResult{room, err}:
		case <-rec.done:
			if room != nil {
				room.Disconnect()
			}
		}
	}()
	select {
	case res := <-ch:
		if res.err != nil {
			rec.mu.Lock()
			rec.errs = append(rec.errs, "join: "+res.err.Error())
			rec.mu.Unlock()
			w.event(map[string]any{"phase": "record_join_failed", "egress_id": egressID,
				"room": roomName, "error": res.err.Error()})
			rec.abortJoin()
			return rec
		}
		rec.room = res.room
		rec.joinedAt = time.Now().UnixNano()
		w.event(map[string]any{"phase": "record_joined", "egress_id": egressID, "room": roomName,
			"room_sid": res.room.SID(), "self_sid": selfSID(res.room),
			"server_version": res.room.ServerInfo().GetVersion(),
			"participants":   len(res.room.GetRemoteParticipants())})
	case <-time.After(joinBound):
		rec.mu.Lock()
		rec.errs = append(rec.errs, "join: timeout")
		rec.mu.Unlock()
		w.event(map[string]any{"phase": "record_join_timeout", "egress_id": egressID,
			"room": roomName, "bound_seconds": int(joinBound / time.Second)})
		rec.abortJoin()
		return rec
	}
	return rec
}

// fileName resolves the request's filepath template onto a name this session can write, the way a
// recorder expands a template before it opens the file: the directory the template names is created,
// and two tracks that resolve to the same name put the second one under the track sid. Called with
// `rec.mu` held, which is what makes the `names` claim atomic.
func (rec *recording) fileName(template, sid string) (string, string, error) {
	base := strings.TrimSpace(template)
	if base == "" {
		base = "record.ogg"
	}
	if !strings.HasSuffix(base, ".ogg") {
		base += ".ogg"
	}
	// The template arrives from the room configuration, so it is a path relative to the output
	// directory or nothing: an absolute one, or one that walks out of it through `..`, is refused
	// rather than honoured.
	if strings.HasPrefix(base, "/") || path.Clean(base) != base {
		return "", "", fmt.Errorf("template %q is not a path inside the output directory", template)
	}
	relation := base
	if rec.names[relation] {
		relation = strings.TrimSuffix(base, ".ogg") + "-" + sid + ".ogg"
	}
	full := path.Join(rec.worker.recDir, relation)
	if err := os.MkdirAll(path.Dir(full), 0o755); err != nil {
		return "", "", err
	}
	rec.names[relation] = true
	return full, relation, nil
}

// consume reads RTP from one track and writes the Opus frames into its Ogg file.
func (rec *recording) consume(f *trackFacts, t *webrtc.TrackRemote) {
	ogg, err := newOggStream(f.Path, f.SSRC)
	if err != nil {
		rec.mu.Lock()
		rec.errs = append(rec.errs, "create: "+err.Error())
		rec.mu.Unlock()
		return
	}
	rec.mu.Lock()
	rec.ogg[f.SID] = ogg
	rec.mu.Unlock()
	head := make([]byte, 19)
	copy(head, "OpusHead")
	head[8], head[9] = 1, byte(f.Channels)
	binary.LittleEndian.PutUint16(head[10:12], ogusPreSkip)
	binary.LittleEndian.PutUint32(head[12:16], 48000)
	tags := append([]byte("OpusTags"), make([]byte, 8)...) // empty vendor and comment list
	if err := ogg.writePacket(head, 0); err != nil {
		return
	}
	if err := ogg.writePacket(tags, 0); err != nil {
		return
	}
	for {
		p, _, err := t.ReadRTP()
		if err != nil {
			return
		}
		payload := p.Payload
		if len(payload) == 0 {
			continue
		}
		// The timestamp advance since the previous packet is the previous packet's length in samples,
		// which is what a code 2 frame is measured from.
		samples, stereo, fromClock, err := opusFrame(payload, int(p.Timestamp-f.TSLast))
		now := time.Now().UnixNano()
		rec.mu.Lock()
		if p.Marker {
			f.Markers++
		}
		if err != nil {
			f.BadTOC++
			f.BadReasons[err.Error()]++
			if len(f.BadSamples) < 6 {
				f.BadSamples = append(f.BadSamples, fmt.Sprintf("seq=%d pt=%d len=%d head=%x",
					p.SequenceNumber, p.PayloadType, len(payload), payload[:min(4, len(payload))]))
			}
		} else {
			if f.Packets == 0 {
				f.SeqFirst, f.TSFirst, f.FirstPacketAt = p.SequenceNumber, p.Timestamp, now
			} else if p.SequenceNumber != f.SeqLast+1 {
				f.SeqGaps++
			}
			f.SeqLast, f.TSLast, f.LastPacketAt = p.SequenceNumber, p.Timestamp, now
			f.Packets++
			f.PayloadBytes += len(payload)
			f.OpusSamples += samples
			if stereo {
				f.StereoSeen++
			} else {
				f.MonoSeen++
			}
			if fromClock {
				f.FromClock++
			}
			f.Framing[fmt.Sprintf("%02x", payload[0])]++
		}
		rec.mu.Unlock()
		if err != nil {
			continue
		}
		if err := ogg.writePacket(payload, samples); err != nil {
			rec.mu.Lock()
			rec.errs = append(rec.errs, "write: "+err.Error())
			rec.mu.Unlock()
			return
		}
	}
}

// waited blocks until the session has run for `seconds` or the cap above already stopped it.
func (rec *recording) waited(started time.Time, seconds int) {
	rest := time.Duration(seconds)*time.Second - time.Since(started)
	if rest > 0 {
		select {
		case <-time.After(rest):
		case <-rec.done:
		}
	}
}

// stop leaves the room, closes every Ogg file and files the artifact facts. It runs at most once;
// later callers get the same facts.
func (rec *recording) stop() []trackFacts {
	rec.mu.Lock()
	if rec.stopped {
		rec.mu.Unlock()
		<-rec.done
		return rec.out
	}
	rec.stopped = true
	room := rec.room
	rec.mu.Unlock()
	if room != nil {
		room.Disconnect()
	}
	out := make([]trackFacts, 0, len(rec.facts))
	for sid, ogg := range rec.ogg {
		pages, oggPackets, err := ogg.finish()
		rec.mu.Lock()
		f := rec.facts[sid]
		f.OggPages, f.OggPackets = pages, oggPackets
		if err != nil {
			f.CloseError = err.Error()
		}
		if raw, serr := os.ReadFile(f.Path); serr == nil {
			sum := sha256.Sum256(raw)
			f.SHA256 = hex.EncodeToString(sum[:])
			f.Size = int64(len(raw))
		}
		out = append(out, *f)
		rec.mu.Unlock()
	}
	rec.mu.Lock()
	rec.out = out
	errs := append([]string{}, rec.errs...)
	rec.mu.Unlock()
	close(rec.done)
	for _, f := range out {
		rec.worker.event(map[string]any{"phase": "record_artifact", "egress_id": rec.egressID,
			"sid": f.SID, "path": f.Path, "filename": f.Filename, "size": f.Size, "sha256": f.SHA256,
			"ogg_pages": f.OggPages, "ogg_packets": f.OggPackets, "packets": f.Packets,
			"payload_bytes": f.PayloadBytes, "opus_samples": f.OpusSamples, "seq_gaps": f.SeqGaps,
			"bad_toc": f.BadTOC, "bad_reasons": f.BadReasons, "bad_samples": f.BadSamples,
			"markers": f.Markers, "seq_first": f.SeqFirst, "seq_last": f.SeqLast,
			"channels": f.Channels, "stereo_packets": f.StereoSeen, "mono_packets": f.MonoSeen,
			"code2_packets": f.FromClock, "framing": f.Framing,
			"subscribed_at": f.SubscribedAt, "first_packet_at": f.FirstPacketAt,
			"last_packet_at": f.LastPacketAt, "ssrc": f.SSRC,
			"mime": f.Mime, "kind": f.Kind, "close_error": f.CloseError})
	}
	rec.worker.event(map[string]any{"phase": "record_stopped", "egress_id": rec.egressID,
		"tracks": len(out), "errors": strings.Join(errs, "; ")})
	return out
}

func selfSID(room *sdk.Room) string {
	if p := room.LocalParticipant; p != nil {
		return p.SID()
	}
	return ""
}
