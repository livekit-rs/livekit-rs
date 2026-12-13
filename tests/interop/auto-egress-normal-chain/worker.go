package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/rpc"
	"github.com/livekit/psrpc"
	"github.com/livekit/psrpc/pkg/bus/redisbus"
	"github.com/livekit/psrpc/pkg/metadata"
	"github.com/redis/go-redis/v9"
)

type worker struct {
	rpc.UnimplementedEgressInternalServer
	out    *json.Encoder
	mu     sync.Mutex
	io     rpc.IOInfoClient
	upd    string
	create bool
	hold   string
	fail   map[string]bool
	// `WORKER_FAIL_CODE` names the psrpc status a refusing worker answers with. Empty keeps the
	// unclassified error the sealed batteries graded with; `resource_exhausted` is the retryable
	// "every slot is busy" answer. The `ready` row reports which one this process serves, so a leg
	// registers against the child's own claim rather than against the parent's environment.
	failCode string
	full     bool

	// The real-recording mode. `recordRoom` and `recKind` gate it to one leg's room and egress kind
	// so every other leg keeps the invented-file behaviour it was graded with before this mode
	// existed.
	recordRoom string
	recKind    string
	recURL     string
	recKey     string
	recSecret  string
	recDir     string
	recSeconds int
}

func (w *worker) event(value map[string]any) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if err := w.out.Encode(value); err != nil {
		log.Fatal(err)
	}
}

func (w *worker) StartEgressAffinity(_ context.Context, req *rpc.StartEgressRequest) float32 {
	w.event(map[string]any{"phase": "affinity", "kind": kindOf(req), "egress_id": req.GetEgressId(),
		"room_id": req.GetRoomId()})
	return 1
}

func kindOf(req *rpc.StartEgressRequest) string {
	switch {
	case req.GetRoomComposite() != nil:
		return "room_composite"
	case req.GetParticipant() != nil:
		return "participant"
	case req.GetTrack() != nil:
		return "track"
	case req.GetWeb() != nil:
		return "web"
	default:
		return "other"
	}
}

func (w *worker) StartEgress(ctx context.Context, req *rpc.StartEgressRequest) (*livekit.EgressInfo, error) {
	kind := kindOf(req)
	deadline, ok := ctx.Deadline()
	header := metadata.IncomingHeader(ctx)
	event := map[string]any{
		"phase": "entered", "kind": kind, "egress_id": req.GetEgressId(), "room_id": req.GetRoomId(),
		"has_deadline": ok,
	}
	if header != nil {
		event["sent_at_unix_ns"] = header.SentAt.UnixNano()
		if ok {
			event["wire_budget_ns"] = deadline.Sub(header.SentAt).Nanoseconds()
		}
	}
	var info *livekit.EgressInfo
	switch kind {
	case "room_composite":
		inner := req.GetRoomComposite()
		event["room_name"] = inner.GetRoomName()
		event["layout"] = inner.GetLayout()
		event["audio_only"] = inner.GetAudioOnly()
		event["filepath"] = inner.GetFile().GetFilepath()
		event["preset"] = inner.GetPreset().String()
		info = &livekit.EgressInfo{
			RoomName: inner.GetRoomName(), RoomId: req.GetRoomId(),
			Request: &livekit.EgressInfo_RoomComposite{RoomComposite: inner},
		}
	case "participant":
		inner := req.GetParticipant()
		event["room_name"] = inner.GetRoomName()
		event["identity"] = inner.GetIdentity()
		event["preset"] = inner.GetPreset().String()
		event["advanced"] = inner.GetAdvanced() != nil
		event["file_outputs"] = len(inner.GetFileOutputs())
		event["segment_outputs"] = len(inner.GetSegmentOutputs())
		for i, file := range inner.GetFileOutputs() {
			event[fmt.Sprintf("file_output_%d_filepath", i)] = file.GetFilepath()
		}
		info = &livekit.EgressInfo{
			RoomName: inner.GetRoomName(), RoomId: req.GetRoomId(),
			Request: &livekit.EgressInfo_Participant{Participant: inner},
		}
	case "track":
		inner := req.GetTrack()
		event["room_name"] = inner.GetRoomName()
		event["track_id"] = inner.GetTrackId()
		event["filepath"] = inner.GetFile().GetFilepath()
		event["disable_manifest"] = inner.GetFile().GetDisableManifest()
		info = &livekit.EgressInfo{
			RoomName: inner.GetRoomName(), RoomId: req.GetRoomId(),
			Request: &livekit.EgressInfo_Track{Track: inner},
		}
	default:
		w.event(map[string]any{"phase": "rejected", "kind": kind, "egress_id": req.GetEgressId()})
		return nil, fmt.Errorf("worker does not serve %s", kind)
	}
	w.event(event)
	if w.fail[kind] {
		if w.full {
			// The status a real recorder returns when every slot is busy. Unlike the plain error
			// below it is *retryable* (`rpc/egress_client.go:44-52` on the oracle,
			// `workers/retry.rs:91-93` here), so answering with it is the only way the harness can
			// watch a server walk its own retry ladder instead of accepting one refusal.
			w.event(map[string]any{"phase": "refused", "kind": kind, "egress_id": req.GetEgressId(),
				"code": w.failCode})
			return nil, psrpc.NewErrorf(psrpc.ErrorCode(w.failCode), "worker at capacity: %s", kind)
		}
		return nil, fmt.Errorf("worker refuses %s", kind)
	}
	if header == nil || req.GetEgressId() == "" {
		return nil, fmt.Errorf("missing psrpc claim metadata or egress id")
	}
	info.EgressId = req.GetEgressId()
	info.Status = livekit.EgressStatus_EGRESS_STARTING
	info.StartedAt = time.Now().UnixNano()
	if w.create {
		// Real recorders report CreateEgress first; the source guards a replay so
		// a duplicate must not emit a second EgressStarted.
		for _, replay := range []bool{false, true} {
			ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
			_, err := w.io.CreateEgress(ctx, &livekit.EgressInfo{
				EgressId: info.EgressId, RoomId: info.RoomId, RoomName: info.RoomName,
				Status: livekit.EgressStatus_EGRESS_STARTING, Request: info.Request,
				StartedAt: info.StartedAt,
			})
			cancel()
			w.event(map[string]any{"phase": "io_create", "kind": kind, "egress_id": info.EgressId,
				"replay": replay, "error": fmt.Sprint(err)})
			time.Sleep(150 * time.Millisecond)
		}
	}
	if w.upd != "none" {
		go w.update(info, kind)
	}
	return info, nil
}

func (w *worker) holdActive(kind string, info *livekit.EgressInfo) {
	// Blocks while the harness-owned marker file exists (max 60s) so the egress stays
	// EGRESS_ACTIVE in the store and an `active:true` listing has rows to find.
	if w.hold == "" {
		return
	}
	w.event(map[string]any{"phase": "hold", "kind": kind, "egress_id": info.EgressId})
	for i := 0; i < 240; i++ {
		if _, err := os.Stat(w.hold); err != nil {
			w.event(map[string]any{"phase": "release", "kind": kind, "egress_id": info.EgressId})
			return
		}
		time.Sleep(250 * time.Millisecond)
	}
	w.event(map[string]any{"phase": "release", "kind": kind, "egress_id": info.EgressId,
		"timeout": true})
}

func (w *worker) update(start *livekit.EgressInfo, kind string) {
	var rec *recording
	recorded := w.records(kind, start.RoomName)
	started := time.Now()
	statuses := []*livekit.EgressInfo{
		{EgressId: start.EgressId, RoomId: start.RoomId, RoomName: start.RoomName,
			Status: livekit.EgressStatus_EGRESS_ACTIVE, Request: start.Request, StartedAt: start.StartedAt},
		{EgressId: start.EgressId, RoomId: start.RoomId, RoomName: start.RoomName,
			Status: livekit.EgressStatus_EGRESS_COMPLETE, Request: start.Request,
			StartedAt: start.StartedAt, EndedAt: time.Now().UnixNano()},
	}
	for _, info := range statuses {
		if w.upd == "active" && info.Status == livekit.EgressStatus_EGRESS_COMPLETE {
			continue
		}
		if info.Status == livekit.EgressStatus_EGRESS_COMPLETE {
			w.holdActive(kind, info)
			// The hold is the harness's mid-flight window; the recording is the reason the egress is
			// still ACTIVE, so it is stretched to its minimum length before the file is closed.
			if rec != nil {
				rec.waited(started, w.recSeconds)
				facts := rec.stop()
				info.FileResults = fileResults(facts)
				if len(facts) == 0 {
					w.event(map[string]any{"phase": "record_no_artifact", "kind": kind,
						"egress_id": info.EgressId})
				}
			} else {
				info.FileResults = []*livekit.FileInfo{
					{Filename: kind + "-" + start.EgressId + ".file"}}
			}
			info.EndedAt = time.Now().UnixNano()
		}
		ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		_, err := w.io.UpdateEgress(ctx, info)
		cancel()
		w.event(map[string]any{"phase": "io_update", "kind": kind, "egress_id": info.EgressId,
			"status": info.Status.String(), "error": fmt.Sprint(err)})
		if info.Status == livekit.EgressStatus_EGRESS_ACTIVE && recorded {
			rec = w.record(start.RoomName, start.EgressId, fileTemplate(start))
		}
		time.Sleep(250 * time.Millisecond)
	}
}

// records gates the real-recording mode to the room prefix the harness hands it, so every other leg
// keeps reporting the invented file name it was graded with before this mode existed.
func (w *worker) records(kind, roomName string) bool {
	return w.recordRoom != "" && strings.HasPrefix(roomName, w.recordRoom) &&
		(w.recKind == "" || w.recKind == kind)
}

// fileTemplate is the object path the request asked this kind of egress to write. A recorder names
// its artifact from that template, so the graded leg uses a placeholder-free one and the reported
// filename is comparable across engines.
func fileTemplate(info *livekit.EgressInfo) string {
	switch req := info.GetRequest().(type) {
	case *livekit.EgressInfo_RoomComposite:
		return req.RoomComposite.GetFile().GetFilepath()
	case *livekit.EgressInfo_Participant:
		files := req.Participant.GetFileOutputs()
		if len(files) == 0 {
			return ""
		}
		return files[0].GetFilepath()
	case *livekit.EgressInfo_Track:
		return req.Track.GetFile().GetFilepath()
	default:
		return ""
	}
}

// fileResults reports the artifacts the session actually wrote: the resolved name plus the size and
// sample duration read back from disk, and the wall clock the file spans.
func fileResults(facts []trackFacts) []*livekit.FileInfo {
	out := make([]*livekit.FileInfo, 0, len(facts))
	for _, f := range facts {
		started, ended := f.FirstPacketAt, f.LastPacketAt
		if started == 0 {
			started, ended = f.SubscribedAt, time.Now().UnixNano()
		}
		out = append(out, &livekit.FileInfo{
			Filename: f.Filename, StartedAt: started, EndedAt: ended, Size: f.Size,
			Location: "file://" + f.Path, Duration: int64(f.OpusSamples) * int64(time.Second) / 48000,
		})
	}
	return out
}

// WORKER_REDIS_DB selects the keyspace the worker listens on. A run that shares one broker across
// engine legs separates them by `redis.db`, and PSRPC's bus is plain Redis pub/sub on that same
// connection, so a worker left on db 0 would never see a request from a leg running on db 1..3.
func redisDB() int {
	raw := os.Getenv("WORKER_REDIS_DB")
	if raw == "" {
		return 0
	}
	db, err := strconv.Atoi(raw)
	if err != nil || db < 0 {
		log.Fatalf("bad WORKER_REDIS_DB %q", raw)
	}
	return db
}

func main() {
	if len(os.Args) != 2 {
		log.Fatal("supply owned Redis address")
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	client := redis.NewClient(&redis.Options{Addr: os.Args[1], DB: redisDB()})
	defer client.Close()
	if err := client.Ping(ctx).Err(); err != nil {
		log.Fatal(err)
	}
	bus := redisbus.New(client)
	io, err := rpc.NewIOInfoClient(bus)
	if err != nil {
		log.Fatal(err)
	}
	defer io.Close()
	w := &worker{out: json.NewEncoder(os.Stdout), io: io, upd: os.Getenv("WORKER_UPDATE"),
		create: os.Getenv("WORKER_CREATE") == "1", hold: os.Getenv("WORKER_HOLD_FILE"),
		recordRoom: os.Getenv("WORKER_RECORD_ROOM"), recURL: os.Getenv("WORKER_URL"),
		recKey: envOr("WORKER_KEY", "devkey"), recSecret: os.Getenv("WORKER_SECRET"),
		recDir: os.Getenv("WORKER_OUTPUT_DIR"), recSeconds: envInt("WORKER_RECORD_SECONDS", 6),
		recKind: envOr("WORKER_RECORD_KIND", "participant")}
	if w.recSeconds < 0 {
		log.Fatal("bad WORKER_RECORD_SECONDS")
	}
	if w.recordRoom != "" && (w.recURL == "" || w.recDir == "") {
		log.Fatal("WORKER_RECORD_ROOM needs WORKER_URL and WORKER_OUTPUT_DIR")
	}
	if w.upd == "" {
		w.upd = "complete"
	}
	w.fail = map[string]bool{}
	for _, kind := range strings.Split(os.Getenv("WORKER_FAIL"), ",") {
		if kind != "" {
			w.fail[kind] = true
		}
	}
	w.failCode = os.Getenv("WORKER_FAIL_CODE")
	w.full = psrpc.ErrorCode(w.failCode) == psrpc.ResourceExhausted
	if w.failCode != "" && !w.full {
		// Only the two answers this harness can interpret. A worker that invented a status would
		// quietly change what every refusing leg measures, and the legs are graded on the count of
		// retries that status provokes.
		log.Fatal("WORKER_FAIL_CODE must be empty or resource_exhausted")
	}
	if w.full && len(w.fail) == 0 {
		log.Fatal("WORKER_FAIL_CODE=resource_exhausted needs WORKER_FAIL to name the kinds to refuse")
	}
	server, err := rpc.NewEgressInternalServer(w, bus)
	if err != nil {
		log.Fatal(err)
	}
	defer server.Shutdown()
	if err := server.RegisterStartEgressTopic(""); err != nil {
		log.Fatal(err)
	}
	w.event(map[string]any{"phase": "ready", "update": w.upd, "fail": os.Getenv("WORKER_FAIL"),
		"fail_code": w.failCode, "create": w.create, "redis_db": redisDB(),
		"record_room":    w.recordRoom,
		"record_seconds": w.recSeconds, "record_url": w.recURL != "",
		"record_dir": w.recDir, "record_kind": w.recKind})
	<-ctx.Done()
}

func envOr(key, fallback string) string {
	if raw := os.Getenv(key); raw != "" {
		return raw
	}
	return fallback
}

func envInt(key string, fallback int) int {
	raw := os.Getenv(key)
	if raw == "" {
		return fallback
	}
	value, err := strconv.Atoi(raw)
	if err != nil {
		log.Fatalf("bad %s %q", key, raw)
	}
	return value
}
