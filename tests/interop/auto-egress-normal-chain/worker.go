package main

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"os"
	"os/signal"
	"sort"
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
	rpc.UnimplementedEgressHandlerServer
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

	// The stop-handler mode. `stopRoom` gates it to one leg's rooms so no other leg's record can be
	// answered, and the answer shape is the rest of the room name, which lets one worker process serve
	// every mode the leg asks about. `stopping` is what each accepted launch registered (the topic and
	// the info to answer with), `stopTries` counts the requests that actually arrived per record.
	stopRoom  string
	handler   rpc.EgressHandlerServer
	stopping  map[string]*stopTarget
	stopTries map[string]int

	// The stream-update-handler mode. `streamRoom` gates it to one leg's rooms exactly the way
	// `stopRoom` does, and the rest of the room name says which answer to give. This is a second
	// handler method rather than a variant of the first: the pinned proxy for it (egress.go:330-358)
	// shares Stop's status switch but not its timeout remap, so the two can only be paired apart.
	streamRoom  string
	streaming   map[string]*streamTarget
	streamTries map[string]int

	// The write-ordering mode. Every other leg's witness is the update series a recorder sends *after*
	// it has returned from StartEgress, which means the server's own create for the launch always
	// lands first and no committed receipt has ever graded the opposite order. `raceRoom` gates the
	// mode to one leg's rooms the same way `stopRoom` does, and the rest of the room name says which
	// ordering to attempt.
	raceRoom string
}

// stopTarget is the answer a registered record gives, snapshotted at registration: the update
// goroutine keeps mutating the info it was handed, and a reply built from those live fields would
// report a status the worker never sent at that instant.
type stopTarget struct {
	mode  string
	base  *livekit.EgressInfo
	reply *livekit.EgressInfo
}

// streamTarget is the answer a registered record gives an UpdateStream. Like stopTarget it is built at
// registration from the launch it accepted: the update goroutine keeps mutating the info it was handed,
// and a reply assembled from those live fields would carry a status the worker never had at that instant.
type streamTarget struct {
	mode  string
	reply *livekit.EgressInfo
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
	roomName := ""
	switch kind {
	case "room_composite":
		inner := req.GetRoomComposite()
		roomName = inner.GetRoomName()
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
		roomName = inner.GetRoomName()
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
		roomName = inner.GetRoomName()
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
	if mode := w.stopMode(roomName); mode != "" {
		// The real recorder serves StopEgress on the `EgressHandler` service under a topic it
		// registers for the job it accepted, so registering here is the only way the harness can
		// ask the server what it publishes on that topic. A launch whose registration failed
		// answers nothing, and the leg files that as its own witness rather than reading the
		// stop as a timeout.
		target := &stopTarget{mode: mode, base: &livekit.EgressInfo{
			EgressId: info.EgressId, RoomId: info.RoomId, RoomName: info.RoomName,
			StartedAt: info.StartedAt, Request: info.GetRequest(),
		}}
		target.reply = &livekit.EgressInfo{
			EgressId: target.base.EgressId, RoomId: target.base.RoomId,
			RoomName: target.base.RoomName, StartedAt: target.base.StartedAt,
			Status: livekit.EgressStatus_EGRESS_ENDING, Request: target.base.GetRequest(),
			UpdatedAt: time.Now().UnixNano(),
		}
		if err := w.handler.RegisterStopEgressTopic(info.EgressId); err != nil {
			w.event(map[string]any{"phase": "stop_register_failed", "kind": kind,
				"egress_id": info.EgressId, "mode": mode, "error": fmt.Sprint(err)})
		} else {
			w.mu.Lock()
			w.stopping[info.EgressId] = target
			w.mu.Unlock()
			w.event(map[string]any{"phase": "stop_register", "kind": kind,
				"egress_id": info.EgressId, "mode": mode, "room_name": roomName})
		}
	}
	if mode := w.streamMode(roomName); mode != "" {
		// A recorder serves UpdateStream on the same handler service as StopEgress, under the job's own
		// topic, and it registers it for the job it accepted. `unregistered` accepts the launch and then
		// declines to register, which is the state a recorder of an older build leaves a server in: the
		// request has no queue to reach, so the answer the operator gets is the client's own complaint
		// rather than anything the worker ever said.
		target := &streamTarget{mode: mode, reply: &livekit.EgressInfo{
			EgressId: info.EgressId, RoomId: info.RoomId, RoomName: info.RoomName,
			StartedAt: info.StartedAt, Status: livekit.EgressStatus_EGRESS_ACTIVE,
			Request: info.GetRequest(),
		}}
		w.mu.Lock()
		w.streaming[info.EgressId] = target
		w.mu.Unlock()
		if mode == "unregistered" {
			w.event(map[string]any{"phase": "stream_no_register", "kind": kind,
				"egress_id": info.EgressId, "mode": mode, "room_name": roomName})
		} else if err := w.handler.RegisterUpdateStreamTopic(info.EgressId); err != nil {
			w.event(map[string]any{"phase": "stream_register_failed", "kind": kind,
				"egress_id": info.EgressId, "mode": mode, "error": fmt.Sprint(err)})
		} else {
			w.event(map[string]any{"phase": "stream_register", "kind": kind,
				"egress_id": info.EgressId, "mode": mode, "room_name": roomName})
		}
		if streamTerminal(mode) {
			// The record's whole life, reported before this handler answers the launch: ACTIVE then
			// terminal, which is what a recorder that started and finished inside its own start does, and
			// the only way the leg can put a finished record in front of an update without waiting on a
			// clock. Both writes go through IOInfo like the ordinary series, so the harness's own waits see
			// them. Falling through would report the record ACTIVE again the moment the launch returned and
			// undo the state the status switch is asked about, so the mode ends the job here.
			series := []*livekit.EgressInfo{
				{EgressId: info.EgressId, RoomId: info.RoomId, RoomName: info.RoomName,
					StartedAt: info.StartedAt, Request: info.GetRequest(),
					Status: livekit.EgressStatus_EGRESS_ACTIVE},
				{EgressId: info.EgressId, RoomId: info.RoomId, RoomName: info.RoomName,
					StartedAt: info.StartedAt, Request: info.GetRequest(),
					Status:    livekit.EgressStatus_EGRESS_COMPLETE,
					UpdatedAt: time.Now().UnixNano(), EndedAt: time.Now().UnixNano(),
					FileResults: []*livekit.FileInfo{
						{Filename: "stream-" + info.EgressId + ".file"}}},
			}
			for _, report := range series {
				uc, cancel := context.WithTimeout(context.Background(), 8*time.Second)
				_, err := w.io.UpdateEgress(uc, report)
				cancel()
				w.event(map[string]any{"phase": "io_update", "kind": "stream-end", "mode": mode,
					"egress_id": info.EgressId, "status": report.Status.String(),
					"ended_at": report.EndedAt != 0, "error": fmt.Sprint(err)})
			}
			target.reply = series[len(series)-1]
			return info, nil
		}
	}
	if mode := w.raceMode(roomName); mode != "" {
		// The pinned servers both register the record *after* the launch is answered (Go's
		// `egress.go` `startEgress` calls `s.io.CreateEgress` on the returned info; the port's
		// `workers/egress.rs` issues its create after its ladder resolves), so a write issued here is
		// guaranteed to reach the store first on either engine. That inverts the one assumption every
		// other leg rests on -- that the record the updates land on was created by the server -- and
		// the create path's answer to a record it already sees is what the leg grades.
		w.raceSend(kind, mode, info)
		if mode == "terminal" {
			// The record's whole life is the one write above. Continuing into the normal create and
			// update series would bury the ordering being graded under the flow every other leg runs.
			return info, nil
		}
	}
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

// stopModes are the answers this worker knows how to give a StopEgress. `answer` is what a recorder
// that accepted does: it reports EGRESS_ENDING through IOInfo and returns the same info. `error` and
// `exhaust` are the two refusals the pinned client classifies differently - an unclassified error and
// a retryable status, the latter sitting on the *start* path's recoverable list only. `silent` takes
// the announcement and never answers, which is the only way to watch a server walk its own
// handler-path retry ladder rather than merely its selection timeout.
var stopModes = map[string]bool{"answer": true, "error": true, "exhaust": true, "silent": true}

func (w *worker) stopMode(roomName string) string {
	if w.stopRoom == "" || !strings.HasPrefix(roomName, w.stopRoom) {
		return ""
	}
	mode := strings.TrimPrefix(roomName, w.stopRoom)
	if !stopModes[mode] {
		return ""
	}
	return mode
}

func (w *worker) StopEgress(ctx context.Context, req *livekit.StopEgressRequest) (*livekit.EgressInfo, error) {
	w.mu.Lock()
	target := w.stopping[req.GetEgressId()]
	w.stopTries[req.GetEgressId()]++
	attempt := w.stopTries[req.GetEgressId()]
	w.mu.Unlock()
	deadline, ok := ctx.Deadline()
	header := metadata.IncomingHeader(ctx)
	event := map[string]any{"phase": "stop", "egress_id": req.GetEgressId(),
		"attempt": attempt, "has_deadline": ok}
	if target != nil {
		event["mode"] = target.mode
	}
	if header != nil {
		event["sent_at_unix_ns"] = header.SentAt.UnixNano()
		if ok {
			event["wire_budget_ns"] = deadline.Sub(header.SentAt).Nanoseconds()
		}
	}
	w.event(event)
	if target == nil {
		// Only reachable if a stop arrives for a record this process never accepted. Answering it
		// would invent a behaviour no leg claims to grade.
		return nil, fmt.Errorf("no record registered as %s", req.GetEgressId())
	}
	switch target.mode {
	case "answer":
		// A recorder does not only answer the operator: it reports the new status first, so the
		// store, the listing and the webhook each see EGRESS_ENDING rather than only the reply.
		uc, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		_, err := w.io.UpdateEgress(uc, target.reply)
		cancel()
		w.event(map[string]any{"phase": "io_update", "kind": "stop",
			"egress_id": target.reply.EgressId, "status": target.reply.Status.String(),
			"error": fmt.Sprint(err)})
		return target.reply, nil
	case "error":
		return nil, fmt.Errorf("worker refuses to stop %s", target.reply.EgressId)
	case "exhaust":
		return nil, psrpc.NewErrorf(psrpc.ResourceExhausted, "worker at capacity: %s",
			target.reply.EgressId)
	case "silent":
		<-ctx.Done()
		w.event(map[string]any{"phase": "stop_expired", "egress_id": target.reply.EgressId,
			"attempt": attempt})
		return nil, ctx.Err()
	}
	return nil, fmt.Errorf("unknown stop mode %q", target.mode)
}

// streamModes are the answers this worker knows how to give an UpdateStream. `answer` is what a
// recorder that accepts the request does: it reports the new output list through IOInfo and returns the
// same info, so the record an operator reads afterwards carries the outputs they asked for. `error` is
// the refusal a recorder gives a job that cannot take another output. `silent` takes the request and
// never answers, which is the only way to watch a server walk the handler ladder on this method.
// `unregistered` never reaches a handler at all -- the launch declined to register the topic -- so the
// body an operator gets is the client's own complaint about a topic nobody claimed. `ended` and
// `ended-error` are the same two answers against a record that has already finished, which is the pair the
// pinned status switch decides between (egress.go:344-357): while the record is live the server re-reports
// whatever its recorder said, and once it is not, the recorder's own error is thrown away.
var streamModes = map[string]bool{"answer": true, "ended": true, "ended-error": true,
	"error": true, "silent": true, "unregistered": true}

// streamTerminal is the mode set whose record is finished before the handler answers anything.
func streamTerminal(mode string) bool {
	return mode == "ended" || mode == "ended-error"
}

func (w *worker) streamMode(roomName string) string {
	if w.streamRoom == "" || !strings.HasPrefix(roomName, w.streamRoom) {
		return ""
	}
	mode := strings.TrimPrefix(roomName, w.streamRoom)
	if !streamModes[mode] {
		return ""
	}
	return mode
}

func (w *worker) UpdateStream(ctx context.Context, req *livekit.UpdateStreamRequest) (*livekit.EgressInfo, error) {
	w.mu.Lock()
	target := w.streaming[req.GetEgressId()]
	w.streamTries[req.GetEgressId()]++
	attempt := w.streamTries[req.GetEgressId()]
	w.mu.Unlock()
	deadline, ok := ctx.Deadline()
	header := metadata.IncomingHeader(ctx)
	event := map[string]any{"phase": "stream", "egress_id": req.GetEgressId(),
		"attempt": attempt, "has_deadline": ok,
		"add_urls": len(req.GetAddOutputUrls()), "remove_urls": len(req.GetRemoveOutputUrls())}
	if target != nil {
		event["mode"] = target.mode
	}
	if header != nil {
		event["sent_at_unix_ns"] = header.SentAt.UnixNano()
		if ok {
			event["wire_budget_ns"] = deadline.Sub(header.SentAt).Nanoseconds()
		}
	}
	w.event(event)
	if target == nil {
		// Only reachable if an update arrives for a record this process never accepted. Answering it
		// would invent a behaviour no leg claims to grade.
		return nil, fmt.Errorf("no record registered as %s", req.GetEgressId())
	}
	switch target.mode {
	case "answer":
		// The output list is the recorder's state, not the caller's: an added url is reported as it
		// starts (ACTIVE, started now) and a removed one as it finished, both in the order the request
		// named them, so the body the server hands back is a function of the request alone.
		reply := &livekit.EgressInfo{
			EgressId: target.reply.EgressId, RoomId: target.reply.RoomId,
			RoomName: target.reply.RoomName, StartedAt: target.reply.StartedAt,
			Status: livekit.EgressStatus_EGRESS_ACTIVE, Request: target.reply.GetRequest(),
			UpdatedAt: time.Now().UnixNano(),
		}
		for _, url := range req.GetAddOutputUrls() {
			reply.StreamResults = append(reply.StreamResults, &livekit.StreamInfo{
				Url: url, StartedAt: time.Now().UnixNano(), Status: livekit.StreamInfo_ACTIVE})
		}
		for _, url := range req.GetRemoveOutputUrls() {
			reply.StreamResults = append(reply.StreamResults, &livekit.StreamInfo{
				Url: url, EndedAt: time.Now().UnixNano(), Status: livekit.StreamInfo_FINISHED})
		}
		w.mu.Lock()
		target.reply = reply
		w.mu.Unlock()
		uc, cancel := context.WithTimeout(context.Background(), 8*time.Second)
		_, err := w.io.UpdateEgress(uc, reply)
		cancel()
		w.event(map[string]any{"phase": "io_update", "kind": "stream",
			"egress_id": reply.EgressId, "status": reply.Status.String(),
			"stream_results": len(reply.StreamResults), "error": fmt.Sprint(err)})
		return reply, nil
	case "ended":
		// A recorder that answers an update on a job it has already finished, with the state it finished
		// in and nothing else: it reports nothing new, because there is nothing left to report. Whatever
		// the server does with this, it does on the success path, where the pinned proxy hands the
		// recorder's info straight back without consulting the record it has.
		return target.reply, nil
	case "ended-error":
		return nil, fmt.Errorf("worker refuses to update a finished stream egress %s",
			target.reply.EgressId)
	case "error":
		return nil, fmt.Errorf("worker refuses to update streams on %s", target.reply.EgressId)
	case "silent":
		<-ctx.Done()
		w.event(map[string]any{"phase": "stream_expired", "egress_id": target.reply.EgressId,
			"attempt": attempt})
		return nil, ctx.Err()
	}
	return nil, fmt.Errorf("unknown stream mode %q", target.mode)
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
		recKind:    envOr("WORKER_RECORD_KIND", "participant"),
		stopRoom:   envOr("WORKER_STOP_ROOM", "ae-stop-"),
		raceRoom:   envOr("WORKER_RACE_ROOM", "ae-race-"),
		streamRoom: envOr("WORKER_STREAM_ROOM", "ae-stream-"),
		stopping:   map[string]*stopTarget{}, stopTries: map[string]int{},
		streaming: map[string]*streamTarget{}, streamTries: map[string]int{}}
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
	// The second half of one recorder's identity: the internal service is what it is asked to
	// start a job over, the handler service is what it is asked to stop one over. Topics are
	// registered per accepted launch (see StartEgress), so an unarmed run subscribes to nothing.
	handler, err := rpc.NewEgressHandlerServer(w, bus)
	if err != nil {
		log.Fatal(err)
	}
	// Kill rather than Shutdown: `silent` parks a handler until its own request expires, and a
	// shutdown that waits for pending RPCs would hold the process past the leg that ended it.
	defer handler.Kill()
	w.handler = handler
	w.event(map[string]any{"phase": "ready", "update": w.upd, "fail": os.Getenv("WORKER_FAIL"),
		"fail_code": w.failCode, "create": w.create, "redis_db": redisDB(),
		"record_room":    w.recordRoom,
		"record_seconds": w.recSeconds, "record_url": w.recURL != "",
		"record_dir": w.recDir, "record_kind": w.recKind,
		"stop_room": w.stopRoom, "stop_modes": stopModeNames(),
		"stream_room": w.streamRoom, "stream_modes": streamModeNames(),
		"race_room": w.raceRoom, "race_modes": raceModeNames()})
	<-ctx.Done()
}

// stopModeNames is the worker's own claim about which answers it can give, so the harness registers
// its stop leg against what the child serves rather than against the parent's environment.
func stopModeNames() []string {
	out := make([]string, 0, len(stopModes))
	for mode := range stopModes {
		out = append(out, mode)
	}
	sort.Strings(out)
	return out
}

// streamModeNames is the worker's own claim about which stream answers it can give, for the same reason
// stopModeNames exists: the harness registers its stream leg against what the child serves.
func streamModeNames() []string {
	out := make([]string, 0, len(streamModes))
	for mode := range streamModes {
		out = append(out, mode)
	}
	sort.Strings(out)
	return out
}

// raceModes are the two write orderings this worker can force for one launch, and they are the two
// that are ordered by construction rather than by luck: a write issued before StartEgress returns is
// certain to precede the server's own create on either engine. A third shape -- firing the report from
// a goroutine at the moment of the reply, so the create and the update genuinely interleave -- was the
// first draft and is deliberately absent: which way it lands is a clock reading, and a leg whose
// witness depends on one cannot be graded as a parity claim.
var raceModes = map[string]bool{"pre": true, "terminal": true}

func (w *worker) raceMode(roomName string) string {
	if w.raceRoom == "" || !strings.HasPrefix(roomName, w.raceRoom) {
		return ""
	}
	mode := strings.TrimPrefix(roomName, w.raceRoom)
	if !raceModes[mode] {
		return ""
	}
	return mode
}

// raceSend reports a status for a record the server has not registered yet. `pre` is the recorder that
// publishes its first frame and reports ACTIVE before it has answered the job it was handed; `terminal`
// is the recorder that was already dead, reporting its final status on the way out. Both arrive over
// the same IOInfo topic a normal update uses, so nothing about the write is invented for the leg.
func (w *worker) raceSend(kind, mode string, info *livekit.EgressInfo) {
	report := &livekit.EgressInfo{
		EgressId: info.EgressId, RoomId: info.RoomId, RoomName: info.RoomName,
		Status: livekit.EgressStatus_EGRESS_ACTIVE, Request: info.Request,
		StartedAt: info.StartedAt,
	}
	if mode == "terminal" {
		report.Status = livekit.EgressStatus_EGRESS_COMPLETE
		report.EndedAt = time.Now().UnixNano()
		report.FileResults = []*livekit.FileInfo{
			{Filename: kind + "-" + info.EgressId + ".file"}}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 8*time.Second)
	_, err := w.io.UpdateEgress(ctx, report)
	cancel()
	w.event(map[string]any{"phase": "io_race", "kind": kind, "mode": mode,
		"egress_id": info.EgressId, "status": report.Status.String(),
		"ended_at": report.EndedAt != 0, "error": fmt.Sprint(err)})
}

// raceModeNames is the worker's own claim about which orderings it can force, for the same reason
// `stopModeNames` exists: the leg is registered against what the child serves.
func raceModeNames() []string {
	out := make([]string, 0, len(raceModes))
	for mode := range raceModes {
		out = append(out, mode)
	}
	sort.Strings(out)
	return out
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
