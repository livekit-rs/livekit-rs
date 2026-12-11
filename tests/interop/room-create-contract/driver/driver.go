// Command probe-io-info-driver performs exactly one IOInfo psrpc call against a launched server,
// then dumps the Redis state the server is expected to have written, and exits.
//
// One call per process is deliberate: the paired launcher needs to interleave the call with a
// webhook-receiver snapshot, and a long-lived driver would either race the receiver or have to
// implement the sequencing itself. The request body arrives as protojson on stdin so the matrix of
// terminal states (ENDING/FAILED/ABORTED/LIMIT_REACHED, ended_at==0, duplicate replay, ...) can be
// driven from Python without recompiling anything.
//
// Usage: probe-io-info-driver <redis-addr> < step.json
// step.json: {"call":"UpdateIngressState","req":{...},"redis_db":0,"timeout_ms":8000}
package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/rpc"
	"github.com/livekit/psrpc"
	"github.com/livekit/psrpc/pkg/bus/redisbus"
	goredis "github.com/redis/go-redis/v9"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
)

type step struct {
	Call      string          `json:"call"`
	Req       json.RawMessage `json:"req"`
	RedisDB   *int            `json:"redis_db"`
	TimeoutMS *int            `json:"timeout_ms"`
	Snapshot  *bool           `json:"snapshot"`
}

type out struct {
	Call     string         `json:"call"`
	OK       bool           `json:"ok"`
	Error    string         `json:"error,omitempty"`
	Kind     string         `json:"error_kind,omitempty"`
	Result   map[string]any `json:"result,omitempty"`
	Snapshot map[string]any `json:"snapshot,omitempty"`
}

func main() {
	if len(os.Args) != 2 {
		log.Fatal("supply owned Redis address")
	}
	raw, err := io.ReadAll(os.Stdin)
	if err != nil {
		log.Fatal(err)
	}
	var st step
	if err := json.Unmarshal(raw, &st); err != nil {
		log.Fatalf("bad step json: %v", err)
	}
	db := 0
	if st.RedisDB != nil {
		db = *st.RedisDB
	}
	rdb := goredis.NewClient(&goredis.Options{Addr: os.Args[1], DB: db})
	defer rdb.Close()
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatal(err)
	}

	bus := redisbus.New(rdb)
	client, err := rpc.NewIOInfoClient(bus)
	if err != nil {
		log.Fatal(err)
	}
	defer client.Close()

	timeout := 8 * time.Second
	if st.TimeoutMS != nil {
		timeout = time.Duration(*st.TimeoutMS) * time.Millisecond
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	rec := out{Call: st.Call}
	res, callErr := dispatch(callCtx, client, st.Call, st.Req)
	if callErr != nil {
		rec.Error = callErr.Error()
		rec.Kind = kind(callErr)
	} else {
		rec.OK = true
	}
	if res != nil {
		rec.Result = asMap(res)
	}
	// The state dump runs even when the call failed: "the server answered X and left the store
	// untouched" is half of what the comparison is about.
	if st.Snapshot == nil || *st.Snapshot {
		rec.Snapshot = dump(ctx, rdb)
	}
	enc := json.NewEncoder(os.Stdout)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(rec); err != nil {
		log.Fatal(err)
	}
	if callErr != nil {
		os.Exit(3)
	}
}

func dispatch(ctx context.Context, c rpc.IOInfoClient, name string, raw json.RawMessage) (proto.Message, error) {
	if len(raw) == 0 {
		raw = []byte("{}")
	}
	unmarshal := func(m proto.Message) error {
		return protojson.UnmarshalOptions{DiscardUnknown: false}.Unmarshal(raw, m)
	}
	switch name {
	case "CreateEgress":
		req := &livekit.EgressInfo{}
		if err := unmarshal(req); err != nil {
			return nil, err
		}
		return c.CreateEgress(ctx, req)
	case "UpdateEgress":
		req := &livekit.EgressInfo{}
		if err := unmarshal(req); err != nil {
			return nil, err
		}
		return c.UpdateEgress(ctx, req)
	case "GetEgress":
		req := &rpc.GetEgressRequest{}
		if err := unmarshal(req); err != nil {
			return nil, err
		}
		return c.GetEgress(ctx, req)
	case "ListEgress":
		req := &livekit.ListEgressRequest{}
		if err := unmarshal(req); err != nil {
			return nil, err
		}
		return c.ListEgress(ctx, req)
	case "UpdateMetrics":
		req := &rpc.UpdateMetricsRequest{}
		if err := unmarshal(req); err != nil {
			return nil, err
		}
		return c.UpdateMetrics(ctx, req)
	case "CreateIngress":
		req := &livekit.IngressInfo{}
		if err := unmarshal(req); err != nil {
			return nil, err
		}
		return c.CreateIngress(ctx, req)
	case "GetIngressInfo":
		req := &rpc.GetIngressInfoRequest{}
		if err := unmarshal(req); err != nil {
			return nil, err
		}
		return c.GetIngressInfo(ctx, req)
	case "UpdateIngressState":
		req := &rpc.UpdateIngressStateRequest{}
		if err := unmarshal(req); err != nil {
			return nil, err
		}
		return c.UpdateIngressState(ctx, req)
	case "GetSIPTrunkAuthentication":
		req := &rpc.GetSIPTrunkAuthenticationRequest{}
		if err := unmarshal(req); err != nil {
			return nil, err
		}
		return c.GetSIPTrunkAuthentication(ctx, req)
	case "EvaluateSIPDispatchRules":
		req := &rpc.EvaluateSIPDispatchRulesRequest{}
		if err := unmarshal(req); err != nil {
			return nil, err
		}
		return c.EvaluateSIPDispatchRules(ctx, req)
	case "UpdateSIPCallState":
		req := &rpc.UpdateSIPCallStateRequest{}
		if err := unmarshal(req); err != nil {
			return nil, err
		}
		return c.UpdateSIPCallState(ctx, req)
	case "RecordCallContext":
		req := &rpc.RecordCallContextRequest{}
		if err := unmarshal(req); err != nil {
			return nil, err
		}
		return c.RecordCallContext(ctx, req)
	default:
		return nil, fmt.Errorf("unknown call %q", name)
	}
}

// kind keeps the error taxonomy on the wire instead of the message text alone, so a difference in
// how each side classifies a failure is visible even where the sentence happens to agree.
func kind(err error) string {
	if code, ok := psrpc.GetErrorCode(err); ok {
		return string(code)
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return "deadline_exceeded"
	}
	return "other"
}

func asMap(m proto.Message) map[string]any {
	opts := protojson.MarshalOptions{UseProtoNames: true, EmitUnpopulated: false}
	text, err := opts.Marshal(m)
	if err != nil {
		return map[string]any{"_marshal_error": err.Error()}
	}
	var parsed map[string]any
	if err := json.Unmarshal(text, &parsed); err != nil {
		return map[string]any{"_raw": string(text)}
	}
	if len(parsed) == 0 {
		// google.protobuf.Empty marshals to "{}", which encoding/json would otherwise drop as empty.
		return map[string]any{"_empty": true}
	}
	return parsed
}

// Key names are taken verbatim from the locked store (pkg/service/redisstore.go:47-56): the egress
// prefixes are plain, while the ingress ones carry Go's literal "{ingress}" brace text, which is not
// a template the server expands. Anything outside these groups is recorded by type only, so the
// keyspace of unrelated subsystems stays in the receipt without joining the comparison.
var (
	decodeHash = map[string]func([]byte) map[string]any{
		"egress":  decodeWith(func() proto.Message { return &livekit.EgressInfo{} }),
		"ingress": decodeWith(func() proto.Message { return &livekit.IngressInfo{} }),
	}
	// prefix -> decoder for string-valued keys ("{ingress}_state:<id>")
	decodeString = []struct {
		prefix string
		decode func([]byte) map[string]any
	}{
		{"{ingress}_state:", decodeWith(func() proto.Message { return &livekit.IngressState{} })},
	}
	memberSets = []string{"egress:room:", "room_{ingress}:"}
	rawHashes  = []string{"ended_egress", "{ingress}_stream_key"}
	stateKeys  = []string{"egress", "ended_egress", "ingress", "{ingress}", "room_{ingress}"}
)

func decodeWith(new func() proto.Message) func([]byte) map[string]any {
	return func(val []byte) map[string]any {
		m := new()
		if err := proto.Unmarshal(val, m); err != nil {
			return map[string]any{"_decode_error": fmt.Sprintf("%d bytes: %v", len(val), err)}
		}
		return asMap(m)
	}
}

// dump reads back the whole keyspace the IOInfo handlers are supposed to touch: the info hashes
// (decoded), the state/lookup keys (decoded or raw), the per-room sets, plus the key list and TTLs,
// so a side that invents, forgets or mis-expiry's a key cannot hide inside the compared values.
func dump(ctx context.Context, rdb *goredis.Client) map[string]any {
	out := map[string]any{"entries": map[string]any{}}
	entries := out["entries"].(map[string]any)
	keys := []string{}
	seen := map[string]bool{}
	var cursor uint64
	for {
		page, next, err := rdb.Scan(ctx, cursor, "*", 200).Result()
		if err != nil {
			keys = append(keys, "_scan_error:"+err.Error())
			break
		}
		for _, k := range page {
			if !seen[k] {
				seen[k] = true
				keys = append(keys, k)
			}
		}
		if next == 0 {
			break
		}
		cursor = next
	}
	sort.Strings(keys)
	ttls := map[string]any{}
	for _, k := range keys {
		typ, err := rdb.Type(ctx, k).Result()
		if err != nil {
			entries[k] = map[string]any{"_type_error": err.Error()}
			continue
		}
		if matchesAny(k, stateKeys) {
			ttl, err := rdb.TTL(ctx, k).Result()
			if err != nil {
				ttls[k] = "_ttl_error:" + err.Error()
			} else {
				ttls[k] = strconv.FormatFloat(ttl.Seconds(), 'f', 3, 64)
			}
		}
		switch {
		case typ == "hash" && decodeHash[k] != nil:
			fields := map[string]any{}
			for _, field := range hgetall(ctx, rdb, k) {
				val, err := rdb.HGet(ctx, k, field).Bytes()
				if err != nil {
					fields[field] = map[string]any{"_read_error": err.Error()}
					continue
				}
				fields[field] = decodeHash[k](val)
			}
			entries[k] = map[string]any{"type": typ, "fields": fields}
		case typ == "hash" && matchesAny(k, rawHashes):
			fields := map[string]any{}
			for _, field := range hgetall(ctx, rdb, k) {
				val, err := rdb.HGet(ctx, k, field).Result()
				if err != nil {
					fields[field] = "_read_error:" + err.Error()
					continue
				}
				fields[field] = val
			}
			entries[k] = map[string]any{"type": typ, "fields": fields}
		case typ == "hash":
			entries[k] = map[string]any{"type": typ, "fields": hgetall(ctx, rdb, k)}
		case typ == "set" && matchesAny(k, memberSets):
			members, err := rdb.SMembers(ctx, k).Result()
			if err != nil {
				entries[k] = map[string]any{"type": typ, "_read_error": err.Error()}
				continue
			}
			sort.Strings(members)
			entries[k] = map[string]any{"type": typ, "members": members}
		case typ == "string":
			val, err := rdb.Get(ctx, k).Bytes()
			if err != nil {
				entries[k] = map[string]any{"type": typ, "_read_error": err.Error()}
				continue
			}
			for _, p := range decodeString {
				if strings.HasPrefix(k, p.prefix) {
					entries[k] = map[string]any{"type": typ, "value": p.decode(val)}
					break
				}
			}
			if _, done := entries[k]; !done {
				entries[k] = map[string]any{"type": typ, "size": len(val)}
			}
		default:
			entries[k] = map[string]any{"type": typ}
		}
	}
	out["keys"] = keys
	out["ttls"] = ttls
	return out
}

func matchesAny(key string, prefixes []string) bool {
	for _, p := range prefixes {
		if strings.HasPrefix(key, p) {
			return true
		}
	}
	return false
}

func hgetall(ctx context.Context, rdb *goredis.Client, key string) []string {
	fields, err := rdb.HKeys(ctx, key).Result()
	if err != nil {
		return nil
	}
	sort.Strings(fields)
	return fields
}
