// Execute from the checked-out LiveKit server module with go test participant_test.go.
// OPEN_SOURCE_GO_CASES and OPEN_SOURCE_PARTICIPANT_RESULTS must be absolute paths.
package observer_test

import (
	"encoding/json"
	"github.com/livekit/livekit-server/pkg/routing/routingfakes"
	"github.com/livekit/livekit-server/pkg/rtc"
	"github.com/livekit/livekit-server/pkg/rtc/types"
	"github.com/livekit/livekit-server/pkg/rtc/types/typesfakes"
	"github.com/livekit/livekit-server/pkg/sfu/buffer"
	lkprom "github.com/livekit/livekit-server/pkg/telemetry/prometheus"
	"github.com/livekit/protocol/auth"
	"github.com/livekit/protocol/livekit"
	"github.com/livekit/protocol/logger"
	"github.com/livekit/protocol/observability/roomobs"
	"github.com/livekit/protocol/utils"
	"google.golang.org/protobuf/proto"
	"os"
	"testing"
	"testing/synctest"
	"time"
)

func TestParticipantSources(t *testing.T) {
	if err := lkprom.Init("participant-source", livekit.NodeType_SERVER); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(os.Getenv("OPEN_SOURCE_GO_CASES"))
	if err != nil {
		t.Fatal(err)
	}
	var inputs []struct {
		ID         string
		Source     int32
		Sources    []string
		CanPublish *bool `json:"can_publish"`
	}
	if err = json.Unmarshal(data, &inputs); err != nil || len(inputs) != 12 {
		t.Fatalf("source matrix: %d rows, %v", len(inputs), err)
	}
	file, err := os.OpenFile(os.Getenv("OPEN_SOURCE_PARTICIPANT_RESULTS"), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { check(t, file.Close()) }()
	out := json.NewEncoder(file)
	for _, c := range inputs {
		synctest.Test(t, func(t *testing.T) {
			grants := &auth.ClaimGrants{Video: &auth.VideoGrant{CanPublish: c.CanPublish, CanPublishSources: c.Sources}}
			conf := &rtc.WebRTCConfig{}
			conf.Receiver.PacketBufferSizeVideo = 500
			conf.Receiver.PacketBufferSizeAudio = 200
			conf.SetBufferFactory(buffer.NewFactoryOfBufferFactory(500, 200).CreateBufferFactory())
			conf.SettingEngine.SetInterfaceFilter(func(string) bool { return false })
			enabled := []*livekit.Codec{{Mime: "video/vp8"}}
			sink := &routingfakes.FakeMessageSink{}
			replies := make(chan *livekit.SignalResponse, 8)
			sink.WriteMessageCalls(func(message proto.Message) error {
				r := message.(*livekit.SignalResponse)
				if r.GetTrackPublished() != nil || r.GetRequestResponse() != nil {
					replies <- proto.CloneOf(r)
				}
				return nil
			})
			p, err := rtc.NewParticipant(rtc.ParticipantParams{
				SID: livekit.ParticipantID("PA_source"), Identity: livekit.ParticipantIdentity("source"),
				Config: conf, Sink: sink, ProtocolVersion: 6, SessionStartTime: time.Now(),
				Grants: grants, PublishEnabledCodecs: enabled, SubscribeEnabledCodecs: enabled,
				ClientInfo: rtc.ClientInfo{ClientInfo: &livekit.ClientInfo{}},
				Logger:     logger.GetLogger(), Reporter: roomobs.NewNoopParticipantSessionReporter(),
				VersionGenerator: utils.NewDefaultTimedVersionGenerator(), DisableSupervisor: true,
				ParticipantHelper:   &typesfakes.FakeLocalParticipantHelper{},
				ParticipantListener: &typesfakes.FakeLocalParticipantListener{},
				TelemetryListener:   &typesfakes.FakeParticipantTelemetryListener{},
			})
			check(t, err)
			defer func() {
				check(t, p.Close(false, types.ParticipantCloseReasonClientRequestLeave, false))
				synctest.Wait()
				// Original StreamAllocator.Stop sets isStopped; ping observes it only
				// on cPingLong (30s/2). Drain that verified timer AFTER the ACK snapshot.
				// This is virtual time, not a wall-clock sleep or lifecycle assertion.
				time.Sleep(15 * time.Second)
				synctest.Wait()
			}()

			check(t, p.SendJoinResponse(&livekit.JoinResponse{}))
			if !p.IsReady() {
				t.Fatal("participant not ready")
			}
			source := livekit.TrackSource(c.Source)
			add := func(cid string) *int32 {
				p.AddTrack(&livekit.AddTrackRequest{Cid: cid, Type: livekit.TrackType_VIDEO, Source: source})
				synctest.Wait()
				if len(replies) != 1 {
					t.Fatalf("%s: expected one reply", c.ID)
				}
				reply := <-replies
				if ack := reply.GetTrackPublished(); ack != nil {
					if ack.Cid != cid || ack.Track == nil || ack.Track.Sid == "" {
						t.Fatal("incomplete publication ACK")
					}
					value := int32(ack.Track.Source)
					return &value
				}
				denial := reply.GetRequestResponse()
				if denial.Reason != livekit.RequestResponse_NOT_ALLOWED || denial.GetAddTrack().GetCid() != cid {
					t.Fatalf("%s: unexpected refusal: %v", c.ID, denial)
				}
				return nil
			}
			before := add("reader-open")
			permission := grants.Video.ToPermission()
			permission.CanPublishSources = []livekit.TrackSource{source}
			changed := p.SetPermission(permission)
			after := add("reader-after-admin")
			check(t, out.Encode(map[string]any{"id": c.ID, "before": before, "after": after, "changed": changed}))
		})
	}
}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
