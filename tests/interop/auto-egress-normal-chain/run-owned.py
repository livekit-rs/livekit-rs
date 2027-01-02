#!/usr/bin/env python3
"""Paired Go-oracle vs Rust automatic-recording chain over the normal launch path.

One owned Redis + one generated-PSRPC Egress worker + one webhook sink + one server
per engine. Every leg is observed through the worker's JSONL witness, public
RoomService/Egress Twirp reads and the captured webhooks; nothing is inferred.
"""
import argparse
from concurrent.futures import ThreadPoolExecutor
import base64
import hashlib
import hmac
import http.client
import http.server
import json
import os
import platform
import signal
import socket
import socketserver
import struct
import subprocess
import sys
import threading
import time
import traceback
from pathlib import Path

KEY = "devkey"
SECRET = "probe-secret-0123456789"
VOLATILE = {"egress_id", "room_id", "sent_at_unix_ns", "wire_budget_ns", "track_id",
            "has_deadline", "phase", "participant_sid"}
# Values that differ per run are replaced by "*" (the key itself stays, so a field one engine
# sets and the other leaves absent still shows as a difference). Both spellings are listed
# because the public Twirp JSON is camelCase while the worker witness is snake_case.
VOLATILE_ITEMS = {"egress_id", "egressId", "room_id", "roomId", "track_id", "trackId",
                  "participant_id", "participantId", "participant_sid",
                  "started_at", "startedAt", "ended_at", "endedAt", "created_at", "createdAt",
                  "updated_at", "updatedAt", "joined_at", "joinedAt", "joined_at_ms",
                  "joinedAtMs", "duration",
                  "trace_id", "traceId", "node_id", "nodeId", "location", "details",
                  "schedule", "backup_storage_used", "backupStorageUsed",
                  # CreateRoom/ListRooms carry wall-clock room creation and a per-room random
                  # TURN credential. Both engines generate them; only presence is a signal.
                  "creation_time", "creationTime", "creation_time_ms", "creationTimeMs",
                  "turn_password", "turnPassword", "version"}
HERE = Path(__file__).resolve().parent
# Debug aid only: --legs filters which legs execute, so a filtered run can never satisfy the
# vacuity gate and is never a receipt.
ONLY = []
RECORDING = {
    "room": {"layout": "speaker", "audioOnly": True, "preset": "H264_1080P_60",
             "fileOutputs": [{"filepath": "preset/room-{room_id}.ogg"}]},
    "participant": {"preset": "H264_720P_60", "fileOutputs": [{"filepath": "preset/part.ogg"}]},
    "tracks": {"filepath": "preset/tracks/{track_id}.ogg"},
}


# The room prefix the worker's real-recording mode is gated to, and the shortest window it holds an
# egress ACTIVE to record it. Only a leg whose room starts with this prefix makes the worker join as
# an EGRESS participant and write a file; every other leg keeps the invented file result it was
# graded with before the mode existed.
RECORD_PREFIX = "ae-record"
RECORD_SECONDS = 6
# `size` joins the masked set for this leg's own reads: the byte total of a few seconds of live audio
# is per-run media data, and the figure graded in its place is the artifact's positivity and name match
# inside the leg's `record` column.
RECORD_VOLATILE = VOLATILE_ITEMS | {"size"}
# The witnesses that mean a recording did not happen. `record_stopped` is deliberately absent: it is how
# a healthy session ends and it names anything that went wrong in its own `errors` field, so a table that
# filed the phase itself would refuse every leg that really recorded. One named table rather than a
# literal in the reader, because this split is what the leg's gate rests on.
RECORD_FAILURE_PHASES = ("record_join_failed", "record_join_timeout", "record_dir_failed",
                         "record_name_failed", "record_no_artifact")
# The healthy witnesses the same reader must not treat as failures, filed so the two tables are graded
# against each other instead of only against their comments.
RECORD_HEALTHY_PHASES = ("record_joined", "record_subscribed", "record_artifact", "record_stopped")


def identity(path):
    path = Path(path).resolve()
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(1 << 20), b""):
            digest.update(block)
    return {"path": str(path), "sha256": digest.hexdigest()}


def token(identity_name, room, preset=None, room_config=None, recorder=False, room_list=False,
          top=None, subscriber=False):
    def enc(value):
        return base64.urlsafe_b64encode(
            json.dumps(value, separators=(",", ":")).encode()).rstrip(b"=")
    claims = {"iss": KEY, "sub": identity_name, "exp": int(time.time()) + 600,
              "video": {"room": room, "roomAdmin": True, "roomCreate": True,
                        "roomRecord": True, "roomJoin": True, "canPublish": True,
                        "canSubscribe": True}}
    if subscriber:
        # A seat that only ever receives. The observing subscriber of the kind-details leg must not be
        # the kind of peer whose own media changes what the server finds worth announcing beside it.
        claims["video"]["canPublish"] = False
    if room_list:
        # Go's EnsureListPermission (pkg/service/auth.go:208-214) rejects ListRooms without it.
        claims["video"]["roomList"] = True
    if recorder:
        # Go room.go:485 flips RoomInfo.ActiveRecording for a joining participant whose
        # grant carries `recorder`; the grant alone must do it, with no real recorder present.
        claims["video"]["recorder"] = True
    if top:
        # Grant keys that sit beside `video` rather than inside it. `kindDetails`
        # (protocol-stable/auth/grants.go:165) is one, and no earlier leg had a reason to mint it, so
        # the shape lives here rather than as another flag on every call.
        claims.update(top)
    if preset:
        claims["roomPreset"] = preset
    if room_config:
        claims["roomConfig"] = room_config
    body = enc({"alg": "HS256", "typ": "JWT"}) + b"." + enc(claims)
    return (body + b"." + base64.urlsafe_b64encode(
        hmac_digest(SECRET, body)).rstrip(b"=")).decode()


def hmac_digest(secret, value):
    import hmac
    return hmac.digest(secret.encode(), value, "sha256")


def reserve_ports(kinds):
    """(ports, held): freshly allocated loopback ports that this process still has bound.

    The usual way to find a free port - bind port 0, read the number, close the socket - loses the
    port on a busy host. Everything here runs on 127.0.0.1 of a machine where other rounds' engines,
    Postgres and the macOS rapportd allocate ephemeral listeners continuously, so between the close
    and the server's own bind (seconds later, after Redis and the worker have come up) somebody else
    takes the number and the engine dies with `listen tcp :62458: bind: address already in use`
    having graded nothing. c368k-pair13 was lost that way.

    Holding each probe socket open until the process that needs that port is about to be exec'd
    shrinks the window from seconds to the fork, and `release` is called per port from `start`. Any
    port still reserved when the engine is stopped is handed back before the release check below, so
    a crashed run cannot strand its own ports either.
    """
    ports, held = {}, {}
    try:
        # Every number handed out here is a per-run figure, whether it reaches a URL, a config file
        # or a Redis address; `norm` needs to know them all to keep a run-scoped value out of parity.
        for name, kind in kinds.items():
            sock = socket.socket(socket.AF_INET,
                                 socket.SOCK_DGRAM if kind == "udp" else socket.SOCK_STREAM)
            if kind == "tcp":
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("127.0.0.1", 0))
            ports[name], held[name] = sock.getsockname()[1], sock
            RUN_PORTS.add(ports[name])
    except OSError:
        release_ports(held)
        raise
    return ports, held


def release_ports(held):
    for name in list(held):
        held.pop(name).close()


# The ports a leg always owns: the API listener, the RTC tcp/udp pair and the webhook sink. `redis`
# joins them only in `isolated` mode, where every leg starts its own broker; in `shared` mode the
# broker's port belongs to the run, so a leg must not claim its release. Named at module level because
# `Engine.__init__` reserves exactly one of these two sets, `Engine.start` releases it in the order the
# processes come up, `Engine.stop` proves those same ports open again, and the selftest grades the two
# against each other.
LEG_PORTS = {"http": "tcp", "tcp": "tcp", "udp": "udp", "sink": "tcp"}
BROKER_PORTS = {"redis": "tcp"}
RESERVED_PORTS = {**BROKER_PORTS, **LEG_PORTS}
# `redis.db` exists on both engines (`protocol-stable/redis/redis.go:37`,
# `crates/lk-config/src/official.rs:557`), so one broker can carry one keyspace per leg.
REDIS_DBS = 16
# How long a `hold` leg waits for the terminal webhooks its own launches still owe before it snapshots
# the sink. The poll that releases the hold reads the *worker's* jsonl, while each engine posts
# `egress_ended` only after it has processed that update, so the two land inside one 0.25 s poll tick of
# each other and a snapshot taken at that tick can fall either side of the delivery. This cap is a
# patience bound on a figure that arrives in tens of milliseconds, not a phase of the run: 20 s is what
# `wait_updates` already grants the same event, and a leg that needs the whole of it did not converge.
TAIL_WAIT_SECONDS = 20
# How a leg whose target is a retry ladder is counted. The oracle's egress client retries a
# `resource_exhausted` refusal (`protocol-stable/rpc/egress_client.go:44-52`) up to `retries = 3` attempts
# (:29-32, :74-76) with a wait of `1s * 2^(attempt-1) * rand[1,2)` between them (:78-79), so the widest
# gap between two witnessed launches is seconds rather than milliseconds. `settle` stops the moment a
# count reaches its target, which for a ladder grades whatever depth had landed at that instant instead of
# the depth the ladder has. The ladder leg therefore waits for the *stream* to stop moving: `LADDER_IDLE`
# is three times the widest gap above (a run that stopped growing for 12 s has finished climbing), and
# `LADDER_CAP` bounds how long a leg waits for a stream that never stops.
LADDER_IDLE = 12.0
LADDER_CAP = 240.0


def refusal_leg_modes(refusals, codes):
    """Which refusal leg the worker's own report entitles this run to grade.

    Two legs read the same refused launches and they cannot both read them: a plain error is unrecoverable,
    so the server gives up after one attempt, while `resource_exhausted` sits on the retryable list and the
    same launch is then witnessed once per attempt. Registering both against one worker would grade the
    one-attempt leg against a count the ladder inflates.

    The names come from the child's advertised `fail` and `fail_code` rather than from the parent's
    environment, and an advertisement that matches neither shape earns neither leg: a worker that ignored
    the status knob would otherwise be recorded as having graded the ladder.
    """
    if not {"participant", "track"} <= set(refusals):
        return ()
    if codes == [""]:
        return ("auto-egress-launch-failure",)
    if codes == ["resource_exhausted"]:
        return ("auto-egress-worker-exhausted",)
    return ()


# The stop leg. The probe worker arms its `EgressHandler` service on any room whose name starts with
# this prefix and takes its answer shape from the rest of the name, so one worker process serves all
# four shapes and no other leg's record can be answered.
STOP_PREFIX = "ae-stop-"
STOP_MODES = ("answer", "error", "exhaust", "silent")
STOP_ROOMS = {mode: STOP_PREFIX + mode for mode in STOP_MODES}
STOP_LEG = "stop-live-egress"
# Patience for one `StopEgress` over the public API. The widest handler ladder either engine can walk
# is three attempts of 3 s / 5 s / 7 s (the pinned generic retry, `psrpc/pkg/middleware/retry.go`), and
# the start path's 10 s floor would need three times that if a side ever applied it here; a socket bound
# below both would file the harness's own giving-up as one engine's answer.
STOP_TIMEOUT = 180


def stop_leg_modes(stop_rooms, modes):
    """Which stop leg the worker's own report entitles this run to grade.

    Same rule as `refusal_leg_modes`: read the child, not the parent's environment. A worker that armed
    no handler, armed a different prefix, or serves only some of the four shapes cannot grade the leg,
    because the leg's claim is about what each server publishes on the handler topic for *every* answer
    a recorder gives -- a partial table would be a leg about three answers filed under a name that says
    four. `stop_rooms` is the set of distinct prefixes every `ready` row claims, so two workers of one
    engine disagreeing about the arm is not a leg either.
    """
    if list(stop_rooms) != [STOP_PREFIX] or sorted(modes or []) != list(STOP_MODES):
        return ()
    return (STOP_LEG,)


# The stream-update leg. The same handler service, the other method on it: the probe arms an
# `UpdateStream` topic on any room whose name starts with this prefix and takes its answer shape from the
# rest of the name. `unregistered` is a shape the stop leg has no analogue for, because it is not an
# answer the worker gives but a topic it never opens -- the state a recorder of an older build leaves a
# server in, and the only one of the four whose body comes from the client rather than the handler.
STREAM_PREFIX = "ae-stream-"
STREAM_MODES = ("answer", "ended", "ended-error", "error", "silent", "unregistered")
# The two whose record is finished before the update is asked about: same handler answers as the live
# `answer`/`error` pair, opposite side of the pinned status switch.
STREAM_TERMINAL_MODES = ("ended", "ended-error")
# The shapes that arm the topic, which are exactly the ones whose handler can be reached. The leg's claim
# covers all six, so a witness that shows five requests and six arms is the one that proves the sixth
# shape was run rather than forgotten.
STREAM_ARMED_MODES = tuple(m for m in STREAM_MODES if m != "unregistered")
STREAM_ROOMS = {mode: STREAM_PREFIX + mode for mode in STREAM_MODES}
STREAM_LEG = "update-stream-on-live-egress"
# The output the leg adds and drops. One url, fixed text, so the `stream_urls` column is a figure about
# what each server reports back rather than about a random host -- and it carries a stream key in the
# position a real rtmp url puts one, which is what the oracle's own log redaction (`redactedStreamUrls`,
# egress.go:323-329) is for. Nothing in the graded bodies may echo it redacted or rewritten.
STREAM_URL = "rtmp://stream.example.invalid/app/ll-secret-0123456789"
# Patience for one `UpdateStream`, for the reason STOP_TIMEOUT carries: the widest ladder either engine
# can walk on a handler method is three attempts, and a bound below that files the harness's impatience as
# one engine's answer. The public call itself carries a stream url, so nothing here can be confused with
# the stop leg's records even when both run in one room block.
STREAM_TIMEOUT = 180


def stream_urls_of(payload):
    """The stream outputs a body reports, as [url, status] pairs, from either wire shape.

    This exists because the leg's first version read `payload["items"][*]["streamResults"]`, which is
    structurally incapable of matching anything this harness records: a public `UpdateStream` answers a bare
    `EgressInfo` with no `items` wrapper at all, and both engines' Twirp JSON spells the field
    `stream_results` (measured on the first round V battery, where every one of the thirteen rows came back
    `[]` on both sides -- a green column carrying no evidence, the same failure class as round IV's
    `race_witnessed` gate). Reading both spellings and both wrappers is what makes the column a measurement;
    the selftest grades this function directly so a future regression shows up as a failed guard rather than
    as a quiet empty list.
    """
    if not isinstance(payload, dict):
        return []
    items = payload.get("items")
    infos = items if isinstance(items, list) else [payload]
    rows = []
    for it in infos:
        if not isinstance(it, dict):
            continue
        for s in it.get("stream_results") or it.get("streamResults") or []:
            if isinstance(s, dict):
                rows.append([s.get("url"), s.get("status")])
    # Structured pairs, not pre-encoded strings: the leg files `[label, pairs]` rows and `compare` puts the
    # whole column through `jsort`, so encoding here would double-wrap the value and make the filed receipt
    # unreadable. Sorted so a recorder that reports its outputs in a different order is not a difference.
    return sorted(rows, key=lambda r: (str(r[0]), str(r[1])))


def stream_leg_modes(stream_rooms, modes):
    """Which stream leg the worker's own report entitles this run to grade.

    Same rule as `stop_leg_modes`, including the reason a partial table is not a leg: the claim is about
    what each server publishes on the handler topic for *every* shape a recorder leaves it with, and three
    shapes filed under a name that says four is a claim about the missing one that nobody tested.
    """
    if list(stream_rooms) != [STREAM_PREFIX] or sorted(modes or []) != list(STREAM_MODES):
        return ()
    return (STREAM_LEG,)


# The write-ordering leg. Both pinned servers register a record *after* their recorder has answered the
# launch (Go `pkg/service/egress.go` `startEgress` calls `s.io.CreateEgress` on the returned info; the
# port's `crates/lk-compat/src/workers/egress.rs` issues its create once its ladder resolves), and the
# create path is the only writer that adds the record to its room's set. So the order those two writes
# land in decides whether a recording is findable from the room it was started in -- and no committed
# leg had a recorder that could report before it answered, because every other leg's update series
# starts after the reply is on the wire. The probe worker arms the ordering on any room whose name
# starts with this prefix and takes the shape from the rest of the name, same discipline as `STOP_PREFIX`.
RACE_PREFIX = "ae-race-"
RACE_MODES = ("pre", "terminal")
RACE_ROOMS = {mode: RACE_PREFIX + mode for mode in RACE_MODES}
RACE_LEG = "update-before-create"
# The four figures the leg reads off the broker for each ordering. Named here so the gate below can
# require all of them rather than merely requiring the column to be non-empty.
RACE_FIGURES = ("hexists-egress", "smembers-room", "hexists-ended", "ended-value")


def race_leg_modes(race_rooms, modes):
    """Which ordering leg the worker's own report entitles this run to grade.

    The rule is the one `stop_leg_modes` states: read the child. A worker that ignores the knob reports
    no modes and cannot grade the leg, and a worker that serves one of the two orderings would file a
    table about one shape under a name that says both.
    """
    if list(race_rooms) != [RACE_PREFIX] or sorted(modes or []) != list(RACE_MODES):
        return ()
    return (RACE_LEG,)


# The legs a full run consists of, in the order `main` runs them. `main` derives both the binaries and the
# keyspace layout from this, and the selftest grades the layout against the same names, so a leg added
# here cannot arrive without a Redis claim filed for it.
WORKER_LEGS = ("rust", "go")
LEG_NAMES = WORKER_LEGS + ("rust-no-worker", "go-no-worker")

# What one full battery files per engine kind, and what the selftest fixtures mirror: twenty-one legs on an
# engine with a worker, three on one without (`create-without-worker`, `reattach-worker` and
# `auto-egress-no-launcher`). Either refusal leg is a twenty-second, and `refusal_leg_modes` lets exactly one
# of them register, so they sit above this floor rather than inside it. The sixteenth is
# `stop-live-egress`, which `stop_leg_modes` registers only for a worker that arms its handler service, the
# seventeenth is `update-before-create`, which `race_leg_modes` registers only for a worker that serves
# both write orderings, the eighteenth is `update-stream-on-live-egress`, which `stream_leg_modes`
# registers only for a worker that arms its update topic and serves all six shapes, the nineteenth is
# `layout-live-egress`, which needs nothing beyond a worker that answers a launch because the method it
# pairs dispatches no RPC to the recorder at all, the twentieth is `subscriber-participant-update`,
# which needs no worker either: it reads frames a signaling join is handed, and launches nothing, and the
# twenty-first is `webhook-event-bodies`, which likewise launches nothing -- it reads the deliveries a
# create, a publish and an empty-timeout finish already put on the wire to the sink every leg shares.
BATTERY_WORKER_LEGS, BATTERY_NO_WORKER_LEGS = 21, 3

# The stalled-sink leg. One webhook for one room is held this long before the sink answers 200, so the
# figure the leg grades is how many POSTs the endpoint received for a single event, which is a count the
# receiver takes rather than a clock the harness reads.
#
# 45 s is not an arbitrary patience: the oracle's webhook client sets no `http.Client.Timeout` at all
# (`protocol-stable/webhook/resource_url_notifier.go:134-135` applies one only when `ClientTimeout > 0`,
# and no caller in the pinned server ever sets it; `go-cleanhttp@v0.5.2/cleanhttp.go:54-58` builds the
# client with a transport and no total), so one attempt outlives any endpoint that merely answers late.
# Anything above the engine's own per-attempt bound is enough to separate the two readings, and 45 clears
# 30 by more than one backoff step so the second attempt lands while the first is still being held.
#
# Held on `egress_ended` rather than on the launch event because it is the last webhook one egress
# produces: nothing queues behind a stall on the terminal event, so the `MaxAge` drops both engines take
# while a delivery is held stay out of what the leg compares and the figure left is the arrival count.
STALL_SECONDS = 45
STALL_ROOM = "ae-stall"
STALL_EVENT = "egress_ended"
STALL_LEG = "stalled-sink-webhook"

# The live-layout leg. `UpdateLayout` is the third control method on the egress service, and the only one
# no committed leg ever asked of a running record: `api-extra-webhooks` calls it once, on a record it had
# already watched reach EGRESS_COMPLETE in a room that was closing, so every body that leg files is the
# answer to a dead id. The live call is what a producer actually makes -- change the layout of the stream
# that is recording right now -- and it reaches four gates the terminal call never opens: the record read
# succeeds, the Go-compatible JSON wrapper is built, the name/metadata limits are checked against the
# *wrapped* size, and the participant is looked up before anything is dispatched.
#
# That last gate decides what the leg can grade. `pkg/service/egress.go:310-314` asks the room service to
# update the participant whose identity is `info.EgressId` -- the recorder's own seat in the room -- and
# `roomservice.go:281-288` refuses anything the store has never heard of. A probe worker that answers a
# launch without joining leaves every shape this leg sends on the far side of that refusal, so the leg
# seats the identity itself and grades the accepted path: what the caller is handed back, what the room
# then holds byte for byte, and what a rejected layout leaves in place.
LAYOUT_ROOM = "ae-layout"
LAYOUT_LEG = "layout-live-egress"
# The publisher this leg seats under the egress identity stays for the whole graded sequence. It is not a
# margin: `UpdateLayout` has no status switch, so the accepted path stays open whether or not the launch
# has already finished, and the seat only has to outlast the calls and the settled reads that follow them.
LAYOUT_PUBLISH_SECONDS = 25
# `pkg/config/config.go:621` leaves `limit.max_metadata_size` at 512 KiB on both engines (the harness
# config template sets no limits block, so this is the figure in force), and the gate Go applies is on
# `json.Marshal(&LayoutMetadata{Layout})` -- the wrapper, not the caller's string. `{"layout":""}` is the
# wrapper at zero content, so a layout of exactly this length marshals to the limit and passes on `<=`
# while one byte more fails.
LAYOUT_METADATA_LIMIT = 512 * 1024
LAYOUT_WRAPPER = len('{"layout":""}')
# The call plan lives here rather than in the leg so that `layout_witnessed` can name the tags it expects
# from the same list the leg drives: a gate that retyped them would grade the order the guard was written
# in and go quiet the day the leg gained a shape. `escaped` is the value whose read-back is the finding --
# six caller bytes become eighteen metadata bytes under Go's default EscapeHTML, and the row the room holds
# afterwards is the only place that shows it. `oversize` is past the wrapper by far enough that a port
# measuring the request body instead of the record it built differs for the wrong reason too, and
# `escaped-oversize` is the shape that passes raw and fails wrapped: 200 KiB of `<` is 200 KiB of caller and
# 1.2 MB of metadata. Both stay under the 10 MiB `limit.max_api_request_body_size` the harness config leaves
# at its default on either engine, so they exercise the metadata gate rather than the transport one.
LAYOUT_CALLS = (
    ("apply", "focus-speaker"),
    ("repeat", "focus-speaker"),
    ("escaped", "<b>&x"),
    ("empty", ""),
    ("boundary-in", "f" * (LAYOUT_METADATA_LIMIT - LAYOUT_WRAPPER)),
    ("boundary-out", "f" * (LAYOUT_METADATA_LIMIT - LAYOUT_WRAPPER + 1)),
    ("oversize", "f" * (600 * 1024)),
    ("escaped-oversize", "<" * (200 * 1024)),
)
LAYOUT_TAGS = tuple(tag for tag, _ in LAYOUT_CALLS)

# The live-subscriber leg. Round VI established what `UpdateLayout` does on both engines -- it hands the
# wrapped layout to the *public* `RoomService.UpdateParticipant` for the recorder's own seat, and that
# service fans the change out to every participant in the room -- but every read the battery made of the
# result was a server-side one: the stored `ParticipantInfo` bytes, the Twirp reply, the egress record.
# What a subscriber is *told* was never on the wire in this harness, so the claim "the update reaches a
# live subscriber the same way on both engines" was carried by inference from the fan-out code path.
#
# The witness below puts an ordinary observing WebSocket connection in the room and reads the frames it
# is handed, decoded from the protobuf rather than through an SDK so that nothing between the server and
# the record is a client's interpretation. It grades `ParticipantInfo.kind_details` (field 18) because
# that is the field whose whole lifecycle is a claim and a token: Go reads it from the grant
# (`participant.go:974 KindDetails: grants.GetKindDetails()`) and puts it on every row it emits, while
# the engine decodes the claim key for type checking and drops it (`lk-compat/src/auth/claims.rs`). A
# field no leg has ever asked for is also the cheapest way to find out whether the frames agree at all.
SUB_LEG = "subscriber-participant-update"
SUB_ROOM = "ae-subscriber"
SUB_SUBJECT = "ae-subject"
SUB_WATCHER = "ae-watcher"
# Mixed spellings on purpose. Go's mapping (`protocol-stable/auth/grants.go:835-843`) upper-cases each
# entry and looks it up in the generated enum table, so `cloud_agent` and `SIMULATION` both land, an
# unknown name is dropped without an error, and duplicates and order survive. `CLOUD_AGENT` is 0, which
# a port that treated the enum's zero value as unset would lose -- and `6` is `NEXT_ID`, the value the
# pinned enum does not have.
SUB_KIND_DETAILS = ("cloud_agent", "SIMULATION", "connector_twilio", "not_a_real_detail",
                    "forwarded", "6", "cloud_agent", "")
# The surfaces the witness reads, in the order a consumer meets them. `subscriber_witnessed` requires
# each one to have produced a row, so a leg that silently read nothing cannot file an agreement.
SUB_SURFACES = ("self-join", "watcher-join-list", "participant-update", "update-reply",
                "get-reply", "list-row")

# The webhook-body leg. Every delivery this harness has ever graded was an egress one: the two stats
# filters in the battery (`run-owned.py`, the `fail_launch` and stall legs) keep rows whose `event` starts
# with `egress`, and `webhook_per_egress`/`webhook_counts` are keyed by egress id, so the room, participant
# and track events the same sink receives have never been compared field by field. That is the half of the
# feature an operator actually consumes -- a customer's endpoint is notified that a participant joined and
# that a track was published, and it reads the body to decide what to do -- and it is the half this
# programme has only inferred from the row builders.
#
# The leg therefore makes one ordinary call sequence -- create a room that carries caller-set figures,
# publish from a browser and let it go, watch the room close on its own departure timeout -- and files every
# delivery that sequence provoked, with the *whole* body normalised the way the graded API rows are
# normalised. Nothing is selected out of the body: an engine that adds a field, drops one, or renames one
# is the finding this leg exists to make, and the only way to find a field nobody thought to ask for is to
# compare all of them.
WEB_LEG = "webhook-event-bodies"
WEB_ROOM = "ae-webhooks"
# Figures the caller sets and the webhook row is meant to serve back. `emptyTimeout` has a second job: it
# is what makes `room_finished` land inside the leg rather than five minutes after it, which is the only
# way the terminal body is graded at all (the engine is shut down at the end of the leg otherwise).
WEB_METADATA = "c368-oo webhook body probe"
WEB_EMPTY_TIMEOUT = 5
# A room that someone joined closes on its *departure* timeout, not its empty one (pinned Go
# `pkg/rtc/room.go:792-801` picks `DepartureTimeout` once `FirstJoinedAt` and `LastLeftAt` are both set),
# and the server default is far longer than a leg may spend waiting. This is the figure that makes
# `room_finished` land inside the leg rather than after the engine is shut down, which is the only way the
# terminal body is graded at all.
WEB_DEPARTURE_TIMEOUT = 3
WEB_MAX_PARTICIPANTS = 4
# The families one create/publish/leave/empty sequence is written to provoke. The gate asks the *oracle*
# to have delivered every one of them -- a run in which the reference server never emitted a family is a
# run where the provocation failed, and there would be nothing to compare against -- and leaves the
# candidate free to file fewer rows, since a missing event is the difference this leg is for.
WEB_EVENTS = ("room_started", "participant_joined", "track_published", "participant_left",
              "room_finished")
# A room's participant count, read while a peer is arriving, is a figure of scheduling: the server takes it
# from a snapshot whose freshness depends on which of its refresh ticks last ran. Both terminal bodies keep
# theirs graded -- `room_started` is emitted before anyone is in the room and `room_finished` after the last
# one left -- so the count is still a compared field where it is a fact rather than a race.
# A departure is not in that list, and this round's measurement is what moved it out rather than an
# assumption about it. The value a `participant_left` body carries is the last publish made before the
# removal, which each engine computes deterministically: pinned Go takes the member out of the roster
# (`room.go:1428`) before it marks the snapshot (`:1457`) and marks nothing on a track event, so its notice
# counts nobody, while the pre-fix Rust engine republished the room from inside the leaver's own teardown and
# announced a member it had just removed. Nine departure samples across publish-seconds 2-14, and write-free
# presence probes showing that member ACTIVE with a live track on both arms at create+8.05 and create+11.07,
# are the evidence; a masked row could not have recorded either of them as a failure.
#
# Round IX made the tuple a function of one config leaf. With `room.enable_full_room_in_webhooks` off, a track
# notice carries `Room{sid, name}` on both arms -- pinned Go `room.go:2045-2054` builds that message by hand, and
# `crates/lk-compat/src/convert/models.rs:321-327` mirrors it -- so there is no occupancy value for the star to
# cover. With the leaf on, Go answers the same notice from `ToProto()`, which is `protoProxy.Get()` and clones a
# snapshot its worker only advances on a five-second cadence (`references/protocol-stable/utils/protoproxy.go:86-90`,
# `:142-160`), while the Rust engine was deriving a live room at emit time. The pair then stops being a scheduling
# figure the leg cannot pin and becomes the answer to "which room did this engine read for this notice" -- a fact
# the cell has to grade, given a leg (`WEB_DWELL_SECONDS` below) that says which side of the cadence it ran on.
# `participant_joined` keeps its star in both branches: both arms read the published snapshot there, so what
# separates them is only when that snapshot last advanced.
WEB_MIDFLIGHT_OFF = ("participant_joined", "track_published")
WEB_MIDFLIGHT_ON = ("participant_joined",)
# WEB_FULL_ROOM) is a server config leaf both arms parse (Go `pkg/config/config.go:275`, Rust
# `crates/lk-config/src/official.rs:691`, both defaulting false), not per-room: the protocol carries no such field,
# so the only way to arm it is the config file this harness already writes. It is armed for a whole run rather than
# for one leg, because a leg that asked the engine to reload its config would be measuring the harness.
WEB_FULL_ROOM = os.environ.get("WEB_FULL_ROOM", "0") == "1"
WEB_MIDFLIGHT = WEB_MIDFLIGHT_ON if WEB_FULL_ROOM else WEB_MIDFLIGHT_OFF
# The second arm of the provocation: how long the leg sits between CreateRoom and the browser joining, which decides
# whether the oracle's snapshot has advanced past its creation seed by the time the track notice is answered. Zero
# is the within-window case; the past-window case is armed above the five-second `roomUpdateInterval` the two engines
# share, and the leg files the wall clock it actually spent rather than the figure it was asked for.
WEB_DWELL_SECONDS = int(os.environ.get("WEB_DWELL_SECONDS", "0"))
# A key set, because it is unioned into `VOLATILE_ITEMS` at the call site: the same spelling the other
# volatile sets in this file use, and the reason the union below reads as one operation.
WEB_ROOM_COUNTS = {"numParticipants", "numPublishers"}
# How long the leg watches the sink, and what it waits for. The window is bounded rather than open because
# an engine that never emits one of these events must produce a receipt that says so at a known cost, not a
# battery that hangs; it is long because the leg now waits for the *whole* sequence, and an arm that is short
# of a family spends all of it looking. `WEB_MIN_SETTLE_SECONDS` is the floor underneath the stability
# samples: the room's own departure timeout is what puts the last event in the sequence, so a sample pair
# taken before that has expired says nothing about whether more is coming.
WEB_SETTLE_SECONDS = 90
WEB_MIN_SETTLE_SECONDS = WEB_DEPARTURE_TIMEOUT + WEB_EMPTY_TIMEOUT + 10


def leg_ports(owns_redis):
    """The port names one leg reserves, releases and proves open again - see `Engine.stop`."""
    return (["redis"] if owns_redis else []) + ["http", "tcp", "udp", "sink"]


def redis_layout(mode, legs, databases=REDIS_DBS):
    """Who runs Redis for which leg, and in which keyspace.

    `isolated` is what every graded paired receipt of this harness has used: one broker process per
    leg, so no two engines can see each other's keys, room docs or PSRPC inbox rows. `shared` keeps one
    broker for the whole run and separates the legs by `redis.db`. It is only sound because the legs run
    sequentially - Redis pub/sub is global across db indexes, so two engines connected at once would
    answer each other's `StartEgress` - and it is graded here so a future parallel runner cannot reach
    this layout by accident.
    """
    assert mode in ("isolated", "shared"), mode
    if mode == "shared" and len(legs) > databases:
        raise AssertionError("shared Redis needs one db index per leg, %d legs > %d databases"
                             % (len(legs), databases))
    return {leg: {"broker": leg if mode == "isolated" else "shared",
                  "owned": mode == "isolated", "db": 0 if mode == "isolated" else index}
            for index, leg in enumerate(legs)}


def _encode(args):
    out = b"*%d\r\n" % len(args)
    for arg in args:
        raw = str(arg).encode()
        out += b"$%d\r\n%s\r\n" % (len(raw), raw)
    return out


class RedisConnection:
    """One persistent RESP connection against 127.0.0.1:`port`, no external client.

    Held open on purpose. The shared broker's `total_connections_received` is the figure the receipt
    files to prove a leg's connections are its own, and a sampler that reconnects every poll would move
    that counter by four per second - so the sampler keeps a single connection and reports how many
    connections it accounts for instead.
    """

    def __init__(self, port, timeout=2.0, on_reconnect=None):
        self.port = port
        self.sock = socket.create_connection(("127.0.0.1", port), timeout=timeout)
        self.reconnects = 0
        self.on_reconnect = on_reconnect

    def commands(self, commands, timeout=2.0):
        """Several commands on this connection, replies in order.

        `SELECT` is connection state, so a keyspace-scoped pair - select a db then flush it - has to
        share a socket. Two separate connections would flush db 0 instead.
        """
        self.sock.settimeout(timeout)
        self.sock.sendall(b"".join(_encode(args) for args in commands))
        return [_read_reply(self.sock) for _ in commands]

    def command(self, *args, timeout=2.0):
        return self.commands([args], timeout=timeout)[0]

    def reset(self):
        """Reconnect after an interruption, counting the connection this adds to the broker."""
        try:
            self.sock.close()
        except OSError:
            pass
        self.sock = socket.create_connection(("127.0.0.1", self.port), timeout=2.0)
        self.reconnects += 1
        if self.on_reconnect is not None:
            self.on_reconnect()

    def close(self):
        try:
            self.sock.close()
        except OSError:
            pass

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        self.close()
        return False


def redis_command(port, *args, timeout=2.0):
    """One inline RESP command over a throwaway connection.

    Used to read `INFO` (the connection figures the receipt files) where the caller has no business
    holding a client slot on the broker. Written against RESP2 because that is what a plain
    `redis-server` answers for a RESP2-shaped request, whatever RESP3 support it has.
    """
    with RedisConnection(port, timeout) as conn:
        return conn.command(*args, timeout=timeout)


def _read_line(sock):
    buf = b""
    while not buf.endswith(b"\r\n"):
        chunk = sock.recv(1)
        if not chunk:
            raise OSError("short read from redis")
        buf += chunk
    return buf[:-2]


def _read_exact(sock, n):
    buf = b""
    while len(buf) < n:
        chunk = sock.recv(n - len(buf))
        if not chunk:
            raise OSError("short read from redis")
        buf += chunk
    return buf


def _read_reply(sock):
    line = _read_line(sock)
    kind, rest = line[:1], line[1:].decode()
    if kind == b"+":
        return rest
    if kind == b"-":
        raise RuntimeError("redis error: " + rest)
    if kind == b":":
        return int(rest)
    if kind == b"$":
        length = int(rest)
        if length < 0:
            return None
        return _read_exact(sock, length + 2)[:-2].decode("utf8", "replace")
    if kind == b"*":
        return [_read_reply(sock) for _ in range(int(rest))]
    raise RuntimeError("unparsed redis reply: %r" % line)


def redis_commands(port, commands, timeout=2.0):
    """Several inline commands on one throwaway connection, replies in order."""
    with RedisConnection(port, timeout) as conn:
        return conn.commands(commands, timeout=timeout)


def redis_info(port, section="clients stats", conn=None):
    """`INFO <section>` as a dict, the two sections the connection figures live in.

    Takes a held connection from the sampler, which is the only caller allowed to occupy a client slot.
    """
    owned = conn is None
    conn = conn or RedisConnection(port)
    try:
        text = conn.command("INFO", *section.split())
    finally:
        if owned:
            conn.close()
    out = {}
    for line in text.splitlines():
        if ":" in line and not line.startswith("#"):
            key, _, value = line.partition(":")
            out[key.strip()] = value.strip()
    return out


class SharedRedis:
    """One throwaway broker for the whole run, on a port this process reserves until it binds it.

    The same discipline as a per-leg Redis: `--save "" --appendonly no`, an ephemeral port held from
    before launch to after bind, and no reuse of a host service. What is different is the lifetime - it
    outlives every engine leg, is flushed per keyspace rather than per process, and is stopped only once
    the last leg has released its own ports. `samples` is the connection series the receipt files, so a
    reader can see the broker was genuinely shared rather than merely named that way.
    """

    def __init__(self, binary, out, databases=REDIS_DBS):
        self.binary = binary
        self.dir = out / "redis-shared"
        self.dir.mkdir(parents=True, exist_ok=False)
        self.databases = databases
        self.ports, self.held = reserve_ports(BROKER_PORTS)
        self.port = self.ports["redis"]
        RUN_PORTS.add(self.port)
        self.proc = None
        self.log = None
        self.samples = []
        self.used = []
        self.stopping = False
        self.thread = None
        self.conn = None
        self.reconnections = []
        self.report = {"port": self.port, "databases": databases, "mode": "shared"}

    def start(self):
        self.release()
        self.log = (self.dir / "redis.log").open("wb")
        self.proc = subprocess.Popen(
            [str(self.binary), "--bind", "127.0.0.1", "--port", str(self.port),
             "--save", "", "--appendonly", "no", "--databases", str(self.databases),
             "--dir", str(self.dir)], stdout=self.log, stderr=subprocess.STDOUT,
            stdin=subprocess.DEVNULL, start_new_session=True)
        deadline = time.monotonic() + 30
        while time.monotonic() < deadline:
            try:
                self.report["connected_clients_at_start"] = int(
                    redis_info(self.port)["connected_clients"])
                break
            except (OSError, KeyError, ValueError):
                time.sleep(.1)
        else:
            raise RuntimeError("deadline: shared redis")
        self.conn = RedisConnection(self.port, on_reconnect=self.reconnections.append)
        self.report["databases"] = int(self.conn.command("CONFIG", "GET", "databases")[1])
        assert self.report["databases"] >= self.databases, (
            "the shared broker carries %d databases, the layout asked for %d"
            % (self.report["databases"], self.databases))
        self.thread = threading.Thread(target=self._sample, daemon=True)
        self.thread.start()

    def release(self):
        held = self.held.pop("redis", None)
        if held is not None:
            held.close()

    def _sample(self):
        # One connection for every poll, held for the whole run: `total_connections_received` is the
        # figure the receipt files per leg, and a reconnect-per-poll sampler would dominate it.
        while not self.stopping:
            try:
                info = redis_info(self.port, conn=self.conn)
                self.samples.append((time.monotonic(), int(info["connected_clients"]),
                                     int(info["total_connections_received"])))
            except (OSError, KeyError, ValueError):
                try:
                    self.conn.reset()
                except OSError:
                    time.sleep(.5)
            time.sleep(.25)

    def take_db(self):
        """Next free keyspace for a leg, flushed so a re-used index starts empty.

        On its own connection: `SELECT` is connection state, and moving the sampler into a leg's db
        would not change what `INFO` reports but would make the polling slot belong to that leg.
        """
        index = len(self.used)
        assert index < self.databases, "shared broker ran out of db indexes"
        redis_commands(self.port, [["SELECT", index], ["FLUSHDB", "ASYNC"]])
        self.used.append(index)
        return index

    def figures(self, started, stopped):
        """What this broker's polling saw while one leg ran.

        `sampler_reconnections` is what the Engine has to remove from its `connections_opened` delta: the
        broker counts the sampler's slot as a client, and the harness knows it was not the leg's. The peak
        comes from the series rather than from the two marks because `connected_clients` is a gauge, so it
        only has a value at the instants the sampler happens to look.
        """
        window = [s for s in self.samples if started <= s[0] <= stopped]
        return {"connected_clients_peak": max((s[1] for s in window), default=0),
                "samples": len(window),
                "sampler_reconnections": sum(1 for t in self.reconnections
                                              if started <= t <= stopped),
                "sampler_held": 1 if self.conn is not None else 0}

    def finish(self):
        self.stopping = True
        if self.thread is not None:
            self.thread.join(timeout=5)
        if self.conn is not None:
            self.report["sampler_reconnections"] = self.conn.reconnects
            # Before the broker goes away, ask it how many keys each keyspace ended with. The legs write
            # room docs, egress records and PSRPC inbox rows and never delete them, so a non-empty db the
            # layout never handed out means a process reached the broker with the wrong `redis.db`.
            commands = [c for i in range(self.databases) for c in ((["SELECT", i], ["DBSIZE"]))]
            try:
                replies = redis_commands(self.port, commands)
                self.report["db_sizes"] = [int(r) for r in replies[1::2]]
            except (OSError, ValueError, RuntimeError) as error:
                self.report["db_sizes"] = "unavailable: " + str(error)
            self.conn.close()
        if self.proc is not None:
            self.proc.send_signal(signal.SIGTERM)
            try:
                self.report["exit"] = self.proc.wait(timeout=45)
            except subprocess.TimeoutExpired:
                os.killpg(self.proc.pid, signal.SIGKILL)
                self.report["exit"] = "KILLED"
        if self.log is not None:
            self.log.close()
        self.release()
        try:
            port_open(self.port)
            self.report["ports_released"] = True
        except OSError as error:
            self.report["ports_released"] = False
            self.report["release_error"] = str(error)
        self.report["samples"] = [[round(t - self.samples[0][0], 2), clients, total]
                                  for t, clients, total in self.samples] if self.samples else []
        self.report["total_connections_received"] = (self.samples[-1][2] if self.samples else 0)
        self.report["peak_connected_clients"] = max((s[1] for s in self.samples), default=0)
        self.report["dbs_handed_out"] = list(self.used)
        return self.report


def port_open(port, udp=False):
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM if udp else socket.SOCK_STREAM) as sock:
        if not udp:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        sock.bind(("127.0.0.1", port))


RUN_PORTS = set()


def mask_run_ports(text):
    """Replace this execution's own ephemeral port numbers, wherever a value carries one.

    Not any `:digits`: only the numbers `reserve_ports` handed to this run, so a port a server
    invented or one from the config still compares whole.
    """
    for port in sorted(RUN_PORTS):
        text = text.replace(":%d" % port, ":<runport>")
    return text


def webhook_room(info, event):
    """The room a delivery speaks about, from whichever of the two shapes its body carries.

    Egress events name it inside `egressInfo.roomName`; room events name it as `room.name`. The stall's
    arming decision and the leg's arrival count both go through here, because if they read different fields
    the leg would compare a count that never filled against a stall that never armed and call the pair
    parity.
    """
    return (info or {}).get("roomName") or ((event or {}).get("room") or {}).get("name")


def raw_room_counts(body):
    """One delivery's room-occupancy fields, read off the body as it arrived: the value, or `"absent"`.

    The graded body stars these two keys on the rows written while a peer was arriving, because which count a
    server publishes is a matter of its refresh cadence. That star is only honest while the receipt can still
    say what it covered: an engine that reports `0` participants and one that never fills the field produce
    the same starred inventory, and they are not the same answer to the question the leg asks.
    """
    room = (body or {}).get("room")
    room = room if isinstance(room, dict) else {}
    return [room.get("numParticipants", "absent"), room.get("numPublishers", "absent")]


def was_held(row):
    """Whether the sink's own wall time for a request matches the patience it was armed with.

    `[room, event, armed_seconds, slept_seconds]`, and two seconds of slack: the handler `time.sleep`s the
    armed figure, so a row that slept a fraction of it is a stall that never happened, and the leg would be
    grading two engines answering a fast endpoint. The slack is for the scheduler, not for the server: this
    is a fact about this harness's own thread, and no engine behaviour can move it.
    """
    return len(row) == 4 and row[3] >= row[2] - 2


def header_names(headers):
    """The fields a delivery carried, as a receiver reads them: sorted and case-folded.

    RFC 9110 §8.3.1 makes field-name comparison case-insensitive, and the two engines differ in exactly
    that non-semantic way: Go's net/http canonicalises what it writes (`Authorization`), the http crate
    stores what the sender handed it (lowercase). diag14 measured both on the wire against the same
    receiver code, which accepted and graded each. Folding the case keeps the *set* of fields graded -
    the part a receiver can act on - without calling a casing difference a divergence.
    """
    return sorted(str(h).lower() for h in (headers or []))


def event_id_shape(body):
    """The delivery's own id as a receiver sees it: its prefix and its length, never its value.

    Both engines stamp a fresh random id on every delivery - the server at `pkg/telemetry/events.go:38`
    (`guid.New("EV_")`), this engine at `crates/lk-compat/src/webhook/mod.rs:613` (`new_sid("EV_")`) - so
    the value belongs to the run the same way a room sid does. What two engines can be asked to agree on
    is that the field is present, carries the protocol's prefix, and has the protocol's length; that is
    what this files, and it is graded rather than merely masked away.
    """
    value = (body or {}).get("id")
    return [value[:3], len(value)] if isinstance(value, str) and value else ["absent", 0]


def store_record_read(port, db, field, key="egress", cap=0):
    """The bytes a hash field holds, losslessly, and how many of them there are.

    `_read_reply` hands bulk strings back as text decoded with `errors="replace"`, which is what every
    existing caller wants for the figures it reads (`ended_egress` holds `roomName|endedAt`, a key list is
    ASCII). A marshalled `EgressInfo` is neither: it is full of high bytes, each of which collapses to one
    U+FFFD, so `len()` of that read is a character count of a mangled message rather than a byte count of
    the record. This reads the length where Redis answers it as an integer (`HSTRLEN`) and the content as
    hex, so the caller walks the bytes the broker actually holds.

    `key` is a parameter because the same argument applies to the participant hash, whose field holds a
    marshalled `ParticipantInfo` full of the same high bytes. `cap` keeps only the first `cap` bytes of the
    content while still reporting the true length, for a field whose whole value is a megabyte of `f`.
    """
    replies = redis_commands(port, [
        ["SELECT", db],
        ["HSTRLEN", key, field],
        ["EVAL", "local v = redis.call('HGET', KEYS[1], ARGV[1]); if not v then return '' end; "
                 "local n = tonumber(ARGV[2]); if n == 0 or n > #v then n = #v end; "
                 "local o = {}; for i = 1, n do o[i] = string.format('%02x', v:byte(i)) end; "
                 "return table.concat(o)", 1, key, field, "%d" % cap]])
    try:
        raw = bytes.fromhex(replies[2] or "")
    except ValueError:
        raw = b""
    return int(replies[1] or 0), raw


def settle_hash_field(port, db, key, field, cap=0, tries=20, step=.1):
    """The field's bytes once two consecutive reads agree, plus whether they ever did.

    A participant update is applied by the room and persisted by the room, and nothing in either source
    says the caller's reply and the store write are the same instant. One read after a successful
    `UpdateLayout` therefore grades whichever engine happened to finish first. This waits for the value to
    stop moving and files the value it settled on, so an engine that never applies a layout is recorded as
    still holding the previous one rather than as disagreeing about timing. `False` says the bytes were
    still moving when this leg stopped looking, which makes the value beside it unreadable as a behaviour
    figure. The number of reads convergence took is deliberately not filed: it is this function's own poll
    grid against each engine's write latency, and a graded column that restates the budget has to be kept
    in step with it forever.
    """
    prev = None
    for _ in range(tries):
        now = store_record_read(port, db, field, key, cap)
        if prev is not None and prev == now:
            return now[0], now[1], True
        prev = now
        time.sleep(step)
    return prev[0], prev[1], False


def pb_fingerprint(raw):
    """The top-level encoding of a protobuf message as (field number, wire type, size) triples.

    Filed instead of values because the values of a stored record are what the harness masks everywhere
    else -- ids, wall clocks, versions -- while the *encoding* is a decision each engine makes on its own.
    prost omits a field it takes for a default and `proto.Marshal` writes one it takes for set, so two
    records whose decoded bodies agree can still be different bytes; a caller that reads the store directly
    (or a consumer on the other side of a transcode) sees that difference even when the API does not. Sizes
    are the figure: a varint that grew a byte is a value that crossed an encoding boundary, and a field
    present on one engine and absent on the other changes the inventory rather than just the length.

    Unpaired fields are sorted, not sequenced: the order a message's fields were written is a property of
    the encoder's struct layout, so grading the sequence would compare layout rather than content -- and
    layout is exactly the thing a port is allowed to get differently.
    """
    out, i, n = [], 0, len(raw)
    try:
        while i < n:
            key, shift = 0, 0
            while True:
                b = raw[i]
                i += 1
                key |= (b & 0x7F) << shift
                shift += 7
                if not b & 0x80:
                    break
            num, wt = key >> 3, key & 7
            if wt == 0:
                start = i
                while True:
                    b = raw[i]
                    i += 1
                    if not b & 0x80:
                        break
                out.append(["%d" % num, "varint", i - start])
            elif wt == 2:
                ln, shift = 0, 0
                while True:
                    b = raw[i]
                    i += 1
                    ln |= (b & 0x7F) << shift
                    shift += 7
                    if not b & 0x80:
                        break
                out.append(["%d" % num, "bytes", ln])
                i += ln
            elif wt == 5:
                out.append(["%d" % num, "fixed32", 4])
                i += 4
            elif wt == 1:
                out.append(["%d" % num, "fixed64", 8])
                i += 8
            else:
                out.append(["%d" % num, "unsupported", 0])
                break
    except (IndexError, ValueError):
        out.append(["truncated-at", str(len(out)), len(raw)])
    return sorted(out)


def pb_bytes_fields(raw):
    """Top-level length-delimited fields of a protobuf message, as (number, declared, available).

    `pb_fingerprint` files the encoding of a record; this hands back the *content* of the fields a caller
    reads, so a layout string can be found inside the `ParticipantInfo` a room holds for its participant
    without hardcoding the field number a later protocol version is free to move. `available` can be
    shorter than `declared` when the read was capped, which is why both are returned: the declared length
    is the figure a caller files, and silently filing a truncated value as the whole one would be worse
    than filing no value at all.
    """
    out, i, n = [], 0, len(raw)
    try:
        while i < n:
            key, shift = 0, 0
            while True:
                b = raw[i]
                i += 1
                key |= (b & 0x7F) << shift
                shift += 7
                if not b & 0x80:
                    break
            num, wt = key >> 3, key & 7
            if wt == 0:
                while raw[i] & 0x80:
                    i += 1
                i += 1
            elif wt == 2:
                ln, shift = 0, 0
                while True:
                    b = raw[i]
                    i += 1
                    ln |= (b & 0x7F) << shift
                    shift += 7
                    if not b & 0x80:
                        break
                out.append((num, ln, raw[i:i + ln]))
                i += ln
            elif wt == 5:
                i += 4
            elif wt == 1:
                i += 8
            else:
                break
    except (IndexError, ValueError):
        out.append((-1, n, b"truncated"))
    return out


def store_figures(engine, rooms):
    """What the broker itself holds for the rooms this run created, as three named figures.

    Straight off the broker, on a throwaway connection so the sampler's held client - and therefore this
    leg's connection series - is untouched. `HKEYS` over `HVALS` because the field names are room names,
    which two engines can be asked to agree on; the values are marshalled protobuf carrying per-run sids.

    Sorted, and that is a measured choice rather than a convenience: with three rooms the broker reports
    this key as a `hashtable`, and the pinned oracle's own sequence moved between two runs of one leg
    (C368-hh diag9/diag10 read `ae-body` first, diag12 read it last), so the reply order belongs to Redis's
    layout and not to either engine. A room appearing or vanishing from the store still differs; a
    reshuffle does not, and the two figures that say whether a read is honest - the encoding that makes the
    order unowned and whether any room changed sid - are graded as filed. `row` sorts the entries too, so
    what is claimed is this run's store contents and nothing about Redis's layout.
    """
    replies = redis_commands(engine.redis_port, [
        ["SELECT", engine.redis_db], ["HKEYS", "rooms"],
        ["OBJECT", "ENCODING", "rooms"]])
    text = lambda v: v.decode() if isinstance(v, bytes) else v
    return [
        ["hkeys-rooms", 200, sorted(text(k) for k in replies[1])],
        ["encoding-rooms", 200, text(replies[2])],
        # Names whose sid moved since the run created them. Empty on a faithful read.
        ["sid-churn", 200, sorted(
            r.get("name") for r in rooms
            if engine.room_sids.get(r.get("name"), r.get("sid")) != r.get("sid"))]]


def jwt_facts(raw, auth):
    """The delivery as a receiver would decide it, in figures that do not move between two engines.

    `raw` is the body exactly as it arrived on the socket: the signature is computed over what was
    *sent*, so a sender that hashed a re-marshalled copy of the event fails here rather than passing
    by accident.
    """
    if auth is None:
        return ["no-authorization-header"]
    if " " in auth:
        # `Authorization: <jwt>` with no scheme is the protocol's shape; a `Bearer ` prefix is a
        # difference a receiver has to special-case, so it is filed as its own figure.
        return ["scheme-prefix", auth.split(" ", 1)[0]]
    parts = auth.split(".")
    if len(parts) != 3:
        return ["not-a-jwt", auth[:12]]

    def b64url(text):
        return base64.urlsafe_b64decode(text + "=" * (-len(text) % 4))

    try:
        header = json.loads(b64url(parts[0]))
        claims = json.loads(b64url(parts[1]))
    except Exception as error:
        return ["undecodable", type(error).__name__]
    signature = hmac.new(SECRET.encode(), (parts[0] + "." + parts[1]).encode(),
                         hashlib.sha256).digest()
    digest = base64.b64encode(hashlib.sha256(raw).digest()).decode()
    lifetime = (claims.get("exp") - claims.get("iat")
                if isinstance(claims.get("exp"), int) and isinstance(claims.get("iat"), int) else None)
    return ["jwt", sorted(header), sorted(claims), claims.get("iss") == KEY,
            claims.get("sha256") == digest, b64url(parts[2]) == signature, lifetime]


def norm(value, keys=VOLATILE):
    import re
    if isinstance(value, str):
        # Ids this run generated, masked by the prefix each engine's own generator writes: `EG_`/`RM_`/
        # `TR_`/`PA_` for egress/room/track/participant, and `EV_` for the per-delivery webhook id
        # (server `pkg/telemetry/events.go:38`, engine `webhook/mod.rs:613`). The prefix survives, so a
        # delivery that stops carrying one, or switches family, still reads as a difference.
        return mask_run_ports(re.sub(r"(EG_|RM_|TR_|PA_|EV_)[A-Za-z0-9]+", r"\1<id>", value))
    if isinstance(value, list):
        return [norm(v, keys) for v in value]
    if isinstance(value, dict):
        return {k: ("*" if k in keys else norm(v, keys)) for k, v in sorted(value.items())}
    return value


RANDOM_ID_KEYS = {"cid", "sdp_cid"}
SSRC_KEYS = {"ssrc", "repair_ssrc"}


def norm_participants(value, transient=()):
    """Strip what a fresh session invents from a participant row, keep what the server decided.

    A publication's codec `cid` is the browser's own msid (a random UUID per session) and its layer
    SSRCs are random too, so those can never compare across two runs of anything. A SSRC still
    reports whether it was recorded at all: a zero stays a literal 0 because "Go binds no repair
    SSRC on the SDP path" (`mediatrack.go:565`) is exactly a zero, and a non-zero collapses to "*".
    Track order inside one participant is not a figure either - pinned Go dispatches each track in
    its own goroutine (`peerconnection.go:1417`), so the array is sorted by its normalised content
    and the multiset is what compares.

    `transient` names keys a particular read cannot date: see `participants_read`.
    """
    if isinstance(value, list):
        return [norm_participants(v, transient) for v in value]
    if isinstance(value, dict):
        out = {}
        for key, val in sorted(value.items()):
            if key in RANDOM_ID_KEYS:
                out[key] = "*" if val else ""
            elif key in SSRC_KEYS:
                out[key] = val if val == 0 else "*"
            elif key in transient:
                out[key] = "*"
            elif key == "tracks" and isinstance(val, list):
                out[key] = sorted(norm_participants(val, transient),
                                  key=lambda t: json.dumps(t, sort_keys=True))
            else:
                out[key] = norm_participants(val, transient)
        return out
    return value


def participants_read(transient=()):
    """The `deep` hook for a ListParticipants read, with the keys that read cannot date.

    A read taken once the publishing session has closed cannot date the mute transition: the
    server flips a publication's `muted` when it next notices the media stopped, which races the
    read itself. Both engines do it, and the pinned oracle disagrees with itself run to run - the
    SPEC-0077 C368-k receipts record Go at `muted: true` then `false` for the same SDK legs across
    two consecutive launches, with Rust showing the opposite pair. So the post-session read files
    `muted` as "*" and the identity fields it *can* date (`mime_type`, `codecs`, `mid`, layers) stay
    graded there, while the read taken while the publisher was still connected keeps `muted` whole -
    after waiting out the mute window that opens when a publication is listed and closes when the
    server first sees its media, so that read dates a steady state rather than a race.
    """
    return lambda rows: norm_participants(rows, transient)


# The keys one read cannot date: a read taken once the publishing session has closed sees the mute
# transition whenever the server happens to notice the media stopped, which the read itself races.
POST_SESSION_TRANSIENT = ("muted",)
# ... and the empty counterpart for the read taken while the publisher is still connected: the mute
# window above is waited out before that read is taken, so nothing in its row is undateable. Both are
# named so the graded fixture builds its rows through the same masks the real reads do: a mask widened
# on one read must reach the guards, not just the legs.
LIVE_SESSION_TRANSIENT = ()


# ---------- recorded artifacts --------------------------------------------
# The Ogg CRC-32 is the 0x04c11db7 polynomial with a zero init, no reflection and no final xor,
# which is not the zlib CRC every language already ships, so the table is built here.
OGG_CRC_TABLE = []
for _i in range(256):
    _r = _i << 24
    for _ in range(8):
        _r = ((_r << 1) ^ 0x04C11DB7) if _r & 0x80000000 else (_r << 1)
        _r &= 0xFFFFFFFF
    OGG_CRC_TABLE.append(_r)


def ogg_crc(data):
    crc = 0
    for byte in data:
        crc = ((crc << 8) & 0xFFFFFFFF) ^ OGG_CRC_TABLE[((crc >> 24) ^ byte) & 0xFF]
    return crc


def ogg_container(raw):
    """Structural facts of one Ogg bitstream, read back off the disk the recorder wrote.

    This walks every page and checks what a container check can check without a decoder: the capture
    pattern, header version, the BOS/EOS flags, one serial for the whole stream, contiguous page
    sequence numbers, each page's own CRC recomputed with its checksum field zeroed, the segment table
    adding up to the bytes the page carries, granulepos never going backwards, and the OpusHead packet
    decoded field by field. It says nothing about whether the audio inside is intelligible: this host
    has no Opus decoder, so no decoded-sample, RMS or tone assertion is made anywhere in this slot.
    """
    off, pages, serial, packets, carry = 0, [], None, [], b""
    problems = []
    while off < len(raw):
        if raw[off:off + 4] != b"OggS":
            problems.append("capture_pattern")
            break
        if off + 27 > len(raw):
            problems.append("truncated_header")
            break
        version = raw[off + 4]
        flags = raw[off + 5]
        granule = struct.unpack_from("<q", raw, off + 6)[0]
        page_serial = struct.unpack_from("<I", raw, off + 14)[0]
        seq = struct.unpack_from("<I", raw, off + 18)[0]
        stored = struct.unpack_from("<I", raw, off + 22)[0]
        seg_count = raw[off + 26]
        segs = raw[off + 27:off + 27 + seg_count]
        if len(segs) != seg_count:
            problems.append("segment_table")
            break
        body_at = off + 27 + seg_count
        body = raw[body_at:body_at + sum(segs)]
        if len(body) != sum(segs):
            problems.append("short_body")
            break
        check = bytearray(raw[off:body_at + len(body)])
        check[22:26] = b"\x00\x00\x00\x00"
        pages.append({"seq": seq, "granule": granule, "flags": flags, "version": version,
                      "serial": page_serial, "segments": segs, "crc_ok": ogg_crc(bytes(check)) == stored})
        serial = page_serial if serial is None else serial
        if serial != page_serial:
            problems.append("serial_changed")
        pos = 0
        for seg in segs:
            if seg < 255:
                packets.append(carry + body[pos:pos + seg])
                carry = b""
                pos += seg
            else:
                carry += body[pos:pos + 255]
                pos += 255
        off = body_at + len(body)
    head = next((p for p in packets if p[:8] == b"OpusHead"), None)
    opus_head = None
    if head is not None and len(head) >= 19:
        opus_head = {"version": head[8], "channels": head[9],
                     "pre_skip": struct.unpack_from("<H", head, 10)[0],
                     "input_sample_rate": struct.unpack_from("<I", head, 12)[0],
                     "output_gain": struct.unpack_from("<h", head, 16)[0],
                     "mapping_family": head[18]}
    audio = [p for p in packets if p[:8] not in (b"OpusHead", b"OpusTags")]
    return {"bytes": len(raw), "pages": len(pages), "complete": not problems,
            "problems": problems, "version_zero": bool(pages) and all(p["version"] == 0 for p in pages),
            "bos": any(p["flags"] & 0x02 for p in pages),
            "eos": any(p["flags"] & 0x04 for p in pages),
            "serial": serial, "seq_contiguous": [p["seq"] for p in pages] == list(range(len(pages))),
            "all_crc_match": bool(pages) and all(p["crc_ok"] for p in pages),
            "granule_monotonic": all(pages[i]["granule"] <= pages[i + 1]["granule"]
                                     for i in range(len(pages) - 1)),
            "granule_last": pages[-1]["granule"] if pages else None,
            "packets": len(packets), "audio_packets": len(audio), "opus_head": opus_head,
            "header_first": (len(pages) >= 2 and len(packets) >= 2
                             and pages[0]["flags"] == 2 and pages[1]["flags"] == 0
                             and pages[0]["granule"] == pages[1]["granule"] == 0
                             and pages[0]["segments"] == bytes([19])
                             and pages[1]["segments"] == bytes([16])
                             and packets[0][:8] == b"OpusHead"
                             and packets[1] == b"OpusTags" + bytes(8))}


def published_audio_packets(publishes):
    """What the leg's own publisher says it sent, in audio packets, or `None`.

    The publisher's stats rows are the only sighting of what left the client, so they are the denominator
    the recording leg measures itself against. Each row is a snapshot of a cumulative counter rather than a
    delta, so the largest single session total is the figure - summing the rows would count the same packet
    once per poll.
    """
    totals = []
    for entry in publishes or []:
        for row in entry.get("legs") or []:
            audio = sum(rep.get("packetsSent") or 0 for rep in row.get("reports") or []
                        if rep.get("kind") == "audio")
            if audio:
                totals.append(audio)
    return max(totals) if totals else None


def record_shape(artifacts, joined, failures, store, webhook, sent=None):
    """One recording leg reduced to figures two engines can be held to the same line on.

    Anything a recording legitimately varies - packet counts, byte totals, exact page counts - is
    filed as a threshold or an internal-consistency check rather than a number, because a recording
    of nine seconds of live audio is not supposed to weigh the same twice. What *is* held equal is
    structural: the container either parses or it does not, and the `file_results` the public read
    reports either carry the artifact's own name, size and duration or they do not.

    `sent` is the audio packet total the leg's own publisher reported sending, which is what turns
    "a file with valid pages in it" into "a recording of the media this session published".
    """
    rows = []
    for art in artifacts:
        container = art.get("container") or {}
        head = container.get("opus_head") or {}
        reported = art.get("opus_samples") or 0
        pre_skip = head.get("pre_skip") or 0
        # The wall clock the parsed packets actually arrived across, which is what the sample total
        # claimed below has to agree with.
        window = (((art.get("last_packet_at") or 0) - (art.get("first_packet_at") or 0)) / 1e9)
        rows.append({
            "filename": art.get("filename"), "mime": art.get("mime"), "kind": art.get("kind"),
            "complete": container.get("complete"), "bos": container.get("bos"),
            "eos": container.get("eos"),
            "seq_contiguous": container.get("seq_contiguous"),
            "all_crc_match": container.get("all_crc_match"),
            "granule_monotonic": container.get("granule_monotonic"),
            "header_first": container.get("header_first"),
            "opus_head": head or None,
            "pages_match_writer": container.get("pages") == art.get("ogg_pages"),
            "packets_match_writer": container.get("packets") == art.get("ogg_packets"),
            "size_matches_disk": container.get("bytes") == art.get("size") and bool(art.get("size")),
            # The granule rule the writer uses: the last page counts the samples the stream carries
            # plus the pre-skip. Checked against the writer's own sample total, never against a
            # cross-engine constant.
            "granule_carries_samples": container.get("granule_last") == reported + pre_skip,
            "serial_is_ssrc": art.get("serial_is_ssrc"),
            "closed_clean": not art.get("close_error"),
            "no_bad_toc": (art.get("bad_toc") or 0) == 0,
            "no_seq_gaps": (art.get("seq_gaps") or 0) == 0,
            "at_least_two_seconds": reported >= 2 * 48000,
            # The sample total the TOC table produced cannot outrun the clock its own packets arrived
            # across. A table that double-counts frames - the code-1 form read as two packets, or a
            # code-2 length taken as samples - inflates the duration past the wall clock without
            # touching the container's internal arithmetic, so this is the only figure that sees it.
            # One-sided on purpose, and this round's first draft was not: measured against a two-second
            # bound in both directions the term refused every recording leg on this host, because the
            # SDK publisher paces its encoder slower than the nominal 50 frames/s - the run this slot
            # files recorded 485 packets across a 21.7 s arrival window while its own publisher had sent
            # 498. Thin media is a property of what was published, not of what was forwarded, so the
            # deficit belongs to `forwarded_matches_published` and the inflation stays here.
            "media_within_clock": window > 0 and reported / 48000 <= window + 2.0,
            # The other half of "real media": what the recorder received has to account for what the
            # session published. Ten percent of slack covers the close of a session, where the publisher
            # has stopped while the recorder is still draining a socket, and nothing more - a leg that
            # received half of what was sent is a leg that recorded something else.
            "forwarded_matches_published": not sent or art.get("packets", 0) >= 0.9 * sent,
            # A stream may mix mono and stereo frames, but it may not declare fewer channels than the
            # frames it carries: that is the one header error a player turns into garbage.
            "channels_hold_frames": (head.get("channels") or 0) >= 2 or not art.get("stereo_packets"),
            "channels_valid": head.get("channels") in (1, 2),
            # Every duration came out of the TOC, so none of them was guessed from the clock.
            "timed_by_toc": (art.get("code2_packets") or 0) == 0,
            # The recorder filed which TOC bytes it saw, so a framing neither engine has produced
            # before cannot arrive without a name.
            "framing_named": bool(art.get("framing")),
        })
    return {"joined": joined, "failures": sorted(failures), "artifacts": rows,
            "artifact_count": len(rows), "store": jsort(store or []),
            # The terminal webhook is the third path an artifact can be lost on: the store may keep
            # `file_results` and the event builder still drop it.
            "webhook": jsort(webhook or [])}


def recording_column_paths(store, webhook):
    """What the recording column must still carry for the two read-back paths it was built from.

    `record_shape` is where an artifact's store read and terminal webhook enter the graded matrix, so a
    builder that filed an empty list for either would make an artifact lost on the way out invisible -
    and the fixtures that compare columns would not notice, because they hand the comparison a finished
    column rather than calling the builder. Calling it here with the shapes a real leg produces is what
    keeps those two paths graded.
    """
    column = record_shape([], joined=True, failures=[], store=store, webhook=webhook)
    return {"store_kept": column["store"] == jsort(store or []),
            "webhook_kept": column["webhook"] == jsort(webhook or []),
            # An artifact list of nothing has to read as nothing, which is the same judgement the
            # vacuity gate makes about a leg that wrote no file.
            "empty_artifact_window_counts_as_empty": column["artifact_count"] == 0
                                                     and column["artifacts"] == []}


def webhook_files_shape(files):
    """One webhook event's `file_results`, reduced the same way `file_results_shape` reduces a read."""
    if files is None:
        return None
    entries = files if isinstance(files, list) else []
    return {"entries": len(entries),
            "keys": sorted({k for f in entries if isinstance(f, dict) for k in f}),
            "positives": sorted({k for f in entries if isinstance(f, dict) for k, v in f.items()
                                 if v not in (None, "", 0, "0")})}


def recording_files_match(payload, artifacts):
    """Check raw protobuf file results against this recording before comparing engines."""
    files = (payload or {}).get("fileResults") or (payload or {}).get("file_results") or []
    if not artifacts or len(files) != len(artifacts):
        return False
    # The worker clocks Opus at 48 kHz. Its sample count and size are independently
    # checked against the final Ogg granule and the file read from disk in record_shape.
    expected = sorted((a["filename"], str(a["opus_samples"] * 1_000_000_000 // 48_000),
                       str(a["size"])) for a in artifacts)
    if not all(isinstance(f, dict) and isinstance(f.get("filename"), str) for f in files):
        return False
    return sorted((f["filename"], str(f.get("duration")), str(f.get("size")))
                  for f in files) == expected


def file_results_shape(payload, artifacts):
    """What the public single-egress read says about the files this recording wrote, keys and positivity.

    The numbers themselves vary with the media, so this files which fields the store kept and whether
    each one carries a value, plus whether the name matches the artifact on disk. An engine that
    writes a real `file_results` into its store and then drops it on the way out shows up here as
    `present: false` while the oracle shows `entries: 1` with every field positive.
    """
    files = (payload or {}).get("fileResults") or (payload or {}).get("file_results") or []
    names = {a.get("filename") for a in artifacts}
    out = {"present": bool(files), "entries": len(files),
           "keys": sorted({k for f in files for k in f}),
           "positives": sorted({k for f in files for k, v in f.items()
                                if v not in (None, "", 0, "0")}),
           "names_known": bool(files) and all(
               (f.get("filename") or f.get("Filename")) in names for f in files)}
    return out


# Columns that cannot be compared as published, named exactly once with the reason and the figure
# that is graded instead. Equality is still tried first: a named pair reads `same` when its rows
# agree and only falls to `excluded` when they do not, so a declaration can never turn a difference
# into a pass silently -- the status rule allows no other column to be set aside, the pairs that
# needed the exemption are filed with the columns graded in their place, and an entry that stops
# being present in the matrix at all fails the run.
NON_COMPARABLE = {
    ("recorder-active-recording", "api"):
        "both engines carry NumPublishers into the stored room doc at the same nominal instant -- the "
        "first construction-anchored 5 s boundary at least a window after the flip, which is "
        "CreateRoom+10000 ms in the filed `detail.recorder_timeline` and the only creation+5k instant "
        "either engine's 0-to-1 sample interval can be attributed to once the hop from that boundary "
        "to the durable write is allowed for -- while these rows are sampled at offsets from the first "
        "observed publication, so the sample nearest the boundary lands a few milliseconds on either "
        "side of it and may read either value: two runs of one engine image, filed in "
        "server/evidence/2026-12-13/spec0077-368ca-stored-room-published-snapshot, put it 45 ms past "
        "the boundary reading 1 and 3 ms past reading 0. The graded substitutes are the filed "
        "`detail.recorder_series` with that boundary arithmetic and the compared "
        "`detail.recorder_converged`",
}

# A known functional difference between the two engines, named per side and per leg: the figure the
# divergent engine actually reaches, the extra whole launches that explains it, and the round that
# owns the fix. Unlike NON_COMPARABLE this never hides a column - every column of a divergent leg is
# still compared, and a column may only read `divergent` when its difference is *exactly* the extra
# rows this declaration allows (same distinct row shapes, higher multiplicity on the named side
# only). Any other shape reads `DIFF`, and a declaration that stops being exercised fails the run.
#
# Empty on the delivered tree, and it has to stay that way. The one shape this rule was written for -
# the same-identity SDK rejoin launching extra participant/track pairs on Rust - was real, and C368-l
# found and fixed it: the room scored the publisher's silent video up-track from a window that held no
# stats at all, so `Scorer::update` dropped it to LOST, the SDK's `lostQualityTimeout` fired a full
# reconnect ten seconds later, and the republish arrived as a new participant sid that legitimately
# launched its own pair. See `crates/rtc-media/src/quality.rs` and this round's evidence.
DIVERGENCE = {}

# The kinds that carry a launch, used where a leg's `delta` is graded kind by kind.
COUNT_KINDS = ("participant", "track")


def expectation_ok(row):
    """One rule for both a leg's `match` and the run's `expectations_met`, so they cannot drift.

    Every kind is exact against `expect_self`: the oracle figure is both the floor and the ceiling.
    """
    if row.get("track_ids_match") is False:
        return False
    target = row.get("expect_self") or row.get("expect") or {}
    for kind, want in target.items():
        if row["delta"].get(kind, want) != want:
            return False
    return True


def divergence(engine, leg_name):
    return DIVERGENCE.get((engine, leg_name))


def _only_extra_rows(low, high, allowed):
    """True when `high` is `low` plus `allowed` duplicates of rows both sides already report.

    Ids are normalised away before this runs, so an extra launch is indistinguishable in *shape*
    from the launch it mirrors: that is exactly the signature allowed here. A new or missing row
    shape means the two engines disagree on something the declaration does not cover.
    """
    from collections import Counter
    cl, ch = Counter(low), Counter(high)
    if set(cl) != set(ch) or sum(ch.values()) - sum(cl.values()) != allowed:
        return False
    return all(ch[key] >= cl[key] for key in cl)


def divergence_explained(field, oracle, divergent, decl, launches):
    """Grade one column against `decl` rather than against equality.

    Nothing is exempted: the two sides must still agree on every row shape, every status and every
    non-list payload figure, and the divergent side may hold *exactly* the extra whole launches the
    declaration allows - no more, no fewer. Witness-row columns are scaled by the oracle's own
    per-launch cadence (the probe worker writes two `CreateEgress` and an ACTIVE plus a COMPLETE
    `UpdateEgress` per launch), so the shape of the difference is verified, not waved away.
    """
    extra = sum(decl["extra"].values())
    if field == "entered":
        if set(oracle) != set(divergent):
            return False
        return all(_only_extra_rows(oracle[k], divergent[k], decl["extra"].get(k, 0))
                   for k in oracle)
    if field == "listings":
        if set(oracle) != set(divergent):
            return False
        gained = 0
        for key in oracle:
            a, b = oracle[key], divergent[key]
            if a["status"] != b["status"] or a["rest"] != b["rest"]:
                return False
            if (a["items"] is None) != (b["items"] is None):
                return False
            if a["items"] is None:
                if a["count"] != b["count"]:
                    return False
                continue
            # One extra whole launch contributes one row to a read that lists the declared kinds,
            # and nothing to a read that held nothing: an `active:true` listing taken after every
            # recording ended is empty on both engines, and pretending it gained a row would grade
            # the declaration against a figure the oracle never produced. Which keys did gain is
            # still pinned - the total is exactly `extra` per reporting read, and `_only_extra_rows`
            # checks the shape of every gained row.
            allow = 0 if not a["items"] else extra
            if not _only_extra_rows(a["items"], b["items"], allow):
                return False
            if a["count"] != (b["count"] or 0) - allow:
                return False
            gained += allow
        return gained > 0
    if field in ("io_create", "io_update"):
        if not launches or len(oracle) % launches:
            return False
        return _only_extra_rows(oracle, divergent, extra * (len(oracle) // launches))
    if field in ("list_by_id", "webhook_per_egress", "webhook_counts"):
        return _only_extra_rows(oracle, divergent, extra)
    return False


EGRESS_ARMS = ("egress", "replay", "roomComposite", "web", "participant",
               "trackComposite", "track")
EGRESS_VALUE_KEYS = ("startedAt", "endedAt", "updatedAt", "createdAt", "details", "location",
                     "manifestLocation", "backupStorageUsed", "scheduleInfo", "traceId", "nodeId",
                     "error", "errorCode", "sourceType", "retryCount", "roomId", "roomName",
                     "status")


def present(value):
    return value not in (None, "", 0, "0", [], {}, False)


def retain_row(row, sizes=None):
    """One stored/carried EgressInfo reduced to what it keeps and the class of each value.

    The graded listing columns mask per-run values by key name, so a field whose value one
    engine rebuilds and the other preserves, or whose unit one side changes, compares `same`
    there. This keeps the key set, which fields carry a value at all, and a magnitude class
    (digit count for an int64-like value, else the literal type) instead of the value itself.
    """
    if not isinstance(row, dict):
        return None
    out = {"keys": sorted(row), "arms": [a for a in EGRESS_ARMS if a in row],
           "present": sorted(k for k in EGRESS_VALUE_KEYS if present(row.get(k)))}
    digits = {}
    for k in EGRESS_VALUE_KEYS:
        v = row.get(k)
        if isinstance(v, bool):
            digits[k] = "bool"
        elif isinstance(v, (int,)) or (isinstance(v, str) and v.isdigit()):
            digits[k] = len(str(v))
        elif v is None:
            pass
        else:
            digits[k] = type(v).__name__
    out["classes"] = digits
    files = row.get("fileResults") or row.get("file_results") or []
    out["files"] = [sorted(f) if isinstance(f, dict) else None for f in files]
    out["file_classes"] = [{k: (len(str(v)) if str(v).isdigit() else type(v).__name__)
                            for k, v in sorted((f or {}).items())
                            if k in ("filename", "startedAt", "endedAt", "duration", "size",
                                     "location", "tracks", "sid", "uploader")}
                           for f in files]
    # The byte count of two separately encoded recordings can cross a
    # decimal boundary. Require exact agreement with each local file.
    for f, classes in zip(files, out["file_classes"]):
        if sizes and isinstance(f, dict) and f.get("filename") in sizes:
            if str(f.get("size")) != str(sizes[f["filename"]]):
                raise ValueError("egress result size disagrees with the recorded file")
            classes["size"] = "verified-bytes"
    for arm in out["arms"]:
        body = row.get(arm)
        out["arm_keys"] = sorted(body) if isinstance(body, dict) else None
    return out


def retain_facts(ids, rows, mid_raw, end_raw, events, sizes=None):
    """Per egress: what the store keeps at each stage, and what each event carries."""
    out = []
    for ordinal in range(len(ids)):
        mid = (mid_raw[ordinal] or {}).get("items") if ordinal < len(mid_raw) else None
        end = (end_raw[ordinal] or {}).get("items") if ordinal < len(end_raw) else None
        mine = [e for e in events if e.get("egress_id") == ids[ordinal]]
        carried = [{"event": str(e.get("event")), "status": str(e.get("status")),
                    "info": retain_row(e.get("info"), sizes)} for e in mine]
        carried.sort(key=lambda x: (x["event"], str(x["status"])))
        m, r = retain_row((mid or [None])[0], sizes), retain_row((end or [None])[0], sizes)
        entry = {"mid": m, "end": r, "events": carried}
        if r and m:
            # The launch-time identity must survive the worker's terminal whole-record replace.
            entry["identity_held"] = all(m["classes"].get(k) == r["classes"].get(k)
                                         for k in ("startedAt", "status")) and m["arms"] == r["arms"]
            entry["keys_kept"] = sorted(set(m["keys"]) & set(r["keys"]))
            entry["keys_gained"] = sorted(set(r["keys"]) - set(m["keys"]))
            entry["keys_lost"] = sorted(set(m["keys"]) - set(r["keys"]))
        if r:
            # What the store holds and what the event announces are the same object upstream.
            entry["store_vs_event_keys"] = [sorted(set(r["keys"]) ^ set(c["info"]["keys"]))
                                            for c in entry["events"] if c["info"]]
        out.append(entry)
    return out


class LocalBinding(socketserver.BaseRequestHandler):
    """Reply to loopback ICE gathering with the actual UDP source address."""
    def handle(self):
        packet, sock = self.request
        if len(packet) < 20 or packet[:2] != b"\x00\x01" or packet[4:8] != bytes.fromhex("2112a442"):
            return
        ip, port = self.client_address
        if not ip.startswith("127."):
            return
        mapped = int.from_bytes(socket.inet_aton(ip), "big") ^ 0x2112A442
        attr = struct.pack("!HHHHI", 0x20, 8, 1, port ^ 0x2112, mapped)
        sock.sendto(struct.pack("!HH", 0x101, len(attr)) + packet[4:20] + attr, self.client_address)


class Engine:
    """One server process plus its worker, webhook sink and witness, and its Redis either owned
    (`isolated`, the default every graded receipt so far used) or shared with the run (`shared`)."""

    def __init__(self, name, binary, worker, redis_binary, out, node_bin, with_worker=True,
                 publish_seconds=12, shared=None):
        self.name = name
        self.binary = binary
        self.worker = worker
        self.sdk_video_sources = {}
        self.redis_binary = redis_binary
        self.shared = shared
        self.owns_redis = shared is None
        self.out = out
        self.node_bin = node_bin
        self.publish_seconds = publish_seconds
        self.dir = out / name
        self.dir.mkdir(parents=True, exist_ok=False)
        self.ports, self.held = reserve_ports(
            RESERVED_PORTS if self.owns_redis else LEG_PORTS)
        (self.redis_port, self.http_port, self.tcp_port, self.udp_port,
         self.sink_port) = ((shared.port if shared else self.ports["redis"]),
                            *(self.ports[n] for n in ("http", "tcp", "udp", "sink")))
        self.redis_db = shared.take_db() if shared else 0
        # Room name to the sid this run's CreateRoom handed back. `list_rooms` compares against it
        # because a Redis hash only moves a field by deleting and re-adding it, and a re-added room
        # could be a rewritten record rather than the same one.
        self.room_sids = {}
        # The keyspace this leg's processes must agree on: the server through `redis.db`, the worker
        # through `WORKER_REDIS_DB`. Both come from `redis_layout`, never from the leg.
        self.redis_conn = None
        self.redis_mark0 = None
        self.leg_time = None
        self.procs = []
        self.events = []
        # The origin every sink row stamps itself against. A delivery's arrival time is not a graded column -- no
        # leg compares two engines' clocks, and a monotonic figure from one process means nothing in the other -- but
        # round IX's cell is defined by which side of the engines' shared five-second snapshot cadence a notice fell
        # on, and a receipt that files the bodies without the clock cannot say whether it measured a difference or
        # an interleaving.
        self.t0 = time.monotonic()
        self.started_ms = time.time_ns() // 1_000_000
        # The stall the armed leg is owed, as [room, event, seconds], and what the sink actually held:
        # one row per consumed stall, filed by the handler thread with the wall time it slept. Kept out
        # of `events` so no graded column changes shape for the legs that never arm one.
        self.stall = None
        self.stall_log = []
        self.with_worker = with_worker
        self.sink = None
        self.lock = threading.Lock()
        self.report = {"engine": name, "ports": {"http": self.http_port,
                                                 "redis": self.redis_port},
                       "legs": [], "with_worker": with_worker}
        self.worker_path = self.dir / "worker.jsonl"
        self.stun = socketserver.UDPServer(("127.0.0.1", 0), LocalBinding)
        self.stun_thread = threading.Thread(target=self.stun.serve_forever, daemon=True)
        config = {
            "port": self.http_port, "bind_addresses": ["127.0.0.1"],
            "keys": {KEY: SECRET},
            "redis": {"address": f"127.0.0.1:{self.redis_port}", "db": self.redis_db},
            "rtc": {"tcp_port": self.tcp_port, "udp_port": self.udp_port,
                    # Empty STUN settings make both servers advertise public
                    # defaults to the recorder. Keep all gathering on loopback.
                    "stun_servers": [f"127.0.0.1:{self.stun.server_address[1]}"],
                    "node_ip": "127.0.0.1", "use_external_ip": False,
                    "enable_loopback_candidate": True, "ips": {"includes": ["127.0.0.1/32"]}},
            "turn": {"enabled": False},
            "room": {"auto_create": True, "room_configurations": {"record": {"egress": RECORDING}},
                     # Written as a value rather than omitted, because this round's cell is defined by it: a receipt
                     # that says "the track notice counted differently" has to be able to say which config the two
                     # engines read, and one file both arms parse is the only place that leaf lives.
                     "enable_full_room_in_webhooks": WEB_FULL_ROOM},
            "webhook": {"api_key": KEY, "urls": [f"http://127.0.0.1:{self.sink_port}/egress"]},
            "logging": {"level": "info"},
        }
        self.config_path = self.dir / "main.json"
        self.config_path.write_text(json.dumps(config))
        self.env = {k: v for k, v in os.environ.items() if not k.startswith("LIVEKIT_")}
        # The worker's own knobs. `WORKER_UPDATE`/`WORKER_CREATE` default to the figures every sealed
        # receipt in this programme ran on; `WORKER_FAIL` defaults to nothing because a worker that
        # refuses is what the `auto-egress-launch-failure` leg needs, and a run-level refusal would stop
        # the normal legs from launching anything. That leg registers only when the knob is set, and the
        # receipt records it as not run otherwise (see `run_engine`). `WORKER_FAIL_CODE` names the status
        # a refusing worker answers with, which decides *which* of the two refusal legs the run is
        # entitled to grade: an unset one is a plain error the server gives up on after a single attempt,
        # `resource_exhausted` is the retryable answer that makes it walk its ladder. Both are read back
        # off the child's `ready` row rather than trusted from here.
        self.env.update(WORKER_UPDATE=os.environ.get("WORKER_UPDATE", "complete"),
                        WORKER_CREATE=os.environ.get("WORKER_CREATE", "1"),
                        WORKER_FAIL=os.environ.get("WORKER_FAIL", ""),
                        WORKER_FAIL_CODE=os.environ.get("WORKER_FAIL_CODE", ""),
                        WORKER_HOLD_FILE=str(self.dir / "hold"),
                        WORKER_REDIS_DB=str(self.redis_db))
        # The recording worker writes its artifacts under this directory and reports the same paths in
        # its witnesses, which is how `record_facts` reads them back below.
        self.record_dir = self.dir / "record"
        self.record_dir.mkdir()
        self.env.update(WORKER_URL="http://127.0.0.1:%d" % self.http_port, WORKER_KEY=KEY,
                        WORKER_SECRET=SECRET, WORKER_OUTPUT_DIR=str(self.record_dir),
                        WORKER_RECORD_ROOM=RECORD_PREFIX, WORKER_RECORD_KIND="participant",
                        WORKER_RECORD_SECONDS=str(RECORD_SECONDS))
        # The handler-service arming. On by default so the graded battery -- not just a special
        # invocation -- is the one that stops a live record; a run that sets it to something else
        # (or to empty) reports the leg as not run rather than grading it against a worker that
        # answers nothing.
        self.env.update(WORKER_STOP_ROOM=os.environ.get("WORKER_STOP_ROOM", STOP_PREFIX))
        # Same discipline for the write ordering: armed by default so the graded battery is the one that
        # races its own create, and a run that overrides it reports the leg as not run instead of grading
        # the ordering against a worker that never forced it.
        self.env.update(WORKER_RACE_ROOM=os.environ.get("WORKER_RACE_ROOM", RACE_PREFIX))
        # And the same for the second handler method: armed by default so the graded battery is the one
        # that drives an update against a live record, and an override reports the leg as not run.
        self.env.update(WORKER_STREAM_ROOM=os.environ.get("WORKER_STREAM_ROOM", STREAM_PREFIX))

    # ---------- lifecycle -------------------------------------------------
    def launch(self, name, command, log_name, extra_env=None):
        log = (self.dir / log_name).open("wb")
        proc = subprocess.Popen(command, env=dict(self.env, **(extra_env or {})), stdout=log,
                                stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                start_new_session=True)
        self.procs.append((name, proc, log))
        return proc

    def wait(self, check, label, timeout=30):
        until = time.monotonic() + timeout
        while time.monotonic() < until:
            assert all(p.poll() is None for _, p, _ in self.procs), "owned process died: " + label
            if check():
                return
            time.sleep(.1)
        raise RuntimeError("deadline: " + label)

    def poll_until(self, check, seconds):
        """Like `wait` but reports the outcome instead of raising, for a state the caller grades."""
        until = time.monotonic() + seconds
        while time.monotonic() < until:
            if check():
                return True
            time.sleep(.1)
        return False

    def release(self, *names):
        """Hand reserved ports back to the OS, immediately before something binds them."""
        for name in names:
            held = self.held.pop(name, None)
            if held is not None:
                held.close()

    def start(self):
        self.stun_thread.start()
        self.leg_time = [time.monotonic(), None]
        if self.owns_redis:
            self.release("redis")
            self.launch("redis", [str(self.redis_binary), "--bind", "127.0.0.1",
                                  "--port", str(self.redis_port), "--save", "", "--appendonly", "no",
                                  "--dir", str(self.dir)], "redis.log")
            self.wait(lambda: self._ping(), "redis")
        else:
            # The broker belongs to the run, not to this leg: it is already listening, this leg only
            # owns the keyspace `redis_layout` handed it, and nothing below may stop it.
            self.wait(lambda: self._ping(), "the shared redis is up", 10)
        # Held for the whole leg so the two `INFO` reads below are the exact endpoints of this leg's
        # connection window: a throwaway client would move `total_connections_received` every poll and
        # add a phantom slot to `connected_clients`.
        self.redis_conn = RedisConnection(self.redis_port)
        self.redis_mark0 = self._redis_mark()
        if self.with_worker:
            self.launch("worker", [str(self.worker), f"127.0.0.1:{self.redis_port}"],
                        "worker.jsonl")
            self.wait(lambda: self.rows("ready"), "worker ready")
        sink = self

        class Sink(http.server.BaseHTTPRequestHandler):
            def do_POST(self2):
                body = self2.rfile.read(int(self2.headers.get("content-length", "0")))
                try:
                    event = json.loads(body)
                except Exception:
                    event = {"unparsed": body[:120].decode("utf8", "replace")}
                info = event.get("egressInfo") or {}
                with sink.lock:
                    # Decided and recorded under the lock, slept outside it: the row has to exist the
                    # moment the POST arrives (a count of requests received is only honest if it does
                    # not wait for the answer), and holding the lock across the sleep would stall the
                    # sink for every other leg's deliveries too.
                    owed = None
                    armed = sink.stall
                    room = webhook_room(info, event)
                    if armed and room == armed[0] and event.get("event") == armed[1]:
                        sink.stall = None
                        owed = armed[2]
                    began = time.monotonic()
                    sink.events.append({"path": self2.path,
                                        "t": round(began - sink.t0, 2),
                                        "headers": sorted(self2.headers.keys()),
                                        "auth": self2.headers.get("authorization"),
                                        "agent": self2.headers.get("user-agent"),
                                        "ctype": self2.headers.get("content-type"),
                                        "jwt": jwt_facts(body, self2.headers.get("authorization")),
                                        "event": event.get("event"),
                                        "egress_id": info.get("egressID") or info.get("egressId")
                                        or info.get("egress_id"),
                                        "status": info.get("status"),
                                        # Only the shape of the artifact list is kept: the graded
                                        # webhook columns read event/status, and a recording leg also
                                        # needs to know whether the file survived the event builder.
                                        "files": webhook_files_shape(
                                            info.get("fileResults")
                                            or info.get("file_results")),
                                        "body": event, "info": info})
                if owed:
                    # The endpoint is slow, not broken: it answers 200 once it has thought about it.
                    time.sleep(owed)
                    with sink.lock:
                        sink.stall_log.append([room, event.get("event"), owed,
                                               round(time.monotonic() - began, 1)])
                self2.send_response(200)
                self2.end_headers()
                self2.wfile.write(b"{}")

            def log_message(self2, *a):
                pass

        self.release("sink")
        self.sink = http.server.ThreadingHTTPServer(("127.0.0.1", self.sink_port), Sink)
        threading.Thread(target=self.sink.serve_forever, daemon=True).start()
        # The three ports the server itself binds go last: exec'ing the binary is what races for them.
        self.release("http", "tcp", "udp")
        server = self.launch("main", [str(self.binary), "--config", str(self.config_path), "--dev"],
                    "main.log")
        self.wait(lambda: self._health(), "server http", 45)
        time.sleep(.5)
        # A healthy HTTP response alone may belong to a process that won
        # the bind race. Verify the local endpoints before publishing.
        if sys.platform == "darwin":
            for label, proto, port in (("http", "TCP", self.http_port),
                                       ("rtc_tcp", "TCP", self.tcp_port),
                                       ("rtc_udp", "UDP", self.udp_port)):
                command = ["lsof", "-nP", "-Fpn", f"-i{proto}:{port}"]
                if proto == "TCP":
                    command.append("-sTCP:LISTEN")
                lines = subprocess.check_output(command, text=True, timeout=5).splitlines()
                owners = set()
                pid = None
                for field in lines:
                    if field.startswith("p"):
                        pid = int(field[1:])
                    elif field.startswith("n") and field.split("->", 1)[0].endswith(f":{port}"):
                        owners.add(pid)
                if server.poll() is not None or owners != {server.pid}:
                    raise RuntimeError(f"{label} {port} expected PID {server.pid}, found {owners}")
                self.report.setdefault("listeners", {})[label] = {"port": port, "pid": server.pid}

    def stop(self):
        if self.leg_time is not None:
            self.leg_time[1] = time.monotonic()
        # Read the broker's counters while its clients are still connected: after the teardown below they
        # all read zero, and a zero is exactly the figure a reader cannot audit.
        if self.stun_thread.is_alive():
            self.stun.shutdown()
            self.stun_thread.join()
        self.stun.server_close()
        self.audit_redis()
        # A run that died before binding every port must still hand the reservations back, or the
        # release check below reports this process as the one still holding them.
        self.release(*list(self.held))
        for name, proc, log in reversed(self.procs):
            if proc.poll() is None:
                proc.send_signal(signal.SIGINT if name == "main" else signal.SIGTERM)
            try:
                self.report.setdefault("exits", {})[name] = proc.wait(timeout=45)
            except subprocess.TimeoutExpired:
                os.killpg(proc.pid, signal.SIGKILL)
                self.report.setdefault("exits", {})[name] = "KILLED"
                self.report["forced"] = True
            log.close()
        self.procs = []
        try:
            self.sink.shutdown()
            self.sink.server_close()
        except Exception:
            pass
        try:
            # Only the ports this leg reserved. A shared broker is still listening on its own, and
            # claiming its release here would be the harness lying about a process it did not stop.
            for name in leg_ports(self.owns_redis):
                port_open(self.ports[name])
            port_open(self.udp_port, True)
            self.report["ports_released"] = True
        except OSError as error:
            self.report["ports_released"] = False
            self.report["release_error"] = str(error)
        assert all(v == 0 for k, v in self.report.get("exits", {}).items()
                   if k in ("redis", "worker")), "owned helper exited non-zero"
        if not self.owns_redis:
            # The mode's one hard rule: a leg borrows the broker and gives it back running. Pinging after
            # teardown is the only way the receipt can say the leg did not stop it.
            entry = self.report.setdefault("redis", {})
            entry["still_up_after_stop"] = self._ping()
            assert entry["still_up_after_stop"], "a leg stopped the Redis it does not own"

    # ---------- witnesses -------------------------------------------------
    def rows(self, phase=None):
        out = []
        try:
            for line in self.worker_path.read_text().splitlines():
                if line.startswith("{"):
                    row = json.loads(line)
                    if phase is None or row.get("phase") == phase:
                        out.append(row)
        except FileNotFoundError:
            pass
        return out

    def entered(self, kind=None):
        rows = [r for r in self.rows("entered") if kind is None or r["kind"] == kind]
        return rows

    def refusals(self):
        """Which launches this run's worker was actually told to refuse, from its own `ready` row.

        Read off the child process rather than out of the parent's environment: the leg below grades what
        happens when a launch is refused, so a knob the worker ignored would turn it into a leg that
        compares two ordinary successes and still reads `same`.
        """
        return sorted({kind.strip() for row in self.rows("ready")
                       for kind in str(row.get("fail") or "").split(",") if kind.strip()})

    def refusal_codes(self):
        """The psrpc status each refusing worker answers with, from its own `ready` row.

        `[""]` is the plain unclassified error every sealed refusal receipt ran on; `["resource_exhausted"]`
        is the retryable one, which is a different product question and so gets a different leg. Same rule
        as `refusals`: the child's own report, never the parent's environment.
        """
        return sorted({str(row.get("fail_code") or "") for row in self.rows("ready")})

    def stop_room(self):
        """The room prefix this worker armed its handler service on, from its own `ready` row."""
        return sorted({str(row.get("stop_room") or "") for row in self.rows("ready")}) or [""]

    def stop_modes(self):
        """Which stop answers this worker says it can give, from its own `ready` row.

        The leg below grades four answer shapes; a worker whose knob was ignored would otherwise be
        filed as having graded them from the parent's environment alone.
        """
        out = set()
        for row in self.rows("ready"):
            out.update(str(m) for m in (row.get("stop_modes") or []))
        return sorted(out)

    def stream_room(self):
        """The room prefix this worker armed its UpdateStream topic on, from its own `ready` row."""
        return sorted({str(row.get("stream_room") or "") for row in self.rows("ready")}) or [""]

    def stream_modes(self):
        """Which stream answers this worker says it can give, from its own `ready` row."""
        out = set()
        for row in self.rows("ready"):
            out.update(str(m) for m in (row.get("stream_modes") or []))
        return sorted(out)

    def race_room(self):
        """The room prefix this worker will race its create on, from its own `ready` row."""
        return sorted({str(row.get("race_room") or "") for row in self.rows("ready")}) or [""]

    def race_modes(self):
        """Which write orderings this worker says it can force, from its own `ready` row."""
        out = set()
        for row in self.rows("ready"):
            out.update(str(m) for m in (row.get("race_modes") or []))
        return sorted(out)

    def arm_stall(self, room, event, seconds=STALL_SECONDS):
        """Tell the sink to hold the next POST that carries this room and event kind.

        One stall per arming, consumed under the lock by whichever matching request arrives first, so the
        retry a timed-out attempt provokes is answered immediately: what the leg then grades is how many
        arrivals the endpoint took for one event, and not how the two engines happened to interleave.
        """
        with self.lock:
            self.stall = [room, event, seconds]
            self.stall_log = []

    def stall_facts(self, room=STALL_ROOM):
        """The stall's two witnesses: that the sink really held the request, and the arrival count.

        Counted by room rather than by egress id because the id is only known once the worker has answered,
        while this leg's action starts the egress itself: the arrival count has to be taken from what the
        endpoint saw, which is exactly the receiver-side figure the leg exists to grade. Scoping by room is
        also what keeps the duplicate visible — a second POST for the same event carries the same id, so a
        count is the only shape in which the two are one number rather than two rows.

        The handler's own wall time is the second witness: a knob that quietly stopped applying would leave
        `log` empty rather than filing a fast answer as a held one. It is the harness's behaviour and not
        either server's, which is why it gates instead of comparing.
        """
        with self.lock:
            counts = {}
            for row in self.events:
                if webhook_room(row.get("info"), row.get("body")) != room:
                    continue
                key = str(row.get("event"))
                counts[key] = counts.get(key, 0) + 1
            return {"log": [list(x) for x in self.stall_log],
                    "held": [x for x in self.stall_log if was_held(x)],
                    "attempts": jsort([[k, v] for k, v in counts.items()])}

    def twirp(self, service, method, body, tok=None, timeout=45):
        conn = http.client.HTTPConnection("127.0.0.1", self.http_port, timeout=timeout)
        try:
            conn.request("POST", "/twirp/livekit.%s/%s" % (service, method), json.dumps(body),
                         {"Content-Type": "application/json",
                          "Authorization": "Bearer " + (tok or token(
                              "api", body.get("room") or body.get("name") or "*",
                              room_list=True))})
            reply = conn.getresponse()
            raw = reply.read()
            try:
                return reply.status, json.loads(raw)
            except Exception:
                return reply.status, raw[:300].decode("utf8", "replace")
        finally:
            conn.close()

    def _redis_mark(self):
        """This broker's own counters, read on the connection held for the leg.

        The reader opens before the first mark, so both `connected_clients` figures carry that one slot
        and `connections_opened` excludes it - `reading_connection` files the offset instead of leaving a
        reader to guess why the counts are one high.
        """
        info = redis_info(self.redis_port, conn=self.redis_conn)
        return (time.monotonic(), int(info["connected_clients"]),
                int(info["total_connections_received"]))

    def audit_redis(self):
        """File which Redis this leg talked to and how many clients it put on it.

        Both modes record the same things - port, keyspace index, whether the leg ran the process, and the
        connection figures - because the point of `--redis-mode` is that a reader can tell from the receipt
        alone which one ran. `isolated` has no peak because nothing polls its broker; `shared` merges the
        sampler series, which is where a peak can come from.
        """
        entry = {"mode": "shared" if self.shared else "isolated", "port": self.redis_port,
                 "db": self.redis_db, "owned": self.owns_redis,
                 "config": str(self.config_path)}
        if self.redis_conn is None:
            entry["error"] = "the leg never reached its broker"
            self.report["redis"] = entry
            return
        try:
            mark1 = self._redis_mark()
        except OSError as error:
            entry["error"] = "info: " + str(error)
            self.report["redis"] = entry
            self.redis_conn.close()
            self.redis_conn = None
            return
        entry.update({"connected_clients_start": self.redis_mark0[1],
                      "connected_clients_end": mark1[1],
                      "connections_opened": mark1[2] - self.redis_mark0[2],
                      "seconds": round(mark1[0] - self.redis_mark0[0], 2),
                      "reading_connection": 1,
                      # The worker's own claim, from its `ready` row: the config above is what the server
                      # read, this is what the recorder-side process bound to.
                      "worker_reported_dbs": [r["redis_db"] for r in self.rows("ready")
                                              if "redis_db" in r]})
        if self.shared is not None and self.leg_time and self.leg_time[1]:
            figures = self.shared.figures(*self.leg_time)
            # The sampler reconnects to keep polling, and the broker counts each such slot as a client.
            # Subtracting what the harness itself admits to is what leaves the leg's real figure.
            entry["connections_opened"] -= figures["sampler_reconnections"]
            entry.update(figures)
            entry["dbs_taken_at_audit"] = list(self.shared.used)
        self.report["redis"] = entry
        self.redis_conn.close()
        self.redis_conn = None

    def _ping(self):
        try:
            with socket.create_connection(("127.0.0.1", self.redis_port), timeout=.5) as sock:
                sock.sendall(b"*1\r\n$4\r\nPING\r\n")
                return sock.recv(64) == b"+PONG\r\n"
        except OSError:
            return False

    def _health(self):
        try:
            conn = http.client.HTTPConnection("127.0.0.1", self.http_port, timeout=2)
            conn.request("GET", "/")
            reply = conn.getresponse()
            reply.read()
            conn.close()
            return reply.status == 200
        except OSError:
            return False

    # ---------- legs ------------------------------------------------------
    def run_node(self, script, extra_env, timeout=200, *, stop=None):
        path = self.dir / ("out-" + Path(script).stem + "-" + str(time.time_ns()) + ".jsonl")
        with path.open("wb") as fh:
            proc = subprocess.Popen([self.node_bin, str(HERE / script)],
                                    env=dict(self.env, **extra_env), stdout=fh,
                                    stderr=subprocess.STDOUT, stdin=subprocess.DEVNULL,
                                    start_new_session=True)
            try:
                deadline = time.monotonic() + timeout
                while proc.poll() is None and stop is not None and not stop.wait(.1):
                    if time.monotonic() >= deadline:
                        break
                rc = proc.wait(timeout=max(0, deadline - time.monotonic())
                               if stop is None or not stop.is_set() else 0)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(proc.pid, signal.SIGKILL)
                except ProcessLookupError:
                    pass
                proc.wait()
                rc = "CANCELLED" if stop is not None and stop.is_set() else "TIMEOUT"
        rows = []
        for line in path.read_text().splitlines():
            if line.startswith("{"):
                rows.append(json.loads(line))
        return rc, rows, path.name

    # ---------- recording witnesses ---------------------------------------
    def recorder_presence(self, room_names):
        """The recorder's own row in each room, as the store lists it while it is recording.

        Reduced to the fields the claim needs and nothing per-run: that an EGRESS-kind participant is
        listed at all, that the server does not count it as a publisher, and that it carries no tracks
        of its own. Its sid and join time are left out, so the figure compares between two engines.
        """
        out = {}
        for room in room_names:
            status, payload = self.twirp("RoomService", "ListParticipants", {"room": room})
            rows = (payload.get("participants") or []) if isinstance(payload, dict) else []
            recs = [r for r in rows if str(r.get("identity", "")).startswith("EA_")]
            out[room] = {"status": status, "recorders": len(recs),
                         "kinds": sorted({str(r.get("kind")) for r in recs}),
                         "states": sorted({str(r.get("state")) for r in recs}),
                         "publishers": sorted({bool(r.get("is_publisher")) for r in recs}),
                         "track_counts": sorted({len(r.get("tracks") or []) for r in recs}),
                         "permissions": jsort([r.get("permission") or {} for r in recs])}
        return out

    def active_recording(self, room_names, settle=7.0):
        """`RoomInfo.active_recording`, sampled until it stops moving.

        Go flips the flag from a join grant that carries `recorder` (room.go:485-490) and only lets the
        stored room doc catch up on its 5 s proxy refresh, so a single read cannot tell a stale row from
        a missing rule. Sampling past one refresh interval and filing the settled value plus a stability
        flag is what makes the figure gradeable; `recorder-active-recording` grades the same flag for a
        recorder-granted publisher, and this reads it for a recorder that actually records.
        """
        out = {}
        for room in room_names:
            seen = []
            until = time.monotonic() + settle
            while time.monotonic() < until:
                status, payload = self.twirp("RoomService", "ListRooms", {"names": [room]})
                info = ((payload.get("rooms") or [{}])[0] if isinstance(payload, dict) else {})
                seen.append([status, bool(info.get("active_recording"))])
                time.sleep(.5)
            out[room] = {"last": seen[-1], "stable": len(set(map(tuple, seen))) == 1,
                         "samples": len(seen)}
        return out

    def record_facts(self, ids, events, publishes=None):
        """This leg's recording witnesses, with every artifact read back off the disk it was written to.

        The container facts come from the bytes rather than from the worker's claim about them; the
        worker's own numbers stay filed as the cross-check they are. A leg the worker never recorded
        for has no rows here and reads as `None`.
        """
        rows = [r for r in self.rows() if str(r.get("phase", "")).startswith("record_")
                and r.get("egress_id") in ids]
        if not rows:
            return None
        ssrc = {r.get("sid"): r.get("ssrc") for r in rows if r.get("phase") == "record_subscribed"}
        artifacts, failures = [], set()
        for row in rows:
            phase = row.get("phase")
            # Named, not "anything unexpected": the healthy path is `RECORD_HEALTHY_PHASES`, and a gate
            # that filed the witness a clean recording ends with as a failure would refuse every run that
            # recorded something. Both tables are graded against each other in the selftest.
            if phase in RECORD_FAILURE_PHASES:
                failures.add(str(phase))
            if phase == "record_stopped" and row.get("errors"):
                failures.add("record_stopped_errors")
            if phase != "record_artifact":
                continue
            art = dict(row)
            if art.get("close_error"):
                failures.add("record_artifact_close_error")
            try:
                raw = Path(art.get("path", "")).read_bytes()
            except OSError as error:
                art["container"] = dict(ogg_container(b""))
                art["container"]["problems"] = ["unreadable:" + type(error).__name__]
            else:
                art["container"] = ogg_container(raw)
                art["serial_is_ssrc"] = (art["container"]["serial"] == ssrc.get(art.get("sid")))
            artifacts.append(art)
        recorded = sorted({r["egress_id"] for r in rows if r.get("phase") == "record_artifact"})
        store = []
        for egress_id in recorded:
            # Camel-case in the request, snake_case in the answer: both engines' Twirp JSON unmarshal
            # discards a key spelled the proto way, so `egress_id` here reads as an empty request and
            # answers 404 rather than missing a stored row. Every other public read in this harness is
            # issued the same way for the same reason.
            #
            # `ListEgress` filtered by id, not `GetEgress`: the pinned Go server defines no
            # `GetEgress` method on its Egress service at all, so that route answers 404 before it
            # reaches any store, and Rust matches it. The single-row read both engines really do
            # serve is `ListEgress` with `egressId`, which lands on the same `LoadEgress` the
            # recorder's own store path uses.
            status, payload = self.twirp("Egress", "ListEgress", {"egressId": egress_id})
            items = payload.get("items") if isinstance(payload, dict) else None
            items = items if isinstance(items, list) else []
            own = [a for a in artifacts if a["egress_id"] == egress_id]
            if len(items) != 1 or not recording_files_match(items[0], own):
                failures.add("record_store_file_mismatch")
            ended = [(e.get("body") or {}).get("egressInfo") for e in events
                     if e.get("egress_id") == egress_id and e.get("event") == "egress_ended"]
            if not ended or not all(recording_files_match(info, own) for info in ended):
                failures.add("record_webhook_file_mismatch")
            shape = file_results_shape(items[0] if len(items) == 1 else None, artifacts)
            shape["status"] = status
            shape["rows"] = len(items)
            store.append(shape)
        webhook = [e.get("files") for e in events if e.get("egress_id") in recorded and e.get("files")]
        sent = published_audio_packets(publishes)
        # A recording nobody can account for against its source is the case the term above would wave
        # through by having no denominator, so it is named instead: the leg fails its own gate rather
        # than reading as a recording whose media was perfectly forwarded.
        if artifacts and not sent:
            failures.add("record_published_total_unavailable")
        return record_shape(artifacts, any(r.get("phase") == "record_joined" for r in rows),
                            sorted(failures), store, webhook, sent=sent)

    def settle(self, expected, seconds=25):
        """Wait until the entered-kind counts reach `expected` (or the deadline)."""
        until = time.monotonic() + seconds
        while time.monotonic() < until:
            got = {k: len(self.entered(k)) for k in expected}
            if all(got[k] >= v for k, v in expected.items()):
                break
            time.sleep(.25)
        time.sleep(2.0)

    def wait_updates(self, ids, status, seconds=30):
        """True once every listed egress has an `io_update` row carrying `status`."""
        until = time.monotonic() + seconds
        want = set(ids)
        while time.monotonic() < until:
            have = {r["egress_id"] for r in self.rows("io_update") if r.get("status") == status}
            if want <= have:
                return True
            time.sleep(.25)
        return False

    def wait_tail(self, ids, seconds=TAIL_WAIT_SECONDS):
        """Wait out the terminal webhooks these launches still owe, and file where the boundary fell.

        Returns `{"expected", "visible_at", "boundary_t", "missing", "converged", "cap"}`. `visible_at`
        is the instant *this harness* could first see each `egress_ended` - the poll's own clock, so a
        figure accurate to the 50 ms poll step rather than a stamp taken off the socket - and
        `boundary_t` is the instant the event snapshot below is going to be taken. Their difference is the
        margin the snapshot grades with: the shipped `wait_updates` reads the worker's jsonl, and each
        engine posts the terminal webhook only after it has processed that update, so the old boundary sat
        within one 0.25 s poll tick of the delivery it was counting.

        This is a wait, not a waiver. Nothing here decides what a leg expects: a leg that owes one terminal
        webhook per launch gets one, and a leg whose launch never reaches the store owes nothing and waits
        for nothing. A webhook that does not arrive inside `seconds` files `converged: false` and
        `missing: n`, which fails the run on `vacuity.tail_converged` - so a delivery that genuinely never
        happens reads as a failure rather than as one engine's column disagreeing with the other's.
        """
        t0 = self.leg_time[0]
        want = set(ids)
        out = {"expected": len(want), "visible_at": {}, "boundary_t": None,
               "missing": len(want), "converged": False, "cap": seconds}
        until = time.monotonic() + seconds
        while True:
            with self.lock:
                rows = list(self.events)
            for r in rows:
                i = r.get("egress_id")
                if i in want and r.get("event") == "egress_ended" and i not in out["visible_at"]:
                    out["visible_at"][i] = round(time.monotonic() - t0, 3)
            out["missing"] = len(want) - len(out["visible_at"])
            if not out["missing"] or time.monotonic() >= until:
                break
            time.sleep(.05)
        out["converged"] = not out["missing"]
        out["boundary_t"] = round(time.monotonic() - t0, 3)
        return out

    def listing(self, service, method, body, list_key="items", volatile=VOLATILE_ITEMS,
                deep=None, drop=None, reply=None):
        """One public read reduced to status + an order-independent item multiset.

        The Go store answers ListEgress/ListRooms/ListParticipants straight out of a Redis
        hash, so row order carries no meaning; comparing positionally would grade noise.
        The count is kept beside the multiset so a missing or duplicated row still reads as
        a difference rather than collapsing into an equal set. `deep` is a structural
        normalizer for reads whose rows embed per-session randomness (see `norm_participants`).
        `drop` is a set of pre-leg ids removed from the raw payload *before* normalisation, which
        is what turns a whole-store read into a read of this leg's own rows (see `leg`).
        """
        status, payload = reply if reply is not None else self.twirp(service, method, body)
        if isinstance(payload, dict) and isinstance(payload.get(list_key), list):
            items = payload[list_key]
            hidden = 0
            if drop:
                kept = [it for it in items
                        if str((it or {}).get("egressId") or (it or {}).get("egress_id")
                               or "") not in drop]
                hidden = len(items) - len(kept)
                items = kept
            rest = {k: norm(v, volatile) for k, v in sorted(payload.items()) if k != list_key}
            rows = norm(items, volatile)
            if method == "ListParticipants":
                # Each engine owns a different wall-clock interval. Check
                # membership before comparing, retaining missing attributes.
                now_ms = time.time_ns() // 1_000_000
                for row in rows:
                    attrs = row.get("attributes") or {}
                    key = "lk.rtc.joinRequestTime"
                    if key in attrs:
                        stamp = attrs[key]
                        if not (isinstance(stamp, str) and stamp.isascii() and stamp.isdigit()
                                and len(stamp) == 13 and self.started_ms <= int(stamp) <= now_ms):
                            raise ValueError("participant join timestamp outside this engine run")
                        attrs[key] = "<join-ms>"
            return {"status": status, "count": len(items),
                    "items": jsort(deep(rows) if deep else rows), "rest": rest,
                    "baseline_rows": hidden}
        return {"status": status, "count": None, "items": None, "rest": norm(payload, volatile),
                "baseline_rows": 0}

    def quiesce(self, kinds, idle=2.5, cap=12.0):
        """Wait until no further launch is witnessed, so a count cannot depend on sample timing.

        `settle` stops as soon as the oracle figure is reached, which is fine for a leg both
        engines agree on and misleading for a leg where one side launches more: the extra launch
        would be graded by whether it happened to land inside the trailing sleep. Both engines
        wait under the same rule instead.
        """
        last, until = -1, time.monotonic() + cap
        while time.monotonic() < until:
            now = sum(len(self.entered(k)) for k in kinds)
            if now == last:
                time.sleep(idle)
                if sum(len(self.entered(k)) for k in kinds) == now:
                    return now
            last = now
            time.sleep(.25)
        return sum(len(self.entered(k)) for k in kinds)

    def leg(self, name, expect, action, hold=False, volatile=VOLATILE_ITEMS, settle_seconds=25,
            until_quiet=False):
        """Run one leg and file its witnesses.

        `volatile` is the key set the store reads mask: a leg that records media carries per-run byte
        totals in its rows, and masking those is what lets the same column compare two engines. Every
        leg that does not record keeps the default set.

        `settle_seconds` is how long the leg waits for its own launch count to reach `expect` before it
        counts. One leg asks for more than the default because its `expect` is a whole retry ladder: the
        client's backoff between attempts is part of what that leg measures, so the ordinary window would
        grade a ladder that had not finished climbing.

        `until_quiet` extends that to waiting for the launch stream to *stop* rather than to reach a
        figure. It matters for the ladder leg even though the ladder has a target, because the target only
        bounds the side that climbs that far: an engine that answers one attempt and stops would otherwise
        have its depth set by how long the harness happened to wait, and a depth decided by the deadline is
        a timing figure rather than a behaviour one.
        """
        kinds = ("room_composite", "participant", "track")
        decl = divergence(self.name, name)
        # The oracle figure is what the pinned Go server is verified to reach; a declared
        # divergence raises only this engine's own target, so a missed expectation still fails.
        expect_self = {k: max(expect.get(k, 0), (decl or {}).get("delta", {}).get(k, 0))
                       for k in kinds}
        before = {k: len(self.entered(k)) for k in kinds}
        baseline = {r["egress_id"] for r in self.entered()}
        if hold:
            # The worker blocks before its terminal UpdateEgress while this file exists, so
            # the mid-flight ACTIVE listing below has rows to find instead of an empty set.
            (self.dir / "hold").write_text("held")
        detail = dict(action() or {})
        self.settle({k: v + before[k] for k, v in expect_self.items()}, seconds=settle_seconds)
        if decl:
            # A leg with a declared divergence is quiesced before it is counted: `divergence_explained`
            # compares whole row multisets, so it has to grade the settled launch total rather than
            # whatever had landed inside a trailing sleep.
            self.quiesce(kinds)
        if until_quiet:
            # Same reasoning, for a leg whose total is a retry ladder rather than one whose engines differ:
            # the gaps between attempts are seconds wide (see LADDER_IDLE), so the ordinary idle window is
            # shorter than the wait between two rungs and would read a ladder mid-climb as a settled count.
            quiet_total = self.quiesce(kinds, idle=LADDER_IDLE, cap=LADDER_CAP)

        delta = {k: len(self.entered(k)) - before[k] for k in kinds}
        fresh = {k: self.entered(k)[before[k]:] for k in kinds}
        ids = [r["egress_id"] for k in fresh for r in fresh[k]]
        if until_quiet:
            # Filed per launch rather than as one number: what the ladder leg claims is the *shape* of the
            # climb, so the record keeps each attempt's own growing request budget alongside the instant it
            # was sent relative to the first rung. Both are jitter or wall-clock figures no engine owns,
            # which is why they live under `detail` while the depth is graded by `delta`. The series are
            # keyed by nothing either: an egress id is minted per run, so the comparable object is the
            # multiset of shapes rather than a map from ids.
            rungs = {}
            for k in kinds:
                for row in fresh[k]:
                    rungs.setdefault(row["egress_id"], []).append((k, row))
            offsets, budgets = [], []
            for rows in rungs.values():
                if not all(r.get("sent_at_unix_ns") for _, r in rows):
                    continue
                rows.sort(key=lambda kr: int(kr[1]["sent_at_unix_ns"]))
                stamps = [int(r["sent_at_unix_ns"]) for _, r in rows]
                offsets.append([rows[0][0], len(rows),
                                [round((s - stamps[0]) / 1e9, 3) for s in stamps]])
                budgets.append([rows[0][0], len(rows),
                                sorted(str(r.get("wire_budget_ns")) for _, r in rows)])
            detail["ladder"] = {
                "quiet_total": quiet_total,
                "depths": jsort([[k, len(v)] for k, v in fresh.items()]),
                "attempt_offsets": jsort(offsets),
                "wire_budgets": jsort(budgets),
            }
        room_names = sorted({r.get("room_name") for k in fresh for r in fresh[k]
                             if r.get("room_name")})
        mid = None
        mid_raw = []
        recording = False
        if hold:
            active = self.wait_updates(ids, "EGRESS_ACTIVE", seconds=60)
            mid = {"active_rows": len(ids), "all_reached_active": active,
                   # The worker itself records that it blocked: without this a listing could
                   # be "equal and empty" because no ACTIVE window ever existed.
                   "hold_rows": len([r for r in self.rows("hold") if r["egress_id"] in ids]),
                   # Rows already in the store when the leg started are removed: a whole-store
                   # read would otherwise charge this leg for every earlier leg's launches, so one
                   # leg's divergence would surface again as a difference in each later leg.
                   "all": self.listing("Egress", "ListEgress", {"active": True},
                                       drop=baseline)}
            mid["all"]["global_items"] = (mid["all"]["count"] or 0) + mid["all"].pop("baseline_rows")
            for i in ids:
                st, pl = self.twirp("Egress", "ListEgress", {"egressId": i})
                mid_raw.append({"status": st, "items": (pl or {}).get("items")
                                if isinstance(pl, dict) else None})
            for room_name in room_names:
                mid["room-active:" + room_name] = self.listing(
                    "Egress", "ListEgress", {"roomName": room_name, "active": True},
                    volatile=volatile)
            recording = any(n.startswith(RECORD_PREFIX) for n in room_names)
            if recording:
                # The hold is only released once the recorder has actually joined: a presence read
                # taken before the subscribe connection lands would grade an empty room, and the
                # worker's own witness is what says whether it ever joined at all.
                mid["recorder_joined_witnessed"] = self.poll_until(
                    lambda: [r for r in self.rows("record_joined") if r["egress_id"] in ids], 25)
                mid["recorder_presence"] = self.recorder_presence(room_names)
                mid["active_recording"] = self.active_recording(room_names)
            (self.dir / "hold").unlink(missing_ok=True)
            mid["all_completed"] = self.wait_updates(ids, "EGRESS_COMPLETE", seconds=60)
            tail = self.wait_tail(ids)
            # Only scalars go inside `mid`, which `compare()` grades as one blob across engines: the
            # per-egress offsets in the witness name ids each engine minted for itself, so they are filed
            # under `detail`, where the record keeps them without the matrix having to agree about them.
            mid["tail_converged"], mid["tail_missing"] = tail["converged"], tail["missing"]
            detail["tail"] = tail
        # Captured after the hold releases *and* after `wait_tail` has settled the terminal deliveries:
        # the webhooks arrive when the hold lifts, and taking the snapshot on the poll tick that noticed
        # the worker's own row is what used to grade an intentionally truncated event stream.
        with self.lock:
            seen = list(self.events)
        webhooks = {}
        for row in seen:
            if row["egress_id"] in ids:
                webhooks.setdefault(row["egress_id"], []).append(
                    str(row["event"]) + ":" + str(row["status"]))
        listings = {}
        for room_name in room_names:
            listings["room:" + room_name] = self.listing("Egress", "ListEgress",
                                                         {"roomName": room_name}, volatile=volatile)
            listings["room-active:" + room_name] = self.listing(
                "Egress", "ListEgress", {"roomName": room_name, "active": True}, volatile=volatile)
        listings["all"] = self.listing("Egress", "ListEgress", {}, drop=baseline,
                                       volatile=volatile)
        # `baseline_rows` is how many whole-store rows the leg-local read removed. It is filed
        # outside the graded columns: it counts every earlier leg too, so leaving it inside a
        # listing would charge this leg for a divergence that belongs to another one.
        global_rows = {"all_items": (listings["all"]["count"] or 0)
                                  + listings["all"].pop("baseline_rows")}
        by_id = [self.listing("Egress", "ListEgress", {"egressId": i}, volatile=volatile)
                 for i in ids]
        end_raw = []
        for i in ids:
            st, pl = self.twirp("Egress", "ListEgress", {"egressId": i})
            end_raw.append({"status": st, "items": (pl or {}).get("items")
                            if isinstance(pl, dict) else None})
        sizes = {str(f.relative_to(self.record_dir)): f.stat().st_size
                 for f in self.record_dir.rglob("*.ogg")} if recording else None
        retain = retain_facts(ids, [], mid_raw, end_raw,
                              [e for e in seen if e.get("egress_id") in set(ids)], sizes)
        (self.dir / ("retain-%s.json" % name)).write_text(json.dumps(
            {"ids": ids, "mid": mid_raw, "end": end_raw, "by_id": by_id,
             "events": [e for e in seen if e.get("egress_id") in set(ids)],
             "leg_events": [[e.get("event"), e.get("status"), e.get("egress_id"),
                            e.get("body"), e.get("path")] for e in seen],
             "io_create": [r for r in self.rows("io_create") if r["egress_id"] in set(ids)],
             "io_update": [r for r in self.rows("io_update") if r["egress_id"] in set(ids)]},
            indent=1, sort_keys=True, default=str))
        for event in seen:
            if event.get("event") in ("track_published", "track_unpublished"):
                track = (event.get("body") or {}).get("track") or {}
                if track.get("sid") in self.sdk_video_sources:
                    check_webhook_layers(track, self.sdk_video_sources[track["sid"]])
        # What the server actually holds for each publisher: the track kinds it received
        # RTP for. A launch count can only be judged against this, never against what the
        # client asked to publish.
        tracks = {}
        for room_name in room_names:
            # Read after the publishing session closed, so `muted` is dated by the race between the
            # server noticing the media stopped and this read; see `participants_read`.
            tracks["participants:" + room_name] = self.listing(
                "RoomService", "ListParticipants", {"room": room_name}, "participants",
                deep=participants_read(POST_SESSION_TRANSIENT))
        # Every per-egress collection is compared as a sorted multiset of normalised JSON
        # strings: two track launches in one leg share the same `EG_<id>` after
        # normalisation, so a dict keyed by it would silently drop one figure.
        # The recording leg carries the artifact witnesses; every other leg reads `record: null`.
        record = self.record_facts(ids, seen, detail.get("publish")) if recording else None
        row = {"leg": name, "expect": expect, "expect_self": expect_self, "delta": delta,
               "record": record,
               "global_rows": global_rows,
               "api": [norm(x, VOLATILE_ITEMS) for x in detail.pop("api", [])],
               "stats": jsort(detail.pop("stats", [])),
               "wire": jsort(detail.pop("wire", [])),
               # Taken while the publisher was still connected, so `tracks` below can only disagree
               # about what a leaving session leaves behind.
               "tracks_live": detail.pop("tracks_live", []),
               "entered": {k: jsort(norm(v)) for k, v in fresh.items()},
               "io_create": jsort(norm([r for r in self.rows("io_create")
                                        if r["egress_id"] in ids], VOLATILE_ITEMS)),
               "io_update": jsort(norm([r for r in self.rows("io_update")
                                        if r["egress_id"] in ids], VOLATILE_ITEMS)),
               "webhook_per_egress": jsort([sorted(v) for v in webhooks.values()]),
               "webhook_counts": jsort([[v.count("egress_started:EGRESS_STARTING"),
                                         sum(1 for x in v if x.startswith("egress_updated")),
                                         sum(1 for x in v if x.startswith("egress_ended"))]
                                        for v in webhooks.values()]),
               "retain": retain,
               "listings": listings, "mid": mid, "tracks": tracks,
               # A sorted multiset of the store's own figures, keyed by name inside each entry: neither
               # the order Redis happens to answer `HKEYS` in nor the order this leg assembled the
               # entries is a figure either engine owns (see the leg). Content still differs.
               "store_order": jsort(detail.pop("store_order", [])),
               # Only the live-subscriber leg fills this: the values a signaling peer was handed, one row
               # per surface it could read them from. A multiset for the same reason `store_order` is one --
               # neither the order the frames arrived in nor the order the leg assembled them in is a
               # figure either engine owns, while the contents still differ.
               "subscribe": jsort(detail.pop("subscribe", [])),
               # Only the webhook-body leg fills this: one row per delivery the ordinary session provoked,
               # with the whole body normalised. A multiset for the same reason `subscribe` is one -- the order
               # two independent publications' webhooks arrive in belongs to the server's scheduler, while the
               # contents of each row still differ.
               "webhook_bodies": jsort(detail.pop("webhook_bodies", [])),
               # Only the stop leg populates these; an empty column on both sides reads `same`.
               "stops": detail.pop("stops", []),
               "stop_register": detail.pop("stop_register", []),
               # The same three witnesses for the second handler method. `stream_series` is deliberately
               # left in `detail`: it carries wall, which is a threshold figure the gates read, not a
               # column two engines are asked to agree on.
               "streams": detail.pop("streams", []),
               "stream_register": detail.pop("stream_register", []),
               "stream_urls": jsort(detail.pop("stream_urls", [])),
               "stream_status": jsort(detail.pop("stream_status", [])),
               # And only the ordering leg populates these: the worker's own witness that it raced the
               # create, and what the broker holds for the record afterwards.
               "race": jsort(detail.pop("race", [])),
               "egress_keys": jsort(detail.pop("egress_keys", [])),
               "neg": jsort(detail.pop("neg", [])),
               "answer_order": jsort(detail.pop("answer_order", [])),
               "list_by_id": jsort([[v["status"], v["count"], v["items"]] for v in by_id])}
        sdk_tracks = detail.pop("sdk_tracks", [])
        if sdk_tracks:
            row["track_ids_match"] = sorted(sdk_tracks) == sorted(
                launch.get("track_id", "") for launch in fresh["track"])
        row["match"] = expectation_ok(row)
        # Filed whether or not the leg matched: the figure a run actually reached is the evidence a
        # later round grades, and a zero excess is the claim that the target was hit exactly.
        row["launch_excess"] = {k: delta.get(k, expect_self.get(k, 0)) - expect_self.get(k, 0)
                                for k in COUNT_KINDS
                                if delta.get(k, expect_self.get(k, 0)) != expect_self.get(k, 0)}
        row["detail"] = detail
        self.report["legs"].append(row)
        return row


def jsort(value):
    """Sorted JSON strings: an order-independent multiset of normalised rows."""
    return sorted(json.dumps(v, sort_keys=True) for v in value)


def wanted(name):
    return not ONLY or any(part in name for part in ONLY)


def run_engine(name, binary, args, out, with_worker=True, shared=None):
    engine = Engine(name, binary, args.worker, args.redis, out, args.node, with_worker,
                    args.publish_seconds, shared=shared)
    if ONLY:
        real_leg = engine.leg

        def leg(leg_name, expect, action, **kw):
            # Pass the whole keyword set through rather than a copy of `Engine.leg`'s defaults: a narrow
            # run that quietly dropped `settle_seconds` or `until_quiet` would time its legs differently
            # from the battery the receipt is supposed to describe.
            return real_leg(leg_name, expect, action, **kw) if wanted(leg_name) else None
        engine.leg = leg
    try:
        engine.start()
    except Exception as error:
        engine.report["error"] = "start: " + type(error).__name__ + ": " + str(error)
        engine.stop()
        return engine.report
    try:
        if with_worker:
            def create(name, body, expect, leg):
                def action():
                    status, payload = engine.twirp("RoomService", "CreateRoom",
                                                   {"name": name, **body})
                    if status == 200 and isinstance(payload, dict) and payload.get("sid"):
                        engine.room_sids[name] = payload["sid"]
                    return {"api": [["CreateRoom", status, payload]]}
                engine.leg(leg, expect, action)

            create("ae-body", {"egress": {"room": RECORDING["room"]}},
                   {"room_composite": 1, "participant": 0, "track": 0}, "create-body-composite")
            create("ae-preset", {"roomPreset": "record"},
                   {"room_composite": 1, "participant": 0, "track": 0}, "create-preset-composite")
            # An explicit body `egress` is a whole pointer in the pinned allocator
            # (roomallocator.go:206-250 fills `clone.Egress` only when nil), so the preset's
            # composite and track policies never reach the room: the publish below must launch
            # the body's participant egress and neither a composite nor a track recording.
            def preset_plus_body():
                status, payload = engine.twirp("RoomService", "CreateRoom", {
                    "name": "ae-both", "roomPreset": "record",
                    "egress": {"participant": RECORDING["participant"]}})
                out = leg_publish(engine, "ae-both", join="sdk")
                out["api"] = [["CreateRoom", status, payload]] + out["api"]
                return out
            engine.leg("create-preset-plus-body-publish",
                       {"room_composite": 0, "participant": 1, "track": 0}, preset_plus_body)
            create("ae-unknown", {"roomPreset": "nope"},
                   {"room_composite": 0, "participant": 0, "track": 0}, "unknown-preset")
            # A JWT `roomPreset` on a plain SDK/WS join goes through the same allocator path
            # as WHIP (utils.go:419-426), so the create-only composite must launch here too.
            # Require both microphone and camera. Count publications, not
            # simulcast encodings, and verify the worker received their SIDs.
            engine.leg("sdk-preset-token", {"room_composite": 1, "participant": 1, "track": 2},
                       lambda: leg_publish(engine, "ae-sdk-preset", join="sdk", verify_tracks=True, preset="record"))
            engine.leg("sdk-token-config", {"room_composite": 0, "participant": 1, "track": 2},
                       lambda: leg_publish(engine, "ae-sdk-config", join="sdk", verify_tracks=True,
                                           room_config={"egress": {
                                               "participant": RECORDING["participant"],
                                               "tracks": RECORDING["tracks"]}}),
                       hold=True)
            # Same room, same identity, a second session: RemoveParticipant clears Go's
            # hasPublished (room.go:1431), so the new session is a publisher again.
            engine.leg("sdk-rejoin-same-identity",
                       {"room_composite": 0, "participant": 2, "track": 4},
                       lambda: leg_publish(engine, "ae-sdk-config", join="sdk", verify_tracks=True,
                                           room_config={"egress": {
                                               "participant": RECORDING["participant"],
                                               "tracks": RECORDING["tracks"]}}, sessions=2))
            engine.leg("whip-preset-room", {"room_composite": 1, "participant": 1, "track": 2},
                       lambda: leg_publish(engine, "ae-whip-preset", join="whip",
                                           preset="record"))
            engine.leg("whip-token-config", {"room_composite": 0, "participant": 1, "track": 2},
                       lambda: leg_publish(engine, "ae-whip-config", join="whip",
                                           room_config={"egress": {
                                               "participant": RECORDING["participant"],
                                               "tracks": RECORDING["tracks"]}}))
            engine.leg("whip-into-api-room", {"room_composite": 0, "participant": 1, "track": 2},
                       lambda: leg_publish(engine, "ae-whip-existing", join="whip",
                                           precreate={"participant": RECORDING["participant"],
                                                      "tracks": RECORDING["tracks"]}))
            # No egress policy in this room: the only thing that can move
            # RoomInfo.active_recording is a participant holding the recorder grant.
            engine.leg("recorder-active-recording",
                       {"room_composite": 0, "participant": 0, "track": 0},
                       lambda: leg_recorder(engine, "ae-rec"))
            # The recorder shape that actually records: a publisher whose grant carries
            # `recorder`, joining a room that has both automatic policies. Go's
            # auto-participant branch is guarded by nothing but `hasPublished`
            # (room.go:1114-1137) and the auto-track branch excludes only
            # `Kind() == ParticipantInfo_EGRESS` (room.go:1138), so a recorder-granted
            # participant of kind STANDARD must still launch both recordings. A server that
            # reads the grant instead of the kind launches less than Go here.
            engine.leg("recorder-publish-policy",
                       {"room_composite": 0, "participant": 1, "track": 2},
                       lambda: leg_publish(engine, "ae-rec-policy", join="whip",
                                           precreate={"participant": RECORDING["participant"],
                                                      "tracks": RECORDING["tracks"]},
                                           recorder=True))
            # The leg where the worker really records: it joins this room as an EGRESS-kind
            # participant over the ordinary /rtc signaling, reads the Opus the server forwards, muxes
            # it into an Ogg file, and reports that file's own name, size and duration through
            # UpdateEgress. The room carries both automatic policies on purpose: the recorder's arrival
            # is itself a launch-count claim, because a server that counts a subscribing EGRESS
            # participant as a publisher launches more than the oracle does here. The participant
            # template is placeholder-free so the reported filename compares across engines, and
            # `RECORD_VOLATILE` masks only the byte total of the media.
            engine.leg("record-actual-egress",
                       {"room_composite": 0, "participant": 1, "track": 1},
                       lambda: leg_publish(engine, RECORD_PREFIX + "-sdk", join="sdk", verify_tracks=True,
                                           room_config={"egress": {
                                               "participant": RECORDING["participant"],
                                               "tracks": RECORDING["tracks"]}},
                                           publish_seconds=22),
                       hold=True, volatile=RECORD_VOLATILE)
            # --- C368-kk. The first item of `advanceable_gaps`: no committed leg had a witness that
            # implements `StopEgress`, so the battery never drove an operator-initiated stop against a
            # record that was still running. The worker now serves the handler topic for the rooms
            # below and answers in four shapes -- the reply a recorder gives, a plain refusal, a
            # retryable status, and a claim it never answers -- which grades both what each server
            # publishes on that topic and what the store, the listing and the webhook hold after a
            # stop lands. Registered against the child's own claim, as the refusal legs are.
            if STOP_LEG in stop_leg_modes(engine.stop_room(), engine.stop_modes()):
                engine.leg(STOP_LEG, {"room_composite": 3, "participant": 1, "track": 0},
                           lambda: leg_stop(engine), hold=True)
            else:
                engine.report.setdefault("legs_not_run", []).append({
                    "leg": STOP_LEG,
                    "worker_stop_room": engine.stop_room(),
                    "worker_stop_modes": engine.stop_modes(),
                    "reason": "the leg grades a stop against a live record in four answer shapes, which "
                              "needs a worker that arms its handler service on %r and serves all of %s; "
                              "run it with WORKER_STOP_ROOM unset (the default) rather than a prefix or "
                              "a table the probe does not honour"
                              % (STOP_PREFIX, ", ".join(STOP_MODES))})
            # --- C368-ll. `API:Egress.UpdateStream` is the public method the ledger still carries as an
            # open audit with every verification level NOT_RUN, and the reason is structural: the probe
            # worker embedded `UnimplementedEgressHandlerServer`, so no battery in this programme has ever
            # had a recorder that answered an update. The worker now serves the method in four shapes --
            # the report-then-answer a recorder makes, a refusal, a claim nobody answers, and a launch that
            # never armed the topic -- which grades the proxy's status switch on a second method, the
            # ladder on a call that has no timeout remap, and whether a result update arriving through the
            # API reaches the store and the listing the way the recorder's own series does.
            if STREAM_LEG in stream_leg_modes(engine.stream_room(), engine.stream_modes()):
                engine.leg(STREAM_LEG, {"room_composite": 6, "participant": 0, "track": 0},
                           lambda: leg_stream(engine), hold=True)
            else:
                engine.report.setdefault("legs_not_run", []).append({
                    "leg": STREAM_LEG,
                    "worker_stream_room": engine.stream_room(),
                    "worker_stream_modes": engine.stream_modes(),
                    "reason": "the leg grades an update against a live record in four handler shapes plus "
                              "two the record never sees, which needs a worker that arms its update topic "
                              "on %r and serves all of %s; run it with WORKER_STREAM_ROOM unset (the "
                              "default) rather than a prefix or a table the probe does not honour"
                              % (STREAM_PREFIX, ", ".join(STREAM_MODES))})
            # --- C368-kk. The second item of `advanceable_gaps`: the create and the update were only ever
            # graded in the order the server chooses. The worker can now report a status for a launch
            # before it answers it, which puts the update in front of the registration and leaves the
            # create to deal with a record that already exists -- the one arrangement in which a
            # recording can sit in the store, be readable by its id, and never appear in its room's
            # listing, because only the create path writes that room's set.
            if RACE_LEG in race_leg_modes(engine.race_room(), engine.race_modes()):
                engine.leg(RACE_LEG, {"room_composite": 1, "participant": 1, "track": 0},
                           lambda: leg_race(engine))
            else:
                engine.report.setdefault("legs_not_run", []).append({
                    "leg": RACE_LEG,
                    "worker_race_room": engine.race_room(),
                    "worker_race_modes": engine.race_modes(),
                    "reason": "the leg grades both write orderings ahead of the server's create, which "
                              "needs a worker that forces them on %r and serves all of %s; run it with "
                              "WORKER_RACE_ROOM unset (the default) rather than a prefix or a table the "
                              "probe does not honour"
                              % (RACE_PREFIX, ", ".join(RACE_MODES))})
            # --- C368-hh diag9. The worker refuses the job (`WORKER_FAIL`), which is the only way the
            # normal chain reaches Go's auto-launch failure branch: the composite refusal must fail
            # CreateRoom itself (roommanager.go:745-753, which also releases the room) while the
            # participant/track refusals must produce an `egress_ended` webhook carrying an
            # EGRESS_FAILED info with the launch error and no analytics record, no stored row and
            # no `egress_started` (pkg/rtc/egress.go:44-58, :104-116).
            def fail_launch():
                out = {"api": [], "fail_events": []}
                T = engine.twirp
                out["api"].append(["CreateRoom-refused", *T("RoomService", "CreateRoom",
                                                            {"name": "ae-refused",
                                                             "egress": {"room": RECORDING["room"]}})])
                pub = leg_publish(engine, "ae-failw", join="sdk", verify_tracks=True,
                                  room_config={"egress": {
                                      "participant": RECORDING["participant"],
                                      "tracks": RECORDING["tracks"]}})
                out["api"] = pub.get("api", []) + out["api"]
                # The SDK publishes audio and video. Require one refusal per
                # published SID, even when neither track creates a stored row.
                out["sdk_tracks"] = pub["sdk_tracks"]
                engine.settle({"participant": 1, "track": 2}, seconds=20)
                # Both replies are collections a client has no way to order, so their arrays enter
                # `api` sorted by normalised content and the sequence stops being an unowned figure;
                # `listings`/`list_by_id` already grade the same rows as multisets, and the figures
                # that *are* name-comparable are filed in `store_order` below.
                status, payload = T("Egress", "ListEgress", {})
                items = (payload.get("items") or []) if isinstance(payload, dict) else []
                out["api"].append(["ListEgress-all", status,
                                   {"items": sorted(items, key=lambda r: json.dumps(
                                       norm(r, VOLATILE_ITEMS), sort_keys=True))}])
                status, payload = T("RoomService", "ListRooms", {})
                rooms = (payload.get("rooms") or []) if isinstance(payload, dict) else []
                out["api"].append(["ListRooms", status,
                                   {"rooms": sorted(rooms, key=lambda r: json.dumps(
                                       norm(r, VOLATILE_ITEMS), sort_keys=True))}])
                out["store_order"] = store_figures(engine, rooms)
                # Graded rather than merely filed: the delivery headers, the receiver's JWT verdict, the
                # shape of its event id, and the normalised body of every egress event this leg provoked,
                # as a sorted multiset. The failure webhooks have no promised order among the ordinary ones.
                out["stats"] = [[e.get("event"), e.get("path"), e.get("ctype"), e.get("agent"),
                                 header_names(e.get("headers")), e.get("jwt"),
                                 event_id_shape(e.get("body")), norm(e.get("body"), VOLATILE_ITEMS)]
                                for e in engine.events
                                if str(e.get("event") or "").startswith("egress")]
                return out
            # A leg that grades the refusal branch needs a worker that refuses. Registered against what the
            # child actually advertised (`refusals`, `refusal_codes`), never against the parent's
            # environment: with the knob unset both engines answer two ordinary successes, the leg reads
            # `same`, and the receipt would claim coverage it never produced. Not running is allowed; not
            # saying so is not.
            modes = refusal_leg_modes(engine.refusals(), engine.refusal_codes())
            if "auto-egress-launch-failure" in modes:
                engine.leg("auto-egress-launch-failure",
                           {"room_composite": 1, "participant": 1, "track": 2}, fail_launch)
            else:
                engine.report.setdefault("legs_not_run", []).append({
                    "leg": "auto-egress-launch-failure",
                    "worker_refuses": engine.refusals(),
                    "worker_refusal_codes": engine.refusal_codes(),
                    "reason": "the leg grades one refused launch, which needs a worker that refuses "
                              "participant and track with no retryable status; run it with "
                              "WORKER_FAIL=participant,track and WORKER_FAIL_CODE unset"})
            if "auto-egress-worker-exhausted" in modes:
                def exhausted_launch():
                    out = {"api": []}
                    # One participant launch and two track launches, each of which the worker answers with
                    # `resource_exhausted`. The claim this leg exists for is the depth each engine walks
                    # before it gives up, so the room carries no composite policy: `CreateRoom` would then
                    # sit inside the ladder and its own reply time would become a figure the leg owns.
                    pub = leg_publish(engine, "ae-exhaust", join="whip",
                                      room_config={"egress": {
                                          "participant": RECORDING["participant"],
                                          "tracks": RECORDING["tracks"]}})
                    out["api"] = pub.get("api", [])
                    out["worker"] = {"refusals": engine.refusals(),
                                     "codes": engine.refusal_codes()}
                    # The worker's own `refused` rows are the witness that the status it answered with was
                    # the retryable one, per attempt rather than per process; a run whose child silently
                    # ignored `WORKER_FAIL_CODE` would have no rows here at all.
                    out["refused"] = jsort([[r.get("kind"), r.get("code")]
                                            for r in engine.rows("refused")])
                    return out
                # The oracle walks three attempts per launch (`retries = 3` at
                # `protocol-stable/rpc/egress_client.go:29-32`, stopped at :74-76), which is what the
                # measurement leg filed: one participant and two track launches, each witnessed three times
                # with its request budget doubling 10 s / 20 s / 40 s and the waits landing at
                # `1s * 2^(attempt-1) * rand[1,2)`. The candidate reached the same depth, the same budget
                # series and the same one-terminal-webhook-per-launch (rather than per-attempt) count, so
                # this leg is coverage of a path rather than a divergence claim.
                engine.leg("auto-egress-worker-exhausted",
                           {"participant": 3, "track": 6}, exhausted_launch,
                           settle_seconds=90, until_quiet=True)
            else:
                engine.report.setdefault("legs_not_run", []).append({
                    "leg": "auto-egress-worker-exhausted",
                    "worker_refuses": engine.refusals(),
                    "worker_refusal_codes": engine.refusal_codes(),
                    "reason": "the leg grades the retry ladder a refused launch enters, which needs a "
                              "worker that refuses participant and track with the retryable status; run "
                              "it with WORKER_FAIL=participant,track WORKER_FAIL_CODE=resource_exhausted"})
            # --- C368-hh diag5. No committed leg ever calls the egress control API: the battery reads
            # ListEgress only. Three surfaces are therefore ungraded -- the response body a public
            # Start*Egress returns, the per-request `webhooks` fan-out (AutoParticipantEgress and
            # AutoTrackEgress have no such field, so an extra URL is reachable *only* here), and the
            # answers Stop/UpdateLayout give a record that already ended.
            def api_extra():
                out = {"api": [], "paths": []}
                room = "ae-extra"
                cr_status, cr_payload = engine.twirp("RoomService", "CreateRoom", {"name": room})
                out["api"].append(["CreateRoom", cr_status, cr_payload])
                # `sid-churn` can only be judged against the sid this run was given, and this leg calls
                # the API directly rather than going through `create`, which is where the map is usually
                # filled.
                if cr_status == 200 and isinstance(cr_payload, dict) and cr_payload.get("sid"):
                    engine.room_sids[room] = cr_payload["sid"]
                st, pl = engine.twirp("Egress", "StartRoomCompositeEgress", {
                    "roomName": room, "preset": "H264_720P_30",
                    "fileOutputs": [{"filepath": "api/extra.ogg"}],
                    "webhooks": [{"name": "probe",
                                  "url": "http://127.0.0.1:%d/extra" % engine.sink_port}]})
                out["api"].append(["StartRoomCompositeEgress", st, pl])
                eid = (pl.get("egress_id") or pl.get("egressId")) if isinstance(pl, dict) else None
                if eid:
                    engine.wait_updates([eid], "EGRESS_COMPLETE", 45)
                    out["api"].append(["ListEgress-terminal", *engine.twirp(
                        "Egress", "ListEgress", {"egressId": eid})])
                    out["api"].append(["StopEgress-terminal", *engine.twirp(
                        "Egress", "StopEgress", {"egressId": eid})])
                    out["api"].append(["UpdateLayout-terminal", *engine.twirp(
                        "Egress", "UpdateLayout", {"egressId": eid,
                                                   "layout": "focus-speaker"})])
                    out["api"].append(["StopEgress-unknown", *engine.twirp(
                        "Egress", "StopEgress", {"egressId": "EG_doesnotexist"})])
                    # The room read that closes the retention question from the other side: the egress is
                    # finished, the record refuses to stop twice, and the public listing and the broker are
                    # asked what is left. The array is sorted for the reason `store_figures` gives - the
                    # sequence of a `hashtable` reply is Redis's, not either engine's.
                    lr_status, lr_payload = engine.twirp("RoomService", "ListRooms", {})
                    rooms = (lr_payload.get("rooms") or []) if isinstance(lr_payload, dict) else []
                    out["api"].append(["ListRooms-after-egress", lr_status, {"rooms": sorted(
                        rooms, key=lambda r: json.dumps(norm(r, VOLATILE_ITEMS), sort_keys=True))}])
                    out["store_order"] = store_figures(engine, rooms)
                # Graded rather than merely filed: the path the delivery arrived on, the event it
                # announces, the sink's answer, what the sender said the body was, the user agent the
                # protocol pins, which header fields it carried (`header_names`), what a receiver would
                # decide about its token (`jwt_facts`), and the shape of its own event id
                # (`event_id_shape`). Sorted multiset: this leg's listener has no promised delivery order.
                out["stats"] = [[e.get("path"), e.get("event"), e.get("status"), e.get("ctype"),
                                 e.get("agent"), header_names(e.get("headers")), e.get("jwt"),
                                 event_id_shape(e.get("body"))]
                                for e in engine.events if e.get("egress_id") == eid]
                return out
            engine.leg("api-extra-webhooks",
                       {"room_composite": 1, "participant": 0, "track": 0}, api_extra)

            def layout_live():
                """Ask the third control method the question whose answer is not a refusal.

                `api-extra-webhooks` is the only committed leg that calls `UpdateLayout`, and it calls it
                after the record reached EGRESS_COMPLETE in a room that was closing, so the body it files
                is the answer to a dead id: the record read itself is what fails there, and none of the work
                the method does is reached. Asking on a live record is the next step and was the first
                version of this leg; two attempts against the sealed oracle then showed it is not enough,
                because the method's last gate is not the record at all. `pkg/service/egress.go:290-320`
                reads the record, builds the metadata as `json.Marshal(&LayoutMetadata{Layout})`, and hands
                the whole thing to the *public* `RoomService.UpdateParticipant` for the participant whose
                identity is `info.EgressId` -- the recorder's own seat in the room. That service's preflight
                is name length, metadata size, attributes size, admin, and only then a read of the room's
                participant hash (`roomservice.go:265-288`). A probe worker that answers a launch without
                joining leaves every shape on the far side of that lookup, so what those two attempts filed
                was nine refusals in a row: the size boundary visible only as 404-versus-400, the five
                layouts inside budget all answered by one `participant does not exist`, and none of the work
                the method does actually reached.

                So the leg seats the identity itself -- the harness's own publisher under a token whose
                subject is the egress id, which is what a recorder is -- and grades the accepted path from
                both ends. The caller sees a reply, and the source hands back the record it read *before*
                dispatching (egress.go:296 then :319), so a port that re-reads after the update returns a
                body the oracle never sends. The room sees bytes: the metadata the stored `ParticipantInfo`
                carries is Go's marshalled wrapper with the default EscapeHTML applied to `<`, `>` and `&`,
                which is a figure no decoded read can show, and it is the figure a *refused* layout must
                leave alone.

                Nothing here needs the egress worker's cooperation -- `UpdateLayout` dispatches no RPC to
                the recorder -- and the launch is deliberately allowed to finish before the seat goes up.
                The method has no status switch, so the answer belongs to the participant and size gates
                rather than to the recording window; anchoring on the terminal store write is what stops the
                leg grading which engine still had an open record, which is the difference two attempts of
                the earlier shape filed.
                """
                out = {"api": [], "store_order": []}
                T = engine.twirp
                PK = "room_participants:" + LAYOUT_ROOM
                text = lambda v: v.decode() if isinstance(v, bytes) else v
                cr_status, cr_payload = T("RoomService", "CreateRoom", {"name": LAYOUT_ROOM})
                out["api"].append(["CreateRoom", cr_status, cr_payload])
                if cr_status == 200 and isinstance(cr_payload, dict) and cr_payload.get("sid"):
                    engine.room_sids[LAYOUT_ROOM] = cr_payload["sid"]
                st, pl = T("Egress", "StartRoomCompositeEgress", {
                    "roomName": LAYOUT_ROOM, "preset": "H264_720P_30",
                    "fileOutputs": [{"filepath": "layout/live.ogg"}]})
                out["api"].append(["StartRoomCompositeEgress", st, pl])
                eid = (pl.get("egress_id") or pl.get("egressId")) if isinstance(pl, dict) else None
                if not eid:
                    # Say so in the column rather than filing a leg that asked nothing: every shape below
                    # is keyed to this id, so a launch that produced none would otherwise read as eight
                    # absent read-backs on both sides and pass.
                    out["api"].append(["layout-no-egress", st,
                                       pl if isinstance(pl, dict) else {}])
                    return out
                engine.wait_updates([eid], "EGRESS_ACTIVE", 60)

                def layout(tag, value):
                    status, payload = T("Egress", "UpdateLayout",
                                        {"egressId": eid, "layout": value})
                    out["api"].append(["UpdateLayout-" + tag, status, payload])

                # The answer the battery has always gotten, filed before the seat exists so the rows that
                # follow are visibly the effect of seating rather than of the layout string: the identity
                # `UpdateLayout` aims at is not in the room, so even a layout at the wrapped limit is
                # refused and every shape below it is the same refusal.
                layout("unseated", "focus-speaker")

                # Then let the launch finish, on the *store's* clock. `wait_updates` reads the worker's own
                # jsonl, and both engines persist the record before they notify, so a read keyed to the
                # worker can still find an ACTIVE record on the engine that got there second -- which is
                # exactly what two attempts of this leg filed as a difference. `ended_at` is field 11 of
                # `EgressInfo`; once the store carries it the lifecycle is over and the bracket below
                # brackets a value that cannot move again.
                def ended():
                    _, raw = store_record_read(engine.redis_port, engine.redis_db, eid)
                    return any(f[0] == "11" for f in pb_fingerprint(raw))

                engine.wait(ended, "terminal egress record written to the store", 60)

                # Seat the recorder's identity. The source updates `Identity: info.EgressId` in the room the
                # record belongs to, and the probe worker answers a launch without joining it, so the
                # harness brings that identity up itself: the same publisher the join legs use, under a
                # token whose subject is the egress id.
                pub = threading.Thread(target=lambda: engine.run_node("publisher.mjs", {
                    "LIVEKIT_URL": "http://127.0.0.1:%d" % engine.http_port,
                    "LIVEKIT_TOKEN": token(eid, LAYOUT_ROOM),
                    "PUBLISH_SECONDS": str(LAYOUT_PUBLISH_SECONDS)}), daemon=True)
                pub.start()

                def seated():
                    st2, pl2 = T("RoomService", "ListParticipants", {"room": LAYOUT_ROOM})
                    rows = (pl2.get("participants") or []) if isinstance(pl2, dict) else []
                    return [p for p in rows
                            if p.get("identity") == eid and p.get("state") == "ACTIVE"]

                # Raised rather than filed. A seat that never arrives leaves every shape below on the
                # refusal side of the participant gate, which is the cell this leg replaced, so the leg has
                # to fail loudly instead of quietly re-measuring it.
                engine.wait(seated, "publisher seated under the egress identity", 60)

                def layout_seen(raw):
                    """The metadata the stored participant carries, or how much of it this read could see.

                    96 bytes is this reader's own ceiling for filing a body, not a figure about either
                    engine: the longest value the accepted path produced measured 33, so anything longer is
                    one of the over-budget shapes and its declared length is the figure -- 524288 wrapped is
                    the limit itself, which is what turns "refused" into "the accepted value is still there".
                    """
                    for num, declared, payload in pb_bytes_fields(raw):
                        if payload.startswith(b'{"layout"'):
                            if declared == len(payload) and declared <= 96:
                                return payload.decode()
                            return "field=%d len=%d" % (num, declared)
                    return "absent"

                def after(tag):
                    nbytes, raw, converged = settle_hash_field(
                        engine.redis_port, engine.redis_db, PK, eid, cap=4096)
                    out["store_order"].extend([
                        ["participant-bytes-" + tag, nbytes],
                        ["participant-settled-" + tag, converged],
                        ["participant-layout-" + tag, layout_seen(raw)]])

                # The record bracket: same key, same field, read the lossless way on both sides of the
                # control calls. A layout is written to the room, never to the egress, so fingerprint rows
                # that agree here and differ from the other engine's are a transcode finding, while rows
                # that move across this bracket are a port writing a record the source leaves alone.
                pre_len, pre = store_record_read(engine.redis_port, engine.redis_db, eid)
                out["store_order"].extend([["record-bytes-before-layout", pre_len],
                                           ["record-fields-before-layout", pb_fingerprint(pre)]])

                # The shape of each call and what it is for lives on `LAYOUT_CALLS` above, so the witness
                # gate can name the tags without restating them. Two of them are worth spelling out here.
                # `repeat` is graded on the reply: the method has no status switch and no notion of "already
                # applied", so a port that skipped the second dispatch would answer the same and leave the
                # room holding the same metadata, and only the API column can show that it did not. The three
                # refusals are graded on the read: the reply says the call was refused, and the row behind it
                # says whether the refused value was written anyway, which is what the caller sees next frame.
                for tag, value in LAYOUT_CALLS:
                    layout(tag, value)
                    after(tag)
                # A record the read cannot find at all: the one shape whose answer comes from the record
                # layer alone, which is the gate `api-extra-webhooks` already pins from the other side.
                out["api"].append(["UpdateLayout-unknown", *T(
                    "Egress", "UpdateLayout", {"egressId": "EG_doesnotexist",
                                               "layout": "focus-speaker"})])
                out["api"].append(["ListEgress-after-layout",
                                   *T("Egress", "ListEgress", {"egressId": eid})])
                post_len, post = store_record_read(engine.redis_port, engine.redis_db, eid)
                out["store_order"].extend([
                    ["record-bytes-after-layout", post_len],
                    # A read that found nothing would agree with the other engine's read that found
                    # nothing, so the fact that a record is there at all is filed rather than assumed.
                    ["record-present", bool(post)],
                    ["record-fields-after-layout", pb_fingerprint(post)],
                    # The claim the bracket is for: the five accepted layouts and the three refusals in
                    # `LAYOUT_CALLS` later, the record is the bytes it was (measured: 141 on both sides of
                    # both engines). If it moves, `UpdateLayout` wrote to the egress on that engine, and the
                    # two fingerprint rows above say which field grew.
                    ["record-unchanged-by-layout",
                     (pre_len, pb_fingerprint(pre)) == (post_len, pb_fingerprint(post))],
                    ["record-carries-layout", b"focus-speaker" in post]])
                # The gate this answer came through is a read of this very hash: `HasParticipant`
                # (`roomservice.go:281-288`) goes to `RedisStore.LoadParticipant`
                # (`redisstore.go:313-333`), an HGET whose value is decoded rather than presence-tested, and
                # whose field name is the identity the call named. The set is filed as a count and a
                # membership test rather than as the names, because this column is compared without the
                # masking the API rows get and the one name in it is this run's egress id.
                keys = [text(x) for x in (redis_commands(engine.redis_port, [
                    ["SELECT", engine.redis_db], ["HKEYS", PK]])[1] or [])]
                out["store_order"].extend([
                    ["participant-store-rows", len(keys)],
                    ["participant-store-holds-egress-id", eid in keys],
                    # The live room's own answer for the same identity, so a store row the room does not
                    # have -- or a seated participant the store forgot -- is a figure and not a guess.
                    ["participant-live-rows", len(seated())]])
                # Take the seat back down before the leg returns, and wait for the publisher to notice: a
                # browser session still holding a connection when the engine is shut down is a port the
                # release gate has to explain, and an identity still in the hash is a store figure the next
                # leg would read.
                T("RoomService", "RemoveParticipant", {"room": LAYOUT_ROOM, "identity": eid})
                pub.join(LAYOUT_PUBLISH_SECONDS + 30)
                return out
            engine.leg(LAYOUT_LEG, {"room_composite": 1, "participant": 0, "track": 0}, layout_live)

            def subscriber_live():
                """Put a real subscriber in the room and read what it is handed.

                The battery had never opened a signaling socket of its own: every publisher it seats runs
                through the SDK in a browser, which turns the server's frames into `Room` objects before
                anything can be recorded, so the closest the harness came to a wire read was the SDP and
                stats a page reported back. This leg joins two peers over the ordinary `/rtc` path with
                hand-rolled protobuf decoding -- the same bounded field reader the signalling-limit legs
                use -- and files, for each surface a consumer can read, the values of
                `ParticipantInfo.kind_details` (field 18) that came through.

                Six surfaces rather than one because a field can go missing at any of three places and
                they are different findings: the claim may never be read off the token, the value may be
                held but not copied into the model, or the model may hold it and the encoder leave it out.
                A subscriber that sees nothing while `ListParticipants` answers the same on both engines is
                a signaling-port gap; the reverse is a store-grant gap. If only the wire surfaces differ,
                the mutation reached the room and the frame that carried it did not.

                Nothing here is timed. Frame *counts* are filed as witnesses that the accepted path ran --
                `update-landed` says the subscriber was told the new metadata -- while the graded rows are
                the distinct value sets, which cannot disagree because one engine announced a change twice.
                """
                out = {"api": [], "subscribe": [], "subscriber": {}}
                rc, rows, script = engine.run_node("subscriber.mjs", {
                    "LIVEKIT_URL": "http://127.0.0.1:%d" % engine.http_port,
                    "SUB_ROOM": SUB_ROOM, "SUB_SUBJECT_IDENTITY": SUB_SUBJECT,
                    "SUB_WATCHER_IDENTITY": SUB_WATCHER,
                    "SUB_KIND_DETAILS": json.dumps(list(SUB_KIND_DETAILS)),
                    "SUB_ADMIN_TOKEN": token("api", SUB_ROOM, room_list=True),
                    "SUB_SUBJECT_TOKEN": token(SUB_SUBJECT, SUB_ROOM, subscriber=True,
                                               top={"kindDetails": list(SUB_KIND_DETAILS)}),
                    "SUB_WATCHER_TOKEN": token(SUB_WATCHER, SUB_ROOM, subscriber=True)}, timeout=180)
                report = next((r for r in reversed(rows) if r.get("phase") == "report"), None)
                out["subscriber"] = {"exit": rc, "script": script, "report": report}
                if report is None:
                    # Filed as its own row rather than as six absent surfaces: a script that died before
                    # it asked anything would otherwise agree with the other engine having read nothing.
                    out["api"].append(["subscriber-script", "no-report", {}])
                    out["subscribe"].append(["report-absent", str(rc)])
                    return out
                for label, status in report["detail"]["calls"]:
                    # The bodies stay in `out["subscriber"]` (the record) and only the reply codes are
                    # graded here, because a reply body carries a `state` whose value belongs to how far
                    # the join had got when the call landed -- a figure of scheduling, not of the port.
                    out["api"].append([label, status, {}])
                surfaces = report["surfaces"]
                facts = report["facts"]
                out["subscribe"] = [["claim-minted", list(SUB_KIND_DETAILS)]] + [
                    ["kind-details-" + name, surfaces[name]["kind_details"]]
                    for name in SUB_SURFACES] + [
                    # Whether the surface produced a row at all, for the five reads whose answer is a
                    # fact about the room rather than a count of announcements.
                    ["row-present-" + name, surfaces[name]["rows"] > 0]
                    for name in SUB_SURFACES if name != "participant-update"] + [
                    ["both-joined", bool(facts["subject_joined"] and facts["watcher_joined"])],
                    # The witness the `absent` rows depend on: the subscriber was told the mutation, so a
                    # surface that carries no kind details was shown a row that had none.
                    ["update-landed", bool(facts["update_landed"])],
                    ["name-landed", bool(facts["name_landed"])],
                    ["parse-errors", facts["parse_errors"]],
                    ["close-clean", [report["detail"]["subject"]["close_code"],
                                     report["detail"]["watcher"]["close_code"]]]]
                # Filed, not graded: how long the room took to stop listing the two seats after both
                # sockets closed is a teardown figure, and the two engines are not required to agree on
                # when a departed participant leaves the listing.
                def seats():
                    _, pl = engine.twirp("RoomService", "ListParticipants", {"room": SUB_ROOM})
                    rows = (pl.get("participants") or []) if isinstance(pl, dict) else []
                    return [p for p in rows if p.get("identity") in (SUB_SUBJECT, SUB_WATCHER)]

                out["subscriber"]["seats_released"] = engine.poll_until(lambda: not seats(), 15)
                return out
            engine.leg(SUB_LEG, {"room_composite": 0, "participant": 0, "track": 0},
                       subscriber_live)

            def webhook_bodies():
                """Read back every body one ordinary session provoked, field by field.

                The sink has been holding these deliveries since the harness had a sink: the join, the two
                publications and the room's own start and finish arrive at the same endpoint as the egress
                events, and the handler files each one's whole parsed body. What never happened was *looking*
                at them -- both stats filters keep `egress*` rows, and every other webhook column is keyed by
                egress id -- so the shape of a `participant_joined` body on this engine has been carried by the
                row builder's unit tests rather than by a delivery.

                That matters more than a fifth control method would, because the body is the whole interface.
                A customer's endpoint cannot ask the server for the field it did not receive; it reads what
                arrives. So this leg files one row per delivery -- the event, where it was sent, the fields it
                arrived with, the receiver's own verdict on its token, the shape of its id, and the normalised
                body -- and asks the two engines to agree on all of it. Per-run values are masked by the
                driver's own `norm`, which is what lets a body compare at all: a room sid is minted fresh on
                both sides, while the presence of a `roomSid` key is not.

                Nothing in the sequence is invented, and three figures say whether the window was long
                enough: `stable` (the stream stopped changing), `complete` (all five families landed) and
                `settled` (both, which is the only reading in which a missing family could not have been a
                tail the leg walked away from). The three provocation witnesses say the same about the calls
                underneath, so a body missing on both sides reads as a leg that failed rather than as an
                agreement.
                """
                out = {"api": [], "webhook_bodies": [], "webhook": {}}
                T = engine.twirp
                with engine.lock:
                    # Deliveries from earlier legs speak about other rooms and are filtered out below, but the
                    # offset is kept anyway: it is the figure that says this leg's rows are its own.
                    base = len(engine.events)

                def mine():
                    with engine.lock:
                        return [e for e in engine.events[base:]
                                if webhook_room(e.get("info"), e.get("body")) == WEB_ROOM]

                def view(row):
                    """One delivery, as the grader sees it.

                    `WEB_ROOM_COUNTS` is masked only on the bodies whose count is a figure of the engines' snapshot
                    cadence, so the compared value is the one the server decided rather than the one its scheduler
                    handed back. Which rows those are depends on `room.enable_full_room_in_webhooks` -- see
                    `WEB_MIDFLIGHT_OFF`/`WEB_MIDFLIGHT_ON` above: with the leaf off a track body carries no
                    occupancy field to star, with it on the two arms read *different rooms* for that notice, which
                    is the fact this round grades. The departure notice is in neither tuple: its count is the
                    snapshot the removal ran against, which is the ordering fact the leg was written to compare.
                    Masking a key `norm` would not have visited is a no-op, which is why the set is chosen per row
                    instead of the dict being rewritten first.

                    `norm_participants` then runs over the whole body, which is the treatment the driver has
                    given the same fields on the API side since round II: a publication's codec `cid` is the
                    browser's own msid, so it is a fresh UUID on every session of every arm and says nothing
                    about either engine, while its presence and its emptiness still compare. The track
                    multiset inside a `participant_joined` body gets the same ordering allowance the
                    participant reads have, because pinned Go dispatches each track in its own goroutine.
                    """
                    ev = str(row.get("event"))
                    return norm_participants(norm(
                        row.get("body"),
                        VOLATILE_ITEMS | (WEB_ROOM_COUNTS if ev in WEB_MIDFLIGHT else set())))

                status, payload = T("RoomService", "CreateRoom", {
                    "name": WEB_ROOM, "metadata": WEB_METADATA,
                    "emptyTimeout": WEB_EMPTY_TIMEOUT,
                    "departureTimeout": WEB_DEPARTURE_TIMEOUT,
                    "maxParticipants": WEB_MAX_PARTICIPANTS})
                out["api"].append(["CreateRoom", status, payload])
                sid = payload.get("sid") if isinstance(payload, dict) else None
                if str(status) == "200" and sid:
                    engine.room_sids[WEB_ROOM] = sid
                # The dwell is the leg's other knob. It is measured rather than assumed -- the receipt files the
                # seconds actually slept and, beside them, the sink's own clock for every delivery -- because what
                # the leg claims is about *when the notice was answered*, and only the clock can say. Note what it
                # is placed to move: the wait sits between the CreateRoom reply and the browser joining, so a long
                # dwell delays the arrival as well as the publication. Round IX measured the consequence at
                # `DWELL=6`: the publication notice landed at create+8.05s, which is 1.1s after that run's own join,
                # so the oracle was still inside its interval and both arms served the seed. The past-window case is
                # filed in these runs by the *withdrawal* notice instead (1/1 on both arms near create+35s), which is
                # what shows a snapshot that advances rather than one frozen at construction.
                create_t = round(time.monotonic() - engine.t0, 2)
                dwb = time.monotonic()
                if WEB_DWELL_SECONDS:
                    time.sleep(WEB_DWELL_SECONDS)
                dwell = round(time.monotonic() - dwb, 2)
                # A browser join, two publications, and the page closing -- the same call the egress legs
                # publish through, with no recording policy on the room, so nothing here launches a recorder.
                joined_after = time.time_ns() // 1_000_000
                pub = leg_publish(engine, WEB_ROOM, join="sdk")
                joined_before = time.time_ns() // 1_000_000
                out["api"] = out["api"] + pub.get("api", [])
                # The leg's own witnesses that the sequence ran, all three read off the server's answers
                # rather than off the deliveries they are here to explain.
                published = bool(pub.get("publish")) and all(p["exit"] == 0
                                                              for p in pub["publish"])
                listed = max([v.get("count") or 0 for v in (pub.get("tracks_live") or [])] or [0])
                rows, events, prev = [], [], None
                stable, complete, settled, seconds = False, False, False, 0
                began, until = time.monotonic(), time.monotonic() + WEB_SETTLE_SECONDS
                while time.monotonic() < until:
                    rows = mine()
                    events = sorted(str(r.get("event")) for r in rows)
                    seconds = int(time.monotonic() - began)
                    # Two figures, because the leg is asked two different questions. `stable` is about the
                    # harness: the delivery stream stopped moving, so the inventory below is a finished one
                    # rather than a snapshot of a tail still arriving. `complete` is about the engine: every
                    # family this sequence is written to provoke actually landed. The leg leaves the window
                    # only when both hold, which is what stops an arm that never emits `room_finished` from
                    # reading as a leg that stopped looking -- and the cost of that honesty is that a short
                    # arm spends the whole window, bounded above rather than open.
                    stable = prev is not None and prev == events \
                            and time.monotonic() - began >= WEB_MIN_SETTLE_SECONDS
                    complete = set(WEB_EVENTS) <= set(events)
                    if stable and complete:
                        settled = True
                        break
                    prev = events
                    time.sleep(1)
                seconds = int(time.monotonic() - began)
                # And that the room really went away, which is the only way this receipt can say
                # `room_finished` was owed rather than merely expected.
                _, listing = T("RoomService", "ListRooms", {})
                names = [r.get("name") for r in (listing.get("rooms") or [])
                         if isinstance(r, dict)] if isinstance(listing, dict) else []
                out["webhook"] = {
                    "baseline_rows": base, "count": len(rows), "kinds": events,
                    "stable": stable, "complete": complete, "settled": settled,
                    "seconds": seconds, "window": WEB_SETTLE_SECONDS,
                    "create_answered": bool(sid),
                    "publisher_published": published, "tracks_listed_live": listed,
                    "room_still_listed": WEB_ROOM in names,
                    # A body the handler could not parse is filed as `{"unparsed": ...}` by the sink itself.
                    # Counting them here is what stops a leg whose deliveries were all truncated to a 120-byte
                    # prefix from comparing two equal prefixes and calling the inventory graded.
                    "unread": sum(1 for r in rows if "unparsed" in (r.get("body") or {})),
                    # The room occupancy each body carried, before this leg's mask. A count taken while a peer
                    # was arriving is a figure of the server's publish cadence, which is why the graded body
                    # stars it; but starring it leaves the receipt unable to say *what* it starred, and "the key
                    # is absent because the engine counted nobody" is a different claim from "because the engine
                    # never fills the field" -- so the raw pair is filed beside the inventory rather than inside
                    # it. On the departure row the two agree, since that row is graded whole.
                    "room_counts": [[r.get("event")] + raw_room_counts(r.get("body")) for r in rows],
                    # What this leg was armed with, filed beside what it observed. The mask rule and the shape of a
                    # track body are both functions of the config leaf, so a receipt that does not say which leaf it
                    # ran under cannot be read against another round's; and the clock below only means something
                    # next to the dwell the run actually slept.
                    "full_room": WEB_FULL_ROOM, "dwell_armed": WEB_DWELL_SECONDS,
                    "dwell_seconds": dwell, "create_t": create_t,
                    # Each delivery's arrival, in seconds after this leg's CreateRoom, from the sink's own monotonic
                    # clock. The figures are why an arm's occupancy is what it is: a track notice answered 1.4 s after
                    # the create sits inside one snapshot interval on both engines, and one answered 8.9 s after it
                    # does not. Not compared -- two engines' clocks are not a parity cell -- filed so that a reader of
                    # the DIFF can see the interleaving the DIFF came out of.
                    "clock": [[r.get("event"), round((r.get("t") or 0) - create_t, 2)] for r in rows]}
                # Check raw identities before normalization. A cold browser can
                # miss emptyTimeout and end up joining a newly created room.
                stamps = []
                for row in rows:
                    body = row.get("body") or {}
                    if not sid or (body.get("room") or {}).get("sid") != sid:
                        raise RuntimeError("webhook did not belong to the created room")
                    if row.get("event") in ("participant_joined", "participant_left"):
                        stamp = ((body.get("participant") or {}).get("attributes") or {}).get(
                            "lk.rtc.joinRequestTime")
                        if not (isinstance(stamp, str) and stamp.isascii() and stamp.isdigit()
                                and len(stamp) == 13 and joined_after <= int(stamp) <= joined_before):
                            raise RuntimeError("webhook join timestamp outside publisher session")
                        stamps.append(stamp)
                if len(stamps) != 2 or stamps[0] != stamps[1] or stamps[0] != pub["join_stamp"]:
                    raise RuntimeError("webhook join timestamp changed or missing")
                out["webhook_bodies"] = [[r.get("event"), r.get("path"), r.get("ctype"),
                                          r.get("agent"), header_names(r.get("headers")),
                                          r.get("jwt"), event_id_shape(r.get("body")), view(r)]
                                         for r in rows]
                return out
            engine.leg(WEB_LEG, {"room_composite": 0, "participant": 0, "track": 0},
                       webhook_bodies)

            def stalled_sink():
                """One event, one endpoint that is slow rather than broken, and a count of what it took.

                The room is created here rather than inherited from a publisher leg: the leg's whole figure
                is an arrival count for one room, and a dedicated room is what makes the number mean one
                event. Nothing is injected — `CreateRoom` and `StartRoomCompositeEgress` are the public
                Twirp path, and the sink is the same listener every other leg's webhooks arrive on.
                """
                out = {"api": []}
                cr_status, cr_payload = engine.twirp("RoomService", "CreateRoom",
                                                    {"name": STALL_ROOM})
                out["api"].append(["CreateRoom", cr_status, cr_payload])
                if cr_status == 200 and isinstance(cr_payload, dict) and cr_payload.get("sid"):
                    engine.room_sids[STALL_ROOM] = cr_payload["sid"]
                engine.arm_stall(STALL_ROOM, STALL_EVENT)
                st, pl = engine.twirp("Egress", "StartRoomCompositeEgress", {
                    "roomName": STALL_ROOM, "preset": "H264_720P_30",
                    "fileOutputs": [{"filepath": "api/stall.ogg"}]})
                out["api"].append(["StartRoomCompositeEgress", st, pl])
                eid = (pl.get("egress_id") or pl.get("egressId")) if isinstance(pl, dict) else None
                if not eid:
                    # No record means no terminal webhook, and an arrival count of nothing is the reading
                    # the eleventh gate exists to refuse. Say so in the column instead of filing silence:
                    # red1 booted this leg before the room existed and came back 404, and the gate is what
                    # turned that into a FAIL rather than a green matrix about nothing.
                    out["api"].append(["stall-no-egress", st,
                                       pl if isinstance(pl, dict) else {}])
                    return out
                engine.wait_updates([eid], "EGRESS_COMPLETE", 45)
                # Past the held answer on the oracle's side (which only lands when the endpoint stops
                # thinking) and past one backoff step on a side that timed the attempt out, so both
                # readings have arrived before the snapshot is taken.
                time.sleep(STALL_SECONDS + 15)
                out["stall"] = engine.stall_facts()
                # Graded as its own derived figure, the way the recorder leg's converged read is: the
                # arrival count is the finding, and naming it keeps a green matrix from resting on a
                # column that happens to notice the duplicate.
                out["stall_attempts"] = out["stall"]["attempts"]
                out["api"].append(["ListEgress-stalled", *engine.twirp(
                    "Egress", "ListEgress", {"egressId": eid})])
                return out
            engine.leg("stalled-sink-webhook",
                       {"room_composite": 1, "participant": 0, "track": 0}, stalled_sink)
        else:
            # --- C368-hh diag8. Go's auto launch failure is a webhook of its own: when the composite/
            # participant/track request cannot reach a worker, `rtc.StartParticipantEgress` and
            # `StartTrackEgress` synthesise an EGRESS_FAILED info (room id/name + the request arm,
            # no egress id, no started_at) and send `egress_ended` with `error` set to the launch
            # error, with no analytics record and nothing stored. pkg/rtc/egress.go:44-58, :104-116.
            # Every committed leg runs with a worker, so nothing grades this branch.
            def no_worker_auto():
                out = leg_publish(engine, "ae-fail", join="sdk",
                                  room_config={"egress": {
                                      "participant": RECORDING["participant"],
                                      "tracks": RECORDING["tracks"]}})
                out["api"].append(["ListEgress-all", *engine.twirp("Egress", "ListEgress", {})])
                seen = [e for e in engine.events
                        if str(e.get("event") or "").startswith("egress")]
                out["fail_events"] = [[e.get("event"), e.get("path"),
                                       json.dumps(e.get("body"), sort_keys=True)] for e in seen]
                return out
            engine.leg("auto-egress-no-launcher", {"room_composite": 0, "participant": 0,
                                                   "track": 0}, no_worker_auto)
            leg_no_worker(engine)
    except Exception as error:
        engine.report["error"] = type(error).__name__ + ": " + str(error)
        engine.report["error_trace"] = "".join(
            traceback.format_exception(type(error), error, error.__traceback__)[-6:])[-1200:]
    engine.stop()
    return engine.report


def check_webhook_layers(track, sources):
    """Publication can precede RTP. Check every observed binding against this SDK session."""
    layers = track.get("layers") or []
    codecs = track.get("codecs") or []
    if not layers or not codecs or layers != codecs[0].get("layers"):
        raise ValueError("webhook video and primary codec layers disagree")
    if len(layers) != len(sources) or {l.get("rid") for l in layers} != set(sources):
        raise ValueError("webhook layer RIDs differ from live SDK publication")
    for layer in layers:
        source = sources[layer.get("rid")]
        primary, repair = layer.get("ssrc"), layer.get("repairSsrc")
        if primary and primary != source["ssrc"]:
            raise ValueError("webhook primary SSRC differs from SDK stream")
        if repair and (not primary or repair != source.get("repairSsrc")):
            raise ValueError("webhook repair SSRC differs from SDK stream")


def check_sdk_layers(tracks, reports):
    """Verify each live binding against this publisher before comparing engines."""
    sent = {r["ssrc"]: r for r in reports if r.get("kind") == "video" and r.get("ssrc")}
    for track in tracks:
        if track.get("type") != "VIDEO":
            continue
        layers = track.get("layers") or []
        codecs = track.get("codecs") or []
        if not layers or not codecs or layers != codecs[0].get("layers"):
            raise ValueError("live video and primary codec layers disagree")
        seen = set()
        for layer in layers:
            primary, repair = layer.get("ssrc"), layer.get("repair_ssrc")
            source = sent.get(primary)
            if not source or primary in seen or not source.get("packetsSent"):
                raise ValueError("live layer has no unique sending SDK stream")
            seen.add(primary)
            if layer.get("rid") and layer["rid"] != source.get("rid"):
                raise ValueError("live layer RID differs from SDK stream")
            # Chrome reserves an RTX SSRC before any repair packet is sent.
            # A nonzero binding must refer to this exact primary stream.
            if repair and repair != source.get("repairSsrc"):
                raise ValueError("live repair SSRC differs from SDK stream")


def leg_publish(engine, room, join="sdk", preset=None, room_config=None, precreate=None,
                sessions=1, recorder=False, publish_seconds=None, verify_tracks=False):
    api = []
    if precreate is not None:
        api.append(["CreateRoom", *engine.twirp("RoomService", "CreateRoom",
                                                {"name": room, "egress": precreate})])
    tok = token("pub-" + room, room, preset=preset, room_config=room_config, recorder=recorder)
    publishes, live, live_settled = [], [], []
    sdk_tracks = []
    join_stamp = None

    def peers(reply):
        status, payload = reply
        rows = (payload.get("participants") or []) if isinstance(payload, dict) else []
        return [p for p in rows if status == 200 and p.get("identity") == "pub-" + room]

    def read():
        return engine.twirp("RoomService", "ListParticipants", {"room": room})

    for _ in range(sessions):
        # Before every session, not just between them: a leg that reuses an earlier leg's room can
        # otherwise have its first wait satisfied by the *previous* session's peer, which is still
        # listed while the server works out that its browser is gone. That row is ACTIVE and holds a
        # track, so the wait returns at once, and the graded read that follows is answered either by
        # the departing peer or by this session's peer before it has announced anything. Waiting for
        # the identity to be absent is also what makes the launch count attributable to this leg.
        engine.wait(lambda: not peers(read()), "no publisher of this identity in the room", 30)
        # A leg that records needs the publisher to still be there when the worker's subscribe session
        # opens, so it may ask for a longer session than the run default.
        seconds = max(engine.publish_seconds, publish_seconds or 0)
        if join == "sdk":
            script, env = "publisher.mjs", {
                "LIVEKIT_URL": "http://127.0.0.1:%d" % engine.http_port,
                "LIVEKIT_TOKEN": tok, "PUBLISH_SECONDS": str(seconds)}
            # This leg writes Opus into Ogg and requires one track launch.
            # Never pass a VP8 payload to the audio-only container writer.
            if room.startswith(RECORD_PREFIX):
                env["PUBLISH_MEDIA"] = "audio"
            keep = VOLATILE_ITEMS
            accepted = lambda r: r.get("phase") in ("published", "closed")
        else:
            script, env = "whip-publisher.mjs", {
                "WHIP_URL": "http://127.0.0.1:%d" % engine.http_port,
                "WHIP_LEGS": json.dumps([{"name": room, "room": room, "token": tok}]),
                "WHIP_SECONDS": str(seconds)}
            keep = VOLATILE | {"location"}
            accepted = lambda r: "legs" in r
        # Read the room while the publisher is still in it: a read taken after the session closed
        # grades what a departing participant's teardown leaves behind, which is a different claim
        # from the one this leg makes. `tracks` below still records the later read separately.
        stop = threading.Event()
        snapshot = None
        with ThreadPoolExecutor(max_workers=1) as pool:
            publisher = pool.submit(engine.run_node, script, dict(env, RECORD_PROGRESS="1"), stop=stop)

            def observe():
                nonlocal snapshot
                if publisher.done():
                    raise RuntimeError("publisher exited before live read")
                reply = read()
                tracks = [t for p in peers(reply) if p.get("state") == "ACTIVE"
                          for t in (p.get("tracks") or [])]
                snapshot = reply if tracks else None
                return tracks

            def settled():
                # An audio-only snapshot of a two-track publication is an
                # intermediate state. Require both tracks in the same reply.
                tracks = observe()
                expected = ["AUDIO"] if env.get("PUBLISH_MEDIA") == "audio" else ["AUDIO", "VIDEO"]
                return (sorted(t.get("type", "") for t in tracks) == expected
                        and all(t.get("muted") is False for t in tracks)
                        and all(t.get("layers") and all(l.get("ssrc") for l in t["layers"])
                                for t in tracks if join == "sdk" and t.get("type") == "VIDEO"))

            try:
                engine.wait(observe, "publisher track present in the room", 60)
                live_settled.append(engine.poll_until(settled, 10))
                if snapshot is None or not live_settled[-1]:
                    raise RuntimeError("complete unmuted publication not observed before deadline")
                # Grade the very response that witnessed this live session.
                live.append(engine.listing("RoomService", "ListParticipants", {"room": room},
                                           "participants", deep=participants_read(LIVE_SESSION_TRANSIENT),
                                           reply=snapshot))
            except Exception as exc:
                stop.set()
                rc, rows, name = publisher.result()
                stages = [r["stage"] for r in rows if r.get("phase") == "progress"]
                raise RuntimeError(f"{exc} ({script}, exit={rc}, log={name}, "
                                   f"stage={stages[-1] if stages else 'unknown'})") from exc
            rc, rows, name = publisher.result()
        if join == "sdk":
            # Compare before norm() replaces all generated track SIDs.
            events = [event for row in rows if row.get("phase") == "published"
                      for event in row.get("log", []) if event.get("e") == "published"]
            actual = sorted((event["kind"].upper(), event["sid"]) for event in events)
            listed = sorted((t["type"], t["sid"]) for p in peers(snapshot)
                            if p.get("state") == "ACTIVE" for t in p.get("tracks", []))
            if rc or not live_settled[-1] or not actual or actual != listed:
                raise RuntimeError(f"SDK publication and live tracks did not match ({name})")
            active = [p for p in peers(snapshot) if p.get("state") == "ACTIVE"]
            if len(active) != 1:
                raise RuntimeError("expected one live SDK publisher")
            reports = [s for r in rows if r.get("phase") == "published" for s in r.get("reports", [])]
            check_sdk_layers(active[0]["tracks"], reports)
            sent = {r["ssrc"]: r for r in reports if r.get("kind") == "video" and r.get("ssrc")}
            for track in active[0]["tracks"]:
                if track.get("type") == "VIDEO":
                    engine.sdk_video_sources[track["sid"]] = {
                        layer.get("rid"): sent[layer["ssrc"]] for layer in track["layers"]}
            join_stamp = (active[0].get("attributes") or {}).get("lk.rtc.joinRequestTime")
            if verify_tracks:
                sdk_tracks.extend(sid for _, sid in actual)
        kept = [norm(r, keep) for r in rows if accepted(r)]
        # `whip-publisher.mjs` ends with one {"legs": [...]} report while `publisher.mjs` prints its
        # figures directly, so the wrapper is unwrapped here: both scripts then contribute one row
        # per publishing session, which is what the reductions below read.
        publishes.append({"script": name, "exit": rc,
                          "legs": [inner for row in kept
                                   for inner in (row["legs"] if isinstance(row.get("legs"), list)
                                                else [row])]})
    return {"api": api, "publish": publishes, "stats": browser_stats(publishes),
            "wire": wire_codecs(publishes), "neg": sdp_negotiation(publishes),
            "answer_order": answer_orders(publishes), "tracks_live": live,
            "live_settled": live_settled, "sdk_tracks": sdk_tracks, "join_stamp": join_stamp}


def leg_stop(engine):
    """Stop a record that is still running, once per answer a recorder can give.

    Every other leg either stops nothing or stops a record that had already ended, which leaves the
    operator-initiated half of the egress API ungraded on a live record: what a server publishes on the
    `EgressHandler` topic, how many times it publishes it when the answer is a refusal or a hang, and
    what the store, the listing and the webhook each hold afterwards. The pinned server asks the handler
    first and consults the record only to classify a failure (`egress.go:384-400`), so an answer shape
    the worker never gave before is a path neither engine has been graded on.

    Four rooms, four shapes. `answer` holds the record the room's own automatic policy launched, which
    is the production shape the question is about; the other three run on records the public API started
    directly, because what is under test there is the stop rather than a second copy of the launch path.
    """
    out = {"api": [], "stops": [], "stop_series": []}
    T = engine.twirp

    def launched(room):
        return [r["egress_id"] for r in engine.entered() if r.get("room_name") == room]

    pub = leg_publish(engine, STOP_ROOMS["answer"], join="sdk",
                      room_config={"egress": {"participant": RECORDING["participant"]}})
    # The publisher's own witnesses are kept, as in every other SDK leg: this leg's stop rides on a
    # launch the room policy made for a real track, so the media behind it belongs in the matrix.
    out.update({k: v for k, v in pub.items() if k != "api"})
    out["api"] = list(pub.get("api", []))
    for mode in ("error", "exhaust", "silent"):
        room = STOP_ROOMS[mode]
        out["api"].append(["CreateRoom-" + mode,
                           *T("RoomService", "CreateRoom", {"name": room})])
        out["api"].append(["StartRoomCompositeEgress-" + mode, *T(
            "Egress", "StartRoomCompositeEgress", {
                "roomName": room, "preset": "H264_720P_30",
                "fileOutputs": [{"filepath": "stop/%s.ogg" % mode}]})])

    egress_ids = []
    for mode in STOP_MODES:
        room = STOP_ROOMS[mode]
        # Found by the room its launch named: these ids are minted per run, and the two launch paths
        # hand back different bodies (a policy launch answers nothing to the caller at all).
        engine.wait(lambda: bool(launched(room)), "record launched in " + room, 60)
        eid = launched(room)[-1]
        egress_ids.append(eid)
        engine.wait(lambda: [r for r in engine.rows("io_update")
                             if r["egress_id"] == eid
                             and r.get("status") == "EGRESS_ACTIVE"],
                    "record of %s reached EGRESS_ACTIVE" % room, 60)
        started = time.monotonic()
        status, payload = T("Egress", "StopEgress", {"egressId": eid}, timeout=STOP_TIMEOUT)
        elapsed = round(time.monotonic() - started, 3)
        out["api"].append(["StopEgress-" + mode, status, payload])
        out["api"].append(["ListEgress-stopped-" + mode,
                           *T("Egress", "ListEgress", {"egressId": eid})])
        out["stop_series"].append([mode, elapsed, sorted(
            str(r.get("wire_budget_ns")) for r in engine.rows("stop") if r.get("mode") == mode)])
        if mode == "answer":
            # A second operator on the same live record. The handler is still registered, so this is
            # the one place the battery can see whether a server asks its recorder before it reads the
            # status it already has.
            again = time.monotonic()
            out["api"].append(["StopEgress-answer-again",
                               *T("Egress", "StopEgress", {"egressId": eid},
                                  timeout=STOP_TIMEOUT)])
            out["stop_series"].append(["answer-again", round(time.monotonic() - again, 3), ""])
    # What each server actually put on the handler topic, as the recorder saw it: one row per request,
    # keyed by the shape that answered and the ordinal the worker counted it at. The depth is the
    # behaviour figure -- a retry that never happened cannot hide inside a multiset of nothing -- while
    # the budget each attempt carried stays in `stop_series`, where a jitter figure cannot become a
    # parity claim. `has_deadline` is graded too: an engine that published a stop with no expiry left
    # the recorder free to hold the request open past any bound the caller meant to set.
    mine = set(egress_ids)
    out["stops"] = jsort([[r.get("mode"), r.get("attempt"), r.get("has_deadline")]
                          for r in engine.rows("stop") if r.get("egress_id") in mine])
    # Whether each of the four launches really armed its handler topic. A leg whose registrations failed
    # would still file a plausible-looking `stops` column -- from the one shape that did arm -- so the
    # arm itself is witnessed, per kind, rather than inferred from the reply the caller got.
    out["stop_register"] = jsort([[r.get("kind"), r.get("mode"), r.get("phase")]
                                  for r in engine.rows()
                                  if r.get("phase") in ("stop_register", "stop_register_failed")])
    return out


def leg_stream(engine):
    """Add or drop an output on a record that is still running, once per shape the handler leaves open.

    The stop leg proved the server asks its recorder before it reads the status it already has. This leg
    asks the same question of the *other* method on that service, for two reasons. The pinned proxy for it
    shares Stop's status switch but not its timeout remap -- `egress.go:371-377` converts an unanswered
    stop into a timeout in a deferred closure, and the update above it has no such defer -- so a port that
    factors the two together gives one of them the wrong body. And the method is deprecated-but-mapped:
    the ledger's `API:Egress.UpdateStream` row is open with every verification level NOT_RUN, because no
    committed leg ever had a witness that answered it.

    Four rooms, four shapes, none of them a repeat of the stop leg's. `answer` is a recorder that reports
    the new output list through IOInfo before it replies, which is the only way this battery can see a
    result update land in the store from the API side rather than from the recorder's own series. `error`
    is a refusal, which the proxy re-reports verbatim while the record is live and replaces with its own
    invalid-status verdict once the record has ended -- the pair of bodies the status switch decides.
    `silent` is a claim nobody answers. `unregistered` is the one shape with no handler at all: the launch
    accepted the job and never armed the update topic, so the request has nowhere to go and every body an
    operator gets is the client's own complaint about it.

    Nothing here validates the request against the record's outputs, because neither pinned proxy does:
    the composite launches carry file outputs while the update adds stream urls, which is exactly the
    unmolested pass-through the leg is about. An engine that refused a stream output on a file-only job
    would be reporting a rule the oracle does not have, and the body it answers with would say so.
    """
    out = {"api": [], "streams": [], "stream_series": [], "stream_register": [],
           "stream_urls": [], "stream_status": []}
    T = engine.twirp

    def launched(room):
        return [r["egress_id"] for r in engine.entered() if r.get("room_name") == room]

    egress_ids = {}
    for mode in STREAM_MODES:
        room = STREAM_ROOMS[mode]
        out["api"].append(["CreateRoom-" + mode,
                           *T("RoomService", "CreateRoom", {"name": room})])
        out["api"].append(["StartRoomCompositeEgress-" + mode, *T(
            "Egress", "StartRoomCompositeEgress", {
                "roomName": room, "preset": "H264_720P_30",
                "fileOutputs": [{"filepath": "stream/%s.ogg" % mode}]})])
        engine.wait(lambda: bool(launched(room)), "record launched in " + room, 60)
        egress_ids[mode] = launched(room)[-1]
        if mode in STREAM_TERMINAL_MODES:
            # The recorder reported this record finished, twice, before it answered the launch -- active
            # and then terminal -- so the state the status switch is about to read is already in the store
            # and the ordinary series will not undo it.
            engine.wait(lambda: [r for r in engine.rows("io_update")
                                 if r["egress_id"] == egress_ids[mode]
                                 and r.get("kind") == "stream-end"
                                 and r.get("status") == "EGRESS_COMPLETE"],
                        "record of %s written terminal" % room, 60)
        else:
            engine.wait(lambda: [r for r in engine.rows("io_update")
                                 if r["egress_id"] == egress_ids[mode]
                                 and r.get("status") == "EGRESS_ACTIVE"],
                        "record of %s reached EGRESS_ACTIVE" % room, 60)

    for mode in STREAM_MODES:
        eid = egress_ids[mode]
        started = time.monotonic()
        status, payload = T("Egress", "UpdateStream",
                            {"egressId": eid, "addOutputUrls": [STREAM_URL]},
                            timeout=STREAM_TIMEOUT)
        out["api"].append(["UpdateStream-" + mode, status, payload])
        out["stream_series"].append([mode, round(time.monotonic() - started, 3), sorted(
            str(r.get("wire_budget_ns")) for r in engine.rows("stream")
            if r.get("mode") == mode)])
        out["stream_urls"].append([mode + "-after-add", stream_urls_of(payload)])
        # Then what the record looks like to anyone who asks for it afterwards: the status the switch will
        # read on the next call, and whether the update the caller just made is in the stored object at
        # all. For `answer` this is the whole point -- a recorder reported a new output list through
        # IOInfo, so the listing has to carry it -- and for the other shapes it witnesses that a call which
        # never reached a handler changed nothing.
        status2, listed = T("Egress", "ListEgress", {"egressId": eid})
        out["api"].append(["ListEgress-streamed-" + mode, status2, listed])
        out["stream_urls"].append([mode + "-listed", stream_urls_of(listed)])
        out["stream_status"].append([mode, sorted(
            str(it.get("status")) for it in (listed.get("items") or [])
            if isinstance(it, dict))])
        if mode == "answer":
            # The same recorder, asked to drop what it just added: the second reply is the one that shows
            # whether a server answers with what its recorder reported or with something it assembled from
            # the request.
            again = time.monotonic()
            status, payload = T("Egress", "UpdateStream",
                                {"egressId": eid, "removeOutputUrls": [STREAM_URL]},
                                timeout=STREAM_TIMEOUT)
            out["api"].append(["UpdateStream-answer-remove", status, payload])
            out["stream_series"].append(["answer-remove", round(time.monotonic() - again, 3), sorted(
                str(r.get("wire_budget_ns")) for r in engine.rows("stream")
                if r.get("mode") == mode and r.get("attempt") == 2)])
            out["stream_urls"].append(["answer-remove-after", stream_urls_of(payload)])

    # Two records no launch ever made, which is the reload's own half of the switch: the first has a name
    # the store has never heard, the second has no name at all, and the topic string a server builds for
    # an empty id is the one part of this call neither engine was ever graded on.
    for label, eid in (("unknown", "ae-stream-no-such-record"), ("empty", "")):
        started = time.monotonic()
        status, payload = T("Egress", "UpdateStream",
                            {"egressId": eid, "addOutputUrls": [STREAM_URL]},
                            timeout=STREAM_TIMEOUT)
        out["api"].append(["UpdateStream-" + label, status, payload])
        out["stream_series"].append([label, round(time.monotonic() - started, 3), ""])

    # What each server actually put on the handler topic, per shape and per ordinal, with the deadline the
    # request carried -- the same three figures the stop leg grades, on a method whose ladder nobody has
    # watched before. `streams` stays empty for `unregistered` by construction, which is the witness.
    mine = set(egress_ids.values())
    out["streams"] = jsort([[r.get("mode"), r.get("attempt"), r.get("has_deadline"),
                             r.get("add_urls"), r.get("remove_urls")]
                            for r in engine.rows("stream") if r.get("egress_id") in mine])
    # Whether each launch armed the update topic. A leg whose registrations all failed would still file a
    # full `streams` column from the shapes that did arm, so the arm is witnessed per kind.
    out["stream_register"] = jsort([[r.get("kind"), r.get("mode"), r.get("phase")]
                                   for r in engine.rows()
                                   if r.get("phase") in ("stream_register", "stream_register_failed",
                                                          "stream_no_register")])
    return out


def leg_race(engine):
    """Report a status for a record the server has not registered yet.

    Every other leg in the battery is a recorder that answers the launch first and updates afterwards, so
    the server's own create is always the record's first write and the create path's room-set entry is
    never questioned. That ordering is a product behaviour with a customer-visible consequence: the
    keyspace only makes a recording findable from its room when it is *stored*, and the update path writes
    the record without touching the room's set. A recorder that reports before it answers -- which is what
    a recorder that publishes its first frame inside the StartEgress handler does, and what one that died
    and reported its final status on the way out does -- inverts it, and then the create meets a record it
    already has.

    Two orderings, one per room. `pre` rides the room's own automatic policy launch, because that is the
    scheduling path the round is about: the policy makes the launch, the recorder reports ACTIVE before it
    returns, and the server's registration arrives second. `terminal` rides a public-API launch and reports
    only `EGRESS_COMPLETE`, with an end stamp, before the caller's start has even been answered -- so the
    record's whole life is one write that the server never created. The shape is fixed by construction
    rather than by a sleep: a write issued before the handler returns cannot follow the reply.

    The figures are the broker's own, taken straight off the keyspace rather than through either engine's
    API, alongside the read each engine will give an operator for the same record. Whether the create was
    treated as a duplicate is graded from the delivery series (`egress_started` is emitted by the create
    path alone), which both witnesses the dedupe and keeps the claim out of the harness's hands.
    """
    out = {"api": [], "race": [], "egress_keys": []}
    T = engine.twirp

    def launched(room):
        return [r["egress_id"] for r in engine.entered() if r.get("room_name") == room]

    pub = leg_publish(engine, RACE_ROOMS["pre"], join="sdk",
                      room_config={"egress": {"participant": RECORDING["participant"]}})
    out.update({k: v for k, v in pub.items() if k != "api"})
    out["api"] = list(pub.get("api", []))
    terminal = RACE_ROOMS["terminal"]
    out["api"].append(["CreateRoom-terminal", *T("RoomService", "CreateRoom", {"name": terminal})])
    out["api"].append(["StartRoomCompositeEgress-terminal", *T(
        "Egress", "StartRoomCompositeEgress", {
            "roomName": terminal, "preset": "H264_720P_30",
            "fileOutputs": [{"filepath": "race/terminal.ogg"}]})])

    raced = {}
    for mode in RACE_MODES:
        room = RACE_ROOMS[mode]
        engine.wait(lambda: bool(launched(room)), "race launch in " + room, 60)
        raced[mode] = launched(room)[-1]
    mine = set(raced.values())
    # The `pre` record still runs its ordinary series after the early write, so the leg is only settled
    # once that has ended; the `terminal` record ends with the one write and is settled by its presence.
    engine.wait(lambda: len([r for r in engine.rows("io_race")
                             if r.get("egress_id") in mine]) == len(RACE_MODES)
                and [r for r in engine.rows("io_update") if r["egress_id"] == raced["pre"]
                     and r.get("status") == "EGRESS_COMPLETE"],
                "both orderings written and the pre record ended", 60)
    for mode in RACE_MODES:
        room, eid = RACE_ROOMS[mode], raced[mode]
        # Read twice through the public API: the room-scoped listing is the surface the ordering decides,
        # and the by-id read is what proves the record the listing cannot see is in the store at all.
        out["api"].append(["ListEgress-room-" + mode, *T("Egress", "ListEgress",
                                                         {"roomName": room})])
        out["api"].append(["ListEgress-id-" + mode, *T("Egress", "ListEgress",
                                                       {"egressId": eid})])
        # And once off the broker, with neither engine's read layer in the way: does the record exist in
        # the active hash, does its room name it, and did the end marker get written by a create or only
        # by the update? `SMEMBERS` of the room set is the figure the leg was built for.
        replies = redis_commands(engine.redis_port, [
            ["SELECT", engine.redis_db], ["HEXISTS", "egress", eid],
            ["SMEMBERS", "egress:room:" + room], ["HEXISTS", "ended_egress", eid],
            ["HGET", "ended_egress", eid]])
        text = lambda v: v.decode() if isinstance(v, bytes) else v
        marker = text(replies[4])
        # One flat row per figure, each naming the ordering it describes: the shapes are the same on both
        # modes and only the values separate them, so an unlabelled multiset could not show which read
        # came from which, and a missing figure is a leg that stopped looking.
        out["egress_keys"].extend([
            ["hexists-egress", mode, int(text(replies[1]))],
            ["smembers-room", mode, sorted(norm(text(m)) for m in (replies[2] or []))],
            ["hexists-ended", mode, int(text(replies[3]))],
            # The value is `roomName|endedAt`; the stamp is wall clock, the room name is the figure.
            ["ended-value", mode, marker.split("|")[0] if marker else None]])
    # Raw rows, not jsort'ed text: the column assembly encodes this list with the same `jsort` every other
    # `detail` column goes through, so encoding here would nest a JSON string inside a JSON string. The gate
    # at `race_witnessed` parses one layer, so a double encoding made it read `[` where it expected the
    # ordering name and it failed on every run, including the ones that had raced correctly.
    out["race"] = [[r.get("mode"), r.get("status"), bool(r.get("ended_at")),
                    str(r.get("error")) == "<nil>"]
                   for r in engine.rows("io_race") if r.get("egress_id") in mine]
    return out


def browser_stats(publishes):
    """Client-side sighting of what RTP left the browser, reduced to one row per kind.

    Byte counters differ run to run; whether a kind ever sent a single packet does not, and that
    is what separates "the publisher never sent video" from "the server dropped it". Simulcast
    layers are merged away because Chromium retires a layer mid-session: a session that reported
    `h`+`q` and one that reported only `h` said the same thing about the media. The per-layer rows
    stay in the run transcript inside `detail.publish`.
    """
    out = []
    for entry in publishes:
        kinds = {}
        for leg in entry.get("legs", []):
            for rep in (leg.get("reports") or []) + (leg.get("sent") or []):
                seen = kinds.setdefault(rep.get("kind"), [False, False])
                seen[0] = seen[0] or (rep.get("bytesSent") or 0) > 0
                seen[1] = seen[1] or (rep.get("framesSent") or 0) > 0
        out.append(jsort([{"kind": k, "sent": s, "frames": f} for k, (s, f) in kinds.items()]))
    return out


def wire_codecs(publishes):
    """Per session, the codecs the publisher's own stats name for the streams that sent packets.

    This is the figure that tells a server-side stamping difference apart from a negotiation
    difference: if both engines made the browser write the same payload type, then any disagreement
    in a published `mime_type` belongs to the server. RTX and other repair streams are excluded
    because no engine names a publication by them, and a stream that carried no bytes is excluded
    too: Chromium counts a few zero-byte probe packets on a simulcast layer in one session and none
    in the next, which says nothing about either server. The filter is therefore the same
    `bytesSent > 0` the `stats` column uses.
    """
    out = []
    for entry in publishes:
        kinds = {}
        for leg in entry.get("legs", []):
            for rep in (leg.get("reports") or []) + (leg.get("sent") or []):
                mime = str(rep.get("codec") or "")
                if not mime or mime.lower().endswith("/rtx") or mime.lower() == "rtx":
                    continue
                if (rep.get("bytesSent") or 0) <= 0:
                    continue
                kinds.setdefault(rep.get("kind"), set()).add(mime)
        out.append(jsort([{"kind": k, "codecs": sorted(v)} for k, v in kinds.items()]))
    return out


def sdp_negotiation(publishes):
    """Per session, the audio payload order the publisher's own offer carried.

    Pinned Go names a published audio track by the first codec of that order: the receiver's
    `GetParameters().Codecs[0]` (`participant.go:2405-2415`) whose order comes from
    `setCodecPreferencesFromRemoteDescription` (`peerconnection.go:1272`). The offer is therefore
    the input to the identity this matrix grades, and reading it rules out "the two runs negotiated
    differently" as an explanation for a difference in the stored `mime_type`.

    Both publishing scripts report the descriptions of the pc they offered on, so every publish
    session contributes its offer order here. The server's *answer* order is the companion column
    (`answer_order`): pinned Go promotes a publisher's codec by writing receiver preferences
    (`configureReceiverCodecs`, `transport.go:3332-3378`, whose only effect is
    `tr.SetCodecPreferences`), and pion answers an offer in the offer's own order however the
    receiver is configured. A candidate that reorders the answer therefore differs here even where
    its stored `mime_type` agrees, which is the figure SPEC-0077 C368-k was written to catch.
    """
    out = []
    for entry in publishes:
        rows = [{"offer": str((leg.get("negotiation") or {}).get("offer", {}).get("order"))}
                for leg in entry.get("legs", [])
                if (leg.get("negotiation") or {}).get("offer", {}).get("order")]
        out.append(rows)
    return out


def answer_orders(publishes):
    return [str((leg.get("negotiation") or {}).get("answer", {}).get("order"))
            for entry in publishes for leg in entry.get("legs", [])
            if (leg.get("negotiation") or {}).get("answer", {}).get("order")]


# Seconds after the recorder participant's first published track at which ListRooms is read.
# Go refreshes the stored room doc through a cache proxy whose refresh interval is
# `roomUpdateInterval = 5 * time.Second` (pkg/rtc/room.go:68, protocol-stable
# utils/protoproxy.go:62-80, 141-155), so a read taken soon after a count changes can
# legitimately show the previous value. Sampling across that boundary is the only way to tell
# a bounded-stale read apart from a permanent disagreement; the session is held past the last
# offset so no sample can be taken against an already-empty room.
RECORDER_OFFSETS = (0.3, 2.0, 4.0, 6.0, 9.0, 12.0)


def leg_recorder(engine, room):
    """ListRooms across the life of a recorder-granted WHIP publisher.

    Go flips `active_recording` from the join grant (room.go:485-490) and recomputes it on
    every leave (room.go:1440-1455); the room carries no egress policy here, so the flag can
    only come from the participant. `ListRooms` is a pure store read (roomservice.go:123), so
    every figure below is the persisted projection rather than an in-process value.

    The same series also separates two different things that a single read cannot: whether an
    engine counts a dependent publisher at all (`Room.updateProto` filters NumParticipants by
    `!IsDependent()` but NumPublishers by nothing, room.go:1594-1603) and when it lets that
    count reach the stored room doc.
    """
    api = []
    # Measured wall-clock offsets per sample, so a reader can see the sample lands where the
    # label says it does. Kept out of the parity field because it differs by jitter, not fact.
    timeline = []
    series = []

    def sample(label, began):
        status, payload = engine.twirp("RoomService", "ListRooms", {"names": [room]})
        api.append(["ListRooms:" + label, status, payload])
        rows = payload.get("rooms") if isinstance(payload, dict) else None
        info = (rows or [{}])[0]
        series.append([label, status, info.get("num_participants"),
                       info.get("num_publishers"), info.get("active_recording")])
        timeline.append([label, round((time.monotonic() - began) * 1000)])

    def participants():
        status, payload = engine.twirp("RoomService", "ListParticipants", {"room": room})
        return (payload.get("participants") or []) if status == 200 and isinstance(payload, dict) else []

    began = time.monotonic()
    created = engine.twirp("RoomService", "CreateRoom", {"name": room})
    api.append(["CreateRoom", *created])
    sample("before", began)
    first = engine.listing("RoomService", "ListParticipants", {"room": room}, "participants",
                            deep=norm_participants)

    tok = token("rec-" + room, room, recorder=True)
    holder = []
    thread = threading.Thread(target=lambda: holder.append(engine.run_node(
        "whip-publisher.mjs", {
            "WHIP_URL": "http://127.0.0.1:%d" % engine.http_port,
            "WHIP_LEGS": json.dumps([{"name": "rec-" + room, "room": room, "token": tok}]),
            # The series must be sampled while the publisher is still in the room, so this
            # leg ignores a shorter --publish-seconds rather than reading an empty room.
            "WHIP_SECONDS": str(max(engine.publish_seconds,
                                    RECORDER_OFFSETS[-1] + 4))})))
    thread.start()
    try:
        engine.wait(lambda: [p for p in participants() if p.get("tracks")],
                    "recorder participant published a track", 60)
        t0 = time.monotonic()
        for off in RECORDER_OFFSETS:
            while time.monotonic() - t0 < off:
                time.sleep(.05)
            sample("t+%g" % off, began)
        during = engine.listing("RoomService", "ListParticipants", {"room": room}, "participants",
                            deep=norm_participants)
        api.append(["ListParticipants:during", 200, during])
    finally:
        thread.join()
    engine.wait(lambda: not participants(), "recorder participant gone", 60)
    sample("after", began)
    after = engine.listing("RoomService", "ListParticipants", {"room": room}, "participants",
                            deep=norm_participants)
    api.append(["ListParticipants:after", 200, after])
    recorder = []
    for item in during["items"]:
        decoded = json.loads(item)
        if (decoded.get("permission") or {}).get("recorder"):
            recorder.append([decoded.get("identity"), decoded.get("is_publisher"),
                             len(decoded.get("tracks") or [])])
    return {"api": api,
            "recorder_series": series, "recorder_timeline": timeline,
            "recorder_before": first["count"], "recorder_during": recorder,
            # The last in-session sample: state both engines must agree on once every
            # debounce has elapsed. Compared as its own figure so a freshness difference
            # cannot masquerade as a semantic one, or hide behind it.
            "recorder_converged": series[len(RECORDER_OFFSETS)], "recorder_after": after["count"]}


def recorder_sighted(leg):
    """Whether the recorder leg actually saw the thing it claims to grade."""
    d = leg.get("detail") or {}
    series = d.get("recorder_series") or []
    session = [s for s in series if s[0] not in ("before", "after")]
    return (len(session) == len(RECORDER_OFFSETS)
            # [label, status, num_participants, num_publishers, active_recording]
            and any(s[4] for s in session)
            and bool(series) and not series[-1][4]
            and any(s[3] == 1 for s in session)
            and d.get("recorder_before") == 0 and d.get("recorder_after") == 0
            # identity, is_publisher, track count as the store holds them
            and any(entry[1] and entry[2] >= 1 for entry in d.get("recorder_during") or []))


def leg_no_worker(engine):
    body = {"name": "ae-no-worker", "egress": {"room": RECORDING["room"]}}
    began = time.monotonic()
    status, payload = engine.twirp("RoomService", "CreateRoom", body, timeout=60)
    elapsed = round(time.monotonic() - began, 3)
    time.sleep(2)
    engine.report["legs"].append({
        "leg": "create-without-worker", "expect": {"room_composite": 0},
        "delta": {"room_composite": len(engine.entered("room_composite"))},
        "entered": {"room_composite": jsort(norm(engine.entered("room_composite")))},
        "io_create": [], "io_update": [], "api": [["CreateRoom", status,
                                                   norm(payload, VOLATILE_ITEMS)]],
        "webhook_per_egress": [], "webhook_counts": [],
        "listings": {"all": engine.listing("Egress", "ListEgress", {})},
        "list_by_id": [], "stats": [], "mid": None, "tracks": {},
        "match": len(engine.entered("room_composite")) == 0,
        "detail": {"elapsed_s": elapsed}})
    # Reattach a worker in the same Redis domain: the retained generation must not
    # relaunch the create-only composite, while a fresh name must launch once.
    engine.launch("worker", [str(engine.worker), f"127.0.0.1:{engine.redis_port}"],
                  "worker.jsonl")
    engine.wait(lambda: engine.rows("ready"), "worker ready")
    same_status, same = engine.twirp("RoomService", "CreateRoom", body, timeout=60)
    engine.settle({"room_composite": 0}, seconds=6)
    same_count = len(engine.entered("room_composite"))
    same_sid = same.get("sid") if isinstance(same, dict) else None
    fresh_status, fresh = engine.twirp("RoomService", "CreateRoom",
                                      {**body, "name": "ae-after-worker"}, timeout=60)
    engine.settle({"room_composite": 1}, seconds=20)
    entered = engine.entered("room_composite")
    engine.report["legs"].append({
        "leg": "reattach-worker", "expect": {"room_composite": 1},
        "delta": {"room_composite": len(entered)},
        "entered": {"room_composite": jsort(norm(entered))},
        "io_create": jsort(norm(engine.rows("io_create"), VOLATILE_ITEMS)),
        "io_update": jsort(norm(engine.rows("io_update"), VOLATILE_ITEMS)),
        "api": [["CreateRoom", same_status, norm(same, VOLATILE_ITEMS)],
                ["CreateRoom", fresh_status, norm(fresh, VOLATILE_ITEMS)]],
        "webhook_per_egress": [], "webhook_counts": [], "listings": {},
        "list_by_id": [], "stats": [], "mid": None, "tracks": {},
        "match": same_count == 0 and len(entered) == 1,
        "detail": {"same_name_composite_count": same_count,
                   "same_sid_retained": bool(same_sid and isinstance(payload, dict)
                                             and payload.get("sid") == same_sid)}})


def redis_config_claims(report, claim):
    """What the leg's own generated config and its worker say about Redis, against the layout.

    `main.json` is the file the server process actually read and the `ready` row is the worker's own
    report of the keyspace it subscribed on, so this pair is the leg's account of where it ran - not the
    receipt's bookkeeping about it. A shared run whose configs all still say db 0 is a run where the mode
    quietly did nothing, and that has to be visible rather than merely untested.
    """
    audit = report.get("redis") or {}
    try:
        config = json.loads(Path(audit["config"]).read_text())["redis"]
    except (OSError, TypeError, ValueError, KeyError) as error:
        return {"ok": False, "error": "%s: %s" % (type(error).__name__, error)}
    return {
        "ok": (config.get("db") == claim["db"] and audit.get("db") == claim["db"]
               and audit.get("owned") == claim["owned"]
               and str(config.get("address", "")).rpartition(":")[2] == str(audit.get("port"))
               and bool(audit.get("worker_reported_dbs"))
               and all(db == claim["db"] for db in audit["worker_reported_dbs"])),
        "address": config.get("address"), "config_db": config.get("db"),
        "layout_db": claim["db"], "broker": claim["broker"],
        "worker_reported_dbs": audit.get("worker_reported_dbs"),
    }


def redis_audit(receipt, layout, mode):
    """Fold the per-leg Redis figures into the one number that separates the modes.

    How many brokers the run really talked to: four in `isolated`, one in `shared`, with a distinct
    keyspace per leg either way. The per-leg connection figures are filed beside it because they are what
    a reader uses to see the legs were the broker's only clients - the condition that makes sharing one
    without cross-talk sound at all.
    """
    per = {name: rep.get("redis") or {} for name, rep in receipt["engines"].items()}
    ports = sorted({str(a.get("port")) for a in per.values() if a.get("port")})
    dbs = sorted({a.get("db") for a in per.values() if a.get("db") is not None})
    keys = ("port", "db", "owned", "mode", "connections_opened", "connected_clients_start",
            "connected_clients_end", "connected_clients_peak", "samples", "still_up_after_stop")
    return {
        "mode": mode, "legs": len(per), "brokers": len(ports), "broker_ports": ports,
        "keyspaces": sorted("%s:%s" % (a.get("port"), a.get("db")) for a in per.values()),
        "distinct_keyspaces": len({(a.get("port"), a.get("db")) for a in per.values()}),
        "per_leg": {name: {k: a.get(k) for k in keys} for name, a in per.items()},
        # A leg that recorded no connection figure at all is an audit that never ran, which is worse than
        # a bad number because it reads as an empty one.
        "every_leg_audited": bool(per) and all(
            isinstance(a.get("port"), int) and isinstance(a.get("connections_opened"), int)
            and a["connections_opened"] > 0 for a in per.values()),
        "mode_held": (len(ports) == len(per) and dbs in ([0], [])) if mode == "isolated"
                     else (len(ports) == 1 and len(dbs) == len(per)),
        "no_leg_stopped_the_broker": mode == "isolated" or all(
            a.get("still_up_after_stop") for a in per.values()),
        "layout_dbs": sorted(claim["db"] for claim in layout.values()),
    }


def keyspace_isolation(shared):
    """Did the broker's keyspaces match the layout? Only a shared run can answer that, and only once the
    broker has been censused - a per-leg process cannot leak into a neighbour it cannot reach.

    Both directions are graded: a keyspace no leg was handed must hold nothing (that is a client outside
    the run, or a leg that wrote where it was not told to), and a keyspace a leg *was* handed must hold
    something by the time the broker is censused - a handed keyspace that stayed empty means the mode
    produced no observable per-leg state, which is exactly what the audit is there to rule out.
    """
    sizes = shared.get("db_sizes")
    if not isinstance(sizes, list):
        return {"keyspaces_match_layout": False, "db_sizes": sizes}
    handed = set(shared.get("dbs_handed_out") or [])
    return {
        "db_sizes": sizes, "dbs_handed_out": sorted(handed),
        "keyspaces_match_layout": all(bool(n) == (i in handed) for i, n in enumerate(sizes)),
    }


def redis_mode_verdict(receipt):
    """Grade the mode claim on its own terms and file the result, returning "PASS", "FAIL" or None.

    Anything failing here means the run did not do what `--redis-mode` said: the legs shared a broker
    when they were graded on separate ones (or the reverse), a leg's own config named a keyspace the
    layout never gave it, a leg stopped a broker it only borrowed, a keyspace nobody was handed ended up
    holding keys, or a keyspace a leg was handed stayed empty. The verdict is filed because a reader who
    wants to know whether the topology held should not have to re-derive it from six audit figures -
    and because a run that died for an unrelated reason still deserves an answer to that question.

    None means nothing was audited, which is filed as no key rather than as a pass.
    """
    redis = receipt.get("redis") or {}
    audit = redis.get("audit")
    if not audit:
        return None
    bad = [k for k in ("mode_held", "every_leg_audited", "no_leg_stopped_the_broker",
                       "keyspaces_match_layout") if audit.get(k) is False]
    bad += ["config:" + name for name, claim in (redis.get("layout") or {}).items()
            if not (claim.get("config_matches") or {}).get("ok")]
    redis["mode_verdict"] = "FAIL" if bad else "PASS"
    if bad:
        redis["mode_verdict_failures"] = sorted(bad)
    return redis["mode_verdict"]


def redis_verdict(receipt):
    """The mode is a claim about isolation, so it is part of the verdict rather than a comment on it."""
    if redis_mode_verdict(receipt) == "FAIL":
        return "FAIL"
    return receipt["status"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--go", type=Path)
    parser.add_argument("--rust", type=Path)
    parser.add_argument("--worker", type=Path)
    parser.add_argument("--redis", type=Path, default=Path("/opt/homebrew/bin/redis-server"))
    parser.add_argument("--node", type=Path, default=Path("node"))
    parser.add_argument("--output", type=Path)
    parser.add_argument("--publish-seconds", type=int, default=12,
                        help="how long each browser session keeps publishing")
    parser.add_argument("--redis-mode", choices=("isolated", "shared"), default="isolated",
                        help="isolated (the default, and what every graded receipt so far used) runs "
                             "one throwaway broker per engine leg; shared runs one broker for the whole "
                             "execution and gives each leg its own redis.db keyspace. Legs are sequential "
                             "either way: Redis pub/sub spans db indexes, so PSRPC would cross legs in a "
                             "parallel runner")
    parser.add_argument("--skip-no-worker", action="store_true")
    parser.add_argument("--legs", help="debug only: run legs whose name contains one of these "
                                       "comma-separated substrings; a filtered run is not a receipt")
    parser.add_argument("--selftest-parity", action="store_true",
                        help="grade the grader against mutated twins and exit; starts nothing")
    args = parser.parse_args()
    global ONLY
    ONLY = [part for part in (args.legs or "").split(",") if part]
    if args.selftest_parity:
        results = selftest()
        print(json.dumps({"selftest": results,
                          "status": "PASS" if all(results.values()) else "FAIL"}, indent=2))
        return 0 if all(results.values()) else 1
    assert all((args.go, args.rust, args.worker, args.output)), (
        "--go, --rust, --worker and --output are required for a run")
    assert platform.system() in ("Darwin", "Linux"), "requires a POSIX host"
    for path in (args.go, args.rust, args.worker, args.redis):
        path.resolve(strict=True)
    out = args.output.resolve() if args.output.parent != Path() else (Path.cwd() / args.output)
    out.mkdir(parents=True, exist_ok=False)
    inputs = {"go": identity(args.go), "rust": identity(args.rust),
              "worker": identity(args.worker), "redis": identity(args.redis),
              "runner": identity(Path(__file__).resolve()),
              "harness": {p: identity(HERE / p)
                          for p in ("worker.go", "record.go", "record_test.go", "go.mod", "go.sum",
                                    "publisher.mjs", "whip-publisher.mjs", "subscriber.mjs",
                                    "README.md")
                          if (HERE / p).exists()}}
    receipt = {"status": "RUNNING", "inputs": inputs,
               "config_template": {"room": {"room_configurations": {"record": RECORDING}}},
               "engines": {}, "scope": "Automatic recording through the normal Redis-configured "
                                       "launch chain with a generated PSRPC Egress worker. "
                                       "Not the real livekit-egress recorder binary."}
    # Written before any leg runs, so a receipt that dies on the first one still says which mode it was
    # asked for. `layout` is the claim; `redis_config_claims` is where each leg's own generated config and
    # its worker's `ready` row are checked against it.
    binaries = {"rust": args.rust, "go": args.go, "rust-no-worker": args.rust,
                "go-no-worker": args.go}
    names = [n for n in LEG_NAMES if not (args.skip_no_worker and n not in WORKER_LEGS)]
    layout = redis_layout(args.redis_mode, names)
    receipt["redis"] = {"mode": args.redis_mode, "layout": layout}
    (out / "execution.json").write_text(json.dumps(receipt, indent=2) + "\n")
    shared = None
    if args.redis_mode == "shared":
        shared = SharedRedis(args.redis, out)
        shared.start()
        receipt["redis"]["shared"] = {"port": shared.port, "pid": shared.proc.pid,
                                      "databases": shared.report["databases"],
                                      "dir": str(shared.dir)}
        (out / "execution.json").write_text(json.dumps(receipt, indent=2) + "\n")
    try:
        for name in names:
            report = run_engine(name, binaries[name].resolve(), args, out,
                                with_worker=name in WORKER_LEGS, shared=shared)
            receipt["engines"][name] = report
            receipt["redis"]["layout"][name]["config_matches"] = redis_config_claims(
                report, layout[name])
            (out / "execution.json").write_text(json.dumps(receipt, indent=2) + "\n")
        # Filed before `compare` so the vacuity gate can require it: a run that never audited its brokers
        # cannot claim a mode.
        receipt["redis"]["audit"] = redis_audit(receipt, layout, args.redis_mode)
        compare(receipt)
    except Exception as error:
        receipt["status"] = "FAIL"
        receipt["error"] = type(error).__name__ + ": " + str(error)
    finally:
        if shared is not None:
            receipt["redis"]["shared"].update(shared.finish())
            if receipt["redis"].get("audit") is not None:
                receipt["redis"]["audit"].update(keyspace_isolation(receipt["redis"]["shared"]))
        if receipt["status"] in ("PASS", "PASS_WITH_DIFF"):
            # Graded after the broker is gone because the figure it needs is the final keyspace census, but
            # still a verdict: a shared run whose legs left keys in a db nobody was given is not a pass.
            receipt["status"] = redis_verdict(receipt)
        else:
            # The run failed for some other reason; the mode still gets judged and filed on its own terms,
            # so a reader can tell "the topology held and a leg timed out" from "the topology never held".
            redis_mode_verdict(receipt)
        text = json.dumps(receipt, indent=2) + "\n"
        (out / "execution.json").write_text(text.replace(SECRET, "<synthetic-secret>"))
    print(json.dumps({"status": receipt["status"], "parity": receipt.get("parity"),
                      "coverage": receipt.get("coverage"), "vacuity": receipt.get("vacuity"),
                      "expectations_met": receipt.get("expectations_met"),
                      "release_clean": receipt.get("release_clean"),
                      "diffs": receipt.get("diffs"),
                      "divergent_columns": receipt.get("divergent_columns"),
                      "declared_divergences": receipt.get("declared_divergences"),
                      "stale_divergences": receipt.get("stale_divergences"),
                      "divergence_shape_mismatch": receipt.get("divergence_shape_mismatch"),
                      "error": receipt.get("error"), "artifacts": str(out)}, indent=2))
    # A filed divergence is still a difference, so the verdict stays PASS_WITH_DIFF; the run counts
    # as successful only when nothing outside the filed columns disagrees.
    return 0 if receipt["status"] in ("PASS", "PASS_WITH_DIFF") and not receipt.get("diffs") else 1


def compare(receipt):
    engines = receipt["engines"]
    checks = {}
    pairs = [("rust", "go"), ("rust-no-worker", "go-no-worker")]
    for a, b in pairs:
        if a not in engines or b not in engines:
            continue
        ea = {l["leg"]: l for l in engines[a]["legs"]}
        eb = {l["leg"]: l for l in engines[b]["legs"]}
        for leg in sorted(set(ea) | set(eb)):
            la, lb = ea.get(leg), eb.get(leg)
            if la is None or lb is None:
                checks["%s/%s" % (leg, "presence")] = "missing on one engine"
                continue
            # A declared divergence names which side is off-oracle, so the direction of every
            # extra row is checked against the declaration rather than assumed from the pair order.
            decl, oracle, off = DIVERGENCE.get((a, leg)), lb, la
            if decl is None:
                decl, oracle, off = DIVERGENCE.get((b, leg)), la, lb
            launches = sum(len(v) for v in (oracle.get("entered") or {}).values())

            def explained(field):
                if field == "delta":
                    # `delta` counts every launch kind the leg can produce, including the ones
                    # neither engine produced (a room composite in an SDK leg reads 0), so the
                    # declaration is graded key by key over the union rather than by dict equality:
                    # a declared kind must gain exactly its declared extra launches on the named
                    # side, an undeclared kind must agree to the unit, and the oracle must still
                    # reach what the leg says it reaches. `decl["delta"]` states the figure the
                    # divergent side is expected to report, so it is checked too.
                    if oracle["delta"] != dict(oracle["expect"]):
                        return False
                    for kind in set(oracle["delta"]) | set(off["delta"]) | set(decl["extra"]):
                        if (off["delta"].get(kind, 0) - oracle["delta"].get(kind, 0)
                                != decl["extra"].get(kind, 0)):
                            return False
                    return all(off["delta"].get(k) == v for k, v in decl["delta"].items())
                return divergence_explained(field, oracle.get(field), off.get(field), decl,
                                           launches)

            for field in ("entered", "io_create", "io_update", "api", "listings",
                          "list_by_id", "webhook_per_egress", "webhook_counts", "stats",
                          "wire", "neg", "answer_order", "mid", "tracks", "tracks_live",
                          "retain", "store_order", "subscribe", "webhook_bodies", "stops", "stop_register",
                          "streams", "stream_register", "stream_urls", "stream_status",
                          "race", "egress_keys",
                          "expect", "delta", "record"):
                key = "%s/%s" % (leg, field)
                if json.dumps(la.get(field), sort_keys=True) == json.dumps(lb.get(field),
                                                                          sort_keys=True):
                    checks[key] = "same"
                elif (leg, field) in NON_COMPARABLE:
                    checks[key] = "excluded"
                elif decl and field in tuple(decl["columns"]) + ("delta",) and explained(field):
                    checks[key] = "divergent"
                else:
                    checks[key] = "DIFF"
            # A leg may publish a derived figure that is comparable even when its raw read series
            # is not. The recorder leg's `api` column is exempted (see NON_COMPARABLE) because its
            # samples straddle the one boundary both engines publish the count on, so the converged
            # outcome is graded here as its own column instead of the sample times; the stall leg's
            # arrival count is graded here too because it is the finding itself, named, rather than
            # left for another column to happen to notice.
            for field in ("recorder_converged", "stall_attempts"):
                va, vb = (la.get("detail") or {}).get(field), (lb.get("detail") or {}).get(field)
                if va is None and vb is None:
                    continue
                checks["%s/%s" % (leg, field)] = "same" if va == vb else "DIFF"
    receipt["parity"] = checks
    receipt["coverage"] = {name: {
        "legs": len(e["legs"]),
        "entered": sum(len(r) for l in e["legs"] for r in l["entered"].values()),
        "io_create": sum(len(l["io_create"]) for l in e["legs"]),
        "webhook_rows": sum(len(l["webhook_per_egress"]) for l in e["legs"]),
        # How many non-egress deliveries this arm's body leg compared. Distinct from `webhook_rows`
        # because that one counts egress-keyed rows and would read a healthy number for a battery that
        # never looked at a room, participant or track event.
        "webhook_body_rows": sum(len(l.get("webhook_bodies") or []) for l in e["legs"]),
        "list_by_id": sum(len(l["list_by_id"]) for l in e["legs"]),
        "tracks_rows": sum(v["count"] or 0 for l in e["legs"] for v in (l["tracks"] or {}).values()),
        "tracks_live_rows": sum(v["count"] or 0 for l in e["legs"]
                                for v in (l.get("tracks_live") or [])),
        "wire_rows": sum(len(r) for l in e["legs"] for r in (l.get("wire") or [])),
        "neg_legs": sum(1 for l in e["legs"] if l.get("neg")),
        "answer_legs": sum(1 for l in e["legs"] if l.get("answer_order")),
        "mid_active_rows": sum((l["mid"] or {}).get("all", {}).get("count") or 0
                               for l in e["legs"]),
        "retain_rows": sum(len(l.get("retain") or []) for l in e["legs"]),
        "retain_event_rows": sum(len(x["events"]) for l in e["legs"]
                                 for x in (l.get("retain") or [])),
    } for name, e in engines.items()}
    # A green parity matrix over an empty run would grade nothing, so the sighting totals are
    # asserted before the verdict.
    worker_runs = [c for n, c in receipt["coverage"].items() if "no-worker" not in n]
    held = [(n, l) for n, e in engines.items() for l in e["legs"] if l.get("mid")]
    rec = [(n, l) for n, e in engines.items() for l in e["legs"]
           if (l.get("detail") or {}).get("recorder_series")]
    artifacts = [(n, l) for n, e in engines.items() for l in e["legs"] if l.get("record")]
    stalled = [(n, l) for n, e in engines.items() for l in e["legs"] if l["leg"] == STALL_LEG]
    stoppers = [(n, l) for n, e in engines.items() for l in e["legs"] if l["leg"] == STOP_LEG]
    racers = [(n, l) for n, e in engines.items() for l in e["legs"] if l["leg"] == RACE_LEG]
    streamers = [(n, l) for n, e in engines.items() for l in e["legs"] if l["leg"] == STREAM_LEG]
    layouts = [(n, l) for n, e in engines.items() for l in e["legs"] if l["leg"] == LAYOUT_LEG]
    subscribers = [(n, l) for n, e in engines.items() for l in e["legs"] if l["leg"] == SUB_LEG]
    webhooked = {n: l for n, e in engines.items() for l in e["legs"] if l["leg"] == WEB_LEG}

    def store_row(l, prefix, column="store_order"):
        """The layout leg's store rows under `prefix`, keyed by the tag each one was filed for."""
        return {str(json.loads(r)[0])[len(prefix):]: json.loads(r)[1]
                for r in (l.get(column) or [])
                if str(json.loads(r)[0]).startswith(prefix)}

    receipt["vacuity"] = {
        # The counts are the battery's own shape, named in one place (`BATTERY_*`) and mirrored by the
        # fixtures the guards mutate: `BATTERY_WORKER_LEGS` legs on each engine that has a worker, three on
        # each engine that has none. An engine that lost a leg silently would otherwise hand the matrix
        # empty columns to agree about. The worker side is a floor rather than an equality because the
        # refusal leg is one above it on the runs that start a worker which refuses; a run narrowed with
        # `--legs` fails here on purpose, since the figure this gate owes is the whole battery and not a
        # selected subset.
        "leg_sets_present": all(c["legs"] >= BATTERY_WORKER_LEGS for c in worker_runs) and all(
            len(engines[n]["legs"]) == BATTERY_NO_WORKER_LEGS for n in engines if "no-worker" in n),
        # Two legs read the broker, and both of them run on every engine that owns a worker, so a battery
        # where the figures are empty everywhere is a battery whose `store_order` column - one cell per leg
        # per side - agrees about nothing. That is the reading this gate refuses: the column was added to
        # grade what the store holds, and an empty list matching an empty list is not that.
        "store_figures_observed": any(l.get("store_order")
                                      for n, e in engines.items() if "no-worker" not in n
                                      for l in e["legs"]),
        # The stall leg is the only place the battery asks a webhook endpoint to be slow, and an arm that
        # never fired leaves both engines having received one POST for one event - a `same` about nothing,
        # which is exactly the reading a product fix would like to be told about. So the gate is the
        # sink's own wall time for the held request (`stall_facts`), a figure that belongs to this harness
        # and to neither server: no engine behaviour can satisfy it, and no engine behaviour can defeat it.
        "stall_witnessed": len(stalled) == 2 and all(
            (l["detail"].get("stall") or {}).get("held")
            and (l["detail"].get("stall_attempts") or []) for _, l in stalled),
        # The stop leg is the only place the battery asks a server to stop a record that is still
        # running. A worker whose handler service was never armed would file four empty columns and read
        # `same` about nothing, so the gate reads what the recorder itself saw: one request for every
        # answer shape it claims to serve, plus - for the shape that accepts - the ENDING write the
        # recorder reported to the store. That second half is what the public reply cannot show, since a
        # server can answer a stop from its handler alone while the record stays ACTIVE behind it.
        "stop_witnessed": len(stoppers) == 2 and all(
            sorted({str(json.loads(r)[0]) for r in (l.get("stops") or [])}) == list(STOP_MODES)
            and all(json.loads(r)[1] >= 1 for r in l["stops"])
            and sorted(json.loads(r)[1] for r in (l.get("stop_register") or []))
            == sorted(STOP_MODES)
            and all(json.loads(r)[2] == "stop_register" for r in l["stop_register"])
            and any('"kind": "stop"' in r and '"status": "EGRESS_ENDING"' in r
                    for r in (l.get("io_update") or []))
            for _, l in stoppers),
        # The stream leg's own version of the same instrument, with one arm the stop leg has no use for:
        # the shape whose witness is that the recorder saw *nothing*. `unregistered` arms no topic, so it
        # must appear in the arm column and be absent from the request column, and if the leg forgot that
        # distinction the whole four-shape claim would silently be a three-shape one. Everything else is
        # read the way `stop_witnessed` reads it -- one request per armed shape at minimum, the arm itself
        # witnessed per kind, and the store write the answering recorder owes.
        "stream_witnessed": len(streamers) == 2 and all(
            sorted({str(json.loads(r)[0]) for r in (l.get("streams") or [])})
            == list(STREAM_ARMED_MODES)
            and all(json.loads(r)[1] >= 1 for r in l["streams"])
            and sorted(json.loads(r)[1] for r in (l.get("stream_register") or []))
            == sorted(STREAM_MODES)
            and all(json.loads(r)[2] == ("stream_no_register" if json.loads(r)[1] == "unregistered"
                                         else "stream_register") for r in l["stream_register"])
            # The thirteen read-back sites have to be filed. Whether they hold urls is the parity question --
            # a port that lost its recorder's stream outputs differs on the column, and must not be graded
            # here as "the leg never ran" -- so this asks only that the thirteen sites exist, which is what
            # separates a measured empty answer from the reader that silently returned `[]` for all of them
            # on the first round V battery.
            and {str(json.loads(r)[0]) for r in (l.get("stream_urls") or [])} ==
                {("%s-after-add" % m) for m in STREAM_MODES}
                | {("%s-listed" % m) for m in STREAM_MODES} | {"answer-remove-after"}
            and any('"kind": "stream"' in r and '"status": "EGRESS_ACTIVE"' in r
                    for r in (l.get("io_update") or []))
            and sum(1 for r in (l.get("io_update") or []) if '"kind": "stream-end"' in r) >= 4
            for _, l in streamers)
            # Pair-level, because the blindness this catches is identical on both sides: the witness answers
            # `answer` with one ACTIVE stream output, so a battery in which *neither* engine reported a
            # single url is the harness failing to read its own bodies, not two ports agreeing. That is
            # precisely what the first round V battery filed -- thirteen empty rows per engine behind a
            # green column -- and a per-engine clause cannot see it, since each side is equally empty.
            and any(json.loads(r)[1] for _, l in streamers for r in (l.get("stream_urls") or [])),
        # The ordering leg is the only place a recorder reports before its server has registered the
        # record. Its instrument is the worker's own row for the write plus the broker read that follows:
        # a leg in which the knob was ignored would file two empty columns and read `same` about nothing,
        # and a leg whose writes landed *after* the create would grade the ordinary order while claiming
        # the inverted one. So the gate requires one witnessed write per ordering, each answered by the
        # server, and one complete set of four broker figures per ordering -- including the room set, whose
        # contents are the finding and so are not asserted. That each write preceded the create is carried
        # by the shape of the leg rather than by a column: the report is issued inside the handler, before
        # the launch is answered, so it cannot follow a registration the server only makes on the reply.
        "race_witnessed": len(racers) == 2 and all(
            sorted(json.loads(r)[0] for r in (l.get("race") or [])) == list(RACE_MODES)
            and all(json.loads(r)[1] in ("EGRESS_ACTIVE", "EGRESS_COMPLETE")
                    and isinstance(json.loads(r)[3], bool) for r in l["race"])
            and sorted({(f[0], f[1]) for f in (json.loads(r) for r in l["egress_keys"])})
            == sorted((n, m) for m in RACE_MODES for n in RACE_FIGURES)
            for _, l in racers),
        # The layout leg's witness is the accepted path, and this leg had to be written twice before it had
        # one. With nothing seated under the egress identity, every shape this leg sends lands on the far side
        # of `roomservice.go:281-288`, so the first battery of this round filed ten refusals per engine behind
        # a column that read `same` -- parity about a path neither engine was asked to take, which grades
        # nothing. So the gate reads this leg's own instrument: a row filed for every tag in `LAYOUT_CALLS`,
        # each of them over a participant that exists in the store, each settled rather than still moving when
        # it was read, and at least one `UpdateLayout` answered 200. What the engines did with the accepted
        # value and what they left alone for a refused one stay in the graded columns, because an engine that
        # ignores layouts entirely is the finding this leg exists to make rather than a gate it can satisfy by
        # being empty. Unlike `stream_witnessed` there is no pair-level clause here: a seat this harness failed
        # to publish leaves `participant-bytes-*` at zero on the side that missed it, which the per-engine
        # floor already sees, so a second clause could not fire.
        "layout_witnessed": len(layouts) == 2 and all(
            set(store_row(l, "participant-layout-")) == set(LAYOUT_TAGS)
            and set(store_row(l, "participant-settled-")) == set(LAYOUT_TAGS)
            and set(store_row(l, "participant-bytes-")) == set(LAYOUT_TAGS)
            and all(v > 0 for v in store_row(l, "participant-bytes-").values())
            and all(v is True for v in store_row(l, "participant-settled-").values())
            and any(r[1] == 200 for r in (l.get("api") or [])
                    if isinstance(r, list) and str(r[0]).startswith("UpdateLayout-"))
            for _, l in layouts),
        # The subscriber leg is the only place the battery reads a frame the server chose to send rather
        # than a body it was asked for, so the gate is that the frames arrived: both seats joined, the
        # watcher was told the mutation, every surface produced a row, and nothing failed to parse. With
        # those four true, an engine whose rows carry no kind details is a port that drops them; without
        # them, `absent` on both sides would be an agreement about nothing. Whether the *values* agree
        # stays out of here on purpose - a port that never emits the field is the finding this leg was
        # written to make, and a gate that required it would refuse the very run that measures the gap.
        "subscriber_witnessed": len(subscribers) == 2 and all(
            (l.get("detail") or {}).get("subscriber", {}).get("report")
            and set(store_row(l, "kind-details-", "subscribe")) == set(SUB_SURFACES)
            and all(store_row(l, "row-present-", "subscribe").values())
            and store_row(l, "", "subscribe").get("claim-minted") == list(SUB_KIND_DETAILS)
            and store_row(l, "", "subscribe").get("both-joined") is True
            and store_row(l, "", "subscribe").get("update-landed") is True
            and store_row(l, "", "subscribe").get("parse-errors") == 0
            for _, l in subscribers),
        # The webhook-body leg's instrument is the call sequence underneath the deliveries, not the deliveries
        # themselves: which bodies an engine sends is precisely what the leg is written to find out, so a gate
        # that required the candidate's inventory to match the reference one would refuse the run that measured
        # the gap. What has to be true for a comparison to mean anything is that the room was created, that a
        # browser published and the server listed those tracks, that each arm's stream had stopped moving when
        # the leg filed it (a partial inventory compared against another partial inventory grades nothing),
        # that every body that did arrive parsed (a truncated prefix compares as a prefix, not as an event),
        # and - on the reference arm alone, the only arm a reader can ask what a correct server does - that all
        # five families actually landed. `unread` and `stable` are figures of this harness; the completeness
        # clause is a fact about the oracle, and it is why a leg that ran against a server which was never
        # wired to the sink cannot file parity. The candidate is asked to have *stopped*, never to have
        # finished: `a_candidate_short_of_a_family_is_still_comparable` below is the guard that the difference
        # between those two demands is real in this file and not only in this comment.
        "webhook_bodies_observed": len(webhooked) == 2 and all(
            (l.get("detail") or {}).get("webhook", {}).get("create_answered")
            and (l.get("detail") or {}).get("webhook", {}).get("publisher_published")
            and (l.get("detail") or {}).get("webhook", {}).get("tracks_listed_live")
            and (l.get("detail") or {}).get("webhook", {}).get("stable")
            and (l.get("detail") or {}).get("webhook", {}).get("unread") == 0
            and l.get("webhook_bodies")
            for l in webhooked.values())
            and (webhooked.get("go", {}).get("detail") or {}).get("webhook", {}).get("settled")
            and set(WEB_EVENTS) <= {str(json.loads(r)[0])
                                    for r in (webhooked.get("go", {}) or {}).get("webhook_bodies") or []},
        "witnesses_observed": all(c["entered"] >= 20 and c["io_create"] >= 20
                                  and c["webhook_rows"] >= 10 and c["list_by_id"] >= 20
                                  and c["tracks_rows"] >= 8
                                  for c in worker_runs),
        # The `active:true` read must have found rows while the worker held them, on both
        # engines, or the whole lifecycle half of the matrix would be comparing empty sets.
        # Every engine must have run a hold leg whose window really opened; the count is per engine
        # rather than a fixed two because the recording leg holds as well.
        "active_window_observed": len(held) >= 2 and len({n for n, _ in held}) == 2 and all(
            l["mid"]["hold_rows"] >= 1 and l["mid"]["all_reached_active"]
            and l["mid"]["all_completed"] and (l["mid"]["all"]["count"] or 0) >= 1
            for _, l in held),
        # A `hold` leg grades its terminal webhook from the snapshot `wait_tail` precedes. Two engines whose
        # webhooks both landed *after* that boundary agree perfectly about a lifecycle neither of them was
        # observed to finish, and until this gate a battery could read green on exactly that. The margin is
        # the harness's own clock, not a server's, so no engine behaviour can satisfy it and none can defeat
        # it; the witness it reads is filed per leg under `detail.tail`.
        "tail_converged": len(held) >= 2 and len({n for n, _ in held}) == 2 and all(
            (l["mid"] or {}).get("tail_converged") and not (l["mid"] or {}).get("tail_missing")
            and ((l["detail"].get("tail") or {}).get("visible_at") or {})
            and (l["detail"].get("tail") or {}).get("boundary_t") is not None
            and max(l["detail"]["tail"]["visible_at"].values())
            <= l["detail"]["tail"]["boundary_t"]
            for _, l in held),
        # The recording leg only grades anything if a real subscribe session really ran on both sides:
        # the worker joined, the server forwarded a track, and the file it wrote parses as an Ogg stream
        # of more than two seconds whose `file_results` reached the store. Two empty `record` columns
        # would otherwise read `same` about nothing. What the forwarded media was *made* of — whether
        # every packet parsed and every sequence number arrived — is a parity column, not a gate: the
        # oracle's own stream decides those, and a gate that demanded perfection could refuse a run
        # where both servers behaved identically. What is gated is the two claims the leg cannot make
        # without: that the duration the file declares fits the clock it arrived across, and that the
        # packets in it account for what the session published.
        "artifact_window_observed": len(artifacts) == 2 and all(
            (l.get("record") or {}).get("joined")
            and (l.get("record") or {}).get("artifact_count", 0) >= 1
            and not (l.get("record") or {}).get("failures")
            and all(a["complete"] and a["all_crc_match"] and a["bos"] and a["eos"]
                    and a["seq_contiguous"] and a["granule_carries_samples"]
                    and a["serial_is_ssrc"] and a["size_matches_disk"]
                    and a["at_least_two_seconds"] and a["media_within_clock"]
                    and a["forwarded_matches_published"]
                    and a["closed_clean"] and a["pages_match_writer"]
                    and a["packets_match_writer"] and a["header_first"]
                    and a["channels_valid"] and a["channels_hold_frames"] and a["framing_named"]
                    and (a["opus_head"] or {}).get("input_sample_rate") == 48000
                    and (a["opus_head"] or {}).get("version") == 1
                    and (a["opus_head"] or {}).get("mapping_family") == 0
                    for a in l["record"]["artifacts"])
            for _, l in artifacts),
        # A recorder join that launches nothing is only evidence if the same series proves the
        # recorder was in the room, published, reached the stored room doc as a publisher and
        # then left; otherwise every "same" in that leg compares two empty sets.
        "recorder_window_observed": len(rec) == 2 and all(recorder_sighted(l) for _, l in rec),
        # A publish leg only grades the codec-identity columns if the room was really read while
        # its publisher was in it and the browser really named a codec for the stream that carried
        # the media; two empty lists would otherwise read `same` about nothing. A session that
        # reported an SDP offer must also have it filed, or `neg` compares nothing for that leg.
        "live_publication_observed": all(
            (l.get("tracks_live") or []) and all((v or {}).get("items") for v in l["tracks_live"])
            and any(l.get("wire") or [])
            and (l.get("neg") or not any(
                (leg.get("negotiation") or {}).get("offer")
                for entry in (l["detail"].get("publish") or [])
                for leg in (entry.get("legs") or [])))
            for e in engines.values() for l in e["legs"]
            if (l.get("detail") or {}).get("publish")),
        # The offer order is the input the oracle's identity rule reads and the answer order is the
        # output its receiver rule must not change, and only the four WHIP-shaped legs see a
        # description at all. A run where they reported nothing would grade those columns as twelve
        # empty lists, which says nothing about either server.
        "sdp_offer_observed": all(c["neg_legs"] >= 4 and c["answer_legs"] >= 4
                                  for c in worker_runs),
        # The offer order is the input the oracle's identity rule reads, and only the WHIP-shaped
        # legs see a description at all. One of them reporting nothing would grade `neg` as two
        # empty lists, which says nothing about either server.
        "sdp_negotiation_observed": all(l.get("neg") for e in engines.values() for l in e["legs"]
                                        if "whip" in l["leg"]
                                        or l["leg"] == "recorder-publish-policy"),
        "parity_matrix_populated": len(checks) >= 200 and not any(
            v == "missing on one engine" for v in checks.values()),
        # Which Redis topology the run actually used is graded outside this block, by `redis_verdict`: it
        # needs the final keyspace census, which only exists once the broker has been stopped, and that
        # happens after the verdict below is written.
    }
    expect_all = all(expectation_ok(l) for e in engines.values() for l in e["legs"])
    exits_clean = all(not e.get("forced") and e.get("ports_released") and "error" not in e
                      and all(v == 0 for v in e.get("exits", {}).values())
                      for e in engines.values())
    receipt["expectations_met"] = expect_all
    # Every launch count that did not land on its target, per engine and per leg, with the target it
    # was judged against. This keeps a missed expectation visible as a figure rather than only as a
    # failed column.
    receipt["launch_excess"] = [
        {"engine": side, "leg": l["leg"], "excess": l["launch_excess"],
         "expect_self": l.get("expect_self"), "delta": l["delta"]}
        for side, e in engines.items() for l in e["legs"] if l.get("launch_excess")]
    receipt["release_clean"] = exits_clean
    witnesses = all(receipt["vacuity"].values())
    # Only a pair named in NON_COMPARABLE may read anything other than `same`. Each named pair must
    # still be present in the matrix so an exemption can never quietly stop being exercised, and the
    # pairs that actually needed the exemption are filed with the columns graded in their place.
    named = sorted("%s/%s" % (leg, field) for leg, field in NON_COMPARABLE)
    receipt["non_comparable"] = [
        {"pair": "%s/%s" % (leg, field), "reason": reason,
         "compared": "%s/%s" % (leg, field) in checks,
         "needed": checks.get("%s/%s" % (leg, field)) == "excluded",
         "graded_instead": sorted(k for k in checks
                                  if k.startswith("%s/" % leg)
                                  and k != "%s/%s" % (leg, field)
                                  and checks[k] == "same")}
        for (leg, field), reason in sorted(NON_COMPARABLE.items())]
    receipt["excluded_pairs"] = sorted(k for k, v in checks.items() if v == "excluded")
    receipt["uncompared_exemptions"] = [p for p in named if p not in checks]
    # Each declared divergence is filed with the columns it actually accounted for. A declaration
    # that stops being exercised, or whose extra rows did not have the declared shape, is a defect
    # in the filed claim rather than a difference: it must fail the run instead of quietly turning
    # a real regression into an allowed one.
    receipt["declared_divergences"] = []
    stale, mismatched = [], []
    for (side, leg), decl in sorted(DIVERGENCE.items()):
        prefix = "%s/" % leg
        columns = sorted(k for k in checks if k.startswith(prefix) and checks[k] == "divergent")
        wrong_shape = sorted(k for k in checks if k.startswith(prefix)
                             and checks[k] == "DIFF"
                             and k in [prefix + c for c in decl["columns"]])
        # A leg that never ran is the filtered `--legs` case, which the vacuity gate already
        # rejects; a leg that ran and now agrees is different company - the filed claim about the
        # engine's behaviour has gone stale and must be removed before the run can pass.
        present = "%s/delta" % leg in checks
        receipt["declared_divergences"].append(
            {"engine": side, "leg": leg, "allowed_extra_launches": decl["extra"],
             "oracle_delta": decl.get("delta"), "reason": decl["reason"],
             "follow_up": decl["follow_up"], "columns": columns,
             "compared": present, "exercised": bool(columns),
             "columns_reading_diff": wrong_shape})
        if present and not columns:
            stale.append("%s:%s" % (side, leg))
        if wrong_shape:
            mismatched += wrong_shape
    receipt["stale_divergences"] = stale
    receipt["divergence_shape_mismatch"] = mismatched
    receipt["diffs"] = sorted(k for k, v in checks.items() if v == "DIFF")
    receipt["divergent_columns"] = sorted(k for k, v in checks.items() if v == "divergent")
    # `PASS` is reserved for a run where every graded column agrees apart from the filed
    # exemptions. A declared divergence is a real difference from the oracle, so the verdict says
    # so; `FAIL` covers a run that is not clean, including one whose filed declarations no longer
    # describe what happened.
    disagree = sorted(k for k, v in checks.items() if v not in ("same", "excluded"))
    receipt["status"] = ("FAIL" if not (expect_all and exits_clean and witnesses)
                         or stale or mismatched or receipt["uncompared_exemptions"]
                         else ("PASS" if not disagree else "PASS_WITH_DIFF"))


def selftest():
    """Prove the grader can reject, without starting a single process.

    A parity harness that cannot fail is worth nothing, so the verdict machinery is graded
    against a mutated twin, a missed expectation and an empty run. The listing normalisation is
    graded from both sides - a reordered payload with fresh per-session ids must read equal, and
    a changed published codec, an invented repair SSRC or a missing row must not - because a
    normaliser wide enough to hide those would turn the matrix into a silent PASS machine. The
    non-comparable columns are graded too: allowed, filed, narrow enough to stop the leg's other
    differences, and - for the leg whose counts they cover - paired with a launch target that is
    bounded rather than dropped, so an excess the filed series never reached and a shortfall both fail.
    """
    class Fake:
        """A stand-in engine whose only real read is the payload below."""

        def __init__(self, payload):
            self.payload = payload

        def twirp(self, service, method, body):
            return 200, self.payload

    def participants(*rows, transient=()):
        """Reduce a ListParticipants payload exactly as a WHIP leg publishes it.

        Building the fixture through `Engine.listing` rather than hand-writing the canonical rows
        is what makes these guards grade the normaliser: `norm_participants` runs on the real
        reads, so a guard that bypasses it could not prove the graded fields survive it.
        """
        return {"participants:r": Engine.listing(
            Fake({"participants": list(rows)}), "RoomService", "ListParticipants", {},
            "participants", deep=participants_read(transient))}

    # Built from the module constant, not a local literal: a mask widened there must show up in the
    # fixture below, or the plant that widens it would be invisible to every guard.
    POST = POST_SESSION_TRANSIENT

    def live_block(pub):
        return participants(pub, transient=LIVE_SESSION_TRANSIENT)["participants:r"]

    def post_block(pub):
        # A dict keyed by read name, the shape `collect` files the column with.
        return participants(pub, transient=POST)

    def publisher(sid, mime="audio/opus", cid="msid-1", ssrc=11, repair=0, kind="AUDIO",
                  muted=False):
        return {"sid": sid, "identity_name": "pub", "state": 1,
                "tracks": [{"sid": "TR_" + sid[-4:], "type": kind, "mime_type": mime,
                            "muted": muted,
                            "layers": [{"quality": 0, "ssrc": ssrc, "repair_ssrc": repair}],
                            "codecs": [{"mime_type": mime, "cid": cid}]}]}

    def row(**over):
        # The participant row mirrors a real ListParticipants payload: the two figures this
        # harness grades on a WHIP publisher (published codec identity and a layer's repair SSRC)
        # live inside it, and the guards below mutate exactly those fields.
        base = {"leg": "x", "expect": {"room_composite": 1},
                "expect_self": {"room_composite": 1}, "delta": {"room_composite": 1},
                "entered": {"room_composite": ['{"a":%d}' % i for i in range(3)]},
                "io_create": ['{"b":%d}' % i for i in range(3)],
                "io_update": [], "api": [], "stats": [], "mid": None, "record": None,
                "stops": [], "stop_register": [], "race": [], "egress_keys": [],
                "store_order": [["hkeys-rooms", 200, ["ae-a", "ae-b"]]],
                "wire": [jsort([{"kind": "audio", "codecs": ["audio/opus"]}])],
                # The offer figure a WHIP-shaped leg files: one row per publishing session, holding
                # the codec names in the order the publisher's own m=audio line listed them.
                "neg": jsort([[{"offer": "opus/48000/2,red/48000/2"}]]),
                # The order the server answered with, which is what the answer-rewrite regression
                # changes: Go leaves the publisher's order alone because its promotion is a receiver
                # write, so a candidate that reorders the answer differs on this column only.
                "answer_order": [["opus/48000/2,red/48000/2,PCMU/8000,PCMA/8000"]],
                "tracks_live": [live_block(publisher("PA_aaaa"))],
                # `all` is the read that lists the declared kinds; `empty` is the shape a read taken
                # after every recording ended has on both engines - a listing that held nothing,
                # which the allowance below must not credit with the extra launch.
                "listings": {"all": {"status": 200, "count": 2, "rest": {},
                                     "items": ['{"i":1}', '{"i":2}']},
                             "empty": {"status": 200, "count": 0, "rest": {}, "items": []}},
                "tracks": post_block(publisher("PA_aaaa", muted=True)),
                "list_by_id": ['["200",{ "i": %d }]' % i for i in range(3)],
                "webhook_per_egress": ['["egress_started"]'], "webhook_counts": ['[1,0,0]'],
                # A row shaped like a publish leg: `live_publication_observed` is graded against
                # the same fields the real legs fill, so the fixture has to carry them.
                "detail": {"publish": [{}]}}
        out = {**base, **over}
        # The real row assembly sorts this column before it is filed, so the fixture has to apply the
        # same rule: otherwise the guards below would grade the fixture's own literal instead of the
        # harness, and the reshuffle guard would fail for a reason that does not exist in a live run.
        out["store_order"] = jsort(out["store_order"])
        return out

    def tail_fixture(ids, offset=3.1, margin=0.05):
        """The witness `wait_tail` files for a leg that converged: every terminal webhook visible at
        `offset`, and the snapshot boundary `margin` seconds after the last of them."""
        return {"expected": len(ids), "missing": 0, "converged": True, "cap": TAIL_WAIT_SECONDS,
                "visible_at": {i: round(offset + .1 * n, 3) for n, i in enumerate(ids)},
                "boundary_t": round(offset + .1 * (len(ids) - 1) + margin, 3)}

    def held_row(**over):
        mid = {"active_rows": 2, "all_reached_active": True, "hold_rows": 2,
               "all_completed": True, "tail_converged": True, "tail_missing": 0,
               "all": {"status": 200, "count": 2, "rest": {},
                       "items": ['{"i":1}', '{"i":2}']}}
        return row(leg="held", mid=over.pop("mid", mid),
                   detail=over.pop("detail", {"publish": [{}],
                                              "tail": tail_fixture(["EG_fixture_a",
                                                                    "EG_fixture_b"])}), **over)

    def recorder_row(**over):
        # Mirrors leg_recorder's published figures: the recorder arrives, publishes, is counted
        # as a publisher in the stored doc, and leaves with the flag cleared.
        series = [["before", 200, 0, 0, False]] + [
            ["t+%g" % off, 200, 0, 1 if off >= 4 else 0, True] for off in RECORDER_OFFSETS
        ] + [["after", 200, 0, 0, False]]
        detail = {"recorder_series": series,
                  "recorder_timeline": [[s[0], 0] for s in series],
                  "recorder_before": 0, "recorder_after": 0,
                  "recorder_during": [["rec-r", True, 1]],
                  "recorder_converged": series[len(RECORDER_OFFSETS)]}
        return row(leg="recorder-active-recording", detail=over.pop("detail", detail), **over)

    def engine(legs=(), **over):
        return {"legs": list(legs), "ports_released": True, "exits": {"main": 0}, **over}

    def file_store(one, figure):
        """Set a fixture row's store figures the way the row assembly files them: through the sort.

        Writing the literal straight onto the row would grade the order the guard happened to type it
        in, not the rule the harness applies to a leg's output.
        """
        one["store_order"] = jsort(figure)
        return one

    def rejoin_row(**over):
        """A row shaped like the same-identity rejoin leg: two SDK sessions under one identity, each
        of which reaches the oracle's one participant/track pair. C368-l fixed the re-publish that made
        this leg's counts move run to run, so it carries no exemption and no bound: its target is the
        oracle figure exactly, in both directions."""
        base = {"leg": "sdk-rejoin-same-identity",
                "expect": {"participant": 2, "track": 2, "room_composite": 0},
                "expect_self": {"participant": 2, "track": 2, "room_composite": 0},
                "delta": {"participant": 2, "track": 2, "room_composite": 0},
                "entered": {"participant": ['{"kind": "participant"}'] * 2,
                            "track": ['{"kind": "track"}'] * 2}}
        return row(**{**base, **over})

    def artifact(**over):
        """One artifact exactly as `record_shape` files it: reduced, with no raw media figure left in.

        Every key the gate reads is spelled out rather than defaulted, because a fixture missing one
        would make the gate compare `None` instead of proving the key is checked.
        """
        art = {"filename": "preset/part.ogg", "mime": "audio/opus", "kind": "audio",
               "complete": True, "problems": [], "bos": True, "eos": True,
               "seq_contiguous": True, "all_crc_match": True, "granule_monotonic": True,
               "header_first": True,
               "opus_head": {"version": 1, "channels": 1, "pre_skip": 312,
                             "input_sample_rate": 48000, "output_gain": 0, "mapping_family": 0},
               "pages_match_writer": True, "packets_match_writer": True,
               "size_matches_disk": True, "granule_carries_samples": True,
               "serial_is_ssrc": True, "closed_clean": True, "no_bad_toc": True,
               "no_seq_gaps": True, "at_least_two_seconds": True, "channels_valid": True,
               "channels_hold_frames": True, "timed_by_toc": True, "framing_named": True,
               "media_within_clock": True, "forwarded_matches_published": True}
        return {**art, **over}

    def record_column(**over):
        """The recording leg's graded column, with the artifact present on all three paths.

        `store` and `webhook` are the shapes `file_results_shape` and `webhook_files_shape` report,
        not the payloads: those carry wall-clock and byte totals no two runs share, so only which
        fields survived is filed.
        """
        col = {"joined": True, "failures": [], "artifacts": [artifact()], "artifact_count": 1,
               "store": jsort([{"status": 200, "rows": 1, "present": True, "entries": 1,
                                "keys": ["duration", "ended_at", "filename", "location",
                                         "size", "started_at"],
                                "positives": ["duration", "ended_at", "filename", "location",
                                              "size", "started_at"], "names_known": True}]),
               "webhook": jsort([{"entries": 1, "keys": ["filename", "size"],
                                  "positives": ["filename", "size"]}])}
        return {**col, **over}

    def record_row(**over):
        """A row shaped like the recording leg: the worker joined as an EGRESS participant, the
        server forwarded one Opus track, and the file it wrote reached the store and the webhook."""
        return row(leg="record-actual-egress", record=over.pop("record", record_column()),
                   mid=over.pop("mid", {"active_rows": 1, "all_reached_active": True,
                                        "hold_rows": 1, "all_completed": True,
                                        "tail_converged": True, "tail_missing": 0,
                                        "all": {"status": 200, "count": 1, "rest": {},
                                                "items": ['{"i":1}']}}),
                   detail=over.pop("detail", {"publish": [{}], "tail": tail_fixture(["EG_fixture_r"])}),
                   **over)

    def stalled_row(**over):
        """A row shaped like the stall leg: one held webhook, answered once, counted as one arrival.

        `stall.held` is the figure `stall_witnessed` reads, so a fixture that reports the honest shape
        without having held anything must be built by clearing it, not by leaving it absent.
        """
        held = [[STALL_ROOM, STALL_EVENT, STALL_SECONDS, STALL_SECONDS]]
        detail = {"stall": {"log": held, "held": held, "attempts": ['["egress_ended", 1]']},
                  "stall_attempts": ['["egress_ended", 1]']}
        return row(leg=STALL_LEG, detail=over.pop("detail", detail), **over)

    def stopped_row(**over):
        """A row shaped like the stop leg: one handler request per answer shape, and the ENDING write
        the accepting recorder reported to the store.

        The attempts mirror the ladder the pinned handler client walks -- a plain error and a hang are
        recoverable, a status the client does not classify is not -- and `io_update` carries the write
        `stop_witnessed` reads, so a fixture that names the leg without having stopped anything has to
        be built by emptying those, not by leaving them absent.
        """
        ids = ["EG_fixture_s", "EG_fixture_t", "EG_fixture_u", "EG_fixture_v"]
        detail = {"publish": [{}], "tail": tail_fixture(ids),
                  "stop_series": [["answer", 0.4, "['*']"], ["error", 11.2, "['*', '*', '*']"],
                                  ["exhaust", 0.2, "['*']"], ["silent", 15.3, "['*', '*', '*']"],
                                  ["answer-again", 0.3, ""]]}
        io_update = ['{"egress_id": "EG_<id>", "kind": "stop", "status": "EGRESS_ENDING"}'] + [
            '{"egress_id": "EG_%s", "kind": "%s", "status": "%s"}' % (n, k, s)
            for n, k, s in zip(ids, ("participant", "room_composite", "room_composite",
                                     "room_composite"), ("EGRESS_ACTIVE",) * 4)]
        stops = jsort([["answer", 1, True], ["answer", 2, True], ["error", 1, True],
                       ["error", 2, True], ["error", 3, True], ["exhaust", 1, True],
                       ["silent", 1, True], ["silent", 2, True], ["silent", 3, True]])
        stop_register = jsort([["participant", "answer", "stop_register"],
                               ["room_composite", "error", "stop_register"],
                               ["room_composite", "exhaust", "stop_register"],
                               ["room_composite", "silent", "stop_register"]])
        return row(leg=STOP_LEG, stops=over.pop("stops", stops),
                   stop_register=over.pop("stop_register", stop_register),
                   io_update=over.pop("io_update", io_update),
                   mid=over.pop("mid", {"active_rows": 4, "all_reached_active": True,
                                        "hold_rows": 4, "all_completed": True,
                                        "tail_converged": True, "tail_missing": 0,
                                        "all": {"status": 200, "count": 4, "rest": {},
                                                "items": ['{"i":%d}' % i for i in range(4)]}}),
                   detail=over.pop("detail", detail), **over)

    def streamed_row(**over):
        """A row shaped like the stream leg: one handler request per armed shape, the arm witness for all
        six, and the two writes each terminal record reported before its launch was answered.

        Mirrors `stopped_row` for the second handler method, including the shape the stop fixture has no
        equivalent for: `unregistered` appears in the arm column and not in the request column, which is
        the distinction the leg's fourth claim rests on. The attempts mirror the same ladder, and the
        remove-call's second ordinal is filed for `answer` because that is the only shape the leg asks
        twice.
        """
        ids = ["EG_fixture_w", "EG_fixture_x", "EG_fixture_y", "EG_fixture_z",
               "EG_fixture_a1", "EG_fixture_a2"]
        detail = {"publish": [{}], "tail": tail_fixture(ids),
                  "stream_series": [["answer", 0.4, "['*']"],
                                    ["answer-remove", 0.3, "['*']"],
                                    ["ended", 0.4, "['*']"], ["ended-error", 0.5, "['*']"],
                                    ["error", 11.2, "['*', '*', '*']"],
                                    ["silent", 15.3, "['*', '*', '*']"],
                                    ["unregistered", 15.4, "[]"], ["unknown", 15.2, "[]"],
                                    ["empty", 0.1, "[]"]]}
        io_update = ['{"egress_id": "EG_fixture_w", "kind": "stream", "status": "EGRESS_ACTIVE"}']
        io_update += ['{"egress_id": "EG_fixture_%s", "kind": "room_composite", "status": '
                      '"EGRESS_ACTIVE"}' % n for n in ("x", "y", "z")]
        # The two terminal records each wrote twice before their launch was answered, which is the shape
        # the switch's other arm is graded on; a fixture that files one write per record would not be
        # shaped like the leg.
        io_update += ['{"egress_id": "EG_fixture_%s", "kind": "stream-end", "status": "%s"}'
                      % (n, s) for n in ("a1", "a2")
                      for s in ("EGRESS_ACTIVE", "EGRESS_COMPLETE")]
        streams = jsort([["answer", 1, True, 1, 0], ["answer", 2, True, 0, 1],
                         ["ended", 1, True, 1, 0], ["ended-error", 1, True, 1, 0],
                         ["error", 1, True, 1, 0], ["error", 2, True, 1, 0],
                         ["error", 3, True, 1, 0], ["silent", 1, True, 1, 0],
                         ["silent", 2, True, 1, 0], ["silent", 3, True, 1, 0]])
        stream_register = jsort([["room_composite", m, "stream_register"]
                                 for m in STREAM_ARMED_MODES]
                                + [["room_composite", "unregistered", "stream_no_register"]])
        # Shaped like what the leg now records: the recorder's own reply is the only place a stream output
        # exists, so `answer` carries the added url ACTIVE (both in the reply and in what the store then
        # lists), FINISHED after the drop, and every shape whose call never reached a handler -- or whose
        # record had already ended -- reads empty. A fixture that files thirteen empty rows would keep
        # passing on the dead extractor this replaces.
        stream_urls = jsort(
            [[m + "-after-add",
              [[STREAM_URL, "ACTIVE"]] if m == "answer" else []] for m in STREAM_MODES]
            + [[m + "-listed",
                [[STREAM_URL, "ACTIVE"]] if m == "answer" else []] for m in STREAM_MODES]
            + [["answer-remove-after", [[STREAM_URL, "FINISHED"]]]])
        stream_status = jsort([[m, ["EGRESS_COMPLETE"]] for m in STREAM_TERMINAL_MODES]
                              + [[m, ["EGRESS_ACTIVE"]] for m in STREAM_MODES
                                 if m not in STREAM_TERMINAL_MODES])
        return row(leg=STREAM_LEG, streams=over.pop("streams", streams),
                   stream_register=over.pop("stream_register", stream_register),
                   stream_urls=over.pop("stream_urls", stream_urls),
                   stream_status=over.pop("stream_status", stream_status),
                   io_update=over.pop("io_update", io_update),
                   mid=over.pop("mid", {"active_rows": 6, "all_reached_active": True,
                                        "hold_rows": 4, "all_completed": True,
                                        "tail_converged": True, "tail_missing": 0,
                                        "all": {"status": 200, "count": 4, "rest": {},
                                                "items": ['{"i":%d}' % i for i in range(4)]}}),
                   detail=over.pop("detail", detail), **over)

    def raced_row(**over):
        """A row shaped like the ordering leg: one report per write ordering, and the four broker
        figures read for each of them.

        `race_witnessed` reads both columns, so a fixture that names the leg without having raced
        anything is built by emptying them rather than by leaving them absent. The room set is filed
        holding the record it was written to, which is the shape the leg has on a store that adds the
        entry anyway -- the figure is graded by `egress_keys` comparing across engines, not asserted by
        the gate.
        """
        race = jsort([["pre", "EGRESS_ACTIVE", False, True],
                      ["terminal", "EGRESS_COMPLETE", True, True]])
        keys = jsort([[name, mode, value] for mode in RACE_MODES for name, value in (
            ["hexists-egress", 1],
            ["smembers-room", ["EG_<id>"]],
            ["hexists-ended", int(mode == "terminal")],
            ["ended-value", RACE_ROOMS[mode] if mode == "terminal" else None])])
        return row(leg=RACE_LEG, race=over.pop("race", race),
                   egress_keys=over.pop("egress_keys", keys),
                   expect=over.pop("expect", {"room_composite": 1, "participant": 1}),
                   detail=over.pop("detail", {"publish": [{}]}), **over)

    def layouted_row(**over):
        """A row shaped like the live-layout leg: one read-back per call in `LAYOUT_CALLS`, the record bracket
        on either side of them, and the reply each call got.

        `layout_witnessed` reads the tag set, the participant sizes and the settled flags, so a fixture that
        names the leg without having seated anyone is built by emptying those columns rather than by leaving
        them absent. The figures themselves are attempt 4's: the accepted values are what the room held, and
        every over-budget shape files the length the row still carried *after* the refusal, which is the number
        the leg exists to compare.
        """
        sizes = {"apply": 218, "repeat": 218, "escaped": 225, "empty": 205,
                 "boundary-in": 524482, "boundary-out": 524482, "oversize": 524482,
                 "escaped-oversize": 524482}
        big = "field=5 len=524288"
        bodies = {"apply": '{"layout":"focus-speaker"}',
                  "repeat": '{"layout":"focus-speaker"}',
                  "escaped": '{"layout":"\\u003cb\\u003e\\u0026x"}',
                  "empty": '{"layout":""}',
                  "boundary-in": big, "boundary-out": big, "oversize": big, "escaped-oversize": big}
        fields = [["1", "bytes", 15], ["10", "varint", 9], ["11", "varint", 9]]
        api = [["CreateRoom", 200, {"sid": "RM_aaaa", "name": LAYOUT_ROOM}],
               ["StartRoomCompositeEgress", 200, {"egress_id": "EG_aaaa"}],
               # The refusal this leg was written around: no seat, so the lookup in `roomservice.go:281-288`
               # answers before either engine builds a wrapper or measures a limit.
               ["UpdateLayout-unseated", 404, {"code": 5, "message": "participant not found"}]]
        for tag in LAYOUT_TAGS:
            api.append(["UpdateLayout-" + tag,
                        200 if tag in ("apply", "repeat", "escaped", "empty", "boundary-in") else 400,
                        {"egress_id": "EG_aaaa"} if tag == "boundary-in"
                        else {"code": 3, "message": "layout exceeds metadata limit"}])
        api += [["UpdateLayout-unknown", 404, {"code": 5, "message": "no such egress"}],
                ["ListEgress-after-layout", 200, {"items": []}]]
        figure = [["record-bytes-before-layout", 141],
                  ["record-bytes-after-layout", 141],
                  ["record-present", True],
                  ["record-fields-before-layout", fields],
                  ["record-fields-after-layout", fields],
                  ["record-unchanged-by-layout", True],
                  # A layout is metadata on the room's participant, never on the egress record, so the field
                  # the caller sent is not findable in the record either engine read.
                  ["record-carries-layout", False],
                  ["participant-store-rows", 1],
                  ["participant-store-holds-egress-id", True],
                  ["participant-live-rows", 1]]
        for tag in LAYOUT_TAGS:
            figure += [["participant-bytes-" + tag, sizes[tag]],
                       ["participant-settled-" + tag, True],
                       ["participant-layout-" + tag, bodies[tag]]]
        return row(leg=LAYOUT_LEG, api=over.pop("api", api),
                   store_order=over.pop("store_order", figure),
                   expect=over.pop("expect", {"room_composite": 1, "participant": 0, "track": 0}),
                   detail=over.pop("detail", {"publish": [{}]}), **over)

    def subscribed_row(**over):
        """A row shaped like the live-subscriber leg: one value set per surface, the reply codes, and the
        witnesses that the frames arrived.

        `subscriber_witnessed` reads the surface set, the row-presence flags and the four facts, so a fixture
        that names the leg without having watched anything is built by emptying those columns rather than by
        leaving them absent. The kind-details value is the claim under Go's own mapping -- upper-case each
        entry, drop what the pinned enum has no name for, keep order and duplicates -- which the guard below
        mutates as a figure; nothing here is a measurement of either engine.
        """
        emitted = "0,5,3,1,0"
        api = [["CreateRoom", 200, {}], ["UpdateParticipant-both", 200, {}],
               ["UpdateParticipant-repeat", 200, {}], ["UpdateParticipant-name-only", 200, {}],
               ["GetParticipant", 200, {}], ["ListParticipants", 200, {}]]
        figure = [["claim-minted", list(SUB_KIND_DETAILS)],
                  ["both-joined", True], ["update-landed", True], ["name-landed", True],
                  ["parse-errors", 0], ["close-clean", [1000, 1000]]]
        figure += [["row-present-" + name, True] for name in SUB_SURFACES
                   if name != "participant-update"]
        figure += [["kind-details-" + name, [emitted]] for name in SUB_SURFACES]
        report = {"status": "OBSERVED", "surfaces": {
            name: {"rows": 1, "kind_details": [emitted], "nums": [2, 5, 9, 11, 14, 18]}
            for name in SUB_SURFACES}, "facts": {"subject_joined": True, "watcher_joined": True,
                                                 "update_landed": True, "name_landed": True,
                                                 "parse_errors": 0}}
        return row(leg=SUB_LEG, api=over.pop("api", api),
                   subscribe=over.pop("subscribe", jsort(figure)),
                   expect=over.pop("expect", {"room_composite": 0, "participant": 0, "track": 0}),
                   delta=over.pop("delta", {}), expect_self=over.pop("expect_self", {}),
                   entered=over.pop("entered", {k: [] for k in COUNT_KINDS}),
                   io_create=over.pop("io_create", []),
                   detail=over.pop("detail", {"subscriber": {"exit": 0, "script": "out-x.jsonl",
                                                             "report": report,
                                                             "seats_released": True}}), **over)

    WEB_HEADERS = ["accept-encoding", "authorization", "content-type", "user-agent"]
    # `jwt_facts` as the receiver files it: the header and claim key sets, then the three verdicts and the
    # token's lifetime. Nothing here is a claim about what either engine signs; the fixture's job is to give
    # the guards a row that survives the same normalisation a live delivery goes through.
    WEB_JWT = ["jwt", ["alg", "typ"], ["exp", "iat", "iss", "kind", "sha256", "sub", "video"],
               True, True, True, 600]

    def webhooked_row(**over):
        """A row shaped like the webhook-body leg: one graded row per delivery, with the whole normalised
        body in its last field, beside the witnesses that the calls underneath it ran.

        The bodies are the harness's own shapes -- ids masked by the prefixes the driver replaces them with,
        wall-clock figures as the `*` that `norm` writes, the occupancy pair starred on the rows this leg masks
        and literal on the rows it grades -- and the room a delivery carries shrinks per family: the terminal
        rows and the departure unstarred, the arrival with its counts masked, the publication the `{sid, name}`
        pair beside a `{sid, identity}` participant stub. That difference is the inventory a consumer reads, and
        the guards below mutate it as a figure. `webhook_bodies_observed` reads the detail block, so a
        fixture that names the leg without having provoked anything is built by emptying these columns rather
        than by leaving them absent.
        """
        room = {"sid": "RM_<id>", "name": WEB_ROOM, "metadata": WEB_METADATA,
                "emptyTimeout": WEB_EMPTY_TIMEOUT, "departureTimeout": WEB_DEPARTURE_TIMEOUT,
                "maxParticipants": WEB_MAX_PARTICIPANTS,
                "creationTime": "*", "creationTimeMs": "*", "turnPassword": "",
                "numParticipants": 0, "numPublishers": 0, "enabledCodecs": []}
        mid = dict(room, numParticipants="*", numPublishers="*")
        full = {"sid": "PA_<id>", "identity": "pub-" + WEB_ROOM, "state": "ACTIVE",
                "kind": "STANDARD", "reason": "JOIN", "joinedAt": "*", "joinedAtMs": "*",
                "metadata": "", "permission": {"canPublish": True, "canSubscribe": True},
                "kindDetails": []}
        stub = {"sid": "PA_<id>", "identity": "pub-" + WEB_ROOM}
        track = {"sid": "TR_<id>", "type": "AUDIO", "source": "MICROPHONE", "width": 0, "height": 0,
                 "muted": False, "simulcast": True, "version": "*", "mimeType": "audio/opus",
                 # The browser's own msid, starred by `norm_participants` exactly as the participant reads
                 # star it: a fresh UUID per session on both arms, so presence is the figure here.
                 "codecs": [{"mimeType": "audio/opus", "cid": "*"}], "layers": []}
        rows = [
            ["room_started", "/egress", "application/webhook+json", "LiveKit", WEB_HEADERS, WEB_JWT,
             ["EV_", 26], {"event": "room_started", "id": "EV_<id>", "createdAt": "*", "room": room}],
            ["participant_joined", "/egress", "application/webhook+json", "LiveKit", WEB_HEADERS, WEB_JWT,
             ["EV_", 26], {"event": "participant_joined", "id": "EV_<id>", "createdAt": "*",
                           "room": mid, "participant": full}],
            ["track_published", "/egress", "application/webhook+json", "LiveKit", WEB_HEADERS, WEB_JWT,
             ["EV_", 26], {"event": "track_published", "id": "EV_<id>", "createdAt": "*",
                           "room": {"sid": "RM_<id>", "name": WEB_ROOM}, "participant": stub,
                           "track": track}],
            ["participant_left", "/egress", "application/webhook+json", "LiveKit", WEB_HEADERS, WEB_JWT,
             ["EV_", 26], {"event": "participant_left", "id": "EV_<id>", "createdAt": "*",
                           "room": room, "participant": dict(full, state="DISCONNECTED",
                                                             reason="REQUEST")}],
            ["room_finished", "/egress", "application/webhook+json", "LiveKit", WEB_HEADERS, WEB_JWT,
             ["EV_", 26], {"event": "room_finished", "id": "EV_<id>", "createdAt": "*", "room": room,
                           "roomEndReason": "ROOM_END_IDLE_TIMEOUT"}]]
        figures = {"baseline_rows": 0, "count": len(rows),
                   "kinds": sorted(str(r[0]) for r in rows), "stable": True,
                   "complete": True, "settled": True, "seconds": WEB_MIN_SETTLE_SECONDS + 3,
                   # Derived from the fixture's own bodies through the leg's helper rather than written out:
                   # the rows here are post-mask, so the witness reads as the stars the leg would have
                   # covered. The point of the field in a fixture is that the shape exists for the guards.
                   "room_counts": [[r[0]] + raw_room_counts(r[7]) for r in rows],
                   "create_answered": True, "publisher_published": True,
                   "tracks_listed_live": 1, "room_still_listed": False, "unread": 0}
        return row(leg=WEB_LEG,
                   api=over.pop("api", [["CreateRoom", 200, {"sid": "RM_<id>", "name": WEB_ROOM}]]),
                   webhook_bodies=over.pop("webhook_bodies", jsort(rows)),
                   expect=over.pop("expect", {"room_composite": 0, "participant": 0, "track": 0}),
                   delta=over.pop("delta", {}), expect_self=over.pop("expect_self", {}),
                   entered=over.pop("entered", {k: [] for k in COUNT_KINDS}),
                   io_create=over.pop("io_create", []),
                   detail=over.pop("detail", {"webhook": figures, "publish": [{}]}), **over)

    twin = ([row(leg="leg%d" % i) for i in range(10)]
            + [held_row(), recorder_row(), rejoin_row(), record_row(), stalled_row(),
               stopped_row(), streamed_row(), raced_row(), layouted_row(), subscribed_row(),
               webhooked_row()])
    # Named by leg, not by offset: the mutations below must keep targeting the leg they grade however
    # many fixtures are added.
    HELD = next(i for i, l in enumerate(twin) if l["leg"] == "held")
    STREAM = next(i for i, l in enumerate(twin) if l["leg"] == STREAM_LEG)
    REC = next(i for i, l in enumerate(twin) if l["leg"] == "recorder-active-recording")
    RECORD = next(i for i, l in enumerate(twin) if l["leg"] == "record-actual-egress")
    STALL = next(i for i, l in enumerate(twin) if l["leg"] == STALL_LEG)
    STOP = next(i for i, l in enumerate(twin) if l["leg"] == STOP_LEG)
    RACE = next(i for i, l in enumerate(twin) if l["leg"] == RACE_LEG)
    LAYOUT = next(i for i, l in enumerate(twin) if l["leg"] == LAYOUT_LEG)
    SUB = next(i for i, l in enumerate(twin) if l["leg"] == SUB_LEG)
    WEB = next(i for i, l in enumerate(twin) if l["leg"] == WEB_LEG)
    pair = [row(leg="nw%d" % i) for i in range(BATTERY_NO_WORKER_LEGS)]
    # These fixtures carry the named legs they grade plus eleven numbered ones, which is
    # `BATTERY_WORKER_LEGS` -- the floor `leg_sets_present` enforces -- so an exemption
    # filed for a real leg no fixture contains would read `uncompared_exemptions` and every status
    # assertion below would fail for the wrong reason. Prune to the legs the fixtures actually contain
    # and put the rest back on return; the rule itself is graded by `unexercised_exemption_is_not_pass`,
    # which adds its own name for a leg no fixture has.
    filed_exemptions = dict(NON_COMPARABLE)
    NON_COMPARABLE.clear()
    NON_COMPARABLE.update({k: v for k, v in filed_exemptions.items()
                           if k[0] in {l["leg"] for l in twin + pair}})
    results = {}
    receipt = {"engines": {"rust": engine(twin), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["clean_twin_passes"] = receipt["status"] == "PASS"

    def valid_binding(layers, codec_layers=None):
        reports = [{"kind": "video", "ssrc": 11, "repairSsrc": 12, "rid": "q", "packetsSent": 9},
                   {"kind": "video", "ssrc": 21, "repairSsrc": 22, "rid": "h", "packetsSent": 8}]
        track = {"type": "VIDEO", "layers": layers,
                 "codecs": [{"layers": layers if codec_layers is None else codec_layers}]}
        try:
            check_sdk_layers([track], reports)
            return True
        except ValueError:
            return False

    low = {"rid": "q", "ssrc": 11, "repair_ssrc": 12}
    high = {"rid": "h", "ssrc": 21, "repair_ssrc": 22}
    results["sdk_bindings_match_both_layers"] = valid_binding([low, high])
    results["sdk_binding_rejects_unknown_primary"] = not valid_binding([dict(low, ssrc=77)])
    results["sdk_binding_rejects_crossed_rtx"] = not valid_binding([dict(low, repair_ssrc=22)])
    results["sdk_binding_rejects_crossed_rid"] = not valid_binding([dict(low, rid="h")])
    results["sdk_binding_rejects_duplicate_primary"] = not valid_binding([low, low])
    results["sdk_binding_rejects_codec_mismatch"] = not valid_binding([low], [high])

    def valid_hook(layers):
        try:
            check_webhook_layers({"layers": layers, "codecs": [{"layers": layers}]},
                                 {"q": {"ssrc": 11, "repairSsrc": 12},
                                  "h": {"ssrc": 21, "repairSsrc": 22}})
            return True
        except ValueError:
            return False

    q = {"rid": "q", "ssrc": 11, "repairSsrc": 12}
    h = {"rid": "h"}
    results["webhook_pending_layer_valid"] = valid_hook([q, h])
    results["webhook_rejects_crossed_rtx"] = not valid_hook([dict(q, repairSsrc=22), h])
    results["webhook_rejects_orphan_rtx"] = not valid_hook([q, dict(h, repairSsrc=22)])
    results["webhook_rejects_crossed_primary"] = not valid_hook([dict(q, ssrc=21), h])
    results["webhook_rejects_missing_layer"] = not valid_hook([q])

    # Engine.listing() is what makes row order irrelevant, so grade it on a reordered payload
    # rather than on the already-canonical multiset stored in a leg row.
    rows = [{"egress_id": "EG_1", "status": "EGRESS_ACTIVE"},
            {"egress_id": "EG_2", "status": "EGRESS_COMPLETE"}]
    forward = Engine.listing(Fake({"items": rows}), "Egress", "ListEgress", {})
    backward = Engine.listing(Fake({"items": list(reversed(rows))}), "Egress", "ListEgress", {})
    results["listing_order_is_not_a_difference"] = forward == backward
    dropped = Engine.listing(Fake({"items": rows[:1]}), "Egress", "ListEgress", {})
    results["dropped_listing_row_is_a_difference"] = dropped != forward
    mutated_field = Engine.listing(
        Fake({"items": [rows[0], dict(rows[1], status="EGRESS_LIMIT_REACHED")]}),
        "Egress", "ListEgress", {})
    results["changed_listing_field_is_a_difference"] = mutated_field != forward
    results["absent_items_list_still_reads"] = Engine.listing(
        Fake({"error": "boom"}), "Egress", "ListEgress", {})["count"] is None

    import copy
    mutated = copy.deepcopy(twin)
    mutated[0]["entered"] = {"room_composite": ['{"a":9}']}
    receipt = {"engines": {"rust": engine(twin), "go": engine(mutated),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["mutated_witness_reads_as_diff"] = (
        receipt["parity"]["leg0/entered"] == "DIFF"
        and receipt["status"] == "PASS_WITH_DIFF")

    # The published codec identity and the layer repair SSRC are graded inside `tracks`, so prove
    # the normaliser leaves them visible. Without these the round's whole claim — that Rust now
    # publishes the negotiated codec and no SDP repair partner — would be a field the grader never
    # tests it can see, and a normaliser wide enough to hide them would be a silent PASS machine.
    import copy
    key = "participants:r"
    # Graded rather than asserted: the mask is only honest while the identity fields survive it, and
    # a widened mask has to name the judgement it destroyed instead of aborting the run.
    results["masks_leave_the_graded_identities_visible"] = (
        '"audio/opus"' in twin[0]["tracks"][key]["items"][0]
        and '"repair_ssrc": 0' in twin[0]["tracks"][key]["items"][0]
        and '"muted": "*"' in twin[0]["tracks"][key]["items"][0]
        and '"muted": false' in twin[0]["tracks_live"][0]["items"][0])

    def mutated(**over):
        one = copy.deepcopy(twin)
        one[0]["tracks"] = post_block(publisher("PA_bbbb", muted=True, **over))
        return one

    for label, change in (("changed_track_codec", dict(mime="audio/red")),
                          ("track_repair_ssrc", dict(repair=99))):
        receipt = {"engines": {"rust": engine(twin), "go": engine(mutated(**change)),
                               "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
        compare(receipt)
        results[label + "_reads_as_diff_after_normalising"] = (
            receipt["parity"]["leg0/tracks"] == "DIFF"
            and receipt["parity"]["leg1/tracks"] == "same"
            and receipt["status"] == "PASS_WITH_DIFF")

    # The publisher-side witnesses are graded too: the codec the browser's own stats name for the
    # stream that carried the media, and the participant row read while it was still connected. A
    # difference in either is this round's claim, so both must survive into the matrix.
    def wire_mutated(mime):
        one = copy.deepcopy(twin)
        one[0]["wire"] = [jsort([{"kind": "audio", "codecs": [mime]}])]
        return one

    receipt = {"engines": {"rust": engine(wire_mutated("audio/red")), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["wire_codec_reads_as_diff"] = (
        receipt["parity"]["leg0/wire"] == "DIFF" and receipt["parity"]["leg1/wire"] == "same"
        and receipt["status"] == "PASS_WITH_DIFF")

    # The offer's payload order is the input the oracle's identity rule reads (`codecs[0]` of the
    # negotiated remote order), so it must be a column of its own: a different first codec name is
    # a different input, and an input change would excuse any identity difference below it.
    neg_mutated = copy.deepcopy(twin)
    neg_mutated[0]["neg"] = jsort([[{"offer": "red/48000/2,opus/48000/2"}]])
    receipt = {"engines": {"rust": engine(neg_mutated), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["offer_order_reads_as_diff"] = (
        receipt["parity"]["leg0/neg"] == "DIFF" and receipt["parity"]["leg1/neg"] == "same"
        and receipt["status"] == "PASS_WITH_DIFF")

    # The same rule for the order the server answered with, which is the figure SPEC-0077 C368-k's
    # fix is about: a candidate that promotes its own codec in the answer text differs here while its
    # stored identity, its wire codecs and its offer order all still agree.
    answer_mutated = copy.deepcopy(twin)
    answer_mutated[0]["answer_order"] = jsort(
        [["red/48000/2,opus/48000/2,PCMU/8000,PCMA/8000"]])
    receipt = {"engines": {"rust": engine(answer_mutated), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["answer_order_reads_as_diff"] = (
        receipt["parity"]["leg0/answer_order"] == "DIFF"
        and receipt["parity"]["leg1/answer_order"] == "same"
        and receipt["parity"]["leg0/neg"] == "same"
        and receipt["parity"]["leg0/wire"] == "same"
        and receipt["parity"]["leg0/tracks"] == "same"
        and receipt["status"] == "PASS_WITH_DIFF")

    # ... and a session whose SDP the script saw must have that order filed: otherwise the WHIP
    # legs' `neg` columns would be twelve empty lists read as agreement.
    silent = copy.deepcopy(twin)
    for one in silent:
        one["neg"] = []
        one["detail"]["publish"] = [{"legs": [{"negotiation": {"offer": {"order": "opus"}}}]}]
    receipt = {"engines": {"rust": engine(silent), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["seen_but_unfiled_offer_order_is_not_pass"] = (
        receipt["status"] != "PASS" and not receipt["vacuity"]["live_publication_observed"])
    missing = copy.deepcopy(twin)
    for one in missing:
        one["neg"] = []
    receipt = {"engines": {"rust": engine(missing), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["absent_offer_orders_are_not_pass"] = (
        receipt["status"] != "PASS" and not receipt["vacuity"]["sdp_offer_observed"])

    live_mutated = copy.deepcopy(twin)
    live_mutated[0]["tracks_live"] = [live_block(publisher("PA_hhhh", mime="audio/red"))]
    receipt = {"engines": {"rust": engine(live_mutated), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["live_publication_codec_reads_as_diff_after_normalising"] = (
        receipt["parity"]["leg0/tracks_live"] == "DIFF"
        and receipt["parity"]["leg1/tracks_live"] == "same"
        and receipt["status"] == "PASS_WITH_DIFF")

    # The mute state has two reads and only one of them can date it. While the publisher is still
    # connected the figure is the server's own: a side that leaves a flowing track muted differs on
    # `tracks_live`, and the mask must not reach that far. Once the session has closed, whether the
    # server has noticed the media stopped yet is a race the read itself loses on both engines, so
    # `tracks` files "*" and a flip there is not a difference.
    mute_live = copy.deepcopy(twin)
    mute_live[0]["tracks_live"] = [live_block(publisher("PA_aaaa", muted=True))]
    receipt = {"engines": {"rust": engine(mute_live), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["live_mute_state_reads_as_diff"] = (
        receipt["parity"]["leg0/tracks_live"] == "DIFF"
        and receipt["parity"]["leg0/tracks"] == "same"
        and receipt["parity"]["leg1/tracks_live"] == "same"
        and receipt["status"] == "PASS_WITH_DIFF")

    mute_post = copy.deepcopy(twin)
    mute_post[0]["tracks"] = post_block(publisher("PA_aaaa", muted=False))
    receipt = {"engines": {"rust": engine(mute_post), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["post_session_mute_transition_is_not_a_difference"] = (
        receipt["parity"]["leg0/tracks"] == "same" and receipt["status"] == "PASS")

    # ... and merging simulcast layers must not lose the claim the column makes: a session that
    # retired one zero-packet layer said the same thing about the media as one that kept it.
    three = {"legs": [{"reports": [{"kind": "audio", "bytesSent": 120, "packetsSent": 9},
                                   {"kind": "video", "rid": "h", "bytesSent": 40, "packetsSent": 4},
                                   {"kind": "video", "rid": "q", "bytesSent": 0, "packetsSent": 0}]}]}
    two_layer = {"legs": [{"reports": [three["legs"][0]["reports"][0],
                                       three["legs"][0]["reports"][1]]}]}
    results["retired_simulcast_layer_is_not_a_difference"] = (
        browser_stats([three]) == browser_stats([two_layer])
        and [json.loads(x) for x in browser_stats([three])[0]]
        == [{"frames": False, "kind": "audio", "sent": True},
            {"frames": False, "kind": "video", "sent": True}])
    results["a_kind_that_never_sent_still_reads"] = (
        browser_stats([{"legs": [{"reports": [{"kind": "video", "bytesSent": 0,
                                              "packetsSent": 0}]}]}])
        != browser_stats([{"legs": [{"reports": [{"kind": "video", "bytesSent": 90,
                                                  "packetsSent": 5}]}]}]))

    # The other half: a difference that is only the per-session identity a fresh WHIP offer
    # invents (its own msid and SSRCs) and the arrival order of two tracks must read equal,
    # because those are what made the un-normalised matrix useless.
    def two_tracks(*participants):
        one = copy.deepcopy(twin)
        one[1]["tracks"] = {"participants:r": Engine.listing(
            Fake({"participants": list(participants)}), "RoomService", "ListParticipants", {},
            "participants", deep=norm_participants)}
        return one

    base_two = two_tracks(publisher("PA_cccc", ssrc=21),
                          publisher("PA_dddd", ssrc=22, kind="VIDEO"))
    # Deliberately the opposite arrival order: pinned Go dispatches each track in its own
    # goroutine (`peerconnection.go:1417`), so a fresh session can report the video first.
    other_two = two_tracks(publisher("PA_ffff", cid="msid-8", ssrc=9002, kind="VIDEO"),
                           publisher("PA_eeee", cid="msid-9", ssrc=9001))
    receipt = {"engines": {"rust": engine(base_two), "go": engine(other_two),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["fresh_session_identity_is_not_a_difference"] = (
        receipt["parity"]["leg1/tracks"] == "same" and receipt["status"] == "PASS")

    # ... but the identity normaliser must not swallow a track that really is absent: the room
    # holds one publisher instead of two, so both the count and the multiset must move.
    lost = two_tracks(publisher("PA_gggg", ssrc=31))
    receipt = {"engines": {"rust": engine(base_two), "go": engine(lost),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["missing_track_row_is_a_difference"] = (
        receipt["parity"]["leg1/tracks"] == "DIFF"
        and receipt["status"] == "PASS_WITH_DIFF"
        and receipt["engines"]["go"]["legs"][1]["tracks"][key]["count"] == 1
        and receipt["engines"]["rust"]["legs"][1]["tracks"][key]["count"] == 2)

    # An in-session read that found nobody, or a session whose stats named no codec, must stop the
    # run: both columns would be comparing empty sets and every "same" in them would be hollow.
    import copy
    blind = copy.deepcopy(twin)
    blind[0]["tracks_live"] = []
    receipt = {"engines": {"rust": engine(blind), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["unread_live_publication_is_not_pass"] = (
        receipt["status"] != "PASS" and not receipt["vacuity"]["live_publication_observed"])

    import copy
    mute_wire = copy.deepcopy(twin)
    mute_wire[1]["wire"] = [[]]
    receipt = {"engines": {"rust": engine(mute_wire), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["unnamed_wire_codec_is_not_pass"] = (
        receipt["status"] != "PASS" and not receipt["vacuity"]["live_publication_observed"])

    import copy
    silent_hold = copy.deepcopy(twin)
    silent_hold[HELD]["mid"]["all"]["count"] = 0
    silent_hold[HELD]["mid"]["all"]["items"] = []
    receipt = {"engines": {"rust": engine(silent_hold), "go": engine(silent_hold),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["empty_active_window_is_not_pass"] = (
        receipt["status"] != "PASS" and not receipt["vacuity"]["active_window_observed"])

    import copy
    lost_tail = copy.deepcopy(twin)
    losing = lost_tail[HELD]
    losing["mid"]["tail_converged"] = False
    losing["mid"]["tail_missing"] = 1
    losing["detail"]["tail"]["converged"] = False
    losing["detail"]["tail"]["missing"] = 1
    losing["detail"]["tail"]["visible_at"].pop(max(losing["detail"]["tail"]["visible_at"]))
    receipt = {"engines": {"rust": engine(lost_tail), "go": engine(lost_tail),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    # Identical on both engines, so the parity matrix has nothing to complain about and every column of
    # the leg still reads `same`: a battery whose terminal webhook was never seen has to be refused by the
    # gate, because the alternative is two equal truncations passing as parity.
    results["tail_never_landed_is_not_pass"] = (
        receipt["parity"]["held/mid"] == "same"
        and receipt["status"] != "PASS" and not receipt["vacuity"]["tail_converged"])

    import copy
    early_tail = copy.deepcopy(twin)
    # The mid figures still claim convergence; only the witness's own arithmetic says the snapshot was
    # taken before the delivery it graded. Grading the claim rather than the witness would let a driver
    # that reordered the wait back in front of the poll keep reading green.
    early_tail[HELD]["detail"]["tail"]["boundary_t"] = (
        min(early_tail[HELD]["detail"]["tail"]["visible_at"].values()) - 1.0)
    receipt = {"engines": {"rust": engine(early_tail), "go": engine(early_tail),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["boundary_ahead_of_arrival_is_not_pass"] = (
        receipt["status"] != "PASS" and not receipt["vacuity"]["tail_converged"])

    import copy
    silent_rec = copy.deepcopy(twin)
    quiet = silent_rec[REC]["detail"]
    quiet["recorder_series"] = [["before", 200, 0, 0, False]] + [
        ["t+%g" % off, 200, 0, 0, False] for off in RECORDER_OFFSETS] + [["after", 200, 0, 0, False]]
    quiet["recorder_converged"] = quiet["recorder_series"][len(RECORDER_OFFSETS)]
    quiet["recorder_during"] = []
    receipt = {"engines": {"rust": engine(silent_rec), "go": engine(silent_rec),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    # Equal on both engines, so the parity matrix is all-green; only the vacuity gate can catch
    # a recorder leg that never saw a recorder.
    results["empty_recorder_window_is_not_pass"] = (
        receipt["status"] != "PASS" and not receipt["vacuity"]["recorder_window_observed"])

    # ---------- the recording leg -------------------------------------------
    # An artifact reaches the graded matrix along three separate paths — the file on disk, the store
    # read, the terminal webhook — so each is broken on one engine below. A column that graded only
    # the container would read parity for a store that silently dropped `file_results` on the way out.
    import copy
    lost = copy.deepcopy(twin)
    lost[RECORD]["record"]["store"] = jsort([
        {"status": 200, "rows": 0, "present": False, "entries": 0, "keys": [], "positives": [],
         "names_known": False}])
    receipt = {"engines": {"rust": engine(twin), "go": engine(lost),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["artifact_missing_from_the_store_is_a_diff"] = (
        receipt["parity"]["record-actual-egress/record"] == "DIFF"
        and receipt["status"] == "PASS_WITH_DIFF")

    import copy
    late_loss = copy.deepcopy(twin)
    late_loss[RECORD]["record"]["webhook"] = []
    receipt = {"engines": {"rust": engine(twin), "go": engine(late_loss),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["artifact_missing_from_the_webhook_is_a_diff"] = (
        receipt["parity"]["record-actual-egress/record"] == "DIFF"
        and receipt["status"] == "PASS_WITH_DIFF")

    import copy
    corrupt = copy.deepcopy(twin)
    corrupt[RECORD]["record"]["artifacts"][0]["all_crc_match"] = False
    receipt = {"engines": {"rust": engine(corrupt), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    # A container that stopped matching its own bytes reads as a difference *and* trips the gate: the
    # leg's claim is that real media was written, so half a run of it certifies nothing either way.
    results["corrupt_container_is_a_diff"] = (
        receipt["parity"]["record-actual-egress/record"] == "DIFF" and receipt["status"] == "FAIL"
        and not receipt["vacuity"]["artifact_window_observed"])

    import copy
    brief = copy.deepcopy(twin)
    brief[RECORD]["record"]["artifacts"][0]["at_least_two_seconds"] = False
    receipt = {"engines": {"rust": engine(twin), "go": engine(brief),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    # The same for the shortest figure the leg will call media: a recording under two seconds is a
    # threshold the gate reads, not a number the matrix compares, so both must react.
    results["recording_too_short_to_be_media_is_a_diff"] = (
        receipt["parity"]["record-actual-egress/record"] == "DIFF"
        and receipt["status"] == "FAIL"
        and not receipt["vacuity"]["artifact_window_observed"])

    import copy
    inflated = copy.deepcopy(twin)
    inflated[RECORD]["record"]["artifacts"][0]["media_within_clock"] = False
    receipt = {"engines": {"rust": engine(twin), "go": engine(inflated),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    # A sample total that outruns the clock its own packets arrived across is the signature of a
    # duration table that counts one frame twice - the mistake that would have made this leg's
    # `opus_samples`, and the `Duration` derived from it, a fabricated figure rather than a measured
    # one. Neither the container's own arithmetic nor the packet count sees it, so the arrival window
    # is filed beside them.
    results["sample_total_ahead_of_the_clock_is_a_diff"] = (
        receipt["parity"]["record-actual-egress/record"] == "DIFF"
        and receipt["status"] == "FAIL"
        and not receipt["vacuity"]["artifact_window_observed"])

    # The denominator itself: a publisher's stats rows are successive snapshots of one cumulative
    # counter, so a reader that sums them invents packets and turns a faithful recording into a starved
    # one. Graded against two polls of the same session.
    results["published_total_counts_a_packet_once_per_poll"] = (
        published_audio_packets([{"legs": [{"reports": [{"kind": "audio", "packetsSent": 498}]}]}]) == 498
        and published_audio_packets([{"legs": [
            {"reports": [{"kind": "audio", "packetsSent": 300}]},
            {"reports": [{"kind": "audio", "packetsSent": 498}]}]}]) == 498
        and published_audio_packets([{"legs": [{"reports": [{"kind": "video", "packetsSent": 40}]}]}]) is None)

    import copy
    thin = copy.deepcopy(twin)
    thin[RECORD]["record"]["artifacts"][0]["forwarded_matches_published"] = False
    receipt = {"engines": {"rust": engine(twin), "go": engine(thin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    # A file whose packets do not account for what the session published is a recording of something
    # other than this leg's media, however well its pages parse. This is the term that replaces the
    # two-second band this round first filed: that band refused both engines on real data because the
    # SDK publisher paces below its nominal frame rate, which is a client fact the recording cannot be
    # blamed for - the deficit here is measured against the source instead of against the wall clock.
    results["recording_short_of_what_was_published_is_a_diff"] = (
        receipt["parity"]["record-actual-egress/record"] == "DIFF"
        and receipt["status"] == "FAIL"
        and not receipt["vacuity"]["artifact_window_observed"])

    # The two clock terms, graded against the numbers this round's isolated run actually measured
    # rather than against a flipped boolean: the recorded stream was 485 packets of 20 ms Opus spread
    # across a 21.7 s arrival window, and its publisher had sent 498. Thin against the window, faithful
    # to the source - which is exactly the pair of facts the old two-sided term could not tell apart.
    measured = {"filename": "preset/part.ogg", "packets": 485, "opus_samples": 465600,
                "first_packet_at": 1796928013110661000, "last_packet_at": 1796928034830413000}
    faithful = record_shape([dict(measured)], True, [], [], [], sent=498)["artifacts"][0]
    starved = record_shape([dict(measured)], True, [], [], [], sent=1085)["artifacts"][0]
    inflated_total = record_shape([dict(measured, opus_samples=30 * 48000)], True, [], [], [],
                                  sent=498)["artifacts"][0]
    results["clock_terms_grade_measured_numbers"] = (
        faithful["media_within_clock"] is True and faithful["forwarded_matches_published"] is True
        and starved["forwarded_matches_published"] is False
        and inflated_total["media_within_clock"] is False)
    # A leg that wrote a file its publisher cannot account for is named as a failure rather than passed
    # for want of a denominator: the same twin on both engines, so parity holds and the gate still
    # refuses. Without this the term above would read `True` exactly when nothing measured it.
    import copy
    unaccounted = copy.deepcopy(twin)
    unaccounted[RECORD]["record"]["failures"] = ["record_published_total_unavailable"]
    receipt = {"engines": {"rust": engine(unaccounted), "go": engine(unaccounted),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["missing_publisher_total_stops_the_run"] = (
        receipt["parity"]["record-actual-egress/record"] == "same"
        and receipt["status"] != "PASS" and not receipt["vacuity"]["artifact_window_observed"])

    import copy
    mislabeled = copy.deepcopy(twin)
    mislabeled[RECORD]["record"]["artifacts"][0]["channels_hold_frames"] = False
    receipt = {"engines": {"rust": engine(twin), "go": engine(mislabeled),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    # A header that declares fewer channels than the frames carry is the one container error a player
    # turns into noise, so it is both a difference and a refusal.
    results["mono_header_under_stereo_frames_is_a_diff"] = (
        receipt["parity"]["record-actual-egress/record"] == "DIFF" and receipt["status"] == "FAIL"
        and not receipt["vacuity"]["artifact_window_observed"])

    import copy
    named_failure = copy.deepcopy(twin)
    named_failure[RECORD]["record"]["failures"] = ["record_name_failed"]
    receipt = {"engines": {"rust": engine(named_failure), "go": engine(named_failure),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    # The worker can name a failure and still write a file that parses; the gate reads the name.
    results["a_named_recording_failure_stops_the_run"] = (
        receipt["parity"]["record-actual-egress/record"] == "same"
        and receipt["status"] != "PASS"
        and not receipt["vacuity"]["artifact_window_observed"])

    import copy
    silent_art = copy.deepcopy(twin)
    silent_art[RECORD]["record"] = record_column(joined=False, failures=["record_join_failed"],
                                                 artifacts=[], artifact_count=0, store=[],
                                                 webhook=[])
    receipt = {"engines": {"rust": engine(silent_art), "go": engine(silent_art),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    # Equal everywhere, so only the vacuity gate can refuse a "recording" leg that recorded nothing.
    results["empty_recording_window_is_not_pass"] = (
        receipt["status"] != "PASS" and not receipt["vacuity"]["artifact_window_observed"])

    import copy
    no_file = copy.deepcopy(twin)
    no_file[RECORD]["record"] = record_column(artifacts=[], artifact_count=0, store=[], webhook=[])
    receipt = {"engines": {"rust": engine(no_file), "go": engine(no_file),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    # The empty set on its own, with the healthy leg kept whole: joined, no named failure, every artifact
    # term true - there is simply no file. `all()` over an empty artifact list is vacuously true, so this
    # is the one fixture that grades the count the gate reads before it.
    results["no_artifact_written_is_not_a_recording_window"] = (
        receipt["status"] != "PASS" and not receipt["vacuity"]["artifact_window_observed"])

    # The builder the column above comes from, graded on the two paths an artifact travels out of the
    # process on. Neither fixture can see this: they compare a column that was already built.
    paths = recording_column_paths([{"status": 200, "rows": 1, "present": True}],
                                   [{"entries": 1, "keys": ["filename", "size"]}])
    results["recording_column_keeps_the_paths_it_is_given"] = (
        paths["store_kept"] and paths["webhook_kept"]
        and paths["empty_artifact_window_counts_as_empty"])

    # The two phase tables the reader works from, graded against each other. A clean recording ends with
    # `record_stopped`, so a failure table that grew to include it refuses every leg that really recorded
    # - the mistake this round's first draft of the leg actually made.
    results["the_failure_table_names_only_failures"] = (
        not set(RECORD_FAILURE_PHASES) & set(RECORD_HEALTHY_PHASES)
        and set(RECORD_FAILURE_PHASES) == {"record_join_failed", "record_join_timeout",
                                           "record_dir_failed", "record_name_failed",
                                           "record_no_artifact"})

    # The mask the recording leg grades its store reads with: a byte total is per-run media data, so
    # it must not read as a difference, while the fields the leg claims to keep must still survive.
    part = {"filename": "preset/part.ogg", "size": "4096", "duration": "12000000",
            "location": "file:///run/record/preset/part.ogg"}

    def egress_row(**over):
        return {"egress_id": "EG_1", "file_results": [{**part, **over}]}

    def read(row, **over):
        return Engine.listing(Fake({"items": [row]}), "Egress", "ListEgress", {}, **over)

    masked, heavier = read(egress_row(), volatile=RECORD_VOLATILE), read(
        egress_row(size="99999"), volatile=RECORD_VOLATILE)
    renamed = read(egress_row(filename="preset/other.ogg"), volatile=RECORD_VOLATILE)
    unmasked = read(egress_row())
    results["recording_mask_hides_only_the_byte_total"] = (
        masked == heavier and '"size": "*"' in masked["items"][0] and masked != renamed
        and unmasked != heavier and '"location": "*"' in masked["items"][0])

    # ---------- the Ogg validator -------------------------------------------
    # Nothing above proves `ogg_container` works, and every container figure in the leg leans on it: a
    # validator that reported `complete` for arbitrary bytes would turn each gate green over a corrupt
    # file. So it is graded against streams built to the rules the worker writes, plus one copy of
    # every way a recording can break.
    def ogg_page(serial, seq, granule, packets, flags=0):
        """One well-formed page: the 27-byte header, its segment table, then the packet bodies."""
        head = (b"OggS" + bytes([0, flags]) + struct.pack("<q", granule)
                + struct.pack("<II", serial, seq) + b"\0\0\0\0"
                + bytes([len(packets)] + [len(p) for p in packets]))
        page = bytearray(head + b"".join(packets))
        struct.pack_into("<I", page, 22, ogg_crc(bytes(page)))
        return bytes(page)

    opus_head = (b"OpusHead" + bytes([1, 1]) + struct.pack("<H", 312)
                 + struct.pack("<I", 48000) + struct.pack("<h", 0) + bytes([0]))
    opus_tags = b"OpusTags" + bytes(8)
    frames = [bytes([0x4b]) + bytes(range(40)) for _ in range(4)]
    headers = ogg_page(7, 0, 0, [opus_head], flags=0x02) + ogg_page(7, 1, 0, [opus_tags])
    stream = headers + ogg_page(7, 2, 312 + 4 * 960, frames, flags=0x04)
    mixed = ogg_page(7, 0, 0, [opus_head, opus_tags, *frames], flags=0x02)
    results["ogg_headers_cannot_share_an_audio_page"] = not ogg_container(mixed)["header_first"]
    parsed = ogg_container(stream)
    results["ogg_validator_accepts_what_the_writer_emits"] = (
        parsed["complete"] and not parsed["problems"] and parsed["pages"] == 3
        and parsed["version_zero"] and parsed["bos"] and parsed["eos"]
        and parsed["seq_contiguous"] and parsed["all_crc_match"]
        and parsed["granule_monotonic"] and parsed["serial"] == 7 and parsed["packets"] == 6
        and parsed["audio_packets"] == 4 and parsed["header_first"]
        and parsed["granule_last"] == 312 + 4 * 960
        and parsed["opus_head"] == {"version": 1, "channels": 1, "pre_skip": 312,
                                    "input_sample_rate": 48000, "output_gain": 0,
                                    "mapping_family": 0})
    # The granule rule the gate leans on: the last page carries the samples plus the pre-skip, so a
    # stream written that way satisfies `granule_carries_samples` against the writer's own total.
    results["ogg_granule_counts_samples_plus_pre_skip"] = (
        parsed["granule_last"] - parsed["opus_head"]["pre_skip"] == 4 * 960)

    tampered = bytearray(stream)
    tampered[-1] ^= 0xFF
    torn = ogg_container(bytes(tampered))
    results["ogg_validator_rejects_bytes_that_do_not_match_their_checksum"] = (
        torn["complete"] and not torn["all_crc_match"] and torn["pages"] == 3)

    cut = ogg_container(stream[:-12])
    results["ogg_validator_rejects_a_stream_cut_mid_page"] = (
        not cut["complete"] and cut["problems"] == ["short_body"] and cut["pages"] == 2
        and not ogg_container(b"OggSnot a stream")["complete"])

    split = ogg_container(ogg_page(7, 0, 312, [opus_head, opus_tags], flags=0x02)
                          + ogg_page(9, 1, 312 + 4 * 960, frames, flags=0x04))
    results["ogg_validator_rejects_a_second_logical_stream"] = (
        not split["complete"] and split["problems"] == ["serial_changed"])

    shuffled = ogg_container(ogg_page(7, 0, 312, [opus_tags, opus_head], flags=0x02)
                             + ogg_page(7, 1, 312 + 4 * 960, frames, flags=0x04))
    results["ogg_validator_requires_the_head_packet_first"] = (
        shuffled["complete"] and not shuffled["header_first"]
        and shuffled["audio_packets"] == 4)

    unclosed = ogg_container(ogg_page(7, 0, 312, [opus_head, opus_tags], flags=0x02))
    results["ogg_validator_reports_a_file_the_writer_never_closed"] = (
        unclosed["complete"] and not unclosed["eos"] and unclosed["granule_last"] == 312)

    # A zero-byte file parses as a stream with no problems in it, so the gate has to refuse it on the
    # fields rather than on `complete`; this is the shape a worker killed before its first flush leaves.
    hollow = ogg_container(b"")
    results["ogg_validator_refuses_an_empty_file_on_the_fields_the_gate_reads"] = (
        hollow["complete"] and not hollow["pages"] and hollow["granule_last"] is None
        and not hollow["all_crc_match"] and not hollow["bos"] and not hollow["eos"]
        and not hollow["header_first"] and hollow["opus_head"] is None
        and hollow["serial"] is None and not hollow["audio_packets"])

    # The two shape reducers are the only thing standing between a payload and a graded figure, so
    # both spellings the engines emit are fed through them: the public Twirp JSON is snake_case with
    # int64s as strings, and a field that arrived as the numeric zero must not count as present.
    artifact = {"filename": "preset/part.ogg", "opus_samples": 324480, "size": 32938}
    result = {"filename": artifact["filename"], "duration": "6760000000", "size": "32938"}
    results["record_exact_store_and_webhook"] = all(
        recording_files_match({key: [result]}, [artifact]) for key in ("file_results", "fileResults"))
    results["record_rejects_wrong_duration_or_size"] = all(
        not recording_files_match({"fileResults": [bad]}, [artifact])
        for bad in (dict(result, duration="6760000001"), dict(result, size="32939"),
                    dict(result, filename="other.ogg"), {}))
    results["record_rejects_missing_and_duplicate_files"] = all(
        not recording_files_match({"file_results": files}, [artifact])
        for files in ([], [result, result]))

    snake = file_results_shape({"file_results": [{"filename": "preset/part.ogg", "size": "4096",
                                                 "duration": "12000000", "started_at": "1",
                                                 "ended_at": "2", "location": "file:///x"}]},
                              [{"filename": "preset/part.ogg"}])
    camel = file_results_shape({"fileResults": [{"filename": "preset/part.ogg", "size": 0,
                                                "duration": 0}]}, [{"filename": "preset/part.ogg"}])
    stranger = file_results_shape({"file_results": [{"filename": "EG_9/other.ogg"}]},
                                 [{"filename": "preset/part.ogg"}])
    results["file_results_shape_keeps_names_and_drops_values"] = (
        snake["present"] and snake["names_known"] and snake["entries"] == 1
        and snake["keys"] == ["duration", "ended_at", "filename", "location", "size", "started_at"]
        and snake["positives"] == snake["keys"]
        and camel["positives"] == ["filename"] and camel["keys"] == ["duration", "filename", "size"]
        and not stranger["names_known"]
        and not file_results_shape({"file_results": []}, [{"filename": "x"}])["present"]
        and not file_results_shape(None, [])["present"] and webhook_files_shape(None) is None
        and webhook_files_shape([{"filename": "preset/part.ogg", "size": "0"}])["positives"]
        == ["filename"])

    import copy
    late_converged = copy.deepcopy(twin)
    late_converged[REC]["detail"]["recorder_converged"] = ["t+12", 200, 0, 0, True]
    receipt = {"engines": {"rust": engine(twin), "go": engine(late_converged),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["recorder_converged_reads_as_diff"] = (
        receipt["parity"]["recorder-active-recording/recorder_converged"] == "DIFF"
        and receipt["status"] == "PASS_WITH_DIFF")

    # The one exemption in the matrix must stay narrow and visible: a named pair reads `excluded`
    # and is filed with the columns graded in its place, while every neighbouring difference in the
    # same leg, in another leg, and a stale entry that stops being exercised all still block PASS.
    import copy
    staggered = copy.deepcopy(twin)
    staggered[REC]["api"] = ['{"num_publishers":1}']
    receipt = {"engines": {"rust": engine(twin), "go": engine(staggered),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    exempt = next(e for e in receipt["non_comparable"]
                  if e["pair"] == "recorder-active-recording/api")
    results["named_exemption_is_allowed_and_filed"] = (
        receipt["parity"]["recorder-active-recording/api"] == "excluded"
        and receipt["status"] == "PASS"
        and receipt["excluded_pairs"] == ["recorder-active-recording/api"]
        and exempt["needed"] and exempt["compared"]
        and "recorder-active-recording/recorder_converged" in exempt["graded_instead"])

    import copy
    same_leg = copy.deepcopy(twin)
    same_leg[REC]["entered"] = {"room_composite": ['{"a":9}']}
    receipt = {"engines": {"rust": engine(twin), "go": engine(same_leg),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["exemption_covers_one_column_only"] = (
        receipt["parity"]["recorder-active-recording/entered"] == "DIFF"
        and receipt["status"] == "PASS_WITH_DIFF")

    import copy
    other_leg = copy.deepcopy(twin)
    other_leg[0]["api"] = ['{"num_publishers":1}']
    receipt = {"engines": {"rust": engine(twin), "go": engine(other_leg),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["unnamed_api_difference_is_a_diff"] = (
        receipt["parity"]["leg0/api"] == "DIFF" and receipt["status"] == "PASS_WITH_DIFF")

    NON_COMPARABLE[("recorder-never-ran", "api")] = "temporary guard entry"
    try:
        receipt = {"engines": {"rust": engine(twin), "go": engine(twin),
                               "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
        compare(receipt)
        results["unexercised_exemption_is_not_pass"] = (
            receipt["status"] != "PASS"
            and receipt["uncompared_exemptions"] == ["recorder-never-ran/api"])
    finally:
        del NON_COMPARABLE[("recorder-never-ran", "api")]

    # With the exemption and the bound gone, the rejoin leg's own target is exact in both directions:
    # the oracle figure passes, a pair over it fails, a pair short of it fails, and the kind that is
    # not a launch kind is graded by the same rule.
    results["rejoin_launch_excess_fails"] = not expectation_ok(
        rejoin_row(delta={"participant": 3, "track": 3, "room_composite": 0}))
    results["rejoin_missing_launch_fails"] = not expectation_ok(
        rejoin_row(delta={"participant": 1, "track": 1, "room_composite": 0}))
    results["rejoin_leaves_room_composite_exact"] = not expectation_ok(
        rejoin_row(delta={"participant": 2, "track": 2, "room_composite": 1}))
    results["rejoin_oracle_figure_passes"] = expectation_ok(rejoin_row())

    import copy
    missed = copy.deepcopy(twin)
    for one in missed:
        one["delta"] = {"room_composite": 4}
    receipt = {"engines": {"rust": engine(missed), "go": engine(missed)}}
    compare(receipt)
    results["missed_expectation_fails"] = (
        not receipt["expectations_met"] and receipt["status"] == "FAIL")

    receipt = {"engines": {"rust": engine(), "go": engine()}}
    compare(receipt)
    results["empty_run_is_not_pass"] = receipt["status"] == "FAIL"

    receipt = {"engines": {"rust": engine(twin), "go": engine()}}
    compare(receipt)
    results["missing_leg_set_is_not_pass"] = receipt["status"] == "FAIL"

    receipt = {"engines": {"rust": engine(twin), "go": engine(twin),
                           "rust-no-worker": engine(pair),
                           "go-no-worker": engine(pair + [row(leg="nw-extra")])}}
    compare(receipt)
    results["absent_leg_name_is_not_pass"] = receipt["status"] == "FAIL"
    # A declared divergence is allowed, counted, and nothing else: it names one engine and one leg,
    # it accounts only for whole extra launches of the declared kinds, and only for the columns it
    # lists. A leg that now agrees, a difference on the other side, a row shape the oracle never
    # reports, a count beyond the declaration and a column it never named are each rejected.
    import copy

    def synthetic_divergence(**over):
        """A declaration shaped exactly like a committed one, for a leg these fixtures do have."""
        decl = {"delta": {"room_composite": 2}, "extra": {"room_composite": 1},
                "columns": ("entered", "io_create", "listings", "list_by_id",
                            "webhook_per_egress", "webhook_counts"),
                "reason": "synthetic guard entry", "follow_up": "SPEC-0077 selftest"}
        return {**decl, **over}

    def diverged(one, decl=None, new_shape=False, late=False):
        """Apply `decl` to leg0: extra rows duplicating shapes both sides already report."""
        decl = decl or synthetic_divergence()
        n = sum(decl["extra"].values())
        leg0 = one[0]
        for field in ("io_create", "list_by_id", "webhook_per_egress", "webhook_counts"):
            leg0[field] = leg0[field] + leg0[field][:1] * n
        for kind, count in decl["extra"].items():
            rows = leg0["entered"].setdefault(kind, ['{"kind": "%s"}' % kind])
            rows.extend([rows[0]] * count)
        for listing in leg0["listings"].values():
            # A read the oracle held nothing for stays empty: the extra launch names no kind that
            # this read reports, so crediting it a row (or a count) would model a shape the real
            # divergence never takes.
            if not listing["items"]:
                continue
            listing["items"] = listing["items"] + listing["items"][:1] * n
            listing["count"] = (listing["count"] or 0) + n
        for kind, value in decl["delta"].items():
            leg0["delta"][kind] = value
        leg0["expect_self"] = dict(leg0["delta"])
        if new_shape:
            leg0["io_create"] = leg0["io_create"] + ['{"kind": "participant", "extra": true}']
        if late:
            # One launch more than declared, and a `delta` that no longer matches the entry.
            for field in ("io_create", "list_by_id", "webhook_per_egress", "webhook_counts"):
                leg0[field] = leg0[field] + leg0[field][:1]
            leg0["entered"]["room_composite"] = leg0["entered"]["room_composite"] + [
                leg0["entered"]["room_composite"][0]]
            leg0["delta"]["room_composite"] = 3
            leg0["expect_self"]["room_composite"] = 3
            for listing in leg0["listings"].values():
                if not listing["items"]:
                    continue
                listing["items"] = listing["items"] + listing["items"][-2:-1]
                listing["count"] = (listing["count"] or 0) + 1
        return one

    def twin_receipt(rust_legs, go_legs=None):
        return {"engines": {"rust": engine(rust_legs), "go": engine(go_legs or twin),
                            "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}

    real = dict(DIVERGENCE)
    try:
        DIVERGENCE.clear()
        DIVERGENCE[("rust", "leg0")] = synthetic_divergence()
        receipt = twin_receipt(diverged(copy.deepcopy(twin)))
        compare(receipt)
        filed = receipt["declared_divergences"][0]
        results["declared_divergence_is_allowed_and_filed"] = (
            receipt["parity"]["leg0/delta"] == "divergent"
            and receipt["parity"]["leg0/listings"] == "divergent"
            and receipt["parity"]["leg0/entered"] == "divergent"
            and receipt["parity"]["leg1/delta"] == "same"
            and receipt["diffs"] == [] and receipt["stale_divergences"] == []
            and receipt["status"] == "PASS_WITH_DIFF"
            and filed["exercised"] and filed["engine"] == "rust"
            and filed["follow_up"] == "SPEC-0077 selftest"
            and "leg0/io_create" in filed["columns"])

        # The launch-count allowance is per kind. A kind the declaration never named gaining a
        # launch is a difference, even though every declared kind moved exactly as filed — and the
        # witness counts kinds neither engine produced (they read 0 on both sides), so grading the
        # dicts by equality would refuse every real declaration.
        other_kind = diverged(copy.deepcopy(twin))
        other_kind[0]["delta"]["participant"] = 1
        other_kind[0]["expect_self"]["participant"] = 1
        receipt = twin_receipt(other_kind)
        compare(receipt)
        results["undeclared_delta_kind_is_not_allowed"] = (
            receipt["parity"]["leg0/delta"] == "DIFF"
            and receipt["parity"]["leg1/delta"] == "same"
            and receipt["status"] == "PASS_WITH_DIFF")

        # The listing allowance is per read: a read that held nothing on the oracle side cannot be
        # charged for the extra launches, so rows appearing there are a difference rather than the
        # declared shape of the divergence.
        quiet_read = copy.deepcopy(twin)
        quiet_read[0]["listings"]["empty"] = {"status": 200, "count": 0, "rest": {}, "items": []}
        invented = diverged(copy.deepcopy(quiet_read))
        invented[0]["listings"]["empty"] = {"status": 200, "count": 1, "rest": {},
                                            "items": ['{"i":1}']}
        receipt = twin_receipt(invented, copy.deepcopy(quiet_read))
        compare(receipt)
        results["rows_in_an_empty_read_are_not_allowed"] = (
            receipt["parity"]["leg0/listings"] == "DIFF"
            and receipt["divergence_shape_mismatch"] == ["leg0/listings"]
            and receipt["status"] == "FAIL")

        receipt = twin_receipt(copy.deepcopy(twin), diverged(copy.deepcopy(twin)))
        compare(receipt)
        results["divergence_direction_is_checked"] = (
            receipt["parity"]["leg0/delta"] == "DIFF"
            and "leg0/listings" in receipt["divergence_shape_mismatch"]
            and receipt["status"] == "FAIL")

        receipt = twin_receipt(copy.deepcopy(twin))
        compare(receipt)
        results["stale_divergence_is_not_pass"] = (
            receipt["status"] == "FAIL" and receipt["stale_divergences"] == ["rust:leg0"]
            and receipt["declared_divergences"][0]["compared"]
            and not receipt["declared_divergences"][0]["exercised"])

        receipt = twin_receipt(diverged(copy.deepcopy(twin), new_shape=True))
        compare(receipt)
        results["unexplained_rows_in_a_divergent_leg_are_diff"] = (
            receipt["parity"]["leg0/io_create"] == "DIFF"
            and receipt["parity"]["leg0/delta"] == "divergent"
            and receipt["divergence_shape_mismatch"] == ["leg0/io_create"]
            and receipt["status"] == "FAIL")

        receipt = twin_receipt(diverged(copy.deepcopy(twin), late=True))
        compare(receipt)
        results["extra_beyond_the_declaration_is_diff"] = (
            receipt["parity"]["leg0/delta"] == "DIFF"
            and receipt["parity"]["leg0/entered"] == "DIFF"
            and receipt["parity"]["leg0/listings"] == "DIFF"
            and receipt["status"] == "FAIL")

        receipt = twin_receipt(diverged(copy.deepcopy(twin)))
        # A different published codec, not a different sid: `norm` rewrites PA_/TR_ ids, so only a
        # graded figure can make this column disagree.
        receipt["engines"]["rust"]["legs"][0]["tracks"] = participants(
            publisher("PA_hhhh", mime="audio/red"))
        compare(receipt)
        results["undeclared_column_in_a_divergent_leg_is_diff"] = (
            receipt["parity"]["leg0/tracks"] == "DIFF"
            and receipt["parity"]["leg0/delta"] == "divergent"
            and receipt["divergence_shape_mismatch"] == []
            and receipt["status"] == "PASS_WITH_DIFF")

        narrow = twin_receipt(diverged(copy.deepcopy(twin)))
        compare(narrow)
        saved = DIVERGENCE[("rust", "leg0")]
        DIVERGENCE[("rust", "leg0")] = synthetic_divergence(columns=("entered",))
        receipt = twin_receipt(diverged(copy.deepcopy(twin)))
        compare(receipt)
        results["divergence_covers_named_columns_only"] = (
            narrow["parity"]["leg0/listings"] == "divergent"
            and receipt["parity"]["leg0/entered"] == "divergent"
            and receipt["parity"]["leg0/delta"] == "divergent"
            and receipt["parity"]["leg0/listings"] == "DIFF"
            and receipt["divergence_shape_mismatch"] == []
            and receipt["diffs"] == ["leg0/io_create", "leg0/list_by_id", "leg0/listings",
                                     "leg0/webhook_counts", "leg0/webhook_per_egress"]
            and receipt["status"] == "PASS_WITH_DIFF")
        DIVERGENCE[("rust", "leg0")] = saved
    finally:
        DIVERGENCE.clear()
        DIVERGENCE.update(real)

    # The committed entries are the ones a filed receipt leans on, so their own shape is checked:
    # `extra` must be exactly what `delta` adds over the oracle's expectation, every column must be
    # a graded field whose difference can only be a count of launches, and no column that grades a
    # per-session figure may be swept up.
    count_columns = {"entered", "io_create", "io_update", "listings", "list_by_id",
                     "webhook_per_egress", "webhook_counts"}

    def well_formed(decl):
        return (set(decl["columns"]) <= count_columns
                and set(decl["extra"]) <= {"room_composite", "participant", "track"}
                and set(decl["delta"]) == set(decl["extra"])
                and all(decl["delta"][k] > decl["extra"][k] > 0 for k in decl["extra"])
                # Every kind must start from the same oracle count, which is the leg's own expectation.
                and len({decl["delta"][k] - decl["extra"][k] for k in decl["extra"]}) == 1
                and bool(decl.get("reason")) and bool(decl.get("follow_up")))

    # A round that deletes its last declaration - which is what the stale guard forces when a
    # difference stops reproducing - must not be able to pass this vacuously, so the rule is graded on
    # the synthetic entry the divergence guards use as well as on every committed one.
    results["declarations_are_well_formed"] = well_formed(synthetic_divergence()) and all(
        well_formed(decl) for decl in DIVERGENCE.values())
    # Port reservation is graded in-process, with no server started, because the property the run
    # depends on is about this process holding a number: an allocation that hands the port back the
    # moment it is read is exactly the race that cost c368k-pair13 its oracle.
    def strays(name, ports, udp=False):
        """True while this process still owns the port: a plain bind of the exact address fails."""
        with socket.socket(socket.AF_INET,
                           socket.SOCK_DGRAM if udp else socket.SOCK_STREAM) as probe:
            try:
                probe.bind(("127.0.0.1", ports[name]))
                return False
            except OSError:
                return True

    reserved, held = reserve_ports(RESERVED_PORTS)
    try:
        results["reserved_ports_are_held_until_released"] = (
            len(set(reserved.values())) == len(reserved)
            and all(strays(n, reserved, n == "udp") for n in reserved))
        release_ports(held)
        # The remainder of the contract is graded by a live run rather than here: `stop` hands back
        # whatever a crash left reserved, and a stranded port makes its own engine's `ports_released`
        # read false, which is what keeps `release_clean` from being decoration.
        results["released_ports_come_back"] = not any(
            strays(n, reserved, n == "udp") for n in reserved)
    finally:
        release_ports(held)
    # ---------- the Redis mode claim --------------------------------------
    # `--redis-mode` is a claim about isolation, so it is graded rather than merely filed. The ways it can
    # be quietly wrong are: a mode that never changes the topology, a leg that stops the broker it only
    # borrowed, a leg whose own config names a keyspace the layout never gave it, a worker left on db 0
    # while its server runs elsewhere, an audit that recorded nothing, and keys left in a keyspace nobody
    # was handed. Each of those must turn the verdict below from PASS into FAIL.
    cfg_dir = Path(os.environ.get("TMPDIR", "/tmp")) / ("harness-redis-selftest-%d" % os.getpid())
    cfg_dir.mkdir(exist_ok=True)
    seq = []

    def redis_leg(port, db, owned, worker_dbs=None, **over):
        """One leg's filed figures, shaped exactly as `Engine.audit_redis` writes them.

        Writes the `main.json` it points at too, because the claim being graded is the one read off that
        file - a fixture that only carried the receipt's own numbers would grade nothing. `worker_dbs`
        overrides the worker's own report under the name the receipt files it with, so a guard that leaves
        it alone cannot be mistaken for one that changed it.
        """
        seq.append(1)
        config_db = over.pop("config_db", db)
        cfg = cfg_dir / ("cfg-%d.json" % len(seq))
        cfg.write_text(json.dumps({"redis": {"address": "127.0.0.1:%s" % port, "db": config_db}}))
        entry = {"port": port, "db": db, "owned": owned,
                 "mode": "isolated" if owned else "shared", "config": str(cfg),
                 "connections_opened": 6, "connected_clients_start": 3, "connected_clients_end": 7,
                 "still_up_after_stop": True, "seconds": 40.0,
                 "worker_reported_dbs": [db] if worker_dbs is None else worker_dbs}
        if not owned:
            entry.update({"connected_clients_peak": 9, "samples": 160, "sampler_held": 1,
                          "sampler_reconnections": 0, "dbs_taken_at_audit": [0, 1, 2, 3]})
        entry.update(over)
        return entry

    def redis_run(mode, legs, shared=None):
        """A whole receipt: the layout the mode promised, the legs' own claims, and the folded audit."""
        layout = redis_layout(mode, LEG_NAMES)
        engines = {name: engine(twin, redis=a) for name, a in zip(LEG_NAMES, legs)}
        for name in LEG_NAMES:
            layout[name]["config_matches"] = redis_config_claims(engines[name], layout[name])
        audit = redis_audit({"engines": engines}, layout, mode)
        if shared is not None:
            audit.update(keyspace_isolation(shared))
        return {"status": "PASS", "engines": engines,
                "redis": {"mode": mode, "layout": layout, "audit": audit, "shared": shared}}

    ISOLATED = [redis_leg(7000 + i, 0, True) for i in range(4)]
    SHARED = [redis_leg(7000, i, False) for i in range(4)]
    SHARED_BROKER = {"db_sizes": [3, 3, 3, 3] + [0] * 12, "dbs_handed_out": [0, 1, 2, 3]}
    results["isolated_layout_gives_each_leg_its_own_broker"] = all(
        c["owned"] and c["db"] == 0 and c["broker"] == n
        for n, c in redis_layout("isolated", LEG_NAMES).items())
    results["shared_layout_gives_each_leg_its_own_keyspace"] = (
        len({c["db"] for c in redis_layout("shared", LEG_NAMES).values()}) == 4
        and len({c["broker"] for c in redis_layout("shared", LEG_NAMES).values()}) == 1
        and not any(c["owned"] for c in redis_layout("shared", LEG_NAMES).values()))

    def layout_refuses(mode, count):
        try:
            redis_layout(mode, ["leg%d" % i for i in range(count)])
            return False
        except AssertionError:
            return True

    results["shared_layout_refuses_more_legs_than_databases"] = layout_refuses("shared", REDIS_DBS + 1)
    results["isolated_layout_never_runs_out_of_databases"] = not layout_refuses("isolated", REDIS_DBS + 5)
    results["only_an_owning_leg_claims_the_brokers_port"] = (
        leg_ports(True)[0] == "redis" and "redis" not in leg_ports(False)
        and set(leg_ports(False)) == set(LEG_PORTS) and all(
            ("redis" in reserved) == owns for owns, reserved in
            ((True, RESERVED_PORTS), (False, LEG_PORTS))))
    iso, sha = redis_run("isolated", ISOLATED), redis_run("shared", SHARED, SHARED_BROKER)
    results["both_clean_modes_pass_their_own_audit"] = (
        redis_verdict(iso) == "PASS" and redis_verdict(sha) == "PASS")
    # The verdict has to be readable without recomputing it: filed for a clean run, filed with the claim
    # that broke for a mutated one, and absent rather than invented for a run that never audited a broker.
    results["the_mode_verdict_is_filed_beside_the_audit"] = (
        iso["redis"]["mode_verdict"] == sha["redis"]["mode_verdict"] == "PASS"
        and "mode_verdict_failures" not in iso["redis"] and "mode_verdict_failures" not in sha["redis"])
    stopped = redis_run("shared", SHARED[:1] + [redis_leg(7000, 1, False, still_up_after_stop=False)]
                        + SHARED[2:], SHARED_BROKER)
    results["a_mutated_mode_files_which_claim_broke"] = (
        redis_verdict(stopped) == "FAIL" and stopped["redis"]["mode_verdict"] == "FAIL"
        and stopped["redis"]["mode_verdict_failures"] == ["no_leg_stopped_the_broker"])
    unaudited = {"status": "PASS", "redis": {"mode": "isolated"}}
    results["an_unaudited_run_invents_no_mode_verdict"] = (
        redis_mode_verdict(unaudited) is None and "mode_verdict" not in unaudited["redis"])
    results["the_two_modes_audited_differently"] = (
        (iso["redis"]["audit"]["brokers"], sha["redis"]["audit"]["brokers"]) == (4, 1)
        and iso["redis"]["audit"]["distinct_keyspaces"] == sha["redis"]["audit"]["distinct_keyspaces"]
        == 4)
    # Each failure below is one mutation of the clean shared run; the pair of assertions around it is what
    # keeps a guard from passing because the audit function always says no.
    results["shared_collapsing_to_one_keyspace_is_not_pass"] = (
        redis_verdict(redis_run("shared", [redis_leg(7000, 0, False) for _ in range(4)],
                               SHARED_BROKER)) == "FAIL")
    results["isolated_collapsing_to_one_broker_is_not_pass"] = (
        redis_verdict(redis_run("isolated", [redis_leg(7000, 0, True) for _ in range(4)])) == "FAIL")
    results["a_leg_stopping_the_shared_broker_is_not_pass"] = (
        redis_verdict(redis_run("shared", SHARED[:1]
                                + [redis_leg(7000, 1, False, still_up_after_stop=False)]
                                + SHARED[2:], SHARED_BROKER)) == "FAIL")
    results["a_config_naming_another_keyspace_is_not_pass"] = (
        redis_verdict(redis_run("shared", SHARED[:2] + [redis_leg(7000, 2, False, config_db=0)]
                                + SHARED[3:], SHARED_BROKER)) == "FAIL")
    results["a_worker_left_on_the_default_keyspace_is_not_pass"] = (
        redis_verdict(redis_run("shared", SHARED[:1] + [redis_leg(7000, 1, False, worker_dbs=[0])]
                                + SHARED[2:], SHARED_BROKER)) == "FAIL")
    results["a_leg_with_no_connection_figure_is_not_pass"] = (
        redis_verdict(redis_run("shared", SHARED[:3] + [redis_leg(7000, 3, False,
                                                                 connections_opened=0)],
                                SHARED_BROKER)) == "FAIL")
    results["keys_in_an_untouched_keyspace_are_not_pass"] = (
        redis_verdict(redis_run("shared", SHARED,
                                {"db_sizes": [3, 3, 3, 3, 7] + [0] * 11,
                                 "dbs_handed_out": [0, 1, 2, 3]})) == "FAIL")
    # The other direction of the same census: db 1 was handed to a leg and holds nothing, so the shared
    # run produced no per-leg state to audit. Fatal, and checked through the verdict as well as the figure.
    EMPTY_HANDED = {"db_sizes": [3, 0, 3, 3] + [0] * 12, "dbs_handed_out": [0, 1, 2, 3]}
    results["a_handed_keyspace_that_stayed_empty_is_a_finding"] = (
        keyspace_isolation(EMPTY_HANDED)["keyspaces_match_layout"] is False
        and redis_verdict(redis_run("shared", SHARED, EMPTY_HANDED)) == "FAIL")
    # What the column *does* claim: which rooms the store exposes, the encoding that makes their order
    # unowned, and whether any room still carries the sid its own CreateRoom returned. Altering any of
    # those three has to read DIFF while the payload beside it stays equal - a battery that only proved
    # the reshuffle half would happily carry a column that files nothing.
    for label, figure in (
            ("a_room_missing_from_the_store_reads_as_diff",
             [["hkeys-rooms", 200, ["ae-b"]]]),
            ("a_room_sid_that_moved_reads_as_diff",
             [["hkeys-rooms", 200, ["ae-a", "ae-b"]], ["sid-churn", 200, ["ae-b"]]]),
            ("a_store_encoding_that_changed_reads_as_diff",
             [["hkeys-rooms", 200, ["ae-a", "ae-b"]], ["encoding-rooms", 200, "listpack"]])):
        mutated = copy.deepcopy(twin)
        file_store(mutated[0], figure)
        receipt = {"engines": {"rust": engine(twin), "go": engine(mutated),
                               "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
        compare(receipt)
        results[label] = (receipt["parity"]["leg0/store_order"] == "DIFF"
                          and receipt["parity"]["leg1/store_order"] == "same"
                          and receipt["parity"]["leg0/api"] == "same"
                          and receipt["status"] == "PASS_WITH_DIFF")

    # ... and the one figure it refuses to claim: a reshuffled reply must read equal, because the
    # pinned oracle reshuffles its own between runs of the same leg (C368-hh diag9/diag12).
    reshuffle = copy.deepcopy(twin)
    file_store(reshuffle[0], [["hkeys-rooms", 200, ["ae-a", "ae-b"]],
                         ["sid-churn", 200, []], ["encoding-rooms", 200, "hashtable"]])
    restacked = copy.deepcopy(twin)
    file_store(restacked[0], [["encoding-rooms", 200, "hashtable"],
                              ["hkeys-rooms", 200, ["ae-a", "ae-b"]], ["sid-churn", 200, []]])
    receipt = {"engines": {"rust": engine(restacked), "go": engine(reshuffle),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_reshuffled_store_reply_is_not_a_difference"] = (
        receipt["parity"]["leg0/store_order"] == "same" and receipt["status"] == "PASS")

    # The tenth gate, from the side that hurts: a run whose store column is empty on every leg is a run
    # where the column cannot discriminate anything, and the matrix is *equal*, so only the gate stands
    # between it and a PASS.
    no_store = copy.deepcopy(twin)
    for one in no_store:
        one["store_order"] = []
    receipt = {"engines": {"rust": engine(no_store), "go": engine(no_store),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["an_empty_store_column_is_not_pass"] = (
        receipt["parity"]["leg0/store_order"] == "same"
        and receipt["vacuity"]["store_figures_observed"] is False
        and receipt["status"] != "PASS")

    # The eleventh gate, and the leg it exists for. A stall whose sink never held anything is a leg on
    # which both engines received exactly one POST, so every column of it is *equal* and the matrix reads
    # as though the slow-endpoint path had been graded. Only the witness separates that run from a PASS.
    no_hold = copy.deepcopy(twin)
    no_hold[STALL]["detail"]["stall"]["held"] = []
    receipt = {"engines": {"rust": engine(no_hold), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_stall_that_never_held_is_not_pass"] = (
        receipt["parity"].get("%s/stall_attempts" % STALL_LEG) == "same"
        and receipt["vacuity"]["stall_witnessed"] is False
        and receipt["status"] != "PASS")

    # The other half of the same gate: a held request that no arrival count was taken of. The witness is
    # true, the column is empty on both sides, and an empty list agreeing with an empty list is the
    # reading this gate refuses.
    no_attempts = copy.deepcopy(twin)
    for one in no_attempts:
        if one["leg"] == STALL_LEG:
            one["detail"]["stall_attempts"] = []
            one["detail"]["stall"]["attempts"] = []
    receipt = {"engines": {"rust": engine(no_attempts), "go": engine(no_attempts),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_held_request_never_counted_is_not_pass"] = (
        receipt["parity"].get("%s/stall_attempts" % STALL_LEG) == "same"
        and receipt["vacuity"]["stall_witnessed"] is False
        and receipt["status"] != "PASS")

    # The criterion behind the witness, from both sides. A stall whose handler slept a fraction of what it
    # was armed with proves nothing, and one that slept the armed time less scheduler slack proves the leg
    # ran. Replace the comparison with `True` and this guard is the one that goes red.
    results["a_hold_shorter_than_armed_is_not_a_witness"] = (
        was_held([STALL_ROOM, STALL_EVENT, STALL_SECONDS, STALL_SECONDS])
        and was_held([STALL_ROOM, STALL_EVENT, STALL_SECONDS, STALL_SECONDS - 1.5])
        and not was_held([STALL_ROOM, STALL_EVENT, STALL_SECONDS, 1.0])
        and not was_held([STALL_ROOM, STALL_EVENT, STALL_SECONDS, 0])
        and not was_held([STALL_ROOM, STALL_EVENT, STALL_SECONDS]))

    # And the one field-read the whole leg rests on: the arming decision and the arrival count have to name
    # the same room out of the same body. Give them different rules and the leg grades a stall against a
    # count of somebody else's deliveries, which is a `same` about nothing.
    results["a_delivery_named_by_either_body_shape_counts_once"] = (
        webhook_room({"roomName": STALL_ROOM}, None) == STALL_ROOM
        and webhook_room({}, {"room": {"name": STALL_ROOM}}) == STALL_ROOM
        and webhook_room({"roomName": "ae-other"}, {"room": {"name": STALL_ROOM}}) == "ae-other"
        and webhook_room({}, {}) is None)

    # The floor the leg moved, from the side that hurts: a battery that lost the stall leg entirely is a
    # battery one leg shorter than the fixture, and nothing else about it differs. Removed by name rather
    # than by position, since the battery has grown since this guard was written.
    lost = [l for i, l in enumerate(copy.deepcopy(twin)) if i != STALL]
    receipt = {"engines": {"rust": engine(lost), "go": engine(lost),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_battery_without_the_stall_leg_is_not_pass"] = (
        receipt["vacuity"]["leg_sets_present"] is False
        and "%s/stall_attempts" % STALL_LEG not in receipt["parity"]
        and receipt["status"] != "PASS")

    # The stop leg's gate, from the side that hurts. A worker whose handler service was never armed leaves
    # the recorder with nothing to report: the column is empty on both engines, every cell of the leg is
    # *equal*, and only the witness separates that run from a PASS.
    no_stops = copy.deepcopy(twin)
    for one in no_stops:
        if one["leg"] == STOP_LEG:
            one["stops"] = []
    receipt = {"engines": {"rust": engine(no_stops), "go": engine(no_stops),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_stop_leg_that_saw_nothing_is_not_pass"] = (
        receipt["parity"]["%s/stops" % STOP_LEG] == "same"
        and receipt["vacuity"]["stop_witnessed"] is False
        and receipt["status"] != "PASS")

    # Half a table is the same failure wearing a better face: three of the four answer shapes witnessed
    # means the leg files a claim about a recorder that never gave the fourth answer, and the remaining
    # cells still agree.
    short = copy.deepcopy(twin)
    for one in short:
        if one["leg"] == STOP_LEG:
            one["stops"] = [r for r in one["stops"] if json.loads(r)[0] != "silent"]
    receipt = {"engines": {"rust": engine(short), "go": engine(short),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_partial_stop_table_is_not_pass"] = (
        receipt["parity"]["%s/stops" % STOP_LEG] == "same"
        and receipt["vacuity"]["stop_witnessed"] is False
        and receipt["status"] != "PASS")

    # And the half of a stop the public reply cannot show: a server whose recorder answered while the
    # ENDING write never reached the store has graded the handler alone. The column stays whole and equal,
    # so only the store witness can refuse it.
    unstored = copy.deepcopy(twin)
    for one in unstored:
        if one["leg"] == STOP_LEG:
            one["io_update"] = [r for r in one["io_update"] if '"kind": "stop"' not in r]
    receipt = {"engines": {"rust": engine(unstored), "go": engine(unstored),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_stop_the_store_never_saw_is_not_pass"] = (
        receipt["parity"]["%s/stops" % STOP_LEG] == "same"
        and receipt["vacuity"]["stop_witnessed"] is False
        and receipt["status"] != "PASS")

    # A launch whose handler topic never armed is what the register column exists for: the leg still sees
    # requests for the shapes that did arm, the fourth is simply absent from every series, and the API
    # reply for it is a timeout either server can produce for the wrong reason.
    unarmed = copy.deepcopy(twin)
    for one in unarmed:
        if one["leg"] == STOP_LEG:
            one["stop_register"] = [r for r in one["stop_register"]
                                    if json.loads(r)[1] != "silent"]
    receipt = {"engines": {"rust": engine(unarmed), "go": engine(unarmed),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["an_unarmed_handler_topic_is_not_pass"] = (
        receipt["parity"]["%s/stop_register" % STOP_LEG] == "same"
        and receipt["vacuity"]["stop_witnessed"] is False
        and receipt["status"] != "PASS")

    # The one difference the leg was written to find: a server that retried a stop its recorder refused
    # with a retryable status asked twice as often. Deep, not timing, so it is a column and not a figure.
    deeper = copy.deepcopy(twin)
    deeper[STOP]["stops"] = jsort([[json.loads(r)[0], json.loads(r)[1], json.loads(r)[2]]
                                   for r in twin[STOP]["stops"]] + [["exhaust", 2, True]])
    receipt = {"engines": {"rust": engine(deeper), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_second_stop_attempt_is_a_difference"] = (
        receipt["parity"]["%s/stops" % STOP_LEG] == "DIFF"
        and receipt["vacuity"]["stop_witnessed"] is True
        and receipt["status"] == "PASS_WITH_DIFF")

    # The stream leg's instrument, read the same four ways. A witness that armed its update topic and then
    # saw no request is the failure mode this leg was built to avoid: the four shapes it claims would be
    # graded from the API reply alone, and an API reply for a request nobody received looks exactly like an
    # answer.
    no_streams = copy.deepcopy(twin)
    for one in no_streams:
        if one["leg"] == STREAM_LEG:
            one["streams"] = []
    receipt = {"engines": {"rust": engine(no_streams), "go": engine(no_streams),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_stream_leg_that_saw_nothing_is_not_pass"] = (
        receipt["parity"]["%s/streams" % STREAM_LEG] == "same"
        and receipt["vacuity"]["stream_witnessed"] is False
        and receipt["status"] != "PASS")

    # Half a table again: five of the six arms witnessed. The leg's claim is about the shape a recorder
    # leaves open, and a run that forgot one still files five whole requests.
    short_streams = copy.deepcopy(twin)
    for one in short_streams:
        if one["leg"] == STREAM_LEG:
            one["stream_register"] = [r for r in one["stream_register"]
                                     if json.loads(r)[1] != "ended-error"]
    receipt = {"engines": {"rust": engine(short_streams), "go": engine(short_streams),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_partial_stream_table_is_not_pass"] = (
        receipt["parity"]["%s/stream_register" % STREAM_LEG] == "same"
        and receipt["vacuity"]["stream_witnessed"] is False
        and receipt["status"] != "PASS")

    # The shape the stop leg has no analogue for. `unregistered` must be witnessed as an arm that did not
    # happen; a fixture that files it as an ordinary registration is claiming a topic was armed that the
    # launch refused to open, which is the one difference between the two bodies the leg exists to compare.
    mislabeled = copy.deepcopy(twin)
    for one in mislabeled:
        if one["leg"] == STREAM_LEG:
            one["stream_register"] = jsort([["room_composite", m, "stream_register"]
                                            for m in STREAM_MODES])
    receipt = {"engines": {"rust": engine(mislabeled), "go": engine(mislabeled),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["an_unregistered_shape_claimed_as_registered_is_not_pass"] = (
        receipt["parity"]["%s/stream_register" % STREAM_LEG] == "same"
        and receipt["vacuity"]["stream_witnessed"] is False
        and receipt["status"] != "PASS")

    # The half the public reply cannot show: a recorder whose answer never reached the store graded the
    # handler alone, and the terminal records' two-write life is what keeps the switch's other arm honest.
    unstored_streams = copy.deepcopy(twin)
    for one in unstored_streams:
        if one["leg"] == STREAM_LEG:
            one["io_update"] = [r for r in one["io_update"]
                                if '"kind": "stream"' not in r and '"kind": "stream-end"' not in r]
    receipt = {"engines": {"rust": engine(unstored_streams), "go": engine(unstored_streams),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_stream_update_the_store_never_saw_is_not_pass"] = (
        receipt["parity"]["%s/streams" % STREAM_LEG] == "same"
        and receipt["vacuity"]["stream_witnessed"] is False
        and receipt["status"] != "PASS")

    # What the leg is written to find: a server that retried an update its recorder refused, or that asked
    # a topic it never had, changes the request multiset rather than the clock.
    deeper_streams = copy.deepcopy(twin)
    deeper_streams[STREAM]["streams"] = jsort(
        [json.loads(r) for r in twin[STREAM]["streams"]] + [["error", 4, True, 1, 0]])
    receipt = {"engines": {"rust": engine(deeper_streams), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_second_stream_attempt_is_a_difference"] = (
        receipt["parity"]["%s/streams" % STREAM_LEG] == "DIFF"
        and receipt["vacuity"]["stream_witnessed"] is True
        and receipt["status"] == "PASS_WITH_DIFF")

    # The reader itself, graded rather than trusted. Every guard above compares column values that this
    # function produced, so on its own a reader that always returns [] passes them all -- which is what
    # happened on the first round V battery, where thirteen rows per engine came back empty on both sides
    # and the leg still read `same`. These are the shapes the leg actually hands it: a bare EgressInfo in
    # either spelling, a ListEgress wrapper, an ended record whose field is null, and a refusal body.
    snake = stream_urls_of({"stream_results": [{"url": STREAM_URL, "status": "ACTIVE"}]})
    camel = stream_urls_of({"streamResults": [{"url": STREAM_URL, "status": "ACTIVE"}]})
    wrapped = stream_urls_of({"items": [{"stream_results": [
        {"url": STREAM_URL, "status": "FINISHED"}, {"url": STREAM_URL, "status": "ACTIVE"}]}],
        "next_page_token": ""})
    results["the_stream_url_reader_is_not_blind"] = (
        snake == [["%s" % STREAM_URL, "ACTIVE"]] and camel == snake
        and wrapped == [["%s" % STREAM_URL, "ACTIVE"], ["%s" % STREAM_URL, "FINISHED"]]
        and stream_urls_of({"stream_results": None}) == []
        and stream_urls_of({"status": "EGRESS_LIMIT_REACHED"}) == []
        and stream_urls_of(None) == []
        and stream_urls_of({"items": None}) == []
        # And the column it feeds is populated in the clean fixture, so a battery that files only empty
        # rows is the reader breaking again rather than the engines agreeing on nothing.
        and any(json.loads(r)[1] for r in twin[STREAM]["stream_urls"]))

    # A record whose outputs the server rewrote rather than reported: the url list is the finding, and a
    # port that answered from the request instead of from its recorder would differ here and nowhere else.
    rewrote = copy.deepcopy(twin)
    rewrote[STREAM]["stream_urls"] = jsort(
        [json.loads(r) for r in twin[STREAM]["stream_urls"]
         if json.loads(r)[0] != "answer-remove-after"] + [["answer-remove-after", []]])
    receipt = {"engines": {"rust": engine(rewrote), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_dropped_stream_list_is_a_difference"] = (
        receipt["parity"]["%s/stream_urls" % STREAM_LEG] == "DIFF"
        and receipt["vacuity"]["stream_witnessed"] is True
        and receipt["status"] == "PASS_WITH_DIFF")

    # The blindness clause itself, planted. Two engines that file thirteen empty read-back rows each agree
    # perfectly, so every other gate in the leg stays green and the run would be filed as parity -- which is
    # what happened to the real first battery. This is the plant that says the harness would now notice.
    blind = copy.deepcopy(twin)
    blind[STREAM]["stream_urls"] = jsort(
        [[json.loads(r)[0], []] for r in twin[STREAM]["stream_urls"]])
    receipt = {"engines": {"rust": engine(blind), "go": engine(blind),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_stream_column_that_read_nothing_is_not_pass"] = (
        receipt["parity"]["%s/stream_urls" % STREAM_LEG] == "same"
        and receipt["vacuity"]["stream_witnessed"] is False
        and receipt["status"] != "PASS")

    # Which worker entitles a run to grade the stream leg, as a predicate rather than left to a battery:
    # a probe that serves five of the six shapes, arms a different prefix, or disagrees with itself across
    # its legs must not be filed as having graded all six.
    results["one_stream_leg_per_worker"] = (
        stream_leg_modes([STREAM_PREFIX], list(STREAM_MODES)) == (STREAM_LEG,)
        and stream_leg_modes([STREAM_PREFIX], list(STREAM_ARMED_MODES)) == ()
        and stream_leg_modes([STREAM_PREFIX], sorted(STREAM_MODES) + ["extra"]) == ()
        and stream_leg_modes(["ae-other-"], list(STREAM_MODES)) == ()
        and stream_leg_modes([STREAM_PREFIX, "ae-other-"], list(STREAM_MODES)) == ()
        and stream_leg_modes([""], list(STREAM_MODES)) == ())

    # The two refusal legs read the *same* refused launches, so exactly one of them may run per worker:
    # a plain answer is one attempt, a retryable answer is a ladder, and a leg of one shape graded against
    # a worker of the other reports a launch count that its own run never produced. Graded as a predicate
    # rather than left to a battery, because the wrong answer here is silent.
    results["one_refusal_leg_per_worker"] = (
        refusal_leg_modes(["participant", "track"], [""]) == ("auto-egress-launch-failure",)
        and refusal_leg_modes(["participant", "track"], ["resource_exhausted"])
        == ("auto-egress-worker-exhausted",)
        # A worker that refuses only one of the kinds, advertises a status this harness cannot ask for, or
        # advertises two different statuses across its legs, grades neither claim.
        and refusal_leg_modes(["participant"], ["resource_exhausted"]) == ()
        and refusal_leg_modes([], [""]) == ()
        and refusal_leg_modes(["participant", "track"], ["aborted"]) == ()
        and refusal_leg_modes(["participant", "track"], ["", "resource_exhausted"]) == ())

    # The stop leg is registered on the same rule, for the same reason: the claim it makes is about four
    # answer shapes, so a worker that armed no handler, armed another prefix, or serves only part of the
    # table has to be filed as a leg that did not run rather than a leg that agreed about nothing.
    results["one_stop_leg_per_armed_worker"] = (
        stop_leg_modes([STOP_PREFIX], list(STOP_MODES)) == (STOP_LEG,)
        and stop_leg_modes([STOP_PREFIX], list(STOP_MODES)[::-1]) == (STOP_LEG,)
        and stop_leg_modes([""], list(STOP_MODES)) == ()
        and stop_leg_modes(["ae-other-"], list(STOP_MODES)) == ()
        and stop_leg_modes([STOP_PREFIX], ["answer", "error", "exhaust"]) == ()
        and stop_leg_modes([STOP_PREFIX], []) == ()
        and stop_leg_modes([STOP_PREFIX, ""], list(STOP_MODES)) == ()
        and stop_leg_modes([], list(STOP_MODES)) == ())

    # The ordering leg is registered on the same rule for the same reason: it claims two write orderings, so
    # a worker that ignores the knob, serves another prefix, or forces only one of them is a leg that did not
    # run, never a leg that agreed about nothing.
    results["one_race_leg_per_armed_worker"] = (
        race_leg_modes([RACE_PREFIX], list(RACE_MODES)) == (RACE_LEG,)
        and race_leg_modes([RACE_PREFIX], list(RACE_MODES)[::-1]) == (RACE_LEG,)
        and race_leg_modes([""], list(RACE_MODES)) == ()
        and race_leg_modes(["ae-other-"], list(RACE_MODES)) == ()
        and race_leg_modes([RACE_PREFIX], ["pre"]) == ()
        and race_leg_modes([RACE_PREFIX], []) == ()
        and race_leg_modes([RACE_PREFIX, ""], list(RACE_MODES)) == ()
        and race_leg_modes([], list(RACE_MODES)) == ())

    # A battery that lost the ordering leg entirely is one leg shorter than the fixture and reads green about
    # everything else, which is the shape of the receipt this round must not be able to file.
    lost_race = [l for i, l in enumerate(copy.deepcopy(twin)) if i != RACE]
    receipt = {"engines": {"rust": engine(lost_race), "go": engine(lost_race),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_battery_without_the_race_leg_is_not_pass"] = (
        receipt["vacuity"]["leg_sets_present"] is False
        and "%s/egress_keys" % RACE_LEG not in receipt["parity"]
        and receipt["status"] != "PASS")

    # The worker wrote nothing before it answered: both columns empty, every cell equal, and only its own
    # witness separates the run from a PASS. This is the failure a stale probe binary produces, which is the
    # one the round's own rebuild gate cannot catch on its own.
    no_race = copy.deepcopy(twin)
    for one in no_race:
        if one["leg"] == RACE_LEG:
            one["race"] = []
    receipt = {"engines": {"rust": engine(no_race), "go": engine(no_race),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_race_leg_that_wrote_nothing_is_not_pass"] = (
        receipt["parity"]["%s/race" % RACE_LEG] == "same"
        and receipt["vacuity"]["race_witnessed"] is False
        and receipt["status"] != "PASS")

    # One ordering instead of two: the leg's claim is about both, and the remaining cell still agrees.
    short_race = copy.deepcopy(twin)
    for one in short_race:
        if one["leg"] == RACE_LEG:
            one["race"] = [r for r in one["race"] if json.loads(r)[0] != "terminal"]
    receipt = {"engines": {"rust": engine(short_race), "go": engine(short_race),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_partial_race_table_is_not_pass"] = (
        receipt["parity"]["%s/race" % RACE_LEG] == "same"
        and receipt["vacuity"]["race_witnessed"] is False
        and receipt["status"] != "PASS")

    # The reads are the other half of the instrument. A leg whose broker figures were never taken -- and a
    # run in which the room-set figure itself went missing, which is the figure the leg exists to grade --
    # would still file an equal pair of columns built from nothing.
    blind = copy.deepcopy(twin)
    for one in blind:
        if one["leg"] == RACE_LEG:
            one["egress_keys"] = []
    receipt = {"engines": {"rust": engine(blind), "go": engine(blind),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_race_leg_that_read_the_store_nothing_is_not_pass"] = (
        receipt["parity"]["%s/egress_keys" % RACE_LEG] == "same"
        and receipt["vacuity"]["race_witnessed"] is False
        and receipt["status"] != "PASS")

    truncated = copy.deepcopy(twin)
    for one in truncated:
        if one["leg"] == RACE_LEG:
            one["egress_keys"] = [r for r in one["egress_keys"]
                                  if json.loads(r)[0] != "smembers-room"]
    receipt = {"engines": {"rust": engine(truncated), "go": engine(truncated),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_broker_read_missing_the_room_set_is_not_pass"] = (
        receipt["parity"]["%s/egress_keys" % RACE_LEG] == "same"
        and receipt["vacuity"]["race_witnessed"] is False
        and receipt["status"] != "PASS")

    # And the finding itself: one engine leaves the record out of its room's set because its create met a
    # duplicate, the other writes the entry anyway. The two readings differ on exactly one figure of one
    # ordering, and the leg has to name it rather than average it away.
    invisible = copy.deepcopy(twin)
    invisible[RACE]["egress_keys"] = jsort(
        [["smembers-room", "pre", ["EG_<id>", "EG_<id>"]]
         if (f[0], f[1]) == ("smembers-room", "pre") else f
         for f in (json.loads(r) for r in twin[RACE]["egress_keys"])])
    receipt = {"engines": {"rust": engine(invisible), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_record_invisible_to_its_room_is_a_difference"] = (
        receipt["parity"]["%s/egress_keys" % RACE_LEG] == "DIFF"
        and receipt["vacuity"]["race_witnessed"] is True
        and receipt["status"] == "PASS_WITH_DIFF")

    # ---------------------------- the live-layout leg's instrument ----------------------------
    # Round VI's leg, guarded the way round V guarded its two. The failure this section exists for is the one
    # this round actually hit: with no participant seated under the egress identity, every call landed behind
    # `roomservice.go:281-288`, and a battery of ten refusals per engine read `same` on both columns.
    lost_layout = [l for i, l in enumerate(copy.deepcopy(twin)) if i != LAYOUT]
    receipt = {"engines": {"rust": engine(lost_layout), "go": engine(lost_layout),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_battery_without_the_layout_leg_is_not_pass"] = (
        receipt["vacuity"]["leg_sets_present"] is False
        and "%s/store_order" % LAYOUT_LEG not in receipt["parity"]
        and receipt["status"] != "PASS")

    # Every reply refused: the leg ran, both engines agreed, and neither was ever asked to apply a layout. The
    # API column keeps its shape -- same tags, same order, one code changed -- so only the witness separates
    # this from a pass.
    refused = copy.deepcopy(twin)
    for one in refused:
        if one["leg"] == LAYOUT_LEG:
            one["api"] = [[r[0], 404, r[2]] if r[0].startswith("UpdateLayout-") and r[1] == 200 else r
                          for r in one["api"]]
    receipt = {"engines": {"rust": engine(refused), "go": engine(refused),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_layout_leg_that_never_reached_the_accepted_path_is_not_pass"] = (
        receipt["parity"]["%s/api" % LAYOUT_LEG] == "same"
        and receipt["vacuity"]["layout_witnessed"] is False
        and receipt["status"] != "PASS")

    # One shape of eight missing from the read-backs. The leg's claim covers the whole plan, and the seven
    # rows that survived it are equal on both sides.
    short_layout = copy.deepcopy(twin)
    for one in short_layout:
        if one["leg"] == LAYOUT_LEG:
            one["store_order"] = jsort(
                [json.loads(r) for r in one["store_order"]
                 if str(json.loads(r)[0]) not in ("participant-layout-escaped-oversize",
                                                  "participant-bytes-escaped-oversize",
                                                  "participant-settled-escaped-oversize")])
    receipt = {"engines": {"rust": engine(short_layout), "go": engine(short_layout),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_layout_leg_that_skipped_a_shape_is_not_pass"] = (
        receipt["parity"]["%s/store_order" % LAYOUT_LEG] == "same"
        and receipt["vacuity"]["layout_witnessed"] is False
        and receipt["status"] != "PASS")

    # A value that was still moving when it was read is not a behaviour figure. `settled` is filed precisely so
    # this row cannot be graded as an engine disagreeing about timing, and the gate refuses to let a leg whose
    # reads never stopped moving count as one that measured anything.
    moving = copy.deepcopy(twin)
    for one in moving:
        if one["leg"] == LAYOUT_LEG:
            one["store_order"] = jsort(
                [[json.loads(r)[0], False] if str(json.loads(r)[0]).startswith("participant-settled-")
                 else json.loads(r) for r in one["store_order"]])
    receipt = {"engines": {"rust": engine(moving), "go": engine(moving),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_layout_read_that_never_settled_is_not_pass"] = (
        receipt["parity"]["%s/store_order" % LAYOUT_LEG] == "same"
        and receipt["vacuity"]["layout_witnessed"] is False
        and receipt["status"] != "PASS")

    # The blindness plant, the analogue of the empty url column that passed on round V's first battery. Zero
    # bytes for every tag is what a wrong key prefix, or a seat that never published, files -- and both engines
    # are equally blind, so the column reads `same` and only this clause can see it.
    unseen = copy.deepcopy(twin)
    for one in unseen:
        if one["leg"] == LAYOUT_LEG:
            one["store_order"] = jsort(
                [[json.loads(r)[0], 0] if str(json.loads(r)[0]).startswith("participant-bytes-")
                 else json.loads(r) for r in one["store_order"]])
    receipt = {"engines": {"rust": engine(unseen), "go": engine(unseen),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_layout_participant_that_was_never_in_the_store_is_not_pass"] = (
        receipt["parity"]["%s/store_order" % LAYOUT_LEG] == "same"
        and receipt["vacuity"]["layout_witnessed"] is False
        and receipt["status"] != "PASS")

    # And the finding the leg is written for: a port that also writes the caller's layout onto the egress
    # record. The room holds the same metadata on both sides, so the API and the participant rows agree, and the
    # only thing that moves is the bracket this leg reads on either side of its own calls.
    rewrote_record = copy.deepcopy(twin)
    rewrote_record[LAYOUT]["store_order"] = jsort(
        [["record-unchanged-by-layout", False], ["record-carries-layout", True],
         ["record-bytes-after-layout", 158], ["record-fields-after-layout",
                                              [["1", "bytes", 15], ["10", "varint", 9],
                                               ["11", "varint", 9], ["18", "varint", 10]]]]
        + [json.loads(r) for r in twin[LAYOUT]["store_order"]
           if str(json.loads(r)[0]) not in ("record-unchanged-by-layout", "record-carries-layout",
                                            "record-bytes-after-layout", "record-fields-after-layout")])
    receipt = {"engines": {"rust": engine(rewrote_record), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_layout_written_to_the_egress_record_is_a_difference"] = (
        receipt["parity"]["%s/store_order" % LAYOUT_LEG] == "DIFF"
        and receipt["vacuity"]["layout_witnessed"] is True
        and receipt["status"] == "PASS_WITH_DIFF")

    # ---------- the live-subscriber leg -----------------------------------
    # The same four instruments the layout leg is graded with, aimed at the column this round's finding
    # lives in. The first is the plant that matters most: the claim the round will file is that one engine
    # puts the token's kind details on every row it emits and the other puts them on none, so the grader
    # has to be shown noticing exactly that -- a difference confined to `subscribe`, with the reply codes,
    # the launch counts and the store reads still agreeing.
    def resub(row_, **changes):
        rows = [json.loads(r) for r in row_["subscribe"]]
        row_["subscribe"] = jsort([[k, changes.get(k, v)] for k, v in rows])
        return row_

    dropped = copy.deepcopy(twin)
    resub(dropped[SUB], **{"kind-details-" + name: ["absent"] for name in SUB_SURFACES})
    receipt = {"engines": {"rust": engine(dropped), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["kind_details_dropped_on_one_engine_is_a_difference"] = (
        receipt["parity"]["%s/subscribe" % SUB_LEG] == "DIFF"
        and receipt["parity"]["%s/api" % SUB_LEG] == "same"
        and receipt["vacuity"]["subscriber_witnessed"] is True
        and receipt["status"] == "PASS_WITH_DIFF")

    # A leg whose subscriber never heard the mutation is not a leg that measured silence: both engines
    # would file `absent` for the same reason, which is the reason this column exists to exclude.
    deaf = copy.deepcopy(twin)
    for one in deaf:
        if one["leg"] == SUB_LEG:
            resub(one, **{"update-landed": False})
    receipt = {"engines": {"rust": engine(deaf), "go": engine(deaf),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_subscriber_never_told_the_mutation_is_not_pass"] = (
        receipt["parity"]["%s/subscribe" % SUB_LEG] == "same"
        and receipt["vacuity"]["subscriber_witnessed"] is False
        and receipt["status"] != "PASS")

    # One surface unread on both sides. The leg files six; a reader that quietly returned nothing for one
    # of them -- a wrong key in the reply, a join list the script never parsed -- leaves five to agree
    # about, which is not the six-surface claim the receipt makes.
    half = copy.deepcopy(twin)
    for one in half:
        if one["leg"] == SUB_LEG:
            resub(one, **{"kind-details-list-row": [], "row-present-list-row": False})
    receipt = {"engines": {"rust": engine(half), "go": engine(half),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_subscriber_surface_that_read_nothing_is_not_pass"] = (
        receipt["parity"]["%s/subscribe" % SUB_LEG] == "same"
        and receipt["vacuity"]["subscriber_witnessed"] is False
        and receipt["status"] != "PASS")

    # And the leg that never ran at all: the script died before it emitted a report, so there are no rows
    # to compare and no figures to be suspicious of. Filing an empty column on both engines is what a
    # harness that lost its only wire-reading leg looks like from the matrix's side.
    blind = copy.deepcopy(twin)
    for one in blind:
        if one["leg"] == SUB_LEG:
            one["subscribe"] = []
            one["detail"]["subscriber"]["report"] = None
    receipt = {"engines": {"rust": engine(blind), "go": engine(blind),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_subscriber_leg_that_produced_no_report_is_not_pass"] = (
        receipt["parity"]["%s/subscribe" % SUB_LEG] == "same"
        and receipt["vacuity"]["subscriber_witnessed"] is False
        and receipt["status"] != "PASS")

    # ---------- the webhook-body leg --------------------------------------
    # Nine instruments, in the order a reader needs them. The first two are the shapes this round can be
    # asked to find: a body that lost one field, and a body that arrived twice. Both have to move the cell
    # named for the leg and nothing else, because the claim a webhook page makes is about the inventory a
    # customer's endpoint reads -- not about the reply codes, the launch counts or the store, which stay
    # whatever the clean twin filed.
    def reweb(row_, event, mutate):
        """Mutate one body the way the row assembly files it: through the sort, so the guard grades the
        harness's multiset rather than the order the fixture happened to write the rows in."""
        rows = []
        for raw in row_["webhook_bodies"]:
            one = json.loads(raw)
            if str(one[0]) == event:
                mutate(one[7])
            rows.append(one)
        row_["webhook_bodies"] = jsort(rows)
        return row_

    lost = copy.deepcopy(twin)
    reweb(lost[WEB], "participant_joined", lambda b: b["room"].pop("metadata"))
    receipt = {"engines": {"rust": engine(lost), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_webhook_body_missing_one_field_is_a_difference"] = (
        receipt["parity"]["%s/webhook_bodies" % WEB_LEG] == "DIFF"
        and receipt["parity"]["%s/api" % WEB_LEG] == "same"
        and receipt["vacuity"]["webhook_bodies_observed"] is True
        and receipt["status"] == "PASS_WITH_DIFF")

    repeated = copy.deepcopy(twin)
    rows = [json.loads(r) for r in repeated[WEB]["webhook_bodies"]]
    repeated[WEB]["webhook_bodies"] = jsort(rows + [rows[0]])
    receipt = {"engines": {"rust": engine(repeated), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_webhook_event_delivered_twice_is_a_difference"] = (
        receipt["parity"]["%s/webhook_bodies" % WEB_LEG] == "DIFF"
        and receipt["vacuity"]["webhook_bodies_observed"] is True
        and receipt["status"] == "PASS_WITH_DIFF")

    # Both arms silent. The column would agree perfectly, and it would be agreeing about a harness that never
    # reached a handler -- which is the reading every vacuity gate in this file exists to refuse.
    silent = copy.deepcopy(twin)
    for one in silent:
        if one["leg"] == WEB_LEG:
            one["webhook_bodies"] = []
            one["detail"]["webhook"]["kinds"] = []
            one["detail"]["webhook"]["count"] = 0
            # What the leg would actually file for an arm that sent nothing: the window ran out, so the
            # stream is quiet (`stable`) but the sequence never completed.
            one["detail"]["webhook"]["complete"] = False
            one["detail"]["webhook"]["settled"] = False
    receipt = {"engines": {"rust": engine(silent), "go": engine(silent),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["an_arm_that_delivered_no_body_is_not_pass"] = (
        receipt["parity"]["%s/webhook_bodies" % WEB_LEG] == "same"
        and receipt["vacuity"]["webhook_bodies_observed"] is False
        and receipt["status"] != "PASS")

    # The reference arm short of a family. The gate asks Go, and only Go, to have landed all five, because a
    # run where the server that defines the shape never emitted `room_finished` has nothing for the candidate
    # to be different from; the candidate stays free to be short of it, which is the finding above.
    unfin = copy.deepcopy(twin)
    short = [json.loads(r) for r in unfin[WEB]["webhook_bodies"]
             if str(json.loads(r)[0]) != "room_finished"]
    unfin[WEB]["webhook_bodies"] = jsort(short)
    unfin[WEB]["detail"]["webhook"]["kinds"] = sorted(str(r[0]) for r in short)
    unfin[WEB]["detail"]["webhook"]["complete"] = False
    unfin[WEB]["detail"]["webhook"]["settled"] = False
    receipt = {"engines": {"rust": engine(twin), "go": engine(unfin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_reference_arm_that_never_finished_the_room_is_not_pass"] = (
        receipt["vacuity"]["webhook_bodies_observed"] is False
        and receipt["status"] != "PASS")

    # A witness that claims the sequence completed while the filed rows say otherwise. The leg's own figures
    # are what the first clause reads, so without the row-derived half of `webhook_bodies_observed` a leg
    # whose waiting logic was wrong -- or whose detail block was hand-edited -- would grade five inventories
    # as six. This is the guard that the second half is load-bearing.
    lying = copy.deepcopy(twin)
    rows = [json.loads(r) for r in lying[WEB]["webhook_bodies"]
            if str(json.loads(r)[0]) != "participant_left"]
    lying[WEB]["webhook_bodies"] = jsort(rows)
    lying[WEB]["detail"]["webhook"]["kinds"] = sorted(str(r[0]) for r in rows)
    receipt = {"engines": {"rust": engine(twin), "go": engine(lying),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_reference_witness_that_outruns_its_own_rows_is_not_pass"] = (
        receipt["vacuity"]["webhook_bodies_observed"] is False
        and receipt["status"] != "PASS")

    # A body the sink could not parse compares as its 120-byte prefix, which is an inventory of nothing. The
    # handler files `unparsed` for exactly that case and the leg counts the rows, so the gate reads the count
    # rather than trusting the delivery list to be whole.
    truncated = copy.deepcopy(twin)
    for one in truncated:
        if one["leg"] == WEB_LEG:
            one["detail"]["webhook"]["unread"] = 1
    receipt = {"engines": {"rust": engine(truncated), "go": engine(truncated),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_truncated_webhook_body_is_not_pass"] = (
        receipt["parity"]["%s/webhook_bodies" % WEB_LEG] == "same"
        and receipt["vacuity"]["webhook_bodies_observed"] is False
        and receipt["status"] != "PASS")

    # And a stream that was still moving when the leg looked away: the row set is whatever had landed at that
    # instant, so the two arms would be comparing two different partial inventories.
    flowing = copy.deepcopy(twin)
    for one in flowing:
        if one["leg"] == WEB_LEG:
            one["detail"]["webhook"]["stable"] = False
            one["detail"]["webhook"]["settled"] = False
    receipt = {"engines": {"rust": engine(flowing), "go": engine(flowing),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_webhook_stream_that_never_stopped_moving_is_not_pass"] = (
        receipt["vacuity"]["webhook_bodies_observed"] is False
        and receipt["status"] != "PASS")

    # The inverse of the two gates above, and the one this round's finding depends on: a candidate whose room
    # never produced a `room_finished`, watched until its stream went quiet, is a completed comparison rather
    # than a failed provocation. Without this guard the leg cannot tell "Rust sends no terminal body" apart
    # from "the harness gave up", and the difference is the round.
    candidate_short = copy.deepcopy(twin)
    kept = [r for r in (json.loads(x) for x in candidate_short[WEB]["webhook_bodies"])
            if str(r[0]) != "room_finished"]
    candidate_short[WEB]["webhook_bodies"] = jsort(kept)
    candidate_short[WEB]["detail"]["webhook"]["kinds"] = sorted(str(r[0]) for r in kept)
    candidate_short[WEB]["detail"]["webhook"]["count"] = len(kept)
    candidate_short[WEB]["detail"]["webhook"]["complete"] = False
    candidate_short[WEB]["detail"]["webhook"]["settled"] = False
    receipt = {"engines": {"rust": engine(candidate_short), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_candidate_short_of_a_family_is_still_comparable"] = (
        receipt["parity"]["%s/webhook_bodies" % WEB_LEG] == "DIFF"
        and receipt["vacuity"]["webhook_bodies_observed"] is True
        and receipt["status"] == "PASS_WITH_DIFF")

    # The mask the leg puts over a mid-flight room count is graded where it is applied -- on a raw body,
    # through the same `norm` call the delivery rows go through -- rather than through the fixture, because
    # the fixture holds post-mask values by construction. What it has to show is that the key survives with a
    # starred value, so a port that omits the field entirely still differs, and that the terminal bodies,
    # which the leg does not hand this key set, keep their counts whole.
    counted = norm({"room": {"numParticipants": 2, "numPublishers": 1, "sid": "RM_aaaa"}},
                   VOLATILE_ITEMS | WEB_ROOM_COUNTS)["room"]
    results["a_midflight_room_count_loses_its_value_and_keeps_its_key"] = (
        counted == {"numParticipants": "*", "numPublishers": "*", "sid": "RM_<id>"}
        and norm({"room": {"numParticipants": 2}}, VOLATILE_ITEMS)["room"]["numParticipants"] == 2)

    # The figure this round's finding is made of, graded through the cell that will carry it: a candidate whose
    # departure notice counts the member it is removing -- the pre-fix shape, `1/1` against the oracle's absent
    # counts at nine publish-second samples -- has to move `webhook_bodies` and nothing else on the leg.
    leaving = copy.deepcopy(twin)
    reweb(leaving[WEB], "participant_left",
          lambda b: b["room"].update(numParticipants=1, numPublishers=1))
    receipt = {"engines": {"rust": engine(leaving), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_departure_notice_that_counts_the_leaving_member_is_a_difference"] = (
        receipt["parity"]["%s/webhook_bodies" % WEB_LEG] == "DIFF"
        and all(v == "same" for k, v in receipt["parity"].items()
                if k.startswith(WEB_LEG + "/") and k != "%s/webhook_bodies" % WEB_LEG)
        and receipt["vacuity"]["webhook_bodies_observed"] is True
        and receipt["status"] == "PASS_WITH_DIFF")

    # And the boundary that makes the gate above mean something, written against the constants rather than a copy of
    # them. The mask still covers every row whose count tracks the refresh tick, and the departure is the non-terminal
    # event it has stepped back from. A later round that widened the tuple back would silence this cell, so the
    # narrowing has to be justified here to pass. Read off `WEB_MIDFLIGHT_OFF` rather than the module alias: round IX
    # made the alias a function of a config leaf, so a guard on the alias grades whichever branch the environment
    # happened to export and goes quiet the other way.
    results["the_departure_row_is_the_one_this_leg_unmasked"] = (
        set(WEB_MIDFLIGHT_OFF) == set(WEB_EVENTS) - {"room_started", "participant_left", "room_finished"})

    # The leaf relation itself. Arming `room.enable_full_room_in_webhooks` is what makes a track notice carry a room
    # object at all (pinned Go `room.go:2045-2054` builds `Room{sid, name}` by hand without it), so it is also what
    # makes the occupancy pair on that notice a fact worth comparing -- and exactly one family moves between the two
    # branches. The arrival keeps its star on both, because there both arms read the same published snapshot and only
    # the tick's timing separates them; a plant that let the leaf unstar a second row would silently widen every
    # future round's comparison.
    results["arming_the_full_room_leaf_unstars_the_track_publication_and_nothing_else"] = (
        set(WEB_MIDFLIGHT_OFF) - set(WEB_MIDFLIGHT_ON) == {"track_published"}
        and WEB_MIDFLIGHT == (WEB_MIDFLIGHT_ON if WEB_FULL_ROOM else WEB_MIDFLIGHT_OFF))

    # What the star costs, graded through the same `norm` the delivery rows go through rather than through a fixture
    # that holds post-mask values by construction. Two bodies agreeing on every key and disagreeing on both numbers
    # read as parity under the default mask and as a difference under the armed one -- which is the difference between
    # "the leg cannot pin a tick" and "the engine read a different room", the second of which is this round's gap.
    starred_a = norm({"room": {"sid": "RM_aaaa", "name": WEB_ROOM,
                               "numParticipants": 0, "numPublishers": 0}},
                     VOLATILE_ITEMS | WEB_ROOM_COUNTS)["room"]
    starred_b = norm({"room": {"sid": "RM_aaaa", "name": WEB_ROOM,
                               "numParticipants": 1, "numPublishers": 1}},
                     VOLATILE_ITEMS | WEB_ROOM_COUNTS)["room"]
    whole_a = norm({"room": {"sid": "RM_aaaa", "name": WEB_ROOM,
                             "numParticipants": 0, "numPublishers": 0}}, VOLATILE_ITEMS)["room"]
    whole_b = norm({"room": {"sid": "RM_aaaa", "name": WEB_ROOM,
                             "numParticipants": 1, "numPublishers": 1}}, VOLATILE_ITEMS)["room"]
    results["a_publication_count_is_compared_by_value_only_when_the_leaf_is_armed"] = (
        starred_a == starred_b and whole_a != whole_b
        and starred_a["numParticipants"] == "*" and whole_a["numParticipants"] == 0)

    # Round IX's figure, graded through the cell that carries it. The fixture's publication row is the leaf-off shape
    # (`{sid, name}`, which is what the baseline builds by hand), so planting the pair here differs by key presence as
    # well as by value -- the stronger of the two readings, and the one the pre-fix receipts file on both arms:
    # `/room/numParticipants` and `/room/numPublishers` present with `1` where the oracle wrote neither key. It has to
    # move `webhook_bodies` and nothing else on the leg.
    publishing = copy.deepcopy(twin)
    reweb(publishing[WEB], "track_published",
          lambda b: b["room"].update(numParticipants=1, numPublishers=1))
    receipt = {"engines": {"rust": engine(publishing), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_track_notice_that_counts_a_member_the_snapshot_never_published_is_a_difference"] = (
        receipt["parity"]["%s/webhook_bodies" % WEB_LEG] == "DIFF"
        and all(v == "same" for k, v in receipt["parity"].items()
                if k.startswith(WEB_LEG + "/") and k != "%s/webhook_bodies" % WEB_LEG)
        and receipt["vacuity"]["webhook_bodies_observed"] is True
        and receipt["status"] == "PASS_WITH_DIFF")

    # And the figure the leg was written to find: one event delivered twice has to read as a difference on
    # the cell named for it and on the two columns that long predate it. A duplicate the grader cannot see
    # would let the exact divergence this round chases file as parity.
    doubled = copy.deepcopy(twin)
    stalled = doubled[STALL]
    stalled["webhook_per_egress"] = stalled["webhook_per_egress"] * 2
    stalled["webhook_counts"] = ['[0,0,2]']
    stalled["detail"]["stall_attempts"] = ['["egress_ended", 2]']
    receipt = {"engines": {"rust": engine(doubled), "go": engine(twin),
                           "rust-no-worker": engine(pair), "go-no-worker": engine(pair)}}
    compare(receipt)
    results["a_webhook_delivered_twice_is_a_difference"] = (
        receipt["parity"].get("%s/stall_attempts" % STALL_LEG) == "DIFF"
        and receipt["parity"]["%s/webhook_per_egress" % STALL_LEG] == "DIFF"
        and receipt["parity"]["%s/webhook_counts" % STALL_LEG] == "DIFF"
        and receipt["status"] == "PASS_WITH_DIFF")

    # The run-port mask, narrow from both sides.
    probe = set(RUN_PORTS)
    RUN_PORTS.update({61234, 61235})
    masked = norm({"url": "http://127.0.0.1:61234/x"}) == norm({"url": "http://127.0.0.1:61235/x"})
    RUN_PORTS.discard(61235)
    narrow = norm({"url": "http://127.0.0.1:61234/x"}) != norm({"url": "http://127.0.0.1:61235/x"})
    host = norm({"url": "http://127.0.0.1:61234/x"}) != norm({"url": "http://10.0.0.9:61234/x"})
    RUN_PORTS.clear()
    RUN_PORTS.update(probe)
    results["per_run_port_mask_is_narrow"] = masked and narrow and host

    # Same discipline for the header-name fold: casing is folded away, presence is not. A fold that
    # quietly became "ignore the headers column" would pass the first half and fail this one.
    results["folding_header_case_keeps_the_set_it_grades"] = (
        header_names(["Authorization", "Content-Type"]) == header_names(["authorization", "CONTENT-TYPE"])
        and header_names(["Authorization", "Host"]) != header_names(["Authorization"])
        and header_names([]) == [] and header_names(None) == [])

    # The `EV_` family joins the id mask because the value is this delivery's, not either engine's; the
    # mask keeps the prefix, and the shape column is what says the field was there at all. Checked from
    # both ends: a value outside every family the run generates must still compare whole, or the mask is
    # a regex swallowing anything that looks like an id.
    results["an_event_id_folds_by_prefix_and_is_graded_by_shape"] = (
        norm({"id": "EV_aaaaaaaaaaaa"}) == norm({"id": "EV_bbbbbbbbbbbb"})
        and norm({"id": "EV_aaaaaaaaaaaa"})["id"] == "EV_<id>"
        and norm({"id": "XX_aaaaaaaaaaaa"}) != norm({"id": "XX_bbbbbbbbbbbb"})
        and event_id_shape({"id": "EV_aaaaaaaaaaaa"}) == ["EV_", 15]
        and event_id_shape({"id": "XX_aaaaaaaaaaaa"}) == ["XX_", 15]
        and event_id_shape({"id": ""}) == ["absent", 0] and event_id_shape(None) == ["absent", 0])

    # A webhook token signed the protocol's way, and every way it could be wrong instead.
    def b64url(data):
        return base64.urlsafe_b64encode(data).rstrip(b"=").decode()

    wire = b'{"event":"egress_ended","egressInfo":{"status":"EGRESS_FAILED"}}'
    head = b64url(json.dumps({"alg": "HS256", "typ": "JWT"}, separators=(",", ":")).encode())
    payload = b64url(json.dumps({"iss": KEY, "iat": 1000, "nbf": 1000, "exp": 1300,
                                 "sha256": base64.b64encode(
                                     hashlib.sha256(wire).digest()).decode()},
                                separators=(",", ":")).encode())
    good = head + "." + payload + "." + b64url(hmac.new(
        SECRET.encode(), (head + "." + payload).encode(), hashlib.sha256).digest())
    facts = jwt_facts(wire, good)
    results["a_protocol_signed_token_verifies_through_the_column"] = (
        facts[0] == "jwt" and facts[1] == ["alg", "typ"] and facts[3] and facts[4]
        and facts[5] and facts[6] == 300)
    forged = head + "." + payload + "." + b64url(b"\x00" * 32)
    results["a_webhook_delivery_that_is_not_what_it_claims_is_a_different_figure"] = (
        jwt_facts(wire + b" ", good)[4] is False
        and jwt_facts(wire, forged)[5] is False
        and jwt_facts(wire, "Bearer " + good)[0] == "scheme-prefix"
        and jwt_facts(wire, None)[0] == "no-authorization-header"
        and jwt_facts(wire, head + "." + payload) == ["not-a-jwt", good[:12]])
    NON_COMPARABLE.clear()
    NON_COMPARABLE.update(filed_exemptions)
    return results


if __name__ == "__main__":
    raise SystemExit(main())
