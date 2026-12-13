# `Room.ActiveRecording` on the real signaling path

Two halves of one question: does the Rust server derive `Room.ActiveRecording`
where the pinned Go server derives it, and does it *deliver* the derivation the
same way?

- `run-paired.py` starts one fresh Go reference and one fresh Rust candidate from
  a byte-identical YAML (only the three ports differ), waits for HTTP readiness,
  runs `run.mjs` against both, then shuts both down with SIGINT and requires
  `exit == 0` from each.
- `run.mjs` does the observation itself: authenticated raw `/rtc` WebSocket
  signaling joins (hand-rolled HS256 JWT, no SDK) and `twirp/livekit.RoomService`
  reads. `../signed-name-limits/raw-protocol.mjs` supplies the bounded
  descriptor reader, untouched.

## Usage

```sh
/usr/bin/python3 -I tests/interop/room-active-recording/run-paired.py \
    --go /abs/livekit-server --rust target/release/livecloud --output /tmp/ar-pair
```

Stdlib-only Python; no PyYAML, no npm install. Ports 18230-18232 (Go) and
18240-18242 (Rust) must be free; the harness refuses to share them. `--node`
overrides the `node` binary. A failed profile is retained in `pair.json` and the
runner exits non-zero — never reported as partial.

## What the Go oracle actually does

`video.recorder` and the **top-level** `kind` claim are the two halves of
`ParticipantImpl.IsRecorder` (`pkg/rtc/participant.go:603-606`). `kind` is a
`ClaimGrants` field (`auth/grants.go:164`, read by `GetParticipantKind` :189 and
mapped by `kindToProto` :820-825, which wants the uppercase enum name);
`VideoGrant` has no `kind` field, so `video.kind` is ignored by both servers.
Placing it correctly is what makes the `egress-kind` profile flip.

- First recorder to arrive: `room.go:485-490` sets the sticky-on flag and marks
  the room's `protoProxy` dirty with `immediate=true`.
- Departure: `room.go:1441-1455` re-scans **only** when the leaving participant
  `IsRecorder`, and the rescan sees the map after `delete` (`room.go:1430`), so
  the last recorder clears it. A plain departure never re-reads the flag.
- `ToProto()` is `protoProxy.Get()` (`room.go:324-326`) — an *asynchronous cache*
  refreshed by another goroutine. So the joiner's own `JoinResponse` still
  carries the pre-flip value; the flip reaches it through the immediate
  `RoomUpdate`. `IsReady()` is JOINED|ACTIVE (`participant.go:627-640`) and
  `SendJoinResponse` sets JOINED (`participant_signal.go:60-65`), which is why a
  raw WS joiner is a ready subscriber at that moment.
- `roomUpdateInterval = 5s` (`room.go:68`) is the debounced cadence; the store
  sees the flip because `OnRoomUpdated` calls `StoreRoom`
  (`pkg/service/roommanager.go:714-718`) and `ListRooms` reads only that store
  (`pkg/service/roomservice.go:123`).

## The join frame, which used to be the one leg the two servers did not share

`run.mjs` keeps `joinFlag` outside `obs` because it belongs to the joining peer
rather than the watcher, but it is no longer a difference: `JOIN_PATH` in both
files names `[false, false]` for every profile, so the recorder's own
`JoinResponse` says `false` on both servers and the flip arrives on the immediate
`RoomUpdate`. Rust reached that answer on 2026-12-13 by reading the published
room snapshot at the join site, the same object `ToProto()` returns; before that
it published the value it had just committed, so its joiner saw `true` and this
gate recorded the mismatch as a documented read-path difference. The stale read
is not a scheduling race — see `crates/rtc-core/src/room/tests/join_published_room.rs`
for why `Join` holds the room lock across the read. Every other observed field
must be equal, as before.

## Judgement

`obs` per profile, required equal between servers and required to satisfy the
Go-source expectations on **both** sides:

| profile | `flip_class` | `clear_class` | `list_rooms_p1/p2/p3` | `room_flags.p1` |
|---|---|---|---|---|
| `recorder-grant` | `immediate` | `immediate` | `true/false/false` | `[true]` |
| `egress-kind` | `immediate` | `immediate` | `true/false/false` | `[true]` |
| `plain-control` | `none` | (interval refresh, not a clear) | `false/false/false` | `[]` |

`classOf` measures arrival time against `IMMEDIATE_BOUND_MS = 2500`, a 2x margin
under the 5 s interval. For the plain profile the only push is the interval
refresh landing ~2 s into phase 2, so its `clear_class` says nothing semantically
and is not asserted; the load-bearing plain legs are the empty phase-1 window and
the never-true flag values. `cross_profile_control` requires the recorder and
plain `flip_class` to differ on each server, so a grant-blind implementation
cannot agree with itself.

## Result (2026-12-09)

`livekit-rs-docs/evidence/2026-12-09/spec0077-368-active-recording-pair/` holds
the passing paired run (`PASS_ACTIVE_RECORDING_FLAG_PAIR`, runner/Go/Rust exits
`0/0/0`), both configs, and both server logs — empty, since the config sets
`logging.level: error` and nothing errored.

The reference binary there is
`bb7e763b9b725d997b51a7ab29f0078dd433eeec45010c0cb8f6809d7ad70d26`, built from
`e5655ac20267fa5005dccaf3f0e3bfc3ea688c07` (v1.13.10) with Go 1.27.4. A second
oracle build from the same source with Go 1.26.3
(`a88cd5bceb9a082b51d36ed4189c15a8489927f45f0b3b2724756aff7e3425c5`) exists but
was **not** paired before the round's cleanup, and this host caches no Go 1.26.0
toolchain, so the ledger's earlier oracle sha for that commit cannot be
byte-reproduced here; source commit, toolchain and resulting sha are recorded
instead.

No source-mutation leg was run for this delivery. The discriminating legs inside
the harness are the `plain-control` profile, which a grant-blind server cannot
distinguish from `recorder-grant`, the named `JOIN_PATH` pair, and the
phase-1-empty requirement that punishes any server pushing on every join.

## Not covered

Media/RTP, `/rtc/validate`, egress or ingress execution, webhook delivery,
`WebhookInfo` analytics, and the `num_participants` treatment of
dependent/hidden participants. The flag is only observed through WS signaling and
the twirp room store — no HTTP/2 or SDK client is involved.
