# AddTrack pending-slot reclaim

Paired differential of the AddTrack admission gate, measured from a real Chromium publisher against
one launched node of each engine.

## What is compared

The baseline caps how many track declarations a participant may have pending media for at once
(`cMaxPendingTracks = 20`), and frees the slots that are past the publication wait *before* it
refuses:

* `pkg/rtc/participant.go:3094-3100` — at the cap, `supervisor.TimedOutPublications()` is drained and
  each report goes through `releasePendingTrackLocked` (`:2986-3028`), which drops the declaration,
  remembers its cids, removes the supervisor's record and answers `TrackUnpublished`.
* `pkg/rtc/supervisor/participant_supervisor.go:132-144` with
  `pkg/rtc/supervisor/publication_monitor.go:156` — a publication counts as timed out once
  `publishWaitDuration` (30s) has passed since it was unmuted on a connected publisher peer
  connection, and the answer must still hold on a fresh check.

Three further branches of the same function are graded, because the same requests reach them:

| branch | source | what a client sees |
|---|---|---|
| pending cap decided before the cid-busy branch | `:3102-3113` runs before `:3282` | at the cap, a repeated cid gets the *pending* refusal, not `QUEUED` |
| `cMaxPendingQueuedTracks = 3` | `:3294-3305`, `setTrackID` at `:3890-3921` | the queue holds 3 track *infos* — the declaration counts, so 2 `QUEUED` then `LIMIT_EXCEEDED` with `numPendingTracksQueued: 3` |
| unknown `req.Sid` | `:3076-3086` | `NOT_FOUND` with **no** message text |

Both engines default `reconnect_on_publication_error` to false (`pkg/service/roommanager.go:458-461`,
`crates/lk-config/src/normalize.rs:654`), so the reclaim is the only way out of a full pending set: a
node without it locks the participant out of publishing for the life of the peer connection.

## How it runs

```
python3 tests/interop/addtrack-pending-slot-reclaim/run-pair.py \
    --official /path/to/livekit-server --rust /path/to/livecloud --output /tmp/out \
    [--runs 2] [--redis-mode {isolated,shared}] [--wait-ms 31000] [--fill-max 26]
```

Exit 1 if a graded axis diverges, 2 if a leg did not complete, 0 on alignment.

`publisher.mjs` serves the pinned `livekit-client` UMD build to Chromium (fake capture devices),
connects, publishes one real audio track, and then declares synthetic-cid AddTracks through the SDK's
own `client.sendRequest`. The real publication is not decoration: it is what drives the publisher
peer connection to `connected`, which is what arms the baseline's monitor. The declarations are sent
through the internal seam because the state under test — "declared, media never arrived" — is not
reachable through a public SDK call. Every WebSocket frame in both directions is mirrored losslessly
and decoded with the pinned `@livekit/protocol`, so the graded values are taken off the wire rather
than from the SDK's interpretation of it.

Phases, in order, each recorded with the answer's reason, message, request id and the full echoed
`AddTrackRequest`:

1. `queued-cap` — six declarations on one cid, while there is cap headroom.
2. `unknown-sid` — a declaration carrying a sid that does not exist.
3. `fill` — distinct cids until the refusal, which is where the pending set is exactly at the cap.
4. `cap-dup-cid` — at the cap, a cid that already has queued entries: the ordering witness.
5. `wait` + `reclaim-probe` — after `--wait-ms`, one more declaration. The baseline releases the
   timed-out slots inside this request and answers `TrackPublished`; the pre-fix candidate keeps
   refusing. The graded axes are the reclaimed sid set, its equality with the stale declarations, the
   exclusion of the live audio track, and `reclaim_inside_request` — every release falling between the
   probe request and the monitor's 1s tick after it, which is what separates a gate-driven release from
   a background sweep. The raw millisecond offsets are filed per run but not graded: the first green pass
   read 4 ms on the baseline against 2 ms on the candidate, and that difference is host scheduling rather
   than engine behaviour.

`--runs` repeats the whole session per engine. The reclaim leg is timer-driven, so one observation of
it is an anecdote; the repeats are what make it a result.

## Identity and topology guards

* The Go binary is refused unless it hashes to `base.GO_ORACLE_SHA256`, and both binaries' digests are
  written into the receipt.
* Each side boots on config bytes that are identical modulo the per-leg redis port; both hashes are
  recorded.
* `--redis-mode` is a measurement axis, not a precondition: `isolated` (default) gives each engine leg
  its own owned broker on a reserved port, `shared` runs both legs against one instance held open
  until teardown and flushed between legs. Each leg's `redis_port`, pid, `connected_clients` at
  `:start`/`:ready`/`:run<i>`/`:measured`/`:end`, peak, `connections_opened` and `alive_at_leg_end`
  land in `PAIR.json`. The broker scaffolding is imported from
  `tests/interop/prom-listener-route-policy/run-pair.py`, so both rounds record the same thing the
  same way.
* A leg is compared run-by-run only if its preconditions agree (`status`, SDK version, the real audio
  publication, the publisher peer connection reaching `connected`, no page errors, and the probe
  landing more than `publishWaitDuration` after the last declaration). Any disagreement is reported as
  `PRECONDITIONS BROKEN` with exit 2 rather than as a divergence — or, worse, as silence.

## Receipts

`PAIR.json` holds `legs.<side>.runs[].view` (the graded face), the full phase records, and
`frames_sha256` for each `frames-<side>-<i>.json` wire log written beside it. The frame logs are the
primary artifact; the view is a projection of them.
