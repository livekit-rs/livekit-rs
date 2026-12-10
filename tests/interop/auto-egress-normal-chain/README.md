# Automatic recording through the normal launch chain (SPEC-0077 #368)

`run-owned.py` runs the **same leg sequence twice** — once against the pinned Go
oracle, once against `livecloud` — inside one Redis-configured server per engine,
and grades the two transcripts field by field. It answers the question a
protocol-level test cannot: does `CreateRoom`, a named preset, a JWT-carried
`roomConfig` and a real browser publication actually reach the recording
launcher in the built server, and does the server then answer the same public
reads as Go.

By default each engine leg owns its Redis (`--save "" --appendonly no`), its Egress worker, its
webhook sink and its server process, on ephemeral ports, with `node_ip:
127.0.0.1` and TURN disabled. Nothing is shared between the two runs. `--redis-mode shared`
relaxes the first clause only: one broker the harness starts and keeps for the whole run, each leg
on its own db index with a keyspace flushed at hand-out — and the run grades which topology it
actually got, per leg, rather than trusting the flag (see the Redis section). The ports are
*reserved* rather than merely sampled: `reserve_ports` keeps each probe socket bound until
the launch that needs it closes it, because on a host running several rounds at once a
number that was read free and then let go is routinely taken by someone else before the
server binds it — `c368k-pair13` lost its oracle that way (`listen tcp :62458: bind: address
already in use`, zero Go legs) while the candidate's twelve legs completed.

## What is injected and what is not

The Egress worker here is a **test handler written for this harness** (`worker.go`,
built against the pinned module's `go.sum` with the recipe below; the pinned tree ships
no probe worker of its own — `cmd/` holds only `server` and `test-server`). It
registers on the
Redis bus, answers `StartEgressAffinity`/`StartEgress`, then replays the recorder
lifecycle against `IOInfo`: `CreateEgress` twice (the second call is the duplicate
the real handler guards against), `UpdateEgress(EGRESS_ACTIVE)`, then
`UpdateEgress(EGRESS_COMPLETE)` with a file result. Every step is written as a
JSONL witness to stdout.

That worker is the only recorder in these runs. It writes **no media** and opens
**no connection to any storage service**; the file results are strings it makes
up. A PASS here means the server produced the same requests, the same store
transitions and the same webhooks as Go — it is not evidence that an
`audio/ogg` file was ever encoded or uploaded.

`启动链路本身没有注入`：server 用 `--config` + `--dev` 正常启动，房间通过公共 Twirp
或带 grant 的 JWT 创建，媒体来自真实 Chromium。`--dev` 只在没有配置 key 时补占位
key、打开调试路由并放宽日志,原版与候选两侧行为一致（已核对
`cmd/server/main.go:195-244`、`pkg/config/config.go:705-735` 与
`crates/lk-config/src/load.rs`），因此 grant 仍然是真实权限来源。

## Usage

Grade the grader first — it starts nothing:

```sh
python3 -I -B run-owned.py --selftest-parity
```

Sixty-five guards must print `"status": "PASS"`. They prove the parity matrix rejects
a mutated witness, a missed expectation, an empty run, a missing leg set, an
absent leg name, an ACTIVE window that never held anything and a recorder series
that never sighted a recorder, that `Engine.listing` really is
order-independent (reordered rows read as equal, a dropped row or a changed field
reads as DIFF), and that the `tracks` column sees the two figures this round
fixes *through* the participant normaliser — a changed published codec mime and a
layer that gained a repair SSRC each read as DIFF on their own leg and `same` on the
untouched one, a fresh session's own msid/SSRCs and a swapped track order read as
`same`, and a missing row still reads as DIFF. Four guards prove that a non-comparable
column is narrow: it is allowed, filed, does not exempt the rest
of its leg, and an exemption that stops being exercised blocks `PASS`. Six more
grade the declared-divergence rules (below): allowed and filed, refused when the
leg now agrees, refused when the extra rows are not whole duplicate launches,
refused on the undeclared side, refused outside the columns it names, and the
committed entries themselves checked for shape. Four grade the rejoin leg's launch target
now that it is exact again: the oracle figure passes, a pair over it fails, a pair short of
it fails, and `room_composite` stays exact whatever the launch kinds do. Two grade the
port reservation: a number `reserve_ports` returns must be genuinely bound by this process
until the launch that needs it (a plain bind of the same address must fail), and it must be
free again after `release_ports`.

Twenty-one guards joined the twenty-nine the C368-k harness commit left; C368-l replaced six
of them — the bounded-launch-target group — with the four exact-target guards above, and fifteen
more arrived with the Redis modes (see below), so the delivered tree carries sixty-five.
Thirteen belong to the published-identity figure rather than to the launch
counts, because that figure is what the round's Rust fix moves: the wire codec list the
browser's own `outbound-rtp` stats name, the payload order of the publisher's `m=audio`
line, the order the server answered with, the participant row read while the publisher was
still connected, and the mute transition that only that read can date. Each is a column of
its own, and each has a mutated twin that must make it `DIFF` on its own leg while the
untouched legs stay `same` — the answer-order guard additionally requires that its twin
differs on **no other** column, which is what separates "the server promoted its own codec
in the answer text" from "the receiver prefers it".

`livekit-docs/server/evidence/<date>/<slot>/derive/plant_grader.py` then breaks the
harness on purpose (twenty-nine plants: a blanket exemption, a normaliser that swallows every
identity figure, a leg-wide exemption, an ignored unexercised exemption, a dropped
row count, a flattened repair SSRC, an unchecked extra-launch shape, an unexplained
difference inside a declared leg, a stale declaration kept, an intersection that hides the
undeclared side's delta keys, an empty read credited with rows, an ungraded offer order, an
ungraded answer order, a run that files no SDP at all, the three ways the participant
mask can be widened — applied to every read, extended onto the published codec, or inherited
by the during-session read — the three ways the rejoin leg's exact launch target can be wrong
(turned into a floor, which is this round's defect: a re-publish that starts a second pair;
turned into a ceiling, which is the direction a server that never fires `hasPublished` fails
in and the reason the old bound kept the oracle figure as a floor; or allowed to skip a kind),
a run whose expectation gate stops reading the legs at all, the two ways a port reservation can
be wrong (handed back the moment it is read, which is the race that cost `c368k-pair13` its
oracle, and never handed back at all), and the six ways the Redis modes can be wrong: a shared
layout that hands every leg the same keyspace, a topology claim that stops being compared to the
promise, a broker a leg was allowed to stop, a keyspace census that always agrees, a worker whose
reported keyspace is no longer read against the layout, and a leg whose audit filed no connection
figure at all) and shows `selftest()` rejects each one by the guard whose
judgement it destroyed.

Full paired run (~20 minutes, four engine starts):

```sh
python3 -I -B run-owned.py \
    --go /abs/livekit-server --rust /abs/livecloud \
    --worker /abs/probe-egress-worker \
    --output /tmp/auto-egress-chain-$(date +%s)
```

`--legs recorder,sdk-token-config` narrows the sequence for debugging; a filtered
run can never satisfy the vacuity gate and is never a receipt.
`--publish-seconds` (default 12) sets how long each browser session publishes.
`--skip-no-worker` drops the two worker-less legs.
`--redis-mode {isolated,shared}` (default `isolated`) chooses how the four legs get their
Redis; the next section is about what each mode promises and what the run files to prove it.

## Redis topology: `--redis-mode {isolated,shared}`

`isolated` is what every graded paired receipt of this harness has used: each of the four
legs starts its own `redis-server` on its own reserved free port and stops it with the leg,
so no two engines can see each other's keys, room docs or PSRPC rows.

`shared` starts one broker for the whole run on one reserved port (`--bind 127.0.0.1 --save ""
--appendonly no --databases 16`), hands each leg a flushed keyspace — `SELECT <db>` then
`FLUSHDB ASYNC` on one connection, because `SELECT` is connection state — and keeps that
process up until the last leg has stopped. `CONFIG GET databases` is read back and asserted
before the run goes on, so a build with fewer databases than legs cannot silently collapse
two legs onto one keyspace. The leg's generated config carries `"redis": {"db": <index>}` and
the probe worker is launched with `WORKER_REDIS_DB` set to the same index.

Sharing is sound here only because the legs run **sequentially**. PSRPC's Redis bus
(`protocol/rpc` → `psrpc/pkg/bus/redisbus`) is plain Pub/Sub, and Pub/Sub channels are global
across db indexes — there is no bus namespace knob — so two engines attached at the same time
would answer each other's `StartEgress`. That is why `db` separation is paired with the
sequential schedule instead of offered as general isolation, why `redis_layout` refuses a
shared run with more legs than `REDIS_DBS`, and why the worker needs its own
`WORKER_REDIS_DB`: a worker left on db 0 listens on a different keyspace than its leg's server
and never sees the request.

The mode is graded, not merely filed. `receipt["redis"]` is written before any leg runs and
carries the `mode`, the `layout` (which leg owns which broker and db, plus `config_matches` —
that leg's own `main.json` and its worker's `ready` row read back against the layout), and
then the folded `audit`: `brokers`/`broker_ports`, `keyspaces`/`distinct_keyspaces`,
`per_leg`, and the gates. `per_leg` is what makes the choice auditable — for each leg its
`port` (the `redis_port` it connected to), `db`, `owned`, `mode`, `connections_opened`,
`connected_clients_start`/`_end`, and on a borrowed broker also `connected_clients_peak`, the
sampler's `samples` and `sampler_reconnections`, and `still_up_after_stop`. Those numbers come
from `INFO clients stats` read on one persistent RESP connection per leg:
`connections_opened` is the leg's `total_connections_received` delta with the shared sampler's
own reconnections subtracted (the offset is filed as `reading_connection` rather than
silently dropped). `keyspaces_match_layout` is the broker-side census of every db index: one
no leg was handed must be empty — which is also the proof no other client used the instance
during the run — and one a leg *was* handed must not be.

`redis_verdict` turns `mode_held`, `every_leg_audited`, `no_leg_stopped_the_broker` or
`keyspaces_match_layout` reading false, or any leg whose `config_matches.ok` is false, into a
run-level `FAIL` and files the list in `redis.verdict_failures`. Fifteen guards hold that
rule over synthetic twins, and six plants of the harness — collapsing the shared layout onto
one keyspace, forcing `mode_held`, forcing `no_leg_stopped_the_broker`, forcing
`keyspaces_match_layout`, dropping the worker-keyspace claim, dropping the connection figure
— are each rejected by the guard whose judgement they destroy, so the grading is
load-bearing rather than decorative.

The run writes `execution.json` beside per-engine `main.log`, `worker.jsonl`,
`redis.log` and the browser scripts' JSONL output. Receipts in
`livekit-docs/server/evidence/` keep `execution.json` and the transcripts; the
binaries must be rebuilt from the recipes below.

## Legs

| leg | entry | asserted |
| --- | --- | --- |
| `create-body-composite` | `CreateRoom{egress.room}` | one create-only composite |
| `create-preset-composite` | `CreateRoom{roomPreset:"record"}` | one create-only composite |
| `create-preset-plus-body-publish` | preset **and** body `egress` | body wins wholesale: composite 0, track 0, participant 1 |
| `unknown-preset` | `CreateRoom{roomPreset:"nope"}` | rejected, nothing launched |
| `sdk-preset-token` | WS join, `roomPreset` in JWT | composite + participant (+ every track the server received RTP for) |
| `sdk-token-config` | WS join, `roomConfig.egress` in JWT | participant + track, held ACTIVE then listed |
| `sdk-rejoin-same-identity` | two WS sessions, same identity, each session entering only after no publisher of that identity is listed | one participant/track pair per session, exactly: `participant 2, track 2, room_composite 0`, no exemption and no bound on either engine (see below) |
| `whip-preset-room` | WHIP, `roomPreset` in JWT | composite + participant + 2 tracks |
| `whip-token-config` | WHIP, `roomConfig.egress` in JWT | participant + 2 tracks |
| `whip-into-api-room` | WHIP into an API-created room | participant + 2 tracks |
| `recorder-active-recording` | WHIP with `video.recorder` grant, no egress policy | `ListRooms` sampled across the session: `active_recording` true then false, and when each engine lets a count reach the stored room |
| `recorder-publish-policy` | WHIP with `video.recorder` grant into a room holding both policies | the recorder is still a publisher: participant 1, track 2 |
| `create-without-worker` | `CreateRoom` with no worker on the bus | no launch, no hang |
| `reattach-worker` | worker joins after the create | retained generation does not relaunch |

Every leg carries the same witness bundle: `entered` (worker `StartEgress`
payloads), `io_create`/`io_update` (the replayed `IOInfo` calls),
`webhook_per_egress`/`webhook_counts` (what the sink received),
`api` (the public call that made it happen), `listings`/`list_by_id`
(`Egress.ListEgress` by room, active-only and by id, plus the global read with the
rows that were already in the store when the leg started removed), `tracks`
(`RoomService.ListParticipants` — what the server really holds), `mid`
(`active:true` listings taken while the worker holds the recording ACTIVE) and
`stats` (the browser's own `outbound-rtp` counters). Row collections are
compared as sorted multisets with the count kept beside them, so ordering noise
cannot fake a difference and a dropped or duplicated row cannot hide one.

The global `ListEgress` read is graded **leg-locally** on purpose: unfiltered, a
later leg's column reports every earlier leg's rows, so one leg's behaviour would be
charged to six columns and the matrix would say "many things disagree" about a single
cause. `Engine.listing(..., drop=)` removes the rows whose ids were already witnessed
before the leg began, and the untouched whole-store figures stay filed next to the
graded ones as `global_rows`/`global_items`, outside the matrix.

## What the matrix normalises, and what it lets disagree

`ListParticipants` rows embed what a fresh browser session invents, so the `tracks`
column is structurally normalised (`norm_participants`) before it is compared:

- `cid`/`sdp_cid` — the publisher's own msid, random per session → `"*"`, or `""`
  when the engine recorded none. Presence is the signal, the value is not.
- `ssrc`/`repair_ssrc` — **a zero stays a literal `0`**, a non-zero collapses to
  `"*"`. That is what keeps this round's claim gradeable: "Go binds no repair SSRC on
  the SDP path" (`mediatrack.go:565`) is exactly a zero, so an engine that invents one
  reads `0` vs `*` and shows up as a difference. A different non-zero value on each
  side is not a behavioural difference, so it does not read as one.
- `tracks` — sorted by normalised content, because pinned Go dispatches each track in
  its own goroutine (`peerconnection.go:1417`) and arrival order is not a figure.
- `muted` — `"*"` in the **post-session** read only. Both engines flip a publication's mute
  state when they next notice the media stopped, which the read taken after the browser
  closed races; the pinned oracle disagrees with itself run to run there (two consecutive
  launches of this harness filed Go as `true` then `false` for the same SDK legs, with Rust
  showing the opposite pair). The read taken while the publisher is still connected keeps
  the field whole, and that is the column which grades it: `live_mute_state_reads_as_diff`.
  That read is taken after a bounded `poll_until` on the same field, because a publication
  also enters the store *muted* and the server clears the flag when it first sees the media —
  a read fired the instant the track is listed dates a window, not a steady state, on either
  engine. Waiting is preferred to masking: an engine that never unmutes a flowing track still
  reads `muted: true` there, and the outcome of the wait is filed per session as
  `detail.live_settled`. Both waits read the room through the leg's own publisher identity in
  the ACTIVE state, so on a repeated-session leg the second read cannot be answered by the
  departing peer's rows or by a peer that joined before announcing anything — the shape C368-k
  saw when Go's second read held the old publication and Rust's held the new one. The wait
  between sessions is that same condition rather than a fixed sleep. `participants_read` is the
  single place either mask is chosen, and the fixture rows the guards mutate are built through
  the same constants, so widening one cannot be invisible.

What survives the normaliser is the figure the round is about. An audio publication's
identity is whatever `TrackInfo.mime_type` and its single codec entry say, and pinned Go
fills both from the publisher's **receiver**, never from the type of the packet that
arrived: `participant.go:2405-2415` reads `rtpReceiver.GetParameters().Codecs[0]` with
`fromSdp = true`, hands it to `sfu.NewTrackRemoteFromSdp` (`:2425`) whose `Codec()` returns
that codec (`pkg/sfu/track_remote.go:46`), and `:3525-3529` stamps it once. So a livekit-client
join reads `audio/red` — the receiver prefers the chain type because the publication was
announced before the offer was answered (`participant_sdp.go:239-252`, `:264-322`) — while a
WHIP session reads `audio/opus` on the same server: its request is synthesized from the offer
it is already answering (`participant.go:1059-1109`, reached from the one-shot branch at
`:1235`), so no TrackInfo exists while the preferences run. Two legs of this harness publish
exactly that pair, and both columns must agree on both engines: `neg`/`answer_order` for what
was negotiated, `tracks`/`tracks_live` for what the room then reports.

One column is declared non-comparable, in code, with its reason:
`("recorder-active-recording", "api")`. Those rows are `ListRooms`
samples taken on a wall-clock schedule, and Go refreshes the stored room doc every
5 s (`room.go`, `roomUpdateInterval`) where Rust writes the flag when the grant lands,
so the sample series differs in *timing*, not in outcome. Naming a pair is not a way to
look away: the run records it as `excluded` (never silently
`same`), files the columns graded in its place, and still
compares the derived figures: the whole `detail.recorder_series` timeline is filed for
each engine and `detail.recorder_converged` — the sample where both engines agree the
publisher count reached the stored doc — is a graded column of its own.

A real behavioural gap is a different kind of exception, so it is declared separately,
per engine and per leg, in `DIVERGENCE`. Nine guards hold that rule over a synthetic entry,
so it stays graded whatever the dict contains; the dict itself is **empty on the delivered
tree, and it has to stay that way**:

```python
DIVERGENCE = {}
```

The one shape this rule was written for — the same-identity SDK rejoin launching extra
participant/track pairs on Rust — was real. An earlier round declared it as a `+1` figure and
five consecutive paired runs filed it as `divergent` with the shape holding exactly: identical
row shapes and statuses, multiplicity higher on the named side, witness columns scaled by the
oracle's own per-launch cadence (two `CreateEgress`, one ACTIVE and one COMPLETE `UpdateEgress`,
one by-id read and one webhook series per launch). Then the declaration stopped being tenable,
and the reason was instructive. `sdk-rejoin-same-identity` had been reusing `sdk-token-config`'s
room and identity, so its first session could be declared published by the earlier session's peer
while that peer was still listed, and the second could join before the server had finished
removing the first — the `+1` was grading that artifact. Once the leg waited for no publisher of
the identity before *every* session, the artifact went and the count started moving instead: `+0`
on one graded run, `+2` on each of the three after it (two more runs were stopped mid-way when the
harness changed under them, so they filed no verdict), and the during-session live read was
unstable the same way. An exact declaration cannot carry a figure with no exact value — it reads
`DIFF` when the count grows and lands in `stale_divergences` when it shrinks, failing the run
either way — so that round named the leg's nine count/read columns in `NON_COMPARABLE`, bounded the
leg's own target at the `+2` the series reached, and wrote the deadline into the entry: delete
those nine columns **and the bound** in the round that fixes the re-publish, rather than re-filling
this dict.

C368-l did exactly that, and the re-publish was not in the recording chain at all. `detail.publish`
showed the publisher's own `localTrackPublished` handler firing two to four times per session
against Rust and exactly twice against the oracle, i.e. the SDK re-published its local tracks; the
extra launches were never duplicates of a live publication, because each of them named a participant
sid and track sids the server had not seen before. Instrumenting the browser session (patching
`window.WebSocket` and `window.RTCPeerConnection`, logging every SDK event with its sid) showed why,
and showed it needs no rejoin: one browser session, and one `QUALITY_WINDOW` after join the room
reports `connectionQuality: LOST` for the publisher, which is what the web client's
`lostQualityTimeout` watches for — ten seconds of LOST while publishing is a full reconnect
(`RR_PUBLISHER_FAILED`), so the signaling socket closes, the identity gets a fresh participant sid,
and `republishAllTracks` hands the room a new publication of every local track. Each of those
publications legitimately starts its own participant/track pair, so the count was never going to be
stable while the quality figure was wrong. `crates/rtc-core/src/auto_egress.rs` mirrors Go's two memos
faithfully (`hasPublished` and `launchedTrackEgresses`, both cleared by
`RemoveParticipant` at `room.go:1431`), so nothing here was explained by the lifecycle model.

The gap sat in `crates/rtc-media/src/quality.rs`. The SDK publisher negotiates a video up-track it
never sends bytes on (the browser's own `outbound-rtp` stats read `{"kind":"video","sent":false}` on
*both* engines), so str0m emits no `MediaIngressStats` for that stream at all — both
`StreamRxStats::fill` and `SendStreamStats::fill` return early on `bytes == 0`. `Scorer::update`
treated that empty window as a measurement of silence: `packets == 0` with no RTCP sighting, and
`Option::is_none_or(stale)` read the absence of a sighting as a stale one, giving `LOST_SCORE`. The
participant's quality is the min over its up- and down-tracks, so one silent up-track scored the
whole participant LOST. Go does neither thing: `ConnectionStats.updateScoreAt` returns the *current*
score untouched when `GetDeltaStats()` yields no streams (`connectionstats.go:290-294`), and
`qualityScorer.updateAtLocked` reaches LOST only for a report that actually went stale,
`!stat.lastRTCPAt.IsZero() && at.Sub(stat.lastRTCPAt) > stat.duration`, otherwise POOR
(`scorer.go:417-424`). The Rust scorer now carries a `sampled` flag that a stats event sets: an
unmeasured window leaves the score alone, a measured window with no packets is dry (POOR) unless
there is a real RTCP sighting that has aged past `QUALITY_WINDOW` (LOST). A stream that did start
measuring still decays, so a publisher that genuinely stops sending is still reported.

Post-fix, Rust matches the oracle on the session that produced the trace: `quality=excellent`, one
signaling socket, one participant sid per session, and the rejoin leg launching exactly two
participant and two track recordings. With that, the nine exemptions and the launch bound are gone —
`expectation_ok` is exact for every kind on every leg, `launch_excess` now files a miss rather than a
permitted distance, and `Engine.quiesce` runs before a leg is counted only for a leg with a declared
divergence, which is none of them.

What the rule still guarantees on every column that is graded: a column may read
`divergent` only for a declared leg and only in the columns the declaration names, `delta`
is a graded column so a launch count is visible rather than inferred, a leg that launches
more or different-shaped
rows reads `DIFF`, a difference on the *undeclared* side reads `DIFF`, and a declaration whose
leg ran and now agrees is `stale_divergences` — a failing run rather than a permanent
allowance, the same rule as an exemption whose leg did not run. A leg that carries a declared
divergence is also settled until no further `StartEgress` arrives (`Engine.quiesce`) rather than at
whatever count fell inside a fixed sleep, because that comparison reads whole row multisets; with no
declaration to grade, no leg is quiesced and every count is whatever the engine had launched at the
leg's own settle point.

Verdicts: `PASS` requires every column on both engine pairs to be `same` or `excluded`,
all vacuity gates filled, every leg's launch count met exactly, clean releases, and every filed
exemption and declaration still exercised. One or more `divergent` columns, or any
`DIFF`, gives `PASS_WITH_DIFF`; the script still exits non-zero while a `DIFF` remains,
so a filed divergence is the only disagreement a green exit may carry. `FAIL` covers a
missed expectation (an excess over the oracle figure or a shortfall below it), an unclean release, an unfilled vacuity gate, an unexercised
exemption, and a stale or wrong-shaped divergence declaration.

## Build recipes

Rebuild all three inputs from the pinned baselines, then check the digests:

```sh
# Go oracle — references/livekit-stable @ e5655ac20267fa5005dccaf3f0e3bfc3ea688c07 (v1.13.10)
cd references/livekit-stable
GOTOOLCHAIN=go1.26.3 GOWORK=off GOFLAGS=-mod=readonly \
GOCACHE=/tmp/auto-egress-chain/gocache /opt/homebrew/bin/go build -o /tmp/.../livekit-server ./cmd/server
# a88cd5bceb9a082b51d36ed4189c15a8489927f45f0b3b2724756aff7e3425c5

# PSRPC probe worker — same module, main.go replaced by worker.go from this directory
mkdir -p /tmp/wbuild/cmd/probe-egress-worker
cp references/livekit-stable/go.mod references/livekit-stable/go.sum /tmp/wbuild/
cp worker.go /tmp/wbuild/cmd/probe-egress-worker/main.go
cd /tmp/wbuild
GOTOOLCHAIN=go1.26.3 GOWORK=off GOPROXY=off GOFLAGS=-mod=readonly \
GOCACHE=/tmp/auto-egress-chain/gocache /opt/homebrew/bin/go build -o probe-egress-worker ./cmd/probe-egress-worker
# 5e52cced142203d2d1c2ed79fa14cd42523e03c7066badeaae21b0e7fc01073c — the binary the C368-l
# runs launched (`/private/tmp/c368l-bin/probe-egress-worker-r2`).
# This source reads WORKER_HOLD_FILE and blocks inside UpdateEgress while that marker
# file exists, which is what gives the `mid` (`active:true`) listings rows to find.
# A worker binary older than the hold support leaves `active_window_observed` false and
# the run cannot PASS, so rebuild after every change to worker.go.
#
# It also reads WORKER_REDIS_DB, the keyspace it subscribes on, and files the value in its
# own `ready` row as `redis_db`. `--redis-mode shared` sets it per leg; a worker built before
# that support listens on db 0 whatever its server was told, so a shared-mode leg would simply
# never see a `StartEgress`. The receipt reads the row back as `worker_reported_dbs` and grades
# it against the layout (see the Redis section).
#
# A worker digest identifies a source compiled in one named staging directory, not the source
# alone: Go embeds absolute paths in the binary. Measured against this round's tree: the
# delivered `worker.go` built in `/private/tmp/c368l-bin/wbuild` is 5e52cced…, and the
# pre-`WORKER_REDIS_DB` source built in that same directory today is 1c366afa…. Neither is
# `2d61491f…`, which is what `c368l-pair1` recorded — that binary carries no `redis_db` in its
# ready row either, so it is the previous source, built in a staging tree that has since been
# removed and is unreproducible from the recipe above. The same goes for the two values
# earlier rounds published (14efb29b…, then 7235edcf… for `/private/tmp/c368k-bin/wbuild`, and
# 87db665d… for `/tmp/wbuild`): each identifies a build, and the directory behind it is gone or
# was never the one a given run used. Compare `inputs.worker.sha256` in a receipt against the
# digest of the binary that run launched — the harness hashes it before the first leg starts,
# so the pairing is in the receipt and needs no number from here.

# Rust candidate — livekit-rs @ the delivered commit (debug profile is what the runs use:
# target/debug/livecloud)
PATH=/opt/homebrew/opt/rustup/bin:$PATH cargo build -p livecloud --bin livecloud
# No digest is claimed here: the candidate binary is recorded per run in the receipt's
# `inputs.rust.sha256`, and a debug rebuild after `cargo clean` is not byte-reproducible, so that
# value identifies a build, not a commit. The Go oracle and the probe worker above are.
```

`go.sum` must come from the pinned module: a hand-written `go.mod` fails to
resolve the OpenTelemetry transitive deps under `GOPROXY=off`, and
`GOSUMDB=off` makes the toolchain switch refuse to download itself.

## Environment

macOS or Linux; `/usr/bin/python3` (3.9+), `redis-server`, Node.js, and a
Playwright Chromium. The browser scripts resolve `livekit-client` and `playwright`
from `tests/interop/node_modules` (livekit-client 2.23.0, playwright 1.64.1); the
browser binary comes from the Playwright cache (`~/Library/Caches/ms-playwright`
on this host). Install with `npm ci` in `tests/interop` and
`npx playwright install chromium` if either is missing. Fake capture devices are
requested through Chromium flags, so no real camera or microphone is used.

## 覆盖与未覆盖

- **NOT_RUN — 真实录制 worker。** `tests/interop/automatic-egress` 的 F105
  验收（livekit-egress 编码音频/视频并把文件写进对象存储）不在本探针范围内，
  本机没有该 worker，也没有凭据。这里证明的是 launcher、IoInfo 存储迁移与
  webhook,不是产物内容。
- **NOT_RUN — 录制参与者进入房间。** `ListRooms.active_recording` 在这里由
  grant 触发（Go `room.go:485-490`），真实 recorder 会以 EGRESS kind 再加入一次。
- 跨节点、分片 Redis、`egress.io` 超时与并发限流未覆盖；单节点、单 worker。
- SDK 侧的 video 轨道在这台主机上从不产生 RTP（`stats` 与 `tracks` 两个 witness
  在原版与候选两侧都一样记录它没到），因此 SDK legs 只有一条 track 录制；
  两轨道路径由 WHIP legs 覆盖。
- **已修 — 发布身份的 codec 来源。** WHIP 的 `synthesizeAddTrackRequests` 合成的
  pending TrackInfo 不带 mime（Go `participant.go:3168-3177`），真实 mime 只来自
  收到的那条 track：`ti.MimeType = track.Codec().MimeType`，并且只在
  `len(ti.Codecs)==1 && ti.Codecs[0].MimeType==""` 时回填
  `Codecs[0]`（`participant.go:3525-3529`）。Rust 曾把服务端 answer 的 RED 偏好
  直接写成发布身份（`audio/red`），而 Go 里 RED 只影响接收端的 codec 配置
  `mediatrackreceiver.go:732-737` 配 `rtx.go:104-109`）。两条都由本轮修复。回归（按
  引入顺序）：`crates/rtc-media/src/regression.rs` 里既有的
  `publication_sdp_receiver_identity_is_available_before_rtp`（C63 引入，本轮按
  “SDP 只绑主 SSRC”改写）、本轮新增的
  `audio_publication_identity_is_the_negotiated_codec_not_the_red_answer_preference`
  与 `published_audio_identity_is_the_receivers_first_codec_not_the_arriving_payload_type`
  （后者替掉 `9cef1ac` 引入的
  `published_audio_identity_follows_the_wire_payload_type_including_the_red_chain_type`：
  Go 的音频身份只在注册时从接收端读一次,线上 PT 不参与改名,所以按 PT 断言的那条腿本身
  就是错期待）,
  加 `crates/rtc-core/src/room/tests/publication_visibility.rs` 新增的
  `wire_chain_type_stamps_the_audio_identity_and_later_frames_cannot_revert_it`。
- **已修 — 线上 PT 与协商 PT 不一致（RFC 2198 链型）。** Go 的 mime 是逐包可修正
  的：`checkAndUpdateTrack`（pion fork `track_remote.go:173-195`，由
  `peerconnection.go:1427` 在 `onTrack` 之前 peek 调用）发现 wire PT 变化就按该 PT
  重解 codec（`getRTPParametersByPayloadType(b[1]&0x7f)` → `t.codec =
  params.Codecs[0]`），而在 Go 的 media engine 里链型本身就是**一个独立 codec**
  （`RedCodecParameters`：`audio/red`、PT 63，protocol `codecs/codecs.go:38-46`，
  `mediaengine.go:42` 在启用 RED 时注册）。str0m 不注册 PT 63 的参数,而是把链型折叠
  到主 codec 的 payload params 上（`enable_opus(true,true)` → `set_red_pt` →
  `p.red = Some(63)`；远端 SDP 采纳见 `sdp/data.rs:413`,重映射见
  `format/payload_params.rs:846`），所以按 `pt()` 查表永远看不到它——livekit-client
  的音频发布首包就写在链型上。现在 `engine.rs` 的
  `observe_publication_rtp` 先查 `pt()`,再在音频 params 里查 `red()`,命中链型即报
  `audio/red`;`media_events.rs` 的 `PublicationRtpRegistered` 音频分支把该 mime 连同
  `Codecs[0]` 一起盖章（对齐 `participant.go:3525-3529`）,并且此后到达的帧不得再改名
  （`frame_may_not_rename`：str0m 会把链型解析回主 codec,而 Go 只盖章一次）。RED 在
  str0m 里从不折到视频（`sdp/data.rs:2584`），RTX/FEC 等非主 codec PT 也不会被当成身份,
  两侧都留在 `same` 列里。fork 源码在 Go module cache
  （`github.com/livekit/webrtc-pion/v4@v4.2.18-warp.6`，由
  `livekit-stable/go.mod:170` 的 `replace` 固定），不在 `references/` 里。
- **已修（C368-l）— 同身份重连多启动录制:根因是质量分,不是录制链。** 早前五轮成对运行里
  `sdk-rejoin-same-identity` 在候选侧多启动一到两对（离开时 `room.go:1431`
  清掉 `hasPublished`）,并按上面的 `DIVERGENCE` 规则申报为分歧。C368-k 把这条腿的读取
  范围收紧之后,那个申报不再成立,但原因不是“两侧对齐了”：这条腿复用 `sdk-token-config`
  的 room 与 identity,所以“第一条会话已发布”的判断可能被上一轮残留的 peer 满足,第二条
  会话也会在上一个 peer 还没被摘掉时就加进来。等每条会话开始前都先确认该 identity 不在房间
  里之后,启动数不再收敛而是来回变：一次 +0、随后三次各 +2（pair8、pair10、pair12；另有
  pair9、pair11 两次在运行中途因 harness 改动被终止,没有判定）,会话中的那次 live 读取也
  同样不稳。因此那一轮的 harness 把这条腿的九个计数/读取列写进 `NON_COMPARABLE`,并按
  `expect_self` 给启动目标加了一个 +2 上界,同时在条目里写明:修复重发布的那一轮必须把这九条
  例外**和那个上界**一起删掉,而不是往 `DIVERGENCE` 里填一个新数字。C368-l 照此执行,并按要求
  先判定“多出来的启动到底是重复还是新发布”:给浏览器会话注入探针（劫持
  `window.WebSocket`/`window.RTCPeerConnection`,记录每个 SDK 事件与 sid)后单会话即可复现,不需要
  重连—加入后正好一个 `QUALITY_WINDOW`,房间就把该 publisher 判成 `LOST`,livekit-client 的
  `lostQualityTimeout`（发布态连续 10 秒 LOST）随即触发**整会话重连**（`RR_PUBLISHER_FAILED`）：
  signaling WS 关闭、identity 拿到**新的 participant sid**、`republishAllTracks` 用**新的 track
  sid** 重新发布。所以 worker 侧多出的每个 `StartEgress` 都指向服务器此前从未见过的 sid——它们不是
  同一发布的重复,而是合法的新发布;也不是测试竞态:单会话、无重连、确定性发生。缺陷在
  `crates/rtc-media/src/quality.rs`:SDK 的 video 上行轨道从不发字节(两侧 `outbound-rtp` 都是
  `{"kind":"video","sent":false}`),str0m 对从未收到字节的流根本**不产 stats**
  （`StreamRxStats::fill`、`SendStreamStats::fill` 在 `bytes == 0` 时直接返回）,而旧实现把这种
  “窗口里没有样本”当成“测到了静默”:`packets == 0` 且 `last_rtcp_at` 为 `None` 时,
  `is_none_or(stale)` 把“从未见过 RTCP”读成“RTCP 已过期”,给出 `LOST_SCORE`,再按参与者取
  min 扩散到整条会话。Go 两处都不是:`updateScoreAt` 在 `GetDeltaStats()` 为空时**原样返回当前
  分**(`connectionstats.go:290-294`),`updateAtLocked` 只有在 `!stat.lastRTCPAt.IsZero()` 且过期
  时才 LOST,否则 POOR(`scorer.go:417-424`)。修复后 scorer 带 `sampled` 标记:没有样本的窗口不动
  分数;有样本但零包是 dry→POOR,只有真实 RTCP 记录老化超过 `QUALITY_WINDOW` 才 LOST;一旦某条流
  开始被测量,静默窗口照常衰减分数,真正停发的 publisher 仍会被报出来。回归在
  `crates/rtc-media/src/quality.rs`:`an_unmeasured_window_leaves_the_score_alone`（先红:修复前
  `left: 20.0 right: 100.0`）、`a_stream_that_started_measuring_still_decays`（另一半年仍然成立）,
  以及改写的 `floor_and_no_packets`。修完后同一 trace 与 oracle 一致:`quality=excellent`、
  一个 socket、每会话一个 sid,这条腿正好 2+2。

## Result

`livekit-docs/server/evidence/2026-12-10/spec0077-368l-unmeasured-quality-window-republish/logs/pair/`
holds two paired receipts for the delivered tree: `execution.json` is `c368l-pair3`, the default
`isolated` run, and `execution-shared.json` is `c368l-shared2`, the same execution with
`--redis-mode shared`. Both were launched against the bytes this directory carries — `run-owned.py`
sha256 `6eb64760535401ef4c8a56be7a89c6ec465f8f7107ecc65cc09f8ed583107cf0`, `worker.go` `1a9c4045…`,
`publisher.mjs` `bfbefeb9…`, `whip-publisher.mjs` `2522cbd9…`, this `README.md` `0b6b1bf5…`, each
recorded in the receipt's `inputs` before the first leg started — against the pinned oracle
`a88cd5bc…`, the hold-capable probe worker `5e52cced…`, `livecloud` `020e6d6d…` and
`redis-server` `fe3cc74f…`.

Both report `PASS` on `12` legs per engine: `239` parity pairs, `238` reading `same`, the one
excluded pair being `recorder-active-recording/api` (the filed `non_comparable` reason is Go's 5 s
room-store refresh, which Rust has no counterpart for), and `diffs`, `stale_divergences`,
`divergence_shape_mismatch`, `uncompared_exemptions`, `declared_divergences` and `divergent_columns`
all empty. All eight vacuity gates are true, `release_clean` is true, and each engine exits `0` for
`main`, `worker` and `redis`. **`launch_excess` is empty in both**, which is what removing the nine
rejoin exemptions was meant to make observable rather than permitted: the
`sdk-rejoin-same-identity` leg files the same exact target on both engines —
`expect: {room_composite: 0, participant: 2, track: 2}` — so Rust launches what the oracle launches
and the run grades the equality instead of a distance.

The Redis audit differs exactly as the flag says, and each figure is read off the broker rather than
from the request. `isolated`: four brokers on four reserved ports (`59218`, `60689`, `62139`,
`62178`), every leg on db 0, `owned: true`, `connections_opened` 5/9/5/6 per leg, `mode_held` true.
`shared`: one broker on port `62238` started by the harness with `--databases 16` (the receipt
re-reads `CONFIG GET databases`), four legs handed dbs 0..3 with `SELECT` + `FLUSHDB ASYNC` at each
hand-out, `owned: false` and `still_up_after_stop: true` for all four, `distinct_keyspaces: 4`,
`connections_opened` 5/9/5/6, `connected_clients_peak` 7/11/7/8 over 857/863/67/67 samples, and the
final census `db_sizes: [13, 13, 4, 10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]` against
`dbs_handed_out: [0, 1, 2, 3]` — keys only where a leg was given a keyspace, so
`keyspaces_match_layout` is true. Each leg's worker `ready` row also names the db it subscribed on,
and the audit refuses a claim the config contradicts.

Two asymmetries are disclosed rather than smoothed over. The sampler only runs against the shared
broker, so an `isolated` leg files `port`, `db`, `connections_opened` and the start/end client counts
but no `connected_clients_peak`/`samples`, and `keyspaces_match_layout` is only a shared-run figure
(`redis_verdict` treats a missing one as not-false, not as a pass). And this section, plus two
corrected Go line references in the gap prose above, were written *after* the runs they describe: the
README the receipts hashed is `0b6b1bf5…`, and the only difference in the file now on disk is prose.

Six earlier receipts sit beside the verdict because they are the evidence for those choices, not
duplicates of it: `execution-overlap.json` (`pair6`) and `execution-variance.json` (`pair7`) for the
measurement artifact the per-leg wait removed and the counts that moved when it did,
`execution-republish.json` (`pair8`) for the publisher's own re-publish, `execution-declared.json`
(`pair10`) for the exact `+2` declaration that a varying count cannot carry, `execution-target-fail.json`
(`pair12`) for the run that was green on every column and still exited `FAIL` on its exact target, and
`execution-portrace.json` (`pair13`) for the oracle that lost its port to another process
between allocation and bind — the failure `reserve_ports` exists to close, with its
transcript in `logs/pair/oracle-bind-collision.txt`. `logs/pair/divergence-history.json` projects the
same leg across the ten runs that sighted it — five at `+1`, one at `+0`, four at `+2` — and names the
two runs it skipped. Those are C368-k's; C368-l's `c368l-pair1` (runner `1fa90a54…`, worker
`2d61491f…`) is the last run that graded the exemptions this round deleted.

Against these bytes `--selftest-parity` reports `65` guards, none false, and
`derive/plant_grader.py` writes `29` mutations of the harness, all rejected, each naming the guard that
caught it — six of them grade the Redis modes, one per judgement the audit carries.
