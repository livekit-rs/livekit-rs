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

That worker is the only recorder in these runs, and it opens **no connection to any storage
service**. Fourteen of the fifteen legs report a file name it invented, because what those legs
grade is the server's request/store/webhook behaviour, not media. The one that does not
(`record-actual-egress`) is different: there the worker joins the room as an EGRESS-kind
participant, reads the Opus the server forwards, and writes a real Ogg file whose name, size and
duration it then reports. A PASS on the other legs is still not evidence that anything was encoded
or uploaded; a PASS on that one is evidence that a subscribe session carried media that landed on
disk and survived every public read path — see the next section for what those words do and do not
cover.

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

One hundred and nine guards must print `"status": "PASS"`. They prove the parity matrix rejects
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

Twenty-eight guards joined the sixty-five the C368-l harness delivered: twenty-one belong to the
recording leg this round adds, four to the clock and forwarding figures that leg grades, and three to
the Redis mode verdict being filed rather than implied. Eight grade the container validator against files this harness
writes itself — a good stream, a page whose bytes no longer match its checksum, a stream cut
mid-page, a second logical bitstream, a head packet that is not first, a file the writer never
closed, an empty file, and the granule rule that ties the last page to the sample total plus the
pre-skip. Thirteen grade what the leg's column and its gate have to refuse: an artifact missing from
the store read, one missing from the terminal webhook, a corrupt container, a recording too short to
be media, a sample total that outruns the clock its own packets arrived across, a mono header over
stereo frames, a named recording failure, an empty recording window, a leg that wrote no file at all
while staying healthy on every other term, a column builder that drops either read-back path, the
store shape that must bind names without binding values, the byte-total mask, and the two witness
tables that decide which phases count as failures. Four more came from the first graded pair, which
refused both engines for a property of the browser publisher rather than of either server (the next
section is that story): the forwarding floor rejecting a recording that carries a fraction of what its
own session published while staying a perfectly formed file; the denominator being the largest
single-session total rather than a sum over polls, since each `getStats` row is a snapshot of a
cumulative counter and adding them credits one packet once per poll; a leg whose publisher filed no
total being refused instead of exempted; and the two clock terms replayed through the figures a real
recording filed — 485 packets, 465,600 samples across a 21.7 s window — so a term quietly rewritten to
stop looking at them fails a guard on the spot. Three grade the mode verdict itself: filed beside a
clean audit, filed together with the claim that broke for a mutated one, and absent rather than
invented for a run that never audited a broker. So the tree that round delivered carries ninety-three.
Ten guards joined them this round and none left, and that is the check worth naming: the two trees'
guard-name sets differ by exactly the ten additions, so no existing assertion was relaxed to make the
suite green. Three of the ten are for the masks below (this run's ports, the `EV_` id family, HTTP
field-name case), five for the `store_order` column (a vanished room, a moved sid, a changed encoding, a
column no leg filled, and the reorder that must *not* read as a difference), and two for what a webhook
receiver decides for itself (a token signed the protocol's way verifying through the graded column, and a
delivery whose body is not what its headers announce being a different figure).
Six guards joined them this round and none left, and the set difference is again the check that no
existing assertion was relaxed: five of the six belong to the `stalled-sink-webhook` leg below (a stall
that never held anything, a held request that was never counted, a hold shorter than what the sink was
armed with, a delivery named out of either body shape, a battery that lost the leg outright) and the
sixth grades the figure the leg was written to find — one event arriving twice reads `DIFF` on the cell
named for it. The eleventh vacuity gate, `stall_witnessed`, is filled from the sink's own wall time and
its own arrival count, so a leg that armed a stall and never saw one cannot read green.
Three guards and one gate joined them the following round, and the set difference against the tree that
round delivered — 109 to 112, none removed — is again the check that no existing assertion was relaxed.
`tail_never_landed_is_not_pass` is the one the matrix cannot supply: it mutates a held leg until its
terminal webhook was never seen at all, and asserts that the leg still reads `parity["held/mid"] == "same"`
while the run is refused, because two equal truncations agreeing is exactly what a green battery used to be
able to mean. `boundary_ahead_of_arrival_is_not_pass` leaves the leg's claim of convergence intact and moves
only the witness's own arithmetic, so a driver that put the wait back in front of the poll is caught by the
figure it filed rather than by the figure it asserted. `one_refusal_leg_per_worker` grades the predicate
that decides which of the two refusal legs a worker's advertisement entitles the run to, over all six
shapes. And the twelfth gate, `tail_converged`, is what the `wait_tail` above exists for.
The thirteen before them belong to the published-identity figure rather than to the launch
counts, because that figure is what the round's Rust fix moves: the wire codec list the
browser's own `outbound-rtp` stats name, the payload order of the publisher's `m=audio`
line, the order the server answered with, the participant row read while the publisher was
still connected, and the mute transition that only that read can date. Each is a column of
its own, and each has a mutated twin that must make it `DIFF` on its own leg while the
untouched legs stay `same` — the answer-order guard additionally requires that its twin
differs on **no other** column, which is what separates "the server promoted its own codec
in the answer text" from "the receiver prefers it".

`livekit-docs/server/evidence/<date>/<slot>/derive/plant_grader.py` then breaks the
harness on purpose (forty-seven plants: the twenty-nine C368-l delivered — a blanket exemption, a
normaliser that swallows every
identity figure, a leg-wide exemption, an ignored unexercised exemption, a dropped
row count, a flattened repair SSRC, an unchecked extra-launch shape, an unexplained
difference inside a declared leg, a stale declaration kept, an intersection that hides the
undeclared side's delta keys, an empty read credited with rows, an ungraded offer order, an
ungraded answer order, a run that files no SDP at all, the three ways the participant
mask can be widened — applied to every read, extended onto the published codec, or inherited
by the during-session read — the three ways the rejoin leg's exact launch target can be wrong
(turned into a floor, which was C368-l's defect: a re-publish that starts a second pair;
turned into a ceiling, which is the direction a server that never fires `hasPublished` fails
in and the reason the old bound kept the oracle figure as a floor; or allowed to skip a kind),
a run whose expectation gate stops reading the legs at all, the two ways a port reservation can
be wrong (handed back the moment it is read, which is the race that cost `c368k-pair13` its
oracle, and never handed back at all), and the six ways the Redis modes can be wrong: a shared
layout that hands every leg the same keyspace, a topology claim that stops being compared to the
promise, a broker a leg was allowed to stop, a keyspace census that always agrees, a worker whose
reported keyspace is no longer read against the layout, and a leg whose audit filed no connection
figure at all — kept verbatim because every rule they grade is still in the harness) plus eighteen
over this round's recording leg: a byte-total mask widened to the artifact's name, the failure list
the gate reads, each container term the artifact window requires (completeness and checksums, the
two-second floor, the clock ceiling, the forwarding floor, the channel floor, and the presence of an
artifact at all), the publisher total being summed across polls instead of maxed, the column builder discarding the store read or the webhook, a healthy `record_stopped` moved into
the failure table, the four ways the container validator can be made to lie (skip the checksum,
accept a cut page, accept a second bitstream, accept a stream whose first packet is not `OpusHead`),
and a store read that stops binding the recorder's own filename) and shows
`selftest()` rejects each one by the guard whose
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
run-level `FAIL`, and files the answer beside the audit as `redis.mode_verdict` with the named claims in
`redis.mode_verdict_failures` — filed on a run that failed for some other reason too, so a reader can
tell "the topology held and a leg timed out" from "the topology never held". A run that audited no
broker files neither key rather than a pass. Eighteen guards hold that rule over synthetic twins, and six plants of the harness — collapsing the shared layout onto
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
| `record-actual-egress` | SDK publication; the worker joins the same room as an EGRESS participant and records | participant 1, track 1, plus a real Ogg artifact on disk that reaches the store and the webhook (see the recording leg) |
| `api-extra-webhooks` | public `StartRoomCompositeEgress` carrying a per-request `webhooks` URL | the body of every public egress call the battery never made — `Start`, the terminal `List`, `Stop`/`UpdateLayout` on a record that already ended, `Stop` on a record that never existed, `ListRooms` once the record is done — each delivery the extra URL received graded as a receiver reads it, and the store figures `store_figures` reads off the broker |
| `stalled-sink-webhook` | `CreateRoom` for a dedicated room, then public `StartRoomCompositeEgress` into it, with the sink holding that room's terminal `egress_ended` for 45 s before answering 200 | how many POSTs one event took to deliver, counted where the delivery lands: the oracle waits a patient endpoint out and sends once, an engine that bounds the attempt cuts it, retries, and delivers the same event twice |
| `auto-egress-launch-failure` | SDK publish into a room holding participant+track policies, worker started with `WORKER_FAIL=participant,track` | Go's synthesized `EGRESS_FAILED` `egress_ended`: the same two events, the same `error` strings, no `egressId`, nothing stored, no `egress_started` — plus the answer a refused automatic composite `CreateRoom` gives |
| `auto-egress-worker-exhausted` | WHIP publish into the same two policies, worker started with `WORKER_FAIL=participant,track WORKER_FAIL_CODE=resource_exhausted` | the ladder a refused launch enters instead of being abandoned: attempts witnessed per launch, the request budget each attempt carries, the waits between them, and the terminal `EGRESS_FAILED` count per launch rather than per attempt |
| `create-without-worker` | `CreateRoom` with no worker on the bus | no launch, no hang |
| `reattach-worker` | worker joins after the create | retained generation does not relaunch |

The two refusal legs register against what the worker process itself advertised in its `ready` row
(`Engine.refusals`, `Engine.refusal_codes`), not against the parent's environment: with the knob unset both
engines answer two ordinary successes, a refusal leg reads `same` about nothing, and the receipt would
claim coverage it never produced. A battery run that starts a worker which refuses nothing therefore files
each leg under `legs_not_run`, with the refuse set and the status the worker reported plus the command that
would exercise it. Which of the two runs is decided by `refusal_leg_modes`, and only one of them can: a
plain error is not on the oracle's recoverable list, so the server gives up after a single attempt, while
`resource_exhausted` is (`protocol-stable/rpc/egress_client.go:44-52`), so the same launch is witnessed
once per rung. Registering both against one worker would grade the one-attempt leg against a count the
ladder inflates; a worker advertising any other status, or two different ones, earns neither. The guard
`one_refusal_leg_per_worker` grades that predicate over all six shapes. The knob is run-wide, so a run that
sets it grades its refusal leg and no other:
`--legs auto-egress-launch-failure,create-body-composite,api-extra-webhooks` for the plain error,
`--legs auto-egress-worker-exhausted,api-extra-webhooks` for the retryable one.

Every leg carries the same witness bundle: `entered` (worker `StartEgress`
payloads), `io_create`/`io_update` (the replayed `IOInfo` calls),
`webhook_per_egress`/`webhook_counts` (what the sink received),
`api` (the public call that made it happen), `listings`/`list_by_id`
(`Egress.ListEgress` by room, active-only and by id, plus the global read with the
rows that were already in the store when the leg started removed), `tracks`
(`RoomService.ListParticipants` — what the server really holds), `mid`
(`active:true` listings taken while the worker holds the recording ACTIVE), `stats` (the browser's
own `outbound-rtp` counters, and on the two legs below what the webhook sink actually received —
path, event, the sink's answer, `Content-Type`, `User-Agent`, the field names it carried, the
receiver's verdict on the token, the delivery's event-id shape, and the normalised body), `retain`
(for each id this leg launched: the key set and value classes the store held mid-flight and at the
end, which fields the record gained or lost across the worker's terminal replace, and the same
figures for every event that carried it) and — on the recording leg only — `record`, the artifact witnesses
described above. Every other leg files `record: null`, which is also what makes an accidental
second recording leg visible. Row collections are
compared as sorted multisets with the count kept beside them, so ordering noise
cannot fake a difference and a dropped or duplicated row cannot hide one.

The stalled-sink leg files two figures of its own beside that bundle. `detail.stall` is the sink's own
witness: the rows it held (`[room, event, owed, slept]`), the subset of those that cleared `was_held`,
and the per-event arrival counts for the leg's room. `detail.stall_attempts` lifts the arrival count out
of it and grades it as a named column, the way the recorder leg's `recorder_converged` is graded, so a
duplicate does not have to depend on some other column happening to notice. Nothing is injected:
`CreateRoom`, `StartRoomCompositeEgress` and the sink are the same public path and the same listener every
other leg uses, and the only unusual thing about the leg is that the handler sleeps.

A leg that holds (`hold=True`) settles its own tail before it snapshots the sink. `wait_updates` polls the
*worker's* jsonl, and each engine posts `egress_ended` only after it has processed the update that poll
read, so the two land within one 0.25 s tick of each other and a boundary taken on that tick can fall
either side of the delivery. `Engine.wait_tail` waits the owed terminal webhooks out instead —
`TAIL_WAIT_SECONDS`, 20 s, which is what `wait_updates` already grants the same event — and files where the
boundary fell: `detail.tail` carries each launch's visibility offset and the snapshot instant, while the
two scalars `tail_converged` and `tail_missing` go inside the compared `mid`. A terminal webhook that
genuinely never arrives now fails the run on `vacuity.tail_converged` rather than surfacing as one engine's
column disagreeing with the other's, and the plants `tail_never_landed_is_not_pass` and
`boundary_ahead_of_arrival_is_not_pass` grade both halves of that rule. The wait is not a waiver: a leg
whose launch never reaches the store owes nothing and waits for nothing.

The ordering that makes the boundary one engine's reading rather than two engines' behaviour is on both
sides of the trace: each commits the terminal row and only then queues the delivery (Go
`pkg/service/ioservice.go:117-128` ahead of `pkg/telemetry/events.go:500-506`, which wraps the notification
in `enqueue`; Rust `crates/lk-compat/src/workers/io_service.rs:95-101` ahead of
`crates/lk-compat/src/worker_notifications.rs:34-43`). So a `ListEgress` that answers `EGRESS_COMPLETE` can
precede the webhook, and never the reverse — which is why a leg's `store_terminal` and its arrival instants
are filed as separate figures rather than collapsed into a lag.

The global `ListEgress` read is graded **leg-locally** on purpose: unfiltered, a
later leg's column reports every earlier leg's rows, so one leg's behaviour would be
charged to six columns and the matrix would say "many things disagree" about a single
cause. `Engine.listing(..., drop=)` removes the rows whose ids were already witnessed
before the leg began, and the untouched whole-store figures stay filed next to the
graded ones as `global_rows`/`global_items`, outside the matrix.

## The recording leg

`record-actual-egress` is the leg where something is actually recorded. `record.go` is compiled
into the same worker binary and switches on inside the worker process; it is gated to one room
prefix (`WORKER_RECORD_ROOM=ae-record`) and one egress kind (`WORKER_RECORD_KIND=participant`), so
the other twelve legs keep reporting the invented file name they were graded with before this
mode existed.

The media path is a normal subscriber session: `sdk.ConnectToRoom` with
`ParticipantKind: sdk.ParticipantEgress` over the same `/rtc` signaling the browser uses, one peer
connection, identity `EA_<egress_id>`. For each track the server forwards, `consume` reads
`ReadRTP()`, parses the Opus TOC and muxes the payload into one logical Ogg stream whose serial
number is the track's SSRC: `OpusHead` (version 1, the channel count the subscription's codec
reported, pre-skip 312, 48 kHz, gain 0, mapping family 0), `OpusTags`, then one page per 200
packets plus a final EOS page, CRC-32 over the Ogg polynomial `0x04c11db7` with zero init and no
reflection. Granulepos counts decoded samples plus the pre-skip, so the last page's granulepos
minus 312 is the sample total, and that is the figure the leg's `Duration` in `file_results`
derives from. The join happens right after the `UpdateEgress(EGRESS_ACTIVE)` call lands and the
file is closed before the `EGRESS_COMPLETE` one, which is what ties the recording window to the
same ACTIVE hold the `mid` listings read during.

Two things about the framing are worth stating because both were gotchas in this round's first
smoke runs:

- All **32** TOC config values are named by RFC 6716 §3.1's Table 2, but the three families do not share
  one frame-size ladder: 0-11 are SILK-only at narrow, medium and wide bandwidth in 10/20/40/60 ms each,
  12-15 the two hybrid modes (super-wide, then full) in 10 and 20 ms, and 16-31 CELT-only at narrow,
  wide, super-wide and full bandwidth — there is no CELT-only medium-band row — in 2.5/5/10/20 ms. So a
  CELT-only frame names 120/240/480/960 samples at 48 kHz while a SILK-only one names
  480/960/1920/2880. Two mistakes against that table have been made in this recorder, and
  `record_test.go` now grades both. The first recording builds (`17d6d89e…`, `25822d22…`) refused config
  31 outright as "reserved opus config 31", so they dropped legitimate CELT-only fullband frames; every
  build from `770c338c…` on accepts the frame. The build the superseded paired run launched
  (`bb0c195a…`, from `record.go` `4cf5889f…`) is the one that timed the twelve SILK-only configs with the
  CELT ladder, which understates a SILK frame by four to six times. The first mistake is visible in the
  witness: `bad_toc` 401 on `c368m-smoke2`'s oracle leg alone, and on `c368m-smoke3` `bad_reasons`
  `{"reserved opus config 31": 241}` go / `109` rust, first bytes `f8…` — config 31 / 20 ms. Both runs'
  receipts and `worker.jsonl` are filed under `logs/smoke/` and the counts are projected into
  `logs/regression/smoke-inputs.txt`. The second mistake never was, because nothing here forwarded a SILK
  frame: across the four graded files and the six smoke files with a histogram, every `framing` value is a
  mix of `78` (config 15) and `f8` (config 31) alone — both 20 ms, both 960 samples — so no delivered
  sample total moves with the correction.
  That asymmetry is the point of the test — a table can be wrong for twenty of its thirty-two rows and
  still read green against whatever this host happened to encode. The run before `smoke3` is where the
  asymmetry reached the graded
  matrix at all: `c368m-smoke2` filed `record-actual-egress/record = DIFF` with the other seventeen
  columns reading `same`, over two legs whose container terms were otherwise alike. A band the width of
  the encoder's choice would have looked like a media-path divergence between the servers.
  The header's channel count comes from the subscription's codec rather than a constant:
  this host's forwards read `stereo_packets: 0` with `channels: 2` in all four graded files, which is
  legal (RFC 7845 §5.1.1 initializes the family-0 stream as stereo whenever `C == 2`, and RFC 6716
  §2.1.2 states that "when decoding a mono frame in a stereo decoder, the left and right channels are
  identical"), so the gate forbids only the reverse error.
- Code 2 (the constant-bitrate framing) states its frame lengths as octets, not durations, and this
  recorder does not decode them: it times such a packet from the RTP timestamp advance instead and
  files the count as `code2_packets`. The graded column `timed_by_toc` requires that count to be
  zero, so a stream that had to lean on the clock instead of the TOC is visible rather than
  silently accepted. The histogram the worker files as `framing` names every TOC byte it saw. Across the
  four graded files it reads `{78: 77, f8: 716}` and `{78: 926}` on the isolated pair,
  `{78: 434, f8: 643}` and `{78: 609, f8: 401}` on the shared one — all 20 ms frames, config 15 (hybrid,
  fullband) or config 31 (CELT-only, fullband). The config-15 share of each file is 9.7 % / 100 % isolated
  and 40.3 % / 60.3 % shared: the two engines of one topology disagree by 90 points there and by 20 here,
  while the same engine moves 31 and 40 points between its two runs. Nothing about that mix is a property
  of either server — it is what the browser encoder chose to emit in that window — which is why the
  histogram is filed rather than gated. `c368m-smoke6`, kept in
  `logs/regression/ogg-container-facts-smoke.txt`, shows the same shape at a different ratio
  (`{78: 946}` oracle, `{78: 687, f8: 36}` candidate).

What the harness files is deliberately split in two. The **vacuity gate** (`artifact_window_observed`)
requires, on both engines, that a subscribe session really joined, that at least one artifact
exists, that no named recording failure fired, and that the file on disk — re-parsed by
`ogg_container` rather than taken on the worker's word — is a complete stream: capture pattern,
version 0 headers, BOS and EOS, contiguous page sequence, matching CRC on every page, monotonic
granules, the head packet first, `granule_last == opus_samples + pre_skip`, serial equal to the
SSRC the subscribe witness named, size equal to the file the harness read, at least two seconds of
samples, a declared duration that cannot outrun the wall clock those packets arrived across
(`media_within_clock`), and a packet count that accounts for what the leg's own publisher sent
(`forwarded_matches_published`) — and a header that is valid (1 or 2 channels, 48 kHz, family 0,
version 1) that does not under-declare the frames it carries. `media_within_clock` is the figure that
sees a duration table counting one frame twice: the page arithmetic and the packet count both stay
self-consistent when a code-2 octet length is mistaken for samples, so only the comparison against
elapsed time catches it. `forwarded_matches_published` is the figure that sees a recording of the
wrong media: the denominator is the leg's own `detail.publish` rows, taken as the largest
single-session audio `packetsSent` (a max rather than a sum, because each row is a snapshot of a
cumulative counter and summing them counts one packet once per poll), and a leg whose publisher
filed no total is refused by the `record_published_total_unavailable` failure instead of passing for
want of a denominator. The **parity columns** are the quality figures that the
oracle's own stream decides — `no_bad_toc`, `no_seq_gaps`, `timed_by_toc` — plus the shapes of the
`file_results` as they come back from the store read and the terminal webhook. A gate that demanded
zero dropped packets could refuse a run in which both servers behaved identically, so those are
graded, not gated.

Those two clock figures replaced one term, and the reason is a measurement worth keeping. The first
graded pair of runs gated `media_matches_clock`, the two-sided band
`abs(reported / 48000 - window) <= 2.0`. It refused both engines: the oracle recorded 485 packets
across a 21.72 s window carrying 465,600 samples (9.7 s of media, 12.02 s short of its own clock), the
candidate 970 across 22.72 s carrying 931,200 (19.4 s, 3.32 s short). Nothing about either server
produced the
shortfall — both legs drive the same pinned `livekit-client` (2.23.0, `tests/interop/package.json:13`)
through the one hashed `publisher.mjs`, and its own stats say it *sent* 498 audio packets on the oracle
leg while the recorder wrote 485 of them, so the deficit is encoder pacing on a host running several
rounds, not
forwarding. The band's worse effect is visible in the second of those runs: there the oracle leg landed
inside it (`20.02 s` of media over a `21.70 s` window, 1.68 s) while the candidate leg missed it by
0.22 s (`19.34 s` over `21.56 s`), and the leg was filed as `record-actual-egress/record = DIFF` with
**every container term true on both sides** — a parity difference manufactured by a rounding of the host's
encoder, which is exactly the failure mode a gate must not have. A band that fails the reference
implementation for host reasons grades nothing, so the
term was split: the clock comparison stayed as a one-sided ceiling (media cannot be longer than the
time its packets took to arrive, plus the 2 s a late last page needs to be sighted), and the
"did the session's audio reach the file" question moved onto the publisher's own count, where a
recording thin because the publisher paced it that way still passes and one thin because the server
stopped forwarding does not. Both halves are guarded in both directions, and
`clock_terms_grade_measured_numbers` replays the figures above through `record_shape` so a future
relaxation has to fail that guard rather than only a run.

The artifact is then followed out of the process along three paths, and all three are in the
compared column: the bytes on disk, the public read, the webhook. For the read, note two API shapes
this round established. Both engines' Twirp JSON **wants camelCase in the request and answers in
snake_case**; a body spelled the proto way (`egress_id`) unmarshals to an empty request and answers
404 rather than "no rows", which is easy to misread as a store that lost the record. And the
single-egress read is `ListEgress{"egressId": …}`, not `GetEgress`: the pinned Go server defines no
`GetEgress` method on its Egress service at all, so that route 404s before reaching any store
(`pkg/service/egress.go:361-369` shows the listing handler; `pkg/service/ioservice.go:139-152` and
`pkg/service/ioservice.go:153-168` show both internal paths landing on the same `LoadEgress`). Rust has
the same shape for the same reason — the Egress method table has a `ListEgress` arm and no `GetEgress`
arm (`crates/lk-compat/src/twirp/other_services/egress.rs:46-100`), and `ListEgress` reaches the store
through `workers/egress.rs:217` → `workers/io_service.rs:131-140`, which filters `egress_id` onto
`load_egress_wire` exactly as Go filters it onto `LoadEgress`. Both engines therefore answer the
nonexistent route the same way, and the run files that agreement rather than working around it.

What this leg does **not** claim: the host has no Opus decoder, so no decoded-sample, RMS or
tone assertion is made and nothing here says a media player accepts the file — the checks are
container-level. The official recorder (`livekit/egress` with GStreamer, Chrome for layouts, and
this repo's own `tests/interop/egress-linux` VM runner) is not part of any run on this machine
because QEMU is not installed, so upstream's encoding, layout and upload behaviour remains
unverified here.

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

Three run-scoped figures are masked by *shape* rather than by key name, and each carries the guard
that proves the mask stayed narrow — a widening that only ever makes cells agree is how a parity
matrix turns into a PASS machine:

- **Ports this run allocated.** `reserve_ports` records every number it hands out, and `norm`
  replaces `:<port>` for exactly that set, so a `webhooks[].url` carrying the sink's ephemeral port
  compares equal while a port the server invented, or the same number on another host, does not.
  Before the mask, `api-extra-webhooks` moved three columns — `api`, `listings`, `list_by_id` — on
  one cause, which was this run's port embedded in a URL neither engine chose.
  `per_run_port_mask_is_narrow` asserts both directions: two allocated ports agree, a port that was
  not allocated does not, and `127.0.0.1:61234` is not `10.0.0.9:61234`.
- **Ids the run generated.** The `(EG_|RM_|TR_|PA_|EV_)[A-Za-z0-9]+` mask covers the egress, room,
  track and participant families it always did, and `EV_` joined this round. A webhook body's `id`
  is stamped fresh per delivery by each engine's own generator — the server at
  `pkg/telemetry/events.go:38` (`guid.New("EV_")`), this engine at
  `crates/lk-compat/src/webhook/mod.rs:613` (`new_sid("EV_")`) — so the value is nobody's contract.
  It is still not simply dropped: the prefix survives the mask, and `event_id_shape` files the
  prefix and the length of every delivery as its own graded figure.
  `an_event_id_folds_by_prefix_and_is_graded_by_shape` refuses a mask that would also fold a string
  outside every family.
- **HTTP field-name case.** `header_names` files the fields a delivery carried, sorted and
  case-folded. Go's `net/http` canonicalises what it writes (`Authorization`), the `http` crate
  stores what the sender handed it (lowercase), and RFC 9110 §8.3.1 makes field-name comparison
  case-insensitive, so the casing is not a behavioural difference; the *set* is, and it is identical
  on both engines (`accept-encoding, authorization, content-length, content-type, host,
  user-agent` — measured on the wire, `spec0077-368hh-*/logs`, run `diag14`).
  `folding_header_case_keeps_the_set_it_grades` fails if the fold ever swallows a missing field.

Two response arrays a client has no way to order enter the `api` column as multisets: `ListRooms`'s
`rooms` and `ListEgress`'s `items` are sorted by their normalised content, because the same three
room names came back in two different sequences from the **pinned oracle** across runs of one leg —
`diag9`/`diag10` read `ae-body` first, `diag12` read it last, with `OBJECT ENCODING rooms` reporting
`hashtable` in both. Declaring that a Rust-side divergence would be a claim the evidence contradicts,
and grading it positionally would make the battery red on a figure the baseline itself refuses to
repeat. A room that is missing, extra or altered still reads `DIFF`; a reshuffle does not read at all.

What the store's layout *is* good for is filed beside it, in the graded `store_order` column, which
`store_figures` builds for two legs — `api-extra-webhooks` after its terminal egress reads, and
`auto-egress-launch-failure` after the refusals: the `HKEYS rooms` set, the key's encoding, and
`sid-churn` — the rooms whose sid is no longer the one this run's own `CreateRoom` returned. That last
figure is the one that separates an incidental rewrite from a room record that changed identity, because a
Redis hash moves a field only by deleting and re-adding it.

Five guards hold the column honest, four of them in the direction that *refuses* agreement: a room that
vanished from the store, a sid that moved, and an encoding that changed each read `DIFF` while the payload
columns beside them stay `same`; `an_empty_store_column_is_not_pass` refuses a run where no leg filled the
column at all, which is the shape the first unfiltered battery came back with — fourteen `store_order:
same` cells per side, all of them an empty list matching an empty list, because only the refusal leg read
the broker. That is why the read moved into the leg every engine runs and why the tenth vacuity gate,
`store_figures_observed`, is graded from the recorded rows. Only the fifth guard permits a reorder.

One column is declared non-comparable, in code, with its reason:
`("recorder-active-recording", "api")`. Those rows are `ListRooms`
samples taken on a wall-clock schedule, and both engines let the publisher count reach the stored
room doc at the same nominal instant -- the first room-construction-anchored 5 s boundary at least a
window after the recorder's flip, `CreateRoom+10000 ms` in the filed `detail.recorder_timeline`, and
the only `creation+5k` instant either engine's 0-to-1 interval can be attributed to once the hop from
that boundary to the durable write is allowed for -- while the samples are offset from the *first
observed publication*, so the nearest sample lands a few milliseconds on either side of it. Two runs
of one engine image disagree in that single cell and agree with nothing else. The rounds before this
one described that column as carrying Go's 5 s refresh against a Rust side that writes the count as it
derives it; the slot
`server/evidence/2026-12-13/spec0077-368ca-stored-room-published-snapshot` measured the difference
out of the Rust read and the ticker's phase and put the sampling figure in the string instead.
Naming a pair is not a way to
look away: equality is tried first, so a declared column whose rows agree reads `same` and only falls
to `excluded` when they differ (never a silent pass), the run files the columns graded in its place, and
still compares the derived figures: the whole `detail.recorder_series` timeline is filed for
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

# PSRPC probe worker — this directory is its own module (`module probe-egress-worker`), pinned to
# the same protocol/psrpc/server-sdk revisions the oracle builds against, with the same pion
# replaces. Two files build it: `worker.go` (the lifecycle stub) and `record.go` (the recording half).
# A third, `record_test.go`, is not in the binary: it grades `record.go`'s Opus duration table against
# RFC 6716 §3.1 Table 2 (`go test ./`), which is the regression for the SILK rows that this round found
# mis-signalled.
cd tests/interop/auto-egress-normal-chain
GOTOOLCHAIN=go1.26.3 GOWORK=off GOPROXY=off GOFLAGS=-mod=readonly \
GOCACHE=/tmp/auto-egress-chain/gocache /opt/homebrew/bin/go build -o /private/tmp/c368m-bin/probe-egress-worker-rec3 .
# 913758cb50cba1e45847b2ea60f8b7b1611a9da54ec649894ccc8146fdff37e7 (`probe-egress-worker-rec3`) — the
# binary the delivered runs launched, built from `record.go` `01fd5dd3…`.
# bb0c195a4e3f0dc288a10cb6cae606083d8fb7729bbf97415829fd27192a5d5b (`probe-egress-worker-rec2`) is the
# build C368-m's two pre-correction paired runs launched — the pre-split drafts and the superseded pair
# (`c368m-pair-iso2`, `-shared2`) — from `record.go` `4cf5889f…`, whose twelve SILK-only configs carried the
# CELT durations. The durations those rows assign are
# unreachable in this host's streams — every one of the twelve re-parsed files times its frames from
# configs 15 and 31 — so the superseded receipts stand or fall on the same arithmetic the delivered ones do;
# they are kept under `logs/pair/execution-toc-table-superseded-*.json` as the witness of that.
# 547afbc9844209129498c0609e0bf3e2715f0f43425763c2bbdb1803efee7b85 is the build `c368m-smoke5` and
# `-smoke6` launched, the first whose `record_artifact` witness carries the `framing` histogram and the
# channel counts. The `rec`-named builds before it (`770c338c…`, `25822d22…`, `17d6d89e…`) filed neither, so
# the graded columns that read those figures could not be satisfied there.
# Build offline against the warm cache this round used: `go.sum` carries the pins, and every
# dependency is already in GOCACHE/module cache from the oracle build, so `GOPROXY=off` succeeds.
#
# Before the recording mode existed this recipe staged `worker.go` as `cmd/probe-egress-worker/main.go`
# inside a copy of the pinned `go.mod`/`go.sum`; those builds are what the older digests name —
# 5e52cced142203d2d1c2ed79fa14cd42523e03c7066badeaae21b0e7fc01073c (`/private/tmp/c368l-bin/
# probe-egress-worker-r2`, the C368-l runs), 1c366afa… (the same staging directory with the
# pre-`WORKER_REDIS_DB` source), and 2d61491f…/14efb29b…/7235edcf…/87db665d… for staging trees that
# no longer exist. A digest identifies a build, not a source: Go embeds absolute paths. Compare
# `inputs.worker.sha256` in a receipt against the binary that run launched — the harness hashes it
# before the first leg starts, so the pairing is in the receipt and needs no number from here.
#
# The worker grows its behaviour from environment, and every knob is filed in its own `ready` row so
# a receipt says which build ran with what: `WORKER_UPDATE` (`complete`/`active`/`none`),
# `WORKER_CREATE`, `WORKER_FAIL`, `WORKER_FAIL_CODE`, `WORKER_HOLD_FILE`, `WORKER_REDIS_DB`, and the
# recording mode's `WORKER_RECORD_ROOM` / `WORKER_URL` / `WORKER_KEY` / `WORKER_SECRET` /
# `WORKER_OUTPUT_DIR` / `WORKER_RECORD_SECONDS` / `WORKER_RECORD_KIND`. `WORKER_RECORD_ROOM` with no
# `WORKER_URL` or `WORKER_OUTPUT_DIR` is a fatal configuration error rather than a silently inert leg.
# `WORKER_FAIL_CODE` names the status a refusing worker answers with and takes the same kind of treatment:
# anything but empty or `resource_exhausted`, or a status with no `WORKER_FAIL` kinds to apply it to, is a
# fatal error at startup, because the refusal legs are graded on how many retries the status provokes and
# a worker that invented one would quietly change what every refusing leg measures. The leg reads the
# figure back from the child's `ready` row (`fail_code`) rather than trusting the environment it was
# handed.
#
# Two of those knobs are what the graded columns depend on. `WORKER_HOLD_FILE` is read inside
# `UpdateEgress` while the marker exists, which is what gives the `mid` (`active:true`) listings rows
# to find; a worker built before that support leaves `active_window_observed` false and the run cannot
# PASS. `WORKER_REDIS_DB` is the keyspace it subscribes on — `--redis-mode shared` sets it per leg,
# and a worker left on db 0 never sees a `StartEgress` from a leg on db 1..3, because PSRPC's bus is
# plain Redis pub/sub on that connection. The receipt reads both back (`worker_reported_dbs`) and
# grades them against the layout. Rebuild after every change to `worker.go` or `record.go`.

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

- **已修（C368-m）— 真实录制产物。** C368-l 的十二腿全部由 worker 自编的文件名计分,
  `ListRooms.active_recording` 只由 grant 触发,EGRESS kind 的订阅者从未真正进过房间。
  现在 `record-actual-egress` 这条腿里 worker 以 `ParticipantEgress` 经普通 `/rtc`
  信令加入,读服务器转发过来的 RTP,把 Opus 帧封成真实 Ogg 文件,再把该文件的
  名字/大小/时长上报 `UpdateEgress`。三条例证链都在矩阵里:磁盘上重新解析的容器、
  `ListEgress{egressId}` 读回的 `file_results`、终止 webhook 里的同一份
  `file_results`。范围仍然只是容器级:本机没有 Opus 解码器,不做解码样本/RMS/音调
  断言,也不声称播放器接受该文件;官方 recorder（`livekit/egress` + GStreamer +
  Chrome,以及 `tests/interop/egress-linux` 的 VM runner）在本机 NOT_RUN,因为没有
  QEMU。
- **已修（C368-m）— 录制侧的 TOC 表。** `record.go` 里的时长表先后错过两次,现在由
  `record_test.go` 对着 RFC 6716 §3.1 表 2 逐 config 计分（`go test ./`,32 个 config ×
  码 0/1/3 × 单/双声道）。第一次是丢弃:那一版把 CELT-only 的 20 ms 帧（TOC `f8`：
  config 31、单声道位 0）当成 "reserved opus config 31" 扔掉,看起来像引擎间的媒体差异,
  实际是录制器自己的表错了——丢弃在 witness 里可查:`c368m-smoke3` 两侧
  `bad_reasons` 分别是 `{"reserved opus config 31": 241}` 与 `{…: 109}`,
  `c368m-smoke2` 的 oracle 腿丢了 401 个包（那一版只记了计数,还没记原因表）。第二次的
  后果不在 witness 里:SILK-only 的 12 个 config（0-11）被按 CELT 的 2.5/5/10/20 ms 阶梯
  计时,而 RFC 给它们署的是 10/20/40/60 ms,于是一帧少记 4-6 倍、granulepos 与
  `file_results` 的 `duration` 跟着少。这条是本轮把代码读回 RFC 时才发现的,运行本身查不
  出来——十份已归档产物（四份计分 + 六份带 `framing` 的 smoke）的直方图只有 `78`
  与 `f8` 两种 TOC,SILK 行从没被走到,所以修表不动任何一个已交付数字。RFC 6716 给
  0..31 每个 config 都署了名,`bad_toc`、`seq_gaps`、`code2_packets` 在四份计分文件里都
  是 0。OpusHead 的声道数取订阅编解码器报的值,门控只禁止“声明少于帧里实际带的声道”
  这一种错法（`channels_hold_frames`）,并用 `timed_by_toc`/`framing` 把“长度来自 TOC 还是
  RTP 时钟”区分出来。
- 跨节点、分片 Redis 未覆盖；单节点、单 worker。
  这一条原来写作「`egress.io` 超时与并发限流未覆盖」，两处都不成立，本轮读回源文件后改掉：
  固定基线里**没有 `egress.io` 这个配置段**——启动 RPC 的超时来自顶层 `psrpc:` 段
  （`protocol-stable/rpc/typed_api.go:33-57`，缺省 `timeout: 3s`），再由
  `protocol-stable/rpc/egress_client.go:59-63` 把 worker 侧的下限硬抬到 10 s，两侧都照抄了同一个
  下限。也**没有服务端 egress 并发上限**：`pkg/service`、`pkg/rtc` 里没有任何按 active 录制数拒绝
  启动的计数，Rust 侧同样没有，所以「并发限流」从来不是 Go 基线上可对照的行为面。真正存在的那一半
  是**worker 自己**用 `resource_exhausted` 拒绝时服务端会做什么，而它有腿可查了：
  `auto-egress-worker-exhausted` 量的是被拒启动进入的重试阶梯——两侧都走满
  `retries = 3` 次尝试、每次的请求预算按 10 s/20 s/40 s 翻倍（`egress_client.go:74-82`），
  最终仍只发一条 `EGRESS_FAILED` 终态 webhook 而不是每次尝试一条。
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

## Result — C368-m

`livekit-docs/server/evidence/2026-12-11/spec0077-368m-real-recording-artifact/logs/pair/` holds this
round's two paired receipts: `execution.json` is `c368m-pair-iso3`, the default `isolated` topology, and
`execution-shared.json` is `c368m-pair-shared3`, the same execution with `--redis-mode shared`. Both were
launched against the bytes this directory carries — `run-owned.py` sha256 `36b72b69…`, `worker.go`
`9667d05e…`, `record.go` `01fd5dd3…`, `record_test.go` `3503b36a…`, `go.mod` `73b4983f…`, `go.sum`
`3728f882…`, `publisher.mjs` `bfbefeb9…`, `whip-publisher.mjs` `2522cbd9…`, this `README.md`
`46cf8b76…` — against the pinned oracle `a88cd5bc…`, the recording probe worker `913758cb…`, `livecloud`
`e02c2fb0…` and `redis-server` `fe3cc74f…`, each recorded in the receipt's `inputs` before the first leg
started. The receipts the run made before `record.go`'s SILK rows were corrected are filed beside them as
`execution-toc-table-superseded-{isolated,shared}.json`, and the two before the clock band was split as
`execution-first-draft-*.json`; the independent Ogg re-parse reads all six run directories into one
transcript, so the difference between the drafts is a filed figure rather than a recollection.

Both report `PASS` on `13` legs per engine plus the two `no-worker` legs: `271` parity pairs, `270`
reading `same`, the one excluded pair still `recorder-active-recording/api` (Go's 5 s room-store refresh,
which Rust has no counterpart for — `compared: true`, 18 columns graded instead), and `diffs`,
`launch_excess`, `stale_divergences`, `uncompared_exemptions`, `declared_divergences`,
`divergent_columns` and `divergence_shape_mismatch` all empty. All **nine** vacuity gates are true. The
ninth is `artifact_window_observed`, this round's addition: C368-l's receipts carry eight gates and no
`record-actual-egress` leg in any engine's leg list, so that gate had nothing to be true about before this
directory grew the recording path. `release_clean` is true and every engine exits `0` for `main` and
`worker`.

**The recording leg wrote real media, on both engines, in both topologies.** Each file was read back by
`derive/validate_ogg.py` — a second Ogg parser with its own CRC table and segment reassembly, sharing no
code with the Go writer — and filed in `logs/regression/ogg-container-facts.txt` (12 rows across the six
paired runs of this round — the delivered pair, the pair this round superseded with the duration-table
correction, and the pre-split drafts — all 12 agreeing, 4 of them flagged `built_from_the_delivered_tree`
by the receipt digests they came from; the seven earlier smoke runs are re-read the same way into
`logs/regression/ogg-container-facts-smoke.txt`, with their receipts and worker witnesses filed under
`logs/smoke/`):

| run / engine | file | bytes | sha256 | pages | packets | media | arrival window | publisher total |
|---|---|---|---|---|---|---|---|---|
| `isolated` / go | `go/record/preset/part.ogg` | 93,595 | `4cfa2865…` | 4 | 793 | 15.86 s | 21.70 s | 807 |
| `isolated` / rust | `rust/record/preset/part.ogg` | 97,696 | `3a6fece1…` | 5 | 926 | 18.52 s | 21.48 s | 942 |
| `shared` / go | `go/record/preset/part.ogg` | 129,303 | `08cab7d7…` | 6 | 1,077 | 21.54 s | 21.72 s | 1,090 |
| `shared` / rust | `rust/record/preset/part.ogg` | 120,333 | `c234553f…` | 6 | 1,010 | 20.20 s | 21.61 s | 1,025 |

Every one is a complete single-bitstream Ogg: `bos` and `eos` present, page sequence numbers contiguous,
every page checksum recomputed from the bytes, `OpusHead` the first packet and `OpusTags` the second,
final granule = the stream's samples + the header's 312-sample pre-skip, header
`{version: 1, channels: 2, input_sample_rate: 48000, pre_skip: 312, mapping_family: 0}` on all four, and
the file closed without error (`close_error: ""`, `seq_gaps: 0`, `bad_toc: 0`, `code2_packets: 0`). Both
read-back paths carried the same artifact: `ListEgress{"egressId": …}` answered 200 with one
`file_results` row whose `filename` is the recorder's own path (`names_known: true`, keys
`filename/location/size/duration/started_at/ended_at`), and the terminal webhook's `files` list names the
same entry. The Ogg writer lives in the probe worker, which is one binary hashed identically in both
receipts, so these container terms grade the stream each engine forwarded, not two muxers. Each file's
sample total is exactly 960 times its audio packet count — 793 → 761,280, 926 → 888,960, 1,077 →
1,033,920, 1,010 → 969,600 — which is the arithmetic form of the statement that the corrected SILK rows are
unreachable here: every frame in every delivered file is a 20 ms config-15 or config-31 frame, and the
superseded table already timed both of those correctly.

The Redis mode choice is now audited rather than asserted: `redis.mode_verdict` is `PASS` in both, with
no `mode_verdict_failures`, and each leg files its own `port`, `db`, `owned`, `connections_opened` and
client counts read off the broker. `isolated`: four brokers on four reserved ports (`59079` go, `60574`
go-no-worker, `57656` rust, `60531` rust-no-worker), every leg on db 0, `owned: true`,
`connections_opened` 8/6/5/5, keyspaces `["57656:0", "59079:0", "60531:0", "60574:0"]`. `shared`: one
broker on port `60618` with `--databases 16` (the receipt re-reads `CONFIG GET databases`), four legs on
dbs 0..3 (`rust` 0, `go` 1, `rust-no-worker` 2, `go-no-worker` 3), `owned: false` and
`still_up_after_stop: true` for all four, `connections_opened` 8/6/5/5, `connected_clients_peak`
10/8/7/7 over 1003/66/985/68 samples, and the final census
`db_sizes: [14, 14, 4, 10, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]` against `dbs_handed_out: [0, 1, 2, 3]` —
so `keyspaces_match_layout` is true, keys only where a leg was handed a keyspace.

Three disclosures. The sampler runs only against the shared broker, so an `isolated` leg files
`port`, `db`, `owned`, `connections_opened` and start/end client counts but no `connected_clients_peak`
or `samples`, and `keyspaces_match_layout` is `null` there by design — the mode verdict grades the four
claims that *are* present and files neither verdict key for a run that audited no broker. The two runs this
round superseded are filed rather than deleted, because they are the witness that the duration-table
correction moves nothing: their `record.go` is `4cf5889f…` and their worker `bb0c195a…`, and all twelve files
in that transcript — the drafts, the superseded pair and the delivered pair — hold `opus_samples == 960 ×
audio packets` with `bad_toc`, `seq_gaps` and `code2_packets` at zero, so the corrected rows were never
reached and no graded figure depends on them. And this
section was written *after* the runs it describes: the delivered receipts hashed this README at
`46cf8b76…`, and the file now on disk differs by prose only (this section re-pointed at `c368m-pair-iso3`
and `-shared3`, the RFC 6716 Table 2 wording and the build attribution in `## The recording leg`, the
superseded pair named where its digest appears, and the `record_test.go` recipe below), which no graded
column reads.

Against the delivered `run-owned.py` (`36b72b69…`) `--selftest-parity` reports `93` guards, none false, and
`derive/plant_grader.py` writes `47` mutations of the harness, all rejected, each naming the guard that
caught it — eighteen of them this round's, one per judgement the recording leg makes. The two pre-split runs
(`c368m-pair-iso`, `c368m-pair-shared`, filed as `logs/pair/execution-first-draft-*.json`) are the
evidence for the split: they report `FAIL` with `artifact_window_observed` false, and in the shared one
the discarded ±2.0 s band put the oracle leg 1.68 s inside itself and the candidate leg 0.22 s outside,
which is why that run carries `record-actual-egress/record = DIFF` over a leg whose container terms are
all true on both sides. Re-running the same two topologies after the table correction — `c368m-pair-iso3`,
`-shared3` — is what makes the delivered pair's receipts hash `record_test.go` at all, and both still report
`PASS` with `record-actual-egress/record = same`.

The recorder's own regression is `logs/regression/opus-toc-regression.txt`:
`GOTOOLCHAIN=go1.26.3 GOWORK=off GOPROXY=off go test -run TestOpus -v ./` exits 1 against
`record.go` `4cf5889f…` with 86 error lines — 12 naming configs 0-11 one by one, 72 the config × code ×
channel matrix, 2 the code-2 clock fallback — and exits 0 against `record.go` `01fd5dd3…`, the three tests
`TestOpusConfigSamplesAreRFC6716Table2`, `TestOpusFrameEveryConfigIsAssignedAndTimed`,
`TestOpusFrameCode2FallsBackToTheClock` all `PASS`. `record_test.go` is the only test file in this package, and the full `go test ./` under the recipe's own
`-mod=readonly` exits 0 the same way. The wrong table entered with `42eaab19e`, this round's first commit,
and nothing in any run would have caught it: not one of the twelve re-parsed files above holds a SILK-only
frame, so only the read-back against the RFC could show it.

## Result — C368-l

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
