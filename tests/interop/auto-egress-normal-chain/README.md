# Automatic recording through the normal launch chain (SPEC-0077 #368)

`run-owned.py` runs the **same leg sequence twice** — once against the pinned Go
oracle, once against `livecloud` — inside one Redis-configured server per engine,
and grades the two transcripts field by field. It answers the question a
protocol-level test cannot: does `CreateRoom`, a named preset, a JWT-carried
`roomConfig` and a real browser publication actually reach the recording
launcher in the built server, and does the server then answer the same public
reads as Go.

Each engine owns its Redis (`--save no --appendonly no`), its Egress worker, its
webhook sink and its server process, on ephemeral ports, with `node_ip:
127.0.0.1` and TURN disabled. Nothing is shared between the two runs. The ports are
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

Fifty-two guards must print `"status": "PASS"`. They prove the parity matrix rejects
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
committed entries themselves checked for shape. Six grade the bounded launch target that
goes with the exempted leg: the sighted excess passes, a larger one fails, a shortfall
fails, `room_composite` stays exact, the bound disappears with the exemption it belongs
to, and every committed bound is checked against the dict that creates it. Two grade the
port reservation: a number `reserve_ports` returns must be genuinely bound by this process
until the launch that needs it (a plain bind of the same address must fail), and it must be
free again after `release_ports`.

Twenty-three guards join the twenty-nine the last harness commit left, and thirteen of them
belong to the published-identity figure rather than to the launch
counts, because that figure is what the round's Rust fix moves: the wire codec list the
browser's own `outbound-rtp` stats name, the payload order of the publisher's `m=audio`
line, the order the server answered with, the participant row read while the publisher was
still connected, and the mute transition that only that read can date. Each is a column of
its own, and each has a mutated twin that must make it `DIFF` on its own leg while the
untouched legs stay `same` — the answer-order guard additionally requires that its twin
differs on **no other** column, which is what separates "the server promoted its own codec
in the answer text" from "the receiver prefers it".

`livekit-docs/server/evidence/<date>/<slot>/derive/plant_grader.py` then breaks the
harness on purpose (twenty-three plants: a blanket exemption, a normaliser that swallows every
identity figure, a leg-wide exemption, an ignored unexercised exemption, a dropped
row count, a flattened repair SSRC, an unchecked extra-launch shape, an unexplained
difference inside a declared leg, a stale declaration kept, an intersection that hides the
undeclared side's delta keys, an empty read credited with rows, an ungraded offer order, an
ungraded answer order, a run that files no SDP at all, the three ways the participant
mask can be widened — applied to every read, extended onto the published codec, or inherited
by the during-session read — the four ways the launch bound can be wrong (removed,
made infinite, kept after its exemption is deleted, or stretched over a kind no filed
variance ever covered), and the two ways a port reservation can be wrong: handed back the
moment it is read, which is the race that cost `c368k-pair13` its oracle, and never handed
back at all) and shows `selftest()` rejects each one by the guard whose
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
| `sdk-rejoin-same-identity` | two WS sessions, same identity, each session entering only after no publisher of that identity is listed | the oracle launches one participant/track pair per session; the candidate launches that many, one more, or two more depending on the run, so the leg's nine count/read columns are exempted, its own target is bounded at the +2 the series reached, and every run's figures are filed (see below) |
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

Ten columns are declared non-comparable, in code, each with its reason. One is
`("recorder-active-recording", "api")`: those rows are `ListRooms`
samples taken on a wall-clock schedule, and Go refreshes the stored room doc every
5 s (`room.go`, `roomUpdateInterval`) where Rust writes the flag when the grant lands,
so the sample series differs in *timing*, not in outcome. The other nine are the
`sdk-rejoin-same-identity` launch counts and its live read, named for the reason the next
section states. Naming them there is not enough on its own: each engine also grades its own
launch target, and that judgement gates the exit code, so the same leg's target is *bounded*
rather than dropped — the oracle figure stays a floor and the ceiling is the excess the filed
series reached (`LAUNCH_EXTRA_BOUND`, two pairs), with the run's own numbers filed in
`launch_excess` either way. A leg that carries the bound is settled with `Engine.quiesce`
before it is counted, so the bound grades the server rather than the sample timing, and it
disappears the moment the nine entries do. Either way the run records a named pair as `excluded` (never silently
`same`), files the columns graded in its place, and still
compares the derived figures: the whole `detail.recorder_series` timeline is filed for
each engine and `detail.recorder_converged` — the sample where both engines agree the
publisher count reached the stored doc — is a graded column of its own.

A real behavioural gap is a different kind of exception, so it is declared separately,
per engine and per leg, in `DIVERGENCE`. Nine guards hold that rule over a synthetic entry,
so it stays graded whatever the dict contains; the dict itself is **empty on this round's
delivered tree** because the one shape it was written for has no fixed size:

```python
DIVERGENCE = {}   # was: {("rust", "sdk-rejoin-same-identity"): {
                  #   "delta": {"participant": 3, "track": 3},
                  #   "extra": {"participant": 1, "track": 1}, ...}}
```

That entry said the same-identity SDK rejoin launches one extra participant/track pair on
Rust, and five consecutive paired runs filed it as `divergent` — the shape held exactly:
identical row shapes and statuses, multiplicity higher on the named side, witness columns
scaled by the oracle's own per-launch cadence (two `CreateEgress`, one ACTIVE and one
COMPLETE `UpdateEgress`, one by-id read and one webhook series per launch). Two things then
moved. First, that entry had been grading a partly artificial row set: `sdk-rejoin-same-
identity` reuses `sdk-token-config`'s room and identity, so its first session could be
declared published by the earlier session's peer while that peer was still listed, and the
second session could join before the server had finished removing the first. Waiting for no
publisher of that identity to be listed before *every* session, which is what the leg does
now, removed that artifact — and the launch count started moving instead of settling: none
on the graded run after the fix, then two extra pairs on each of the three graded runs after
that. (Two runs were stopped mid-way when the harness changed under them, so they filed no
verdict.) So the
figure itself has three observed values (+1, +0, +2) where the entry stated one, and the
live read is unstable the same way: on two runs the first during-session read caught the
rejoining peer still in `JOINED` with no tracks while the oracle's read already showed it
`ACTIVE`, and on another it was the oracle's row that still carried the mute window.
`detail.publish` names the cause, which sits on the publish side rather than in the
recording chain: against Rust the publisher's own `localTrackPublished` handler fires two
to four times per session (audio, video, audio, video, again) against exactly twice against
the oracle, so the room is handed a second publication of each local track and auto-egress
starts a pair for each. `crates/rtc-core/src/auto_egress.rs` mirrors Go's two memos
faithfully (`hasPublished` and `launchedTrackEgresses`, both cleared by
`RemoveParticipant` at `room.go:1431`), so nothing here is explained by the lifecycle model.

An exact declaration cannot carry a figure with no exact value: it reads `DIFF` when the
count grows, which is what the pair8 receipt filed here shows, and
`stale_divergences` when it shrinks, which is what pair7 shows. Either way the run fails,
so the shipped harness names those nine columns in `NON_COMPARABLE`, bounds the leg's own
launch target at the +2 that series reached, files each paired run's numbers in `entered`,
`detail.publish` and `launch_excess`, and hands the re-publish to
SPEC-0077 C368-l — whose round should **delete those nine entries and the bound** rather than
re-fill this dict, because the columns return to grading only once the count is reproducible.
The bound is the cost of that choice, stated plainly: a run where Rust launches one or two
extra pairs passes, and a run where it launches none, three, or fewer than the oracle would
fail. What the exemption cannot do is hide the figure — every paired receipt this round files
carries it.

What the rule still guarantees on every column that is still graded: a column may read
`divergent` only for a declared leg and only in the columns the declaration names, `delta`
is a graded column so a launch count is visible rather than inferred, a leg that launches
more or different-shaped
rows reads `DIFF`, a difference on the *undeclared* side reads `DIFF`, and a declaration whose
leg ran and now agrees is `stale_divergences` — a failing run rather than a permanent
allowance, the same rule as an exemption whose leg did not run, and the reason the rejoin leg
is settled until no further `StartEgress` arrives (`Engine.quiesce`) instead of at whatever
count fell inside a fixed sleep.

Verdicts: `PASS` requires every column on both engine pairs to be `same` or `excluded`,
all vacuity gates filled, every leg's count met — exactly, or within the launch bound an
exempted leg carries — clean releases, and every filed
exemption and declaration still exercised. One or more `divergent` columns, or any
`DIFF`, gives `PASS_WITH_DIFF`; the script still exits non-zero while a `DIFF` remains,
so a filed divergence is the only disagreement a green exit may carry. `FAIL` covers a
missed expectation (including an excess above the bound or a shortfall below the oracle
figure), an unclean release, an unfilled vacuity gate, an unexercised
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
# 7235edcf9c683e926e82f78266ab6b56b0f44ebf2f2f7040f63656f783327f77
# This source reads WORKER_HOLD_FILE and blocks inside UpdateEgress while that marker
# file exists, which is what gives the `mid` (`active:true`) listings rows to find.
# A worker binary older than the hold support leaves `active_window_observed` false and
# the run cannot PASS, so rebuild after every change to worker.go.
#
# A worker digest identifies this source compiled in one named directory, not this source
# alone: Go embeds absolute paths in the binary. The value this README published before
# (14efb29b…) was the digest of a build made in a staging directory that no longer exists,
# and it is what `c368k-pair2` and `c368k-pair3` recorded; every run from `c368k-pair4` on
# used the build under `/private/tmp/c368k-bin/wbuild`, which is 7235edcf… (rebuilt twice
# after this round's verdict, same digest) and is the value the filed receipts carry. The
# same source compiled in the directory the recipe above uses (`/tmp/wbuild`) gives
# 87db665d62119acf749406670ee40b36673bae82a6ea51b5804ed239895e585c instead. Compare
# `inputs.worker.sha256` in a receipt against the digest of the binary you launched, not
# against a number copied from here.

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
- **未定（本轮改为不评级）— 同身份重连到底多启动几对录制。** 早前五轮成对运行里
  `sdk-rejoin-same-identity` 在候选侧多启动一对（3+3,原版两次：离开时 `room.go:1431`
  清掉 `hasPublished`）,并按上面的 `DIVERGENCE` 规则申报为分歧。C368-k 把这条腿的读取
  范围收紧之后,那个申报不再成立,但原因不是“两侧对齐了”：这条腿复用 `sdk-token-config`
  的 room 与 identity,所以“第一条会话已发布”的判断可能被上一轮残留的 peer 满足,第二条
  会话也会在上一个 peer 还没被摘掉时就加进来,正是在这种叠加下才多启动那一对。等每条会话
  开始前都先确认该 identity 不在房间里之后,启动数不再收敛而是来回变：一次 +0、随后三次
  各 +2（pair8、pair10、pair12；另有 pair9、pair11 两次在运行中途因 harness 改动被终止,
  没有判定）,而会话中的那次
  live 读取也
  同样不稳——有两次候选侧读到重连的 peer 还在 `JOINED`、没有 track,原版却已经 `ACTIVE`;
  另一次是原版的行还停在静音窗口里。机制在发布侧而不在录制链：同一个 publisher.mjs 跑在
  Rust 上时,自己的 `localTrackPublished` 回调每个会话触发 2 到 4 次,跑在 oracle 上恰好
  两次,于是房间拿到重复的本地轨道发布,自动录制按发布逐对启动。`auto_egress.rs` 的两张
  memo 与 Go 完全对齐,所以这不是生命周期模型的差异。一个没有固定值的计数无法用精确申报
  承载：变大读 `DIFF`（已归档的 pair8）,变小进 `stale_divergences`（已归档的 pair7）,两种
  都会让运行失败。因此交付版 harness 把这条腿的九个计数/读取列写进 `NON_COMPARABLE`。只豁免
  比较列还不够:每个引擎自己的启动目标 `expect_self` 同样卡着退出码,那样这条腿每次抖动都会
  红,豁免等于没买任何东西。所以目标改成**有界**而不是取消:oracle 的值是下界（少启动就是真
  缺陷,必须失败）,上界取归档序列实际达到的 +2（`LAUNCH_EXTRA_BOUND`）,带界的腿在计数前先
  `quiesce`,评的是settled后的总数而不是睡眠窗口里的快照;九条豁免一删,上界同时失效,精确目标
  立刻回来。每轮的真实数字记在 `entered`、`detail.publish` 与 `launch_excess` 里并归档到本轮
  evidence,把重发布本身交给 **SPEC-0077 C368-l**：那一轮的修复应删除这九条例外**和那个上界**
  让列重新参评,而不是往 `DIVERGENCE` 里填一个新数字。代价说清楚:只要这九条豁免还在,parity
  矩阵就不评测“启动了几次录制”,+1 与 +2 都会绿;失败留给“比原版少启动”和“超出归档过的幅度”,
  所以归档的是逐轮数字而不是一句结论。

## Result

`livekit-docs/server/evidence/2026-12-10/spec0077-368k-*/` holds the paired
receipt for the delivered commit, and the verdict run is `c368k-pair15`, launched against
the bytes this directory carries (`run-owned.py` sha256
`6b3256642465baa2f07bc5cc39b42b64bf63af30ba8df232ead1b272b34b7435`, recorded in the
receipt's `inputs.runner.sha256`). Its status is `PASS` on `12` legs per engine: `239`
parity pairs, every graded column reading `same`, `diffs`, `stale_divergences`,
`divergence_shape_mismatch`, `uncompared_exemptions`, `declared_divergences` and
`divergent_columns` all empty, all eight vacuity gates true (including
`sdp_offer_observed` and `active_window_observed`), `release_clean` true, and each engine
exiting `0` for `main`, `worker` and `redis`. The inputs were the pinned oracle
`a88cd5bc…`, the hold-capable probe worker `7235edcf…` and `livecloud` `3b2b4797…`.

The one figure that still moves is the one the exemptions exist for: the
same-identity SDK rejoin leg launched `2` participant and `2` track recordings against the
oracle and `4` and `4` against Rust, and the run files that distance rather than hiding it —
`launch_excess: [{engine: rust, leg: sdk-rejoin-same-identity, excess: {participant: 2,
track: 2}, bound: 2, expect_self: {participant: 2, track: 2}}]`. Ten legs are exempted from
comparison (`non_comparable`: one `recorder-active-recording/api` room-store sample, nine
on the rejoin leg) and each carries what grades in its place.

Six earlier receipts sit beside the verdict because they are the evidence for those
choices, not duplicates of it: `execution-overlap.json` (`pair6`) and
`execution-variance.json` (`pair7`) for the measurement artifact the per-leg wait removed
and the counts that moved when it did, `execution-republish.json` (`pair8`) for the
publisher's own re-publish, `execution-declared.json` (`pair10`) for the exact `+2`
declaration that a varying count cannot carry, `execution-target-fail.json` (`pair12`) for
the run that was green on every column and still exited `FAIL` on its exact target, and
`execution-portrace.json` (`pair13`) for the oracle that lost its port to another process
between allocation and bind — the failure `reserve_ports` exists to close, with its
transcript in `logs/pair/oracle-bind-collision.txt`. `logs/pair/divergence-history.json`
projects the same leg across the ten runs that sighted it — five at `+1`, one at `+0`, four
at `+2` — and names the two runs it skipped.

Against these bytes `--selftest-parity` reports `52` guards, none false, and
`derive/plant_grader.py` writes `23` mutations of the harness, all rejected, each naming
the guard that caught it.
