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
127.0.0.1` and TURN disabled. Nothing is shared between the two runs.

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

Twenty-nine guards must print `"status": "PASS"`. They prove the parity matrix rejects
a mutated witness, a missed expectation, an empty run, a missing leg set, an
absent leg name, an ACTIVE window that never held anything and a recorder series
that never sighted a recorder, that `Engine.listing` really is
order-independent (reordered rows read as equal, a dropped row or a changed field
reads as DIFF), and that the `tracks` column sees the two figures this round
fixes *through* the participant normaliser — a changed published codec mime and a
layer that gained a repair SSRC each read as DIFF on their own leg and `same` on the
untouched one, a fresh session's own msid/SSRCs and a swapped track order read as
`same`, and a missing row still reads as DIFF. Three guards prove the single
non-comparable column is narrow: it is allowed, filed, and does not exempt the rest
of its leg, while an exemption that stops being exercised blocks `PASS`. Six more
grade the declared-divergence rules (below): allowed and filed, refused when the
leg now agrees, refused when the extra rows are not whole duplicate launches,
refused on the undeclared side, refused outside the columns it names, and the
committed entries themselves checked for shape.

`livekit-docs/server/evidence/<date>/<slot>/derive/plant_grader.py` then breaks the
harness on purpose (nine plants: a blanket exemption, a normaliser that swallows every
identity figure, a leg-wide exemption, an ignored unexercised exemption, a dropped
row count, a flattened repair SSRC, an unchecked extra-launch shape, an unexplained
difference inside a declared leg, a stale declaration kept) and shows `selftest()`
rejects each one by name.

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
| `sdk-rejoin-same-identity` | two WS sessions, same identity | oracle: participant twice, dedupe cleared on leave; Rust launches a third pair — declared divergence, see below |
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

One column is declared non-comparable, in code, with its reason:
`NON_COMPARABLE = {("recorder-active-recording", "api")}`. Those rows are `ListRooms`
samples taken on a wall-clock schedule, and Go refreshes the stored room doc every
5 s (`room.go`, `roomUpdateInterval`) where Rust writes the flag when the grant lands,
so the sample series differs in *timing*, not in outcome. The run records that pair as
`excluded` (never silently `same`), files the columns graded in its place, and still
compares the derived figures: the whole `detail.recorder_series` timeline is filed for
each engine and `detail.recorder_converged` — the sample where both engines agree the
publisher count reached the stored doc — is a graded column of its own.

A real behavioural gap is a different kind of exception, so it is declared separately,
per engine and per leg, in `DIVERGENCE`:

```python
DIVERGENCE = {("rust", "sdk-rejoin-same-identity"): {
    "delta": {"participant": 3, "track": 3}, "extra": {"participant": 1, "track": 1},
    "columns": ("entered", "io_create", "io_update", "listings", "list_by_id",
                "webhook_per_egress", "webhook_counts"),
    "reason": "... the pinned oracle launches two pairs, Rust a third ...",
    "follow_up": "SPEC-0077 C368-l"}}
```

This never hides a column: every one of those legs' columns is still compared, and a
column may read `divergent` only when the difference is *exactly* the declared whole
extra launches — identical row shapes, identical statuses and non-list payload fields,
multiplicity higher on the named side by the declared count, with the witness-row
columns scaled by the oracle's own per-launch cadence (two `CreateEgress`, one ACTIVE
and one COMPLETE `UpdateEgress`, one by-id read and one webhook series per launch).
`delta` is a graded column too, so the launch count itself is where the difference is
first visible. A leg that launches more, or different-shaped, rows reads `DIFF`; a
difference on the *undeclared* side reads `DIFF`; and a declaration whose leg ran and
now agrees is `stale_divergences`, which fails the run rather than quietly turning a
fixed behaviour into a permanent allowance — the same rule as an exemption whose leg did
not run, and the reason the rejoin leg is settled until no further `StartEgress` arrives
(`Engine.quiesce`) instead of at whatever count fell inside a fixed sleep.

Verdicts: `PASS` requires every column on both engine pairs to be `same` or `excluded`,
all vacuity gates filled, every leg's count met, clean releases, and every filed
exemption and declaration still exercised. One or more `divergent` columns, or any
`DIFF`, gives `PASS_WITH_DIFF`; the script still exits non-zero while a `DIFF` remains,
so a filed divergence is the only disagreement a green exit may carry. `FAIL` covers a
missed expectation, an unclean release, an unfilled vacuity gate, an unexercised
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
# 14efb29bfbc39223c413cc55850ed5edfbb4e7cfe73dd93df8b40e8864941f4f
# This source reads WORKER_HOLD_FILE and blocks inside UpdateEgress while that marker
# file exists, which is what gives the `mid` (`active:true`) listings rows to find.
# A worker binary older than the hold support leaves `active_window_observed` false and
# the run cannot PASS, so rebuild after every change to worker.go: the digest below is
# the one this directory's worker.go produces, deterministically, twice.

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
  与 `published_audio_identity_follows_the_wire_payload_type_including_the_red_chain_type`，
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
- **未修 — 同身份重连多启动一对录制（已申报的分歧）。** `sdk-rejoin-same-identity`
  里两条 SDK 会话用同一 identity 先后加入同一房间：原版在第一条会话离开时清掉
  `hasPublished`（`room.go:1431`），因此自动 participant/track 各启动两次；候选多启动
  一对（3+3）。这属于 publisher 记账与 launcher 那条轴,不是 codec 身份这条轴,本轮只按
  上面的 `DIVERGENCE` 规则如实记录（多出的那一整次启动在 worker witness、store 迁移、
  webhook 与 listing 里都留下成对的行）,修复归 **SPEC-0077 C368-l**。

## Result

`livekit-docs/server/evidence/2026-12-10/spec0077-368k-*/` holds the paired
receipt for the delivered commit.
