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

Twenty-one guards must print `"status": "PASS"`. They prove the parity matrix rejects
a mutated witness, a missed expectation, an empty run, a missing leg set, an
absent leg name, an ACTIVE window that never held anything and a recorder series
that never sighted a recorder, that `Engine.listing` really is
order-independent (reordered rows read as equal, a dropped row or a changed field
reads as DIFF), and that the `tracks` column sees the two figures this round
fixes *through* the participant normaliser — a changed published codec mime and a
layer that gained a repair SSRC each read as DIFF on their own leg and `same` on the
untouched one, a fresh session's own msid/SSRCs and a swapped track order read as
`same`, and a missing row still reads as DIFF. The last three prove the single
non-comparable column is narrow: it is allowed, filed, and does not exempt the rest
of its leg, while an exemption that stops being exercised blocks `PASS`.

`livekit-docs/server/evidence/<date>/<slot>/derive/plant_grader.py` then breaks the
harness on purpose (six plants: a blanket exemption, a normaliser that swallows every
identity figure, a leg-wide exemption, an ignored unexercised exemption, a dropped
row count, a flattened repair SSRC) and shows `selftest()` rejects each one by name.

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
| `sdk-rejoin-same-identity` | two WS sessions, same identity | participant twice, dedupe cleared on leave |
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
(`Egress.ListEgress` by room, active-only, global and by id), `tracks`
(`RoomService.ListParticipants` — what the server really holds), `mid`
(`active:true` listings taken while the worker holds the recording ACTIVE) and
`stats` (the browser's own `outbound-rtp` counters). Row collections are
compared as sorted multisets with the count kept beside them, so ordering noise
cannot fake a difference and a dropped or duplicated row cannot hide one.

## What the matrix normalises, and the one column it does not grade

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
publisher count reached the stored doc — is a graded column of its own. A `PASS`
therefore requires every other column, in every leg, on both engine pairs, to be
`same`; an unnamed difference drops it to `PASS_WITH_DIFF`, and an exemption whose leg
did not run drops it too.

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
# d8370f5d7f15848242023472a92be5984e0a95ec00cb182aba817201353dc0f0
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
  （`configureReceiverCodecs(transceiver, "audio/red", true)`，
  `participant_sdp.go:317`，由 `:311` 的 `preferRED := IsRedEnabled(ti)` 把关，
  `utils.go:201-207`）；同一处还把 offer 的
  `a=ssrc-group:FID` 伙伴写进了 `layers[].repair_ssrc`，而 Go 的 SDP 路径只绑定主
  SSRC（`SetLayerSsrcsForRid(mimeType, track.RID(), uint32(track.SSRC()), 0)`，
  `mediatrack.go:565`；唯一带 repair 的调用点是迁移用的 `SimTracks` 分支
  `mediatrack.go:504`），另一个写入者需要真实 RID（`setLayerRtxInfo`，
  `mediatrackreceiver.go:732-737` 配 `rtx.go:104-109`）。两条都由本轮修复，回归见
  `crates/rtc-media/src/regression.rs` 的
  `audio_publication_identity_is_the_negotiated_codec_not_the_red_answer_preference`
  与 `publication_sdp_receiver_identity_is_available_before_rtp`。
- **边界 — 线上 PT 与协商 PT 不一致的情况没有 leg 覆盖。** Go 的 mime 是逐包可修正
  的：`checkAndUpdateTrack`（pion fork `track_remote.go:173-193`，由
  `peerconnection.go:1427` 在 `onTrack` 之前 peek 调用）发现 wire PT 变化就按该 PT
  重解 codec。Rust 有对应机制（首包 PT → `engine.rs:1459-1466` →
  `PublicationRtpRegistered` → `update_receiver_metadata`，
  `media_events.rs:533-560`），但这条链只在 packet PT 与声明列表不一致时才与 Go
  产生可比较的差异；这台主机上 Chromium 与 WHIP 的首个协商 PT 就是线上 PT，两侧
  witness 因此只记录了它们一致的那一支。fork 源码在 Go module cache
  （`github.com/livekit/webrtc-pion/v4@v4.2.18-warp.6`，由
  `livekit-stable/go.mod:170` 的 `replace` 固定），不在 `references/` 里。

## Result

`livekit-docs/server/evidence/2026-12-10/spec0077-368k-*/` holds the paired
receipt for the delivered commit.
