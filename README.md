# livekit-rs

[简体中文](README.zh-Hans.md) · [Website](https://livekit-rs.com/) · [User guides](https://livekit-rs.com/guides/) · [Compatibility](https://livekit-rs.com/compatibility/)

**livekit-rs is an open-source WebRTC server written in Rust.** It forwards real-time audio, video, and data. We track the official open-source LiveKit Server and aim for 100% compatibility in both standalone and clustered deployments.

**46.6% less idle memory than Go LiveKit Server v1.14.1** in our [10-run macOS benchmark](benchmarks/startup.md). Five seconds after readiness, median RSS was **24.5 MiB** for livekit-rs and **45.9 MiB** for Go.

## Quick start

[Download livekit-rs 1.0.0 alpha1](https://github.com/livekit-rs/livekit-rs/releases/tag/v1.0.0-alpha.1) for Linux (amd64, arm64), macOS (Apple Silicon) or Windows (amd64). Extract the archive and run `./livekit-server --dev --bind 127.0.0.1` or `.\livekit-server.exe --dev --bind 127.0.0.1` in PowerShell. See the [alpha limitations](.github/alpha.md).

Build from the repository root with the Rust toolchain specified by the repository and lockfile.

```sh
cargo build --locked --release -p livecloud --bin livekit-server
./target/release/livekit-server --dev --bind 127.0.0.1
```

In a separate terminal, check readiness and generate a development join token.

```sh
curl --fail http://127.0.0.1:7880/
./target/release/livekit-server --dev create-join-token --room demo --identity alice
```

Connect a LiveKit client to `ws://127.0.0.1:7880` with the returned token. Use development credentials only for local testing. For deployment, start with the [standalone configuration](examples/standalone.yaml) and follow the [deployment guide](https://livekit-rs.com/guides/#deploy-a-single-node).

## Startup memory

| Median process RSS | livekit-rs 1.0.0 alpha1 | Go LiveKit Server v1.14.1 |
| --- | ---: | ---: |
| First HTTP 200 | 24.5 MiB | 45.7 MiB |
| Idle 5 seconds later | **24.5 MiB** | 45.9 MiB |

Rust used **46.6% less idle RSS** in this comparison. Replacing the large User-Agent regex sets with a shared literal index and prewarming common clients reduced the Rust median from 143.3 MiB to 24.5 MiB.

Ten alternating starts per server on one Apple M1 Max with macOS 27.2.1, optimized builds, local development mode, no clients or Redis. This measures idle memory only. [Method and raw samples](benchmarks/startup.md).

## Features

- **WebRTC SFU** for audio, video, and reliable data, with tested simulcast and selected scalable-video profiles.
- **LiveKit interfaces** including client signaling, JWT authorization, Twirp Server APIs, and webhooks in the tested configurations.
- **Single-node deployment** with direct UDP media, ICE/TCP, built-in TURN/UDP, and HTTPS/WSS through a reverse proxy or native TLS.
- **Rust runtime** built on Tokio and Axum. A standalone deployment does not require a Go runtime, Redis, or a database.
- **Media recovery** includes RTX budgets for audio and video, downstream FlexFEC encoding and repair packets, and VP8 simulcast and VP9 temporal layer selection.
- **Cluster operation** uses Redis for room routing across Go and Rust nodes. Nodes can drain before rolling replacement or rollback.
- **Access control** supports token revocation, TURN allocation and permission limits, and optional blocking of private webhook destinations.
- **Agent workers** support protocol 2, dispatch with a thread ID, scoped job tokens, and per-session HTTP stream limits over WebTransport.

## Compatibility with the official Go server

We follow upstream changes to the CLI, configuration, SDK signaling, server APIs, media forwarding, and cluster protocols. Each comparison pins a Go release and a Rust build so the results can be reproduced. Verify your deployment against the versions and scenarios covered by the report.

### Performance regression checks

The build in the [startup benchmark](benchmarks/startup.md) passed 4,897 workspace tests with zero failures. Of 299 ignored tests, seven were run separately with isolated Redis and passed. The eight mixed SDK cases, four cross-node RoomService cases, three-node rolling replacement and active-call drain passed.

**Known recovery limit.** In the [room-owner fault test](tests/interop/cluster-owner-fault), both implementations passed graceful drain and dual-PC hard stop. With single PC, both missed reliable messages immediately after automatic reconnection following a hard stop. Fresh calls succeeded. The strict recovery test remains failed.

### Earlier verified scenarios

The comparison used Go LiveKit Server v1.14.1, Rust [04fbadb7](https://github.com/livekit-rs/livekit-rs/commit/04fbadb7) and LiveKit JS SDK 2.23.0 for browser tests.

| Area | What the comparison verified |
| --- | --- |
| CLI and protocol | Both servers exposed the same 315 long option names. All 23 schema files matched the protocol snapshot at `74479d5d`. |
| [Media recovery](tests/interop/media-recovery) | Downstream FlexFEC packets recovered lost media. With packet loss and explicit subscriber quality changes, both servers delivered VP8 screen sharing at 1280×720 → 320×180 → 1280×720. |
| [Mixed clusters](tests/interop/cluster-sdk) | Eight SDK scenarios covered room ownership, two-way decoding, ordered data and reconnection. Three nodes were replaced one at a time from Go to Rust and back. Drain and restart after an abnormal exit were also tested. |
| [Cross-node room control](tests/interop/cluster-room-api) | Four combinations exercised participant updates, mute, subscriptions, targeted data and leave cleanup through a node other than the room owner. |
| Agent endpoints | Both servers rejected invalid thread IDs, dispatched valid jobs and issued verifiable tokens. With `max_streams=1`, a second request waited for release. With `2`, it completed while the first was still open. |
| Ingress and SIP | HTTP statuses and error codes matched in 101 Ingress and 246 SIP cases, including connection limits, missing Ingress state, phone number normalization and IP/CIDR validation. |
| [Automatic recording](tests/interop/egress-linux) | Official Egress v1.16.0 recorded an audio track automatically in two runs per server. Each Ogg/Opus file decoded to the expected test tone. |

**Verification limits.** The workspace run had 4,804 passes, zero failures and 294 ignored tests. Across separate runs and builds, 292 passed independently and two ran as helpers. Cold-start bandwidth recovery remains inconsistent. A separate Egress and webhook comparison recorded nine differences, including event ordering, timing and generated media fields. Some error messages and metric labels also differ. These results cover the scenarios above and do not establish full parity.

In the earlier isolated IPv4 NAT campaign, Go passed 4 of 4 attempts and Rust passed 3 of 4. The first Rust single-PC attempt timed out before joining. Two Rust reruns passed.

Read the [comparison methodology and results](https://livekit-rs.com/compatibility/) and [machine-readable evidence](https://livekit-rs.com/evidence/nat-recovery-2026-11-11.json).

### Server API method coverage

| Service | Official APIs | Covered in Rust |
| --- | ---: | ---: |
| RoomService | 14 | 14 |
| AgentDispatchService | 3 | 3 |
| Egress | 10 | 10 |
| Ingress | 4 | 4 |
| SIP | 19 | 19 |
| **Total** | **50** | **50** |

Rust has handlers for all 50 Twirp methods registered by the open-source LiveKit Server. Like the upstream server, Rust returns an unimplemented response for `ForwardParticipant`, `MoveParticipant`, and the three SIP sensitive input methods. Media and cluster behavior are verified separately.

## Verify locally

```sh
cargo test --locked --workspace
python3 scripts/check-protocol-schema.py
LIVEKIT_OFFICIAL_BIN=/absolute/path/to/official/livekit-server \
  cargo test --locked -p lk-config --test official_cli -- --ignored
```

Licensed under the terms in [LICENSE](LICENSE). See [NOTICE](NOTICE) for third-party notices.
