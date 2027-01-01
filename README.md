# livekit-rs

[简体中文](README.zh-Hans.md) · [Website](https://livekit-rs.com/) · [User guides](https://livekit-rs.com/guides/) · [Compatibility](https://livekit-rs.com/compatibility/)

**livekit-rs is an open-source WebRTC server written in Rust.** It forwards real-time audio, video, and data. We track the official open-source LiveKit Server and aim for 100% compatibility in both standalone and clustered deployments.

## Quick start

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

## Features

- **WebRTC SFU** for audio, video, and reliable data, with tested simulcast and selected scalable-video profiles.
- **LiveKit interfaces** including client signaling, JWT authorization, Twirp Server APIs, and webhooks in the tested configurations.
- **Single-node deployment** with direct UDP media, ICE/TCP, built-in TURN/UDP, and HTTPS/WSS through a reverse proxy or native TLS.
- **Rust runtime** built on Tokio and Axum. A standalone deployment does not require a Go runtime, Redis, or a database.

## Compatibility with the official Go server

We follow upstream changes to the CLI, configuration, SDK signaling, server APIs, media forwarding, and cluster protocols. Each comparison pins a Go release and a Rust build so the results can be reproduced. Verify your deployment against the versions and scenarios covered by the report.

| Area | Evidence or current scope |
| --- | --- |
| CLI and configuration | The published comparison covers the CLI options tested at the time. Check your flags against both binaries with `help-verbose`. |
| SDK and media | Verified SDK campaigns cover scoped signaling, media, data, and recovery scenarios. Check the exact profile before migrating. |
| Network recovery | In the published isolated IPv4 NAT campaign, Go passed 4 of 4 attempts and Rust passed 3 of 4. The first Rust single-PC attempt timed out before joining. Two Rust reruns passed. |
| Full parity | Full compatibility remains under verification, including mixed Go and Rust clusters. |
| Video stability | The goal is more stable streams on equal hardware. The published recovery campaign does not measure an overall stability advantage. |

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
