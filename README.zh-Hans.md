# livekit-rs

[English](README.md) · [官方网站](https://livekit-rs.com/zh-hans/) · [使用指南](https://livekit-rs.com/zh-hans/guides/) · [兼容性](https://livekit-rs.com/zh-hans/compatibility/)

**livekit-rs 是用 Rust 编写的开源 WebRTC 服务器。** 它转发实时音频、视频和数据，持续对标官方开源 LiveKit Server，目标是在单机和集群部署中实现 100% 兼容。

## 快速开始

在仓库根目录使用锁定的 Rust 工具链和依赖构建。

```sh
cargo build --locked --release -p livecloud --bin livekit-server
./target/release/livekit-server --dev --bind 127.0.0.1
```

在另一个终端检查服务并生成开发环境入房令牌。

```sh
curl --fail http://127.0.0.1:7880/
./target/release/livekit-server --dev create-join-token --room demo --identity alice
```

用返回的令牌将 LiveKit 客户端连接到 `ws://127.0.0.1:7880`。开发凭据仅供本机测试。部署请从[单机配置模板](examples/standalone.yaml)开始，并参考[部署指南](https://livekit-rs.com/zh-hans/guides/#单机部署)。

## 功能

- **WebRTC SFU** 转发音频、视频和可靠数据。已测试 Simulcast 和指定的可伸缩视频配置。
- **LiveKit 接口**覆盖已验证配置中的客户端信令、JWT 鉴权、Twirp Server API 和 Webhook。
- **单节点部署**支持 UDP 媒体、ICE/TCP、内置 TURN/UDP，以及经反向代理或原生 TLS 提供的 HTTPS/WSS。
- **Rust 运行时**采用 Tokio 和 Axum。单机运行无需 Go 运行时、Redis 或数据库。

## 与官方 Go 服务端的兼容性

我们持续跟进上游的命令行、配置、SDK 信令、服务端 API、媒体转发和集群协议变化。每轮对照都固定 Go 版本和 Rust 构建，便于复现。迁移前请核对报告覆盖的版本和场景。

| 范围 | 证据与现状 |
| --- | --- |
| CLI 和配置 | 已发布的对照结果只覆盖当时测试的选项。迁移前请用两端的 `help-verbose` 核对实际参数。 |
| SDK 和媒体 | 已验证指定的信令、媒体、数据和恢复场景。迁移前请核对所需配置。 |
| 网络恢复 | 已公开的隔离 IPv4 NAT 对照中，Go 通过 4/4，Rust 通过 3/4。Rust 首轮单 PC 入房超时，后续两次复测通过。 |
| 完整兼容 | 完整兼容仍在验证中，验收范围包括 Go 与 Rust 混合集群。 |
| 视频稳定性 | 目标是同等硬件上的视频流更稳定。现有恢复实验尚未测得整体稳定性优势。 |

查看[对照方法和结果](https://livekit-rs.com/zh-hans/compatibility/)及[机器可读证据](https://livekit-rs.com/evidence/nat-recovery-2026-11-11.json)。

### 服务端 API 方法覆盖

| 服务 | 官方 API | Rust 已覆盖 |
| --- | ---: | ---: |
| RoomService | 14 | 14 |
| AgentDispatchService | 3 | 3 |
| Egress | 10 | 10 |
| Ingress | 4 | 4 |
| SIP | 19 | 19 |
| **合计** | **50** | **50** |

按官方开源 LiveKit Server 注册的 Twirp 方法统计。Rust 为全部 50 个方法提供了处理入口。其中，官方开源版对 `ForwardParticipant`、`MoveParticipant` 和 3 个 SIP 敏感输入方法返回未实现，Rust 保留相同行为。媒体和集群行为另行验收。

## 本地验证

```sh
cargo test --locked --workspace
python3 scripts/check-protocol-schema.py
LIVEKIT_OFFICIAL_BIN=/absolute/path/to/official/livekit-server \
  cargo test --locked -p lk-config --test official_cli -- --ignored
```

许可条款见 [LICENSE](LICENSE)，第三方声明见 [NOTICE](NOTICE)。
