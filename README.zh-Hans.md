# livekit-rs

[English](README.md) · [官方网站](https://livekit-rs.com/zh-hans/) · [使用指南](https://livekit-rs.com/zh-hans/guides/) · [兼容性](https://livekit-rs.com/zh-hans/compatibility/)

**livekit-rs 是用 Rust 编写的开源 WebRTC 服务器。** 它转发实时音频、视频和数据，持续对标官方开源 LiveKit Server，目标是在单机和集群部署中实现 100% 兼容。

**空载内存比官方 Go LiveKit Server v1.14.1 低 46.6%**。在同一台 Mac 上[各启动 10 次](benchmarks/startup.md)，就绪 5 秒后的常驻内存（RSS）中位数为 **livekit-rs 24.5 MiB，Go 45.9 MiB**。

## 快速开始

[下载 livekit-rs 1.0.0 alpha1](https://github.com/livekit-rs/livekit-rs/releases/tag/v1.0.0-alpha.1)，支持 Linux（amd64、arm64）、macOS（Apple Silicon）和 Windows（amd64）。解压后运行 `./livekit-server --dev --bind 127.0.0.1`，Windows PowerShell 下运行 `.\livekit-server.exe --dev --bind 127.0.0.1`。请先阅读 [Alpha 版限制](.github/alpha.md)。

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

## 启动内存对比

| 进程常驻内存（RSS 中位数） | livekit-rs 1.0.0 alpha1 | 官方 Go LiveKit Server v1.14.1 |
| --- | ---: | ---: |
| 首次 HTTP 200 | 24.5 MiB | 45.7 MiB |
| 就绪后空载 5 秒 | **24.5 MiB** | 45.9 MiB |

本次实测 Rust 空载常驻内存比 Go **低 46.6%**。用共享字符串索引替换大型 User-Agent 正则集合，并在启动时预热常用客户端规则后，Rust 空载中位数从 143.3 MiB 降至 24.5 MiB。

同一台 Apple M1 Max，macOS 27.2.1，优化构建，本地开发模式，两端交替各启动 10 次，无客户端和 Redis。数据仅反映空载表现。[复测方法与原始数据](benchmarks/startup.md)。

## 功能

- **WebRTC SFU** 转发音频、视频和可靠数据。已测试 Simulcast 和指定的可伸缩视频配置。
- **LiveKit 接口**覆盖已验证配置中的客户端信令、JWT 鉴权、Twirp Server API 和 Webhook。
- **单节点部署**支持 UDP 媒体、ICE/TCP、内置 TURN/UDP，以及经反向代理或原生 TLS 提供的 HTTPS/WSS。
- **Rust 运行时**采用 Tokio 和 Axum。单机运行无需 Go 运行时、Redis 或数据库。
- **媒体恢复**支持分别配置音视频 RTX 重传预算、下行 FlexFEC 编码与修复包发送，以及 VP8 多路编码选层和 VP9 时间层选择。
- **集群协同**通过 Redis 在 Go 和 Rust 节点之间路由房间，支持节点排空、滚动替换和回滚。
- **访问控制**支持令牌撤销、TURN 分配数与权限数限制，并可配置禁止 Webhook 访问私有地址。
- **Agent Worker** 支持协议 2、携带线程 ID 的任务派发、按权限签发任务令牌，以及限制每个 WebTransport 会话的并发 HTTP 流数。

## 与官方 Go 服务端的兼容性

我们持续跟进上游的命令行、配置、SDK 信令、服务端 API、媒体转发和集群协议变化。每轮对照都固定 Go 版本和 Rust 构建，便于复现。迁移前请核对报告覆盖的版本和场景。

### 性能优化回归验证

[启动基准](benchmarks/startup.md)对应的构建在全工作区通过 4,897 项，失败 0 项。默认忽略 299 项，其中 7 项已用隔离 Redis 单独补跑通过。8 组混部 SDK、4 组跨节点 RoomService、三节点滚动替换和带通话排空均通过。

**已知恢复限制**。在[房间归属节点故障测试](tests/interop/cluster-owner-fault)中，Go 和 Rust 都通过了优雅排空和双 PC 强制终止测试。单 PC 强制终止后，两端自动重连时均出现可靠消息缺失。重新入会成功，原严格恢复测试仍记为失败。

### 历史验收场景

本轮使用 Go LiveKit Server v1.14.1 和 Rust [04fbadb7](https://github.com/livekit-rs/livekit-rs/commit/04fbadb7) 对照，浏览器测试使用 LiveKit JS SDK 2.23.0。

| 范围 | 验证结果 |
| --- | --- |
| 命令行与协议 | 两端的 315 个长选项名称一致。23 份协议定义文件与上游 `74479d5d` 快照逐一匹配。 |
| [媒体恢复](tests/interop/media-recovery) | 下行 FlexFEC 修复包可恢复丢失的媒体包。在丢包条件下由订阅端显式切换画质，两端均实际解码出 1280×720 → 320×180 → 1280×720 的 VP8 屏幕共享画面。 |
| [混合集群](tests/interop/cluster-sdk) | 8 组 SDK 场景覆盖房间归属、双端解码、数据顺序与重连恢复。三节点集群从全 Go 逐台替换为全 Rust，再逐台回滚，另验证了节点排空和异常退出后的重新注册。 |
| [跨节点房间控制](tests/interop/cluster-room-api) | 4 组组合验证了经非房间承载节点更新参与者、静音、修改订阅、发送定向数据和离房清理。 |
| Agent 端点 | 两端均拒绝非法线程 ID，成功派发合法任务并签发可验签的令牌。`max_streams=1` 时第二个请求等待前一个释放资源，设为 `2` 时第二个请求可先完成。 |
| Ingress 与 SIP | 101 项 Ingress、246 项 SIP 对照的 HTTP 状态和错误码一致，覆盖连接限制、Ingress 状态缺失、号码规范化及 IP/CIDR 校验。 |
| [自动录制](tests/interop/egress-linux) | 使用官方 Egress v1.16.0，在 Go 和 Rust 两端各完成两轮单音轨自动录制，生成的 Ogg/Opus 文件均解码出预期测试音。 |

**验收边界。** 全工作区回归通过 4,804 项，失败 0 项，默认忽略 294 项。跨轮次、跨构建补测累计 292 项独立通过，另 2 项随主测试执行。冷启动弱网恢复仍有波动。单独的 Egress 与 Webhook 对照仍有 9 项差异，涉及事件顺序、时序和动态生成的媒体字段等。部分错误文案和指标标签也有差异。以上结论仅覆盖已测场景，完整兼容性仍待验证。

此前的隔离 IPv4 NAT 对照中，Go 通过 4/4，Rust 通过 3/4。Rust 首轮单 PC 入房超时，后续两次复测通过。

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
