## Standalone server preview

Download the archive for Linux amd64, Linux arm64, Apple Silicon macOS, or Windows amd64 from **Assets**. Check it against `SHA256SUMS`, extract it, and open a terminal inside the extracted directory. The archives are unsigned. No Rust toolchain, Go runtime, Redis or containers are required for a single local node.

**Linux / macOS**

```sh
./livekit-server --dev --bind 127.0.0.1
```

**Windows PowerShell**

```powershell
.\livekit-server.exe --dev --bind 127.0.0.1
```

Open <http://127.0.0.1:7880/> to check readiness. Connect a local SDK to `ws://127.0.0.1:7880` using a development token. Use development credentials only on a trusted local machine. Do not expose this mode publicly.

The download tag identifies the livekit-rs release. The CLI reports the upstream LiveKit Server compatibility version. See the [guides](https://livekit-rs.com/guides/) and [compatibility notes](https://livekit-rs.com/compatibility/).

## Alpha limitations

For evaluation only. Windows does not support CPU or heap sampling. The profiling flags return an error and sampling endpoints return HTTP 501. Each archive passes a native startup and HTTP readiness check. Full cross-platform interoperability and long-duration load validation are pending. Single-PC hard-stop recovery can miss reliable messages immediately after reconnection. Weak-network recovery can vary. The broader CI suite has outstanding failures, including CLI differential and browser interoperability checks.

[Report an issue](https://github.com/livekit-rs/livekit-rs/issues) with your download tag, platform, configuration and reproduction steps. Remove secrets and tokens first.
