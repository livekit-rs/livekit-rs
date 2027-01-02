# Standalone startup benchmark

This benchmark measures the resident memory of one idle server process on macOS.
It does not measure heap allocations, peak memory, or memory per participant.
The [recorded samples](startup.json) include executable SHA-256 hashes and all
six runs per implementation. The host was an Apple M1 Max running macOS 27.2.1
(arm64). Both servers used the same command-line options and no clients or Redis.

| Server | Source | Compiler | Build |
| --- | --- | --- | --- |
| livekit-rs | [a86f7f3a](https://github.com/livekit-rs/livekit-rs/commit/a86f7f3a3a4ec26a124a9d7ba1e2ae07ed319a1d) | rustc 1.99.0 | `cargo build --locked --release -p livecloud --bin livekit-server` |
| LiveKit Server v1.14.1 | [8a74bad9](https://github.com/livekit/livekit/commit/8a74bad9688b94282ffb8f511a1f6645738886d1) | Go 1.27.4 | `go build -trimpath -o /path/to/go-server ./cmd/server` |

Build each binary in its source checkout. From the Rust repository, with
ports 7880–7882 free, run the [Python 3 script](startup.py).

```sh
python3 benchmarks/startup.py ./target/release/livekit-server /path/to/go-server
```

Each pair runs sequentially, alternating which implementation starts first.
The script starts a fresh process with `--dev --bind 127.0.0.1`, polls
`GET /` locally with a 10 ms delay between attempts, and records the time
to the first HTTP 200. It reads `ps -o rss=` for that PID immediately after
the response and again five seconds later. It stops and waits for the process
before starting the next one. All completed runs count toward the median.
Divide KiB by 1024 for MiB. The percentage reduction is
`100 × (Go median − Rust median) / Go median`, using unrounded values.

The OS file cache is not reset. Readiness times include process creation,
polling and OS scheduling. Compare memory only within a matching environment.

## Before the parser change

The [baseline](startup-before.json) used Rust commit
[502cbedc](https://github.com/livekit-rs/livekit-rs/commit/502cbedced374a9e0c7fff2da21d5dc04e33075b)
and the same Go binary. The server precompiles User-Agent filters before
accepting clients. Go's regexp engine interprets `\d` and `\w` as ASCII
classes. Rust previously expanded Unicode classes throughout the filters.
Both the filter and capture stages now use Go's ranges for these classes.
The rules still compile before admission.

The Rust release build reported that rust-objcopy could not load libLLVM
to strip debug information. The benchmark used the optimized executable
as built. Background compilation on the host can affect timing.
