# Standalone startup benchmark

This benchmark measures the resident memory of one idle server process on macOS.
It does not measure heap allocations, peak memory, or memory per participant.
The [recorded samples](startup-r1.json) include executable SHA-256 hashes and all
ten runs per implementation. The host was an Apple M1 Max running macOS 27.2.1
(arm64). Both servers used the same command-line options and no clients or Redis.

| Server | Source | Compiler | Build |
| --- | --- | --- | --- |
| livekit-rs | 1.0.0 alpha1 baseline [f11d6b24](https://github.com/livekit-rs/livekit-rs/commit/f11d6b24) (local macOS build, not the CI archive) | rustc 1.99.0 | `cargo build --locked --release -p livecloud --bin livekit-server` |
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

## User-Agent rule index

The R1 server builds an Aho-Corasick index for the browser, OS and device rules
before admission. A rule without a provably required literal remains eligible.
Matching preserves source order and uses PikeVM for exact captures. The server
warms common browser and Go client patterns before admission. As before, unusual
patterns can compile on demand. Idle RSS excludes the additional memory that
diverse clients, media and subscriptions can consume.

The [previous six-pair run](startup.json) measured 143.3 MiB idle on
[a86f7f3a](https://github.com/livekit-rs/livekit-rs/commit/a86f7f3a3a4ec26a124a9d7ba1e2ae07ed319a1d).
All three macOS measurements used the same Go executable.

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

## First call after startup

With the locked dependencies in tests/interop and Chromium available, run
`node benchmarks/first-join.mjs /absolute/path/to/livekit-server` for each
executable. The [samples](first-join.json) are from ten fresh server processes
per implementation on the same Mac. Each process served two consecutive
rooms, each using two new browser contexts, single PC and livekit-client
2.23.0. Time starts just before both clients connect. The audio milestone
requires both clients to publish. One then publishes VP8. First frame is
measured at the other client's video frame callback, including audio setup.

| Median elapsed time (ms) | Rust first | Rust second | Go first | Go second |
| --- | ---: | ---: | ---: | ---: |
| Both audio publications | 323 | 275 | 413 | 345 |
| First remote video frame | 520 | 459 | 761 | 712 |

Both first calls were slower than the second. These exploratory runs had
concurrent build and SDK activity and ran Rust before Go. They check that
cold calls work with the new parser. They cannot isolate a parser latency
delta or establish a production latency advantage.

To isolate parser work from WebRTC setup, a separate release-mode driver called
`prepare_user_agent_parser()` before timing the first `labels()` lookup in
each fresh process. Five alternating process pairs per client used the old
and current parser. [Input strings and timings in nanoseconds](ua-cold.json)
cover Chromium, Firefox, Safari, Android Chrome, Go HTTP and OBS. First-lookup
medians ranged from 0.013 to 0.359 ms with the index and from 1.886 to 14.852 ms
before it. This does not cover every possible User-Agent.

A separate differential check sampled every tenth line starting with line 1
of the `uas` corpus in uap-go revision `4cb30e998c4c` and five additional
inputs. Browser, OS, their versions and device labels agreed on 10,005 inputs
across the previous parser, the indexed parser and the Go server's customized
uap-go rules.
