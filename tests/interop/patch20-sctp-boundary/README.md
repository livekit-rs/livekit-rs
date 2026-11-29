# patch20-sctp-boundary — launched-binary + original-browser-SDK SCTP boundary harness

Task C112-a. Purpose: decide, at the runtime boundary a real client sees (launched
server binary + pinned upstream `livekit-client` in headless Chromium), whether
retiring vendored str0m patch #20 (`data-track-writer-budget.patch`, register row #20)
behind the released public API `RtcConfig::set_sctp_max_buffered_amount` changed
observable data-channel behaviour, and whether the Rust product-layer admission still
decides. C111-b proved the same claim at unit/component tier only
(`livekit-docs/server/evidence/2026-11-29/spec0077-c111-b-patch20-retirement/`); this
directory is that missing tier.

## What is under test

* Retirement site: `crates/rtc-media/src/engine.rs:362`
  `.set_sctp_max_buffered_amount(usize::MAX)` — removes str0m's 128 KiB
  (`DEFAULT_MAX_BUFFERED_AMOUNT = 128 * 1024`) session-wide send budget on the server's
  outbound association.
* Load-bearing product admission (must still decide after the retirement):
  * `crates/rtc-media/src/ordinary_data_writer.rs:96` `Writer::begin(buffered)` →
    `Err(Dropped::MaxBuffered)` only when `slow_threshold == 0 && max_buffered > 0`
    (`rtc.data_channel_max_buffered_amount`).
  * `crates/rtc-media/src/data_track_writer.rs:119` `DataTrackWriter::admit(buffered)` →
    `Admission::HighBuffered` (target latency `datachannel_data_track_target_latency`,
    floor `MINIMUM_BUFFERED = 8192`).
  * `rtc.datachannel_slow_threshold > 0` switches the ordinary writer to the blocking
    variant (`set_deadline`/`lock_raw`, 50 ms write timeout).

## Arms

* **A** — two concurrent producers on one peer connection: server-originated
  `RoomService/SendData` (reliable) through the ordinary writer (`_reliable`) plus a
  browser `publishDataTrack` + `tryPush` burst through the DataTrack relay
  (`_data_track`), overlapping in time. Aggregate pressure on the same SCTP
  association. Proves: same PC, interleaving (`api_between_dt`), per-channel receipts.
* **B** — oversized payloads and a burst past the retired 128 KiB budget:
  per-message boundary `16384 / 63992 / 64000 / 64001 / 65536 / 131073` (the SDK refuses
  its own >64 000-byte data packets client-side, so a "128 KiB burst" is necessarily an
  aggregate, never one message), then a 40 × 63 000 B unawaited `publishData` burst, the
  same bytes awaited, a 128 × 32 768 B server-originated burst (4.19 MB, no client cap),
  and DataTrack bursts both sequentially and concurrently, at chunk sizes above the SDK's
  16 000-byte data-track chunk. Records admitted / delayed / refused with the exact SDK
  error name and message, raw `RTCTrackEvent`-level counts versus SDK-visible frames.
* **C** — close/disconnect while writes are queued: `C1` publisher `disconnect()` with
  30 × 63 000 B ordinary writes queued, `C2` graceful subscriber disconnect plus an abrupt
  subscriber page close mid server burst, `C3` publisher disconnect while DataTrack frames
  are queued. Records peer receipt, writer-future resolution, `bufferedAmount` drain,
  server RSS and liveness, and a fresh subscriber afterwards.

Every arm is measured on the same fixture, same config file, same pinned SDK and same
room schedule — **only `SERVER_BIN` changes** (`target/release/livekit-server` vs
`/tmp/c99-build/livekit-server-go`, Go being the differential reference).

## Configurations

`config-base.yaml` (product caps open: `data_channel_max_buffered_amount: 0`,
`datachannel_slow_threshold: 0`), `config-cap128.yaml` (`131072`),
`config-cap1m.yaml` (`1048576`), `config-slow1m.yaml`
(`datachannel_slow_threshold: 1048576`, cap open). The cap ladder on one binary is a
launched-tier discrimination of the *product-layer per-channel* cap; it is **not** a
substitute for the retired vendor's session-wide aggregate budget and not a config-line
mutant. Loopback only; each file owns a distinct port triple so runs never overlap.

## Running

```sh
SERVER_BIN=/abs/path/to/livekit-server SERVER_KIND=rust \
  CONFIG=base LEGS=A,B,C OUT_DIR=/tmp/c112a/out \
  node tests/interop/patch20-sctp-boundary/run.mjs
```

`SERVER_BIN` has deliberately no default: `target/debug/livecloud` on the development host
is the C111-a ablated arm (`959ddfc9…`), not a candidate. The runner records `sha256` of
binary, config and every SDK artefact **before** it launches anything, refuses to start on
a busy port, writes a `RUNNING` receipt before the first leg, scans the child log for
`address already in use`/panics/drop markers, re-hashes the binaries after the legs, and
tears down only the PID it spawned, waiting for the ports to close.

Dependencies live in `tests/interop/node_modules` (`livekit-client` 2.23.0,
`@livekit/protocol` 1.52.1, `livekit-server-sdk` 2.19.2, `playwright` 1.64.1, lockfile
`e05d7e3d…`); this harness must not cause an `npm install`.

## Evidence

Raw receipts, per-leg server logs and runner logs go to `OUT_DIR` (scratch). The receipts
are the authority for any claim; a claim is only as strong as the tier it was measured at.
