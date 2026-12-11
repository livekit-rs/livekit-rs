# SPEC-0077 C368-p — dedicated Prometheus listener route/method policy, launched paired Go/Rust differential

Boots each engine on identical config bytes with `prometheus.port` set, once with no credentials and
once with the `prometheus.username`/`password` pair, then replays the sealed 48-case route/method
matrix against the **metrics** port with a raw HTTP/1.1 client:

```
python3 tests/interop/prom-listener-route-policy/run-pair.py \
    --official /path/to/livekit-server --rust target/release/livecloud --output /tmp/out \
    --redis-mode isolated
```

## Redis topology

`--redis-mode isolated` (the default, and what every filed receipt in the evidence slot was measured
with) gives each of the four engine legs its own owned loopback broker on its own reserved port, torn
down with the leg. `--redis-mode shared` starts one instance before the first leg, points all four
legs at it, flushes it between legs, and keeps it running until the pair is done, so a verdict can be
re-checked without the per-leg instance as a variable. `PAIR.json` records the choice and the figures
that make it auditable: `redis_mode`, `shared_redis` (port, pid, legs, flushes,
`alive_until_teardown`) and, per leg, `legs.<side>.redis.<profile>` with the port, pid,
`shared_with`, `flushes_before_leg` and the `connected_clients` start/end/peak plus
`connections_opened`. In shared mode the four config files are byte-identical across engines, so
`config_identical_bytes` is true there rather than only `config_identical_modulo_redis_port`.

## What is being graded

The baseline mounts `promhttp.Handler()` as the entire `http.Server.Handler`
(`pkg/service/server.go:153-168`) — no `http.ServeMux` on that listener. So no path is unroutable and
no method is refused, and `OPTIONS *` is answered by `net/http` itself ahead of the auth wrapper.
A candidate that routes `GET /metrics` and nothing else answers 404 for `/`, for a proxy-forwarded
prefix, for a trailing slash, and 405 for POST/HEAD/OPTIONS — i.e. a scrape config with
`metrics_path: /` or an uptime probe that issues HEAD silently loses its target after migration.

Raw sockets rather than `urllib` because the matrix declares a method no Python client will emit
(`OWNED`) and one it will treat as a tunnel (`CONNECT`), and because the `OPTIONS *` request-target
has to go out byte-exact.

Readiness deliberately does **not** probe the metrics port: `GET /` returning 200 is exactly the
behaviour under audit, so the pre-fix candidate would have looked like a node that never booted. The
API port carries "engine up" and a bare TCP connect carries "metrics listener bound".

## Verdict buckets

`PAIR.json` grades each of the 48 ids in one of two scopes and splits divergences into three buckets so
that a routing claim is never padded by a codec difference, and never quietly absolved of one:

| bucket | meaning |
|---|---|
| `route_diff_cases` | routing-scope ids (`path-*`, `method-*`, `unauthorized-*`, `options-star*`) whose routing axes disagree — status, whether a body came back, `WWW-Authenticate`, `Allow`, handshake. This is the claim; the script exits 1 unless it is empty. |
| `framing_open_cases` | routing axes the HTTP/1 codec decides, not the routing table. One case/axis pair (`method-connect` × `body_read`, see `FRAMING_AXES`) with its mechanism recorded. |
| `cross_scope_route_axes` / `representation_only_cases` | the 28 negotiation ids: `Accept` / `Accept-Encoding` / `name[]` filtering, `Content-Type`, exposition bytes, chunked-vs-`Content-Length` framing. Measured and counted, out of scope for this round (SPEC-0055). |

Both the oracle identity (`GO_ORACLE_SHA256`) and the case fixture digest (`CASES_SHA256`) are
enforced before a single request goes out, and a leg that measured fewer rows than the matrix is
reported as `INCOMPLETE` with exit 2 rather than as an absence of diffs.

Body bytes are masked in the comparison: the sealed oracle ran its own fixture registry, so equality
of exposition bytes is not what this harness claims.

## Related

- Sealed matrix: `livekit-docs/server/evidence/2026-10-28/metrics-listener-source96-actual/`
- Round writeup with the red/green receipts: `livekit-docs/server/evidence/2026-12-11/spec0077-368p-prom-listener-route-policy/`
- In-process router legs: `crates/livecloud/src/metrics_route_tests.rs` (drives the real router through
  `tower::ServiceExt::oneshot`, no socket, so no encoder — framing is asserted here, bytes are not)
