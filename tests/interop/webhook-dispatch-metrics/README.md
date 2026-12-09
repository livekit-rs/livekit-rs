# Webhook dispatch metrics on the real production path

One question in two halves: does the Rust node export the same `livekit_webhook_*`
Prometheus families as the pinned Go node, and does it *increment* them at the same
moments — including the moments where Go deliberately does not?

- `run-paired.py` starts one fresh Go reference and one fresh Rust candidate per
  profile from a YAML whose only per-side difference is the four ports, waits for HTTP
  readiness, scrapes `/metrics` from each side's own `prometheus.port` listener twice
  (idle before any client connects, final once both queues drain), drives
  `run-joins.mjs` against both, then SIGINTs both and requires `exit == 0` from each.
- `run-joins.mjs` is the trigger: authenticated raw `/rtc` WebSocket signaling
  joins/closes (hand-rolled HS256 JWT, no SDK, no media). Room names carry a
  `…-go`/`…-rust` suffix because one sink serves both servers and must attribute each
  POST.
- The sink is the harness's own threaded HTTP server: `POST /mode?status=&delay=` sets
  the reply status and hold time and clears the log, `POST /hook` records event,
  bearer-JWT presence and side **before** the hold (so a blocked worker is
  distinguishable from a finished one).

## Usage

```sh
/usr/bin/python3 -I tests/interop/webhook-dispatch-metrics/run-paired.py \
    --go /abs/livekit-server --rust target/release/livecloud \
    --output /tmp/c368b-leaf --self-test
```

Stdlib-only Python (this host's `python3` has no PyYAML, so the config is emitted as
block literal), `node` for the join driver. Sink 18370; profile *i* takes HTTP
18371+4·i and 18372+4·i (Go) and 18373+4·i / 18374+4·i (Rust), with `rtc.tcp_port`
= HTTP+200 and `rtc.udp_port` = HTTP+400. The harness refuses an occupied port set. A
failed profile is retained in `execution.json` and the runner exits non-zero — never
reported as partial.

## The emission points being matched

`protocol webhook/stats.go:31-66` defines exactly two families with const labels
`{node_id,node_type}`: the `livekit_webhook_dispatch_total` CounterVec on
`{status,reason}` and the `livekit_webhook_queue_length` Histogram with buckets
`[1,2,3,4,5,10,20,40,80]`. Where they are touched in server v1.13.10:

- `webhook/resource_url_notifier.go:250-275`: an enqueue that returns an error takes
  `IncDispatchDrop(err.Error())` and **no** length observation; the success branch
  alone calls `RecordQueueLength(qLen)` (`:274`).
- `webhook/resource_queue.go:80-99`: `EnqueueAt` rejects when `items.Len() >= MaxDepth`
  and otherwise returns the **post-push** `items.Len()`, so an idle queue that accepts
  one event records length 1, and a rejection records nothing at all.
- `webhook/resource_url_notifier.go:305-308`: `queueDuration > Config.MaxAge` at pop
  time is `drop`/`age` before any HTTP request is made; `:338`/`:341` are one
  `failure`/`success` per `Process`, i.e. per event after the whole retry budget.
- `webhook/resource_url_notifier.go:361-394`: `send` returns `(res, nil)` for **any**
  received status, so a 404 from the endpoint is a `success`; only a transport error
  or an exhausted retry budget yields `(nil, err)` → `failure`.
- go-retryablehttp v0.7.8 `NewClient()` sets `RetryMax = 4` with 1 s·2ⁿ backoff capped
  at 30 s, so a 500 endpoint sees exactly five POSTs per event before one `failure`.
- Four early returns emit **nothing**: filter-not-allowed (`:193`), notifier closed
  (`:197`), more than one extra webhook URL (`:218`), missing key (`:232`). `Stop(true)`
  abandons a backlog silently.

## Profiles

| profile | sink | `webhook.resource_url_notifier` | event plan | what it pins |
|---|---|---|---|---|
| `baseline` | 200, no hold | defaults | `simple` | `success`/`""` and one depth-1 observation per dispatch |
| `notfound` | 404, no hold | defaults | `simple` | a non-retryable status is still `success` |
| `exhaust` | 500, no hold | defaults | `simple` | 5 POSTs per event, then one `failure` and no `success` |
| `backlog-age` | 200, 3 s hold | `max_age: 1500ms`, `max_depth: 200` | `synced` | depths above 1 really occur (`sum > count`), then `drop`/`age` |
| `depth-full` | 200, 3 s hold | `max_age: 30s`, `max_depth: 1` | `synced` | `drop`/`queue is full` **and** `sum == count`: a rejected enqueue records no length |

`synced` keeps the first client connected until the sink has the first POST — proof the
worker dequeued it and is blocked — then joins/closes three more, and closes the first
client last so its event stays out of the blocked window.

## Judgement

Six legs, each run against **both** sides so every claim about Go's exposition is
checked against Go's own bytes rather than assumed:

- `leg_format`: `# HELP`/`# TYPE` lines for both families, the exact `le` order, the
  label order (`node_id,node_type,reason,status` / `node_id,node_type,le`), and `sum`
  before `count`.
- `leg_idle`: a fresh node exposes the zeroed histogram and **no** dispatch child, and
  the two sides' idle blocks are equal.
- `leg_equal`: the node-id-normalized final blocks are equal per profile.
- `leg_balance`: `count == success + failure + age`, buckets non-decreasing,
  `+Inf == count`, `count >= 1` (so the leg cannot pass vacuously).
- `leg_children`: no zero-valued CounterVec child, i.e. no pre-created label
  combination that was never observed.
- `leg_sink`: sink POST count vs the dispatch series implied by the profile's retry
  rule, JWT present on every POST, the profile's `absent` series really absent and its
  `require` series present, and the two servers having dispatched the same multiset of
  event **kinds** (room names differ per side by construction, so only kinds are
  compared).

Then independent controls prove the profiles exercised what they claim: `sum > count`
and an `age` drop in `backlog-age`, `sum == count` and a `queue is full` drop in
`depth-full`, `posts == 5 × count` in `exhaust`, `posts == count` in `baseline`.

`--self-test` re-runs the legs against seven planted degradations of the *Rust* text
(Go untouched) and requires each named guard to trip: `dispatch-label-order`,
`sum-after-count`, `non-cumulative-buckets` (`le="1"` raised above the count so it
breaks monotonicity, not zeroed), `zero-valued-drop-series`, `histogram-family-removed`,
`dispatch-count-raised`, `idle-dispatch-series-added`.

## Result (2026-12-09)

`livekit-rs-docs/evidence/2026-12-09/spec0077-368b-webhook-dispatch-metrics/` holds the
passing run (`PASS_WEBHOOK_METRICS_PAIR`, runner/Go/Rust exits `0/0/0` per profile, all
legs green, all controls true, 7/7 mutations caught) with `execution.json`, both
configs, both server logs and both join-driver logs per profile.

Reference binary `ab7e87b649a449ba7eb600893632fdf7d009859a2f2cfc90741d597460a23ae8`
(`livekit-server version 1.13.10`), built from `references/livekit-stable` at
`e5655ac20267fa5005dccaf3f0e3bfc3ea688c07` with the host Go 1.27.4; protocol pin
`references/protocol-stable` at `9bb708c`. Rust candidate
`1961868da28dba0b0e600aba2d13b2a50fdb3e4725426d12dd1d993a596ce852`
(`livecloud version 1.13.10`).

Measured per profile, identical on both sides after node-id normalization:
`baseline` 2 × `success`, count 2, sum 2, 2 POSTs · `notfound` the same from a 404
sink · `exhaust` 3 × `failure`, 15 POSTs · `backlog-age` 1 × `success` + 4 ×
`drop{age}`, count 5, sum 11, buckets `[2,3,4,5,5,5,5,5,5,5]` · `depth-full` 2 ×
`success` + 3 × `drop{queue is full}`, count 2, sum 2. Server logs are empty: the
config sets `logging.level: error` and nothing errored.

## Not covered

- `drop`/`queue is closed` is asserted *absent* in every profile but never produced
  live — it needs an enqueue racing `Stop`, so it is carried by the unit tests
  (`a_closed_notifier_drops_without_any_series` covers the `errClosed` early return
  that emits no series at all).
- The webhook-driven `WebhookInfo` analytics event, `num_participants` treatment of
  dependent/hidden participants, the recorder/egress track-permission exemption at
  `pkg/rtc/room.go:2207-2211`, egress/ingress execution, media/RTP, TLS, non-loopback
  binding, `ForceIPv4`, and `webhook.filter_params` narrowing (default filter only).
- Retry *timing* is not measured — only the attempt count that follows from it, so a
  backoff implementation with different waits but the same `RetryMax` passes.
- Which events age out is timing-dependent, so the profiles assert the multiset of
  `(status, reason)` counts, not which event carried which verdict; the `room_finished`
  event appears in the slower profiles and not in the fast ones for exactly that
  reason.
