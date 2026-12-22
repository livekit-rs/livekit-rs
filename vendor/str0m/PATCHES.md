# Local patch: frame custom-extension metadata

Upstream: str0m **0.24.1**, commit
`8c4c5284cb11b1e3c82962639cda5b3e95af73e8`.
The original package identity, source files and upstream MIT/Apache license text
are retained. This is a patched copy of str0m, not a newly authored protocol stack.
`SOURCE.json` records hashes of the original files. Apply
`frame-extension-metadata.patch` to the frozen published source to reproduce the
local source changes.

The application uses a root Cargo `[patch.crates-io]` pointing here. It never
links against the ignored `references/` checkout. The patch is the explicit
metadata extension exception recorded by SPEC-0006, not a silent dependency fork.

## Why the frame API needs this extension

`Depacketized.meta` already retains all incoming packet headers, but `ext_vals()`
merged only the last header with selected values from the first. An AV1 picture
can contain multiple coded spatial frames with different dependency descriptors,
and its first packet can attach the template structure. Keeping just the merged
value loses information required for dependency-safe SVC selection.

The frame payloader also lacked a custom-extension view of the actual output
fragment boundaries. Reusing input descriptor first/last flags after codec
repacketization is incorrect.

## Exact changes

- `FrameUserExtensions` retains ordered **nonempty** custom-extension value sets
  in the existing `MediaData.ext_vals.user_values` container. There is no new
  required field in `MediaData` or application packet structures. The list is
  bounded by the existing depacketization packet limit.
- `FramePacketization { first, last }` exposes the output sample's true fragment
  boundaries to custom serializers. It is inserted only when a sample has custom
  user values. Plain media remains on its original path.
- The two types are publicly re-exported and `UserExtensionValues::is_empty()`
  supports the conditional behavior.
- Focused internal regressions verify retention of intermediate packet values
  and fragment-boundary context across actual packetization.

No ICE, DTLS, SRTP, codec implementation, pacing, or congestion algorithm is
changed. The existing AV1 codec packetizer/depacketizer remain upstream code.

## Regression commands

The application-level regression traverses actual public str0m frame APIs,
ICE/DTLS/SRTP, incoming per-packet custom metadata and outgoing first/middle/last
packet flags, using the existing workspace target/cache and production graph:

```sh
CARGO_INCREMENTAL=0 cargo test -p rtc-media av1_fragmented --locked
CARGO_INCREMENTAL=0 cargo test -p rtc-media av1 --locked
```

The application also performs real unmodified-LiveKit-SDK browser decoding;
internal metadata tests alone are not an AV1 interoperability claim.

The two focused private-module upstream tests are retained in this patch but are
**NOT_RUN** in this phase. The vendor package is intentionally excluded from the
application workspace; running its own original development graph would compile
additional test-only crypto/native dependencies. No passing status is inferred
for those unexecuted private tests from the application integration result.

## Independent patch: read-only BWE observations

`bwe-observations.patch` applies after the frame metadata patch. It adds
`Rtc::bwe().snapshot()` with raw native estimate, acknowledged throughput,
current delay/loss limiting cause, ALR state, actual matched TWCC receipt time,
latest scheduled native cluster and latest feedback-validated probe result,
including the earliest local send time actually included in the measurement.
Late feedback processing does not turn an old measurement into new proof.

`can_probe` remains a transport capability flag. Neither periodic estimates nor
cached RTT imply newly received feedback. Snapshot reads and local timeouts do
not advance `last_twcc_feedback_at`; it advances only when a real TWCC report
supplies matched send records. A BWE reset clears the observations together with
the existing estimator state. Scheduled probe rate is explicitly separate from
measured probe bitrate and must never be allocated as proven capacity.

This patch does not alter native GCC, ALR, probe scheduling, estimator arithmetic,
packet pacing or SDP. Native probe target/result debug records aid correlation
with the application's per-transport allocation log. Application allocation
policy is separately implemented and tested outside this vendor directory.

Public-API regression (production provider and actual ICE/DTLS/SRTP/TWCC):

```sh
CARGO_INCREMENTAL=0 cargo test --release --locked -p rtc-media --test bwe_snapshot
```

The bootstrap test checks absent feedback before receiving any peer data. The
connected test checks positive feedback/probe observations, then isolates the
sender for longer than the application's stale interval and verifies local
periodic processing cannot create fresh feedback. Reset must clear stale proof.
Upstream license and attribution remain unchanged. The intended exit is an
upstream observation API providing equivalent receipt/probe/cause semantics,
after which this observation patch can be removed independently of the AV1 patch.

The batch quality is explicitly an instantaneous batch observation. It is not a
rolling loss window or a counter of every report since the consumer's previous
poll. Consumers sampling snapshots infrequently must not infer that an unseen
batch had no loss. The application retains its separately tested real-feedback
RTCP-window safety policy; this additional batch record is diagnostic.
Empty batches do not replace the latest record; reset clears it. The public API
regressions additionally cover matching receipt/quality timestamps, lossless
real-link counts, retained quality during silence, reset and empty/partial/
all-lost loss-fraction arithmetic.

## Independent algorithm integration patch: classic GoogCC ALR / ACK exit

Apply `googcc-alr-ack.patch` **after** `bwe-observations.patch`. This patch is
separate from the read-only observations and changes exactly these integration
semantics:

- Every actually sent tracked RTP payload, including native padding and probe
  packets, is charged to the existing ALR budget. No desired rate or requested
  padding amount is charged before transmission. Existing payload-byte units
  are preserved; this is not a claim of bit-exact Google wire accounting.
- On actual feedback, a transition from previously observed ALR to non-ALR arms
  the ACK estimator with that feedback's local time. Empty feedback cannot arm
  it. Acknowledgments for packets sent before or at that time cannot trigger it.
- The first acknowledged packet sent **after** the exit raises the existing
  Bayesian variance by 200 exactly once. It never assigns an estimate to an
  application request, scheduled probe or guessed capacity. A later distinct
  ALR exit may arm another adaptation.

The source is Google WebRTC classic GoogCC at fixed commit
`202acee882062f7ca632472e4810f25938828f6a`, especially
`acknowledged_bitrate_estimator.cc`, `bitrate_estimator.cc`,
`goog_cc_network_control.cc` and the traced RTP sent-packet path. Original BSD
attribution and patent grant are retained in `GOOGLE-WEBRTC-LICENSE` and
`GOOGLE-WEBRTC-PATENTS`. The source lock and reference clone are documented in
`SOURCE.json`; no C++ code is linked into production.

Current Google defaults to `RobustThroughputEstimator`. This patch completes
only the classic ALR-exit wiring missing from str0m's existing Bayesian path; it
is not a port of the current default robust algorithm. The estimator windows,
Bayesian formula, native GCC, probe arithmetic, pacing rates and network/browser
acceptance thresholds otherwise remain unchanged.

The application public test exchanges real ICE/DTLS/SRTP/TWCC, establishes an
actual audio-only ALR period, then proves **native transmitted padding** can end
ALR and reach the ACK gate before video starts, followed by actual VP8 frame
receipt. Direct source tests compile the exact vendored ACK module using the
same `str0m-proto` unit types; they exercise queued pre-exit feedback, strict
send-time ordering, exactly-once variance adaptation, a later independent exit
and the original estimator window vectors without enabling upstream dev crypto:

```sh
CARGO_INCREMENTAL=0 cargo test --release --locked -p rtc-media --test native_ack_source --test bwe_snapshot
```

`ack_fast_rate_changes` is a read-only wiring counter, not probe success or proof
of increased capacity. End-to-end congestion baseline, pause and recovery remain
separate unchanged browser gates. The intended patch exit is an upstream release
with equivalent classical ALR integration or a separately reviewed complete
replacement of this acknowledged-throughput estimator.

## Google default robust throughput (fourth sequential patch)

Apply `googcc-robust-throughput.patch` after the three patches above. It
replaces the production Bayesian ACK estimator with a Rust port of Google's
current-default `RobustThroughputEstimator`, fixed at commit
`202acee882062f7ca632472e4810f25938828f6a`. The classic module and its five
vectors remain historical audit inputs; they no longer drive production.
`ack_fast_rate_changes` remains API compatible and is always zero on this path.
Actual transmitted RTP, including padding, still feeds native ALR accounting.
Robust ALR notifications are no-ops, matching the reference.

The port uses the default 20/500-packet, 1/5-second window, ten required
acknowledgments, one-second severe-reordering limit, batch insertion before
trimming, receive-gap correction and minimum of measured send/receive rates.
It consumes only actual TWCC acknowledgments after native deduplication. Lost
records and requested rates cannot create throughput. All relevant RTP is
TWCC-tracked, so reference `prior_unacked_data` is zero. Other field-trial
settings are outside this port. Existing GCC delay/loss, pacing and probing
formulas remain unchanged. Existing str0m nanosecond/floating-point units are
retained; Google uses microseconds/integer bps, so outputs are not bit-exact.

The original BSD license and patent grant remain in `GOOGLE-WEBRTC-LICENSE`
and `GOOGLE-WEBRTC-PATENTS`. Package metadata declares the combined obligations
as `(MIT OR Apache-2.0) AND BSD-3-Clause`; the original manifest license and
SHA-256 remain recorded separately in `SOURCE.json`. No C++ dependency is added.
All four patches reconstruct fourteen changed/new files exactly from the
published str0m 0.24.1 inputs. Source hashes and reconstruction scope are recorded
in `SOURCE.json`.

```sh
CARGO_INCREMENTAL=0 cargo test --release --locked -p rtc-media --test native_robust_source --test native_ack_source --test bwe_snapshot
CARGO_INCREMENTAL=0 cargo test --release --locked -p rtc-media --lib
```

The first command passes 13 synthetic vectors compiled from the exact production
Robust module, five historical classic vectors and four actual WebRTC API tests.
The second passes all 111 media unit/regression tests. The public tests verify
actual authenticated TWCC replay deduplication, feedback freshness, native
padding exiting audio ALR, measured robust throughput and more than fifty VP8
frames received. Synthetic vectors include measured 48 kbps audio, 4 Mbps probe
and 1.8 Mbps video steps, loss, reordering, severe clock jumps, batching and
silence. They are explicitly synthetic, not recorded browser packet replays.
Unmodified-SDK browser baseline, bounded pause and recovery remain separate
acceptance gates with their original thresholds.

## Probe timing and feedback accuracy (fifth sequential patch)

`probe-timing-accuracy.patch` applies after the default Robust ACK patch. It adds
read-only packet-train input diagnostics and aligns the explicit Google pacing
safety guards at the same fixed source commit:

- Cancel an actually transmitting train strictly more than 10 ms beyond its next
  probe deadline. Never mark an unsent queued request late by assuming it sent.
- Expire queued cluster requests older than five seconds. Match Google's
  pre-insertion `size > 5` trimming: one active and up to five pending clusters
  can remain. Every removal has an end event; draining end events cleans
  generated padding from both regular RTX and fallback probe sources, preserving
  media, retransmissions, packet cache and SRTP sequence continuity.
- Revalidate congestion and the current demand ceiling before dispatching the
  next element of a deferred controller vector. This adapter returns one config
  per timeout rather than Google's whole vector, so conditions can change before
  the next element dispatches. The controller vector itself contains at most two
  configs; the separate six-entry history limit applies at the pacer queue.
- Generate server TWCC arrival deltas by rounding against the previously encoded
  timestamp and advancing by the encoded delta. This retains sub-tick remainder,
  handles negative reordered arrivals and checks signed tick/Instant bounds.

Primary sources and hashes are recorded in `SOURCE.json`. The original BSD
notice and patent grant already retained for the preceding Google ports also
cover these adaptations. Five sequential patches reconstruct 21 source/manifest
files exactly from the published str0m 0.24.1 inputs.

The direct-source `native_probe_source` target compiles the actual identifier,
clock, cluster and controller modules and their vectors. The separate
`native_twcc_time_source` compiles the actual production quantizer. Private
pacer/stream tests remain distinct from these harnesses; they must not be called
executed merely because the direct-source targets pass. Actual public WebRTC
regressions and unchanged browser acceptance are separate recorded gates.

The diagnostics expose achieved short-train send/receive rates; they do not turn
a short train into sustained path capacity. The late guard fixes a confirmed
reference protection gap, not a proven explanation of a historical 18.3312 Mbps
sample. Server-generated TWCC quantization fixes uplink feedback and cannot
explain Chrome-generated downlink TWCC samples. No physical-link constant,
requested-rate capacity assignment or weaker browser assertion is introduced.

## Bounded sustained validation (sixth sequential patch)

`bounded-sustained-validation.patch` applies after the timing patch. This is an
original server validation extension, not a modification of Google's short-probe
estimator or a claim that a requested rate is measured capacity. The triggering
failure is preserved in `accuracy-candidate-native-grants.json`: legitimate
short trains around 400 kbps temporarily granted 210/232 kbps budgets on a path
refilling at 120 kbps per client. The original allocation-horizon gate rejected
the combined budgets; its threshold remains unchanged.

The new `Bwe::start_validation(target, now)` returns an identity only for a ready
transport and permitted congestion state. Only one validation runs at a time;
repeating the request cannot renew its immutable three-second deadline. A
separate `Validation` cluster reuses the native media-plus-padding pacer at the
required target, with no extra factor of two. Ordinary probe dispatch pauses
while preserving its controller state. The virtual packet deadline retains at
most two milliseconds of pacing credit, independently of padding-request burst
spacing. A 50 ms or one-second scheduling stall cannot replay the entire elapsed
budget. Cancellation removes only validation/probe padding, preserving queued
media, real retransmissions and SRTP sequence state. Reset clears old probe
queues before starting a new estimator.

Actual protected RTP datagram sizes from `protected.len()` drive validation
pacing and measurement. They include RTP/SRTP overhead, exclude unknown
IP/UDP/TURN overhead and therefore represent a wire lower bound. Existing
Google short probes and GCC keep their original payload-byte accounting. Unique
matching TWCC records from this request are accumulated over separate local-send
and remote-receive clocks. The last sent and first received packet are excluded
from the corresponding numerators. No receive gap is removed. Both actual spans
must cover at least one second; their minimum raw rate must meet the requested
target. Matching reported loss rejects the train before the batch can publish a
pass. Historical loss-controller state does not count as new matching loss.
Timeouts and duplicate/old feedback cannot manufacture evidence or extend a
request. A pass describes the observed window and does not guarantee future
packets or loss-free in-flight traffic.

`last_validation` is read-only and retains terminal outcomes. Each terminal
transition logs its identity, actual counts/bytes/spans and measured rate once,
without media payload or credentials. The state bounds duplicate tracking at
8192 records and fails closed if exceeded; high-rate profiles with very small
packets require separate coverage. Pacing vectors at 20 Mbps do not imply that
all 20 Mbps end-to-end validation profiles were accepted.

Verification targets include `native_validation_source` for the exact production
state machine, `native_probe_source` for actual pacing/queue/controller timing,
and `bwe_validation` for real ICE/DTLS/SRTP/TWCC validation at 1/2 Mbps, fixed
deadline/reset/cancel and resumed ordinary probing. The coordinating agent owns
their execution and unchanged browser accuracy/recovery acceptance. Six patches
reconstruct 23 source/manifest files exactly from published str0m inputs;
`SOURCE.json` records each patch's independent identity and base hashes.

## Coarse-timer validation correction (seventh sequential patch)

`validation-pacing-correction.patch` applies after the unchanged sixth patch.
The sixth patch remains the identity of the failed 2 Mbps actual-WebRTC input;
this correction records a separate hypothesis and implementation. Its observed
failure sent 2329 packets / 499744 protected bytes over 2.328 seconds, yielding
1.717333 Mbps without loss: roughly 1000 packets per second under the original
one-millisecond outer driver. The native pacer formerly required a fresh
one-microsecond timer after every packet, making small-packet supply depend on
operating-system timer resolution.

Validation now returns an already-due packet deadline when bounded virtual
credit permits another packet. Production already drains due-now work with a
16-round limit; the actual-WebRTC helper follows that same contract while
retaining the original one-millisecond outer clock. Padding creation still has
its separate two-millisecond burst spacing. Only earned two-millisecond credit
may be drained; a scheduling stall cannot replay unlimited old debt. Ordinary
Google probe scheduling is unchanged. The sending train has an explicit
request-plus-two-second wall-clock end, leaving feedback the existing immutable
three-second deadline. Neither the one-second actual spans nor measured-rate
acceptance is weakened.

Estimator resets additionally retain the session's monotonically increasing
cluster counter. Old TWCC records survive a reset; even records sent at the
same logical instant must not match a newly allocated validation identity.
The real-WebRTC reset regression delivers old encrypted packets' feedback after
a same-instant reset and requires the new validation to remain empty/Pending.

Seven sequential patches reconstruct the same 23 source/manifest files exactly.
`SOURCE.json` records independent old/new patch hashes and the sixth-patch base
hashes. Reconstruction is verified independently of runtime test acceptance;
the coordinating agent records the actual coarse-timer, full-workspace and
unchanged official-SDK browser results.

## Irregular-wake scheduling credit (eighth sequential patch)

`validation-scheduling-credit.patch` preserves all first-seven patch identities.
The seventh patch's one-millisecond-driver success did not establish production
scheduler tolerance: official-SDK recovery failed with five full, zero-loss
validation windows achieving 95.71–99.40% of the required send/receive rate.
A deterministic actual-protocol regression with mixed Opus and irregular 2–10 ms
wakes reproduced 300000 bps requested versus 214276.799 bps measured before the
unchanged three-second deadline. The failed input and log hashes remain recorded.

The validation packet ledger now retains up to the existing native 10 ms maximum
probe scheduling delay, separately from the two-millisecond minimum padding
creation interval. When all real queues (including media and retransmissions)
are empty, a padding request covers earned ledger deficit (capped at 10 ms) plus
one future creation interval. Queued bytes are supply, not sending permission:
paced validation packets must still satisfy that same virtual deadline.
Existing unpaced audio can bypass packet admission, but its actual protected
bytes still advance the ledger and reduce padding permission. For validation
packets admitted by the probe deadline over interval T, the bound is
target*(T+10ms) plus one actual packet; this is not a bound on arbitrary
unpaced media bursts. Long stalls discard older debt, and the driver's 16-round fairness
limit remains unchanged. This changes scheduling allowance, not the target
bandwidth or required measured proof. Ordinary Google short probes are unchanged.

New coverage includes fixed 5/10 ms and irregular wakes, pure padding and mixed
Opus, at 300/600 kbps and 2 Mbps, with the same actual one-second spans, measured
rate requirement and fixed three-second feedback deadline. Source vectors check
padding supply without implicit send authorization and interval envelopes across
50 ms/one-second stalls. Source reconstruction is a distinct gate; the coordinating
agent records runtime and original official-SDK acceptance separately.

## Product low-latency normal-media pacing (eleventh sequential patch)

`normal-media-low-latency-pacing.patch` changes the normal-media scheduling
interval from40ms to5ms. This is an original product policy, not a missing
upstream correction: Google's pinned202acee `PacerConfig::kDefaultTimeInterval`
is40ms. Its5ms padding duration is a different setting. The production rate
factor remains1.1; debt/queue policies, short-probe timing, sustained validation
proof, byte accounting and SDK acceptance remain unchanged.

The workspace `native_pacer_source` target directly includes the actual pacer
module tree and its original private tests, using only an already-locked dev RNG
and diagnostic/time/type adapters. The new deterministic scenario drives real
queued-packet timestamps and actual native `register_send` at1ms with the same
16-round work limit. It models1200B payload+24B RTP/extensions+16B SRTP+28B
IPv4/UDP, a4Mbps4500B bucket,5ms flush at phases0/4ms, an84KB keyframe-sized
queue and7.2KB interframe-sized queues every33.333ms. It is explicitly a
synthetic wire model, not actual SRTP, decoding or browser evidence.

The40ms red run actually sent424 packets/508800 payload bytes and forwarded424;
modeled queue peaked at8876B/17ms, with262ms maximum media queue age. The new
latency subscenario requires at least400KB throughput and at most5ms modeled
network delay; it supplements the unchanged official-SDK gate. Packet-envelope,
low/high-rate and unpaced-audio/fairness regressions remain separate.

The initial5ms full-source run passed37 tests and failed four old fixtures.
Their debt, queue draining, padding and probe-deadline assertions are retained.
Fixtures now drive the correct5ms debt-clearance times, preserve the2s queue
limit and explicitly test multiple future maintenance wakes before the actual
probe deadline, still within the original10ms bound. The abstract queue-unit
force-drain load scales1200to9600 to retain its old allowance under the shorter
interval; this is not a serialized network packet. The unchanged63000B burst-cap
test now uses200Mbps to exercise that cap under5ms. No failures are ignored.
All previous patch identities and failed-run evidence remain independent.

The uncommitted eleventh-patch candidate initially passed40 source tests and
failed the queue-debt fixture at99ms. Its patch remains archived separately as
`normal-pacing-pre-quantized.patch` in the dated evidence directory. Native
`str0m-proto` rounds each rate-times-duration drain to whole bytes: remaining
16B minus a58ms drain rounds14.5B to15B, leaving1B, legitimately below the
1.25B new burst allowance. The fixture now checks actual state explicitly:
95ms leaves2B at2kbps and remains blocked;103ms drains exactly2B to zero and
allows the next packet. This correction preserves production arithmetic and
all original queue-order/drain assertions. The historical failure is not
relabeled a runtime bug or a passed test.

The final native source target passed41/41 tests, and the final workspace passed
553 tests with0 failures and6 existing ignored tests. The synthetic-wire scenario
forwarded the identical424 packets/508800 payload bytes under both policies;
network delay decreased17ms to4ms, while maximum local media-queue age increased
262ms to297ms. This is a measured tradeoff in the isolated model, not proof of
improved end-to-end latency. Original-SDK browser acceptance remains independent.

## Explicit application-managed discovery (twelfth sequential patch)

`application-managed-probing.patch` adds default-enabled
`Bwe::set_automatic_probing(bool)`. A disabled policy suspends every ordinary
short-probe kind without disabling native congestion estimation, real feedback,
physical probing capability, media/RTX or explicit sustained validation. It gates
creation/deferred dispatch/timers, removes only ordinary pacer entries, reports
only their IDs for cleanup, and clears generated padding only when an active
ordinary train is removed. Active validation and unrelated completion events
survive. Repeated identical settings are no-ops; reset retains the policy and
the periodic re-enable absolute deadline.

The explicit application policy supports validating actual unmet demand directly
without requiring a preliminary short-train result. It does not itself assign
budgets, change measured-proof thresholds or feed targets into native estimates.
The read-only observation, `configured_pacing_rate()`, reads the normal-media
base pacing setting; it excludes temporary probe/queue-drain rates and is not
measured capacity.

Actual-protocol regression requirements include managed-off before the first
poll, reset32kbps, real1/2Mbps sustained proofs and continued paced video. The
media test submits200 synthetic VP8 frames at the goal payload rate over4s and
requires all actual encrypted RTP frames to assemble after a1s drain, at most
10 pending frames, and protected bytes covering all submitted payload. It logs
actual raw estimates and configured normal pacing before/after media. This is
frame assembly, not successful video decoding or official-SDK acceptance.

The prior eleventh-patch browser campaign failed startup before round1 despite
passing all native source/model tests. That failure is retained separately;
the twelfth patch is a new discovery-policy counterfactual, not evidence that
real queue/delay/loss events can be ignored.

The initial twelfth candidate passed five real API cases but failed the stronger
2Mbps paced-video supply bound: actual protected proof2.01844Mbps left native
raw990kbps/normal1.0879Mbps, resulting in11 pending frames versus the unchanged
limit10. Its patch is archived independently with the failing run identity.
The corrective candidate feeds only a newly Passed real measurement into native
rate control, using **payload bytes from the identical unique TWCC packet set**,
with the same send-last/receive-first endpoint exclusions and independent clock
spans. Protected proof and payload measurement remain different units. A complete
feedback batch is processed first; current Overuse rejects proof and any current
batch loss prevents rebasing loss control. The Passed edge is consumed once,
including a blocked result, so cached proof cannot undo subsequent congestion.
Existing probe-result clamps are retained; no requested target is inserted as
measurement, ACK output is unchanged, and no supply headroom is added. Exact
vectors cover protected80kbps/payload72kbps, one-shot, loss and Overuse precedence.
This extends reconstruction to24 files, including delay/control.rs.


Twelfth corrective candidate actual verification: root full workspace84347
completed with570 passed, zero failures and six existing ignored tests across
35 suites. The original managed2Mbps case now assembles200/200 paced VP8 frames
with maximum2 pending frames (unchanged limit10), versus the retained red11.
The additional lifecycle case drives actual encrypted RTP through increasing
receive delay until nativeOveruse and an actual rate decrease both occur,
drains **every submitted precongestion frame** before negotiating inactivity,
observes1000ms genuine RTP silence, performs the existing manual32kbps reset,
and requires a new actual2Mbps proof and200/200 recovered frames/maxPending2.
This test does not claim application automatic reset or official-SDK recovery.
The initial lifecycle fixture cleared a half-sent frame through SDP inactivity;
its receiver sequence gap waited for the default30-frame reorder buffer. That
fixture failure and compiler errors remain distinct from production behavior.
Full browser acceptance remains pending; component/source tests do not replace it.


## Thirteenth patch: bounded incoming TWCC metadata

`incoming-twcc-metadata.patch` adds read-only diagnostics for server-generated
TWCC about incoming RTP. It changes no quantization, serialized report bytes,
feedback schedule, GCC, pacing, validation or admission threshold. Collection
uses explicit per-Rtc `set_incoming_twcc_observations(bool)`, defaultfalse.
Repeating a value is a no-op; disabling clears diagnostic history only, retaining
all actual receive/report progress. The flag gates receive-gap statistics and
all cloning/linear MTU-bounded reconstruction, with no diagnostic allocations
when disabled. Engine creation opts in only when application DEBUG is enabled;
collection correctness does not depend on ambient tracing callsite state.

A32-report ring retains report identity/SSRC, actual/encoded timestamp bounds,
maximum point error, real received/missing counts, build and serialization-poll
times. The last timestamp is **not** kernel/network send time. Gap and age maxima
cover the current enabled collection epoch; a lifetime maximum alone cannot date
a current stall. Each timestamp reconstruction must be within125us; a span's two
endpoint errors can sum to250us. Application correlation uses the existing
one-second periodic tick, DEBUGguarded, with transport IDs including publisher-only
transports. Native anomalies log at most once/second/registration. No payload,
SDP, tokens or credentials are captured; no extra async task is introduced.

Exact-source tests load production TWCC/header/fmt code with only surrounding
trait/type/16-bit extension glue. Opt-in off/on must produce identical actual
serialized bytes for identical inputs. Tests include100us receipt spacing, a193ms
gap, true missingseq70, duplicateseq80, flag lifecycle and historybound32. Actual
duplex ICE/DTLS/SRTP/TWCC first establishes real receipts for200ms, holds actual
RTP over193ms, then explicitly starts a fresh bounded1Mbps validation with all
original proof constraints. It reports29 feedback progressions and a measured
212ms receive gap. The earlier unanchored fixture held the first-ever RTP, which
cannot establish an interarrival gap. The earlier tracing-gated collector was
also absent under full-suite parallel execution despite successful proof; its
generated patch and actual failing-log identity remain archived. Explicit opt-in
removes that ambient logging dependency.

Root98501 actual full workspace:611 passed, zero failed, six existing ignored,
37 suites. Native report suite33/33, history2/2, real validation8/8 passed. This
instrumentation establishes observability and wire invariance, not the cause or
resolution of the fifth official-SDK campaign failure.
Root build and Clippy subsequently passed. A test-only scoped allowance for
existing upstream style warnings changed no native code or assertions; the
exact33-source-test rerun also passed. Official-SDK diagnostic acceptance
remains pending.

## 14. Actual discarded-credit measurement boundaries

`validation-credit-measurement-segments.patch` follows the first thirteen
patches. This is a project validation-design correction implementing
SPEC-0008 §5.6, not an attributed Google pacing change.

A real transmitted validation packet can cause the unchanged pacing ledger to
cancel positive old local credit. That synchronous event, with actual TWCC
sequence identity, starts a new raw measurement segment. Polling, requested
bandwidth, remote jitter, receive gaps and feedback arrival cannot create a
segment. The packet still pays exactly the existing protected-byte pacing debt;
no cancelled credit is restored and no sending rate or burst bound is raised.

The immutable request retains its full matched-feedback cumulative facts,
unique-packet set, loss, 8192-packet resource bounds, two-second sending limit
and three-second deadline. A later segment cannot pass until every actual send
in earlier segments has matching feedback; an old-segment loss fails the whole
request. A same-wake boundary also uses the real TWCC sequence so equal send
clock timestamps cannot conceal earlier packets. The current segment retains
all of its raw send/receive gaps and original endpoint byte deductions. Its
same unique packets supply both protected proof and payload-rate native input.
As before, proof does not predict unknown future loss in the current in-flight
tail. `request_totals` describes full-request matched feedback, not unacknowledged
wire traffic.

Actual red evidence retained by SHA: a 215010bps train with one 50ms local
no-drive interval measured 211885bps across its full request, despite a complete
contiguous 1.739s healthy suffix measuring 216216.216bps. The diagnostic suffix
search was never used as the production algorithm. With the actual credit-loss
boundary, the strict public API test measured 216936.660bps over 1.042s, while
the retained full-request rate remained 210130.031bps; segment count2 and actual
cancelled credit38.661ms. The target, two raw one-second minimum spans, zero
reported loss, original deadline and sending envelope remain unchanged.

Root's selected workspace run93144 passed109 tests: real validation9,
exact pacing43, exact probe40, exact validation15 and independent real network
negative cases2. New vectors cover old unresolved sends and delayed loss,
equal-clock sequence identity, old good feedback/duplicates, repeated or invalid
clipping, network gaps, insufficient rate, resource bounds and one-shot native
payload input. Root3588 subsequently completed the full workspace:623passed,0failed,6existing
ignored in38suites; Node checks passed30/30. Clippy53868 and releasebuild6034
subsequently passed; binary SHA256 is
`a7504518ce5cfff30cd3d22baf92812c084975bcf658ed9cc44344b38472d06c`.
Official SDK five-round plus accuracy acceptance remains pending; its server
uses the default info logging with diagnostic proxy tracing disabled. Source and patch SHA values are in
`SOURCE.json`; the offline reconstruction checks all25 modified native files
from the original published package and all14 sequential patches.

## 15. Matched-feedback propagation RTT observation

`matched-feedback-propagation-rtt.patch` follows the fourteen earlier patches.
The formula is adapted from fixed Google WebRTC commit
`202acee882062f7ca632472e4810f25938828f6a`,
`modules/congestion_controller/goog_cc/goog_cc_network_control.cc:425–449`.
Attribution for this adaptation: Copyright (c) 2018 The WebRTC project authors.
All Rights Reserved. The BSD-style terms and additional patent grant are
retained in `GOOGLE-WEBRTC-LICENSE` and `GOOGLE-WEBRTC-PATENTS`; the existing
combined vendored license declaration remains unchanged.

This adds an allocation-free, two-pass observation over the already-built
actual received/matched `AckedPacket` collection. Maximum feedback RTT remains
unchanged as a diagnostic. The new minimum subtracts only receiver waiting
proved by timestamps inside that same report. Remote timestamps are compared
only with other remote timestamps. Lost records do not form the maximum remote
receipt. Empty received sets and any negative/future-send candidate yield
whole-batch unknown. This explicit conservative `Duration` behavior differs
from Google's signed `TimeDelta`; no negative is clamped to zero. Unknown
waiting after the last received packet remains, especially in singleton
reports, so this is not a reconstructed pure physical RTT.

Native GCC, ACK, loss/delay algorithms, packet bytes, reporting cadence and
pacing are unchanged. Application safety consumes only the identity-matched
new field, without falling back to `max_rtt`, cached Stats RTT or zero. Existing
queue/clean fixtures explicitly populate their intended real propagation
sample; their assertions and original thresholds remain unchanged.

The old max-only application logic was actually red:107 passed,1 failed in
root's exact-source quick diagnostic. A constant20ms round trip with160ms
report span was incorrectly treated as a queue; the paired actual-return-queue
170ms sample still passed the original safety cut. The actual production
helper's six direct-source vectors subsequently passed. Formal release
workspace and real encrypted-protocol tests are still pending at this
checkpoint, as are Clippy, release build and official SDK acceptance. The
public encrypted test uses the unchanged real50ms reporting cadence, actual
RTP/SRTCP and forward10ms/return10ms versus160ms queues; it does not fabricate
one160ms report by merely withholding output polling.

Root76480 subsequently completed the formal release workspace:648passed,
0failed,6originalignored across39suites. The actual encrypted test observed
12normal-return reports with minimum propagation20ms and9delayed-return reports
with minimum170ms; receiver report waiting remained visible in maximum RTT.
The new controller negative and genuine queue positive also passed. Dependency
graph, cargo-deny and15patch/26file reconstruction checks passed. Clippy is
running; release binary and official SDK acceptance remain pending. B0 is not
accepted or frozen on these native/component results alone.

The same frozen candidate subsequently passed Clippy, the release build,
explicit OpenSSL expanded/handshake checks and official-CLI opt-in execution.
Their actual log hashes and scope are in SOURCE.json. Release SHA256 is
`5c605c0400147b979204d18e546a602dc0e5b1624dbc09c06d10688dd4eaf752`.
The original info-logging five-round SDK plus accuracy campaign is running;
these component/check successes do not establish SDK acceptance or freeze B0.

## 16. Explicit validation proof floor and pacing experiment

`validation-proof-floor-and-pacing.patch` applies after patch15, without
rewriting any preceding patch or failure checkpoint. This is a new, explicitly
opted-in product experiment, not a claimed Google algorithm correction.
`start_validation(P, now)` retains its original P pacing and segment-only proof
qualification. `start_validation_with_pacing(P, Q, now)` rejects invalid,
nonfinite or unrepresentable values before allocating an identity or changing
an active request, and requires `0 < P <= Q <= 1.2P`.

The existing protected-byte ledger uses Q, never an added Q on top of media.
The original10ms credit envelope,2s wall-clock sending cap,3s immutable request
deadline,8192 packet bound, actual request-wide loss handling and unresolved
old-sent closure remain. Current overuse and same-batch loss take precedence.
There is no change to ordinary Google probe math, GCC, loss, ACK or pacing
formulas. Current segment proof remains preferred; only the new dual request
can fall back to the complete unique matched received collection, retaining
all internal gaps and original endpoint byte deductions. Both actual send and
receive spans must be at least1s and the actual minimum rate must meet P.

`BweValidationObservation.pacing_bitrate` records Q;
`selected_proof: Option<BweValidationProof>` identifies the selected collection
as `CurrentSegment` or `WholeRequest` and retains its actual first send, two
spans, protected endpoint bytes, unique count and protected/payload rates.
Current-segment fields and cumulative request facts are not rewritten to
imitate the selected collection. Native measured-rate integration consumes
only the selected collection's independently measured payload rate once.
Neither P nor Q is inserted as an ACK or measured native rate. The application
explicitly chooses Q=1.2P, then admits at most P/actual proof/current demand/hard
cap, preserving its pre-existing P admission cap.

No existing test assertion expected value changed. The existing controller
proof fixture adds equivalent selected CurrentSegment facts and Q=P; its
original999ms negative cases mirror those invalid spans into selected facts.
New source vectors cover dual-only complete-prefix proof, insufficient actual
prefix despite Q, same-set payload, unresolved old loss, overuse, invalid
P/Q/one-ULP ratio excess, and an independent Q sender envelope. Independent
public encrypted-protocol tests are coordinated separately. Source-only
reconstruction verifies16 sequential patches against26 exact native files;
formal component and official SDK acceptance are pending at this checkpoint.

## 17. Independent RemoteBWE padding and outgoing-only TWCC gate

`independent-remote-padding.patch` applies after patch16; previous patch identities
remain unchanged. This adds an execution primitive, not another estimator and
not a change to Google's ACK/probe/pacer formulas. `DirectApi::request_padding`
requires an existing negotiated sending RTX stream, DTLS/SRTP keys, no native
BWE, a protected-byte budget512B..16MiB, rate1..100000000bps and duration(0,5s].
It returns one monotonically unique identity; busy/invalid requests cannot replace
existing work. Cancellation is identity-scoped and idempotent. One bounded status
snapshot records actual locally produced protected bytes/packets, never receipt
or validated capacity. Less than512B budget remainder is deliberately unused.

Ordinary media and requested retransmissions keep their existing NullPacer path
and priority. Only after that poll produces nothing does the executor use an
existing RTX source to generate one blank RTP-padding packet, through normal
RTP header/RTX sequence/SRTP serialization. It neither consumes queued media nor
requested RTX, uses no SSRC0 fallback, and enables no GCC to obtain padding. No
padding packet queue is retained. Each actual packet advances an independent
no-credit deadline; a stalled scheduler cannot catch up with a burst. A packet
exceeding512 protected bytes is not emitted and terminates the request; its
outgoing transport sequence is restored rather than creating a fabricated TWCC
send record. Expiry/disconnect/source loss also stop authorization.

`set_send_transport_cc(false)` independently suppresses outgoing transport
sequence insertion/registration, while leaving negotiated SDP, incoming RTP,
and receiver-side TWCC registration/feedback untouched. Default true preserves
the native path; ABS generation remains based on the negotiated mapping. This
supports the consolidated single-PC RemoteBWE boundary without globally removing
the publisher's feedback negotiation.

Nine new real encrypted-protocol public API cases and three exact-state cases
are in `crates/rtc-media/tests/remote_padding.rs`: RTX identity/actual protected
budget, missing feedback, cancellation/old identities, media survival, expiry,
source absence, no catch-up, invalid/busy and native rejection, and actual
outgoing ABS/no-TWCC with incoming TWCC retained. These are IMPLEMENTED_NOT_RUN
until the coordinator compiles and executes them. Byte-exact reconstruction of
17 patches across28 source files is source provenance only, not runtime PASS.

Repeated-NACK observation remains a separate explicit gap: existing `nacks` is
an RTCP message count. No such count is relabeled as repeated packets. Fixed
LiveKit counts after sequencer timing/count filtering and successful source
lookup; this patch does not alter native retransmission eligibility to imitate it.


Patch17 first compilation actually failed with20 missing_docs errors (exit101).
The failure log/input hashes are retained in SOURCE.json. Public variants and
fields are now documented without lint exemptions. Observation also records
`first_output_at` and `last_output_at` only from actual local datagram production;
never substitute request/deadline times. Cancel/expiry without output leaves both
absent. Ordinary media emitted during an independent request is a separate
observation gap, not silently included in these padding-only counters. The new
inherited-RtpWrite test supplies an old transport sequence and asserts both local
and actual decrypted receiver headers clear it under the outgoing gate. Revised
runtime checks remain pending the coordinator's next execution.


An actual encrypted-wire counterexample then confirmed two original metadata
assertions failed while all wire assertions passed:16/16 packets had P=true
and the negotiated RTX SSRC, but0/16 RawTx metadata headers had P=true; the
gated case had5/5 wireP/ABS and0 TWCC, but0 metadataP. The failure log and input
hashes remain in SOURCE.json. Only the new independent Blank branch now sets
`header.has_padding` before serialization, matching the P bit that the existing
padding writer already emitted. Native padding and final wire behavior are
unchanged; every original metadata and new actual-wire assertion is retained.
Full runtime verification after this correction remains pending.


## Patch18: exact installed receive SRTP authentication overhead

`receive-srtp-auth-tag.patch` adds the read-only Rtc → Session → actual SrtpContext getter. It returns None before DTLS keying material installation and returns the concrete cipher's existing constants (10 for SHA1_80,16 for eitherGCM). No ciphertext-length inference, secondary profile state, default cipher guess, or packet/crypto/GCC behavior change is introduced. The native regression protects/decrypts both padded and unpadded real RTP under all three actual profiles and checks the observed overhead.

The application consumes this per-transport fact for authenticated one-shot ingress RTP accounting; all-padded real media no longer waits indefinitely for an unpadded bootstrap packet. The fixed Go six-case byte oracle remains unchanged. Current reconstruction chain has18 patches and29 files, retaining all previous checkpoint records. Runtime and full SDK acceptance remain independent; coordinator records actual results after execution.


## Patch19: external feedback boundaries and authenticated compound admission

`external-feedback-boundaries.patch` applies after patch18; all original18
patch bytes and historical checkpoint objects remain unchanged. Current exact
reconstruction covers19 sequential patches and33 native/manifest files. This
patch captures the installed default-off actual RTP/RTCP observations, bounded
RemoteBWE packet/repeated-NACK metering, complete REMB SSRC lists, independent
padding output lifetimes, per-audio/video extension applicability and optional
authenticated whole-datagram RTCP admission hook. The estimator and source-typed
RTCP validator are application-owned Rust modules; no Go runtime/dependency or
Pion estimator is inserted into native GCC. Default hook None preserves original
native parsing, and explicit native-mode algorithm arithmetic stays unchanged.

Send observations are emitted only after actual protection/size checks and keep
RTP header/payload sizes separate from padding/SRTP overhead. The512-item/256KiB
observer makes overflow an explicit terminal history discontinuity. Receiver
estimates preserve full SSRC lists in a bounded256-report queue. Repeated NACK
counts require prior sent history and actual cache-hit/timing/count eligibility;
no RTCP-message counter is relabeled as packet loss. SDP applicability persists
per media kind through remapping and final encoded headers, preserving publisher
negotiation and configured native behavior.

The optional synchronous admission function runs after successful SRTCP
authentication/decryption and before any native handler/stat/raw/observer effect.
The application uses its locked Pion RTCP typed decoder to reject an entire
malformed compound; later valid-parsed adapter processing errors remain the
application's source-ordered callback concern, not a native rollback. The
existing internal-test-exports feature adds a connected-context SRTCP helper;
no production key material is exposed.

Root's `streams/send.rs` documentation repair is captured: primary SSRC rustdoc
remains attached to `ssrc()`, separate from the private output observer comment.
The stale historical patch18 `src/rtp/srtp.rs` hash remains visible; exact original
18-patch replay/current bytes agree, and the latest33-file table records their
true hash. No SRTP implementation is changed in patch19.

Pion interceptor0.1.49 and RTCP1.2.19 source archives and complete module-file
hashes are retained by SPEC0018. Their original2026 Pion community MIT texts
are preserved in `LICENSES/pion-interceptor-0.1.49-MIT.txt` and
`LICENSES/pion-rtcp-1.2.19-MIT.txt`; NOTICE attributes the application ports.
Source reconstruction only proves byte identity. Real source-oracle, encrypted
wire, full Cargo and original SDK mode gates remain separate actual receipts;
this documentation does not predict their outcome or close all feedback profiles.

## Aggregate PeerConnection-left-New producer retired from the vendor tree (C112-b)

`original-peer-connection-started.patch` (`ed935faf661cf82c55e5d9a9f7eb02f43dcff03f8cff10411b09852b139e6e52`,
chain position 45 of the seventy-one-patch C111 chain) is no longer applied, so the chain is
seventy patches over fifty-eight files. It added fifteen lines in five hunks of `src/lib.rs` and
nothing else: an aggregate `PeerConnection` state observer that emitted
`Event::ConnectionStarted` the first time the combined PC left `RtcState::New`, gated on being
Alive at that moment. `rtc-media` consumed it in one arm to report `MediaEvent::TransportEstablished`
earlier than DTLS, and that arm is now a caller-side decision instead of a vendor event.

Fixed LiveKit v1.13.10 has no such producer. `PCTransport.IsEstablished()` is a live pull of
`references/livekit-stable/pkg/rtc/transport.go:1466-1468` (`return t.pc.ConnectionState() !=
webrtc.PeerConnectionStateNew`), and its only production consumer in that checkout is
`participant.go:885` (`isPublisher := canPublish && p.TransportManager.IsPublisherEstablished()`),
inside `SetPermission`; `transportmanager.go:247-249` is the single wrapper in between. The
participant-visible publisher latch is set by actual publishes only - `participant.go:2457`
(`onMediaTrack`), `participant_data_track.go:137`, and the migration restore at `participant.go:1494` -
never by a transport lifecycle transition: `onPeerConnectionStateChange` (`transport.go:884-900`)
handles only `Connected` and `Failed`, and neither `onPublisherInitialConnected`
(`participant.go:2728-2742`) nor `OnFullyEstablished` (`:2764-2766`) touches `isPublisher`. So Go
answers the same question the patch existed to raise by pulling state at the decision point, which
is exactly what the application seam now does.

The replacement is three sites: `Transport::pc_start_pending` (`crates/rtc-media/src/transport.rs:155`,
initialised at `:366`) is set where a remote description is accepted - `signaling.rs:505` after
`sdp_api().accept_offer(...)` and `signaling.rs:944` on the answer path - and `engine.rs:946`
decides at delivery time with `if t.pc_start_pending && !t.established_reported && t.rtc.is_alive()`.
`is_alive()` is `state != RtcState::Closed` (`vendor/str0m/src/lib.rs:1356-1358`), so the seam is
strictly a "has this PC been given up yet" test, not a claim that ICE or DTLS succeeded. Two
directions are worth naming rather than smoothing over: Go's pull is true for `Failed` and `Closed`
too (anything but `New`), so a permission update racing a transport that left New only into
`Failed` reads established there; and `resetShortConn` (`transport.go:798-810`) zeroes the
*last*connected stamp but never `peerConnectionFirstConnectedAt` (`:827-840`), so once the boundary
is crossed it stays crossed for that `PCTransport` - which is what the one-shot
`established_reported` latch mirrors.

Removing the patch shortens the chain; it does not change the vendor tree any other way, and that
is measured. Replaying the surviving 70 patches onto `references/crates/str0m-0.24.1` produces
`src/lib.rs` = `f2d4870e5e7e320d078e77a421775ec258289c55b5eb163d50de7119d6f47b50`, which is
byte-identical to the working-tree file, and all 58 declared patched files match the vendor tree
(`replay_vs_vendor_differs: []`). Twenty-six entries declared the retired patch in their
`reconstruction.sequential_patches`; filtering it left every file union at 58 files
(`entries_whose_file_union_shrank: 0`), rewrote seven `src/lib.rs` chain-state digests (all seven
were first reproduced by replaying the entry's own declared chain - `unreproduced_records: []`),
and deleted no entry-level file list. `reconstruction_check` moves to 70 patches / 58 files with
`upstream_input_files: 257` and the input manifest `131b4880f6f3a632601f1473ae5536a03f47d62fff4222824b8ce17cda1c0224`
unchanged. The ordinals were stale in both directions before this pass: of the seventy-one entries,
forty-nine carried a claim and every one of them stated the denominator `72`, four of those were also
off by one against the chain that is actually replayed, and twenty-two carried no claim at all - so
the majority of the table was not checkable. All seventy entries now state a position derived from
the applied chain and carry the tag `(C112 re-derivation from the applied chain)`: forty-eight
renumbered, twenty-two declared for the first time, none carried over unchanged. The consistency
gate is `derive/ordinal_check.py --self-test` in the livekit-docs evidence slot
`server/evidence/2026-11-29/spec0077-c112-boundary-and-recovery-arms/`; its run on the finalized
table is filed there as `logs/ordinal_after_70_selftest.log` and reports
`chain=70 entries=70 claims=70 drift=0` with six controls each firing on the detector they name,
including the two uniqueness axes (one entry claiming two positions, two entries claiming one) that
a per-entry comparison alone cannot see.
`python3 scripts/check-str0m-reconstruction.py` exits `0` with `status: PASS` on the result, and its
JSON is filed at that slot's `logs/reconstruction_70.json`. The vendor tier is unchanged by the
removal: `CARGO_TARGET_DIR=target/vendor-str0m cargo test --locked --manifest-path
vendor/str0m/Cargo.toml --lib --no-default-features --features rust-crypto` reports
`884 passed; 1 failed; 5 ignored` on the seventy-patch tree (`logs/vendor_lib_after.log`), the same
total C111-b recorded on the seventy-one-patch tree (`logs/vendor_lib_before_c111b.log`), because the
retired blob adds no `#[test]`. `cargo test -p str0m --lib` is not a valid form here: the product
workspace excludes `vendor/*`, so it exits 101 without compiling a single test.
Eight conditions the retirement leans on were each shown to redden that same gate and then undone,
on a mirror of the vendor tree so the repository is never touched (`derive/neg_run3.py`,
`logs/neg_run3.log`): an undeclared patch file on disk, a byte-drifted patch hash, a declared patch
removed from disk, a stale `exact_files` union, replaying the pre-retirement `src/lib.rs`, a chain
that still names the deleted patch, and undeclared vendored drift - plus the baseline itself, which
passes at `b5acd282…` / 70 patches / 58 files and is byte-identical after restore
(`CONTROLS_TOTAL=8 FIRED=8`, `NEG3_OK`, `mirror_vs_repo: identical`).

Equivalence is measured per arm, in the four-arm shape the previous rounds established. The
shipped seam (`crates/rtc-media/src/regression/pc_started_public_api.rs`, seven legs) reports
`7 passed; 0 failed`; the whole `rtc-media --lib` suite on this tree reports
`677 passed; 0 failed; 43 ignored` and `rtc-core --lib` `175 passed; 0 failed; 13 ignored`. Two
arms are kept red on purpose to show the assertions are not vacuous: dropping `is_alive()` from the
gate turns the fatal-first-drain leg and the closed-before-first-drain leg red, and running the
HEAD vendor event with the HEAD application consumes the boundary anyway - one leg red - because
`Transport::drive` defers vendor events into a `VecDeque` sink (`transport.rs:628`) and can
`disconnect()` inside the same call (`:606`, `:640`, `:657`), so the event reaches the engine after
the PC was given up and a dead transport gets registered. The room tier cannot defend itself against
that: `MediaEvent::TransportEstablished` inserts into `established_transports` guarded only by
`p.has_transport(transport)` (`crates/rtc-core/src/room/media_events.rs:288-299`), a later
`TransportFailed` (`:306-317` → `transport_failed()` at `:496`) never removes the entry, and
`api_update_participant` recomputes `is_publisher` only when the permission object changes
(`crates/rtc-core/src/room/api.rs:192-226`), so a stale registration is revived by the next
`UpdateParticipant`. `crates/rtc-core/src/room/tests/established_registration.rs` holds those two
legs green.

The fixed-Go differential that licences the retirement is `logs/verdict.md` in that same livekit-docs
slot: a real
browser SDK 2.23.0 session against `livekit-server` v1.13.10 records the answer at the first drain,
the established boundary after it and the ICE path later, renegotiates the *same* peer connection for
a second track, and survives a client ICE restart without re-entering `New`; `isPublisher` flips only
at the first track publish. A second capture joined a raw signaling-only participant whose publisher
PC never left `New` and then called `UpdateParticipant` with `canPublish=true`: `isPublisher` stayed
`false` before and after, and the server log for that participant shows only `New` then `Closed`.
That is the registration outcome the seam reproduces, so the vendor event is retired rather than
reproduced byte-for-byte.

## DataTrack writer budget retired from the vendor tree (C111-b)

`data-track-writer-budget.patch` (`c6c3cd9a9bcb1c52d061117655d868efd4787bab0a763f07f39fb224e014488b`,
chain position 20 of the seventy-two-patch C109 chain) is no longer applied, so the chain is
seventy-one patches over fifty-eight files. The patch split `Channel::write` into a wrapper that
computes `self.rtc.sctp.available()` and a second public entry point
`Channel::write_with_buffer_budget(binary, buf, available)` that takes the budget from the caller.
The opt-in had no caller that opted in: at the pre-retirement
commit the two production writers pass the constant - `data_fanout.rs:312` and
`signaling.rs:1960` both handed `usize::MAX` - and every other path still went through
`Channel::write`, which forwarded the computed `available()`. A per-call
override that only ever receives "no limit" is the same behaviour as removing the session-wide cap
once at construction, and released str0m already exposes that lever:
`RtcConfig::set_sctp_max_buffered_amount` (`references/crates/str0m-0.24.1/src/config.rs:700`),
whose default is `DEFAULT_MAX_BUFFERED_AMOUNT = 128 * 1024`
(`references/crates/str0m-0.24.1/src/sctp/mod.rs:32`) and reaches the association
unmodified through `Rtc::builder()` (`references/crates/str0m-0.24.1/src/lib.rs:1263`).
`build_rtc` now calls it with
`usize::MAX` (`crates/rtc-media/src/engine.rs:362`) and `vendor/str0m/src/channel.rs` is back to
the upstream shape (`77b2f088e5aca4b59da8d67da6be5b9833914348fd39bf7e31f473bd4646a884`): the only
later patches that touch the file, current positions 23 and 26, apply on top of it unchanged, which
is what the 71-patch replay below measures. No `write_with_buffer_budget` declaration or call survives in
any `.rs`, `.patch`, `.json` or `.toml` file in the workspace; the only remaining mentions are prose in this
section naming the API that was removed.

Upstream Pion has no aggregate SCTP queue cap, so deleting str0m's fixed session cap closes a
divergence instead of opening one, and the admission that actually replaces it was already in
`rtc-media` and is untouched by this retirement: ordinary writes gate on
`ordinary_data_writer::Writer::begin(buffered)` against `rtc.data_channel_slow_threshold`,
DataTrack writes gate on `DataTrackWriter::admit(ch.buffered_amount())`, and
`rtc.data_channel_max_buffered_amount` (default `0` = unbounded) stays the only configurable
queue cap. The source policy those gates implement comes from fixed LiveKit
`datachannel_writer.go` and `bitrate.go` (Apache-2.0, retained alongside policy), which is where
it belongs: the writer, not the transport, decides whether a payload is worth queueing.

Equivalence is measured, not argued. On the final 71-patch tree
`cargo test -p rtc-media --lib -- data_track physical_sctp physical_closed_write
actual_go_ordinary_writer` reports `19 passed; 0 failed; 4 ignored`, and the full
`--lib` suite reports `670 passed; 0 failed; 43 ignored`. Dropping only the
`.set_sctp_max_buffered_amount(usize::MAX)` line from `build_rtc` - a 54-byte deletion in
`engine.rs`, vendor tree unchanged - turns the same filter red on five arms through three
distinct mechanisms: three `data_fanout.rs:329` panics on
`unreachable!("unbounded aggregate admission cannot return false")`, because at the 128 KiB
default the write really is refused and that arm is only sound while the budget is unbounded;
`data_track_latency.rs:207` `assertion left == right failed, left: 120000, right: 200000`,
because a 200 kB burst can no longer be admitted in one pass; and `data_track_latency.rs:405`
`remote advertises256KiB; local65535 must not become outbound truncation`, because a 256 kB
message exceeds the session budget outright. `engine.rs` was then restored byte-identical
(`1b883af67386b1d3a72c4955390c5b72c63403fe7e89bbc9cd70b33fcff78ad8`). So the raise is
load-bearing and the mutation-sensitive pin lives at product tier.

The vendor tier contributes two of the three receipts, not the refusal.
`python3 scripts/check-str0m-reconstruction.py` exits `0` with `status: PASS`,
`original_file_count: 257`, `exact_file_count: 58` and `SOURCE.json` `f8137a49…`; the 71-patch
replay from the pinned 0.24.1 sources differs from the vendored tree in `src/channel.rs` only,
and after the rewrite that file equals the replayed bytes. `cargo test --manifest-path
vendor/str0m/Cargo.toml --lib --no-default-features --features rust-crypto` still reports
`884 passed; 1 failed; 5 ignored`, the one failure being the documented never-green
`packet::red::test::red_sender_labels_only_wrapped_bytes_with_the_red_payload_type`, so removing
patch 20 changed no vendor verdict. The reason is countable rather than lucky: the deleted blob has
one `+++ b/` header and zero `#[test]` functions, so neither the 136-test inventory below nor the
884 `--lib` total shifts. What the vendor tree cannot supply is a run of the fork's own
`tests/data-channel.rs`, which does exercise this lever (`set_sctp_max_buffered_amount` at
`:450` and `:491`) but cannot build here for the reasons already recorded in the CI section: its
`tests/data/*.pcap` fixtures are not committed (0 `.pcap` files on disk against 6 `.txt`) and
`RtpHeader::_parse` used at `tests/common.rs:673` exists only under `_internal_test_exports`
(`src/_internal_test_exports/mod.rs:42`). Both causes are in `tests/common.rs`, which no patch in
the chain touches, so the failure is pre-existing and not an effect of this retirement; it does
mean the claim previously written into `regression.rs` - that the vendor suite pins the refusal -
was wrong, and that comment now names the mutant arm instead.

`SOURCE.json` was rewritten by script (`migrate2.py`, filed with this evidence slot) rather than
by hand, and the script derives every changed field from replay instead of from an assumption: it
first confirms the declaration convention (for all 67 checkable entries, `exact_files` is the
sorted union of the `+++ b/` headers over that entry's own declared chain and `count` is its
length - zero mismatches), then reproduces each recorded `src/channel.rs` chain-state digest by
replaying that entry's chain before re-deriving it for the filtered chain. The `data_track_writer_budget`
entry is gone; 52 other entries lost the patch from their declared chains; three of them
(`sctp_source_options`, `independent_source_sctp_policy`, `source_sctp_wire_alignment`) drop
`src/channel.rs` from a 37-file union down to 36, because patch 20 was the only patch in those
chains that touched it, so their `*_sha256` maps lose the key rather than rewrite it; and
`association_restart_generation` keeps the file with the replayed `77b2f088…` digest, which is the
same value the final chain state has, since no patch from 27 onward touches it again.
`reconstruction_check` moves to 71 patches / 58 files.

The gate itself was re-proved on the 71-patch chain rather than inherited from C109, in a mirror of
the vendor tree so nothing in the repository was touched (`neg_run.py`, filed with the evidence).
Seven conditions, each shown to discriminate and then undone, with the mirror byte-identical to the
repo afterwards: an orphan `zz-c111b-gate-probe.patch` reports
`undeclared=['zz-c111b-gate-probe.patch'] missing=[]`; one appended byte to
`probe-padding-binds-the-remb-owner-m-line.patch` reports `patch hash undeclared or differs`;
removing that patch from disk - the direction a retirement actually moves, which C108 did not
exercise - reports `missing=['probe-padding-binds-the-remb-owner-m-line.patch']`; dropping
`src/channel.rs` from the longest chain's `exact_files` while a patch still names it reports
`declared files differ from patch paths`; replaying the *pre-retirement* `src/channel.rs`
(`dca2ba8d…`) against the 71-patch chain reports `reconstructed files differ: ['src/channel.rs']`,
which is the control that makes the rewrite non-vacuous; appending a line to `src/error.rs`, a file
no patch declares, reports `vendored files differ from upstream without a declared patch`; and the
retired name is absent from both disk and declaration.

Dated receipts are left as written. This file's C109-f6 and C109-e2 prose (the `--lib` counts,
"the checker hash-compares all 72 files", "re-binds the 72-patch reconstruction digests") and the
`spec0077-c108-*` / `spec0077-c109-*` logs in livekit-docs bind to `SOURCE.json` `6e67cc12…` or
`d3659d62…` on the trees of their own measurement, and renumbering them would falsify the record.
The one consequence a reader has to carry: from patch 21 onward, any "chain position #N of 72"
phrased in a dated receipt is one lower in the current chain than it was then.

### Browser-tier confirmation of the same retirement (C114-d)

The C111-b ablation above is compile-tier: five `rtc-media` arms and three failure mechanisms.
`livekit-rs-docs/evidence/2026-11-30/spec0077-c114-vendor-rebuild/patch20_arms/` re-measures the
same single-variable ablation through the launched browser tier on the current candidate, because the
review asked for a real SDK load and real received data rather than a library test. Twenty legs, five
per arm, one harness revision (`c114d2-2`), one pinned bundle: PRE is `7633fe14` with patch 20 still
applied, CUR is `d68c997` with the public-API call, NEG is `d68c997` with that one call deleted, GO is
the fixed v1.13.10 oracle. The only source difference between CUR and NEG is
`crates/rtc-media/src/engine.rs`: `builds/worktree_porcelain.txt` records `git status --porcelain` per
arm worktree, and restricted to `crates/`, `Cargo.toml` and `Cargo.lock` PRE and CUR are clean while NEG
shows that one file. That harness revision is now the committed one at
`tests/interop/patch20-sctp-boundary/` (`run.mjs` `e7797b9109583973…`, `probe.mjs` `effad95de7498cfb…`),
so the filed tuple and the repository bytes are the same; the directory README records the measured
config digests and their port shift.

Out of 160 SCTP chunks / 40 messages on a per-sender FIFO data track, received chunks sorted per arm:
PRE `[149,149,154,160,160]`, CUR `[110,144,152,152,159]`, GO `[119,149,160,160,160]`, NEG
`[0,0,0,0,53]`. Messages: PRE `[34,35,38,40,40]`, CUR `[22,33,35,37,39]`, GO `[21,36,40,40,40]`, NEG
`[0,0,0,0,4]`. The gate row records only the first five panic lines the harness keeps (a sample, never
a count), so this batch re-counted the archived logs themselves: every NEG leg carries exactly 7
`panicked at` lines, all at `crates/rtc-media/src/data_fanout.rs:329:26` - the same
`unreachable!("unbounded aggregate admission cannot return false")` the compile-tier arm fires - and no
non-NEG leg carries one; the publisher's own push settles 40/40 on all twenty legs, so the loss is in
the fan-out, not the write call. All 20 legs load the pinned bundle: the page-side `crypto.subtle`
digest is byte-exact `fb646f2260d84f91…` over 610302 B (re-hashed from disk in the same batch), and the
independent CDP view agrees on the same object with the `text/javascript` charset re-encode applied
(`feece504ca3062fc…`, +10 B). `loaded_bundle_matched` is the conjunction of the two, which is what makes
"real SDK" more than a claim about `node_modules`.

Two things this adds rather than repeats. First, the budget is quantitatively exceeded, not merely
removed: the publisher-side peak `bufferedAmount` is 256768 B on every leg, about twice the 128 KiB
`DEFAULT_MAX_BUFFERED_AMOUNT` that stands whenever the released call is absent, so the burst could not
have been admitted under that transport default. Second, the SDK-load recorders themselves were
falsified: blinding either recorder (`CTRL-1` CDP, `CTRL-3` page-side) turns `matched` false while the
surviving clause still reports the pinned bytes, and serving a one-byte-perturbed copy (`CTRL-2`) moves
both digests off `fb646f22…` and fails the leg - so the `MATCH` above is a discriminating observation,
not a fixed string.

Scope stays as C111-b left it. CUR is not claimed tighter than PRE (two PRE legs reach 160/40, no CUR
leg does); the claim is that with the released call present the guard never fires and with it absent it
fires every time. The vendor tier still cannot run `tests/data-channel.rs`, so nothing here comes from
the fork's own integration tests.

## Proposed patch21: SCTP source options and local advertised capability

This register is `sctp-source-options-and-advertised-limit.patch`, chain step 20. The name is stated here
because the heading pre-dated the file and the generated register table below cannot bind a register that
names no patch.

Adds default-preserving optional association congestion controls and local SDP advertisement, consumed by the application fixed source configuration. All original20 patches retained byte-for-byte. Local advertised65535 does not alter negotiated remote outbound maximum or impose association-wide65535 reassembly failure. SNAP local INIT transport agrees with selected options. Exact file table/reconstruction in SOURCE is source identity, not executed behavior.

22. `independent-source-sctp-policy.patch`: carry explicit application source-PR policy independently of the fast retransmission window. Library default remains false. Source reconstruction only; encrypted loss recovery remains an independent functional gate.

## Patch 23: source SCTP wire alignment

`source-sctp-wire-alignment.patch` aligns source-enabled SCTP DATA payload to four bytes before fragmenting, preserving the existing transport MTU. This fixes encrypted first-record loss recovery when padding otherwise exceeds the inferred retransmission MTU. Native library false/fast-zero defaults remain unchanged. See SPEC-0040 old public API RED/GREEN evidence.

## Patch 24: SNAP answer requires local opt-in

`snap-answer-requires-local-optin.patch` makes the reciprocal `a=sctp-init` in an answer conditional on the local `set_snap_enabled` opt-in. Upstream str0m reciprocates whenever the remote offered the attribute; upstream LiveKit/pion (`references/deps/livekit--webrtc-pion/peerconnection.go:3014`) only puts `localSctpInit` in an answer when its own `EnableSctpSnap` is set, so a peer that did not enable WARP never negotiates SNAP. The default stays off: with `set_snap_enabled(false)` the answer carries no INIT chunk and the peer performs the regular SCTP handshake (covered by SPEC-0074 C20 `rtc-media/src/warp.rs`).

## Patch 25: keyframe skip-ahead after a gap

`keyframe-skip-ahead-after-gap.patch` lets the depacketizing buffer recover on the first VP8/VP9 keyframe after an upstream outage. Upstream str0m holds every frame behind a sequence gap until `hold_back` (30 video frames) or `reordering_timeout` (2 s video) expires, so after a 3 s publisher blackout the subscriber waited 0.6–2.2 s for video. Fixed LiveKit v1.13.10 forwards packets without such a hold-back (the RTP munger keeps `SN - snOffset` gaps), and pion has no reordering buffer on the SFU path; Go recovered in 100–180 ms. When the head of the buffer is blocked (missing packets, incomplete head frame or an expired sequence), the buffer now drops everything before the first queued segment that starts a keyframe and emits it at once; a keyframe never waits for contiguity. Inter frames after a gap still wait for retransmission, and other codecs are unchanged. Covered by `keyframe_after_gap_is_emitted_without_waiting_for_hold_back_or_timeout`, `keyframe_after_incomplete_head_skips_the_incomplete_frame` and `inter_frame_after_gap_still_waits_for_retransmission`; real SDK evidence in `livekit-rs-docs/evidence/2026-11-07/spec0077-m06-media-recovery/`.

Patch 25 boundary validation (2026-11-07): `keyframe_skip_boundaries` in `buffer_rx.rs` covers an incomplete keyframe (missing tail or middle packet is neither a skip target nor emitted), out-of-order keyframe packets, late retransmissions from before the skip point (discarded, stream stays contiguous), 16-bit sequence wraparound, inter frames never being skip targets, a VP9 SVC keyframe picture emitted with all spatial layers, a VP9 SID>0 intra layer without its base, and Opus and H.264 keeping the upstream wait. Real SDK decode/packet evidence: `livekit-rs-docs/evidence/2026-11-07/spec0077-m06-media-packets/`.

## Patch 26: RTCP feedback intersection

`rtcp-feedback-intersection.patch` limits NACK/PLI/FIR/REMB of each codec to what the first remote description also lists (`fb_negotiated`, not compared). Pion (`livekit/webrtc-pion v4.2.18-warp.6` `mediaengine.go:670,685`) negotiates feedback as `rtcpFeedbackIntersection(local, remote)`. Upstream str0m kept the local flags, so a single-PC answer advertised Opus `nack` that Chrome never offered, Chrome then NACKed audio and the server retransmitted it, which fixed Go never does. TWCC keeps the existing first-m-line rule. Unit test `rtcp_feedback_is_the_intersection_with_the_first_remote_description`.

## Patch 27: opt-in answer codec order follows the offer

`answer-in-offer-order.patch` adds `RtcConfig::set_answer_in_offer_order` (default `false`, so upstream `test_rtp_payload_priority` is unchanged). When enabled, an answer to a remote-created m-line lists negotiated codecs in the offerer's order, stable for the rest. Pion appends negotiated codecs in remote order, so Go answered Chrome's H.264 `packetization-mode=1` while str0m answered the locally first-registered mode 0 (same registration order as Go's `VideoCodecsParameters`). Unit test `answer_in_offer_order_lists_the_offerers_preference_first`.

Patch 25 file correction (2026-11-07): the committed `keyframe-skip-ahead-after-gap.patch` was the original diff with the boundary-test diff appended using post-patch line numbers, so `git apply` rejected it and source reconstruction could not pass. It is now one diff from the patch-24 state to the vendored `buffer_rx.rs` (content and the recorded source/base file hashes are unchanged). `scripts/check-str0m-reconstruction.py` passed for all 60 sequential patches then; the chain is seventy steps now (see the numbering bridge below), and the current gate run is recorded per patch above.

## Patch 28: NACK throttle until keyframe

`nack-throttle-until-keyframe.patch` adds `StreamTx::set_nack_throttled` / `nack_throttled` (default `false`). While throttled, `handle_nack` ignores incoming NACKs. This is the mechanism for fixed LiveKit v1.13.10 `FlagStopRTXOnPLI` (`pkg/sfu/downtrack.go`): a subscriber PLI sets `isNACKThrottled` and the next forwarded keyframe clears it, so the SFU stops retransmitting packets the subscriber will skip once it decodes the keyframe. The application sets and clears the flag; upstream behaviour is unchanged otherwise. Unit test `nack_throttle_ignores_new_nacks_until_cleared`.

Patch 28 re-measurement (2026-11-30, C114-i5). The patch is chain position #57 of 70 (register #28 → chain #57 per the bridge in the numbering section), and its three obligations - discard a NACK at the entry rather than deferring it, still send a resend scheduled before the window, keep the RTX cache filling across the window - are now falsifiable and patch-carried. `nack_throttle_gates_the_entry_and_keeps_the_queued_resend` and `nack_throttle_keeps_the_rtx_cache_across_the_window` existed only as an undeclared edit to `src/streams/send.rs` before this batch, and that state is measured rather than asserted: the gate over HEAD's patch blob `8177a710…` plus HEAD's `SOURCE.json` blob `a5821872…` with the folded host file refuses with `ValueError: reconstructed files differ: ['src/streams/send.rs']`, and one check earlier - patch folded, declaration not - refuses with `ValueError: patch hash undeclared or differs: nack-throttle-until-keyframe.patch`. This batch folds all three verifiers into the patch (hunk 4, `@@ -1683,6 +1705,150 @@ mod test {`) and re-declares both digests (patch `6d9370ac…`, `SOURCE.json` `bcb4e34b…`); the 70-step replay is byte-exact over all 58 touched files and the CI lib form is `887 passed; 0 failed; 5 ignored; 1 filtered out` with each verifier individually `ok`. Six arms, each one uniquely-anchored block of `send.rs` reverted byte-for-byte before the next (`a56f2b89…` after every arm): BASE exit 0 with 3 passed; moving the gate from `handle_nack` to `poll_packet_resend` reddens the entry and ignore-new tests (`a resend scheduled before the window is still sent during it`, plus `left: 100 / right: 101`); a setter that drains `resends` reddens only the entry test; deleting the gate reddens `a throttled stream does not answer NACKs` and `a NACK arriving while throttled is discarded at the entry, not deferred`; a setter that also dumps `rtx_cache` - what the released `set_rtx_cache` really does - reddens all three, uniquely including `the packet cached before the window is still answerable`. One arm is recorded as *not* discriminated: an entry gate that also drains the queue stays green, because the pre-window resend is polled before the throttled NACK arrives, so there is nothing left to drain. Receipts: livekit-docs `server/evidence/2026-11-30/spec0077-c114-vendor-rebuild/patch57_arms/`.

Retention, with the counterexample the retirement would have to beat: this patch is not removable through the released API, and that is a measurement rather than a reading of the source. `handle_nack` and `poll_packet` are `pub(crate)`, so the only `StreamTx` lever an application can reach during a window is `set_rtx_cache(max_packets, max_age, rtx_ratio_cap)`, whose body assigns `self.rtx_cache = RtxCache::new(max_packets, max_age)` unconditionally - "Dump old cache to avoid having to deal with resizing logic inside the cache impl" - so re-passing the *current* parameters still destroys the history, let alone shrinking and restoring. Three emulation arms on that tree, with `nack_throttled` absent, are all red with distinct operands: no knob call at all answers the NACK (`left: Some(100)` vs `right: None`), identical-parameter re-set discards what was cached before the window (`left: None` vs `right: Some(SeqNo(100))`), and a shrink/restore window loses the packet sent inside it (`left: None` vs `right: Some(101)`). The seam is live in product code at `crates/rtc-media/src/forward.rs:999`, `:1002`, `:1107`, `dd_fallback.rs:561/567`, `av1_packet_forward.rs:380/386` and `one_dd_forward.rs:386/392`, plus `regression/vp9_dd_original_packets.rs:540/544`: ablating the patch alone makes `cargo check -p rtc-media --tests` fail with exactly 11 error blocks naming `nack_throttl*`, and it also breaks the chain itself - the replay without position 57 stops at #64 `retained-opus-nack-m-lines.patch` with `error: patch failed: src/streams/send.rs:357`. Removal condition: retire this patch once rtc-media withholds the answer on the caller side (or upstream ships a released knob that opens and closes a window without dumping the cache), the three verifiers reproduce against that mechanism, the remaining 69 patches are re-replayed byte-exactly with #64 and #70 re-hunked, and an arm exists that separates an entry-side discard from an entry-side drain - the interleaving the current harness cannot produce.

## Patch 29: media packet arrival counter

`media-packet-arrival-counter.patch` adds the read-only `StreamRx::media_packets_received`, counting RTP packets with a non-empty payload as they arrive, before depacketization. Fixed Go `streamtracker_packet.go` observes each packet on arrival; str0m only surfaces whole frames after the depacketizing buffer, which hides stopped or resumed layers for up to the hold-back time. The application's Go stream-tracker port reads this counter.

Patch 29 re-measurement (2026-11-30, C114-i3). The claim above is now falsifiable rather than asserted, and the test travels inside the patch: `scripts/check-str0m-reconstruction.py` byte-compares every patch-touched file, so a verification test cannot be hand-written into the vendor tree without reddening the gate. `patch58_media_packet_arrival_counter_vs_public_raw_packet_surface` is therefore folded into this patch as one hunk appended to `src/transport_fallback_tests.rs` (`@@ -126,3 +126,346 @@`, 343 lines) - the file chain patch #43 `actual-transport-fallback-observations.patch` creates and none of the twelve patches after #58 rewrites, which is why it is the carrier and not `src/session.rs`, where nine of those twelve put hunks and which cannot take an insertion that large. The test drives `Session::handle_rtp_receive` through published API only (`RtcConfig::set_rtp_mode`/`enable_raw_packets`, `Streams::expect_stream_rx`, `Media::from_direct_api` with `set_remote_pts`, `SrtpContext::protect_rtp`, `RtpHeader::parse`, `packet::RedEncoder::encode`) and compares, on thirteen labelled observations, the register delta against the events the application could read on the published raw-packet surface (`session.raw_packets`, `RawPacket::RtpRx`). Five arms, each an isolated edit of the single predicate at `src/streams/receive.rs:661` and reverted byte-for-byte before the next (final identity `receive.rs 7f765922…`, host `5c0ed152…`): BASE `0/13` diverged and exit 0; count-every-packet fires `blank_padding`, `aggregate_media_arrivals`, `red_empty_primary_frame_mode` (`3/13`); never-count fires six; a padding-flag predicate (`!header.has_padding`) fires `padded_packet_with_media`, `aggregate_media_arrivals`, `red_empty_primary_frame_mode` (`3/13`); a wire-length predicate (`wire_payload_len > 0`) fires `red_empty_primary_frame_mode` (`1/13`). That last arm is the boundary worth naming rather than hiding: in RTP mode the depayloaded emptiness test and a wire-length test are the same expression - `src/session.rs:1058` captures the input length, `:1147` uses it only when `is_red && !self.rtp_mode`, and the `Arc<[u8]>` handed to `make_rtp_packet` is the byte buffer the raw event publishes - so no RTP-mode arm can discriminate it, and the two frame-mode RED arms do, because only there does `un_red` narrow the delivered payload to the primary block while the wire length stays whole (an empty primary behind a three-byte redundant block counts 0 and still publishes one raw event of the full RED wire length; the same shape with a two-byte primary counts 1). Receipts: livekit-docs `server/evidence/2026-11-30/spec0077-c114-vendor-rebuild/patch58_arms/`, on `SOURCE.json a582187264915145e1858c0e9d2e628a8ce12f54a585a9687526a830b4d2fd63`, gate exit 0 at 70 patches / 58 files / 257 inputs.

Retention, with the counterexample the retirement would have to beat: the register is app-consumed at `crates/rtc-media/src/forward.rs:500`, `:1204` and `crates/rtc-media/src/one_dd_forward.rs:153`, where it feeds `observe_layer_count`, and it cannot be replaced by the raw-packet surface as it stands, because that surface also publishes what the register excludes - a wire duplicate of an already-received sequence counts 0 yet appears as `RtpRx`, and SSRC-0 probing traffic appears too. Removal condition: retire this patch once rtc-media carries its own sequence/SSRC dedup on the caller side, the thirteen observations reproduce against that ported register, and the #432 congestion leg stays green on the shortened chain.

## Patch 30: LiveKit FIR media SSRC admission

`livekit-fir-media-ssrc.patch` retains the common FIR media SSRC when parsing RTCP. Native routing still uses each FCI target. LiveKit mode requires the common media SSRC to appear in the FCI, then dispatches once to that stream. Fixed Go's Pion SRTCP layer routes the FIR to its distinct FCI targets before `DownTrack.handleRTCP` checks the common media SSRC. The authenticated regression covers zero and mismatched media SSRCs, multiple targets, repeated FCI entries, and a compound PLI. The SFU enables this mode on its transport.

## Patch 31: authenticated RTP packet events for frame tracking

`frame-tracker-packet-events.patch` adds the default-off
`Rtc::set_all_video_packet_events` opt-in. With packet events enabled, this
also delivers non-duplicate authenticated video RTP for VP8, H.264 and other
negotiated video codecs ahead of depacketization. The SFU opts in only for an
explicit frame-tracker configuration, which uses marker and RTP timestamp
even when no complete frame reaches the decoder.

## Patch 32: publisher transport-wide feedback

`livekit-publisher-twcc-feedback.patch` adds an opt-in profile for LiveKit
publisher TWCC. Authenticated video RTP with negotiated transport-cc and
video RTX with the negotiated extension trigger a report on arrival when
more than 20 new receipts accumulate and 100 ms have elapsed, when more
than 20 receipts accumulate and a marker arrives after 50 ms, or after
more than 100 receipts regardless of elapsed time. The report uses the
triggering RTP source and preserves missing sequence statuses across
report boundaries. Authenticated non-media SSRC 0 probes participate
when an active receiving video line negotiated transport-cc. Generic
str0m receivers keep periodic feedback.
The regression tests cover the packet, marker and elapsed-time boundaries,
silence, duplicate receipts, target SSRC, sequence wrap, long gaps and
an authenticated SSRC 0 probe that creates no media.

## Patch 33: publisher TWCC receipt history

`livekit-publisher-twcc-receipt-history.patch` gives LiveKit's publisher
feedback the fixed Pion arrival map semantics. Unwrap against the last
arriving sequence and rewind the report cursor before checking for
duplicates. Preserve first arrival timestamps and evict only the aged
prefix, including holes, after the previous report cursor has caught up.
Keep at most 32768 sequence positions. This leaves native periodic TWCC
history intact. Cap RTCP run-length chunks at the maximum representable
13-bit value in both modes.

The high-rate test exercises the 500 ms boundary, the exact sequence
range boundary, duplicate timing and rewind, reordering across wrap,
and serialized long missing runs. Rust keeps the RTCP datagrams within
its MTU even when Go combines equivalent status coverage in a larger report.

## Patch 34: immediate Opus resume after a qualified outage

`opus-outage-resume.patch` adds a default-off frame mode policy. The
LiveKit engine opts in for newly authenticated, nonempty primary Opus.
After enough missing RTP slots to exceed the normal repair window, the
same SSRC can resume without another wait if both receive time and
source timestamp advance past the window and agree within the configured
repair deadline. The frame retains its sequence gap. Ordinary reordering,
SSRC changes, mismatched clocks, padding, RED and RTX keep existing
behavior. A detected source restart resets the existing per-RID
depacketizer history.

## Frame-assembled VP9 logical RTP size

`frame-vp9-logical-rtp-bytes.patch` carries the authenticated logical RTP
size through VP9 depacketization and sums the packets retained for the
emitted frame. Synthetic sequence placeholders contribute zero. The
metadata stays in the frame and does not change wire extensions or
depacketization behavior.

## Local ICE preference hook

`ice-local-preference-hook.patch` exposes the existing ICE agent policy
through Direct API. Generic str0m retains its default preferences. The
LiveKit engine supplies fixed Pion's preference for UDP host candidates
while delegating other candidates to the existing policy.

## Go RED encoder history and primary payload type

`go-red-encoder-parity-and-primary-payload-type.patch` replaces the
historical RED window with the pinned pion/webrtc encoder sequence
semantics: history is keyed by RTP sequence number, resized on pattern
change, and the wrap result is returned as `RedWrapped`. `RedSink` now
takes the payload type from that result, so bytes the encoder actually
wrapped leave on the RED payload type and a frame too large for a
redundant block leaves unwrapped on the primary payload type, exactly as
`RedReceiver.ForwardRTP` reports. Frozen Go encoder vectors byte-compare
the emitted blocks.

## Pinned Pion RTP padding admission

`pion-rtp-padding-admission-parity.patch` makes the header parser reject
the same packets `rtp.Packet.Unmarshal` rejects: a set padding bit with
no trailing octet (`errTooSmall`), a zero pad count
(`errInvalidRTPPadding`) and a pad count beyond the payload. The verdict,
the payload bytes that survive and the partially populated parser state
are compared against the frozen `tests/oracles/pion-rtp-padding` table
row by row, so a drift in either parser fails before a paired run. The patch
is filed against the rustfmt-2024 byte state of the observation helpers it
adds, so no separate formatting patch is declared; an earlier revision of the
chain carried that drift as `pion-rtp-header-observation-formatting.patch`,
which was folded back here because it changed no behaviour and only duplicated
this entry's file.

## Send metering and first-packet padding drop

`send-metering-and-first-packet-padding-drop.patch` extends each
`SendSideFeedback::Sent` observation with the plain RTP datagram size
plus padding and RTX classification, which is what the application-owned
send-side estimator must meter because it is what reaches the network.
The accompanying session test keeps the pinned Pion order on the
first-packet path: malformed padding drops before publication, a valid
padding-only primary still publishes metadata without starting media, and
RTX alone never initializes the primary source.

## Go RED pass-through retired from the vendor tree

`go-red-passthrough-on-negotiated-protected-pt.patch` is no longer applied. The
behaviour it carried lives in `rtc-media` (`red_chain.rs`, `forward.rs`,
`signaling.rs`, `engine.rs`, `transport.rs`), so the vendored tree no longer retains a
published RFC 2198 chain, and the chain is seventy-two patches over fifty-eight files
instead of seventy-three over fifty-nine. "No new patch" is not the same as "upstream
public APIs": every seam the retirement needed already existed in the applied tree, and
one of them - `StreamTx::next_seq_no()` - is `pub(crate)` in released str0m 0.24.1 and is
public here only because `av1-original-packet-send-padding-and-clock.patch` widens it.
The accurate statement is that the RED-specific patch was deleted while the existing
low-level sequence interface was reused; the consumers of that widening are listed below.

What the patch used to do, and where each part went:

* *Keep the authenticated block alive beside the payload frame mode unwraps it
  to.* In frame mode `un_red` narrows an audio packet to its primary Opus payload
  and rewrites the payload type, which is what a transcoder wants and what a
  pass-through forwarder must not pay for: `wrappedreceiver.go` forwards a RED
  publication as received, so re-synthesizing redundancy charges the down budget
  for blocks the publisher never sent. The vendor used to copy the block before
  unwrapping and hand it to the application on `MediaData`. The application now
  reads the wire chain itself from the raw event: `RtcConfig::enable_raw_packets`
  was already on for the publisher and single-PC roles (`engine.rs`, since the
  first commit of this repository), so no transport opted into the clone for this
  behaviour; the `RawPacket::RtpRx` arm in `engine.rs` resolves the
  m-line with `DirectApi::stream_rx`, checks the payload type against the local
  `codec_config()` RED binding for an audio codec, and records the block list in
  `RedChains`, keyed by RTP timestamp and the wire sequence number that carried each
  block. The sequence number is part of the key because the raw event also fires for
  packets the depacketizer later refuses, and those share a timestamp with the packet
  that did form the frame.
* *Record the RED types the peer advertised.* `Media::set_remote_red_pts` is gone.
  `signaling.rs::note_remote_red_pts` parses the peer description text on the
  production `handle_offer`/`handle_answer` paths (`sdp_munge::audio_red_pts`) into
  `TransportRemoteInfo::remote_red_pts`, with the same first-description-per-mid-wins
  grouping the vendor field had, and the forwarder gate
  (`forward.rs`, `remote_red_pts … contains(&red_pt)`) is what refuses a chain the
  subscriber did not advertise. The parser accepts both spellings a stack writes -
  the RFC 2198 block list (`a=fmtp:63 111/111`, what str0m, Chrome and pion emit)
  and the `apt=` binding - because a reader that only accepts `apt=` records nothing
  on real SDP.
* *Let a pre-formed chain be written at the RED payload type.* Upstream `Writer::write`
  returns `RtcError::UnknownPt` for a payload type `CodecConfig::has_pt` (both
  `pub(crate)`) does not accept, and the vendor resolved a RED PT to the codec it
  protects so the payloader would not wrap the chain a second time. The app-side
  version skips that whole problem by not using `Writer::write` for the chain: it
  uses the RTP-mode direct API (`DirectApi::stream_tx_by_mid` plus
  `StreamTx::write_rtp`), which asks the caller for `seq_no`, `time`, `wallclock`,
  `ext_vals` and the nackable field.
* *Expose the mapping to the application.* `MediaWriter::negotiated_red_pt` is gone;
  `Writer::payload_params()` and `PayloadParams::red()`/`pt()`/`spec().codec` are
  public and give the same answer from the local config, and the subscriber-facing
  authorization comes from `remote_red_pts` rather than `Media::remote_pts()`.

Consumers of the `StreamTx::next_seq_no()` widening that `av1-original-packet-send-padding-and-clock.patch`
provides (the patch must stay applied for all of them, and a rename or re-privatisation in
upstream would break each):

* `forward.rs` - the gap fill before a chain write, and the sequence number of the verbatim
  RFC 2198 write itself.
* `av1_packet_forward.rs`, `one_dd_forward.rs`, `dd_fallback.rs` - the direct writes this patch
  was originally taken for.
* `regression.rs` - the single-PC RED, source-RED and attribution fixtures, which number their
  own publisher writes the same way.

The two objections that had kept the patch (the write gate and the sequence-numbering
collision) turned out to be answerable, and both are now measured rather than argued:

* *The application owns sequence numbering for a stream whose other packets come from
  `Writer::write`.* `StreamTx::next_seq_no()` reads the same counter the normal
  payload path consumes, and the forwarder holds the writer while it takes
  `seq_no = next_seq_no()` and drops the writer before the direct write, so one
  stream is numbered by one counter. The egress capture that this produces is
  wire-equivalent to what the vendor path emitted.
* *The raw-packet clone is too expensive.* `enable_raw_packets` is documented as
  cloning every packet and for tests and troubleshooting. The cost was not newly
  taken on for this behaviour - the flag was already enabled for the publisher and
  single-PC roles and the one-shot offer path, which is exactly the set of transports
  whose wire chain has to be read before frame mode narrows it, and a plain subscriber
  transport does not enable it. It is a deliberate reuse, not a discovery that the
  earlier rejection was free; the RED store is keyed per transport and cleared with it.

The discriminating tests stayed in `rtc-media` and are green without the patch:
`red_publication_forwards_the_published_chain_verbatim_instead_of_resynthesizing`,
`red_publication_forwards_the_published_chain_with_active_red_encoding_off`,
`red_publication_falls_back_to_the_primary_for_a_subscriber_without_red`,
`remote_red_payload_types_come_from_the_peer_description` and
`wire_red_join_forwards_the_published_chain_from_the_first_frame`. On the finalized
72-patch tree `cargo test -p rtc-media --lib red_` reports
`70 passed; 0 failed; 1 ignored`. The third arm of the earlier pair,
`red_pass_through_refuses_a_payload_type_the_subscriber_did_not_advertise`, is now
`remote_red_payload_types_come_from_the_peer_description` (which arms the peer in and
out of advertising `audio/red` and asserts the record and the produced answer) plus the
`peer_advertises_chain=false` arm of `single_pc_source_red`, which asserts the
forwarder falls back to the primary.

The multi-packet arm moved with the rest of the behaviour: `RedChains::note` marks a
timestamp `Slot::Ambiguous` when a second packet arrives with it, so a frame assembled
from more than one wire packet names no chain and the forwarder sends the primary, which
is the same refusal the vendor's `dep.meta.len() == 1` guard produced. That is covered at
component tier by `a_second_packet_on_the_same_timestamp_names_no_chain`. What remains
unmeasured is the wire-level version: every RED case publishes one packet per audio
frame, so a harness that splits a published frame across two RTP packets is still open
verification for SPEC-0077 C109.

The retired patch is recoverable, and the retirement is reversible by file identity
rather than by memory of its text: git blob `9638c9c6624138ea8bf500fef012e80c08e6479f`,
last present at commit `182bfe053233a1f3902e5e572d93e73c1b62c2a6`, SHA-256
`da1488e8dd0e51e277902a0aa46cf8c6b2f211c4d782753a14809ec7d253d4cc`, 273 lines, touching
`src/change/sdp.rs`, `src/format/codec_config.rs`, `src/lib.rs`, `src/media/event.rs`,
`src/media/mod.rs`, `src/media/writer.rs` and `src/session.rs`. Replaying the
seventy-one patches before it and applying this text on top was checked to land cleanly:
its `src/session.rs` hunk does not overlap the m-line-binding patch that was last in the
chain (that file goes from `f03dc61437a6c8512f30fd12583e956512cfc8d6a8dc82ac4941e368e34e42bc`
to `502dd1cee1f5…` with seventy-two patches, and the retired text expects the same base).
"first negotiation wins" rule `set_remote_pts` already applies, and the value would
## Probe padding binds the REMB owner m-line

`probe-padding-binds-the-remb-owner-m-line.patch` restricts which stream may
execute an outstanding padding request. `WritePaddingRTP(paddingOnMute = false)`
refuses a video-only stream that the peer has not reported on, and the allocator
probes the video downtracks that feed the estimate, so padding on an unrelated
m-line produces a probe cluster the estimator cannot attribute. A burst request
now optionally names the owner's m-line; the audio and receiver-report gates
apply to burst mode only, which leaves the historically validated Paced
selection untouched, and a bound m-line that is not yet eligible falls back to
another eligible video stream. `PaddingObservation::bound` is the selector's own
request state: the vendor reads it back through `bound_mid()` to choose the
executing stream, and `PaddingObservation::mid` is stamped by the executor only
when a padding packet actually leaves, so a reader can tell binding from
delivery. The `MediaKind::Audio` burst refusal reproduces Go's per-track gate,
where the allocator probes only the video downtracks so a cluster never rides an
audio track; because the Rust m-line choice happens inside the vendor selector
rather than in the caller, the gate has to live here too. The RTC tests that fail
without this patch discriminate the receiver-report gate and the m-line binding.
The audio arm is not discriminated by them, because the harness never builds a
subscriber session with audio on a bound m-line, and it is listed as open
verification for SPEC-0077 C108 rather than claimed as tested.

## RTX retransmission byte budget and newest-first capping (SPEC-0079 U1d)

`rtx-budget-newest-first-retransmit-cap.patch` carries the upstream per-downtrack
retransmission budget (`pkg/sfu/rtxbudget.go`) onto the sender. `set_rtx_budget`
builds a `RtxBudget` only when `max_ratio > 0`, which mirrors `newRTXBudget`
returning `nil` for a non-positive ratio, so the shipped default - ratio 0 with a
4 000-byte audio and 64 000-byte video burst - leaves every stream uncapped and
the resend queue on its historical arrival order. Once a budget exists, primary
media bytes refill it at `min(burst, tokens + ratio * media_bytes)` and a written
retransmission drains it by its own header-plus-payload size, matching the
`onMediaSent(headerSize+len(payload))` feed at `downtrack.go:1227` and the
`spend(sent)` at `:2596`; padding and probe sends touch neither side. A budgeted
batch is served newest-first and stops at the first refusal, counting that packet
plus everything still queued into `[audio, video]` and clearing the queue, which
is what `downtrack.go:2559-2603` does before
`prometheus.RecordRTXCapped(d.kind.String(), len(capped))`. The counts leave the
vendor through `MediaTraffic::{rtx_capped_audio, rtx_capped_video}`, folded across
live and removed streams so a closed subscriber does not lose them.

Chain position 69 of 69. `python3 scripts/check-str0m-reconstruction.py` exits `0`
with `sequential_patch_count` 69 and `exact_file_count` 58, and reports
`reconstructed_sha256 == vendored_sha256` for all four touched files (`src/lib.rs`
`f67b837a…`, `src/media_telemetry.rs` `6b8b3495…`, `src/streams/mod.rs` `ea6d25fc…`,
`src/streams/send.rs` `886d0994…`); those files were already patched by earlier chain
steps, so the patched-file set does not
move. The gate's `source_sha256` field is the digest of `SOURCE.json` itself, so it is a
receipt-time value rather than a source identity and is not written back into that
manifest - the reproducible identities here are the `131b4880…` input tree manifest, the
`819a547c…` patch digest and the four per-file digests. `CARGO_TARGET_DIR=target/vendor-str0m cargo test --locked --manifest-path
vendor/str0m/Cargo.toml --lib --no-default-features --features rust-crypto` with the
existing known-red skip reports `887 passed; 0 failed; 5 ignored; 1 filtered out`,
against `884 passed; 0 failed; 5 ignored; 1 filtered out` measured on the same tree
with only those four files rolled back to their committed (68-patch) blobs - which is
also the state where the gate exits `1` with `reconstructed files differ` over exactly
those four paths and `cargo check --locked -p rtc-media` stops with three errors
(`E0609` for `rtx_capped_audio` and `rtx_capped_video` at
`crates/rtc-media/src/engine.rs:907-908`, `E0599` for `set_rtx_budget` at
`crates/rtc-media/src/signaling.rs:1071`), so the budget has no upstream seam. The
patch restores byte-identically (`sha256` matches `source_files`). The three added
tests are the folded `rtxbudget_test.go` bucket, the newest-first cap batch (asserting
both the video and the audio slot), and the media-refill / retransmission-drain
accounting. That cap test paid for itself: the first draft indexed the counter with
`usize::from(self.is_audio())` against the documented `[audio, video]` layout, and it
failed `left: [1, 0], right: [0, 1]` - which would have charged every audio cap to the
video metric.

## Downstream FlexFEC-03 repair-stream egress (SPEC-0079 U1d)

`flexfec-repair-stream-ingest.patch` (#70) moved the upstream receive seam in. Its downlink
counterpart, `flexfec-repair-stream-egress.patch`, gives the media engine the outbound half of a
FlexFEC-03 flow, because upstream str0m has no way to write a second SSRC on an existing m-line:
`Session::poll_packet_on` only emits packets a negotiated send stream produced, and the SRTP
context is keyed by the caller's extended sequence number rather than by SSRC. Go needs nothing of
the sort - the pacer hands the media packet to `WriteRTP` and then hands the encoder output to
`b.SendPacket` through the *same* writer, so a repair inherits the sender's real abs-send-time and
transport-wide sequence number and immediately follows the group it protects
(`pkg/sfu/pacer/base.go:78-146`).

The seam is three queues plus one write path. `Rtc::set_fec_send_pair`/`clear_fec_send_pair`
declare a media/repair SSRC pair with the negotiated transport-wide id (crates/rtc-media/src/
transport.rs:847, frozen by `bind_fec_send` from the m-line's negotiated extension map exactly like
`d.absSendTimeExtID`/`d.transportWideExtID`/`d.fecTransportWideExtID` at
`pkg/sfu/downtrack.go:871-936`); `poll_write_stream` copies the cleartext wire of each *primary,
non-padding* media packet out for a declared pair only, which is the `p.FEC != nil && written > 0 &&
!p.IsRTX && !p.IsProbe` condition at `base.go:89`; `Rtc::push_fec_repairs` accepts whole repair
packets the engine built (the engine reserves the extension entries and zeroes them, mirroring the
`zeroHeaderExtension` pair before `Encode`), and `poll_fec_repair` stamps a real send time and a
real transport-wide counter into those entries, protects with the repair stream's own SRTP index,
registers the TWCC packet, charges the media m-line's pacer budget, counts the bytes as media-plane
egress and emits the datagram after any pending feedback and before any media. Adaptive protection
also reads the cumulative counters of *every* report block of a protected sender
(`pkg/sfu/downtrack.go:2187-2206`), which is a separate observation from the RTT telemetry gates -
Go's `DownTrack` collects it on a peer connection that may not have RTT reporting enabled at all -
so `take_receiver_report_counters` is gated on `fec_egress.has_pair()` alone.

Chain position 71 of 71. The gate exits `0` with `sequential_patch_count` 71 and
`exact_file_count` 60 (`src/fec_egress.rs` is the only new file; `src/lib.rs` and `src/session.rs`
were already patched) and reports `reconstructed_sha256 == vendored_sha256` for all three. The
input tree manifest stays `131b4880f6f3a632601f1473ae5536a03f47d62fff4222824b8ce17cda1c0224`: no new
published input was needed, and the gate's `source_sha256` is again a receipt-time value that cannot
be sealed in the manifest it hashes. Single-patch ablation - the two HEAD blobs plus deleting
`src/fec_egress.rs`, which reproduces the declared `base_files` byte-for-byte - makes the gate exit
`1` with `FileNotFoundError` on that file, `cargo check --locked -p rtc-media` stop with 11 errors
(`E0432` for `str0m::FecSendSample`, `E0422` for `str0m::FecSendPair`, nine `E0599` for
`Rtc::{set_fec_send_pair, clear_fec_send_pair, fec_send_pair, take_fec_send_samples,
push_fec_repairs, take_receiver_report_counters}`), and the vendor leg drop from 894 to 890
passed; restoring the patch is byte-identical and both legs return to `894 passed; 0 failed` and
exit `0`. Logs: `~/Library/Caches/livekit-artifacts/flexfec-send-loopback-20261223/ablate/`.
Acceptance of what the seam is *for* lives above the vendor tree: the three
`regression::flexfec_send` tests (a real subscriber offer over a loopback UDP pair, an injected
loss recovered from the repair datagrams, and the unprotected control), plus the sealed Go decoder
leg over the cleared pacer bytes the flow records.

## C108/C109/C111/C112/C114 retention receipts

The vendor chain is seventy-one sequential patches over sixty changed files on top of
`algesten/str0m 0.24.1 @ 8c4c5284cb11b1e3c82962639cda5b3e95af73e8`. The sixty-nine-patch,
fifty-eight-file tree that the SPEC-0079 U1d commit carried was finalized as:
`python3 scripts/check-str0m-reconstruction.py` exits `0` with
`status: PASS`, `original_file_count: 257`, `exact_file_count: 58`, a
`source_sha256` of `68c739d42571e4d19d5ea674019ea8bbe8bd678c228ed6f59fc8e4723621cb08`, the
digest of the `SOURCE.json` the U1d commit carries (that field hashes the manifest, so it is
a receipt-time value and not a source identity; the 68-patch tree before the SPEC-0079 U1d
append hashed
`77b00e1a87c1258eef84b9a6261558b894a5b97db1cb151daca4701a41d9cb73`, reproducible with
`git show HEAD:vendor/str0m/SOURCE.json | shasum -a 256`) and
`temporary_directory_removed: true`; the published input tree manifest is unchanged at
`131b4880f6f3a632601f1473ae5536a03f47d62fff4222824b8ce17cda1c0224` across C108, C109, C111, C112,
C114 and C115-b, because it hashes the 257 pinned upstream source files and no retirement changes
those - what moves is the patched-file count (59 to 58 when C109 retired the RED pass-through, and 58 staying
58 through C111, C112, C114 and C115-b, because `src/channel.rs` is still
patched, at positions 21 (`ordinary-data-write-pending.patch`) and 24
(`association-restart-generation.patch`) of the current chain). C109 recorded
`6e67cc12d28874d56ff12c7137ecd2144dc5bc2a363f262cebbf7d23c6f8ef82` on the 72-patch tree, C111-b
`f8137a4932a52db8c2cb77837e351853349beafb63c8f4669b738226730a8395` on the 71-patch tree,
and C108 measured the same gate on the 73-patch/59-file tree (`SOURCE.json` `d3659d62a8b9cb8417a3621d6d4ae7cfdcdd77c317a475bbd151c4807f0a3fe6`)
and filed the per-file digests plus the removal and restore logs in livekit-docs
`server/evidence/2026-11-28/spec0077-c108-vendor-patch-ablation/`. C114's vendor rebuild recorded
`6de2130d0717cf456bd1bbf2070e99e80bc640f6d0e738472109acc8ab646031` on the 69-patch tree after
retiring the standalone fixture patch and
`a582187264915145e1858c0e9d2e628a8ce12f54a585a9687526a830b4d2fd63` on the re-declared
seventy-patch tree after the verifier fold, both filed in livekit-docs
`server/evidence/2026-11-30/spec0077-c114-vendor-rebuild/` (`fixture_fold/receipts/gate_after_retire.json`,
`patch58_arms/receipts/reconstruction_after_fold.json`); C114-i5's patch-57 fold re-declared
`SOURCE.json` to `bcb4e34ba377978ded57afc5dc546525bfb8cfe7c02dc2faf7813496e710245a` at `8a39bd1`,
the seventy-step tree the C114-i5 independent review replayed byte-exact (58/58). The C112 gate output is filed in
that same livekit-docs repository - not here, which tracks no `server/` tree - at
`server/evidence/2026-11-29/spec0077-c112-boundary-and-recovery-arms/logs/reconstruction_70.json`,
beside the register supersede pointer (`receipts/register_supersede.txt`), the arm logs
(`logs/armA_run3.log`, `logs/armA0_nolive_run.log`, `logs/armA0b_run.log`, `logs/armV_run.log`,
`logs/final_rtcmedia_lib.log`, `logs/final_rtccore_lib.log`) and the Go captures
(`logs/verdict.md`, `logs/go_run.log`, `logs/go_server_stderr.selected.txt`).

C108 touched three patches and kept all three; C109 retired the RED pass-through, C111 the
writer budget and C112 the aggregate left-New producer, which is what the retires rest on numerically.
Each retained patch keeps its
single-patch ablation in `SOURCE.json` (`verification`, `ablation`, `reconstruction_check`) beside
its SHA-256.

| patch | SHA-256 | only this patch removed | restored |
| --- | --- | --- | --- |
| `go-red-passthrough-on-negotiated-protected-pt.patch` (retired in C109) | `da1488e8dd0e51e277902a0aa46cf8c6b2f211c4d782753a14809ec7d253d4cc` | C108, on the 73-patch tree: `cargo test -p rtc-media --lib red_` reports `62 passed; 3 failed` - one behavioural (first post-join frame carries 1 redundant block instead of the published 3-block chain, PT stays 63) and two `UnknownPt(Pt(63))` instrument limits | C109, 72-patch tree with the behaviour in `rtc-media`: `70 passed; 0 failed; 1 ignored; 633 filtered out` |
| `probe-padding-binds-the-remb-owner-m-line.patch` | `bcb17b4a93fede7aba8cc7d6b5a2d2b9fff6a46e5b2ad1492d7df0b00eef4020` | `git apply -R` exits 101 at `E0061`, so the behaviour was ablated with the signature preserved: `287 passed; 3 failed`, and the interop congestion-response gate fails outright (capacity frozen at the 200,000,000 seed, allocation rises to 4,170,291, zero pauses, zero probe attempts) | `290 passed; 0 failed; 5 ignored` for `--test receiver_feedback_runtime`, restore verified byte-identical; re-measured on the 72-patch tree with the same result |
| `pion-rtp-padding-admission-parity.patch` | `774f40fea6ac9cfc5274c2ac1b59d0b183681749418bf975d61795b41afa1837` | reconstruction-only change: it now carries the `src/rtp/header.rs` formatting that the withdrawn `pion-rtp-header-observation-formatting.patch` used to declare, so no behaviour arm applies and the admission verdicts stay gated by `tests/oracles/pion-rtp-padding` | the declared chain replays green instead of exiting 1 |
| `data-track-writer-budget.patch` (retired in C111) | `c6c3cd9a9bcb1c52d061117655d868efd4787bab0a763f07f39fb224e014488b` | C111, on the 71-patch tree, red arm = drop only `.set_sctp_max_buffered_amount(usize::MAX)` from `build_rtc` (54 bytes, vendor tree intact): `14 passed; 5 failed; 4 ignored` - three `data_fanout.rs:329` `unreachable!("unbounded aggregate admission cannot return false")` panics, `data_track_latency.rs:207` `left: 120000, right: 200000`, `data_track_latency.rs:405` `remote advertises256KiB; local65535 must not become outbound truncation` | C111, 71-patch tree with the cap raised through the upstream public lever: `19 passed; 0 failed; 4 ignored` on the same filter and `670 passed; 0 failed; 43 ignored` for the whole `--lib` suite; `engine.rs` restored byte-identical (`1b883af6…`) |
| `original-peer-connection-started.patch` (retired in C112) | `ed935faf661cf82c55e5d9a9f7eb02f43dcff03f8cff10411b09852b139e6e52` | C112, chain shortened to seventy: the seven seam legs report `7 passed; 0 failed`, `rtc-media --lib` `677 passed; 0 failed; 43 ignored` and `rtc-core --lib` `175 passed; 0 failed; 13 ignored`; removing only `is_alive()` from the delivery gate turns the fatal-first-drain and closed-before-first-drain legs red, so the retained caller-side gate is discriminated rather than assumed. | Vendor event restored with the application at HEAD (`logs/armV_run.log`): `6 passed; 1 failed`, because `Transport::drive` stages vendor events into a `VecDeque` sink (`transport.rs:628`) and can `disconnect()` inside the same call (`:606`, `:640`, `:657`), so the boundary reaches the engine after the peer connection was given up and a dead transport is registered. |
| `snap-answer-requires-local-optin.patch` (retained, decided at product tier in C112-b) | `d80b405c37fdb87bd8a93c3cfdd1dd141bca613cbeedb8868dc4bc2c1f1711fb` | `git apply -R` for this patch alone on the seventy-patch tree (`logs/armK0_withdrawn.log`, exit 101): `cargo test -p rtc-media --lib warp::` reports `5 passed; 2 failed; 1 ignored` - `warp.rs:271` `assertion left == right failed: enable_warp=false answer mismatch: left: true, right: false` and `warp.rs:385` `without warp the answer must not opt into SNAP`, each with `a=sctp-init:AQAAGj+zl2cAEAAA/////8r5LMKACAAGgsA=` on the `m=application` section of an answer the application built with `.set_snap_enabled(false)` (`engine.rs:353`). | `git apply` restores both files byte-identically (`src/change/sdp.rs 58efbeca…`, `tests/sdp-negotiation.rs 2f5c192f…`); `warp::` reports `7 passed; 0 failed; 1 ignored` (`logs/armK1_shipped.log`) and the reconstruction gate exits `0` with `SOURCE.json` still `b5acd282…` (`logs/reconstruction_after_25_ablation.log`). |

The retained row above needed the tier move the register asked for, and the vendor tier is
measurably blind to it: the same sixty-nine-patch tree reports `884 passed; 0 failed; 5 ignored;
1 filtered out` for the CI vendor form (`CARGO_TARGET_DIR=target/vendor-str0m cargo test --locked
--manifest-path vendor/str0m/Cargo.toml --lib --no-default-features --features rust-crypto --
--skip packet::red::test::red_sender_labels_only_wrapped_bytes_with_the_red_payload_type`,
`logs/armK0_vendor_lib.log`) - the figure the seventy-patch tree also gives - and the file whose
test this patch renames does not build at all: `--test sdp-negotiation --no-run` exits 101 with 31
`E0599` errors, the first `no associated function or constant named `_parse` found for struct
`RtpHeader`` at `tests/sdp-negotiation.rs:42`, so the renamed
`snap_sdp_offerer_only_enabled_answerer_does_not_reciprocate` (`:930`) never executes on either
tree (`logs/vendor_test_sdp_negotiation_build.log`). That is the measured reason behind the C110-c
row's `own_test_fns=0` with `hunks_in_test_region=0`, and why rule R8 sent the decision to the
product tier. The product tier decides *keep*: the released opt-in is already the call the patch
conditions on, and the only remaining lever, `RtcSctp::disable_pending_snap()` (`sctp/mod.rs:506`),
is unreachable because `Rtc::sctp` is a private field (`lib.rs:931`), so an application-side strip
of the emitted attribute would leave `snap_init` populated (`ensure_local_snap_init`,
`sctp/mod.rs:490-501`) while the SDP denied SNAP - the divergence the patch exists to prevent.

### Chain position 58: predicate arms on the public raw-packet surface (C114-i3)

C114 adds a re-measurement rather than a retirement. Chain position #58,
`media-packet-arrival-counter.patch`, carries its own verification test now, folded into the patch
as one hunk appended to `src/transport_fallback_tests.rs` - a hand edit would break the byte-compare
at `scripts/check-str0m-reconstruction.py:90`. The carrier choice is measured, not convenient: of the
twelve patches after #58, nine carry hunks in `src/session.rs`
(`livekit-fir-media-ssrc`, `frame-tracker-packet-events`, `livekit-publisher-twcc-feedback`,
`livekit-publisher-twcc-receipt-history`, `opus-outage-resume`, `retained-opus-nack-m-lines`,
`frame-vp9-logical-rtp-bytes`, `send-metering-and-first-packet-padding-drop`,
`probe-padding-binds-the-remb-owner-m-line`) and none rewrites the file #43
`actual-transport-fallback-observations.patch` creates, whose host digest is identical at all twelve
later steps. Patch identities moved with the fold: pristine pre-fold
`ad2755c21dc7e64d35b54104cd25829532b361bab01caa2d5763a7841cab17e8`, which is what the receipts above
bind at `SOURCE.json b5acd282a3e2008ac03df2894956d3804d5f7565d35b4888c4116b4121b0fcd1`, then this
batch's 11-observation fold `e92f874b1a94f89c259575ef1adcdcd3e442c1e2d2bc946382af82ae91a01e5c`, then
the final 13-observation fold `89f67da2172d2e80864a86e575295b2a731e92ccbec3a3eccb1e946623b563c5`. The
host file is newly declared by this entry (`base_files e06bd62627e88cff03a39ea3866a2fe99764c2762cc4dc108cae06528276f381`,
`source_files 5c0ed152ead8965c73c2f8ccbd12a1cc91b5476631b8e891f01738c4a7d2904d`) because patch 58 now
edits it, and `SOURCE.json` moves to `a582187264915145e1858c0e9d2e628a8ce12f54a585a9687526a830b4d2fd63`.
The gate still exits `0` with 70 patches / 58 files / 257 inputs, and `src/streams/receive.rs` stays
`7f765922e7f0e60dea286178cc0e33aa6503fb6f80c1af179e983634a31225d4` - the fold adds a test, no
behaviour.

The register is one predicate at `src/streams/receive.rs:661` (`if !packet.payload.is_empty()`),
so the falsification is a predicate-mutation campaign, not a removal: five arms over thirteen
labelled observations, each arm an isolated edit reverted byte-for-byte before the next
(`server/evidence/2026-11-30/spec0077-c114-vendor-rebuild/patch58_arms/logs/arm-*.log`).

| arm | predicate | diverged | arms fired |
| --- | --- | --- | --- |
| BASE | shipped `!packet.payload.is_empty()` | 0/13, exit 0 | - |
| M1_unconditional | `if true` | 3/13 | `blank_padding`, `aggregate_media_arrivals`, `red_empty_primary_frame_mode` |
| M2_never | `if false` | 6/13 | `primary_with_payload`, `malformed_drop_then_next_seq`, `padded_packet_with_media`, `repair_of_missing_seq`, `aggregate_media_arrivals`, `red_primary_with_payload_frame_mode` |
| M3_wire_len | `wire_payload_len > 0` | 1/13 | `red_empty_primary_frame_mode` |
| M4_pad_flag | `!header.has_padding` | 3/13 | `padded_packet_with_media`, `aggregate_media_arrivals`, `red_empty_primary_frame_mode` |

The first eleven observations are RTP-mode feeds that pair the register delta with the events the
published raw-packet surface delivers (`session.raw_packets`, `RawPacket::RtpRx`), so a packet the
register skips but the surface still shows is a recorded divergence rather than an assumption: a wire
duplicate of an already-received sequence counts 0 and publishes one event, a zero-pad-count packet is
rejected before both boundaries and publishes nothing, an OSN-only repair counts 0 and publishes a
2-byte prefix, and SSRC-0 probing counts 0. `M2_never` is the arm that proves the positive
observations can fail; `M4_pad_flag` is the one Go's `streamtracker_packet.go`-style reading (skip
padding) would produce, and it is red here on `padded_packet_with_media`, a padded packet that still
carries media.

`M3_wire_len` is the boundary this round had to name rather than paper over, and it was green on the
first 13-observation draft for a real reason. In RTP mode the depayloaded emptiness test and a
wire-length test are the same expression: `src/session.rs:1058` captures `wire_payload_len` from the
input buffer, `src/session.rs:1147` uses it only `if is_red && !self.rtp_mode`, and the `Arc<[u8]>`
handed to `make_rtp_packet` is the byte buffer the raw event later publishes, so `!payload.is_empty()`
and `wire_payload_len > 0` cannot differ on any RTP-mode feed. Two frame-mode arms close that gap:
with Opus RED in frame mode, `un_red` narrows the delivered payload to the primary block while the
metered length stays the whole wire, so an empty primary behind a three-byte redundant block counts 0
and still publishes one event of the full RED wire length, and the same encoder call with a two-byte
primary counts 1. Those two arms are what make the predicate observable and what `M3_wire_len` fails
on.

Retention stands, with the counterexample recorded so the next round does not re-derive it: the
register feeds `observe_layer_count` at `crates/rtc-media/src/forward.rs:500` and `:1204` and
`crates/rtc-media/src/one_dd_forward.rs:153`, and the raw-packet surface is not yet a substitute
because it also publishes what the register excludes (wire duplicates, SSRC-0 probes), so a port needs
a sequence and SSRC register of its own. `derive/fold58b.py` is the re-fold from the pristine patch,
`derive/mutate58.py` the campaign driver, and `derive/address_scan.py` the privacy sweep for this slot.

The `final_tree_reproduction` blocks in `SOURCE.json` were recorded after `cargo fmt -p rtc-media`
on the 73-patch tree, so their instrument counts describe that source state: `--lib red_` was
`65 passed; 0 failed; 1 ignored; 633 filtered out`, `--test receiver_feedback_runtime` was
`290 passed; 0 failed; 5 ignored`, and the candidate debug binary was re-bound to
`02b1869bbbaf1ec4f55559b76b7ba56c79bebc2f89a785d06c5bd9b4748745c0`. Of those, the
receiver-feedback figure still holds on the 72-patch tree (re-measured above), the
`--lib red_` count has moved with the new `rtc-media` tests, and the debug-binary hash
belongs to the 73-patch build and no longer identifies the tree; C109 re-binds candidate
binary digests in its own evidence slot rather than editing the C108 record.

Every patch the chain applies is a `SOURCE.json` entry, so the checker hash-compares every
declared patch and every patched file against the recorded digest - fifty-eight files on the
current seventy-patch chain, all reported `identical: true` in
`logs/reconstruction_after_25_ablation.log`; `frame-extension-metadata.patch` and
`bwe-observations.patch`
were applied without an entry of their own and are pinned by the C108 inventory pass. The replay
only ever read the declared order and skipped the digest of a patch it had no entry for, so
`scripts/check-str0m-reconstruction.py` now also requires the disk patch set to equal the declared
chain and makes the recorded-digest comparison unconditional. Each condition was shown to fail
before being relied on, and all three were re-shown on the 72-patch chain: an orphan
`zz-c109-gate-probe.patch` on disk reports
`patch files on disk and in the declared chain differ: undeclared=['zz-c109-gate-probe.patch'] missing=[]`,
a one-byte append to `probe-padding-binds-the-remb-owner-m-line.patch` reports
`patch hash undeclared or differs: probe-padding-binds-the-remb-owner-m-line.patch`, and moving
that same patch off disk - the direction the C108 pass did not exercise, a chain that names a file
the replay cannot find - reports `… missing=['probe-padding-binds-the-remb-owner-m-line.patch']`.
The patch was restored byte-identically (`bcb17b4a…`) and the gate re-runs at exit `0`.

Move-back classification against the pinned upstream public surface: the RED pass-through was
class A minus one widening (seams exist at `enable_raw_packets`/`RtpRx` and `StreamTx::write_rtp`
in released 0.24.1; `StreamTx::next_seq_no()` is only reachable through the AV1 patch) and C109
closed the one objection that kept it - the sequence counter is shared through
`StreamTx::next_seq_no()`, so a direct write and a `Writer::write` packet number one stream from
one counter. The writer budget that C111-b retired was class A with no widening at all:
`RtcConfig::set_sctp_max_buffered_amount(usize)` already exists in the pinned tree
(`config.rs:700`, defaulted at `:896` from `sctp/mod.rs:32` `DEFAULT_MAX_BUFFERED_AMOUNT =
128 * 1024`, applied at `lib.rs:1263 sctp.set_max_buffered_amount(...)`), and the patch's own
per-call `available` argument was dead flexibility - both production callers passed `usize::MAX`
at the pre-retirement commit. The aggregate left-New producer that C112-b retired was the same
shape: the liveness question the patch answered internally is asked through released API at the
call site (`Rtc::is_alive`, `pub fn` in `references/crates/str0m-0.24.1/src/lib.rs:1322`). The probe
binding, the padding-admission parser gate and the ALR acknowledgement feed stay class B, because
the decision runs on `pub(crate)` state before any public event can name it. The SNAP answer gate
is class B for the opposite reason - its input is public and *already* passed by the application
(`engine.rs:353 .set_snap_enabled(warp)`, builder setter `config.rs:813`), and what is missing is the
vendor's own use of it on the answer path: `Rtc::sctp` is a private field (`lib.rs:931` in the
vendored tree, `:911` in the released one), so the released
`RtcSctp::disable_pending_snap()` (`sctp/mod.rs:506`) cannot be reached to undo the state the
answer creates. Removing that patch would move the divergence into the SDP a real peer reads,
which the ablation arm above measures.

## Explicit periodic ALR demand policy and reset cooldown retired from the vendor tree (C115-b)

`periodic-alr-demand-policy.patch` (`a314892716bbef270f8afa9bd624fdea944f8878b4ec19d8d17db0df2a59bd01`,
chain position 9 of the seventy-patch C114 chain) and `periodic-alr-reset-cooldown.patch`
(`a6f399e3b350cce4e9343bc8dc9f4bf54d09a703ed74f0a6fa63439418539584`, position 10) are no longer
applied, so the chain is sixty-eight patches and `SOURCE.json` re-declares from
`bcb4e34b…` to `77b00e1a87c1258eef84b9a6261558b894a5b97db1cb151daca4701a41d9cb73`. The demand
policy added the only opt-out the vendor surface had for periodic ALR probing - a public
`set_periodic_alr_probing(bool)` on `Bwe`, `BweApi` and the `Session` relay, the
`periodic_alr_enabled` / `periodic_alr_not_before` fields in the probe controller, and the
`ProbeKind::PeriodicAlr` admission gate - and the reset cooldown existed only to keep that
toggle's state coherent across estimator resets (`periodic_alr_policy` +
`restore_periodic_alr_policy`). The patch's own doc comment says the toggle defaults to
enabled, so removing it does not change what str0m probes by default: upstream's
`scheduled_periodic_alr` (control.rs:82), `maybe_periodic_alr` (control.rs:431) and
`ProbeKind::PeriodicAlr` (cluster.rs:67) stay, as do the upstream tests that exercise them
(control.rs:1089, :1120) and the leaky-bucket upstream test at leaky.rs:595.

Nothing in the product ever turned the knob off. The corrected C114-i4 triage already counted
`periodic-alr-demand-policy.patch` as the single `test_only` row over seventy - no occurrence of
any declared name in `crates/*/src` - and `periodic-alr-reset-cooldown.patch` as
dependency-blocked with no new export at all, so the pair was dead flexibility: a gate that no
caller closes, plus a reset path for that gate. The six names leave the surface, the Pacer's
`cancel_periodic_alr_probes` hook goes with them, and the three vendor tests that pinned the
toggle (`periodic_policy_removes_only_periodic_pending_and_preserves_validation_initial`,
`periodic_policy_disabled_timeout_does_not_spin_and_reenable_has_fresh_interval`,
`periodic_reenable_deadline_survives_estimator_reset_without_renewal`) are deleted with it, as is
the rtc-media discriminator
`actual_periodic_policy_cancels_queued_padding_preserves_validation_and_reset_policy` in
`crates/rtc-media/tests/bwe_validation.rs`. `application-managed-probing.patch` is regenerated
(`1386f698bdc9c9d266b5e81dba68e223d361c473b1225b72ebdd54cf237b73e1`) because its diff base
changed, nothing else in the chain is touched.

The ablation is measured, not asserted. Removing the demand policy alone leaves a tree whose
probe controller digests `6b8cc90a…` and still compiles with the reset cooldown's policy restore
present, so the two patches are separable; removing both lands at `79fde7b4…`, and the final
tree and its re-apply check are byte-identical to that (`T_final`, `T_final_readd`). The old
apply of the pair digested `5f6679dd…` (`T11_old` = `T12_old`) and the hunks re-derived from the
real retired patches digest `d526e150…` (`T11_real`). On the retired tree the vendor suite runs
`884 passed; 0 failed; 5 ignored; 1 filtered out` (was 887) and bwe_validation runs
`10 passed; 0 failed` (was 11); the reconstruction gate replays PASS with 58 exact files over
257 originals, the published input manifest unchanged at `131b4880…`, and a temporary rtc-media
probe calling `rtc.bwe().set_periodic_alr_probing(false)` fails to compile with
`error[E0599]: no method named 'set_periodic_alr_probing' found for struct 'Bwe<'a>'` (exit
101) - the retirement is load-bearing, not cosmetic. Receipts, logs and the tree digests are in
`livekit-docs/server/evidence/2026-12-01/spec0077-c115-vendor-retire/ablation/`, the
reconstruction record in that slot's `logs/reconstruction_68.json`. Renumbering moved 60 of the
67 surviving register rows and left 8 unchanged; the two SOURCE entries
`periodic_alr_demand_policy` and `periodic_alr_reset_cooldown` are deleted, and the negative
controls re-ran clean on the updated constants (NC2 expects chain 55, NC7 expects the register-21
stop-rule miss at 19) with `NEGATIVE_CONTROLS_OK`.

## Unit tests inside the patch chain now run in CI (C109-f6)

47 patches add 136 `#[test]` functions *inside* the `str0m` package (`src/**`,
not `tests/`). The product workspace excludes every `vendor/*` path, so
`cargo test --workspace` never compiled them and the CI quality chain said
nothing about them. They now run through the workspace root at
`vendor/Cargo.toml`, which is the only shape that resolves `is`, `dimpl` and
`sctp-proto` to the patched forks the str0m sources require: against the
registry releases the library itself does not build - 17 `no method named …`
errors over 15 distinct methods, e.g. `Association::restart_generation`,
`TransportConfig::with_min_cwnd`, `IceAgent::set_sped_enabled`.
Running cargo directly on `vendor/str0m` compiles the crate but picks the
registry graph, and copying the package elsewhere breaks
`src/rtp/header.rs`, whose `include_str!("../../../../tests/oracles/…")` needs
the package at exactly this depth. Measured on `aba0848`:

```
CARGO_TARGET_DIR=target/vendor-str0m cargo test --locked \
  --manifest-path vendor/str0m/Cargo.toml --lib \
  --no-default-features --features rust-crypto
test result: FAILED. 884 passed; 1 failed; 5 ignored; 0 measured; finished in 4.76s
```

`rust-crypto` is the provider `crates/rtc-crypto` injects into str0m; without
any provider 48 of the 49 failures are one `crypto/mod.rs:53` panic, not
136 real verdicts. `_internal_test_exports` changes nothing at this tier
(884/5/1 either way), and `--lib` is forced: the fork's own `tests/data/*.pcap`
fixtures are not committed here, so 7 of its 77 integration targets cannot build
at all.

The one red is `packet::red::test::red_sender_labels_only_wrapped_bytes_with_the_red_payload_type`,
added by patch 69. It asserts `bytes[0] & 0x80 == 0x80` two lines before
asserting the frame carries only the primary payload, and the encoder it
documents legitimately emits the redundant block *first* (`blocks.reverse()`
in `wrap`), so the expected `&[0x88; 40]` is really `[0x77; 40] ++ [0x88; 40]`.
`git log -- src/packet/red.rs` shows only `00f0d93` (C73) and the initial
import: the assertion has never been executed, which is why the gate ships as a
scoped `--skip` plus an inverted `--exact` canary step rather than a silent
exemption. Fixing the assertion means editing vendor source, which moves the
frozen candidate and re-binds the 72-patch reconstruction digests, so it is
filed as an open item instead of being folded into this gate.

## Register numbers vs chain positions (C114-i4, re-derived in C115-b)

Two numbering systems coexist in this file. The prose headings above carry the **register** number, the
order in which the patch was authored and written up. Every machine record - the longest
`reconstruction.sequential_patches` list in `SOURCE.json`, `scripts/check-str0m-reconstruction.py`, the
index below, and the C108/C109/C111/C112/C114 evidence slots - keys on the **chain position** instead.
They are not the same integer, and a citation like "patch 25" is therefore ambiguous: the register names
`keyframe-skip-ahead-after-gap.patch`, while chain step 25 is `opus-nack-primary-retransmit.patch`. The
chain grew by later insertions and lost five patches to retirement (C109
`go-red-passthrough-on-negotiated-protected-pt.patch`, C111-b `data-track-writer-budget.patch`, C112-b
`original-peer-connection-started.patch`, C115-b the authored registers 9 and 10, the periodic ALR demand
policy and reset cooldown). The net effect is three clean offsets: registers 11-19 sit two steps low,
because authored registers 9 and 10 are the C115-b retirement; registers 21-23 sit three steps low, because
authored register 20 was the C111-b retirement while the inserted `ordinary-data-write-pending.patch` has no
numbered heading of its own; register 24 sits two steps low and registers 25-34 sit 27 steps high, the net
of the media patches inserted between them and the SCTP block.

<!-- C115-b register-to-chain table (generated by derive/numbering_seams.py) -->
| reg | chain | patch | = | heading title |
|---:|---:|---|:--:|---|
| 4 | 4 | `googcc-robust-throughput.patch` | yes | Google default robust throughput |
| 5 | 5 | `probe-timing-accuracy.patch` | yes | Probe timing and feedback accuracy |
| 6 | 6 | `bounded-sustained-validation.patch` | yes | Bounded sustained validation |
| 7 | 7 | `validation-pacing-correction.patch` | yes | Coarse-timer validation correction |
| 8 | 8 | `validation-scheduling-credit.patch` | yes | Irregular-wake scheduling credit |
| 11 | 9 | `normal-media-low-latency-pacing.patch` | no | Product low-latency normal-media pacing |
| 12 | 10 | `application-managed-probing.patch` | no | Explicit application-managed discovery |
| 13 | 11 | `incoming-twcc-metadata.patch` | no | bounded incoming TWCC metadata |
| 14 | 12 | `validation-credit-measurement-segments.patch` | no | Actual discarded-credit measurement boundaries |
| 15 | 13 | `matched-feedback-propagation-rtt.patch` | no | Matched-feedback propagation RTT observation |
| 16 | 14 | `validation-proof-floor-and-pacing.patch` | no | Explicit validation proof floor and pacing experiment |
| 17 | 15 | `independent-remote-padding.patch` | no | Independent RemoteBWE padding and outgoing-only TWCC gate |
| 18 | 16 | `receive-srtp-auth-tag.patch` | no | exact installed receive SRTP authentication overhead |
| 19 | 17 | `external-feedback-boundaries.patch` | no | external feedback boundaries and authenticated compound admis... |
| 21 | 18 | `sctp-source-options-and-advertised-limit.patch` | no | SCTP source options and local advertised capability |
| 22 | 19 | `independent-source-sctp-policy.patch` | no | carry explicit application source-PR policy independently of... |
| 23 | 20 | `source-sctp-wire-alignment.patch` | no | source SCTP wire alignment |
| 24 | 22 | `snap-answer-requires-local-optin.patch` | no | SNAP answer requires local opt-in |
| 25 | 52 | `keyframe-skip-ahead-after-gap.patch` | no | keyframe skip-ahead after a gap |
| 26 | 53 | `rtcp-feedback-intersection.patch` | no | RTCP feedback intersection |
| 27 | 54 | `answer-in-offer-order.patch` | no | opt-in answer codec order follows the offer |
| 28 | 55 | `nack-throttle-until-keyframe.patch` | no | NACK throttle until keyframe |
| 29 | 56 | `media-packet-arrival-counter.patch` | no | media packet arrival counter |
| 30 | 57 | `livekit-fir-media-ssrc.patch` | no | LiveKit FIR media SSRC admission |
| 31 | 58 | `frame-tracker-packet-events.patch` | no | authenticated RTP packet events for frame tracking |
| 32 | 59 | `livekit-publisher-twcc-feedback.patch` | no | publisher transport-wide feedback |
| 33 | 60 | `livekit-publisher-twcc-receipt-history.patch` | no | publisher TWCC receipt history |
| 34 | 61 | `opus-outage-resume.patch` | no | immediate Opus resume after a qualified outage |
<!-- end C115-b table -->


The table is generated from repository bytes, not transcribed. Register numbers come from the heading text
(the four heading styles this file uses: `## Patch N:`, `## N.`, `## <ordinal> patch`,
`## <title> (Nth sequential patch)`, plus one bare numbered list item at register 22); chain positions come
from `SOURCE.json`; and each register binds to the first `.patch` file named inside **its own region**,
where a region ends at the next heading or the next numbered list item. Without that boundary the
`## Proposed patch21` heading - which named no file when it was written - would have silently inherited
`independent-source-sctp-policy.patch` from the register-22 list item below it and reported a false
agreement. Chain steps 1-3 have no numbered heading at all (`frame-extension-metadata.patch` is introduced
in the preamble and the other two under unnumbered "Independent patch" headings), which is why the bridge
starts at 4.

A `no` row is a citation hazard, not a defect in the chain: the register is history and the position is the
machine key. New write-ups name the file and the chain step, not a bare number.

Reproduce or check this block from
`livekit-docs/server/evidence/2026-11-30/spec0077-c114-vendor-rebuild/numbering_seams/`:

```text
python3 derive/numbering_seams.py --repo <livekit-rs> --selftest        # predicates shown discriminating
python3 derive/numbering_seams.py --repo <livekit-rs> --emit-table      # regenerate this table
python3 derive/numbering_seams.py --repo <livekit-rs> --check-numbering # NUMBERING_OK, or refusal
python3 derive/numbering_seams.py --repo <livekit-rs>                  # receipts + tables + CHECKS_OK
python3 derive/numbering_seams.py --repo <livekit-rs> --check-claims   # every number cited here re-derived
python3 derive/negative_controls.py                                    # NC1..NC8 + NEGATIVE_CONTROLS_OK
python3 derive/address_scan.py                                         # exit 0: no routable IPv4 filed
python3 derive/file_index.py                                           # raw digests + filing index (run last)
```

The C115-b re-derivation of this block - the sixty-eight-position chain, the updated NC2/NC7
constants and the receipts/tables listing them - is filed at
`livekit-docs/server/evidence/2026-12-01/spec0077-c115-vendor-retire/numbering_seams/`; the
older slot keeps the C114-era derivation with the full derive set (`address_scan.py`,
`file_index.py`).

`--check-numbering` refuses on three conditions: a filed row that the derivation does not produce, a
derived row that the filed table omits, and any register heading whose first named `.patch` is not in the
current chain (a retired or misspelled name). Editing one number in the table is enough to see it fail.
`--check-claims` re-derives the 13 checks this section cites (chain length, the bucket split, the C108
cross-check, the three drift blocks, the census, the ambiguity count, the single widening, the two C108
module-name rows) and prints the raw evidence lines, so a claim that stops being true fails the gate instead
of rotting in prose.

### Upstream-subtraction rule and a vacuous-scan finding (C114-i4)

The same slot inventories what each patch adds to the public surface of `str0m`, and that inventory needs a
rule for "novel" that survives review. The first version subtracted any upstream-declared name of any kind.
It was **vacuous in the opposite direction from the one it looked like**: the declaration patterns were
written for diff text (`^+\s*pub fn …`) and were then applied to plain upstream source, where the leading
`+` never occurs. Measured: 0 hits across 122 upstream files, so nothing was ever subtracted and the "novel"
count was just the raw declaration count. The fixed census (`^`-anchored, scanned over
`references/crates/str0m-0.24.1/src`) finds 256 types, 591 methods, 49 consts, 264 fields and 198
non-`pub` functions upstream.

Subtraction is now limited to the two namespaces where a repeated name really is the same item: **types and
consts**. Across all 70 chain patches that removes **zero** seam names — 334 seam-kind declarations collapse
to 332 novel names purely because two names each appear under two kinds (`bwe-observations.patch`/`kind`,
`frame-vp9-logical-rtp-bytes.patch`/`logical_rtp_bytes`). The claim gate asserts the removal is 0 and that
`chain_seam_names` equals the sum of the per-patch lists, so if a future patch does introduce a
upstream-named type, the gate moves and the reason is visible.

For `fn`/field kinds a bare-name collision is *not* proof of non-novelty: upstream declares `pub fn foo` on
some type, a patch declares `pub fn foo` on another, and both are real distinct seams. Those 39 names across
20 patches are filed as `ambiguous_collisions` rather than silently dropped — dropping them by bare name
would have removed `validation-pacing-correction.patch` from `product_called` (52 → 51) for a reason that
proves nothing. One case the collision *is* meaningful, and is checked separately: when a patch's own diff
carries `-pub(crate) fn X` and `+pub fn X`, the patch widens an upstream item's visibility instead of adding
a seam. Exactly one exists in the chain — position 47, `av1-original-packet-send-padding-and-clock.patch`,
on `next_seq_no`, which corroborates the provenance recorded in C109-g1.

Final seam buckets, after the fix: 52 `product_called`, 17 `signature_edit_or_private`, 1 `test_only`
(`periodic-alr-demand-policy.patch`), 0 `unused`. That triage agrees with the C108 filing except for two
rows, and both are name-attribution differences rather than behaviour changes. C108 built its name lists
from `+` lines, so it counted **module names** as seams: `remote_feedback` (`external-feedback-boundaries.patch`,
chain 19, from `+mod remote_feedback;`) and `media_telemetry` (`logical-rtp-node-telemetry.patch`, chain 29,
from `+mod media_telemetry;`). A module is not a declaration, so this census cannot list them — and the
"called in src" verdict C108 attached to those two names was reading an unrelated same-spelling identifier:
in product code `remote_feedback` occurs as a struct field (`crates/rtc-media/src/regression.rs:2689`
`t.remote_feedback`), and `media_telemetry` occurs only inside a comment that cites the vendor path
(`crates/rtc-media/src/regression/media_counting_boundary.rs:417`). The gate pins the pair, so a third such
drift is caught instead of silently re-bucketing a patch.

## Declared patch index (C109-e2, renumbered in C111-b, C112-b and C115-b)

Every patch the chain declares, in reconstruction order, with the `SOURCE.json` key that
carries it and the status now recorded there. 32 of these filenames appeared nowhere in this
document before the index: a reader could see a behaviour described in prose without being
able to tell whether a patch file implemented it. C109-e2 published 72 rows; C111-b removed
`data-track-writer-budget.patch` from the chain, C112-b removed
`original-peer-connection-started.patch` and C115-b removed
`periodic-alr-demand-policy.patch` and `periodic-alr-reset-cooldown.patch`, so the
surviving rows shifted down, and the SPEC-0079 U1d RTX-budget append adds one back, so the
table now declares 69. Eight names do appear above and
are *not* in the chain: `go-red-passthrough-on-negotiated-protected-pt.patch` (retired
from the vendor tree), `data-track-writer-budget.patch` (retired from the vendor tree in
C111-b), `original-peer-connection-started.patch` (retired from the vendor tree in
C112-b), `periodic-alr-demand-policy.patch` and `periodic-alr-reset-cooldown.patch`
(retired from the vendor tree in C115-b),
`pion-rtp-header-observation-formatting.patch` (folded into
`pion-rtp-padding-admission-parity.patch`), `normal-pacing-pre-quantized.patch` and
`zz-c109-gate-probe.patch` (a gate artefact, not a retained input).

| # | patch | SOURCE.json key | status |
|---:|---|---|---|
| 1 | `frame-extension-metadata.patch` | `frame_extension_metadata` | IMPLEMENTED |
| 2 | `bwe-observations.patch` | `bwe_observations` | IMPLEMENTED |
| 3 | `googcc-alr-ack.patch` | `googcc_alr_ack` | IMPLEMENTED_NOT_RUN |
| 4 | `googcc-robust-throughput.patch` | `googcc_robust_throughput` | IMPLEMENTED_NOT_RUN |
| 5 | `probe-timing-accuracy.patch` | `probe_timing_accuracy` | IMPLEMENTED_NOT_RUN |
| 6 | `bounded-sustained-validation.patch` | `bounded_sustained_validation` | IMPLEMENTED_NOT_RUN |
| 7 | `validation-pacing-correction.patch` | `validation_pacing_correction` | IMPLEMENTED |
| 8 | `validation-scheduling-credit.patch` | `validation_scheduling_credit` | IMPLEMENTED |
| 9 | `normal-media-low-latency-pacing.patch` | `normal_media_low_latency_pacing` | IMPLEMENTED |
| 10 | `application-managed-probing.patch` | `application_managed_probing` | IMPLEMENTED |
| 11 | `incoming-twcc-metadata.patch` | `incoming_twcc_metadata` | IMPLEMENTED |
| 12 | `validation-credit-measurement-segments.patch` | `validation_credit_measurement_segments` | IMPLEMENTED_NOT_RUN |
| 13 | `matched-feedback-propagation-rtt.patch` | `matched_feedback_propagation_rtt` | IMPLEMENTED |
| 14 | `validation-proof-floor-and-pacing.patch` | `validation_proof_floor_and_pacing` | IMPLEMENTED |
| 15 | `independent-remote-padding.patch` | `independent_remote_padding` | IMPLEMENTED_NOT_RUN |
| 16 | `receive-srtp-auth-tag.patch` | `receive_srtp_auth_tag` | IMPLEMENTED_NOT_RUN |
| 17 | `external-feedback-boundaries.patch` | `external_feedback_boundaries` | IMPLEMENTED_NOT_RUN |
| 18 | `sctp-source-options-and-advertised-limit.patch` | `sctp_source_options` | VERIFIED_FUNCTIONAL_SUBSCOPE_BROADER_SCTP_OPEN |
| 19 | `independent-source-sctp-policy.patch` | `independent_source_sctp_policy` | VERIFIED_FUNCTIONAL_SUBSCOPE_BROADER_SCTP_OPEN |
| 20 | `source-sctp-wire-alignment.patch` | `source_sctp_wire_alignment` | VERIFIED_FUNCTIONAL_SUBSCOPE_BROADER_SCTP_OPEN |
| 21 | `ordinary-data-write-pending.patch` | `ordinary_data_write_pending` | VERIFIED_FUNCTIONAL_SUBSCOPE_ORDINARY_WRITER_OPEN_DATATRACK_BLOCKING |
| 22 | `snap-answer-requires-local-optin.patch` | `snap_answer_local_optin` | VERIFIED_FUNCTIONAL_SUBSCOPE_SNAP_ANSWER_OPT_IN |
| 23 | `opus-nack-primary-retransmit.patch` | `opus_nack_primary_retransmit` | IMPLEMENTED_NOT_RUN |
| 24 | `association-restart-generation.patch` | `association_restart_generation` | IMPLEMENTED_NOT_RUN |
| 25 | `warp-sped-dtls-in-stun.patch` | `warp_sped` | IMPLEMENTED_NOT_RUN |
| 26 | `native-media-debug-observations.patch` | `native_media_debug` | IMPLEMENTED_NOT_RUN |
| 27 | `logical-rtp-node-telemetry.patch` | `logical_node_traffic` | IMPLEMENTED_NOT_RUN |
| 28 | `bidirectional-sequence-nack-telemetry.patch` | `bidirectional_sequence_nack_telemetry` | IMPLEMENTED_NOT_RUN |
| 29 | `receiver-source-delta-windows.patch` | `receiver_source_delta_traffic` | IMPLEMENTED_NOT_RUN |
| 30 | `actual-receiver-report-rtt-producer.patch` | `actual_receiver_report_rtt` | IMPLEMENTED_NOT_RUN |
| 31 | `source-timestamp-admission-restart.patch` | `source_timestamp_admission_restart` | IMPLEMENTED_NOT_EXECUTED |
| 32 | `unmanaged-bwe-sender-media-boundaries.patch` | `unmanaged_bwe_media_boundaries` | IMPLEMENTED_NOT_EXECUTED |
| 33 | `original-packet-forwarding-timing-cohort.patch` | `original_packet_forwarding_timing` | IMPLEMENTED_NOT_EXECUTED |
| 34 | `transport-feedback-before-media-dedup.patch` | `transport_feedback_before_media_dedup` | IMPLEMENTED_NOT_EXECUTED |
| 35 | `per-packet-svc-forwarding-admission-metadata.patch` | `per_packet_svc_forwarding_admission_metadata` | SOURCE_ONLY_NOT_EXECUTED |
| 36 | `sparse-independent-vp9-and-profile-keyframes.patch` | `sparse_independent_vp9_and_profile_keyframes` | SOURCE_ONLY_NOT_EXECUTED |
| 37 | `ice-nomination-acceptance-waits.patch` | `ice_nomination_acceptance_waits` | SOURCE_ONLY_NOT_COMPILED_NOT_RUN |
| 38 | `vp9-temporal-component-packetization.patch` | `vp9_temporal_component_packetization` | SOURCE_ONLY_NOT_COMPILED_NOT_RUN |
| 39 | `vp9-original-reference-translation.patch` | `vp9_original_reference_translation` | SOURCE_ONLY_NOT_COMPILED_NOT_RUN |
| 40 | `authenticated-original-packet-rate-observer.patch` | `authenticated_original_packet_rate_observer` | IMPLEMENTED_NOT_RUN |
| 41 | `actual-transport-fallback-observations.patch` | `actual_transport_fallback_observations` | SOURCE_ONLY_NOT_COMPILED_NOT_RUN |
| 42 | `original-video-packet-observer-real-poll-lifecycle.patch` | `original_packet_real_poll_lifecycle` | SOURCE_ONLY_NOT_RUN |
| 43 | `original-packet-observer-duplex-srtp-readiness.patch` | `original_packet_observer_duplex_srtp_readiness` | IMPLEMENTED_NOT_RUN |
| 44 | `selected-ice-last-received-observation.patch` | `selected_ice_last_received_observation` | SOURCE_ONLY_NOT_COMPILED_NOT_RUN |
| 45 | `av1-original-packet-send-padding-and-clock.patch` | `av1_original_packet_send_padding_and_clock` | IMPLEMENTED_NOT_RUN |
| 46 | `selected-ice-receive-lifetime-and-restart-epochs.patch` | `selected_ice_receive_lifetime_and_restart_epochs` | SOURCE_ONLY_NOT_COMPILED_NOT_RUN |
| 47 | `original-packet-sender-reserved-counter-fixture.patch` | `original_packet_sender_reserved_counter_fixture` | IMPLEMENTED_NOT_RUN |
| 48 | `selected-ice-timeout-duration-qualification.patch` | `selected_ice_timeout_duration_qualification` | SOURCE_ONLY_NOT_COMPILED_NOT_RUN |
| 49 | `receiver-rate-lifetime-identity.patch` | `receiver_rate_lifetime_identity` | IMPLEMENTED_NOT_RUN |
| 50 | `primary-padding-receive-order.patch` | `primary_padding_receive_order` | IMPLEMENTED_NOT_RUN |
| 51 | `dd-logical-rtp-rate-bytes.patch` | `dd_logical_rtp_rate_bytes` | IMPLEMENTED_NOT_RUN |
| 52 | `keyframe-skip-ahead-after-gap.patch` | `keyframe_skip_ahead_after_gap` | VERIFIED_FUNCTIONAL_SUBSCOPE_VP8_VP9_KEYFRAME_RECOVERY |
| 53 | `rtcp-feedback-intersection.patch` | `rtcp_feedback_intersection` | VERIFIED_FUNCTIONAL_SUBSCOPE_OPUS_NACK_NEGOTIATION |
| 54 | `answer-in-offer-order.patch` | `answer_in_offer_order` | VERIFIED_FUNCTIONAL_SUBSCOPE_OPT_IN_ANSWER_CODEC_ORDER |
| 55 | `nack-throttle-until-keyframe.patch` | `nack_throttle_until_keyframe` | VERIFIED_FUNCTIONAL_SUBSCOPE_OPT_IN_NACK_THROTTLE |
| 56 | `media-packet-arrival-counter.patch` | `media_packet_arrival_counter` | VERIFIED_FUNCTIONAL_SUBSCOPE_READ_ONLY_COUNTER |
| 57 | `livekit-fir-media-ssrc.patch` | `livekit_fir_media_ssrc` | IMPLEMENTED_AUTHENTICATED_PACKET_REGRESSION |
| 58 | `frame-tracker-packet-events.patch` | `frame_tracker_packet_events` | IMPLEMENTED |
| 59 | `livekit-publisher-twcc-feedback.patch` | `livekit_publisher_twcc_feedback` | IMPLEMENTED |
| 60 | `livekit-publisher-twcc-receipt-history.patch` | `livekit_publisher_twcc_receipt_history` | IMPLEMENTED |
| 61 | `opus-outage-resume.patch` | `opus_outage_resume` | IMPLEMENTED |
| 62 | `retained-opus-nack-m-lines.patch` | `retained_opus_nack_m_lines` | IMPLEMENTED |
| 63 | `frame-vp9-logical-rtp-bytes.patch` | `frame_vp9_logical_rtp_bytes` | IMPLEMENTED |
| 64 | `ice-local-preference-hook.patch` | `ice_local_preference_hook` | IMPLEMENTED |
| 65 | `go-red-encoder-parity-and-primary-payload-type.patch` | `go_red_encoder_parity_and_primary_payload_type` | IMPLEMENTED |
| 66 | `pion-rtp-padding-admission-parity.patch` | `pion_rtp_padding_admission_parity` | IMPLEMENTED |
| 67 | `send-metering-and-first-packet-padding-drop.patch` | `send_metering_and_first_packet_padding_drop` | IMPLEMENTED |
| 68 | `probe-padding-binds-the-remb-owner-m-line.patch` | `probe_padding_binds_the_remb_owner_m_line` | IMPLEMENTED |
| 69 | `rtx-budget-newest-first-retransmit-cap.patch` | `rtx_budget_newest_first_retransmit_cap` | IMPLEMENTED |
| 70 | `flexfec-repair-stream-ingest.patch` | `flexfec_repair_stream_ingest` | IMPLEMENTED |
| 71 | `flexfec-repair-stream-egress.patch` | `flexfec_repair_stream_egress` | IMPLEMENTED |

* 7 entries still carry a not-compiled status while their patch sits in the chain
  above (`ice_nomination_acceptance_waits`, `vp9_temporal_component_packetization`, `vp9_original_reference_translation`, `actual_transport_fallback_observations`, `selected_ice_last_received_observation`, `selected_ice_receive_lifetime_and_restart_epochs`, `selected_ice_timeout_duration_qualification`). Those labels predate the current chain, so each needs a human
  reading of the slot that wrote it before it is changed.

* `application_managed_probing` records a verification that cites a scratch `/tmp` path. It is left as written
  history; no field written by the C109-e2 fill does.

`receive_srtp_auth_tag.exact_files_sha256["src/rtp/srtp.rs"]` keeps a historical literal no
retained input reproduces, and `external_feedback_boundaries.historical_checkpoint_note` is the
only record that explains it. The audit's `prefix_check.py` accepts that mismatch only while the
note declares the path, quotes the literal, states the measured replay digest and the vendored
file matches it; deleting the note turns the entry `UNEXPLAINED` and fails that check.
