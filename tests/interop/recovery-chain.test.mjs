// Falsifiability suite for the #432 recovery-chain readers. run.mjs scores real legs with these exact
// functions, so a reader that cannot tell a frozen stream from a delivered one, or a path the wall never
// bit from a recovered one, would silently make the whole four-point claim vacuous. Fixture lines go
// through the same envelope the server emits (`ts\tLEVEL\ttarget\tfile:line\tmessage\t{json}`).
import test from 'node:test';
import assert from 'node:assert/strict';
import { CHAIN_ARMS, DEADLINES, P4_FRAMES_AFTER_DELIVERY, SEED_CAPACITY_BPS, STAGES, RecoveryChainTracker, activeVideoDelivery, alignSampleClock,
  bindTransportsToClients, chainArmFailures, chainGateFailures, chainSettled, deadlinesForWindow, engineFromLabel, evaluatePath,
  rustSettled, rustFeedback, rustAlloc, goAllocation, parseServerRecords, recoveryScenario, replayCapture, runScenario, scenarioCapture,
  SCENARIO_PATHS } from './recovery-chain.mjs';
import { CONTROLS, runControls, selftestCaptures } from './chain-record-controls.mjs';

const rtp = (ssrc, frames, width) => ({ type: 'inbound-rtp', ssrc, framesReceived: frames, frameWidth: width });

test('the growing stream wins over a frozen top-layer object, so a stale tail cannot read as delivery', () => {
  const before = [rtp(111, 900, 960), rtp(222, 400, 318)];
  const after = [rtp(111, 900, 960), rtp(222, 412, 318)];
  const read = activeVideoDelivery(before, after);
  assert.equal(read.ssrc, 222);
  assert.equal(read.framesDelta, 12);
  assert.equal(read.receivedWidth, 318);
  // The 960 is still what the frozen object reports, which is the evidence the stale-tail reason needs.
  assert.equal(read.maxObservedWidth, 960);
  assert.equal(read.stalled, false);
});

test('a tick where nothing advanced is stalled rather than the width the stats object still carries', () => {
  const frozen = [rtp(111, 900, 960), rtp(222, 400, 318)];
  const read = activeVideoDelivery(frozen, frozen.map(row => ({ ...row })));
  assert.equal(read.stalled, true);
  assert.equal(read.framesDelta, 0);
  assert.equal(read.receivedWidth, null, 'a stalled read must not name a delivered width');
  assert.equal(read.maxObservedWidth, 960);
});

test('a stream with no previous sample is not credited with growth from zero', () => {
  const read = activeVideoDelivery([rtp(111, 900, 960)], [rtp(111, 900, 960), rtp(333, 5000, 635)]);
  assert.equal(read.stalled, true);
  assert.equal(read.ssrc, null);
});

test('the transport join needs a value-and-time pair, not a shared capacity value alone', () => {
  const commit = (client, committedBps, atMs) => ({ client, committedBps, atMs });
  const grant = (transport, capacityBps, atMs) => ({ engine: 'rust', transport, capacityBps, atMs });
  const shared = Array.from({ length: 10 }, (_, i) => commit(0, 500000, 1000 + i * 200));
  const strong = Array.from({ length: 10 }, (_, i) => grant('1', 500000, 1000 + i * 200));
  assert.equal(bindTransportsToClients({ grants: strong, commits: shared }).table[0].verdict, 'bound');
  // Same values, but every pair lands within the window for two clients: ambiguous, so unusable as fact.
  const contested = [...shared, ...Array.from({ length: 10 }, (_, i) => commit(1, 500000, 1000 + i * 200))];
  assert.equal(bindTransportsToClients({ grants: strong, commits: contested }).table[0].client, null);
  // Enough votes but no margin between the top two candidates.
  const split = [...shared, ...Array.from({ length: 8 }, (_, i) => commit(1, 700000, 1000 + i * 200))];
  const rows = [...strong, ...Array.from({ length: 8 }, (_, i) => grant('1', 700000, 1000 + i * 200))];
  const weak = bindTransportsToClients({ grants: rows, commits: split }).table[0];
  assert.equal(weak.verdict, 'weak-margin');
  assert.equal(weak.client, null);
  // One distinct capacity is the seed-pinned shape: the ladder never moved, so nothing separates it.
  const pinned = bindTransportsToClients({ grants: strong.slice(0, 3), commits: shared.slice(0, 3) });
  assert.notEqual(pinned.table[0].verdict, 'bound');
});

test('a climb with no paired probe completion fails P1 instead of reading as an unexplained gauge move', () => {
  const wall = 1_800_000_000_000;
  const restore = wall + 18000;
  const commits = [{ client: 0, atMs: wall - 8000, committedBps: 4000000 },
    { client: 0, atMs: wall + 2000, committedBps: 20000 }, { client: 0, atMs: wall + 4000, committedBps: 20000 },
    { client: 0, atMs: restore + 5000, committedBps: 60000 }, { client: 0, atMs: restore + 7000, committedBps: 60000 }];
  const grants = [{ client: 0, atMs: wall - 8000, rank: 2, deficient: false, costBps: 1800000 },
    { client: 0, atMs: wall + 2000, rank: 0, deficient: true, costBps: 1800000 },
    { client: 0, atMs: restore + 5000, rank: 2, deficient: false, capacityBps: 60000 }];
  const observed = Array.from({ length: 60 }, (_, i) => ({ atMs: wall - 20000 + i * 1000,
    receivedWidth: i < 50 ? 318 : 960, framesDelta: 8, receivedFrames: 100 + i * 8,
    presentedFrames: 400 + i * 15, presentedWidth: i < 50 ? 318 : 960 }));
  const path = completion => evaluatePath({ client: 0, baseline: { layerWidths: [318, 635, 960], widthPre: 960 },
    wallAtMs: wall, restoreAtMs: restore, deadlines: {}, observed,
    records: { commits, grants, completions: [completion] } });
  // 15s after the rise is outside the pairing window: the gauge moved with no probe to explain it.
  const out = path({ atMs: restore + 20000, probeId: 7, capacityBps: 60000, client: 0, signal: 'NotCongesting' });
  assert.equal(out.status, 'FAIL');
  assert.equal(out.breakPoint, STAGES[0]);
  assert.equal(out.reason, 'COMPLETION-NOT-PAIRED-TO-RISE');
  assert.equal(out.stages[STAGES[0]].completionsAfterRestore, 1);
  assert.equal(out.stages[STAGES[0]].postRestoreRises, 1);
  assert.equal(out.stages[STAGES[0]].ok, false);
  for (const signal of ['Inconclusive', 'Congesting', 'INCONCLUSIVE', 'CONGESTING', undefined]) {
    const row = path({ atMs: restore + 3000, probeId: 7, capacityBps: 60000, client: 0, signal });
    assert.equal(row.stages[STAGES[0]].ok, false);
  }
  // The same rise 2s after a completion that names it closes the stage.
  assert.equal(path({ atMs: restore + 3000, probeId: 7, capacityBps: 60000, client: 0, signal: 'NotCongesting' }).stages[STAGES[0]].ok, true);
});

test('a read that begins at the restore instant is not credited with seeing the wall', () => {
  const wall = 1_800_000_000_000;
  const restore = wall + 18000;
  const ticks = Array.from({ length: 40 }, (_, i) => ({ atMs: restore + i * 1000, receivedWidth: 960,
    framesDelta: 8, receivedFrames: 100 + i * 8, presentedFrames: 400 + i * 15, presentedWidth: 960 }));
  const out = evaluatePath({ client: 0, baseline: { layerWidths: [318, 635, 960], widthPre: 960 }, wallAtMs: wall,
    restoreAtMs: restore, deadlines: {}, observed: ticks,
    records: { commits: [{ client: 0, atMs: restore + 5000, committedBps: 60000 }], grants: [],
      completions: [{ atMs: restore + 3000, probeId: 7, capacityBps: 60000, client: 0, signal: 'NotCongesting' }] } });
  assert.equal(out.status, 'INSUFFICIENT');
  assert.match(out.reason, /allocation-records-unbound-to-this-path/);
  const withGrants = evaluatePath({ client: 0, baseline: { layerWidths: [318, 635, 960], widthPre: 960 },
    wallAtMs: wall, restoreAtMs: restore, deadlines: {}, observed: ticks,
    records: { commits: [{ client: 0, atMs: restore + 5000, committedBps: 60000 }],
      grants: [{ client: 0, atMs: wall - 8000, rank: 2, deficient: false, costBps: 1800000 },
        { client: 0, atMs: restore + 5000, rank: 2, deficient: false, capacityBps: 60000 }],
      completions: [{ atMs: restore + 3000, probeId: 7, capacityBps: 60000, client: 0, signal: 'NotCongesting' }] } });
  // Nothing was observed while the wire was down, so no stage of this "chain" carries recovery evidence.
  assert.equal(withGrants.stages[STAGES[0]].probative, false);
  assert.equal(withGrants.stages[STAGES[1]].probative, false);
  assert.equal(withGrants.stages[STAGES[2]].probative, false);
  assert.equal(withGrants.stages[STAGES[3]].probative, false);
  assert.equal(withGrants.stages[STAGES[2]].ok, true);
  assert.equal(withGrants.aligned, false);
});

test('commit rows carry the stream inventory with the generation the server already emits', () => {
  const line = '2026-12-01T00:00:00.000Z\tINFO\tlk\tfeedback.rs:1\tremote feedback sample\t'
    + '{"committed_capacity_bps": "60000", "receiver_estimate_bps": "55000", "streams": '
    + '"[(\\"3\\", 1621991832, 0, 1, 12, 0, 240, true, true), (\\"2\\", 999, 4242)]"}';
  const { commits } = parseServerRecords([line]);
  assert.equal(commits.length, 1);
  assert.equal(commits[0].committedBps, 60000);
  assert.deepEqual(commits[0].ssrcs, [1621991832, 999]);
  assert.deepEqual(commits[0].streams, [
    { mid: '3', ssrc: 1621991832, rtx: 0, generation: 1 },
    { mid: '2', ssrc: 999, rtx: 4242, generation: null },
  ]);
});

// The source chain is recorded on every path, verdict-affecting nowhere, so the fixture deliberately
// fails at P1 (no completions) and the asserts below ride a FAIL row.
const sourceChainFixture = ({ genPost = 1, postRestoreSsrc = 222, congestionSsrc = null, midPost = '3',
  measured = { sid: 'TR_A' } } = {}) => {
  const wall = 1_800_000_000_000;
  const restore = wall + 18000;
  const grants = [
    { atMs: wall - 8000, client: 0, engine: 'rust', slots: [{ mid: '3', sid: 'TR_A' }], caps: [2], rank: 2, capSlots: 1,
      deficient: false, costBps: 1800000 },
    { atMs: wall + 2000, client: 0, engine: 'rust', slots: [{ mid: '3', sid: 'TR_A' }], caps: [0], rank: 0, capSlots: 1,
      deficient: true, costBps: 1800000 },
    { atMs: restore + 5000, client: 0, engine: 'rust', slots: [{ mid: '3', sid: 'TR_A' }], caps: [2], rank: 2, capSlots: 1,
      deficient: false, capacityBps: 60000 },
  ];
  const commits = [
    { client: 0, atMs: wall - 8000, ssrcs: [111], streams: [{ mid: '3', ssrc: 111, rtx: 0, generation: 0 }],
      committedBps: 4000000 },
    { client: 0, atMs: wall + 2000, ssrcs: [111], streams: [{ mid: '3', ssrc: 111, rtx: 0, generation: 0 }],
      committedBps: 20000 },
    ...(congestionSsrc ? [{ client: 0, atMs: wall + 10000, ssrcs: [congestionSsrc],
      streams: [{ mid: '3', ssrc: congestionSsrc, rtx: 0, generation: 0 }], committedBps: 20000 }] : []),
    { client: 0, atMs: restore + 5000, ssrcs: [postRestoreSsrc],
      streams: [{ mid: midPost, ssrc: postRestoreSsrc, rtx: 0, generation: genPost }], committedBps: 60000 },
  ];
  const observed = Array.from({ length: 60 }, (_, i) => ({ atMs: wall - 20000 + i * 1000, ssrc: 222,
    receivedWidth: i < 50 ? 318 : 960, framesDelta: 8, receivedFrames: 100 + i * 8,
    presentedFrames: 400 + i * 15, presentedWidth: i < 50 ? 318 : 960 }));
  return evaluatePath({ client: 0, baseline: { layerWidths: [318, 635, 960], widthPre: 960 },
    wallAtMs: wall, restoreAtMs: restore, deadlines: {}, observed, measured,
    records: { commits, grants, completions: [], bindings: [] } });
};

test('the source chain names the stream the breakpoints rode, from the named slot and the commits', () => {
  const out = sourceChainFixture();
  assert.equal(out.source.sid, 'TR_A');
  assert.equal(out.source.mid, '3');
  assert.equal(out.source.midBasis, 'named-slot');
  assert.equal(out.source.generation, 0);
  assert.equal(out.source.generationPost, 1);
  assert.equal(out.source.generationBumped, true);
  assert.equal(out.source.ssrc, 222);
  assert.equal(out.source.ssrcInCommits, true);
  assert.equal(out.source.deliverySsrcInPostRestoreCommits, true);
  // The bookkeeping must not move the verdict: no completions, so P1 breaks exactly as before.
  assert.equal(out.status, 'FAIL');
  assert.equal(out.breakPoint, STAGES[0]);
  // The P2 re-grant names the slot it rode.
  assert.equal(out.stages[STAGES[1]].sid, 'TR_A');
  assert.equal(out.stages[STAGES[1]].mid, '3');
});

test('the source chain names each residual instead of reading recovery into an uncommitted stream', () => {
  const still = sourceChainFixture({ genPost: 0 });
  assert.equal(still.source.generationBumped, false, 'a mutant that drops the restart must not read as bumped');
  // The delivery rode a commit, but under a different mid than the named slot: mid-scoped membership is
  // false even though a post-restore commit on this path carries the ssrc.
  const offMid = sourceChainFixture({ midPost: '2' });
  assert.equal(offMid.source.ssrc, 222);
  assert.equal(offMid.source.ssrcInCommits, false);
  assert.equal(offMid.source.deliverySsrcInPostRestoreCommits, true);
  // Delivery credited, but no post-restore commit names the ssrc that delivered it.
  const unnamed = sourceChainFixture({ postRestoreSsrc: 111, congestionSsrc: 222 });
  assert.equal(unnamed.source.ssrc, 222);
  assert.equal(unnamed.source.ssrcInCommits, true);
  assert.equal(unnamed.source.deliverySsrcInPostRestoreCommits, false);
  const anonymous = sourceChainFixture({ measured: null });
  assert.equal(anonymous.source.sid, null);
  assert.equal(anonymous.source.mid, null);
  assert.equal(anonymous.source.midBasis, null);
});

test('a path the wall never depressed is recorded as unavailable, not as an aligned chain', () => {
  const chain = runScenario(recoveryScenario({ seedPath: 'all', restoreRankAfterMs: 30000 }));
  assert.equal(chain.paths.every(path => path.status === 'INSUFFICIENT'), true);
  const one = runScenario(recoveryScenario({ seedPath: 0, restoreRankAfterMs: 30000 }));
  const pinned = one.paths.find(path => path.client === 0);
  const recovered = one.paths.find(path => path.client === 1);
  assert.equal(pinned.status, 'PARTIAL');
  assert.deepEqual(pinned.unavailable, [STAGES[0]]);
  assert.equal(pinned.stages[STAGES[0]].reason, 'CAPACITY-SEED-PINNED');
  assert.equal(pinned.stages[STAGES[0]].capacityPreBps, SEED_CAPACITY_BPS);
  // Both engines seed at the same value, which is why the constant alone cannot be called a recovery.
  assert.equal(SEED_CAPACITY_BPS, 100_000_000);
  assert.equal(recovered.aligned, true);
  assert.equal(chainGateFailures(one).length, 0, 'one probative path is enough for the leg');
  assert.deepEqual(chainGateFailures(one, { requireAligned: 2 }), ['fewer-than-2-probative-aligned-paths(1)']);
});

test('a closed chain whose client stages were never lost loses the alignment it would otherwise claim', () => {
  const chain = runScenario(recoveryScenario({ neverLostWidth: 960, restoreRankAfterMs: 25000 }));
  assert.equal(chain.status, 'PASS');
  for (const path of chain.paths) {
    assert.equal(path.aligned, false);
    assert.equal(path.stages[STAGES[2]].probative, false);
    assert.equal(path.stages[STAGES[3]].probative, false);
  }
  assert.deepEqual(chainGateFailures(chain), ['fewer-than-1-probative-aligned-paths(0)']);
  // Without the freeze test the same fixture is a green chain, which is the false pass this guards.
  const real = runScenario(recoveryScenario({ restoreRankAfterMs: 30000 }));
  assert.equal(real.status, 'PASS');
  assert.equal(real.paths.every(path => path.aligned), true);
  assert.deepEqual(chainGateFailures(real), []);
});

test('the gate refuses a lone path and an empty census, and Go only relaxes the probe stage', () => {
  assert.deepEqual(chainGateFailures({ paths: [] }), ['no-paths']);
  const chain = runScenario(recoveryScenario({ engine: 'go', restoreRankAfterMs: 30000 }));
  assert.equal(chain.paths.length, 2);
  assert.equal(chain.paths.every(path => path.unavailable.includes(STAGES[0])), true);
  assert.equal(chainGateFailures(chain).length, 1, 'the absent subscriber probe source is structural, not a pass');
  assert.deepEqual(chainGateFailures(chain, { allowPartial: true }), []);
  const half = { paths: [chain.paths[0]] };
  assert.deepEqual(chainGateFailures(half, { allowPartial: true }), ['fewer-than-two-bound-subscriber-paths(1)']);
});

test('fixture rows use the server envelope the reader parses', () => {
  const scenario = recoveryScenario({ restoreRankAfterMs: 30000 });
  assert.equal(scenario.lines.every(line => line.split('\t').length === 6), true);
  assert.equal(scenario.lines.every(line => Number.isFinite(Date.parse(line.split('\t')[0]))), true);
});

test('the harness clock is aligned to log time by the stats entries that carry both', () => {
  const statsOf = row => row.clients.flatMap(client => client.peers.flatMap(peer => peer.stats));
  const epoch = 1_700_000_000_000;
  const rows = [{ atMonotonicMs: 1000, clients: [{ peers: [{ stats: [{ type: 'inbound-rtp', timestamp: epoch + 1000 }] }] }] },
    { atMonotonicMs: 2000, clients: [{ peers: [{ stats: [{ type: 'inbound-rtp', timestamp: epoch + 2040 }] }] }] },
    // One sample whose stats were read late must not drag the whole timeline: the alignment is a median.
    { atMonotonicMs: 3000, clients: [{ peers: [{ stats: [{ type: 'inbound-rtp', timestamp: epoch + 9000 }] }] }] }];
  const clock = alignSampleClock(rows, { statsOf });
  assert.equal(clock.offsetMs, epoch + 40);
  assert.equal(clock.spreadMs, 6000);
  assert.equal(clock.epochOf(5000), epoch + 5040);
  // Without a dual-clock record there is nothing to align on, and the chain has to say so rather than
  // treating a monotonic tick as if it were a log timestamp.
  assert.equal(alignSampleClock([{ atMonotonicMs: 1, clients: [{ peers: [{ stats: [{ type: 'inbound-rtp', ssrc: 5 }] }] }] }],
    { statsOf }), null);
});

test('the chain wait stops only on a closed, unavailable or overdue path', () => {
  const path = extra => ({ client: 0, status: 'FAIL', aligned: false, overdue: false, unavailable: [], ...extra });
  assert.equal(chainSettled({ paths: [] }), false, 'a chain with no paths is not a conclusion');
  assert.equal(chainSettled({ paths: [path({})] }), false, 'a stage still inside its deadline could still move');
  assert.equal(chainSettled({ paths: [path({ overdue: true })] }), true);
  assert.equal(chainSettled({ paths: [path({ status: 'INSUFFICIENT' })] }), false);
  assert.equal(chainSettled({ paths: [path({ status: 'PARTIAL' })] }), true, 'a source that cannot describe the path will not change');
  assert.equal(chainSettled({ paths: [path({ status: 'PASS', aligned: true })] }), true);
  const green = runScenario(recoveryScenario({ restoreRankAfterMs: 30000 }));
  assert.equal(green.status, 'PASS');
  assert.equal(chainSettled(green), true);
  // Measured fixture, not a hand-built object: the withheld arm runs past its P2 deadline, so the wait has
  // to stop and let the leg file the red it already has.
  const overdue = runScenario(recoveryScenario({}));
  assert.equal(overdue.status, 'FAIL');
  assert.equal(overdue.paths.every(path => path.overdue), true);
  assert.equal(chainSettled(overdue), true);
});
test('an overdue verdict is the watch window against the stage deadline, and the row files that window', () => {
  // The same withheld chain watched for two lengths: the break is identical, only the deadline comparison
  // differs. `lastAt` is the last client tick the settle loop saw, so a filed row that does not carry it
  // leaves `overdue` as a bare boolean a reader cannot re-apply the rule to.
  const long = recoveryScenario({});
  const short = recoveryScenario({ lastTickMs: 40000 });
  const longChain = runScenario(long);
  const shortChain = runScenario(short);
  for (const chain of [longChain, shortChain]) {
    assert.deepEqual(chain.paths.map(path => path.breakPoint), [STAGES[1], STAGES[1]],
      'shortening the window must not move the break, or the arms would differ in more than the deadline');
    assert.equal(chain.paths.every(path => path.status === 'FAIL'), true);
  }
  assert.equal(longChain.paths[0].lastObservedAtMs, long.restoreAtMs + 70000);
  assert.equal(shortChain.paths[0].lastObservedAtMs, short.restoreAtMs + 40000);
  assert.equal(longChain.paths.every(path => path.overdue), true);
  assert.equal(shortChain.paths.every(path => path.overdue), false);
  assert.equal(chainSettled(longChain), true);
  assert.equal(chainSettled(shortChain), false, 'a stage still inside its deadline could still move');
});
test('every counter-arm moves the chain, and the demanded refusals are among them', () => {
  // The leg claim is only as good as the fixtures that could have broken it, so the whole table is scored
  // here and not only behind the CLI flag. A reader that ignored its stimulus would name the arm in the
  // returned list instead of coming back empty.
  assert.deepEqual(chainArmFailures(), []);
  // Every stage needs an arm that breaks at that stage, otherwise the four-point claim cannot fail there.
  // These three are the ones a pixel deadline cannot tell apart: a probe that never committed, a commit
  // that named the wrong layer, and a delivery the decoder never presented. If the table quietly dropped
  // one, the arm lookup below is red.
  assert.deepEqual([CHAIN_ARMS.noCompletion[1], CHAIN_ARMS.noCompletion[2], CHAIN_ARMS.noCompletion[3]],
    ['FAIL', STAGES[0], 'NO-PROBE-COMPLETION']);
  assert.deepEqual([CHAIN_ARMS.notDelivered[1], CHAIN_ARMS.notDelivered[2], CHAIN_ARMS.notDelivered[3]],
    ['FAIL', STAGES[2], 'GRANTED-LAYER-NOT-DELIVERED']);
  assert.deepEqual([CHAIN_ARMS.decodeStall[1], CHAIN_ARMS.decodeStall[2], CHAIN_ARMS.decodeStall[3]],
    ['FAIL', STAGES[3], 'DECODE-STALL']);
  // A Go allocator that changed nothing after the wire lifts emits nothing (the forwarder logs only on a
  // TargetLayer/PauseReason/IsDeficient change), and that must not read as "capacity stayed under the
  // layer cost": the first is the allocator not acting, the second is a rate limit.
  assert.deepEqual([CHAIN_ARMS.goSilentAfterRestore[1], CHAIN_ARMS.goSilentAfterRestore[2],
    CHAIN_ARMS.goSilentAfterRestore[3]], ['FAIL', STAGES[1], 'NO-ALLOCATION-RECORD-AFTER-RESTORE']);
  assert.equal(runScenario(recoveryScenario({ engine: 'go', silentAfterRestore: true }))
    .paths.every(path => path.stages[STAGES[1]].recordsAfterRestore === 0
      && path.reason === 'NO-ALLOCATION-RECORD-AFTER-RESTORE'), true);
  // The same absence, scored by the old rule, was indistinguishable from a rate-limited commit.
  assert.equal(runScenario(recoveryScenario({ engine: 'go', probeCeilingBps: 1621392 }))
    .paths.some(path => path.reason === 'COMMIT-RATE-LIMITED'), true);
});
test('the engine tie-break reads the launched side out of the leg label', () => {
  // The runner names its legs `go-congestion` and `rust-congestion`, so an equality test against `go`
  // would silently score every Go leg with the Rust availability rule and never say so.
  assert.equal(engineFromLabel('go-congestion'), 'go');
  assert.equal(engineFromLabel('rust-congestion'), 'rust');
  assert.equal(engineFromLabel(undefined), 'rust');
  // A substring inside a word is not a side: the reader has to be told, not guessed at.
  assert.equal(engineFromLabel('cargo-congestion'), 'rust');
});

test('a Go allocation record reaches a path only through the identity the leg issued', () => {
  // The Go forwarder names the subscriber by participant identity and carries no transport id, so the
  // participant map is the whole binding. An empty one - what the leg shipped with - un-binds every grant
  // and the paths read INSUFFICIENT for a reason that belongs to the reader, not the server.
  const at = 1_800_000_000_000;
  const lines = [goAllocation(at, 'client-0', 'TR_0', 2),
    goAllocation(at + 5, 'client-1', 'TR_1', 0, { deficient: true, neededBps: 1800000 })];
  const clientsOf = participantToClient => {
    const tracker = new RecoveryChainTracker({ clients: [0, 1], engine: 'go', wallAtMs: at - 1000,
      restoreAtMs: at + 1000, ssrcToClient: new Map(), participantToClient, baselines: {}, baselineMs: 0 });
    tracker.ingest(lines);
    return tracker.records.grants.map(grant => grant.client);
  };
  assert.deepEqual(clientsOf(new Map([['client-0', 0], ['client-1', 1]])), [0, 1]);
  assert.deepEqual(clientsOf(new Map([['client-0', 1], ['client-1', 0]])), [1, 0],
    'the records must follow the map, not their own order or their track ids');
  assert.deepEqual(clientsOf(new Map()), [null, null]);
  const unbound = runScenario({ ...recoveryScenario({ engine: 'go', silentAfterRestore: true }),
    participantToClient: new Map() });
  assert.equal(unbound.status, 'INSUFFICIENT');
  assert.equal(unbound.paths.every(path => path.reason === 'allocation-records-unbound-to-this-path'), true);
});

test('a rank-2 cap belonging to a sibling slot is not credited to the measured track', () => {
  // `caps` is positional over every managed video track on the transport, so `max(caps)` was how run 510
  // read a sibling's L2 as the grant for the track it had measured. The arm keeps the sibling at rank 2
  // after the wire lifts, so a maximum-based reader still closes P2 here and this run must not.
  const chain = runScenario(recoveryScenario({ restoreRankAfterMs: 30000, siblingSlots: 1, grantSibling: true }));
  const stages = chain.paths.map(path => path.stages[STAGES[1]]);
  assert.equal(stages.every(stage => stage.slotBasis === 'named-slot'), true,
    'the grant has to be read through the slot list, not the positional maximum');
  assert.equal(stages.every(stage => stage.transportMaxRankAfterRestore === 2), true,
    'if the transport stopped showing a rank-2 cap the arm no longer discriminates the maximum');
  assert.equal(stages.every(stage => (stage.bestRankAfterRestore ?? -1) < 2), true);
  assert.equal(chain.paths.every(path => path.status === 'FAIL' && path.breakPoint === STAGES[1]
    && path.reason === 'ALLOCATOR-WITHHELD'), true);
});

test('a grant that cannot be tied to a track is reported unreadable, never as a pass or a behaviour fail', () => {
  // Two record shapes say something about the log and nothing about the server: several caps with no slot
  // list, and a slot list this track is not in. Crediting either borrows a sibling's layer; failing either
  // blames the binary for a field it never promised. Both must land on `unavailable`.
  const shapes = [['grantSlotsUnattributed', { siblingSlots: 1, slotsNamed: false }, 'slots-unattributed'],
    ['measuredTrackNotManaged', { siblingSlots: 1, measuredSlotAbsent: true }, 'track-not-managed']];
  for (const [name, knobs, basis] of shapes) {
    const chain = runScenario(recoveryScenario({ restoreRankAfterMs: 30000, ...knobs }));
    const stage = chain.paths[0].stages[STAGES[1]];
    assert.equal(stage.slotBasis, basis, name);
    assert.equal(stage.ok, false, name);
    assert.equal(stage.bestRankAfterRestore, null, `${name}: an unattributable rank must not leak a number`);
    assert.equal(stage.transportMaxRankAfterRestore, 2, `${name}: the transport did grant something`);
    assert.equal(chain.paths.every(path => path.unavailable.includes(STAGES[1])), true, name);
    assert.equal(chain.paths.every(path => path.reason === 'chain-closed'), true,
      `${name}: an unreadable record must not be dressed up as a behaviour verdict`);
    assert.equal(chain.status, 'PARTIAL', name);
    assert.equal(chainGateFailures(chain).length, 1, `${name}: an unattributable path cannot carry the leg`);
  }
});

test('a delivery is credited by track id, so a faster-growing sibling is displaced rather than counted', () => {
  const main = 'track-main-0';
  const sibling = 'track-share-0';
  const before = [{ type: 'inbound-rtp', ssrc: 7101, trackIdentifier: main, framesReceived: 500,
    framesDecoded: 500, frameWidth: 318 },
  { type: 'inbound-rtp', ssrc: 7301, trackIdentifier: sibling, framesReceived: 500, framesDecoded: 500,
    frameWidth: 960 }];
  const after = [{ ...before[0], framesReceived: 512, framesDecoded: 512 },
    { ...before[1], framesReceived: 590, framesDecoded: 590 }];
  const unfiltered = activeVideoDelivery(before, after);
  assert.equal(unfiltered.ssrc, 7301, 'the peer maximum is the sibling - the exact shape that inverted run 510');
  assert.equal(unfiltered.receivedWidth, 960);
  const filtered = activeVideoDelivery(before, after, { trackIds: [main] });
  assert.equal(filtered.ssrc, 7101);
  assert.equal(filtered.receivedWidth, 318);
  assert.equal(filtered.trackAttribution, 'sid');
  // The refusal has to name what stole the credit, or the record cannot be checked against the client dump.
  assert.equal(filtered.offTrackWinner?.ssrc, 7301);
  assert.equal(filtered.offTrackWinner?.trackIdentifier, sibling);
  // A page that publishes no `trackIdentifier` is not "filtered to nothing": the reader falls back to the
  // peer maximum and labels the attribution absent, so the leg can tell an unbound read from a bound one.
  const strip = rows => rows.map(({ trackIdentifier, ...rest }) => rest);
  const blind = activeVideoDelivery(strip(before), strip(after), { trackIds: [main] });
  assert.equal(blind.trackAttribution, 'absent');
  assert.equal(blind.ssrc, 7301);
});

test('a granted width on another track or another SSRC is refused by name at P3', () => {
  // The two shapes are opposite mistakes: right transport, wrong track; right track, wrong transport. A
  // reader that only asked "did 960 appear in this peer" passes both, which is what run 510 did.
  const foreign = runScenario(recoveryScenario({ restoreRankAfterMs: 30000, foreignTrack: true }));
  const foreignStages = foreign.paths.map(path => path.stages[STAGES[2]]);
  assert.equal(foreign.paths.every(path => path.breakPoint === STAGES[2]
    && path.reason === 'DELIVERY-NOT-ON-MEASURED-TRACK'), true);
  assert.equal(foreignStages.every(stage => stage.ok === false && stage.refused === 'DELIVERY-NOT-ON-MEASURED-TRACK'), true);
  assert.equal(foreign.paths.every((path, index) => {
    const stage = path.stages[STAGES[2]];
    return stage.displacedDelivery?.receivedWidth === 960
      && stage.displacedDelivery.trackIdentifier === SCENARIO_PATHS[index].otherTrackId;
  }), true, 'the displaced stream must be the sibling track, not just any second object');
  assert.equal(foreignStages.every(stage => (stage.maxReceivedWidth ?? 0) >= 960), true,
    'the width really did arrive in the peer - the refusal is about attribution, not absence');

  const offPath = runScenario(recoveryScenario({ restoreRankAfterMs: 30000, offPathSsrc: true }));
  assert.equal(offPath.paths.every(path => path.breakPoint === STAGES[2]
    && path.reason === 'DELIVERY-NOT-ON-PATH-SSRC'), true);
  assert.equal(offPath.paths.every((path, index) => {
    const stage = path.stages[STAGES[2]];
    return stage.ok === false && stage.offPathDelivery
      && !stage.pathSsrcs.includes(stage.offPathDelivery.ssrc)
      && stage.offPathDelivery.trackIdentifier === `track-main-${index}`
      && stage.offPathDelivery.ssrc !== SCENARIO_PATHS[index].videoSsrc;
  }), true, 'the delivery carries the measured track id, so only the SSRC can refuse it');

  for (const name of ['secondSampleSwitchTrack', 'secondSampleSwitchSsrc']) {
    assert.deepEqual([CHAIN_ARMS[name][1], CHAIN_ARMS[name][2], CHAIN_ARMS[name][3]],
      ['FAIL', STAGES[2], name === 'secondSampleSwitchTrack'
        ? 'DELIVERY-NOT-ON-MEASURED-TRACK' : 'DELIVERY-NOT-ON-PATH-SSRC'], name);
  }
});

test('the sustained pair needs the second sample on the same track and path SSRC, so a takeover stream cannot finish p3', () => {
  // The pair, not the row, is the evidence: C116's loose check let the *next tick's row* complete a granted
  // sample regardless of whose stream it was. When the measured stream's one granted sample is followed by a
  // sibling that takes the layer, the sibling's width and growth closed p3 on a delivery the grant never
  // addressed - so the second half has to pass the same identity predicates as the first, on both axes.
  const switchTrack = runScenario(recoveryScenario({ restoreRankAfterMs: 30000, secondSampleSwitchTrack: true }));
  assert.equal(switchTrack.paths.every(path => path.breakPoint === STAGES[2]
    && path.reason === 'DELIVERY-NOT-ON-MEASURED-TRACK'), true);
  assert.equal(switchTrack.paths.every((path, index) => {
    const stage = path.stages[STAGES[2]];
    return stage.ok === false && stage.offPathDelivery
      && stage.offPathDelivery.trackIdentifier === SCENARIO_PATHS[index].otherTrackId
      && stage.offPathDelivery.onMeasuredTrack === false
      && (stage.maxReceivedWidth ?? 0) >= 960;
  }), true, 'the sibling really took the layer - the refusal is about attribution, not absence');

  const switchSsrc = runScenario(recoveryScenario({ restoreRankAfterMs: 30000, secondSampleSwitchSsrc: true }));
  assert.equal(switchSsrc.paths.every(path => path.breakPoint === STAGES[2]
    && path.reason === 'DELIVERY-NOT-ON-PATH-SSRC'), true);
  assert.equal(switchSsrc.paths.every((path, index) => {
    const stage = path.stages[STAGES[2]];
    return stage.ok === false && stage.offPathDelivery
      && stage.offPathDelivery.trackIdentifier === `track-main-${index}`
      && stage.offPathDelivery.onMeasuredTrack === true && stage.offPathDelivery.onPathSsrc === false
      && !stage.pathSsrcs.includes(stage.offPathDelivery.ssrc);
  }), true, 'keeping the measured track id on an SSRC the path never committed must still refuse');
});

test('a grant whose stream vanishes or freezes at the next sample is not sustained delivery', () => {
  // The class-(b) shapes: the run ends on the granted sample, or the stream stops advancing the moment the
  // grant lands. A reader that scores the granted sample alone closes p3 on both (mutation-proven), so the
  // missing tail and the frozen tail must each name what they saw and what they never saw.
  const missing = runScenario(recoveryScenario({ restoreRankAfterMs: 30000, lastTickMs: 30000 }));
  assert.equal(missing.paths.every(path => path.breakPoint === STAGES[2]
    && path.reason === 'GRANTED-LAYER-NOT-DELIVERED'), true);
  assert.equal(missing.paths.every(path => {
    const stage = path.stages[STAGES[2]];
    return stage.ok === false && stage.refused === null && stage.staleTail === false
      && (stage.maxReceivedWidth ?? 0) >= 960;
  }), true, 'the width arrived and nothing was refused - only the absence of any following sample explains the break');

  const stalled = runScenario(recoveryScenario({ restoreRankAfterMs: 30000, secondSampleStalled: true }));
  assert.equal(stalled.paths.every(path => path.breakPoint === STAGES[2]
    && path.reason === 'STALE-TAIL-NOT-ACTIVE'), true);
  assert.equal(stalled.paths.every(path => {
    const stage = path.stages[STAGES[2]];
    return stage.ok === false && stage.refused === null && stage.staleTail === true
      && (stage.maxReceivedWidth ?? 0) >= 960;
  }), true, 'the frozen tail is a stale tail, not a refusal and not a missing window');
});

test('p4 counts painted frames from the p3 anchor, so a pre-p3 burst cannot bank toward the threshold', () => {
  // The restore-anchored baseline let paint burst frames accumulated between restore and p3 sit in the count:
  // a stream frozen from the delivery onward still closed the chain on frames the grant never caused
  // (mutation-proven). The baseline is the last tick at or before the p3 instant, and both rows carry the
  // provenance so a reader can re-apply the rule instead of trusting the number.
  const green = runScenario(recoveryScenario({ restoreRankAfterMs: 30000 }));
  assert.equal(green.paths.every(path => path.stages[STAGES[3]].ok
    && path.stages[STAGES[3]].framesRequiredAfterDelivery === P4_FRAMES_AFTER_DELIVERY
    && path.stages[STAGES[3]].framesAfterDelivery >= P4_FRAMES_AFTER_DELIVERY
    && path.stages[STAGES[3]].baseFramesAtMs === path.stages[STAGES[2]].atMs), true,
    'on the green window the baseline tick is the p3 close instant itself');

  const banked = runScenario(recoveryScenario({ restoreRankAfterMs: 30000, burstAfterRestoreMs: 21000,
    preP3BurstPaint: true, presentedHoldAfterDelivery: true }));
  assert.equal(banked.paths.every(path => path.breakPoint === STAGES[3]
    && path.reason === 'DECODE-STALL'), true);
  assert.equal(banked.paths.every(path => {
    const stage = path.stages[STAGES[3]], p3 = path.stages[STAGES[2]];
    // 1135 is the counter value the fixture holds from the p3 tick onward; the restore-anchored baseline
    // would read 700 here and let the held value pass.
    return p3.ok && p3.unbackedDelivery?.receivedWidth === 960
      && stage.baseFramesAtMs === p3.atMs && stage.needPresentedFramesAbove === 1135
      && stage.encodedReceivedNotDecoded === false;
  }), true, 'the baseline is the held counter at the p3 tick - the burst before it is excluded');
});

test('an unknown measured track id costs the per-track claim only, and a known mismatch names the predicate', () => {
  // The first real legs projected the measured track as `''` (livekit-client 2.23.0 has no public
  // `Track.id`), and the reader compared that empty string against Chrome's per-stream `trackIdentifier`,
  // so every delivery on the path's own SSRC was refused - with a reason that named the transport. An
  // unusable identity must degrade to peer-level credit, and a usable one must refuse for the right reason.
  const unknown = runScenario(recoveryScenario({ restoreRankAfterMs: 30000, unknownTrackId: true }));
  assert.equal(unknown.paths.every(path => path.status === 'PASS'), true,
    'a delivery on the path SSRC cannot be refused because the projection could not name the track');
  assert.equal(unknown.paths.every((path, index) => {
    const stage = path.stages[STAGES[2]];
    return path.measuredTrackId === '' && stage.ok === true && stage.measuredTrackKnown === false
      && stage.trackAttribution === 'absent' && stage.trackIdentifier === `mst-${index}`;
  }), true, 'the degradation to peer-level credit has to be visible in the row');

  const known = runScenario(recoveryScenario({ restoreRankAfterMs: 30000, foreignIdOnPathSsrc: true }));
  assert.equal(known.paths.every(path => path.breakPoint === STAGES[2]
    && path.reason === 'DELIVERY-NOT-ON-MEASURED-TRACK'), true);
  assert.equal(known.paths.every(path => {
    const stage = path.stages[STAGES[2]];
    return stage.ok === false && stage.offPathDelivery?.onPathSsrc === true
      && stage.offPathDelivery?.onMeasuredTrack === false
      && stage.pathSsrcs.includes(stage.offPathDelivery.ssrc);
  }), true, 'an on-path SSRC must never be reported as an off-path transport');
});

test('encoded data received at the granted width without decoding is a different failure than a stalled decoder', () => {
  // Both arms freeze `framesDecoded`, so a reader that only looked at the presentation counter calls them the
  // same thing. The receipt separates them: encoded frames at the target width keep arriving in one case.
  const received = runScenario(recoveryScenario({ restoreRankAfterMs: 25000, presented: 'frozen',
    receivedNotDecoded: true }));
  const stalled = runScenario(recoveryScenario({ restoreRankAfterMs: 25000, presented: 'frozen' }));
  assert.equal(received.paths.every(path => path.stages[STAGES[2]].ok
    && path.stages[STAGES[2]].decodedDelta === 0
    && path.stages[STAGES[3]].encodedReceivedNotDecoded === true), true);
  assert.equal(received.paths.every(path => path.breakPoint === STAGES[3]
    && path.reason === 'ENCODED-RECEIVED-NOT-DECODED'), true);
  assert.equal(stalled.paths.every(path => path.stages[STAGES[3]].encodedReceivedNotDecoded === false), true);
  assert.equal(stalled.paths.every(path => path.breakPoint === STAGES[3] && path.reason === 'DECODE-STALL'), true);
});

test('a probe completion joins its path only through an id this path uniquely bound in the window', () => {
  // Probe ids are numbered per controller, so both subscribers run "probe 1". ids distinct vs shared is the
  // whole difference between these two runs, and the capacity value is shifted out of agreement in both - so
  // a reader that census'd ids globally, or fell back to capacity equality, reports them identically.
  const shared = runScenario(recoveryScenario({ restoreRankAfterMs: 30000, completionShift: 977 }));
  const distinct = runScenario(recoveryScenario({ restoreRankAfterMs: 30000, completionShift: 977,
    bindingIds: 'distinct' }));
  const sharedStages = shared.paths.map(path => path.stages[STAGES[0]]);
  assert.equal(shared.status, 'FAIL');
  assert.equal(shared.paths.every(path => path.breakPoint === STAGES[0]
    && path.reason === 'NO-COMPLETION-ATTRIBUTED-TO-PATH'), true);
  assert.equal(sharedStages.every(stage => stage.pathCompletions === 0 && stage.unboundCompletions > 0), true,
    'the records exist - only the path attribution is missing, and the row has to say so');
  const distinctStages = distinct.paths.map(path => path.stages[STAGES[0]]);
  assert.equal(distinct.status, 'PASS');
  assert.equal(distinctStages.every(stage => stage.attribution === 'probe-binding'), true);
  assert.equal(distinctStages.every((stage, index) => stage.bindingAtMs < stage.completionAtMs
    && stage.probeLeadMs > 0 && stage.bindingOwnerSsrc === SCENARIO_PATHS[index].videoSsrc), true,
  'the padding is sent before the outcome is judged, and names this path\'s video SSRC');
});

test('the loose P1 pairing survives only where the binary emits no binding records at all', () => {
  // Run 510's client-1 verdict was built on the value-set fallback, so the tier stays available for binaries
  // with no binding surface - but it must be labelled, and it must disappear once bindings exist.
  const unbound = runScenario(recoveryScenario({ restoreRankAfterMs: 30000, completionShift: 977,
    emitBindings: false }));
  assert.equal(unbound.status, 'PASS');
  assert.equal(unbound.paths.every(path => path.stages[STAGES[0]].attribution === 'loose-fallback'
    && path.sources.bindings === 0), true);
  const bound = runScenario(recoveryScenario({ restoreRankAfterMs: 30000, completionShift: 977,
    bindingIds: 'distinct' }));
  assert.equal(bound.paths.every(path => path.stages[STAGES[0]].attribution !== 'loose-fallback'
    && path.sources.bindings > 0), true, 'a binding surface present means the fallback may not stand in');
});

test('a capture replays to the row that was judged, so the controls act on the judged input', () => {
  // The controls rewrite the reader's input; if serialising that input lost a join (the transport table,
  // the measured-track projection, the per-client ticks) every control would be a claim about the
  // serialisation rather than about the predicate.
  const scenario = recoveryScenario({ restoreRankAfterMs: 30000, siblingSlots: 1 });
  const built = runScenario(scenario);
  const { chain, capture } = scenarioCapture(scenario);
  const replayed = replayCapture(JSON.parse(JSON.stringify(capture)));
  const row = chain.paths.map(path => [path.client, path.status, path.breakPoint, path.reason].join('/'));
  const replay = replayed.paths.map(path => [path.client, path.status, path.breakPoint, path.reason].join('/'));
  assert.deepEqual(replay, row);
  assert.deepEqual(replayed.paths.map(path => path.stages), chain.paths.map(path => path.stages),
    'the per-stage attribution has to survive the round trip, not just the top-level verdict');
  assert.equal(replayed.paths.every(path => path.status !== 'INSUFFICIENT'), true);
});

test('every record control discriminates on a real window shape and none misreads its own stage', () => {
  // Module-tier fixtures prove a predicate moves; these prove it moves *and* stays inside the stage it was
  // aimed at. The green window is where a P3/P4 control can be seen, the rate-limited one is where an
  // earlier break must be shown to mask it - a control that only ever passes on one shape is unfalsifiable
  // on the other, so it has to be proven somewhere and harmless everywhere.
  const captures = selftestCaptures();
  assert.equal(captures.length, 2);
  const results = runControls(captures);
  assert.equal(results.length, CONTROLS.length);
  assert.deepEqual(results.filter(r => !r.ok).map(r => `${r.name}:${r.runs
    .filter(run => !run.ok).map(run => `${run.input}=${run.detail}`).join(' ')}`), []);
  assert.deepEqual(results.filter(r => !r.proven).map(r => r.name), [],
    'a control that moved no path verdict on either window asserts nothing');
  assert.deepEqual(results.filter(r => r.skipped).map(r => r.name), [],
    'a skipped control means the fixture lost the record shape it is supposed to refuse');
});

test('deadline scaling is identity at the shipped window and moves every window-derived budget off it', () => {
  assert.deepEqual(deadlinesForWindow(75000), DEADLINES);
  const widened = deadlinesForWindow(120000);
  assert.equal(widened[STAGES[0]], DEADLINES[STAGES[0]]);
  assert.notDeepEqual(widened, DEADLINES);
  assert.equal(widened[STAGES[1]], Math.round(DEADLINES[STAGES[1]] * 120000 / 75000));
  assert.equal(widened[STAGES[2]], Math.round(DEADLINES[STAGES[2]] * 120000 / 75000));
  assert.equal(widened[STAGES[3]], 120000);
  // A window the envelope never uses must not silently reuse the 75s constants: the scaling has to be
  // a real function of the input, so the mutant below proves the identity branch is the only shortcut.
  assert.notDeepEqual(deadlinesForWindow(90000), DEADLINES);
  assert.equal(deadlinesForWindow(90000)[STAGES[3]], 90000);
});

test('equal probe ids and capacities remain local to their video transports', () => {
  const at = 1800000000000;
  const tracker = new RecoveryChainTracker({ clients: [0, 1], engine: 'rust', wallAtMs: at,
    ssrcToClient: new Map([[101, 0], [102, 1]]) });
  const tag = (line, transport) => line.replace('\t{', `\t{"transport":"${transport}",`);
  const records = tracker.ingest(['1', '2'].flatMap((tid, i) => [
    tag(rustSettled(at, 5, 500000), tid),
    tag(rustFeedback(at + 1, 500000, 10 + i, 101 + i, 201 + i), tid),
    rustAlloc(at + 2, tid, 500000, [1]),
  ]));
  assert.deepEqual(records.completions.map(row => row.client), [0, 1]);
  assert.deepEqual(records.grants.map(row => row.client), [0, 1]);
  tracker.ingest([tag(rustFeedback(at + 3, 500000, 11, 102, 202), '1')]);
  assert.deepEqual(records.completions.map(row => row.client), [null, 1]);
  assert.deepEqual(records.grants.map(row => row.client), [null, 1]);
});

test('Go publisher probes describe downlink only on the same single-PC RTC session', () => {
  const tracker = new RecoveryChainTracker({ participantToClient: new Map([['client-0', 0]]) });
  const line = (message, fields, participantID = 'PA_0') => [
    '2026-12-29T15:52:20.101+0800', 'DEBUG', 'livekit', 'fixture', message,
    JSON.stringify({ roomID: 'RM_0', participantID, participant: 'client-0', transport: 'PUBLISHER', ...fields }),
  ].join('\t');
  const session = single => line('starting RTC session', { participantInit: { UseSinglePeerConnection: single } });
  const cut = line('stream allocator: channel congestion detected, updating channel capacity', { 'new(bps)': 200000 });
  const probe = (id, signal = 'NOT_CONGESTING') =>
    line('stream allocator: probe result', { probeSignal: signal, channelCapacity: 900000 }, id);
  tracker.ingest([session(false), cut, probe(), session(true)]);
  const records = tracker.ingest([cut, probe('PA_other'), probe('PA_0', 'CONGESTING'), probe()]);
  assert.deepEqual(records.completions.map(row => row.client), [null, null, 0, 0]);
  assert.deepEqual(records.commits.map(row => row.committedBps), [200000, 900000]);
  tracker.ingest([cut, probe('PA_0', 'INCONCLUSIVE')]);
  assert.deepEqual(records.commits.slice(-2).map(row => row.committedBps), [200000, 900000]);
});

test('Go session and capacity survive the baseline cutoff without importing old evidence', () => {
  const start = Date.parse('2026-12-29T15:52:20.101Z');
  const opts = { atLeastMs: start, participantToClient: new Map([['client-0', 0]]), goSessions: new Map() };
  const line = (offset, message, fields) => [
    new Date(start + offset).toISOString(), 'DEBUG', 'livekit', 'fixture', message,
    JSON.stringify({ roomID: 'RM_0', participantID: 'PA_0', participant: 'client-0', transport: 'PUBLISHER', ...fields }),
  ].join('\t');
  const session = line(-90000, 'starting RTC session', { participantInit: { UseSinglePeerConnection: true } });
  const probe = (offset, channelCapacity) => line(offset, 'stream allocator: probe result',
    { probeSignal: 'NOT_CONGESTING', activeProbeClusterId: offset + 10000, channelCapacity });
  const old = parseServerRecords([session, probe(-1000, 800000)], opts);
  assert.deepEqual(old.completions, []);
  assert.deepEqual(old.commits, []);
  assert.deepEqual(old.census, {});
  const current = parseServerRecords([probe(0, 600000), probe(1, 900000)], opts);
  assert.deepEqual(current.completions.map(row => row.client), [0, 0]);
  assert.deepEqual(current.commits.map(row => row.committedBps), [900000]);
  const fresh = parseServerRecords([session, probe(0, 600000)], { ...opts, goSessions: new Map() });
  assert.deepEqual(fresh.commits.map(row => row.committedBps), [600000]);
});
