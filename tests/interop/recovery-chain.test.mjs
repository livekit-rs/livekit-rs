// Falsifiability suite for the #432 recovery-chain readers. run.mjs scores real legs with these exact
// functions, so a reader that cannot tell a frozen stream from a delivered one, or a path the wall never
// bit from a recovered one, would silently make the whole four-point claim vacuous. Fixture lines go
// through the same envelope the server emits (`ts\tLEVEL\ttarget\tfile:line\tmessage\t{json}`).
import test from 'node:test';
import assert from 'node:assert/strict';
import { CHAIN_ARMS, SEED_CAPACITY_BPS, STAGES, RecoveryChainTracker, activeVideoDelivery, alignSampleClock,
  bindTransportsToClients, chainArmFailures, chainGateFailures, chainSettled, engineFromLabel, evaluatePath,
  goAllocation, recoveryScenario, runScenario } from './recovery-chain.mjs';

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
  const out = path({ atMs: restore + 20000, probeId: 7, capacityBps: 60000, client: 0 });
  assert.equal(out.status, 'FAIL');
  assert.equal(out.breakPoint, STAGES[0]);
  assert.equal(out.reason, 'COMPLETION-NOT-PAIRED-TO-RISE');
  assert.equal(out.stages[STAGES[0]].completionsAfterRestore, 1);
  assert.equal(out.stages[STAGES[0]].postRestoreRises, 1);
  assert.equal(out.stages[STAGES[0]].ok, false);
  // The same rise 2s after a completion that names it closes the stage.
  assert.equal(path({ atMs: restore + 3000, probeId: 7, capacityBps: 60000, client: 0 }).stages[STAGES[0]].ok, true);
});

test('a read that begins at the restore instant is not credited with seeing the wall', () => {
  const wall = 1_800_000_000_000;
  const restore = wall + 18000;
  const ticks = Array.from({ length: 40 }, (_, i) => ({ atMs: restore + i * 1000, receivedWidth: 960,
    framesDelta: 8, receivedFrames: 100 + i * 8, presentedFrames: 400 + i * 15, presentedWidth: 960 }));
  const out = evaluatePath({ client: 0, baseline: { layerWidths: [318, 635, 960], widthPre: 960 }, wallAtMs: wall,
    restoreAtMs: restore, deadlines: {}, observed: ticks,
    records: { commits: [{ client: 0, atMs: restore + 5000, committedBps: 60000 }], grants: [],
      completions: [{ atMs: restore + 3000, probeId: 7, capacityBps: 60000, client: 0 }] } });
  assert.equal(out.status, 'INSUFFICIENT');
  assert.match(out.reason, /allocation-records-unbound-to-this-path/);
  const withGrants = evaluatePath({ client: 0, baseline: { layerWidths: [318, 635, 960], widthPre: 960 },
    wallAtMs: wall, restoreAtMs: restore, deadlines: {}, observed: ticks,
    records: { commits: [{ client: 0, atMs: restore + 5000, committedBps: 60000 }],
      grants: [{ client: 0, atMs: wall - 8000, rank: 2, deficient: false, costBps: 1800000 },
        { client: 0, atMs: restore + 5000, rank: 2, deficient: false, capacityBps: 60000 }],
      completions: [{ atMs: restore + 3000, probeId: 7, capacityBps: 60000, client: 0 }] } });
  // Nothing was observed while the wire was down, so no stage of this "chain" carries recovery evidence.
  assert.equal(withGrants.stages[STAGES[0]].probative, false);
  assert.equal(withGrants.stages[STAGES[1]].probative, false);
  assert.equal(withGrants.stages[STAGES[2]].probative, false);
  assert.equal(withGrants.stages[STAGES[3]].probative, false);
  assert.equal(withGrants.stages[STAGES[2]].ok, true);
  assert.equal(withGrants.aligned, false);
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
