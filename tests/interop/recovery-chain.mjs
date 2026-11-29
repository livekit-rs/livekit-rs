// #432 recovery event chain: probe completion -> allocation commit -> layer delivered -> frames presented.
//
// The congestion leg certified recovery from one client-side pixel deadline, so a red could only say
// "the width never came back". These readers turn the same stimulus into four separately observed events
// per subscriber path, each with its own timestamp and deadline, so a red names the link that broke and
// separates a probe-rate limit from an allocator withholding an affordable layer, from a granted layer
// that never reaches the peer, from a decoder that starves while the right layer is arriving.
//
// Record sources differ per engine, and that asymmetry is part of the measurement:
//   Rust  `remote probe receiver policy settled` (feedback.rs:587) carries a probe id and the capacity it
//         committed but no path. Probe ids are per RemoteFeedbackController, so two subscriber paths
//         legitimately share id numbering - joining completions to paths by id would be wrong. Capacity
//         continuity binds them instead: the settled value reappears in that path's `remote feedback
//         sample.committed_capacity_bps` (feedback.rs:357, path-bound through its stream SSRCs). In run
//         510 this bound 85 of 86 completions to exactly one path, with zero ambiguity.
//         `alloc cost sample` (forward.rs:2106) is keyed by subscriber transport and carries the grant
//         (caps), the layer bitrate ladder (costs) and the allocator's own next requirement
//         (next_probe_wire_bps), but no client. A capacity value alone cannot bind it: run 510's second
//         path stayed pinned at its 100Mbps estimate seed, so that transport's rows held two distinct
//         values and a value-set join left it unbound. The join is a pair instead - an alloc row and a
//         feedback row that agree on the capacity within a short window. Measured on run 510 the two
//         records on a path are 2ms apart at the median and 356ms at p95, and the paired join bound all
//         six subscriber transports with a 7x-to-29x vote margin over the runner-up.
//   Go    `stream allocation: <mode>` (sfu/forwarder.go:1755) carries `participant` (the subscriber, also
//         visible in `subscriberID`), `trackID`, `allocation.TargetLayer.Spatial`, `Bitrates`,
//         `BandwidthRquested` and `BandwidthNeeded`, so grants are per-path natively. But
//         `stream allocator: probe result` (streamallocator.go:749) and `remote bwe: probe finalized`
//         (remote_bwe.go:318) are both logged with `transport: "PUBLISHER"` on this fixture (measured:
//         zero SUBSCRIBER-transport records in the pinned-Go congestion log), so the reference exposes no
//         subscriber-path probe completion. That stage is reported SOURCE-ABSENT, giving PARTIAL rather
//         than borrowing an uplink estimate for a downlink verdict or pretending the stage passed.
// Client side, a subscriber has one inbound-rtp object per layer the SFU ever sent, and only the currently
// forwarded one grows framesReceived. Reading the largest frameWidth therefore returns a frozen pre-wall
// tail (measured: run 510 reported 960 for a path whose active stream was still at 635), so delivery is
// read from the stream whose frame count actually advanced, and a width that never dipped is recorded as
// never-lost rather than counted as a recovery event.
import assert from 'node:assert/strict';

export const STAGES = ['p1-probe-completion', 'p2-layer-commit', 'p3-layer-delivered', 'p4-frames-presented'];
// The value a feedback provider starts with before any estimate arrives: Rust `Feedback::committed`
// (crates/rtc-media/src/feedback.rs:103) and both Go seeds (references/livekit-stable
// pkg/sfu/bwe/remotebwe/remote_bwe.go:110, pkg/sfu/bwe/sendsidebwe/congestion_detector.go:583). A path
// that still reads this at the restore instant was never owned by the detector, so its climb is evidence
// about nothing.
export const SEED_CAPACITY_BPS = 100_000_000;
// The leg label is the only place the launched binary is named (`go-congestion` / `rust-congestion` from
// the runner, `rust-congestion` from the CI job), and the availability rule is engine-specific, so the
// tie-break has to read the label's side rather than equal it.
export const engineFromLabel = label => /(^|[-_])go([-_]|$)/i.test(String(label ?? '')) ? 'go' : 'rust';
const TS = line => Date.parse(line.slice(0, line.indexOf('\t')));
// Inventory/stream tuples are (mid, ssrc, rtx, ...). A probe owner can be an RTX SSRC, so RTX values map
// back to the primary SSRC that browser stats actually report; rtx 0 means "no RTX stream".
const tuples = text => [...String(text ?? '').matchAll(/\("(\d+)", (\d+), (\d+)/g)]
  .map(match => ({ mid: match[1], ssrc: Number(match[2]), rtx: Number(match[3]) }));
const int = value => {
  const n = typeof value === 'number' ? value : Number(/(-?\d+)/.exec(String(value ?? ''))?.[1]);
  return Number.isFinite(n) ? n : undefined;
};
const ladderCost = value => {
  const text = typeof value === 'string' ? value : JSON.stringify(value ?? '');
  const rows = [...text.matchAll(/\[([\d,\s]+)\]/g)]
    .map(match => match[1].split(',').map(Number).filter(Number.isFinite));
  return rows.length ? Math.max(...rows.map(row => Math.max(...row))) : undefined;
};
const RELEVANT = ['remote probe receiver policy settled', 'remote feedback sample', 'alloc cost sample',
  'remote probe padding binding', 'stream allocator: probe result', 'stream allocation: '];

export function parseServerRecords(lines, { atLeastMs = 0, ssrcToClient = new Map(), participantToClient = new Map() } = {}) {
  const commits = [];
  const completions = [];
  const grants = [];
  const bindings = [];
  const census = {};
  const rtxToSsrc = new Map();
  for (const line of lines) {
    const atMs = TS(line);
    if (!Number.isFinite(atMs) || atMs < atLeastMs) continue;
    const message = (line.split('\t')[4] ?? '').trim();
    if (!RELEVANT.some(key => message.includes(key))) continue;
    const payload = /\{.*\}$/.exec(line)?.[0];
    if (!payload) continue;
    let record;
    try {
      record = JSON.parse(payload);
    } catch {
      continue;
    }
    const engine = message.startsWith('stream ') ? 'go' : 'rust';
    census[`${engine} ${message}`] = (census[`${engine} ${message}`] ?? 0) + 1;
    for (const tuple of tuples(record.streams ?? record.inventory)) if (tuple.rtx) rtxToSsrc.set(tuple.rtx, tuple.ssrc);
    const clientOfSsrc = ssrc => ssrcToClient.get(rtxToSsrc.get(ssrc) ?? ssrc);
    if (message.includes('remote probe receiver policy settled')) {
      const outcome = /ProbeOutcome \{ id: (\d+), signal: (\w+), capacity: (\d+)/.exec(record.outcome ?? '');
      if (outcome) completions.push({ atMs, engine, probeId: Number(outcome[1]), signal: outcome[2],
        capacityBps: Number(outcome[3]), transport: null, client: null });
      continue;
    }
    if (message.includes('remote feedback sample')) {
      const committed = int(record.committed_capacity_bps);
      if (committed === undefined) continue;
      const clients = [...new Set(tuples(record.streams).map(tuple => clientOfSsrc(tuple.ssrc)).filter(v => v !== undefined))];
      commits.push({ atMs, engine, client: clients.length === 1 ? clients[0] : null,
        ssrcs: tuples(record.streams).map(tuple => tuple.ssrc), committedBps: committed,
        estimateBps: int(record.receiver_estimate_bps) });
      continue;
    }
    if (message.includes('alloc cost sample')) {
      const caps = (String(record.caps ?? '').match(/-?\d+/g) ?? []).map(Number);
      grants.push({ atMs, engine, transport: record.transport, participant: null, track: null,
        rank: caps.length ? Math.max(...caps) : null, capacityBps: int(record.capacity_bps),
        costBps: ladderCost(record.costs), nextProbeBps: int(record.next_probe_wire_bps),
        deficient: record.deficient === true, congested: record.congested === true });
      continue;
    }
    if (message.includes('remote probe padding binding')) {
      const owner = int(record.owner_ssrc);
      if (owner !== undefined) bindings.push({ atMs, engine, probeId: record.probe_id, ssrc: owner,
        client: clientOfSsrc(owner) ?? null });
      continue;
    }
    if (message.includes('stream allocator: probe result')) {
      completions.push({ atMs, engine, probeId: record.activeProbeClusterId, signal: record.probeSignal,
        capacityBps: int(record.channelCapacity), transport: record.transport,
        client: participantToClient.get(record.participant) ?? null, participant: record.participant });
      continue;
    }
    if (message.includes('stream allocation: ')) {
      const allocation = record.allocation ?? {};
      grants.push({ atMs, engine, transport: null, participant: record.participant, track: record.trackID,
        subscriber: record.subscriberID, rank: int(allocation.TargetLayer?.Spatial),
        temporal: int(allocation.TargetLayer?.Temporal),
        capacityBps: undefined, costBps: ladderCost(allocation.Bitrates),
        neededBps: int(allocation.BandwidthNeeded), requestedBps: int(allocation.BandwidthRquested),
        maxRank: int(allocation.MaxLayer?.Spatial), deficient: allocation.IsDeficient === true });
      continue;
    }
  }
  return { commits, completions, grants, bindings, census };
}

// The only quantity a Rust alloc row and a Rust feedback row share is the committed capacity, so the join
// is a *pair*: an alloc row and a feedback row that agree on that value within a short window. Value alone
// is not enough - a path pinned at its estimate seed contributes two or three distinct values and a
// value-set join leaves it unbound - and time alone is not enough either, because every path runs on the
// same clock. Together they separate the subscriber transports. A transport with too few pairs, or whose
// top two clients are close, is reported unbound so an ambiguous read cannot be used as fact.
export function bindTransportsToClients({ grants, commits, windowMs = 1000, minVotes = 8, marginRatio = 3 }) {
  const index = new Map();
  for (const row of commits) {
    if (row.client === null || row.client === undefined) continue;
    if (!index.has(row.committedBps)) index.set(row.committedBps, new Map());
    const byClient = index.get(row.committedBps);
    const key = String(row.client);
    if (!byClient.has(key)) byClient.set(key, { client: row.client, times: [] });
    byClient.get(key).times.push(row.atMs);
  }
  for (const byClient of index.values()) for (const entry of byClient.values()) entry.times.sort((a, b) => a - b);
  const table = [];
  const transportToClient = new Map();
  const transports = [...new Set(grants.filter(row => row.engine === 'rust' && row.transport !== undefined
    && row.transport !== null).map(row => row.transport))];
  for (const transport of transports) {
    const rows = grants.filter(row => row.transport === transport && row.capacityBps !== undefined);
    const votes = new Map();
    let ambiguous = 0;
    for (const row of rows) {
      const hits = [...(index.get(row.capacityBps)?.values() ?? [])]
        .filter(entry => entry.times.some(atMs => Math.abs(atMs - row.atMs) <= windowMs));
      if (hits.length > 1) ambiguous += 1;
      else if (hits.length === 1) votes.set(hits[0].client, (votes.get(hits[0].client) ?? 0) + 1);
    }
    const ranked = [...votes].sort((a, b) => b[1] - a[1]);
    const best = ranked[0];
    const runnerUp = ranked[1]?.[1] ?? 0;
    const margin = runnerUp ? best[1] / runnerUp : Infinity;
    const bound = best !== undefined && best[1] >= minVotes && margin >= marginRatio;
    if (bound) transportToClient.set(transport, best[0]);
    table.push({ transport, rows: rows.length, votes: [...votes.values()].reduce((a, b) => a + b, 0), ambiguous,
      distinctCapacities: new Set(rows.map(row => row.capacityBps)).size, client: bound ? best[0] : null,
      topVotes: best?.[1] ?? 0, runnerUp, margin: Number.isFinite(margin) ? Number(margin.toFixed(2)) : null,
      verdict: bound ? 'bound' : best ? 'weak-margin' : 'unbound' });
  }
  return { transportToClient, table };
}

// Completions carry a capacity but no path, so attribution is "the capacity this path committed next".
// A completion claimed by two paths is dropped rather than counted twice; one matching no path stays
// engine-level evidence.
export function attributeCompletions({ completions, commits, toleranceMs = 6000 }) {
  const byClient = new Map();
  for (const row of commits) {
    if (row.client === null || row.client === undefined) continue;
    if (!byClient.has(row.client)) byClient.set(row.client, []);
    byClient.get(row.client).push(row);
  }
  let ambiguous = 0;
  let unbound = 0;
  for (const completion of completions) {
    if (completion.client !== null && completion.client !== undefined) continue;
    const winners = [...byClient.entries()].filter(([, rows]) => rows.some(row => row.committedBps === completion.capacityBps
      && row.atMs >= completion.atMs && row.atMs - completion.atMs <= toleranceMs));
    if (winners.length === 1) {
      completion.client = winners[0][0];
      completion.attribution = 'capacity-continuity';
    } else if (winners.length > 1) {
      ambiguous += 1;
      completion.attribution = 'ambiguous';
    } else {
      unbound += 1;
      completion.attribution = 'unbound';
    }
  }
  return { total: completions.length, attributed: completions.filter(row => typeof row.client === 'number').length,
    ambiguous, unbound };
}

/**
 * Browser stats hold one inbound-rtp object per layer the SFU ever sent to this subscriber, and only the
 * forwarded one advances framesReceived. `max(frameWidth)` therefore returns a frozen tail from before the
 * wall (measured in run 510: a path still reading 960 while its active stream delivered 635), which would
 * report a delivery that is not happening. The active stream is therefore the one whose frame count grew,
 * and a tick where none grew reports a stalled path (`receivedWidth: null`) rather than a stale width.
 */
export function activeVideoDelivery(previousStats, currentStats) {
  const before = new Map();
  for (const stat of previousStats ?? []) {
    if (stat?.type === 'inbound-rtp' && Number.isFinite(stat.ssrc)) before.set(stat.ssrc, stat);
  }
  let best = null;
  let maxObservedWidth = 0;
  for (const stat of currentStats ?? []) {
    if (stat?.type !== 'inbound-rtp' || !Number.isFinite(stat.ssrc) || !Number.isFinite(stat.frameWidth)) continue;
    maxObservedWidth = Math.max(maxObservedWidth, stat.frameWidth);
    const frames = Number.isFinite(stat.framesReceived) ? stat.framesReceived : stat.framesDecoded;
    const prior = before.get(stat.ssrc);
    const priorFrames = prior ? (Number.isFinite(prior.framesReceived) ? prior.framesReceived : prior.framesDecoded) : undefined;
    const delta = Number.isFinite(frames) && Number.isFinite(priorFrames) ? frames - priorFrames : 0;
    if (!best || delta > best.framesDelta) {
      best = { ssrc: stat.ssrc, framesDelta: delta, receivedFrames: Number.isFinite(frames) ? frames : null,
        receivedWidth: stat.frameWidth };
    }
  }
  // Nothing advanced, so nothing is being delivered: the widths still sitting in the stats objects are what
  // each stream last showed, and reading one as the current delivery is how a paused path looks healthy.
  if (!best || !(best.framesDelta > 0)) {
    return { ssrc: null, framesDelta: 0, receivedFrames: best?.receivedFrames ?? null, receivedWidth: null,
      maxObservedWidth, stalled: true };
  }
  return { ...best, maxObservedWidth, stalled: false };
}

/**
 * The harness timeline is stamped on `performance.now()` while the server log - and therefore every
 * stage instant - is in epoch ms. A WebRTC stats entry carries both clocks, so the median gap between
 * them aligns the two views, and its spread bounds how far apart one event can read on each.
 */
export function alignSampleClock(rows, { statsOf = () => [] } = {}) {
  const offsets = rows.map(row => {
    const stamps = statsOf(row).map(stat => stat?.timestamp).filter(Number.isFinite);
    return stamps.length ? Math.max(...stamps) - (row.atMonotonicMs ?? 0) : null;
  }).filter(Number.isFinite).sort((a, b) => a - b);
  if (!offsets.length) return null;
  const offsetMs = offsets[Math.floor(offsets.length / 2)];
  return { offsetMs, spreadMs: offsets.at(-1) - offsets[0], samples: offsets.length,
    epochOf: atMonotonicMs => Math.round(atMonotonicMs + offsetMs) };
}

const stageDeadline = (deadlines, stage) => deadlines?.[stage] ?? null;

/**
 * Four-point chain for one subscriber path. Stages are searched independently from the moment the wall
 * lifted, so their ordering is a claim that can fail rather than an artefact of the search order.
 *
 * `baseline` is measured, never assumed: rankPre/costPre come from the grants this path held before the
 * wall, layerWidths from the publisher's own coded frame sizes, widthPre from what the page presented.
 */
export function evaluatePath({ client, baseline, wallAtMs, restoreAtMs, records, observed, deadlines,
  availability = {}, widthTolerance = 0.95 }) {
  const pathCommits = records.commits.filter(row => row.client === client).sort((a, b) => a.atMs - b.atMs);
  const pathGrants = records.grants.filter(row => row.client === client).sort((a, b) => a.atMs - b.atMs);
  const pathDone = records.completions.filter(row => row.client === client).sort((a, b) => a.atMs - b.atMs);
  const ticks = [...observed].sort((a, b) => a.atMs - b.atMs);
  const sources = { commits: pathCommits.length, grants: pathGrants.length, completions: pathDone.length, ticks: ticks.length };
  const missing = [];
  if (!pathGrants.length) missing.push('allocation-records-unbound-to-this-path');
  if (!ticks.length) missing.push('client-observations');
  if (missing.length) return { client, status: 'INSUFFICIENT', breakPoint: null, reason: missing.join('+'),
    lastObservedAtMs: ticks.at(-1)?.atMs ?? null, stages: {}, sources, unavailable: [] };
  const rankPre = Math.max(-1, ...pathGrants.filter(row => row.atMs < wallAtMs && row.rank !== null).map(row => row.rank));
  const costPre = Math.max(0, ...pathGrants.filter(row => row.atMs < wallAtMs && row.rank === rankPre)
    .map(row => row.costBps ?? 0));
  const under = pathCommits.filter(row => row.atMs >= wallAtMs && row.atMs <= restoreAtMs).map(row => row.committedBps);
  const floor = under.length ? Math.min(...under) : null;
  const stages = {};
  const unavailable = [];
  // Frame deltas come from consecutive observations, and the spacing between them is the resolution any
  // ordering claim about client-side stages can be made at.
  const activity = ticks.map((row, index) => {
    const previous = ticks[index - 1];
    const framesDelta = Number.isFinite(row.framesDelta) ? row.framesDelta
      : previous && Number.isFinite(row.receivedFrames) && Number.isFinite(previous.receivedFrames)
        ? row.receivedFrames - previous.receivedFrames : null;
    const presentedDelta = previous && Number.isFinite(row.presentedFrames) && Number.isFinite(previous.presentedFrames)
      ? row.presentedFrames - previous.presentedFrames : null;
    return { ...row, framesDelta, presentedDelta };
  });
  const gaps = ticks.slice(1).map((row, index) => row.atMs - ticks[index].atMs).filter(value => value > 0)
    .sort((a, b) => a - b);
  const samplingMs = gaps.length ? gaps[Math.floor(gaps.length / 2)] : 1000;
  // P1: this path's committed capacity climbed off the congestion floor, with a probe completion event
  // for that capacity just before it. A climb with no completion is an unexplained gauge move; a
  // completion with no climb committed nothing to this path.
  let p1 = null;
  for (let i = 1; i < pathCommits.length && !p1; i++) {
    const row = pathCommits[i];
    const prev = pathCommits[i - 1];
    if (row.atMs <= restoreAtMs || !(row.committedBps > prev.committedBps * 1.05)) continue;
    if (floor !== null && !(row.committedBps > floor)) continue;
    const done = pathDone.find(each => each.capacityBps === row.committedBps && each.atMs <= row.atMs
      && row.atMs - each.atMs <= 6000)
      ?? pathDone.find(each => each.atMs <= row.atMs && row.atMs - each.atMs <= 6000 && each.capacityBps >= prev.committedBps);
    if (done) p1 = { atMs: row.atMs, fromBps: prev.committedBps, toBps: row.committedBps, probeId: done.probeId,
      completionAtMs: done.atMs, attribution: done.attribution ?? 'participant' };
  }
  const postRises = pathCommits.filter((row, i) => i > 0 && row.atMs > restoreAtMs
    && row.committedBps > pathCommits[i - 1].committedBps * 1.05);
  // A stage only carries recovery evidence if the path was actually depressed on it when the wire opened.
  // Without that check, a path the wall never bit reads as an aligned four-point chain: run 510's second
  // client held the 100 Mbps seed from Feedback::new (crates/rtc-media/src/feedback.rs:103) straight
  // through the constrained window, so its "capacity rise" and "re-grant" happened ~10s before the
  // restore and describe nothing about the recovery.
  const capacityPre = Math.max(0, ...pathCommits.filter(row => row.atMs < wallAtMs).map(row => row.committedBps));
  const atRestore = pathCommits.filter(row => row.atMs <= restoreAtMs).at(-1)?.committedBps ?? null;
  const seedPinned = atRestore === SEED_CAPACITY_BPS && capacityPre === SEED_CAPACITY_BPS;
  const p1Probative = atRestore !== null && capacityPre > 0 && atRestore < capacityPre * 0.9;
  if (p1) stages[STAGES[0]] = { ok: true, probative: p1Probative, ...p1 };
  else if (availability[STAGES[0]] === false) {
    stages[STAGES[0]] = { ok: false, reason: 'SOURCE-ABSENT', postRestoreRises: postRises.length,
      maxCommittedAfterRestore: Math.max(0, ...pathCommits.filter(row => row.atMs > restoreAtMs).map(row => row.committedBps)) };
    unavailable.push(STAGES[0]);
  } else if (!p1Probative) {
    // Nothing was depressed when the wire opened, so there is no capacity climb to attribute a probe to.
    stages[STAGES[0]] = { ok: false, probative: false, reason: seedPinned ? 'CAPACITY-SEED-PINNED' : 'CAPACITY-ALREADY-OPEN',
      capacityPreBps: capacityPre, capacityAtRestoreBps: atRestore };
    unavailable.push(STAGES[0]);
  } else stages[STAGES[0]] = { ok: false, probative: true, floorBps: floor, postRestoreRises: postRises.length,
    completionsAfterRestore: pathDone.filter(done => done.atMs > restoreAtMs).length,
    maxCommittedAfterRestore: Math.max(0, ...pathCommits.filter(row => row.atMs > restoreAtMs).map(row => row.committedBps)) };
  // P2: the allocator re-granted the pre-wall rank on this path and stopped calling it deficient. Where it
  // never did, the same records separate the causes: capacity that stayed below what the layer costs (a
  // probe-rate limit) versus capacity at or above it while the grant stays low (withheld).
  const afterRestore = pathGrants.filter(row => row.atMs > restoreAtMs);
  const p2 = afterRestore.find(row => row.rank !== null && row.rank >= rankPre && row.deficient === false) ?? null;
  const ceiling = Math.max(0, ...afterRestore.map(row => row.capacityBps ?? row.requestedBps ?? 0));
  const grantAtRestore = pathGrants.filter(row => row.atMs <= restoreAtMs).at(-1) ?? null;
  const p2Probative = grantAtRestore !== null
    && ((grantAtRestore.rank ?? -1) < rankPre || grantAtRestore.deficient === true);
  stages[STAGES[1]] = p2 ? { ok: true, probative: p2Probative, atMs: p2.atMs, rank: p2.rank, capacityBps: p2.capacityBps,
    engine: p2.engine }
    : { ok: false, probative: p2Probative, rankPre, costPreBps: costPre, capacityCeilingBps: ceiling,
      recordsAfterRestore: afterRestore.length,
      bestRankAfterRestore: afterRestore.length ? Math.max(...afterRestore.map(row => row.rank ?? -1)) : null,
      nextProbeBps: Math.max(0, ...afterRestore.map(row => row.nextProbeBps ?? 0)),
      neededBps: Math.max(0, ...afterRestore.map(row => row.neededBps ?? row.costBps ?? 0)),
      deficientRows: afterRestore.filter(row => row.deficient).length };
  // P3: the peer actually receives the granted layer. `rid` is absent on these legs (the SFU forwards one
  // spatial layer per SSRC without the header extension), so the coded frame size in inbound-rtp is the
  // layer identity, translated through the publisher's own layer geometry. A width that only appears in a
  // stream whose frame count is not advancing is a stale tail, not a delivery.
  // rankPre is the highest rank this path held before the wall, so the widest frame the page presented at
  // that point is that rank's measured width. The rung series is preferred when it has an entry, and the
  // fallback is the same fact rather than a guess about the encoder's ladder.
  const wantWidth = baseline?.layerWidths?.[rankPre] ?? (baseline?.widthPre ? baseline.widthPre : undefined);
  const atTarget = row => wantWidth !== undefined && (row?.receivedWidth ?? 0) >= wantWidth * widthTolerance;
  const active = row => (row?.framesDelta ?? 0) >= 2;
  const dipWindow = activity.filter(row => row.atMs >= wallAtMs && row.atMs <= restoreAtMs);
  const deliveredDip = wantWidth !== undefined && dipWindow.some(row => !atTarget(row) || !active(row));
  // A single frame at the target width is not a delivery: run 510's first client got one retransmitted
  // 960-coded frame 24s after the restore while the live stream was still at 318, and the sustained
  // delivery only began at 60s. The claim therefore needs the target width over consecutive samples.
  const p3Index = activity.findIndex((row, index) => row.atMs > restoreAtMs && atTarget(row) && active(row)
    && atTarget(activity[index + 1]) && (activity[index + 1]?.framesDelta ?? 0) >= 1);
  const p3 = p3Index === -1 ? null : activity[p3Index];
  const tickAtRestore = activity.filter(row => row.atMs <= restoreAtMs).at(-1) ?? null;
  // Depression has to be seen, not assumed: a read that begins at the restore instant has no before-state,
  // so the climb it shows cannot be attributed to the wall lifting.
  const p3Probative = tickAtRestore !== null && (!atTarget(tickAtRestore)
    || (Number.isFinite(tickAtRestore.framesDelta) && tickAtRestore.framesDelta < 2));
  stages[STAGES[2]] = p3 ? { ok: true, atMs: p3.atMs, receivedWidth: p3.receivedWidth, framesDelta: p3.framesDelta,
    wantWidth, probative: p3Probative, state: deliveredDip ? 'regained' : 'never-lost' }
    : { ok: false, wantWidth: wantWidth ?? null, rankPre, dipped: deliveredDip,
      probative: p3Probative,
      staleTail: wantWidth !== undefined && activity.some(row => row.atMs > restoreAtMs
        && !active(row) && (row.maxObservedWidth ?? row.receivedWidth ?? 0) >= wantWidth * widthTolerance),
      maxReceivedWidth: Math.max(0, ...ticks.map(row => row.maxObservedWidth ?? row.receivedWidth ?? 0)) };
  // P4: frames are presented at the pre-wall width after the layer arrived. A painted frame that never
  // changed is a freeze, not a presentation, so the loss test uses both the width and the counter.
  const widthPre = baseline?.widthPre ?? wantWidth ?? 0;
  const baseFrames = ticks.find(row => row.atMs >= restoreAtMs)?.presentedFrames ?? 0;
  const presentedLost = dipWindow.some(row => (row.presentedWidth ?? 0) < widthPre * widthTolerance
    || (row.presentedDelta ?? 0) <= 0);
  const p4 = ticks.find(row => row.atMs > restoreAtMs && row.presentedFrames >= baseFrames + 20
    && (row.presentedWidth ?? 0) >= widthPre * widthTolerance) ?? null;
  const presAtRestore = activity.filter(row => row.atMs <= restoreAtMs).at(-1) ?? null;
  const p4Probative = presAtRestore !== null && ((presAtRestore.presentedWidth ?? 0) < widthPre * widthTolerance
    || (Number.isFinite(presAtRestore.presentedDelta) && presAtRestore.presentedDelta <= 0));
  stages[STAGES[3]] = p4 ? { ok: true, atMs: p4.atMs, presentedFrames: p4.presentedFrames,
    presentedWidth: p4.presentedWidth, probative: p4Probative,
    state: presentedLost ? 'regained' : 'never-lost' }
    : { ok: false, probative: p4Probative, needPresentedFramesAbove: baseFrames, widthPre,
      lastPresentedFrames: ticks.at(-1)?.presentedFrames ?? 0, lastPresentedWidth: ticks.at(-1)?.presentedWidth ?? null };
  // A stage the path was not depressed on at the restore instant carries no recovery evidence, and the
  // client-side stages are only resolved to the sampling interval, so the sequence claim is checked over
  // the probative stages with that tolerance rather than pretending 1s ticks prove strict causality.
  const reached = STAGES.filter(stage => stages[stage].ok && stages[stage].probative !== false);
  const times = reached.map(stage => stages[stage].atMs);
  const ordered = times.every((value, index) => index === 0 || value >= times[index - 1] - samplingMs);
  const checked = STAGES.filter(stage => !unavailable.includes(stage));
  const firstMissing = checked.find(stage => !stages[stage].ok) ?? null;
  const lastAt = ticks.at(-1)?.atMs ?? restoreAtMs;
  let breakPoint = firstMissing;
  let reason = 'chain-closed';
  if (firstMissing === STAGES[0]) reason = stages[firstMissing].completionsAfterRestore === 0 ? 'NO-PROBE-COMPLETION'
    : stages[firstMissing].postRestoreRises === 0 ? 'COMMITTED-CAPACITY-FLAT' : 'COMPLETION-NOT-PAIRED-TO-RISE';
  else if (firstMissing === STAGES[1]) reason = !afterRestore.length ? 'NO-ALLOCATION-RECORD-AFTER-RESTORE'
    : costPre > 0 && ceiling < costPre ? 'COMMIT-RATE-LIMITED' : 'ALLOCATOR-WITHHELD';
  else if (firstMissing === STAGES[2]) reason = !wantWidth ? 'LAYER-GEOMETRY-UNKNOWN'
    : stages[STAGES[2]].staleTail ? 'STALE-TAIL-NOT-ACTIVE' : 'GRANTED-LAYER-NOT-DELIVERED';
  else if (firstMissing === STAGES[3]) reason = stages[STAGES[2]].ok ? 'DECODE-STALL' : 'PRESENTATION-WIDTH-NEVER-RESTORED';
  else if (!ordered) {
    breakPoint = reached.find((stage, index) => index > 0 && stages[reached[index - 1]].atMs > stages[stage].atMs + samplingMs)
      ?? STAGES.at(-1);
    reason = 'STAGE-ORDER-INVERTED';
  }
  const status = !ordered ? 'FAIL' : firstMissing === null ? (unavailable.length ? 'PARTIAL' : 'PASS') : 'FAIL';
  // A path is only probative for the causal claim when all four stages closed *and* each one had
  // something to recover. `unavailable` covers a source that cannot describe the path (Go has no
  // subscriber probe record, a seed-pinned path has no detector-owned capacity), so the stage is not
  // counted as an event.
  const nonProbative = STAGES.filter(stage => !unavailable.includes(stage) && !reached.includes(stage));
  return { client, status, breakPoint, reason, unavailable, nonProbative, ordered, samplingMs,
  lastObservedAtMs: lastAt,
  aligned: status === 'PASS' && reached.length === STAGES.length, overdue: typeof breakPoint === 'string'
    && stageDeadline(deadlines, breakPoint) !== null && lastAt - restoreAtMs >= stageDeadline(deadlines, breakPoint),
  rankPre, costPreBps: costPre, floorBps: floor, sources, stages,
  latencyMs: Object.fromEntries(STAGES.filter(stage => stages[stage]?.ok).map(stage => [stage.slice(0, 2), stages[stage].atMs - restoreAtMs])) };
}

// An empty P1 window is a failed completion on Rust (which settles a policy verdict for every probe it
// runs, measured at 86 records in run 510), but a missing source on Go, whose probe records on this
// fixture are all publisher-transport and so cannot describe a subscriber path at all.
export function stageAvailability(records, engine) {
  return { [STAGES[0]]: engine === 'rust' || records.completions.some(row => row.engine === engine
      && row.transport && row.transport !== 'PUBLISHER'),
  [STAGES[1]]: records.grants.some(row => row.engine === engine), [STAGES[2]]: true, [STAGES[3]]: true };
}

export function evaluateRecoveryChain({ clients, engine = 'rust', wallAtMs, restoreAtMs, records, ticksByClient,
  baselines, deadlines, binding = null }) {
  const availability = stageAvailability(records, engine);
  const paths = clients.map(client => evaluatePath({ client, baseline: baselines?.[client], wallAtMs, restoreAtMs,
    records, observed: ticksByClient.get(client) ?? [], deadlines, availability }));
  const statuses = paths.map(path => path.status);
  const status = statuses.includes('FAIL') ? 'FAIL'
    : statuses.length && statuses.every(value => value === 'PASS') ? 'PASS'
    : statuses.includes('PARTIAL') && !statuses.includes('INSUFFICIENT') ? 'PARTIAL' : 'INSUFFICIENT';
  return { status, paths, stages: STAGES, engine, availability, census: records.census ?? {},
    completions: records.completions.length, commits: records.commits.length, grants: records.grants.length,
    binding: binding?.table ?? null, attribution: records.attribution ?? null };
}

/**
 * Incremental wrapper for the leg: log lines and client ticks arrive over time and the chain is rebuilt
 * from what has been observed, so the wait ends the moment every path closes or a stage goes overdue,
 * instead of running to a wall-clock pixel deadline.
 */
export class RecoveryChainTracker {
  constructor(options) {
    this.options = options;
    this.records = { commits: [], completions: [], grants: [], bindings: [], census: {} };
    this.ticksByClient = new Map((options.clients ?? []).map(client => [client, []]));
    this.transportToClient = new Map();
    this.bindingTable = [];
    this.lineCount = 0;
  }

  ingest(lines) {
    const parsed = parseServerRecords(lines, { atLeastMs: (this.options.wallAtMs ?? 0) - (this.options.baselineMs ?? 60000),
      ssrcToClient: this.options.ssrcToClient, participantToClient: this.options.participantToClient });
    for (const key of ['commits', 'completions', 'grants', 'bindings']) this.records[key].push(...parsed[key]);
    for (const [message, count] of Object.entries(parsed.census)) this.records.census[message] = (this.records.census[message] ?? 0) + count;
    this.lineCount += lines.length;
    // Transports only become distinguishable once the committed-capacity series diverges under the wall,
    // so the join is recomputed over everything seen rather than frozen at the first record.
    const { transportToClient, table } = bindTransportsToClients({ grants: this.records.grants, commits: this.records.commits });
    this.transportToClient = transportToClient;
    this.bindingTable = table;
    this.records.attribution = attributeCompletions({ completions: this.records.completions, commits: this.records.commits });
    for (const row of this.records.grants) row.client = row.engine === 'go'
      ? (this.options.participantToClient?.get(row.participant) ?? null) : (transportToClient.get(row.transport) ?? null);
    return this.records;
  }

  tick(atMs, clients) {
    for (const [client, row] of clients.entries()) {
      if (!this.ticksByClient.has(client)) this.ticksByClient.set(client, []);
      this.ticksByClient.get(client).push({ atMs, ...row });
    }
  }

  build() {
    return evaluateRecoveryChain({ ...this.options, records: this.records, ticksByClient: this.ticksByClient,
      binding: { table: this.bindingTable } });
  }
}

// Gate clauses kept apart from the evaluation so the leg files its row before throwing, and so the
// self-test can show each clause is load-bearing. Rust is the gated engine: all four sources exist, so a
// path whose stage cannot be observed (Go P1, a seed-pinned capacity) is not counted as an alignment.
export function chainGateFailures(chain, { allowPartial = false, requireAligned = 1 } = {}) {
  if (!chain.paths?.length) return ['no-paths'];
  const failures = [];
  for (const path of chain.paths) {
    if (path.status === 'FAIL') failures.push(`client-${path.client}:break=${path.breakPoint ?? '-'}=${path.reason}`);
    if (path.status === 'INSUFFICIENT') failures.push(`client-${path.client}=${path.reason}`);
  }
  const aligned = chain.paths.filter(path => path.ordered !== false
    && (allowPartial || path.unavailable.length === 0)
    && STAGES.filter(stage => !path.unavailable.includes(stage))
      .every(stage => path.stages[stage]?.ok && path.stages[stage].probative !== false)).length;
  if (aligned < requireAligned) failures.push(`fewer-than-${requireAligned}-probative-aligned-paths(${aligned})`);
  if (chain.paths.length < 2) failures.push(`fewer-than-two-bound-subscriber-paths(${chain.paths.length})`);
  return failures;
}

// When the leg may stop watching a path: it either closed, or a source cannot describe it so no further
// record would change the verdict, or the stage it is stuck on is past its own deadline. An insufficient
// path is not settled - it may still be waiting for the first record to reach it.
export function chainSettled(chain) {
  return (chain.paths?.length ?? 0) > 0 && chain.paths.every(path => path.aligned === true
    || path.status === 'PARTIAL' || (path.status === 'FAIL' && path.overdue === true));
}

// Server envelope (`ts\tLEVEL\ttarget\tfile:line\tmessage\t{json}`) so fixtures exercise the real parser.
const line = (atMs, target, message, fields) => `${new Date(atMs).toISOString()}\tDEBUG\t${target}\tsrc/x.rs:0\t${message}\t${JSON.stringify(fields)}`;
export const rustSettled = (atMs, probeId, capacityBps, signal = 'NotCongesting') =>
  line(atMs, 'livekit.rtc_media::feedback', 'remote probe receiver policy settled', { outcome:
    `ProbeOutcome { id: ${probeId}, signal: ${signal}, capacity: ${capacityBps}, result: ProbeResult { start_time_ns: 1, end_time_ns: 2, packets_probe: 30, bytes_probe: 8000, packets_non_probe_primary: 5, bytes_non_probe_primary: 4000, packets_non_probe_rtx: 0, bytes_non_probe_rtx: 0, is_completed: true } }` });
export const rustFeedback = (atMs, committedBps, audioSsrc, videoSsrc, rtxSsrc) =>
  line(atMs, 'livekit.rtc_media::feedback', 'remote feedback sample', { mode: 'ReceiverEstimate',
    receiver_estimate_bps: 900000, committed_capacity_bps: committedBps, remb_owner: '"3"', remb_ssrc: `Some(${videoSsrc})`,
    streams: `[("0", ${audioSsrc}, 0, 0, 0, 0, 100, false, true), ("3", ${videoSsrc}, ${rtxSsrc}, 0, 0, 0, 200, true, true)]` });
export const rustAlloc = (atMs, transport, capacityBps, caps, { deficient = false, congested = false, costBps = 1800000, nextProbeBps } = {}) =>
  line(atMs, 'livekit.rtc_media::forward', 'alloc cost sample', { transport: String(transport),
    capacity_bps: capacityBps === undefined ? 'None' : `Some(${capacityBps})`, constrained_bps: 'None', allocated_bps: 1000,
    video_budget_bps: 'None', caps: `[${caps.join(', ')}]`, deficient, congested,
    next_probe_wire_bps: nextProbeBps === undefined ? 'None' : `Some(${nextProbeBps})`,
    costs: `[([160000, 450000, ${costBps}], [160000, 450000, ${costBps}], [160000, 450000, ${costBps}])]` });
export const goProbeResult = (atMs, participant, channelCapacity, probeId = 1, transport = 'PUBLISHER') =>
  line(atMs, 'livekit.transport.cc', 'stream allocator: probe result', { participant, transport,
    activeProbeClusterId: probeId, probeSignal: 'NOT_CONGESTING', channelCapacity });
export const goAllocation = (atMs, participant, track, spatial, { costBps = 1800000, deficient = false,
  neededBps, requestedBps = costBps } = {}) =>
  line(atMs, 'livekit.sub', 'stream allocation: opportunistic', { participant, trackID: track,
    subscriberID: `${participant}:1795936834718476000`, allocation: { PauseReason: 'NOT_PAUSED', IsDeficient: deficient,
      BandwidthRquested: requestedBps, BandwidthDelta: 0, BandwidthNeeded: neededBps ?? (deficient ? costBps : 0),
      Bitrates: [[0, 0, 0, 0], [160000, 450000, costBps, costBps], [160000, 450000, costBps, costBps]],
      TargetLayer: { Spatial: spatial, Temporal: 3 }, RequestLayerSpatial: spatial, MaxLayer: { Spatial: 2, Temporal: 3 },
      DistanceToDesired: deficient ? 1 : 0 } });

// SSRC spaces are deliberately far apart: a primary SSRC of one path must not collide with the RTX SSRC
// of another, which is exactly the mis-join this mapping has to survive.
export const SCENARIO_PATHS = [{ client: 0, audioSsrc: 7001, videoSsrc: 7101, rtxSsrc: 9101, transport: '1' },
  { client: 1, audioSsrc: 7002, videoSsrc: 7201, rtxSsrc: 9201, transport: '2' }];
const LAYER_WIDTHS = [318, 635, 960];
// Re-derived from the measured green distribution of run 510 (filed CI artefacts, un_510): the probe
// completion landed 3.1-10.6s after the restore and the layer commit 43.5-58.7s after it, while the leg
// window itself is 75s (tests/interop/run.mjs RECOVERY_WINDOW_MS). A tighter P2 budget would call a
// recovering path overdue before the allocator had actually had its samples.
export const DEADLINES = { [STAGES[0]]: 30000, [STAGES[1]]: 65000, [STAGES[2]]: 70000, [STAGES[3]]: 75000 };

/**
 * One scenario generator whose counter-arms are single-knob changes from the green reference, so an arm
 * that fails to move the verdict reads as a broken knob rather than a broken fixture. Numbers are the
 * measured run 510 shapes: floor 25k after the wall, staircase to 1.62Mbps, top-layer cost 1.8Mbps, one
 * feedback and one alloc record per allocator sample (they are 2ms apart on the real engine), and client
 * ticks at the 1s the leg samples at.
 */
const SAMPLES_PER_STEP = 4;
export function recoveryScenario({ engine = 'rust', now = 1_800_000_000_000, probeCeilingBps = 4000000,
  restoreRankAfterMs = null, rankAfterRestore = 1, deliveredWidth = 960, presented = 'grows',
  completions = true, bindableCapacity = true, widthBeforeGrant = null, capacitySeries = null,
  pinnedSeed = false, sameSeries = false, deliverAfterMs = null, frozenTail = false, neverLostWidth = null,
  seedPath = null, silentAfterRestore = false, lastTickMs = 70000 } = {}) {
  const wallAtMs = now;
  const restoreAtMs = now + 18000;
  const ssrcToClient = new Map();
  const participantToClient = new Map();
  const baselines = {};
  const lines = [];
  const ticks = [];
  for (const path of SCENARIO_PATHS) {
    ssrcToClient.set(path.audioSsrc, path.client);
    ssrcToClient.set(path.videoSsrc, path.client);
    participantToClient.set(`client-${path.client}`, path.client);
    baselines[path.client] = { layerWidths: LAYER_WIDTHS, widthPre: 960 };
    const identity = `client-${path.client}`;
    const track = `TR_${path.client}`;
    // Run 510 gave each path its own capacity ladder; identical series would make the transport join
    // ambiguous, which is exercised by its own arm rather than being the default fixture.
    // Unbinding means the alloc record shares no capacity value with the feedback series, which is the
    // only join available; the transport name itself carries no client identity either way.
    const shift = bindableCapacity ? 0 : 1000019;
    // A seed-pinned path keeps `Feedback::committed` at its initial 100 Mbps through the whole wall, which
    // is what run 510's second client did: the detector never owned the path, so no climb is attributable.
    const seeded = seedPath === 'all' || seedPath === path.client;
    const capacityAt = step => (capacitySeries ? Math.round(capacitySeries[step] * (sameSeries ? 1 : 1 + 0.05 * path.client))
      : Math.round(25000 * 2.2 ** step * (sameSeries ? 1 : 1 + 0.05 * path.client))) + shift;
    if (engine === 'go') {
      lines.push(goAllocation(wallAtMs - 8000, identity, track, 2, { deficient: false }));
      lines.push(goAllocation(wallAtMs + 2000, identity, track, seeded ? 2 : 0, seeded ? { deficient: false }
        : { deficient: true, neededBps: 1800000, requestedBps: 25000 }));
      if (completions && !seeded) lines.push(goProbeResult(wallAtMs + 2000, identity, 25000));
    } else {
      lines.push(rustFeedback(wallAtMs - 8000, 100000000, path.audioSsrc, path.videoSsrc, path.rtxSsrc));
      lines.push(rustAlloc(wallAtMs - 8000, path.transport, 100000000 + shift, [2], { deficient: false }));
      lines.push(rustFeedback(wallAtMs + 2000, seeded ? 100000000 : 25000, path.audioSsrc, path.videoSsrc, path.rtxSsrc));
      lines.push(rustAlloc(wallAtMs + 2000, path.transport, (seeded ? 100000000 : 25000) + shift, seeded ? [2] : [0],
        seeded ? {} : { deficient: true, congested: true }));
    }
    for (let step = 1; step <= 7; step++) {
      // The pinned-seed path keeps its pre-wall estimate for its first samples, which is the shape that
      // left run 510's value-set join with two distinct capacities but this join still unambiguous.
      const pinned = seeded || (pinnedSeed && path.client === 0 && step <= 6);
      const capacity = pinned ? 100000000 : capacityAt(step);
      if (!pinned && capacity > probeCeilingBps) break;
      const rank = pinned ? 2 : restoreRankAfterMs !== null && step * 5000 >= restoreRankAfterMs ? 2 : rankAfterRestore;
      const deficient = rank !== 2;
      for (let sample = 0; sample < SAMPLES_PER_STEP; sample++) {
        const atMs = restoreAtMs + step * 5000 + sample * 200;
        if (engine === 'go') {
          // The pinned forwarder logs an allocation only when IsDeficient, PauseReason, TargetLayer or
          // RequestLayerSpatial differs from the last one it stored
          // (references/livekit-stable pkg/sfu/forwarder.go:1747-1756), so a path the allocator left alone
          // after the wall lifts contributes no record at all. That shape has to be representable, or the
          // reader calls a silent allocator a rate-limited one.
          if (silentAfterRestore) continue;
          if (completions && !seeded) lines.push(goProbeResult(atMs, identity, capacity, step));
          lines.push(goAllocation(atMs, identity, track, rank, { deficient, neededBps: deficient ? 1800000 : 0,
            requestedBps: Math.min(capacity, 1800000) }));
        } else {
          if (completions && !seeded) lines.push(rustSettled(atMs, step, capacity));
          lines.push(rustFeedback(atMs, capacity, path.audioSsrc, path.videoSsrc, path.rtxSsrc));
          lines.push(rustAlloc(atMs, path.transport, capacity + shift, [rank],
            { deficient, congested: rank !== 2, nextProbeBps: deficient ? 2168148 : undefined }));
        }
      }
    }
  }
  for (let t = -20; t * 1000 <= lastTickMs; t++) {
    // Samples start before the wall: a stage that was not depressed when the wire restored carries no
    // recovery evidence, so the fixture has to be able to show both shapes.
    const atMs = restoreAtMs + t * 1000;
    const preWall = atMs <= wallAtMs;
    const inWindow = !preWall && atMs <= restoreAtMs;
    const grantedBack = t * 1000 >= (deliverAfterMs ?? restoreRankAfterMs ?? 30000);
    ticks.push({ atMs, rows: SCENARIO_PATHS.map(path => {
      // The seed-pinned path was never owned by the detector, so the client kept the top layer through
      // the whole constrained window; its server-side and client-side shapes have to agree.
      const untouched = seedPath === 'all' || seedPath === path.client;
      const width = untouched || frozenTail || preWall ? deliveredWidth : inWindow ? neverLostWidth ?? 318
        : grantedBack ? deliveredWidth : widthBeforeGrant ?? 635;
      const flowing = untouched || !frozenTail || preWall;
      return { client: path.client, receivedWidth: width, receivedFrames: flowing ? 100 + (t + 20) * 8 : 100,
        presentedFrames: presented === 'grows' && flowing ? 400 + (t + 20) * 15 : 400,
        presentedWidth: presented === 'grows' ? width : 635 };
    }) });
  }
  return { engine, wallAtMs, restoreAtMs, deadlines: DEADLINES, ssrcToClient, participantToClient, baselines,
    lines, ticks, clients: SCENARIO_PATHS.map(path => path.client) };
}

export function runScenario(scenario) {
  const tracker = new RecoveryChainTracker({ clients: scenario.clients, engine: scenario.engine,
    wallAtMs: scenario.wallAtMs, restoreAtMs: scenario.restoreAtMs, deadlines: scenario.deadlines,
    ssrcToClient: scenario.ssrcToClient, participantToClient: scenario.participantToClient, baselines: scenario.baselines });
  tracker.ingest(scenario.lines);
  for (const tick of scenario.ticks) tracker.tick(tick.atMs, new Map(tick.rows.map(row => [row.client, row])));
  return tracker.build();
}

// Each row is a fixture that must move the chain to the declared verdict, breakpoint and reason, and must
// leave the declared number of gate failures. An arm whose stimulus never reaches the reader is the
// vacuous-pass this table exists to catch, so it is exported for `node --test` rather than kept behind
// the CLI flag.
export const CHAIN_ARMS = {
green: [recoveryScenario({ restoreRankAfterMs: 30000 }), 'PASS', null, null, null, 0],
  rateLimited: [recoveryScenario({ probeCeilingBps: 1621392 }), 'FAIL', STAGES[1], 'COMMIT-RATE-LIMITED', null, 3],
  withheld: [recoveryScenario({}), 'FAIL', STAGES[1], 'ALLOCATOR-WITHHELD', null, 3],
  noCompletion: [recoveryScenario({ completions: false, restoreRankAfterMs: 40000 }), 'FAIL', STAGES[0], 'NO-PROBE-COMPLETION', null, 3],
  capacityFlat: [recoveryScenario({ capacitySeries: [25000, 24100, 23200, 22300, 21400, 20500, 19600, 18700],
    restoreRankAfterMs: 40000 }), 'FAIL', STAGES[0], 'COMMITTED-CAPACITY-FLAT', null, 3],
  notDelivered: [recoveryScenario({ deliveredWidth: 635, restoreRankAfterMs: 25000 }), 'FAIL', STAGES[2], 'GRANTED-LAYER-NOT-DELIVERED', null, 3],
  staleTail: [recoveryScenario({ frozenTail: true, restoreRankAfterMs: 25000 }), 'FAIL', STAGES[2], 'STALE-TAIL-NOT-ACTIVE', null, 3],
  // A closed chain whose client-side stages were never depressed proves nothing about recovery, so the
  // probative rule has to cost it the alignment even though every stage reported ok.
  neverLostTail: [recoveryScenario({ neverLostWidth: 960, restoreRankAfterMs: 25000 }), 'PASS', null, null,
    chain => chain.paths.every(path => path.ordered && path.stages[STAGES[2]].state === 'never-lost'
      && path.stages[STAGES[2]].probative === false), 1],
  decodeStall: [recoveryScenario({ presented: 'frozen', restoreRankAfterMs: 25000 }), 'FAIL', STAGES[3], 'DECODE-STALL', null, 3],
  orderInverted: [recoveryScenario({ restoreRankAfterMs: 25000, deliverAfterMs: 10000 }), 'FAIL', STAGES[2], 'STAGE-ORDER-INVERTED', null, 3],
  unboundPath: [recoveryScenario({ bindableCapacity: false }), 'INSUFFICIENT', null, null, null, 3],
  pinnedSeed: [recoveryScenario({ pinnedSeed: true, restoreRankAfterMs: 30000 }), 'PASS', null, null,
    chain => chain.binding.length === 2 && chain.binding.every(row => row.verdict === 'bound')
      && chain.binding.find(row => row.transport === '1').distinctCapacities <= 2, 0],
  // The real run-510 shape: one path the wall bit end to end, one that kept its Feedback::new seed. The
  // seeded path is recorded as unavailable rather than as a pass or a behaviour failure, and the other
  // still carries the chain.
  seedPinned: [recoveryScenario({ seedPath: 0, restoreRankAfterMs: 30000 }), 'PARTIAL', null, null,
    chain => chain.paths.find(path => path.client === 0).stages[STAGES[0]].reason === 'CAPACITY-SEED-PINNED'
      && chain.paths.find(path => path.client === 0).unavailable.includes(STAGES[0])
      && chain.paths.find(path => path.client === 1).aligned === true, 0],
  // With both paths pinned at the same seed there is no divergent series for the transport join either,
  // so the tracker reports the paths as unbound instead of inventing an alignment it cannot attribute.
  bothSeedPinned: [recoveryScenario({ seedPath: 'all', restoreRankAfterMs: 30000 }), 'INSUFFICIENT', null, null,
    chain => chain.binding.every(row => row.verdict !== 'bound'), 3],
  // The alignment count itself has to be load-bearing: one probative path satisfies the leg, not a
  // stricter demand.
  needsTwoAligned: [recoveryScenario({ seedPath: 0, restoreRankAfterMs: 30000 }), 'PARTIAL', null, null,
    chain => chain.paths.filter(path => path.aligned).length === 1, 1, { requireAligned: 2 }],
  tiedTransports: [recoveryScenario({ sameSeries: true }), 'INSUFFICIENT', null, null, null, 3],
  goReference: [recoveryScenario({ engine: 'go', restoreRankAfterMs: 30000 }), 'PARTIAL', null, null, null, 0],
  goWithheld: [recoveryScenario({ engine: 'go' }), 'FAIL', STAGES[1], 'ALLOCATOR-WITHHELD', null, 3],
  goRateLimited: [recoveryScenario({ engine: 'go', probeCeilingBps: 1621392 }), 'FAIL', STAGES[1], 'COMMIT-RATE-LIMITED', null, 3],
  // The measured go1 leg: two paths whose allocation records stop before the wire lifts. Without a
  // separate reason this reads COMMIT-RATE-LIMITED (an empty ceiling is trivially below the pre-wall
  // cost), which would credit the reader with a finding about capacity it never observed.
  goSilentAfterRestore: [recoveryScenario({ engine: 'go', silentAfterRestore: true }), 'FAIL', STAGES[1],
    'NO-ALLOCATION-RECORD-AFTER-RESTORE',
    chain => chain.paths.every(path => path.stages[STAGES[1]].recordsAfterRestore === 0
      && path.stages[STAGES[0]].reason === 'SOURCE-ABSENT'), 3],
  };
// An arm is accepted only when the chain status, the breaking stage, the reason, the arm-specific check and
// the gate-failure count all agree with what is declared, so a reader that ignores its stimulus shows up
// here as a named disagreement instead of a silent green.
export function chainArmFailures({ verbose = false } = {}) {
  const bad = [];
  for (const [name, [scenario, status, breakPoint, reason, check, gateFailures, gateOpts]]
    of Object.entries(CHAIN_ARMS)) {
    const chain = runScenario(scenario);
    const path = chain.paths?.[0];
    const gate = chainGateFailures(chain, { allowPartial: name.startsWith('go') || name === 'unboundPath', ...gateOpts });
    const ok = chain.status === status && (!breakPoint || path?.breakPoint === breakPoint)
      && (!reason || chain.paths.some(each => each.reason === reason))
      && (!check || check(chain)) && gate.length === gateFailures;
    if (!ok) bad.push(`${name}=${chain.status}/${path?.breakPoint ?? '-'}/${path?.reason ?? '-'}/gate${gate.length}`);
    if (verbose) console.log(`ARM ${name} chain=${chain.status} path=${path?.status ?? '-'} break=${path?.breakPoint ?? '-'}`
      + ` reason=${path?.reason ?? '-'} unavailable=${JSON.stringify(path?.unavailable ?? [])}`
      + ` binding=${JSON.stringify((chain.binding ?? []).map(row => `${row.transport}->${row.client ?? '-'}:${row.votes}v/${row.distinctCapacities}v`))}`
      + ` sources=${JSON.stringify(path?.sources ?? {})} gateFailures=${gate.length} ${ok ? 'AS_EXPECTED' : 'UNEXPECTED'}`);
  }
  return bad;
}

if (process.argv[1] && process.argv[1].endsWith('recovery-chain.mjs') && process.argv.includes('--selftest')) {
  const bad = chainArmFailures({ verbose: true });
  console.log(`CHAIN_ARMS=${Object.keys(CHAIN_ARMS).length} UNEXPECTED=${bad.length}`);
  assert.equal(bad.length, 0, 'a counter-arm did not move the chain verdict as declared');
  console.log('CHAIN_SELFTEST=PASS');
}
