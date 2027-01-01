// #432 recovery event chain: probe completion -> allocation commit -> layer delivered -> frames presented.
//
// The congestion leg certified recovery from one client-side pixel deadline, so a red could only say
// "the width never came back". These readers turn the same stimulus into four separately observed events
// per subscriber path, each with its own timestamp and deadline, so a red names the link that broke and
// separates a probe-rate limit from an allocator withholding an affordable layer, from a granted layer
// that never reaches the peer, from a decoder that starves while the right layer is arriving.
//
// Record sources differ per engine, and that asymmetry is part of the measurement:
//   Rust  Feedback, allocation, probe binding and settlement share a transport ID.
//         The feedback SSRCs identify the subscriber. Probe IDs are local to each transport.
//         Older captures lack these keys and require the capacity/time joins below.
//   Go    `stream allocation: <mode>` (sfu/forwarder.go:1755) carries `participant` (the subscriber, also
//         visible in `subscriberID`), `trackID`, `allocation.TargetLayer.Spatial`, `Bitrates`,
//         `BandwidthRquested` and `BandwidthNeeded`, so grants are per-path natively.
//         With a single peer connection Go sends downlink media on PUBLISHER. Only a matching
//         RTC session can establish that role. Keep dual-PC publisher probes out of the chain.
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
// Inventory/stream tuples are (mid, ssrc, rtx, generation, ...). A probe owner can be an RTX SSRC, so RTX
// values map back to the primary SSRC that browser stats actually report; rtx 0 means "no RTX stream".
// `generation` (4th, present since the inventory existed) names the send stream: forwarding restarts on a
// congestion wall bump it, so pre/post-restore generations tie the recovery to the stream it rode.
const tuples = text => [...String(text ?? '').matchAll(/\("(\d+)", (\d+), (\d+)(?:, (\d+))?/g)]
  .map(match => ({ mid: match[1], ssrc: Number(match[2]), rtx: Number(match[3]),
    generation: match[4] !== undefined ? Number(match[4]) : null }));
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
const GO_CUT = 'stream allocator: channel congestion detected, updating channel capacity';
const RELEVANT = ['starting RTC session', GO_CUT, 'remote probe receiver policy settled', 'remote feedback sample', 'alloc cost sample',
  'remote probe padding binding', 'stream allocator: probe result', 'stream allocation: '];

export function parseServerRecords(lines, { atLeastMs = 0, ssrcToClient = new Map(), participantToClient = new Map(), goSessions = new Map() } = {}) {
  const commits = [];
  const completions = [];
  const grants = [];
  const bindings = [];
  const census = {};
  const rtxToSsrc = new Map();
  for (const line of lines) {
    const atMs = TS(line);
    if (!Number.isFinite(atMs)) continue;
    const historical = atMs < atLeastMs;
    const message = (line.split('\t')[4] ?? '').trim();
    // A long precondition can put the RTC handshake and previous allocator commits outside
    // the evidence window. Replay only Go session state there, never observations or counts.
    const goCapacity = message === GO_CUT || message === 'stream allocator: probe result';
    if (historical && message !== 'starting RTC session' && !goCapacity) continue;
    if (!RELEVANT.some(key => message.includes(key))) continue;
    const payload = /\{.*\}$/.exec(line)?.[0];
    if (!payload) continue;
    let record;
    try {
      record = JSON.parse(payload);
    } catch {
      continue;
    }
    const sessionKey = record.roomID && record.participantID && record.participant
      ? JSON.stringify([record.roomID, record.participantID, record.participant]) : null;
    if (message === 'starting RTC session') {
      if (sessionKey) goSessions.set(sessionKey, { single: record.participantInit?.UseSinglePeerConnection === true, capacity: 0 });
      continue;
    }
    const engine = message.startsWith('stream ') ? 'go' : 'rust';
    if (!historical) census[`${engine} ${message}`] = (census[`${engine} ${message}`] ?? 0) + 1;
    for (const tuple of tuples(record.streams ?? record.inventory)) if (tuple.rtx) rtxToSsrc.set(tuple.rtx, tuple.ssrc);
    const clientOfSsrc = ssrc => ssrcToClient.get(rtxToSsrc.get(ssrc) ?? ssrc);
    if (message.includes('remote probe receiver policy settled')) {
      const outcome = /ProbeOutcome \{ id: (\d+), signal: (\w+), capacity: (\d+)/.exec(record.outcome ?? '');
      if (outcome) completions.push({ atMs, engine, probeId: Number(outcome[1]), signal: outcome[2],
        capacityBps: Number(outcome[3]), transport: record.transport ?? null, client: null });
      continue;
    }
    if (message.includes('remote feedback sample')) {
      const committed = int(record.committed_capacity_bps);
      if (committed === undefined) continue;
      const streams = tuples(record.streams);
      const clients = [...new Set(streams.map(tuple => clientOfSsrc(tuple.ssrc)).filter(v => v !== undefined))];
      commits.push({ atMs, engine, transport: record.transport, client: clients.length === 1 ? clients[0] : null,
        ssrcs: streams.map(tuple => tuple.ssrc), streams, committedBps: committed,
        estimateBps: int(record.receiver_estimate_bps) });
      continue;
    }
    if (message.includes('alloc cost sample')) {
      const caps = (String(record.caps ?? '').match(/-?\d+/g) ?? []).map(Number);
      // `slots` is the (mid, track sid) pair list in `caps` order, so a cap belongs to a track instead of
      // to the transport. Rows from a binary that predates it keep the single-slot reading (one managed
      // track means the cap cannot belong to anything else) and refuse the multi-slot one.
      const slots = [...String(record.slots ?? '').matchAll(/\("([^"]*)", "([^"]*)"\)/g)]
        .map(match => ({ mid: match[1], sid: match[2] }));
      grants.push({ atMs, engine, transport: record.transport, participant: null,
        slots: slots.length ? slots : null, track: slots.length === 1 ? slots[0].sid : null,
        rank: caps.length === 1 ? caps[0] : null, capSlots: caps.length,
        transportMaxRank: caps.length ? Math.max(...caps) : null, caps,
        capacityBps: int(record.capacity_bps),
        costBps: ladderCost(record.costs), nextProbeBps: int(record.next_probe_wire_bps),
        deficient: record.deficient === true, congested: record.congested === true });
      continue;
    }
    if (message.includes('remote probe padding binding')) {
      const owner = int(record.owner_ssrc);
      if (owner !== undefined) bindings.push({ atMs, engine, transport: record.transport, probeId: record.probe_id, ssrc: owner,
        client: clientOfSsrc(owner) ?? null });
      continue;
    }
    if (goCapacity) {
      const session = goSessions.get(sessionKey);
      const client = participantToClient.get(record.participant) ?? null;
      const downlink = record.transport === 'SUBSCRIBER' || (record.transport === 'PUBLISHER' && session?.single === true);
      const capacity = message === GO_CUT ? record['new(bps)'] : record.channelCapacity;
      if (!historical && message !== GO_CUT) {
        completions.push({ atMs, engine, probeId: record.activeProbeClusterId, signal: record.probeSignal,
          capacityBps: int(capacity), transport: record.transport, sessionKey, downlink, client: downlink ? client : null,
          participant: record.participant });
      }
      if (!session || !downlink || client === null || !Number.isSafeInteger(capacity) || capacity < 0) continue;
      // Go can adopt a reset estimate even when the probe was inconclusive.
      // Record that capacity change without treating it as proof of recovery.
      if (message !== GO_CUT && !(['NOT_CONGESTING', 'INCONCLUSIVE'].includes(record.probeSignal)
          && capacity > session.capacity)) continue;
      session.capacity = capacity;
      if (historical) continue;
      commits.push({ atMs, engine, client, sessionKey, transport: record.transport, committedBps: capacity });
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

// In legacy captures the only quantity a Rust alloc row and a Rust feedback row share is the committed capacity, so the join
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
    const direct = commits.filter(row => row.transport === transport && row.client != null);
    if (commits.some(row => row.transport != null)) {
      const ids = new Set(direct.map(row => row.client));
      const client = ids.size === 1 ? direct[0].client : null;
      if (client != null) transportToClient.set(transport, client);
      table.push({ transport, rows: rows.length, votes: direct.length, client,
        distinctCapacities: new Set(direct.map(row => row.committedBps)).size,
        verdict: ids.size > 1 ? 'conflicting-ssrc' : client == null ? 'unbound' : 'bound',
        source: 'transport-ssrc' });
      continue;
    }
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

// Legacy completions carry a capacity but no path, so attribution is "the capacity this path committed next".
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
    if (completion.engine === 'go') continue;
    if (completion.engine === 'rust' && completion.transport != null) {
      const ids = new Set(commits.filter(row => row.transport === completion.transport
        && row.client != null).map(row => row.client));
      completion.client = ids.size === 1 ? [...ids][0] : null;
      completion.attribution = ids.size === 1 ? 'transport-ssrc' : ids.size ? 'ambiguous' : 'unbound';
      if (ids.size > 1) ambiguous++;
      if (!ids.size) unbound++;
      continue;
    }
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
 *
 * The fastest-growing stream is not necessarily the track under test: a peer carrying a second video (a
 * screen share, or the same track arriving over another subscriber transport) grows faster and takes the
 * verdict. So the winner is reported twice - overall and restricted to `trackIds` - and the displaced
 * stream stays in `offTrackWinner`, so a red can name what would otherwise have been credited instead of
 * only saying nothing arrived. When no candidate carries a `trackIdentifier` the two views coincide and
 * `trackAttribution` reads 'absent', which is an unattributable rather than an attributed negative.
 */
export function activeVideoDelivery(previousStats, currentStats, { trackIds = null } = {}) {
  const before = new Map();
  for (const stat of previousStats ?? []) {
    if (stat?.type === 'inbound-rtp' && Number.isFinite(stat.ssrc)) before.set(stat.ssrc, stat);
  }
  const known = trackIds instanceof Set ? trackIds : new Set(trackIds ?? []);
  const hasTrackIds = known.size > 0;
  let tracked = false;
  let best = null;
  let measured = null;
  let maxObservedWidth = 0;
  for (const stat of currentStats ?? []) {
    if (stat?.type !== 'inbound-rtp' || !Number.isFinite(stat.ssrc) || !Number.isFinite(stat.frameWidth)) continue;
    maxObservedWidth = Math.max(maxObservedWidth, stat.frameWidth);
    if (stat.trackIdentifier !== undefined) tracked = true;
    const frames = Number.isFinite(stat.framesReceived) ? stat.framesReceived : stat.framesDecoded;
    const prior = before.get(stat.ssrc);
    const priorFrames = prior ? (Number.isFinite(prior.framesReceived) ? prior.framesReceived : prior.framesDecoded) : undefined;
    const delta = Number.isFinite(frames) && Number.isFinite(priorFrames) ? frames - priorFrames : 0;
    const decoded = Number.isFinite(stat.framesDecoded) && Number.isFinite(prior?.framesDecoded)
      ? stat.framesDecoded - prior.framesDecoded : undefined;
    const candidate = { ssrc: stat.ssrc, trackIdentifier: stat.trackIdentifier, framesDelta: delta,
      receivedFrames: Number.isFinite(frames) ? frames : null, receivedWidth: stat.frameWidth, decodedDelta: decoded };
    if (!best || candidate.framesDelta > best.framesDelta) best = candidate;
    if ((!hasTrackIds || known.has(stat.trackIdentifier))
      && (!measured || candidate.framesDelta > measured.framesDelta)) measured = candidate;
  }
  // Nothing advanced, so nothing is being delivered: the widths still sitting in the stats objects are what
  // each stream last showed, and reading one as the current delivery is how a paused path looks healthy.
  const stalled = !best || !(best.framesDelta > 0);
  const winner = stalled ? null : (hasTrackIds && measured ? measured : best);
  if (!winner) {
    return { ssrc: null, trackIdentifier: undefined, framesDelta: 0, receivedFrames: best?.receivedFrames ?? null,
      receivedWidth: null, maxObservedWidth, stalled: true, trackAttribution: 'absent', offTrackWinner: null };
  }
  return { ...winner, maxObservedWidth, stalled: false,
    trackAttribution: tracked && hasTrackIds ? 'sid' : 'absent',
    offTrackWinner: best.ssrc !== winner.ssrc && best.framesDelta > winner.framesDelta ? best : null };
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
 *
 * `measured` names the track the page actually measured (`{sid, trackId}`), because two of the four stages
 * are otherwise credited by whatever the transport or the peer happened to be doing: an allocator `caps`
 * array is positional over every managed video track on the subscriber transport, and a browser peer holds
 * an inbound-rtp object per stream. Where the identity is unavailable the stage is reported unavailable
 * rather than passed on a borrowed record.
 */
export function evaluatePath({ client, baseline, measured = null, wallAtMs, restoreAtMs, records, observed,
  deadlines, availability = {}, widthTolerance = 0.95 }) {
  const pathCommits = records.commits.filter(row => row.client === client).sort((a, b) => a.atMs - b.atMs);
  const pathGrants = records.grants.filter(row => row.client === client).sort((a, b) => a.atMs - b.atMs);
  // Probe ids are numbered per controller, so two subscribers can both run "probe 6". An id is only
  // path-proof when this path bound it *and* no other path bound the same id in the same window - the
  // clock is what separates them, so the check is per pairing rather than a global id census.
  const bindingRows = (records.bindings ?? [])
    .filter(row => row.client === client && row.probeId !== undefined).sort((a, b) => a.atMs - b.atMs);
  const inWindow = (from, to) => to >= from - 1000 && to - from <= 6000;
  const sameProbe = (row, done) => row.probeId === done.probeId
    && (done.transport == null || row.transport === done.transport);
  const bindingOf = done => bindingRows.find(row => sameProbe(row, done)
    && inWindow(row.atMs, done.atMs)) ?? null;
  const uniqueBindingOf = done => {
    const hit = bindingOf(done);
    if (!hit) return null;
    const rival = (records.bindings ?? []).some(row => sameProbe(row, done) && row.client !== client
      && row.client !== null && row.client !== undefined && inWindow(row.atMs, done.atMs));
    return rival ? null : hit;
  };
  const pathDone = records.completions
    .filter(row => row.client === client || ((row.client === null || row.client === undefined)
      && row.transport == null && uniqueBindingOf(row) !== null))
    .sort((a, b) => a.atMs - b.atMs);
  const pathSsrcs = new Set(pathCommits.flatMap(row => row.ssrcs ?? []));
  const ticks = [...observed].sort((a, b) => a.atMs - b.atMs);
  const sources = { commits: pathCommits.length, grants: pathGrants.length, completions: pathDone.length,
    ticks: ticks.length, bindings: bindingRows.length };
  const missing = [];
  if (!pathGrants.length) missing.push('allocation-records-unbound-to-this-path');
  if (!ticks.length) missing.push('client-observations');
  if (missing.length) return { client, status: 'INSUFFICIENT', breakPoint: null, reason: missing.join('+'),
    lastObservedAtMs: ticks.at(-1)?.atMs ?? null, stages: {}, sources, unavailable: [] };
  // A grant belongs to this path's measured track only if the record says so: Go names the track on every
  // allocation row, Rust names the slot list, and one managed video track leaves no room for doubt. The
  // matched slot is kept so the P2 row can name the (mid, sid) the re-grant rode.
  const slotOf = row => {
    if (row.engine === 'go') return { rank: row.rank ?? null, basis: row.track ? 'per-track-record' : 'single-track', slot: null };
    if (!row.slots?.length) {
      if ((row.capSlots ?? 0) > 1) return { rank: null, basis: 'slots-unattributed', slot: null };
      return { rank: row.rank ?? null, basis: 'single-slot', slot: null };
    }
    if (!measured?.sid) return { rank: null, basis: 'slots-unattributed', slot: null };
    const index = row.slots.findIndex(slot => slot.sid === measured.sid);
    return index >= 0 ? { rank: row.caps?.[index] ?? null, basis: 'named-slot', slot: row.slots[index] }
      : { rank: null, basis: 'track-not-managed', slot: null };
  };
  const rankOf = row => slotOf(row).rank;
  const rankPre = Math.max(-1, ...pathGrants.filter(row => row.atMs < wallAtMs && rankOf(row) !== null).map(rankOf));
  const costPre = Math.max(0, ...pathGrants.filter(row => row.atMs < wallAtMs && rankOf(row) === rankPre)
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
  // The pairing is deliberately narrow: the padding-binding record names the probe and the owner SSRC of
  // the controller that ran it, so an id bound to exactly one path proves *this* path ran it. Failing
  // that, the settled capacity has to be the value this path committed next. What is not evidence is
  // "some completion for this path happened within 6s of some climb", which is what let a run-510-style
  // gauge wobble read as a probe result; that reading survives only where no binding records exist at all.
  let p1 = null;
  let p1Unpaired = null;
  for (let i = 1; i < pathCommits.length && !p1; i++) {
    const row = pathCommits[i];
    const prev = pathCommits[i - 1];
    if (row.sessionKey && prev.sessionKey !== row.sessionKey) continue;
    if (row.atMs <= restoreAtMs || !(row.committedBps > prev.committedBps * 1.05)) continue;
    if (floor !== null && !(row.committedBps > floor)) continue;
    const near = each => (each.signal === 'NotCongesting' || each.signal === 'NOT_CONGESTING')
      && (!row.sessionKey || each.sessionKey === row.sessionKey)
      && each.atMs <= row.atMs && row.atMs - each.atMs <= 6000
      && (row.transport == null || (row.transport === each.transport && each.capacityBps === row.committedBps));
    const bound = pathDone.find(each => near(each) && uniqueBindingOf(each) !== null);
    const exact = pathDone.find(each => near(each) && each.capacityBps === row.committedBps);
    // The last tier is the one run 510's client-1 verdict was built on, so it stays narrow and labelled:
    // only when the binary emits no binding records at all may an engine-level completion (capacity at or
    // above the previous commit, within the pairing window) stand in for a probe result on this path.
    const loose = (records.bindings?.length ?? 0) === 0 ? records.completions.find(each => near(each)
      && each.capacityBps >= prev.committedBps
      && (each.client === client || (each.transport == null && each.client == null))) : null;
    const done = bound ?? exact ?? loose;
    if (done) {
      const hit = bound ? uniqueBindingOf(done) : null;
      p1 = { atMs: row.atMs, fromBps: prev.committedBps, toBps: row.committedBps, probeId: done.probeId,
        completionAtMs: done.atMs,
        ...(row.transport != null ? { transport: row.transport } : {}),
        ...(hit ? { bindingAtMs: hit.atMs, bindingOwnerSsrc: hit.ssrc, probeLeadMs: done.atMs - hit.atMs } : {}),
        // `done.attribution` is the continuity classifier's own label ('capacity-continuity' / 'unbound'),
        // which says nothing about how this pairing was made - so the tier is named here instead.
        attribution: bound ? 'probe-binding' : exact ? 'capacity-equality' : 'loose-fallback' };
    } else if (!p1Unpaired) p1Unpaired = { atMs: row.atMs, fromBps: prev.committedBps, toBps: row.committedBps,
      completionsNearby: pathDone.filter(near).length, bindingsNearby: bindingRows.filter(each =>
        row.atMs >= each.atMs - 1000 && row.atMs - each.atMs <= 6000).length };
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
    pathCompletions: pathDone.length, unboundCompletions: records.completions.length - pathDone.length,
    completionsAfterRestore: pathDone.filter(done => done.atMs > restoreAtMs).length, unpairedClimb: p1Unpaired,
    maxCommittedAfterRestore: Math.max(0, ...pathCommits.filter(row => row.atMs > restoreAtMs).map(row => row.committedBps)) };
  // P2: the allocator re-granted the pre-wall rank on this path's *measured track* and stopped calling it
  // deficient. Where it never did, the same records separate the causes: capacity that stayed below what
  // the layer costs (a probe-rate limit) versus capacity at or above it while the grant stays low
  // (withheld) versus a grant that belongs to a different track on the same transport.
  const afterRestore = pathGrants.filter(row => row.atMs > restoreAtMs);
  const states = afterRestore.map(row => ({ row, ...slotOf(row) }));
  const attributable = states.filter(state => state.rank !== null);
  const p2Basis = states.length ? [...new Set(states.map(state => state.basis))].join('+') : null;
  // Several caps with no slot list, or a slot list the measured track is not in, say the transport granted
  // *something*. Which track that was for is precisely what the record cannot support, so the stage is
  // reported unattributable instead of being scored off the transport maximum.
  const p2 = attributable.find(state => state.rank >= rankPre && state.row.deficient === false) ?? null;
  const ceiling = Math.max(0, ...afterRestore.map(row => row.capacityBps ?? row.requestedBps ?? 0));
  const grantAtRestore = pathGrants.filter(row => row.atMs <= restoreAtMs).at(-1) ?? null;
  const p2Probative = grantAtRestore !== null
    && ((rankOf(grantAtRestore) ?? -1) < rankPre || grantAtRestore.deficient === true);
  stages[STAGES[1]] = p2 ? { ok: true, probative: p2Probative, atMs: p2.row.atMs, rank: p2.rank,
    capacityBps: p2.row.capacityBps, engine: p2.row.engine, attribution: p2.basis,
    sid: p2.slot?.sid ?? null, mid: p2.slot?.mid ?? null,
    capSlots: p2.row.capSlots ?? null }
    : { ok: false, probative: p2Probative, rankPre, costPreBps: costPre, capacityCeilingBps: ceiling,
      recordsAfterRestore: afterRestore.length, slotBasis: p2Basis, capSlots: Math.max(0, ...afterRestore.map(row => row.capSlots ?? 1)),
      bestRankAfterRestore: attributable.length ? Math.max(...attributable.map(state => state.rank)) : null,
      transportMaxRankAfterRestore: afterRestore.length
        ? Math.max(...afterRestore.map(row => row.transportMaxRank ?? row.rank ?? -1)) : null,
      nextProbeBps: Math.max(0, ...afterRestore.map(row => row.nextProbeBps ?? 0)),
      neededBps: Math.max(0, ...afterRestore.map(row => row.neededBps ?? row.costBps ?? 0)),
      deficientRows: afterRestore.filter(row => row.deficient).length };
  if (p2Basis === 'slots-unattributed' || p2Basis === 'track-not-managed') unavailable.push(STAGES[1]);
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
  // Two ways a target-width delivery can be real but not *this* path's: the growing stream is another
  // track in the same peer, or it arrives over a subscriber transport this path never used. The first is
  // what inverted run 510's client-1 chain, so the refusal has to be named rather than left as "no
  // delivery", and the reader keeps the stream it displaced so the record shows what would have counted.
  // An identity the page could not name is *unknown*, not a mismatch. The first real legs projected the
  // measured track as `''` (livekit-client 2.23.0 has no public `Track.id`), and comparing that empty
  // string against Chrome's per-stream `trackIdentifier` refused every delivery on the peer's own path.
  const measuredTrackId = typeof measured?.trackId === 'string' && measured.trackId ? measured.trackId : null;
  const onMeasuredTrack = row => row?.trackIdentifier === undefined || measuredTrackId === null
    || row.trackIdentifier === measuredTrackId;
  const onPathSsrc = row => !pathSsrcs.size || row?.ssrc === undefined || pathSsrcs.has(row.ssrc);
  const dipWindow = activity.filter(row => row.atMs >= wallAtMs && row.atMs <= restoreAtMs);
  const deliveredDip = wantWidth !== undefined && dipWindow.some(row => !atTarget(row) || !active(row));
  // A single frame at the target width is not a delivery: run 510's first client got one retransmitted
  // 960-coded frame 24s after the restore while the live stream was still at 318, and the sustained
  // delivery only began at 60s. The claim therefore needs the target width over consecutive samples.
  const sustained = [];
  for (let index = 0; index < activity.length; index++) {
    const row = activity[index];
    if (!(row.atMs > restoreAtMs) || !atTarget(row) || !active(row)
      || !onMeasuredTrack(row) || !onPathSsrc(row)) continue;
    // The pair is the evidence, so the second sample has to pass the same identity predicates as the
    // first: width and growth alone let the next tick's row be the sibling stream that took the layer,
    // and a one-tick burst on the measured track gets completed by a stream the grant never addressed.
    const next = activity[index + 1];
    if (next && atTarget(next) && (next.framesDelta ?? 0) >= 1
      && onMeasuredTrack(next) && onPathSsrc(next)) sustained.push(index);
  }
  // C116-b measured shape (rust-extended-run0 at a 120s window): unpausing the paused subscriber
  // restarts acquisition and the forwarder sent the top layer for ~2s while every alloc row in range
  // still read deficient below rankPre, then the allocator's cap pulled it back down and the
  // record-backed staircase delivery arrived later. The chain's causal claim runs grant -> media ->
  // paint, so the stage closes on the first sustained delivery a *recorded* grant backs (rank >=
  // rankPre, deficient false). When only un-backed deliveries exist the first one is scored exactly as
  // before and the inversion refuses to credit it - and the burst is never dropped from the row.
  const grantBacks = index => {
    const grant = pathGrants.findLast(each => each.atMs <= activity[index].atMs) ?? null;
    if (!grant) return false;
    const rank = slotOf(grant).rank;
    return rank !== null && rank >= rankPre && grant.deficient === false;
  };
  const p3Index = sustained.find(grantBacks) ?? sustained[0] ?? -1;
  const unbackedIndex = p3Index !== -1 && grantBacks(p3Index)
    ? sustained.find(index => !grantBacks(index)) ?? null : null;
  const unbackedDelivery = unbackedIndex === null ? null : (() => {
    const row = activity[unbackedIndex];
    const grant = pathGrants.findLast(each => each.atMs <= row.atMs) ?? null;
    return { atMs: row.atMs, receivedWidth: row.receivedWidth, framesDelta: row.framesDelta,
      rankAtDelivery: grant ? slotOf(grant).rank : null, deficientAtDelivery: grant?.deficient ?? null };
  })();
  // The displaced stream needs the same sustained-delivery test the measured one does, run over *its* own
  // series - the next tick's row is the measured track, so reusing it here would ask the wrong stream.
  const displacedAt = row => row?.offTrackWinner && atTarget(row.offTrackWinner)
    && (row.offTrackWinner.framesDelta ?? 0) >= 2;
  const displaced = activity.find((row, index) => row.atMs > restoreAtMs && displacedAt(row)
    && displacedAt(activity[index + 1]) && (activity[index + 1]?.offTrackWinner?.framesDelta ?? 0) >= 1)?.offTrackWinner ?? null;
  const offTrack = activity.find(row => row.atMs > restoreAtMs && atTarget(row) && active(row)
    && !onMeasuredTrack(row));
  const offSsrc = activity.find(row => row.atMs > restoreAtMs && atTarget(row) && active(row)
    && !onPathSsrc(row));
  const offPath = offTrack ?? offSsrc ?? null;
  // The refusal has to name the predicate that actually rejected the stream. Reporting a track-identity
  // miss as an off-path SSRC produced a row whose own `pathSsrcs` listed the delivered SSRC, which is a
  // claim about the server that its evidence contradicts.
  const p3Refused = p3Index !== -1 ? null : displaced || offTrack
    ? 'DELIVERY-NOT-ON-MEASURED-TRACK' : offSsrc ? 'DELIVERY-NOT-ON-PATH-SSRC' : null;
  const p3 = p3Index === -1 ? null : activity[p3Index];
  // Join the delivery back to the allocator's own record: the last pass at or before the delivery instant is
  // what this transport said it had granted *this track* when those frames arrived. A measured
  // uplink-constrained leg filed a 3s burst of 960-coded frames while that record still read `caps=[0]`
  // deficient, 27s before the rank-2 pass - so the media cannot stand as evidence of the commit it is meant
  // to follow, and the row has to say which side of the grant it landed on rather than only that the order
  // is wrong.
  const grantAtDelivery = p3 ? pathGrants.filter(row => row.atMs <= p3.atMs).at(-1) ?? null : null;
  const rankAtDelivery = grantAtDelivery ? slotOf(grantAtDelivery).rank : null;
  const tickAtRestore = activity.filter(row => row.atMs <= restoreAtMs).at(-1) ?? null;
  // Depression has to be seen, not assumed: a read that begins at the restore instant has no before-state,
  // so the climb it shows cannot be attributed to the wall lifting.
  const p3Probative = tickAtRestore !== null && (!atTarget(tickAtRestore)
    || (Number.isFinite(tickAtRestore.framesDelta) && tickAtRestore.framesDelta < 2));
  stages[STAGES[2]] = p3 ? { ok: true, atMs: p3.atMs, receivedWidth: p3.receivedWidth, framesDelta: p3.framesDelta,
    ssrc: p3.ssrc ?? null, trackIdentifier: p3.trackIdentifier ?? null, decodedDelta: p3.decodedDelta ?? null,
    rankAtDelivery, deficientAtDelivery: grantAtDelivery?.deficient ?? null,
    deliveryFromRecordedGrant: rankAtDelivery !== null && rankAtDelivery >= rankPre
      && grantAtDelivery.deficient === false,
    unbackedDelivery,
    // `absent` means the page could not name the measured track, so this delivery is credited at peer level
    // rather than per track - the degradation has to be visible in the row, not assumed away.
    trackAttribution: p3.trackAttribution ?? 'absent', measuredTrackKnown: measuredTrackId !== null,
    wantWidth, probative: p3Probative, state: deliveredDip ? 'regained' : 'never-lost' }
    : { ok: false, wantWidth: wantWidth ?? null, rankPre, dipped: deliveredDip, refused: p3Refused,
      displacedDelivery: displaced, offPathDelivery: offPath && offPath !== displaced ? { ssrc: offPath.ssrc,
        trackIdentifier: offPath.trackIdentifier ?? null, receivedWidth: offPath.receivedWidth,
        framesDelta: offPath.framesDelta, onPathSsrc: onPathSsrc(offPath), onMeasuredTrack: onMeasuredTrack(offPath) }
        : null,
      pathSsrcs: [...pathSsrcs].slice(0, 8),
      probative: p3Probative,
      staleTail: wantWidth !== undefined && activity.some(row => row.atMs > restoreAtMs
        && !active(row) && (row.maxObservedWidth ?? row.receivedWidth ?? 0) >= wantWidth * widthTolerance),
      maxReceivedWidth: Math.max(0, ...ticks.map(row => row.maxObservedWidth ?? row.receivedWidth ?? 0)) };
  // P4: frames are presented at the pre-wall width after the layer arrived. A painted frame that never
  // changed is a freeze, not a presentation, so the loss test uses both the width and the counter.
  const widthPre = baseline?.widthPre ?? wantWidth ?? 0;
  // The chain's causal claim runs grant -> media -> paint, so presentation is scored only after the
  // granted layer actually arrived; anchoring at restore alone let a burst-width paint that predates the
  // recorded grant close p4 ahead of p3.
  const p4Anchor = p3 ? Math.max(restoreAtMs, p3.atMs) : restoreAtMs;
  // The count baseline is the last tick at or before that anchor: the frames p4 must add are the ones
  // presentation produced *after* the granted delivery, so a paint burst between restore and p3 cannot
  // bank toward the threshold - otherwise a stream that freezes right after the delivery still closes
  // the chain on frames the grant never caused.
  const p4AnchorRow = ticks.filter(row => row.atMs <= p4Anchor).at(-1) ?? null;
  const baseFrames = p4AnchorRow?.presentedFrames ?? ticks.find(row => row.atMs >= restoreAtMs)?.presentedFrames ?? 0;
  const presentedLost = dipWindow.some(row => (row.presentedWidth ?? 0) < widthPre * widthTolerance
    || (row.presentedDelta ?? 0) <= 0);
  const p4 = ticks.find(row => row.atMs > p4Anchor && row.presentedFrames >= baseFrames + P4_FRAMES_AFTER_DELIVERY
    && (row.presentedWidth ?? 0) >= widthPre * widthTolerance) ?? null;
  const presAtRestore = activity.filter(row => row.atMs <= restoreAtMs).at(-1) ?? null;
  const p4Probative = presAtRestore !== null && ((presAtRestore.presentedWidth ?? 0) < widthPre * widthTolerance
    || (Number.isFinite(presAtRestore.presentedDelta) && presAtRestore.presentedDelta <= 0));
  const receivedNotDecoded = activity.some(row => row.atMs > restoreAtMs && atTarget(row)
    && (row.framesDelta ?? 0) >= 2 && row.decodedDelta === 0);
  stages[STAGES[3]] = p4 ? { ok: true, atMs: p4.atMs, presentedFrames: p4.presentedFrames,
    presentedWidth: p4.presentedWidth, probative: p4Probative,
    framesAfterDelivery: p4.presentedFrames - baseFrames, framesRequiredAfterDelivery: P4_FRAMES_AFTER_DELIVERY,
    baseFramesAtMs: p4AnchorRow?.atMs ?? null,
    state: presentedLost ? 'regained' : 'never-lost' }
    : { ok: false, probative: p4Probative, needPresentedFramesAbove: baseFrames, widthPre,
      baseFramesAtMs: p4AnchorRow?.atMs ?? null,
      encodedReceivedNotDecoded: receivedNotDecoded,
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
  if (firstMissing === STAGES[0]) reason = !stages[firstMissing].pathCompletions
    ? (records.completions.length ? 'NO-COMPLETION-ATTRIBUTED-TO-PATH' : 'NO-PROBE-COMPLETION')
    : stages[firstMissing].postRestoreRises === 0 ? 'COMMITTED-CAPACITY-FLAT' : 'COMPLETION-NOT-PAIRED-TO-RISE';
  else if (firstMissing === STAGES[1]) reason = !afterRestore.length ? 'NO-ALLOCATION-RECORD-AFTER-RESTORE'
    : p2Basis === 'slots-unattributed' ? 'GRANT-SLOTS-UNATTRIBUTABLE'
    : p2Basis === 'track-not-managed' ? 'MEASURED-TRACK-NOT-MANAGED'
    : costPre > 0 && ceiling < costPre ? 'COMMIT-RATE-LIMITED' : 'ALLOCATOR-WITHHELD';
  else if (firstMissing === STAGES[2]) reason = !wantWidth ? 'LAYER-GEOMETRY-UNKNOWN'
    : stages[STAGES[2]].refused ?? (stages[STAGES[2]].staleTail ? 'STALE-TAIL-NOT-ACTIVE'
      : 'GRANTED-LAYER-NOT-DELIVERED');
  else if (firstMissing === STAGES[3]) reason = !stages[STAGES[2]].ok ? 'PRESENTATION-WIDTH-NEVER-RESTORED'
    : stages[STAGES[3]].encodedReceivedNotDecoded ? 'ENCODED-RECEIVED-NOT-DECODED' : 'DECODE-STALL';
  const inversionIndex = reached.findIndex((stage, index) => index > 0
    && stages[reached[index - 1]].atMs > stages[stage].atMs + samplingMs);
  // Which pair actually conflicts, named in the row: a P2>P3 inversion crosses the allocator's own log clock
  // and the page's tick clock (both unix-ms, so it is a real event order), while an inversion between two
  // client-side stages is bounded by the sampling interval and reads differently.
  const invertedPair = inversionIndex > 0 ? `${reached[inversionIndex - 1]}>${reached[inversionIndex]}` : null;
  if (firstMissing === null && !ordered) {
    breakPoint = inversionIndex > 0 ? reached[inversionIndex] : STAGES.at(-1);
    reason = 'STAGE-ORDER-INVERTED';
  }
  const status = !ordered ? 'FAIL' : firstMissing === null ? (unavailable.length ? 'PARTIAL' : 'PASS') : 'FAIL';
  // A path is only probative for the causal claim when all four stages closed *and* each one had
  // something to recover. `unavailable` covers a source that cannot describe the path (Go has no
  // subscriber probe record, a seed-pinned path has no detector-owned capacity), so the stage is not
  // counted as an event.
  const nonProbative = STAGES.filter(stage => !unavailable.includes(stage) && !reached.includes(stage));
  // Source chain: name the nominal stream the four breakpoints rode, from the records themselves rather
  // than from transport position. The named slot (mid, sid) of the measured track gives the mid; the
  // commits' stream inventory for that mid gives the SSRCs and generations it carried before the wall and
  // after the restore (a forwarding restart on the wall bumps the generation); the P3 delivery gives the
  // SSRC those frames arrived on. Recorded on every path - verdict-affecting nowhere: a closed chain whose
  // delivery SSRC never rode a post-restore commit is exactly the residual this chain has to keep visible.
  const namedSlots = pathGrants.flatMap(row => (measured?.sid ? (row.slots ?? [])
    .filter(slot => slot.sid === measured.sid).map(slot => ({ ...slot, atMs: row.atMs })) : []));
  const namedMid = namedSlots.length ? namedSlots.at(-1).mid : null;
  const midStreams = namedMid ? pathCommits.flatMap(row => (row.streams ?? [])
    .filter(tuple => tuple.mid === namedMid).map(tuple => ({ ...tuple, atMs: row.atMs }))) : [];
  const genPre = Math.max(-1, ...midStreams.filter(tuple => tuple.atMs < wallAtMs)
    .map(tuple => tuple.generation ?? -1));
  const genPost = midStreams.filter(tuple => tuple.atMs > restoreAtMs)
    .map(tuple => tuple.generation).filter(generation => generation !== null);
  const deliveredSsrc = p3?.ssrc ?? null;
  const postRestoreCommits = pathCommits.filter(row => row.atMs > restoreAtMs);
  const postRestoreSsrcs = new Set(postRestoreCommits.flatMap(row => (row.streams?.length
    ? row.streams.map(tuple => tuple.ssrc) : row.ssrcs ?? [])));
  const source = { sid: measured?.sid ?? null, mid: namedMid,
    midBasis: namedMid !== null ? 'named-slot' : null, ssrc: deliveredSsrc,
    ssrcInCommits: deliveredSsrc === null || !pathCommits.length ? null
      : namedMid ? midStreams.some(tuple => tuple.ssrc === deliveredSsrc) : pathSsrcs.has(deliveredSsrc),
    deliverySsrcInPostRestoreCommits: deliveredSsrc === null || !postRestoreCommits.length ? null
      : postRestoreSsrcs.has(deliveredSsrc),
    generation: genPre >= 0 ? genPre : null, generationPost: genPost.length ? Math.max(...genPost) : null,
    generationBumped: genPre >= 0 && genPost.length ? Math.max(...genPost) > genPre : null,
    commitsNamed: midStreams.length };
  return { client, status, breakPoint, reason, invertedPair, unavailable, nonProbative, ordered, samplingMs,
    measuredTrackSid: measured?.sid ?? null, measuredTrackId: measured?.trackId ?? null, source,
  lastObservedAtMs: lastAt,
  aligned: status === 'PASS' && reached.length === STAGES.length, overdue: typeof breakPoint === 'string'
    && stageDeadline(deadlines, breakPoint) !== null && lastAt - restoreAtMs >= stageDeadline(deadlines, breakPoint),
  rankPre, costPreBps: costPre, floorBps: floor, sources, stages,
  latencyMs: Object.fromEntries(STAGES.filter(stage => stages[stage]?.ok).map(stage => [stage.slice(0, 2), stages[stage].atMs - restoreAtMs])) };
}

// Older captures lack the RTC session binding and cannot establish a shared transport.
export function stageAvailability(records, engine, client = null) {
  return { [STAGES[0]]: engine === 'rust' || records.completions.some(row => row.engine === engine
      && (client === null || row.client === client) && (row.downlink ?? (row.transport === 'SUBSCRIBER'))),
  [STAGES[1]]: records.grants.some(row => row.engine === engine), [STAGES[2]]: true, [STAGES[3]]: true };
}

export function evaluateRecoveryChain({ clients, engine = 'rust', wallAtMs, restoreAtMs, records, ticksByClient,
  baselines, measuredTracks = null, deadlines, binding = null }) {
  const availability = stageAvailability(records, engine);
  const paths = clients.map(client => evaluatePath({ client, baseline: baselines?.[client],
    measured: measuredTracks?.get ? measuredTracks.get(client) : measuredTracks?.[client] ?? null,
    wallAtMs, restoreAtMs,
    records, observed: ticksByClient.get(client) ?? [], deadlines, availability: stageAvailability(records, engine, client) }));
  const statuses = paths.map(path => path.status);
  const status = statuses.includes('FAIL') ? 'FAIL'
    : statuses.length && statuses.every(value => value === 'PASS') ? 'PASS'
    : statuses.includes('PARTIAL') && !statuses.includes('INSUFFICIENT') ? 'PARTIAL' : 'INSUFFICIENT';
  return { status, paths, stages: STAGES, engine, availability, census: records.census ?? {},
    completions: records.completions.length, commits: records.commits.length, grants: records.grants.length,
    bindings: records.bindings?.length ?? 0,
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
    this.goSessions = new Map();
    this.records = { commits: [], completions: [], grants: [], bindings: [], census: {} };
    this.ticksByClient = new Map((options.clients ?? []).map(client => [client, []]));
    this.transportToClient = new Map();
    this.bindingTable = [];
    this.lineCount = 0;
  }

  ingest(lines) {
    const parsed = parseServerRecords(lines, { atLeastMs: (this.options.wallAtMs ?? 0) - (this.options.baselineMs ?? 60000),
      ssrcToClient: this.options.ssrcToClient, participantToClient: this.options.participantToClient, goSessions: this.goSessions });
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

  // The exact input set the last `build()` scored, in JSON-safe form. A control that claims the reader
  // discriminates has to re-score the bytes the leg scored, not a re-derivation from a checkout, so this
  // is filed next to the row. Maps become objects with string keys and `replayCapture` inverts that; the
  // per-row `client` joins are already resolved by `ingest`, so a replay never needs the log again.
  capture() {
    return { schema: 1, engine: this.options.engine, clients: this.options.clients,
      wallAtMs: this.options.wallAtMs, restoreAtMs: this.options.restoreAtMs, deadlines: this.options.deadlines,
      baselines: this.options.baselines ?? null, binding: this.bindingTable,
      measuredTracks: Object.fromEntries(this.options.measuredTracks ?? []),
      ssrcToClient: Object.fromEntries([...(this.options.ssrcToClient ?? [])].map(([ssrc, client]) => [String(ssrc), client])),
      participantToClient: Object.fromEntries(this.options.participantToClient ?? []),
      records: this.records, ticks: Object.fromEntries(this.ticksByClient) };
  }
}

/** Re-score a `capture()` from the other side, with no server log and no browser in the loop. */
export function replayCapture(capture) {
  const records = { commits: capture.records.commits ?? [], completions: capture.records.completions ?? [],
    grants: capture.records.grants ?? [], bindings: capture.records.bindings ?? [],
    census: capture.records.census ?? {}, attribution: capture.records.attribution ?? null };
  const chain = evaluateRecoveryChain({ clients: capture.clients, engine: capture.engine,
    wallAtMs: capture.wallAtMs, restoreAtMs: capture.restoreAtMs, deadlines: capture.deadlines,
    baselines: capture.baselines ?? null,
    measuredTracks: new Map(Object.entries(capture.measuredTracks ?? {}).map(([client, row]) => [Number(client), row])),
    records, ticksByClient: new Map(Object.entries(capture.ticks ?? {}).map(([client, rows]) => [Number(client), rows])),
    binding: { table: capture.binding ?? null } });
  return { ...chain, clock: capture.clock ?? null, wallAtMs: capture.wallAtMs, restoreAtMs: capture.restoreAtMs };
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
export const rustAlloc = (atMs, transport, capacityBps, caps, { deficient = false, congested = false, costBps = 1800000, nextProbeBps, slots = null } = {}) =>
  line(atMs, 'livekit.rtc_media::forward', 'alloc cost sample', { transport: String(transport),
    capacity_bps: capacityBps === undefined ? 'None' : `Some(${capacityBps})`, constrained_bps: 'None', allocated_bps: 1000,
    video_budget_bps: 'None', caps: `[${caps.join(', ')}]`, deficient, congested,
    ...(slots ? { slots: `[${slots.map(slot => `("${slot.mid}", "${slot.sid}")`).join(', ')}]` } : {}),
    next_probe_wire_bps: nextProbeBps === undefined ? 'None' : `Some(${nextProbeBps})`,
    costs: `[([160000, 450000, ${costBps}], [160000, 450000, ${costBps}], [160000, 450000, ${costBps}])]` });
// The controller that runs a probe names it and the SSRC it padded, so this is the only record that ties a
// probe id to a subscriber path instead of to a capacity value.
export const rustBinding = (atMs, probeId, videoSsrc, audioSsrc, rtxSsrc) =>
  line(atMs, 'livekit.rtc_media::feedback', 'remote probe padding binding', { probe_id: probeId,
    bound: '"3"', owner_ssrc: `Some(${videoSsrc})`, burst_bytes: 8192, video_mids: '["3"]',
    inventory: `[("0", ${audioSsrc}, 0, 0, 0, 0, 100, false, true), ("3", ${videoSsrc}, ${rtxSsrc}, 0, 0, 0, 200, true, true)]` });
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
// of another, which is exactly the mis-join this mapping has to survive. `otherSsrc`/`otherSid` name the
// second video the same subscriber peer can carry, which is what a foreign-track delivery is made of.
export const SCENARIO_PATHS = [{ client: 0, audioSsrc: 7001, videoSsrc: 7101, rtxSsrc: 9101, transport: '1',
  otherSsrc: 7301, otherSid: 'TR_0s', otherTrackId: 'track-share-0' },
  { client: 1, audioSsrc: 7002, videoSsrc: 7201, rtxSsrc: 9201, transport: '2',
    otherSsrc: 7401, otherSid: 'TR_1s', otherTrackId: 'track-share-1' }];
export const measuredTrack = path => ({ sid: `TR_${path.client}`, trackId: `track-main-${path.client}` });
const LAYER_WIDTHS = [318, 635, 960];
// Re-derived from the measured green distribution of run 510 (filed CI artefacts, un_510): the probe
// completion landed 3.1-10.6s after the restore and the layer commit 43.5-58.7s after it, while the leg
// window itself is 75s (tests/interop/run.mjs RECOVERY_WINDOW_MS). A tighter P2 budget would call a
// recovering path overdue before the allocator had actually had its samples.
export const DEADLINES = { [STAGES[0]]: 30000, [STAGES[1]]: 65000, [STAGES[2]]: 70000, [STAGES[3]]: 75000 };
// P4 asks for painted frames *after* the granted delivery on top of the p3-anchored count. Derived from the
// same run 510 green distribution as the deadlines: the restore-to-delivery leg already consumed most of the
// window, so the presentation leg needs roughly a second of sustained 15 fps painting, not a momentary count.
export const P4_FRAMES_AFTER_DELIVERY = 20;
// P2/P3/P4 budgets were derived from the 75s window (0.867/0.933/1.0 of it), so a leg that widens the
// REMB staircase window scales those three and keeps the P1 probe deadline at its cadence-derived 30s.
// The default window returns the shipped constants unchanged.
export function deadlinesForWindow(windowMs) {
  const window = Math.floor(windowMs);
  if (window === 75000) return { ...DEADLINES };
  const scale = window / 75000;
  return { [STAGES[0]]: DEADLINES[STAGES[0]],
    [STAGES[1]]: Math.round(DEADLINES[STAGES[1]] * scale),
    [STAGES[2]]: Math.round(DEADLINES[STAGES[2]] * scale),
    [STAGES[3]]: Math.round(DEADLINES[STAGES[3]] * scale) };
}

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
  seedPath = null, silentAfterRestore = false, lastTickMs = 70000,
  emitBindings = engine === 'rust', bindingIds = 'shared', completionShift = 0, siblingSlots = 0,
  slotsNamed = siblingSlots > 0, grantSibling = false, measuredSlotAbsent = false, foreignTrack = false,
  offPathSsrc = false, receivedNotDecoded = false, unknownTrackId = false,
  foreignIdOnPathSsrc = false, burstAfterRestoreMs = null,
  secondSampleSwitchTrack = false, secondSampleSwitchSsrc = false, secondSampleStalled = false,
  preP3BurstPaint = false, presentedHoldAfterDelivery = false } = {}) {
  const wallAtMs = now;
  const restoreAtMs = now + 18000;
  const ssrcToClient = new Map();
  const participantToClient = new Map();
  const baselines = {};
  const measuredTracks = new Map();
  const lines = [];
  const ticks = [];
  // A stats object is what the client-side stages are actually built from, so the arms that turn on *which
  // stream* grew emit these and let `activeVideoDelivery` pick the winner, exactly as the leg does.
  const stat = (ssrc, trackIdentifier, frameWidth, frames, decoded = frames) =>
    ({ type: 'inbound-rtp', ssrc, trackIdentifier, frameWidth, framesReceived: frames, framesDecoded: decoded });
  for (const path of SCENARIO_PATHS) {
    ssrcToClient.set(path.audioSsrc, path.client);
    ssrcToClient.set(path.videoSsrc, path.client);
    if (path.otherSsrc) ssrcToClient.set(path.otherSsrc, path.client);
    participantToClient.set(`client-${path.client}`, path.client);
    baselines[path.client] = { layerWidths: LAYER_WIDTHS, widthPre: 960 };
    const identity = `client-${path.client}`;
    const measured = measuredTrack(path);
    measuredTracks.set(path.client, unknownTrackId ? { sid: measured.sid, trackId: '' } : measured);
    const track = measured.sid;
    // The allocator's `caps` is positional over every managed video track on the subscriber transport, so
    // the fixture has to be able to put a sibling on the same transport that took a different grant.
    const slotSids = slotsNamed && !measuredSlotAbsent
      ? [track, ...Array.from({ length: siblingSlots }, (_, i) => `${path.otherSid}${i}`)]
      : slotsNamed && measuredSlotAbsent ? Array.from({ length: Math.max(1, siblingSlots) }, (_, i) => `${path.otherSid}${i}`)
        : null;
    const siblingCount = slotSids ? slotSids.length - (slotSids.includes(track) ? 1 : 0) : 0;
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
    const rustSlots = slotSids ? slotSids.map((sid, i) => ({ mid: i === 0 ? '3' : `5${i}`, sid })) : null;
    // Unnamed siblings still widen the positional `caps` list - that is the shape the reader must refuse,
    // so the count of slots and the presence of names are separate knobs.
    const capsOf = (own, sibling) => rustSlots ? slotSids.map(sid => sid === track ? own : sibling)
      : [own, ...Array.from({ length: siblingSlots }, () => sibling)];
    if (engine === 'go') {
      lines.push(goAllocation(wallAtMs - 8000, identity, track, 2, { deficient: false }));
      lines.push(goAllocation(wallAtMs + 2000, identity, track, seeded ? 2 : 0, seeded ? { deficient: false }
        : { deficient: true, neededBps: 1800000, requestedBps: 25000 }));
      if (completions && !seeded) lines.push(goProbeResult(wallAtMs + 2000, identity, 25000));
    } else {
      lines.push(rustFeedback(wallAtMs - 8000, 100000000, path.audioSsrc, path.videoSsrc, path.rtxSsrc));
      lines.push(rustAlloc(wallAtMs - 8000, path.transport, 100000000 + shift, capsOf(2, 2),
        { deficient: false, slots: rustSlots }));
      lines.push(rustFeedback(wallAtMs + 2000, seeded ? 100000000 : 25000, path.audioSsrc, path.videoSsrc, path.rtxSsrc));
      lines.push(rustAlloc(wallAtMs + 2000, path.transport, (seeded ? 100000000 : 25000) + shift,
        seeded ? capsOf(2, 2) : capsOf(0, grantSibling ? 2 : 0),
        seeded ? { slots: rustSlots } : { deficient: !grantSibling, congested: !grantSibling, slots: rustSlots }));
    }
    for (let step = 1; step <= 7; step++) {
      // The pinned-seed path keeps its pre-wall estimate for its first samples, which is the shape that
      // left run 510's value-set join with two distinct capacities but this join still unambiguous.
      const pinned = seeded || (pinnedSeed && path.client === 0 && step <= 6);
      const capacity = pinned ? 100000000 : capacityAt(step);
      if (!pinned && capacity > probeCeilingBps) break;
      const rank = pinned ? 2 : restoreRankAfterMs !== null && step * 5000 >= restoreRankAfterMs ? 2 : rankAfterRestore;
      // `own` is what this path's measured track was granted and `rank` what the transport granted overall;
      // they only differ once a sibling track is on the same transport.
      const own = pinned || !grantSibling ? rank : rankAfterRestore;
      const deficient = own !== 2 && !grantSibling;
      const probeId = bindingIds === 'distinct' ? step + 100 * path.client : step;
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
          if (completions && !seeded) {
            lines.push(rustSettled(atMs, probeId, capacity + completionShift));
            // The padding is sent before the outcome is judged, so the binding lands earlier than the
            // completion it names - which is what the pairing window has to survive.
            if (emitBindings) {
              lines.push(rustBinding(atMs - 900, probeId, path.videoSsrc, path.audioSsrc, path.rtxSsrc));
            }
          }
          lines.push(rustFeedback(atMs, capacity, path.audioSsrc, path.videoSsrc, path.rtxSsrc));
          lines.push(rustAlloc(atMs, path.transport, capacity + shift, capsOf(own, rank),
            { deficient, congested: own !== 2, nextProbeBps: deficient ? 2168148 : undefined, slots: rustSlots }));
        }
      }
    }
  }
  // The granted delivery lands on whole-second ticks, so the first sample that a recorded grant backs is
  // the ceil of the delivery offset; the switch/stall arms key off it.
  const firstGrantTick = Math.ceil((deliverAfterMs ?? restoreRankAfterMs ?? 30000) / 1000);
  for (let t = -20; t * 1000 <= lastTickMs; t++) {
    // Samples start before the wall: a stage that was not depressed when the wire restored carries no
    // recovery evidence, so the fixture has to be able to show both shapes.
    const atMs = restoreAtMs + t * 1000;
    const preWall = atMs <= wallAtMs;
    const inWindow = !preWall && atMs <= restoreAtMs;
    const grantedBack = t * 1000 >= (deliverAfterMs ?? restoreRankAfterMs ?? 30000);
    // The measured unbacked burst: media at the top layer for a short stretch before the allocator's
    // record grants it - representable so the reader has to name it, not silently credit or drop it.
    const burst = burstAfterRestoreMs !== null && !preWall && !inWindow && !grantedBack
      && t * 1000 >= burstAfterRestoreMs && t * 1000 < burstAfterRestoreMs + 3000;
    ticks.push({ atMs, rows: SCENARIO_PATHS.map(path => {
      // The seed-pinned path was never owned by the detector, so the client kept the top layer through
      // the whole constrained window; its server-side and client-side shapes have to agree.
      const untouched = seedPath === 'all' || seedPath === path.client;
      const width = untouched || frozenTail || preWall ? deliveredWidth : inWindow ? neverLostWidth ?? 318
        : grantedBack || burst ? deliveredWidth : widthBeforeGrant ?? 635;
      const flowing = untouched || !frozenTail || preWall;
      // The stall arm keeps the target width in the stats but stops the frame counter after the first
      // granted sample: the width sits there while nothing is being delivered.
      const stalledAfterGrant = secondSampleStalled && grantedBack && t > firstGrantTick;
      const row = { client: path.client, receivedWidth: width,
        receivedFrames: flowing ? (stalledAfterGrant ? 100 + (firstGrantTick + 20) * 8 : 100 + (t + 20) * 8) : 100,
        presentedFrames: presented === 'grows' && flowing
          ? (presentedHoldAfterDelivery && grantedBack ? 400 + (firstGrantTick + 19) * 15
            : 400 + (t + 20) * 15 + (preP3BurstPaint && burst ? 30 : 0))
          : 400,
        presentedWidth: presented === 'grows' ? width : 635 };
      // The three delivery arms differ only in *which* inbound-rtp object grew, so they have to be built
      // from stats rather than from the resolved row - otherwise the arm asserts the fixture's own answer.
      if (foreignTrack || offPathSsrc || receivedNotDecoded || unknownTrackId || foreignIdOnPathSsrc) {
        const ownWidth = untouched || preWall ? deliveredWidth : inWindow ? 318 : 635;
        const frames = 100 + (t + 20) * 8;
        if (foreignTrack) {
          // A second video in the same peer (a screen share) takes the top layer while the track under
          // test stays one rung down; the fastest-growing stream is not the measured one.
          row.streams = [stat(path.videoSsrc, measuredTrack(path).trackId, ownWidth, frames),
            stat(path.otherSsrc, path.otherTrackId, deliveredWidth, 100 + (t + 20) * 40)];
        } else if (offPathSsrc) {
          // Same track identity, an SSRC this subscriber path never committed - the delivery is real but
          // belongs to another transport, so crediting it would reuse the run-510 mistake in the other
          // direction.
          row.streams = [stat(path.otherSsrc + 900, measuredTrack(path).trackId,
            untouched || preWall || grantedBack ? deliveredWidth : ownWidth, 100 + (t + 20) * 40)];
        } else if (unknownTrackId || foreignIdOnPathSsrc) {
          // Same stimulus, different reader knowledge: the growing stream is this path's own SSRC carrying
          // a MediaStreamTrack-style id. When the measured track was projected as empty (`unknownTrackId`,
          // the shape the first real legs recorded) the id is *unknown* and the delivery counts; when the
          // measured id is known and different (`foreignIdOnPathSsrc`) only the identity predicate rejects,
          // so the refusal must not claim an off-path transport.
          row.streams = [stat(path.videoSsrc, `mst-${path.client}`,
            untouched || preWall || grantedBack ? deliveredWidth : ownWidth, frames)];
        } else {
          // framesReceived climbs at the granted width while framesDecoded stops moving: the encoder's
          // output arrived and nothing was decoded or painted.
          row.streams = [stat(path.videoSsrc, measuredTrack(path).trackId,
            untouched || preWall || grantedBack ? deliveredWidth : ownWidth, frames, preWall ? frames : 4_000)];
        }
      }
      // C117-a switch arms: the sibling stream exists in every stats sample (so its frame delta is
      // computable when it takes over) but stays below the target width until the measured stream's one
      // granted sample; from the next tick the measured stream disappears and the sibling is the stream
      // at target width and growing. The sustained pair measured-sample -> sibling-at-target must not
      // close P3: the second half is a stream the grant never addressed. switchTrack swaps the track
      // identity, switchSsrc keeps the measured track id on an SSRC the path never committed.
      if (secondSampleSwitchTrack || secondSampleSwitchSsrc) {
        const slow = 100 + (t + 20) * 8;
        const fast = 100 + (t + 20) * 40;
        const switched = grantedBack && t > firstGrantTick;
        const siblingSsrc = secondSampleSwitchTrack ? path.otherSsrc : path.otherSsrc + 900;
        const siblingTrack = secondSampleSwitchTrack ? path.otherTrackId : measuredTrack(path).trackId;
        row.streams = !switched
          ? [stat(path.videoSsrc, measuredTrack(path).trackId, width, slow),
            stat(siblingSsrc, siblingTrack, widthBeforeGrant ?? 635, slow)]
          : [stat(siblingSsrc, siblingTrack, deliveredWidth, fast)];
      }
      return row;
    }) });
  }
  return { engine, wallAtMs, restoreAtMs, deadlines: DEADLINES, ssrcToClient, participantToClient, baselines,
    measuredTracks, lines, ticks, clients: SCENARIO_PATHS.map(path => path.client) };
}

export function buildTracker(scenario) {
  const tracker = new RecoveryChainTracker({ clients: scenario.clients, engine: scenario.engine,
    wallAtMs: scenario.wallAtMs, restoreAtMs: scenario.restoreAtMs, deadlines: scenario.deadlines,
    ssrcToClient: scenario.ssrcToClient, participantToClient: scenario.participantToClient,
    baselines: scenario.baselines, measuredTracks: scenario.measuredTracks });
  tracker.ingest(scenario.lines);
  const previous = new Map();
  for (const tick of scenario.ticks) {
    tracker.tick(tick.atMs, new Map(tick.rows.map(row => {
      if (!row.streams) return [row.client, row];
      const measured = scenario.measuredTracks?.get(row.client);
      const { streams, ...rest } = row;
      const delivery = activeVideoDelivery(previous.get(row.client) ?? [], streams,
        { trackIds: measured?.trackId ? [measured.trackId] : null });
      previous.set(row.client, streams);
      return [row.client, { ...rest, ...delivery }];
    })));
  }
  return tracker;
}

export function runScenario(scenario) {
  return buildTracker(scenario).build();
}

// A scenario replayed through the same capture/replay pair a filed leg row uses. The controls need an input
// set that CI can rebuild without a browser, and a capture whose replay drifted from its own build would
// make every control a claim about the reader's serialisation instead of about its predicates.
export function scenarioCapture(scenario) {
  const tracker = buildTracker(scenario);
  return { chain: tracker.build(), capture: { ...tracker.capture(), clock: scenario.clock ?? null } };
}

// Each row is a fixture that must move the chain to the declared verdict, breakpoint and reason, and must
// leave the declared number of gate failures. An arm whose stimulus never reaches the reader is the
// vacuous-pass this table exists to catch, so it is exported for `node --test` rather than kept behind
// the CLI flag.
export const CHAIN_ARMS = {
green: [recoveryScenario({ restoreRankAfterMs: 30000 }), 'PASS', null, null,
  // Probe ids are numbered per controller, so two subscribers running "probe 6" at the same instant make
  // the padding binding ambiguous by construction. Naming the route that closed P1 keeps the green arm
  // honest: it is capacity continuity here, not the binding, and `p1ProbeBinding` is the arm for that.
  chain => chain.paths.every(path => path.stages[STAGES[0]].attribution === 'capacity-equality'
    && path.stages[STAGES[2]].deliveryFromRecordedGrant === true && path.invertedPair === null), 0],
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
  // The inversion refusal survives only where no grant-backed candidate exists at all: the sole sustained
  // delivery sits entirely ahead of the recorded grant, so there is nothing the allocation made to close
  // on. When a backed delivery arrives later (the measured run0 shape) the chain closes on it instead and
  // the burst is named - `unbackedBurstBeforeGrant` pins that side.
  orderInverted: [recoveryScenario({ restoreRankAfterMs: 25000, deliverAfterMs: 10000, lastTickMs: 20000 }),
    'FAIL', STAGES[2], 'STAGE-ORDER-INVERTED',
    // The refusal has to name the pair it broke on, and the delivered burst has to be recorded as riding
    // a grant the allocator never made at that instant - otherwise the row says only "out of order" and the
    // two different causes (media ahead of the record vs a client-clock wobble) collapse into one.
    chain => chain.paths.every(path => path.invertedPair === `${STAGES[1]}>${STAGES[2]}`
      && path.stages[STAGES[2]].deliveryFromRecordedGrant === false
      && Number.isFinite(path.stages[STAGES[2]].rankAtDelivery)
      && path.stages[STAGES[2]].rankAtDelivery < path.rankPre), 3],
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
  // --- C114-b attribution arms: each one isolates a single join, so a reader that fell back to the
  // transport- or peer-level maximum would report these as a pass.
  // A grant on the same transport for a *different* track. Before the slot list existed this passed P2 on
  // `max(caps)`, which is how a sibling's layer got credited to the measured track.
  grantForSiblingTrack: [recoveryScenario({ restoreRankAfterMs: 30000, siblingSlots: 1, grantSibling: true }),
    'FAIL', STAGES[1], 'ALLOCATOR-WITHHELD',
    chain => chain.paths.every(path => path.stages[STAGES[1]].slotBasis === 'named-slot'
      && path.stages[STAGES[1]].transportMaxRankAfterRestore === 2
      && path.stages[STAGES[1]].bestRankAfterRestore < 2), 3],
  // Several caps with no slot list is not a grant this track can be credited with, and it is not a
  // behaviour failure either - the record cannot say. Reported unavailable, so the gate still needs a path
  // that can be attributed rather than letting the count of unreadable paths carry the leg.
  grantSlotsUnattributed: [recoveryScenario({ restoreRankAfterMs: 30000, siblingSlots: 1, slotsNamed: false }),
    'PARTIAL', null, null,
    chain => chain.paths.every(path => path.unavailable.includes(STAGES[1])
      && path.stages[STAGES[1]].slotBasis === 'slots-unattributed'), 1],
  // The measured track is absent from the slot list entirely: the transport manages other video and this
  // leg's delivery belongs to no allocation record.
  measuredTrackNotManaged: [recoveryScenario({ restoreRankAfterMs: 30000, siblingSlots: 1, measuredSlotAbsent: true }),
    'PARTIAL', null, null,
    chain => chain.paths.every(path => path.unavailable.includes(STAGES[1])
      && path.stages[STAGES[1]].slotBasis === 'track-not-managed'), 1],
  // The target width arrives, sustained and active - on the other video in the same peer. This is the
  // exact shape that inverted run 510's client-1 chain, so the refusal names the stream it displaced.
  foreignTrackDelivery: [recoveryScenario({ restoreRankAfterMs: 30000, foreignTrack: true }),
    'FAIL', STAGES[2], 'DELIVERY-NOT-ON-MEASURED-TRACK',
    chain => chain.paths.every(path => path.stages[STAGES[2]].displacedDelivery?.receivedWidth === 960
      && path.stages[STAGES[2]].displacedDelivery?.trackIdentifier
        === SCENARIO_PATHS[path.client].otherTrackId), 3],
  // Same track identity, an SSRC this subscriber path never committed: the peer got the layer over a
  // transport the leg was not measuring.
  offPathSsrcDelivery: [recoveryScenario({ restoreRankAfterMs: 30000, offPathSsrc: true }),
    'FAIL', STAGES[2], 'DELIVERY-NOT-ON-PATH-SSRC',
    chain => chain.paths.every(path => path.stages[STAGES[2]].offPathDelivery
      && !path.stages[STAGES[2]].pathSsrcs.includes(path.stages[STAGES[2]].offPathDelivery.ssrc)), 3],
  // The measured id is empty, so the reader has nothing to compare Chrome's per-stream id against. This is
  // what the first real legs recorded (`measuredTrackId: ""`), and refusing it read a delivery on the
  // path's own SSRC as off-path. Unknown must cost the *per-track* claim - visible as `absent` attribution
  // and `measuredTrackKnown: false` - not the delivery itself.
  measuredTrackIdUnknown: [recoveryScenario({ restoreRankAfterMs: 30000, unknownTrackId: true }),
    'PASS', null, null,
    chain => chain.paths.every(path => path.measuredTrackId === '' && path.stages[STAGES[2]].ok === true
      && path.stages[STAGES[2]].measuredTrackKnown === false
      && path.stages[STAGES[2]].trackAttribution === 'absent'
      && path.stages[STAGES[2]].trackIdentifier === `mst-${path.client}`), 0],
  // Same growing stream, but this time the reader knows the measured id and it differs. The rejection comes
  // from the identity predicate while the SSRC is listed on-path, so a label that named the transport
  // instead would contradict the row it ships with.
  foreignTrackIdOnPathSsrc: [recoveryScenario({ restoreRankAfterMs: 30000, foreignIdOnPathSsrc: true }),
    'FAIL', STAGES[2], 'DELIVERY-NOT-ON-MEASURED-TRACK',
    chain => chain.paths.every(path => path.stages[STAGES[2]].offPathDelivery?.onPathSsrc === true
      && path.stages[STAGES[2]].pathSsrcs.includes(path.stages[STAGES[2]].offPathDelivery.ssrc)
      && path.stages[STAGES[2]].offPathDelivery.onMeasuredTrack === false), 3],
  // Encoded data at the granted width is received and counted, decoding is not: a freeze, not a stall of
  // the wire. Distinct from `decodeStall`, which has no receipt to point at.
  encodedReceivedNotDecoded: [recoveryScenario({ restoreRankAfterMs: 25000, presented: 'frozen',
    receivedNotDecoded: true }), 'FAIL', STAGES[3], 'ENCODED-RECEIVED-NOT-DECODED',
    chain => chain.paths.every(path => path.stages[STAGES[2]].ok && path.stages[STAGES[2]].decodedDelta === 0
      && path.stages[STAGES[3]].encodedReceivedNotDecoded === true), 3],
  // P1 pairing: an id only this path bound, with no capacity value to fall back on, still closes P1.
  p1ProbeBinding: [recoveryScenario({ restoreRankAfterMs: 30000, completionShift: 977, bindingIds: 'distinct' }),
    'PASS', null, null,
    chain => chain.paths.every(path => path.stages[STAGES[0]].attribution === 'probe-binding'
      && path.stages[STAGES[0]].bindingAtMs < path.stages[STAGES[0]].completionAtMs), 0],
  // Both paths bound the same id in the same window and the capacity no longer discriminates, so nothing
  // separates them. The completion records exist; what is missing is the path attribution, and saying so
  // is the point - a value-set fallback would have read this as a probe result.
  p1BindingAmbiguous: [recoveryScenario({ restoreRankAfterMs: 30000, completionShift: 977 }),
    'FAIL', STAGES[0], 'NO-COMPLETION-ATTRIBUTED-TO-PATH',
    chain => chain.paths.every(path => path.stages[STAGES[0]].pathCompletions === 0
      && path.stages[STAGES[0]].unboundCompletions > 0), 3],
  // With no binding surface at all the loose pairing is allowed, and it is labelled as such.
  p1LooseFallback: [recoveryScenario({ restoreRankAfterMs: 30000, completionShift: 977, emitBindings: false }),
    'PASS', null, null,
    chain => chain.paths.every(path => path.stages[STAGES[0]].attribution === 'loose-fallback'
      && path.sources.bindings === 0), 0],
  // C116-b measured shape (rust-extended-run0 at a 120s window): unpausing the paused subscriber restarts
  // acquisition and the forwarder sent the top layer for ~2s while every alloc row in range still read
  // deficient below rankPre; the record-backed staircase delivery arrived later. The chain closes on the
  // backed delivery and names the burst - a reader that credits the burst or drops it silently fails here.
  unbackedBurstBeforeGrant: [recoveryScenario({ restoreRankAfterMs: 30000, burstAfterRestoreMs: 2000 }),
    'PASS', null, null,
    chain => chain.paths.every(path => path.stages[STAGES[2]].deliveryFromRecordedGrant === true
      && path.stages[STAGES[2]].unbackedDelivery?.receivedWidth === 960
      && path.stages[STAGES[2]].unbackedDelivery.atMs < path.stages[STAGES[1]].atMs
      && path.ordered), 0],
  // --- C117-a pair-integrity arms: the sustained-delivery pair is evidence only when BOTH halves are the
  // measured stream. A reader that completed the pair on width and growth alone credits a one-tick burst
  // on the measured track by borrowing the next tick's sibling row - the first granted sample would close
  // P3 on a stream the grant never addressed.
  secondSampleSwitchTrack: [recoveryScenario({ restoreRankAfterMs: 30000, secondSampleSwitchTrack: true }),
    'FAIL', STAGES[2], 'DELIVERY-NOT-ON-MEASURED-TRACK',
    chain => chain.paths.every(path => path.stages[STAGES[2]].offPathDelivery?.trackIdentifier
      === SCENARIO_PATHS[path.client].otherTrackId
      && path.stages[STAGES[2]].offPathDelivery?.onMeasuredTrack === false), 3],
  // Same shape, but the second sample keeps the measured track id and switches SSRC: the track predicate
  // passes, so the refusal has to come from the path-SSRC predicate and name it.
  secondSampleSwitchSsrc: [recoveryScenario({ restoreRankAfterMs: 30000, secondSampleSwitchSsrc: true }),
    'FAIL', STAGES[2], 'DELIVERY-NOT-ON-PATH-SSRC',
    chain => chain.paths.every(path => path.stages[STAGES[2]].offPathDelivery?.onPathSsrc === false
      && path.stages[STAGES[2]].offPathDelivery?.onMeasuredTrack === true
      && !path.stages[STAGES[2]].pathSsrcs.includes(path.stages[STAGES[2]].offPathDelivery.ssrc)), 3],
  // The capture ends on the first granted sample: the width arrived but no second sample ever did, so the
  // claim stays refused without either identity refusal - and without the stale-tail label, since nothing
  // inactive was observed either.
  secondSampleMissing: [recoveryScenario({ restoreRankAfterMs: 30000, lastTickMs: 30000 }),
    'FAIL', STAGES[2], 'GRANTED-LAYER-NOT-DELIVERED',
    chain => chain.paths.every(path => path.stages[STAGES[2]].refused === null
      && path.stages[STAGES[2]].staleTail === false
      && path.stages[STAGES[2]].maxReceivedWidth >= 960), 3],
  // The second sample is present at the target width but its frame counter stopped: the width sits in the
  // stats while nothing is being delivered, which is the stale-tail shape at the pair level.
  secondSampleStalled: [recoveryScenario({ restoreRankAfterMs: 30000, secondSampleStalled: true }),
    'FAIL', STAGES[2], 'STALE-TAIL-NOT-ACTIVE', null, 3],
  // C117-b: the paint counter must be read from the p3 anchor, not from the restore instant. The burst
  // banks +90 presented frames before the grant-backed delivery; a reader anchored at restore credits
  // those toward the 20-frame requirement and closes P4 on a stream that froze the instant the granted
  // layer arrived. The refusal has to name the anchor it counted from.
  preP3BurstPaintBanked: [recoveryScenario({ restoreRankAfterMs: 30000, burstAfterRestoreMs: 21000,
    preP3BurstPaint: true, presentedHoldAfterDelivery: true }),
    'FAIL', STAGES[3], 'DECODE-STALL',
    chain => chain.paths.every(path => path.stages[STAGES[2]].ok
      && path.stages[STAGES[2]].unbackedDelivery?.receivedWidth === 960
      && path.stages[STAGES[3]].baseFramesAtMs === path.stages[STAGES[2]].atMs
      && path.stages[STAGES[3]].needPresentedFramesAbove === 1135
      && path.stages[STAGES[3]].encodedReceivedNotDecoded === false), 3],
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
