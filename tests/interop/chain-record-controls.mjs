#!/usr/bin/env node
// Single-claim controls over a *captured* recovery-chain window.
//
// The module-tier arms in recovery-chain.mjs score synthetic fixtures. That proves a predicate moves, but
// not that it moves on the records a leg filed. This runner takes the input set a leg judged
// (`<label>-recovery-chain-capture-run<N>.json`, written by run.mjs whenever the chain is gated or
// collected), re-scores it unchanged - which must reproduce the filed row - and then re-scores it again
// with exactly one claim flipped. A control that does not move the verdict, or that moves a stage it was
// not aimed at, fails here.
//
// The mutations edit the reader's input; they assert nothing about the server. They exist to show the gate
// cannot be closed by another track's grant, by a delivery on the wrong stream, or by frames that never
// reached the screen. A control also has to be *proven* on at least one input: a window where an earlier
// break masks the stage under test cannot discriminate, so it reports proven=false rather than passing
// silently. The unmutated replay is the control for this harness itself.
import { readFileSync, writeFileSync } from 'node:fs';
import { resolve } from 'node:path';
import {
  STAGES, chainGateFailures, recoveryScenario, replayCapture, scenarioCapture,
} from './recovery-chain.mjs';

const clone = value => structuredClone(value);
const stage = (path, index) => path.stages?.[STAGES[index]] ?? {};
const graded = path => JSON.stringify({ client: path.client, status: path.status, breakPoint: path.breakPoint,
  reason: path.reason, unavailable: path.unavailable, ordered: path.ordered });
const namesSlots = capture => (capture.records?.grants ?? []).some(row => row.slots?.length);
const namesPathSsrcs = capture => (capture.records?.commits ?? []).some(row => row.client !== null
  && row.client !== undefined && (row.ssrcs ?? []).length);

/** Post-restore allocation rows the reader already joined to a subscriber path it can name a track for. */
function postGrants(capture) {
  return (capture.records?.grants ?? []).filter(row => row.atMs > capture.restoreAtMs
    && capture.measuredTracks?.[row.client]?.sid);
}

/** Post-restore ticks carrying a video delivery; `atWidth: 'pre'` keeps only target-width ones. */
function deliveryTicks(capture, { atWidth = null } = {}) {
  const rows = [];
  for (const [client, ticks] of Object.entries(capture.ticks ?? {})) {
    const before = ticks.filter(tick => tick.atMs <= capture.restoreAtMs);
    const widths = before.map(tick => tick.receivedWidth ?? 0);
    const target = atWidth === 'pre' && widths.length ? Math.max(...widths) : null;
    for (const tick of ticks) {
      if (tick.atMs <= capture.restoreAtMs) continue;
      if (target !== null && (tick.receivedWidth ?? 0) < target * 0.95) continue;
      rows.push({ client: Number(client), tick, lastBefore: before.at(-1) ?? null });
    }
  }
  return rows;
}

// The rank a record-side control has to hand out is the rank the path held before the wall, so it comes
// from the same capture rather than from an assumed three-layer ladder.
const preRanks = capture => Object.fromEntries(replayCapture(capture).paths.map(path => [path.client,
  path.rankPre ?? stage(path, 1).rankPre ?? 0]));

// A grant back-dated before this path's own probe completion is a history the filed records cannot show, and
// the reader scores it STAGE-ORDER-INVERTED. A record-side P2 repair therefore starts at that close, so the
// control is judged on the claim it makes and not on an ordering artefact of its own mutation.
const creditFloors = capture => Object.fromEntries(replayCapture(capture).paths.map(path => [path.client,
  Math.max(stage(path, 0).atMs ?? 0, capture.restoreAtMs)]));

export const CONTROLS = [
  {
    name: 'replay-parity',
    claim: 'the capture alone reproduces the filed per-path row',
    mutate: capture => capture,
    check: (chain, base, ctx) => {
      const drift = [];
      if (ctx.filed?.paths) {
        if (chain.paths.map(graded).join(' ') !== ctx.filed.paths.map(graded).join(' ')) drift.push('row-mismatch');
      }
      if (chain.paths.some(path => path.status === 'INSUFFICIENT')) drift.push('insufficient-paths');
      return { ok: drift.length === 0, proven: true, detail: drift.length ? drift.join('+')
        : `${chain.paths.length} path(s) re-scored from the capture alone match the row the leg filed` };
    },
  },
  {
    name: 'measured-slot-renamed',
    claim: 'a grant the reader cannot tie to this track is not this track\'s commit',
    requires: capture => namesSlots(capture),
    skipNote: 'no allocation row in this capture names a track slot, so track attribution is unfalsifiable on it',
    mutate(capture) {
      // One field: the sid the reader looks for. Ranks, capacities and deficiencies stay as filed.
      for (const client of Object.keys(capture.measuredTracks ?? {})) {
        capture.measuredTracks[client] = { ...capture.measuredTracks[client], sid: 'TR_foreign' };
      }
      return capture;
    },
    check: (chain, base) => {
      const credited = chain.paths.filter(path => stage(path, 1).ok === true);
      const unmanaged = chain.paths.filter(path => (path.unavailable ?? []).includes(STAGES[1]));
      const baseCredit = base.paths.filter(path => stage(path, 1).ok === true
        && stage(path, 1).attribution === 'named-slot').length;
      return { ok: credited.length === 0 && unmanaged.length > 0, proven: baseCredit > 0,
        detail: `named-slot credits in the base row=${baseCredit}, kept after the rename=${credited.length}, `
          + `paths reported not-managed=${unmanaged.length}` };
    },
  },
  {
    name: 'layer-granted-to-another-track',
    claim: 'the transport granting the needed layer to a different track cannot close P2 for this one',
    requires: capture => namesSlots(capture) && postGrants(capture).length > 0
      && Object.values(preRanks(capture)).every(rank => rank > 0),
    skipNote: 'no post-restore grant names a track slot with a pre-wall rank above zero, so a sibling grant cannot be expressed',
    mutate(capture) {
      const ranks = preRanks(capture);
      for (const row of postGrants(capture)) {
        const sid = capture.measuredTracks[row.client].sid;
        const want = ranks[row.client] ?? 0;
        const held = Math.max(0, want - 1);
        // This track is explicitly kept below the rank it had pre-wall; a second managed slot is handed
        // that rank, and the transport maximum says the grant happened somewhere on this transport.
        row.slots = [{ sid }, { sid: 'TR_foreign' }];
        row.caps = [held, want];
        row.capSlots = 2;
        row.rank = held;
        row.transportMaxRank = want;
        row.deficient = true;
      }
      return capture;
    },
    check: chain => {
      const findings = chain.paths.map(path => {
        const s2 = stage(path, 1);
        const rankPre = s2.rankPre;
        if (rankPre === undefined) return `${path.client}:no-rank-pre`;
        if (s2.ok === true) return `${path.client}:credited`;
        if ((s2.transportMaxRankAfterRestore ?? -1) < rankPre) return `${path.client}:transport-never-granted`;
        if ((s2.bestRankAfterRestore ?? rankPre) >= rankPre) return `${path.client}:track-credited`;
        return null;
      }).filter(Boolean);
      return { ok: findings.length === 0, proven: chain.paths.length > 0, detail: findings.length
        ? findings.join(' ')
        : 'every path still breaks at P2 while the transport max names the rank another track was given' };
    },
  },
  {
    name: 'measured-slot-granted-and-adequate',
    claim: 'the same records close P2 once this track is granted that rank and no longer called deficient',
    requires: capture => namesSlots(capture) && postGrants(capture).length > 0
      && Object.values(preRanks(capture)).every(rank => rank > 0),
    skipNote: 'no post-restore grant names a track slot with a pre-wall rank above zero, so the repair cannot be expressed',
    mutate(capture) {
      const ranks = preRanks(capture);
      const floors = creditFloors(capture);
      for (const row of postGrants(capture)) {
        if (row.atMs < floors[row.client]) continue; // the repair starts when this path's P1 closed
        const sid = capture.measuredTracks[row.client].sid;
        const want = ranks[row.client] ?? 0;
        // P2's predicate is `rank >= rankPre && deficient === false` on the measured slot, so the control
        // states exactly that about exactly this track; capacity and the ticks are left as filed.
        row.slots = [{ sid }];
        row.caps = [want];
        row.capSlots = 1;
        row.rank = want;
        row.transportMaxRank = Math.max(row.transportMaxRank ?? 0, want);
        row.deficient = false;
      }
      return capture;
    },
    check: (chain, base) => {
      // One claim only: P2 is credited and no longer the break. An order inversion here would be the
      // mutation's own artifact, so it is reported apart from the allocation break it must not hide.
      const uncredited = chain.paths.filter(path => stage(path, 1).ok !== true);
      const inverted = chain.paths.filter(path => path.reason === 'STAGE-ORDER-INVERTED');
      const moved = chain.paths.filter((path, index) => graded(path) !== graded(base.paths[index]));
      return { ok: uncredited.length === 0 && inverted.length === 0, proven: moved.length > 0,
        detail: uncredited.length ? `paths still not credited at P2=${uncredited.map(path => path.client).join(',')}`
          : inverted.length ? `repair precedes the probe close on ${inverted.map(path => path.client).join(',')}`
            : `P2 closes on every path; ${moved.length} of ${chain.paths.length} path verdict(s) move off the allocation break` };
    },
  },
  {
    name: 'delivery-before-recorded-grant',
    claim: 'target-width media that arrives before any record granted this track that rank is named on the row as a delivery the allocation did not make, and the chain closes on the delivery a recorded grant backs instead of on the burst',
    requires: capture => replayCapture(capture).paths.length > 0 && replayCapture(capture).paths.every(path => {
      const p2 = stage(path, 1);
      return p2.ok === true && Number.isFinite(p2.atMs)
        && (capture.ticks?.[String(path.client)] ?? []).some(tick => tick.atMs > capture.restoreAtMs && tick.atMs < p2.atMs);
    }),
    skipNote: 'no post-restore sample sits before this path\'s allocation record, so a delivery ahead of its grant cannot be expressed',
    mutate(capture) {
      const ranks = preRanks(capture);
      const floors = Object.fromEntries(replayCapture(capture).paths.map(path => [path.client, stage(path, 1).atMs]));
      const widths = Object.fromEntries(Object.entries(capture.baselines ?? {}).map(([client, base]) => [Number(client),
        base.layerWidths?.[ranks[Number(client)]] ?? base.widthPre ?? 0]));
      for (const [client, ticks] of Object.entries(capture.ticks ?? {})) {
        const want = widths[Number(client)];
        if (!want) continue;
        // One physical claim, and only inside the window before this path's own allocation record: the wire
        // already carried the target layer there. SSRC, track identity and the allocation rows are untouched.
        for (const tick of ticks.filter(tick => tick.atMs > capture.restoreAtMs && tick.atMs < floors[Number(client)])) {
          tick.receivedWidth = want;
          tick.framesDelta = Math.max(tick.framesDelta ?? 0, 3);
        }
      }
      return capture;
    },
    check: (chain, base) => {
      const misread = [];
      const named = [];
      chain.paths.forEach((path, index) => {
        const mutated = stage(path, 2);
        const filed = stage(base.paths[index], 2);
        if (mutated.ok !== true) return misread.push(`${path.client}:p3-not-credited`);
        // Crediting the pre-grant media as the causal delivery is the run-510 mistake; the chain closes on
        // the delivery a recorded grant backs. Dropping the burst silently hides what the wire carried.
        if (mutated.deliveryFromRecordedGrant !== true) return misread.push(`${path.client}:credits-pre-grant-media`);
        if (filed.ordered === true && path.ordered !== true) misread.push(`${path.client}:order-broken`);
        const burst = mutated.unbackedDelivery;
        if (!burst) return misread.push(`${path.client}:burst-dropped`);
        if (!(burst.atMs < stage(path, 1).atMs)) return misread.push(`${path.client}:burst-not-ahead-of-grant`);
        if ((burst.receivedWidth ?? 0) < (mutated.wantWidth ?? 0) * 0.95) {
          return misread.push(`${path.client}:burst-width=${burst.receivedWidth}`);
        }
        if (Number.isFinite(burst.rankAtDelivery) && burst.rankAtDelivery >= path.rankPre
          && burst.deficientAtDelivery === false) misread.push(`${path.client}:burst-was-backed`);
        if (filed.unbackedDelivery == null) named.push(path.client);
      });
      return { ok: misread.length === 0 && chain.paths.length > 0, proven: named.length > 0,
        detail: misread.length ? misread.join(' ')
          : `${named.length} path(s) name the pre-grant delivery in unbackedDelivery below the recorded rank `
            + 'and close the chain on the grant-backed delivery instead' };
    },
  },
  {
    name: 'encoded-received-never-presented',
    claim: 'target-width frames that never decode present as a P4 break, not a delivery or allocation one',
    mutate(capture) {
      for (const { tick, lastBefore } of deliveryTicks(capture, { atWidth: 'pre' })) {
        // One physical claim: the encoder's output arrived and nothing was decoded or painted after the
        // wire opened. `decodedDelta` is the decode counter, and the presentation counters are held at the
        // value the page last showed *before* the restore - a freeze, not a second variable.
        tick.decodedDelta = 0;
        if (lastBefore) {
          tick.presentedFrames = lastBefore.presentedFrames ?? 0;
          tick.presentedWidth = lastBefore.presentedWidth ?? 0;
        }
      }
      return capture;
    },
    check: (chain, base) => {
      const misread = [];
      let proven = 0;
      chain.paths.forEach((path, index) => {
        const before = base.paths[index];
        if (stage(before, 1).ok !== true || before.breakPoint === STAGES[1]) {
          // An earlier break owns the verdict, so the decode mutation may not move it.
          if (graded(path) !== graded(before)) misread.push(`${path.client}:moved-past-an-earlier-break`);
          return;
        }
        proven++;
        if (path.breakPoint !== STAGES[3] || path.reason !== 'ENCODED-RECEIVED-NOT-DECODED'
          || stage(path, 2).ok !== true) misread.push(`${path.client}:${path.breakPoint}/${path.reason}`);
      });
      return { ok: misread.length === 0, proven: proven > 0, detail: misread.length ? misread.join(' ')
        : proven ? `${proven} path(s) read the same records as encoded-received-not-decoded at P4 with P1-P3 intact`
          : 'no path had P1-P3 closed in this capture, so the earlier break masks the decode claim here' };
    },
  },
  {
    name: 'target-width-on-foreign-track',
    claim: 'the same rank and width arriving on another track is refused on track identity, not on transport',
    requires: capture => deliveryTicks(capture).length > 0,
    skipNote: 'no post-restore video delivery in this capture to re-attribute',
    mutate(capture) {
      for (const { tick } of deliveryTicks(capture)) tick.trackIdentifier = 'mst-foreign-track';
      return capture;
    },
    check: chain => {
      const bad = chain.paths.filter(path => stage(path, 2).ok === true
        || stage(path, 2).refused !== 'DELIVERY-NOT-ON-MEASURED-TRACK'
        || stage(path, 2).offPathDelivery?.onPathSsrc !== true
        || stage(path, 2).offPathDelivery?.onMeasuredTrack !== false);
      return { ok: bad.length === 0 && chain.paths.length > 0, proven: chain.paths.length > 0, detail: bad.length
        ? `mislabelled=${bad.map(path => `${path.client}:${stage(path, 2).refused}`).join(',')}`
        : 'every path refuses the delivery on track identity while naming the SSRC as on-path' };
    },
  },
  {
    name: 'target-width-on-foreign-ssrc',
    claim: 'a target-width delivery over an SSRC this path never used is refused as off-path',
    requires: capture => namesPathSsrcs(capture) && deliveryTicks(capture).length > 0,
    skipNote: 'the filed commits name no per-path SSRCs, so an off-path delivery is unfalsifiable on this capture',
    mutate(capture) {
      for (const { tick } of deliveryTicks(capture)) tick.ssrc = 987654321;
      return capture;
    },
    check: chain => {
      const bad = chain.paths.filter(path => stage(path, 2).ok === true
        || stage(path, 2).refused !== 'DELIVERY-NOT-ON-PATH-SSRC'
        || stage(path, 2).offPathDelivery?.onPathSsrc !== false);
      return { ok: bad.length === 0 && chain.paths.length > 0, proven: chain.paths.length > 0, detail: bad.length
        ? `mislabelled=${bad.map(path => `${path.client}:${stage(path, 2).refused}`).join(',')}`
        : 'every path refuses the delivery on the transport SSRC while keeping the track identity' };
    },
  },
];

function shapeOf(chain) {
  const gate = chainGateFailures(chain, { allowPartial: chain.engine === 'go' });
  return { chainStatus: chain.status, gate,
    paths: chain.paths.map(path => `${path.client}:${path.status}/${path.breakPoint ?? '-'}/${path.reason ?? '-'}`) };
}

/** Score one control over one capture: base row, mutated row, and whether the control was proven. */
export function runControl(capture, control, { filedRow = null, input = 'capture' } = {}) {
  const base = replayCapture(capture);
  if (control.requires && !control.requires(capture)) {
    return { input, name: control.name, ok: true, proven: false, skipped: true, detail: control.skipNote,
      base: shapeOf(base), after: shapeOf(base) };
  }
  const mutated = replayCapture(control.mutate(clone(capture)));
  const check = control.check(mutated, base, { filed: control.name === 'replay-parity' ? filedRow : null });
  return { input, name: control.name, claim: control.claim, ok: check.ok, proven: !!check.proven,
    skipped: false, detail: check.detail, base: shapeOf(base), after: { ...shapeOf(mutated),
      p2: mutated.paths.map(path => ({ client: path.client, ...stage(path, 1) })),
      p3: mutated.paths.map(path => ({ client: path.client, ...stage(path, 2) })),
      p4: mutated.paths.map(path => ({ client: path.client, ...stage(path, 3) })) } };
}

export function runControls(captures, controlNames = null) {
  const controls = controlNames ? CONTROLS.filter(c => controlNames.includes(c.name)) : CONTROLS;
  return controls.map(control => {
    const runs = captures.map(({ capture, filedRow, input }) => runControl(capture, control, { filedRow, input }));
    const red = runs.filter(run => !run.ok);
    return { name: control.name, claim: control.claim, ok: red.length === 0,
      proven: runs.some(run => run.proven), skipped: runs.every(run => run.skipped), runs };
  });
}

// Two scenario windows stand in when no leg capture is at hand: one where the commit is rate-limited (the
// shape the filed legs have) and one where the chain closes. A control proven only on the green window has
// not shown it survives an earlier break, and vice versa, so both are scored.
export function selftestCaptures() {
  const shape = (name, scenario) => {
    const built = scenarioCapture(scenario);
    return { input: `scenario:${name}`, capture: { ...built.capture, label: `scenario-${name}` }, filedRow: built.chain };
  };
  return [shape('rateLimited', recoveryScenario({ probeCeilingBps: 1621392, siblingSlots: 1 })),
    shape('green', recoveryScenario({ restoreRankAfterMs: 30000, siblingSlots: 1 }))];
}

function describe(results) {
  const lines = [];
  for (const result of results) {
    lines.push(`\n[${result.ok ? 'OK  ' : 'FAIL'}]${result.proven ? ' ' : '!'}${result.skipped ? ' (skipped everywhere) ' : ' '}${result.name} - ${result.claim}`);
    for (const run of result.runs) {
      lines.push(`   ${run.input.padEnd(22)} base ${run.base.chainStatus.padEnd(11)} gate=${run.base.gate.length}`
        + ` | after ${run.after.chainStatus.padEnd(11)} gate=${run.after.gate.length}`
        + ` | ${run.after.paths.join(' | ')}`);
      lines.push(`   ${''.padEnd(22)} ${run.skipped ? `skip: ${run.detail}` : run.detail}`);
    }
  }
  return lines.join('\n');
}

function main(argv) {
  const value = flag => {
    const index = argv.indexOf(flag);
    return index >= 0 ? argv[index + 1] : null;
  };
  let captures;
  if (argv.includes('--selftest')) {
    captures = selftestCaptures();
  } else {
    const capturePath = value('--capture');
    if (!capturePath) {
      console.error('usage: node chain-record-controls.mjs [--capture <file> [--row <file>]] [--with-selftest]'
        + ' [--json <out>] | --selftest');
      return 2;
    }
    const capture = JSON.parse(readFileSync(resolve(capturePath), 'utf8'));
    const rowPath = value('--row');
    captures = [{ input: `leg:${capture.label ?? resolve(capturePath)}`, capture,
      filedRow: rowPath ? JSON.parse(readFileSync(resolve(rowPath), 'utf8')) : capture }];
    if (argv.includes('--with-selftest')) captures = captures.concat(selftestCaptures());
  }
  for (const { capture, input } of captures) {
    const ticks = Object.values(capture.ticks ?? {}).reduce((n, rows) => n + rows.length, 0);
    console.log(`input ${input}: engine=${capture.engine} paths=${Object.keys(capture.ticks ?? {}).length} records=`
      + `${(capture.records?.grants ?? []).length} grants/${(capture.records?.commits ?? []).length} commits/`
      + `${(capture.records?.bindings ?? []).length} bindings/${(capture.records?.completions ?? []).length} completions`
      + ` ticks=${ticks} wall=${capture.wallAtMs} restore=${capture.restoreAtMs} source=${capture.source ?? 'n/a'}`);
  }
  const results = runControls(captures);
  console.log(describe(results));
  const out = value('--json');
  if (out) writeFileSync(resolve(out), `${JSON.stringify({ inputs: captures.map(({ capture, input }) => ({
    input, engine: capture.engine, label: capture.label ?? null, source: capture.source ?? null,
    wallAtMs: capture.wallAtMs, restoreAtMs: capture.restoreAtMs,
    gate: capture.gate ?? null })), results }, null, 2)}\n`);
  const failures = results.filter(result => !result.ok);
  const unproven = results.filter(result => result.ok && !result.proven && !result.skipped);
  const skipped = results.filter(result => result.skipped);
  console.log(`\nRECORD_CONTROLS=${failures.length ? 'FAIL' : 'PASS'} over ${captures.length} input(s): `
    + `${results.length - failures.length}/${results.length} controls hold, `
    + `unproven=${unproven.map(r => r.name).join(',') || 'none'}, `
    + `skipped=${skipped.map(r => r.name).join(',') || 'none'}`);
  return failures.length ? 1 : 0;
}

if (import.meta.url === `file://${process.argv[1]}`) process.exit(main(process.argv.slice(2)));
