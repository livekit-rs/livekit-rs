// Readers for the two congestion records crates/rtc-media/src/feedback.rs emits.
//
// The server log line is `<rfc3339> <LEVEL> <target> <message> {json}`, and the record's own fields
// are the trailing JSON object, so these readers locate the payload after the message and
// JSON.parse it. Parsing the payload (rather than grepping the raw line) is what makes the tuple
// regexes work: JSON-unescaping turns `(\"0\", 111, ...)` into the plain-quoted Debug text the
// patterns expect.
//
// `preWallInventory` scores what the transport looked like *before* any burst ran; `probeSelection`
// scores what each burst actually did. Both are arm-agnostic by construction: the same reader runs
// against the patched and the behaviour-ablated binary, and the polarity question is answered across
// arms, never inside one leg.
//
// `node --test tests/interop/congestion-records.test.mjs` is the counter-example suite: it feeds
// each reader a log that must break exactly one gate clause. A scorer that cannot fail is not
// evidence.

import { readFileSync } from 'node:fs';

const INVENTORY_TUPLE = /\("(\d+)", (\d+), (\d+), \d+, (\d+), (\d+), \d+, (true|false), (true|false)\)/g;

// One entry per local send stream, in feedback.rs::inventory() tuple order:
// (mid, ssrc, rtx_ssrc, generation, packets_rtx, packets_padding, packets_primary, reported, output).
function streamsOf(text) {
  return [...String(text).matchAll(INVENTORY_TUPLE)].map(match => ({
    mid: match[1], ssrc: Number(match[2]), rtx: Number(match[3]),
    rtxPackets: Number(match[4]), padPackets: Number(match[5]),
    reported: match[6] === 'true', output: match[7] === 'true',
  }));
}

function payloadOf(line, key) {
  const at = line.indexOf('{');
  if (at < 0) return undefined;
  try {
    const payload = JSON.parse(line.slice(at));
    return Object.hasOwn(payload, key) ? payload : undefined;
  } catch {
    return undefined;
  }
}

// A shared log spans several rooms. A previous run can even reuse the same SSRC.
export function receiverSample(line, startedMs) {
  if (!/\sremote feedback sample\s+\{/.test(line)) return undefined;
  const atMs = Date.parse(line.split(/\s/, 1)[0]);
  if (!Number.isFinite(atMs) || !(atMs >= startedMs)) return undefined;
  const record = payloadOf(line, 'mode');
  if (record?.mode !== 'ReceiverEstimate') return undefined;
  return { atMs, record };
}

const ownerOf = value => /^Some\("(\d+)"\)$/.exec(String(value ?? ''))?.[1] ?? null;

// Every pre-probe `remote feedback sample` carries the accepted REMB owner m-line and one tuple per
// local send stream, so the competitor topology, the RTX negotiation and the marked owner are all
// fixed before the wall is scored. `live` = RTX negotiated and local output already observed;
// `reported` = an accepted REMB named the stream, which is a disclosed proxy for str0m's
// has_receiver_report() gate (Chrome lists only some of its streams in a REMB message, so `reported`
// is recorded but never required for admission).
export function preWallInventory(logPath, startedMs) {
  if (!logPath) return { error: 'no server log', qualifying: 0, markedOwners: 0, groups: [] };
  let text;
  try {
    text = readFileSync(logPath, 'utf8');
  } catch (error) {
    return { error: String(error), qualifying: 0, markedOwners: 0, groups: [] };
  }
  const groups = new Map();
  for (const line of text.split('\n')) {
    if (!line.includes('remote feedback sample')) continue;
    if (startedMs !== undefined && !(Date.parse(line.split(/\s/, 1)[0]) >= startedMs)) continue;
    const record = payloadOf(line, 'mode');
    if (!record) continue;
    const streams = streamsOf(record.streams);
    if (!streams.length) continue;
    groups.set(streams.map(stream => stream.ssrc).sort((a, b) => a - b).join(','),
      { streams, owner: ownerOf(record.remb_owner) });
  }
  const rows = [...groups.entries()].map(([signature, group]) => ({ ssrcs: signature, owner: group.owner,
    videoSenders: group.streams.filter(stream => stream.rtx > 0).map(stream => stream.mid),
    live: group.streams.filter(stream => stream.rtx > 0 && stream.output).map(stream => stream.mid),
    reported: group.streams.filter(stream => stream.rtx > 0 && stream.reported).map(stream => stream.mid) }));
  return { groups: rows,
    qualifying: rows.filter(row => row.owner !== null && row.live.length >= 2).length,
    markedOwners: rows.filter(row => row.owner !== null).length };
}

// The binding record states which owner m-line the request asked str0m to bind to; the execution
// record states which m-line the padding actually rode (PaddingObservation.mid). `probe_id` is
// per transport (Feedback::next_id), so probes are keyed by id plus the sender-SSRC signature.
export function probeSelection(logPath, startedMs) {
  if (!logPath) return { error: 'no server log', ...emptySelection() };
  let text;
  try {
    text = readFileSync(logPath, 'utf8');
  } catch (error) {
    return { error: String(error), ...emptySelection() };
  }
  return selectFromText(text, startedMs);
}

function emptySelection() {
  return { probes: [], requests: 0, executions: 0, discriminating: 0, discriminatingReported: 0,
    matches: 0, misbound: 0, audio: 0, unlisted: 0, unknown: 0, markedTransports: 0 };
}

export function selectFromText(text, startedMs) {
  const probes = new Map();
  for (const line of text.split('\n')) {
    const kind = line.includes('remote probe padding binding') ? 'binding'
      : line.includes('remote probe padding execution') ? 'execution' : null;
    if (!kind) continue;
    if (startedMs !== undefined && !(Date.parse(line.split(/\s/, 1)[0]) >= startedMs)) continue;
    const record = payloadOf(line, 'probe_id');
    if (!record) continue;
    const inventory = streamsOf(record.inventory);
    const signature = inventory.map(stream => stream.ssrc).sort((a, b) => a - b).join(',');
    const id = Number(record.probe_id);
    const key = `${id}|${signature}`;
    if (!probes.has(key)) {
      probes.set(key, { probe: id, transport: signature, requests: 0, executions: 0, bound: null,
        boundReported: false, videoMids: [], alternatives: [], discriminating: false,
        emittedMids: {}, matches: 0, misbound: 0, audio: 0, unknown: 0, unlisted: 0,
        maxSentPackets: 0, maxPadPackets: 0 });
    }
    const probe = probes.get(key);
    // A video sender the padding machinery could ride: RTX negotiated (structural, so known before
    // the wall) and locally output already.
    const videos = inventory.filter(stream => stream.rtx > 0 && stream.output)
      .map(stream => stream.mid)
      .sort((a, b) => Number(a) - Number(b));
    if (videos.join(',') !== probe.videoMids.join(',')) {
      probe.videoMids = videos;
      probe.alternatives = videos.filter(mid => mid !== probe.bound);
    }
    const emitted = ownerOf(record.emitted);
    const boundField = ownerOf(record.requested_bound ?? record.bound);
    if (boundField !== null && boundField !== probe.bound) {
      probe.bound = boundField;
      probe.alternatives = probe.videoMids.filter(mid => mid !== boundField);
    }
    if (boundField !== null && inventory.some(stream => stream.mid === boundField && stream.reported)) {
      probe.boundReported = true;
    }
    if (kind === 'binding') {
      probe.requests += 1;
    } else {
      probe.executions += 1;
      probe.maxSentPackets = Math.max(probe.maxSentPackets, Number(record.sent_packets ?? 0));
      probe.emittedMids[emitted ?? 'null'] = (probe.emittedMids[emitted ?? 'null'] ?? 0) + 1;
      const stream = inventory.find(entry => entry.mid === emitted);
      if (stream) probe.maxPadPackets = Math.max(probe.maxPadPackets, stream.padPackets);
      if (emitted === null) probe.unknown += 1;
      else if (!stream) probe.unlisted += 1;
      else if (stream.rtx === 0) probe.audio += 1;
      else if (probe.bound === emitted) probe.matches += 1;
      else if (probe.bound !== null) probe.misbound += 1;
    }
    probe.discriminating = probe.bound !== null && probe.alternatives.length >= 1;
  }
  const rows = [...probes.values()];
  const sum = field => rows.reduce((total, probe) => total + probe[field], 0);
  return { probes: rows, requests: sum('requests'), executions: sum('executions'),
    discriminating: rows.filter(probe => probe.discriminating).length,
    discriminatingReported: rows.filter(probe => probe.discriminating && probe.boundReported).length,
    matches: sum('matches'), misbound: sum('misbound'), audio: sum('audio'),
    unlisted: sum('unlisted'), unknown: sum('unknown'),
    markedTransports: [...new Set(rows.filter(probe => probe.bound).map(probe => probe.transport))].length };
}

// The per-leg admission check run.mjs applies on a CONGESTION_PROBE_GATE leg. Exported so the
// self-test can prove each clause can fail; the leg itself uses assert.ok on the same conditions.
export function probeGateFailures(selection) {
  const failures = [];
  if (selection.error !== undefined) return ['unreadable-log'];
  if (!(selection.requests >= 1)) failures.push('no-probe-request');
  if (selection.unlisted !== 0) failures.push('emitted-mid-not-in-inventory');
  if (selection.audio !== 0) failures.push('padding-rode-non-rtx-sender');
  if (!(selection.markedTransports >= 1)) failures.push('no-marked-owner');
  if (!(selection.discriminating >= 1)) failures.push('no-decidable-probe');
  return failures;
}

// `serverMarks` splits the two sources of truth: the named-track traffic is visible in either
// server's client reports, the REMB-owner/RTX inventory exists only in the Rust records. A Go leg
// therefore runs the same competitor stimulus and is judged on the client clauses, while a Rust leg
// must additionally show the marking before the wall.
export function competitorGateFailures(inventory, mainFrames, competitorFrames, limits, serverMarks = true) {
  const failures = [];
  if (!mainFrames.every(frames => frames >= limits.mainFrames)) failures.push('main-track-not-live');
  if (!competitorFrames.every(frames => (frames ?? 0) >= limits.competitorFrames)) failures.push('competitor-not-live');
  if (!serverMarks) return failures;
  if (inventory.error !== undefined) return failures.concat('unreadable-log');
  if (!(inventory.qualifying >= 1)) failures.push('no-qualifying-transport');
  return failures;
}
