// Falsifiability suite for the #432 selection readers. run.mjs scores real legs with these exact
// functions, so a reader that cannot report a wrong arm as wrong would silently make the whole
// patched-vs-ablated campaign vacuous. Every fixture line is written through the same envelope the
// server uses (`ts\tLEVEL\ttarget\tfile:line\tmessage\t{json}`, see the archived C110-b legs), with
// JSON.stringify doing the tuple-quote escaping - a hand-escaped fixture would not test the parser.
import test from 'node:test';
import assert from 'node:assert/strict';
import { writeFileSync, readFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { receiverSample, preWallInventory, probeSelection, selectFromText, probeGateFailures, competitorGateFailures } from './congestion-records.mjs';

// (mid, ssrc, rtx_ssrc, generation, packets_rtx, packets_padding, packets_primary, reported, output)
const stream = (mid, ssrc, rtx, rtxPackets, padPackets, primary, reported, output) =>
  `("${mid}", ${ssrc}, ${rtx}, 1, ${rtxPackets}, ${padPackets}, ${primary}, ${reported}, ${output})`;
const inventory = (...streams) => `[${streams.join(', ')}]`;
const some = mid => (mid === null ? 'None' : `Some("${mid}")`);
const line = (message, fields) =>
  `2026-11-29T11:32:10.599+0800\tDEBUG\tlivekit.rtc_media::feedback\tsrc/feedback.rs:306\t${message}\t${JSON.stringify(fields)}`;
const sample = (owner, streams) => line('remote feedback sample', { mode: 'ReceiverEstimate', receiver_estimate_bps: 1712680, remb_owner: some(owner), remb_ssrc: 2705551740, streams });
const binding = (probe, bound, streams) => line('remote probe padding binding', { probe_id: probe, bound: some(bound), owner_ssrc: 2705551740, burst_bytes: 1500, video_mids: ['0', '3'], inventory: streams });
const execution = (probe, bound, emitted, streams) => line('remote probe padding execution', {
  probe_id: probe, requested_bound: some(bound), observed_bound: some(bound), emitted: some(emitted),
  mode: 'Aggressive', sent_packets: 12, sent_protected_bytes: 4800, inventory: streams });

// Two RTX-negotiated video senders already outputting, plus the audio sender: the shape a competitor
// leg must show before the wall. mid 0 = audio (rtx 0), mid 3 = owner video, mid 4 = competitor video.
const BOTH = inventory(stream(0, 111, 0, 0, 0, 5, true, true), stream(3, 222, 333, 40, 0, 500, true, true), stream(4, 444, 555, 10, 0, 100, false, true));
const SINGLE = inventory(stream(0, 111, 0, 0, 0, 5, true, true), stream(3, 222, 333, 40, 0, 500, true, true));

function log(text) {
  const path = join(tmpdir(), `congestion-records-${Math.random().toString(36).slice(2)}.log`);
  writeFileSync(path, text);
  return path;
}

test('a real C110-b shaped line parses, and the pre-rebind six-field tuple is ignored rather than mis-scored', () => {
  const path = log(sample('3', BOTH) + '\n');
  const parsed = preWallInventory(path);
  assert.equal(parsed.error, undefined);
  assert.equal(parsed.qualifying, 1);
  assert.deepEqual(parsed.groups[0], { ssrcs: '111,222,444', owner: '3', videoSenders: ['3', '4'], live: ['3', '4'], reported: ['3'] });
  // The archived legs used a six-element tuple with Option rtx, which the nine-field reader must not
  // read as an inventory: an old log has to score as "no admission", never as a qualifying transport.
  const stale = '2026-11-29T11:32:10.599+0800\tDEBUG\tlivekit.rtc_media::feedback\tsrc/feedback.rs:306\tremote feedback sample\t'
    + '{"mode": "ReceiverEstimate", "receiver_estimate_bps": 1712680, "streams": "[(\\"0\\", 4253332652, None, 0, 0, 0), (\\"3\\", 2705551740, Some(568594595), 0, 0, 0)]"}';
  assert.deepEqual(preWallInventory(log(stale + '\n')), { groups: [], qualifying: 0, markedOwners: 0 });
});

test('an inventory marks the accepted-REMB owner and each live RTX-negotiated sender separately', () => {
  const noOwner = preWallInventory(log(sample(null, BOTH) + '\n'));
  assert.equal(noOwner.markedOwners, 0);
  assert.equal(noOwner.qualifying, 0);
  assert.deepEqual(noOwner.groups[0].live, ['3', '4']);
  // A competitor that has not started outputting yet leaves one live sender: not admissible.
  const oneLive = preWallInventory(log(sample('3', inventory(stream(0, 111, 0, 0, 0, 5, true, true),
    stream(3, 222, 333, 40, 0, 500, true, true), stream(4, 444, 555, 0, 0, 0, false, false))) + '\n'));
  assert.deepEqual(oneLive.groups[0].live, ['3']);
  assert.equal(oneLive.qualifying, 0);
});

test('the arm-agnostic gate passes on a followed binding and on an ignored one alike', () => {
  const followed = selectFromText([binding(7, '3', BOTH), execution(7, '3', '3', BOTH)].join('\n'));
  const ignored = selectFromText([binding(7, '3', BOTH), execution(7, '3', '4', BOTH)].join('\n'));
  assert.deepEqual(probeGateFailures(followed), []);
  assert.deepEqual(probeGateFailures(ignored), []);
  assert.equal(followed.discriminating, 1);
  assert.equal(ignored.discriminating, 1);
  // The polarity the campaign is actually about: identical gate, opposite counts.
  assert.deepEqual([followed.matches, followed.misbound], [1, 0]);
  assert.deepEqual([ignored.matches, ignored.misbound], [0, 1]);
});

test('swapping the arm labels in the fixture swaps the verdict, so classification is not constant', () => {
  const patched = [binding(1, '3', BOTH), execution(1, '3', '3', BOTH)];
  const ablated = [binding(1, '3', BOTH), execution(1, '3', '4', BOTH)];
  const swapped = selectFromText(ablated.join('\n'));
  const honest = selectFromText(patched.join('\n'));
  assert.equal(honest.matches > honest.misbound, true);
  assert.equal(swapped.matches > swapped.misbound, false);
  assert.deepEqual(swapped.probes[0].emittedMids, { 4: 1 });
  assert.deepEqual(honest.probes[0].emittedMids, { 3: 1 });
});

test('each gate clause has a log that breaks it', () => {
  const cases = [
    [[], ['no-probe-request', 'no-marked-owner', 'no-decidable-probe'], null],
    [[binding(1, '3', SINGLE), execution(1, '3', '3', SINGLE)], ['no-decidable-probe'], [1, 0, 0]],
    [[binding(1, null, BOTH), execution(1, null, '4', BOTH)], ['no-marked-owner', 'no-decidable-probe'], null],
    [[binding(1, '3', BOTH), execution(1, '3', '0', BOTH)], ['padding-rode-non-rtx-sender'], [0, 0, 1]],
    [[binding(1, '3', BOTH), execution(1, '3', '9', BOTH)], ['emitted-mid-not-in-inventory'], [0, 0, 0]],
  ];
  for (const [lines, failures, counts] of cases) {
    const selection = selectFromText(lines.join('\n'));
    assert.deepEqual(probeGateFailures(selection), failures, `case ${JSON.stringify(failures)} scored ${JSON.stringify(probeGateFailures(selection))}`);
    if (counts) assert.deepEqual([selection.matches, selection.misbound, selection.audio], counts);
  }
  assert.deepEqual(probeGateFailures({ error: 'no server log' }), ['unreadable-log']);
});

test('an unknown emitted m-line counts as unknown, never as audio or a match', () => {
  const selection = selectFromText([binding(1, '3', BOTH), execution(1, '3', null, BOTH)].join('\n'));
  assert.deepEqual([selection.unknown, selection.audio, selection.matches, selection.misbound, selection.unlisted], [1, 0, 0, 0, 0]);
  assert.equal(selection.executions, 1);
});

test('probes on different transports are keyed apart and summed together', () => {
  const other = inventory(stream(0, 911, 0, 0, 0, 5, true, true), stream(3, 922, 933, 40, 0, 500, true, true), stream(4, 944, 955, 10, 0, 100, true, true));
  const selection = selectFromText([binding(7, '3', BOTH), execution(7, '3', '3', BOTH), binding(7, '4', other), execution(7, '4', '3', other)].join('\n'));
  assert.deepEqual([selection.requests, selection.executions, selection.markedTransports, selection.discriminating], [2, 2, 2, 2]);
  assert.deepEqual([selection.matches, selection.misbound], [1, 1]);
  assert.deepEqual(selection.probes.map(probe => probe.transport), ['111,222,444', '911,922,944']);
});

test('a missing or unreadable server log cannot produce a passing gate', () => {
  for (const reader of [preWallInventory, probeSelection]) {
    assert.notEqual(reader(undefined).error, undefined);
    assert.notEqual(reader('/tmp/definitely-not-a-leg-log-9f3a2c.log').error, undefined);
  }
  assert.equal(preWallInventory(undefined).qualifying, 0);
  assert.deepEqual(probeGateFailures(probeSelection(undefined)), ['unreadable-log']);
});

test('competitor admission needs both named tracks live and a qualifying transport', () => {
  const limits = { mainFrames: 30, competitorFrames: 15 };
  const good = { groups: [], qualifying: 1, markedOwners: 1 };
  assert.deepEqual(competitorGateFailures(good, [31, 40], [16, 22], limits), []);
  assert.deepEqual(competitorGateFailures(good, [31, 12], [16, 22], limits), ['main-track-not-live']);
  assert.deepEqual(competitorGateFailures(good, [31, 40], [16, null], limits), ['competitor-not-live']);
  assert.deepEqual(competitorGateFailures(good, [31, 40], [16, 22, 5], limits), ['competitor-not-live']);
  assert.deepEqual(competitorGateFailures({ groups: [], qualifying: 0, markedOwners: 1 }, [31], [16], limits), ['no-qualifying-transport']);
  assert.deepEqual(competitorGateFailures({ error: 'no server log' }, [31], [16], limits), ['unreadable-log']);
});

test('a Go-shaped leg keeps the client clauses and drops only the Rust-only marking clause', () => {
  const limits = { mainFrames: 30, competitorFrames: 15 };
  const unmarked = { error: 'no server log', groups: [], qualifying: 0, markedOwners: 0 };
  // The same inventory and frames decide differently purely by the clause switch, so the flag is
  // discriminating rather than a second spelling of the same predicate.
  assert.deepEqual(competitorGateFailures(unmarked, [31], [16], limits, true), ['unreadable-log']);
  assert.deepEqual(competitorGateFailures(unmarked, [31], [16], limits, false), []);
  assert.deepEqual(competitorGateFailures(unmarked, [31, 40], [16, 22], limits, false), []);
  // Client-side failure still fails with the server clause off: the switch cannot whitelist a leg
  // where the competitor never actually started.
  assert.deepEqual(competitorGateFailures(unmarked, [31], [4, 16], limits, false), ['competitor-not-live']);
  assert.deepEqual(competitorGateFailures(unmarked, [31, 8], [16, 16], limits, false), ['main-track-not-live']);
  assert.deepEqual(competitorGateFailures(unmarked, [8], [4], limits, false), ['main-track-not-live', 'competitor-not-live']);
});

test('the reader tolerates the record shapes a real leg mixes into one file', () => {
  const path = log([
    sample('3', SINGLE),
    sample('3', BOTH),
    binding(3, '3', BOTH),
    'noise line that must not parse',
    execution(3, '3', '3', BOTH),
    execution(3, '3', '3', BOTH),
    line('remote feedback sample', { mode: 'SenderEstimate', streams: inventory(stream(0, 111, 0, 0, 0, 5, true, true)) }),
  ].join('\n') + '\n');
  const selection = probeSelection(path);
  assert.deepEqual([selection.requests, selection.executions, selection.matches, selection.discriminating, selection.probes[0].maxSentPackets], [1, 2, 2, 1, 12]);
  assert.equal(readFileSync(path, 'utf8').split('\n').length, 8);
});

test('receiver samples accept transport context and exclude previous rooms', () => {
  const atMs = Date.parse('2026-11-29T11:32:10.599+0800');
  const record = { transport: '2', mode: 'ReceiverEstimate', receiver_estimate_bps: 1712680 };
  const current = line('remote feedback sample', record);
  assert.deepEqual(receiverSample(current, atMs), { atMs, record });
  assert.equal(receiverSample(current, atMs + 1), undefined);
  assert.equal(receiverSample(current.slice(0, -1), atMs), undefined);
  assert.equal(receiverSample(current.replace('ReceiverEstimate', 'Other'), atMs), undefined);
  assert.equal(receiverSample(sample('3', '[]'), atMs).record.receiver_estimate_bps, 1712680);
});

test('previous transport inventory and probe bindings cannot qualify a new room', () => {
  const atMs = Date.parse('2026-11-29T11:32:10.599+0800');
  const path = log([sample('3', BOTH), binding(7, '3', BOTH), execution(7, '3', '3', BOTH)]
    .map(row => row.replace('{', '{"transport":"2",')).join('\n'));
  assert.equal(preWallInventory(path, atMs).qualifying, 1);
  assert.equal(probeSelection(path, atMs).matches, 1);
  assert.equal(preWallInventory(path, atMs + 1).qualifying, 0);
  assert.equal(probeSelection(path, atMs + 1).matches, 0);
});
