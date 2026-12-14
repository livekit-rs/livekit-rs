/** What a live subscriber is actually told about the participant beside it.
 *
 * One raw authenticated `/rtc` signaling join (no SDK, no media, no browser) plays the part of a
 * subscriber that is only watching. A second raw join carries a token whose grant names kind details
 * (`kindDetails`, the claim behind `ParticipantInfo.kind_details`, field 18). Then ordinary public
 * calls mutate that second participant, and the witness records, for every surface a consumer can
 * read, whether field 18 arrived and with which values:
 *
 *   self-join            the joined participant's own `JoinResponse.participant`
 *   watcher-join-list    the same row inside the watching subscriber's `JoinResponse.other_participants`
 *   participant-update   every `SignalResponse.update` naming that identity, however it arrived
 *   update-reply         the `RoomService.UpdateParticipant` reply body (public Twirp JSON)
 *   get-reply / list-row `RoomService.GetParticipant` and `ListParticipants` read-backs
 *
 * `run-owned.py` mints the tokens and files the rows; this script only asks and records. It never
 * decides whether an answer is right: the comparison happens between two engines over the same calls,
 * so a figure that differs is a finding and a figure that matches is not proof of a broken probe -
 * the `update_landed` fact below is what separates those two readings.
 */
import assert from 'node:assert/strict';
import {fields} from '../signed-name-limits/raw-protocol.mjs';

const http = process.env.LIVEKIT_URL;
const room = process.env.SUB_ROOM;
const subject = process.env.SUB_SUBJECT_IDENTITY;
const watcher = process.env.SUB_WATCHER_IDENTITY;
const claim = JSON.parse(process.env.SUB_KIND_DETAILS);
const tokens = {admin: process.env.SUB_ADMIN_TOKEN, subject: process.env.SUB_SUBJECT_TOKEN,
                watcher: process.env.SUB_WATCHER_TOKEN};
assert.ok(http && room && subject && watcher, 'LIVEKIT_URL, SUB_ROOM and both identities required');
assert.ok(tokens.admin && tokens.subject && tokens.watcher, 'three minted tokens required');
assert.ok(Array.isArray(claim) && claim.length, 'SUB_KIND_DETAILS must be the minted claim list');
const ws = http.replace(/^http/, 'ws');
const emit = (o) => process.stdout.write(JSON.stringify(o) + '\n');
// The enum's own names, filed so the receipt reads as something other than bare integers. The graded
// figure is the integers: a name table here could not show an engine sending the wrong value.
const KIND_NAMES = {0: 'CLOUD_AGENT', 1: 'FORWARDED', 2: 'CONNECTOR_WHATSAPP', 3: 'CONNECTOR_TWILIO',
                    4: 'BRIDGE_RTSP', 5: 'SIMULATION'};
// sid, joined_at, version and joined_at_ms are per-run numbers a leg cannot file as a comparison;
// every other ParticipantInfo field number is either a constant this leg chose or a figure the
// engine owns. (livekit_models.proto:172-203)
const VOLATILE_NUMS = new Set([1, 6, 10, 17]);
// The mutation this leg asks for. Both are constants, so a frame carrying them proves the accepted
// path ran rather than that a connection happened to announce something.
const METADATA = 'sub-kind-details';
const NAME = 'renamed-by-update-participant';
const JOIN_BOUND_MS = 12000, SETTLE_BOUND_MS = 8000;

const text = (bytes) => new TextDecoder('utf-8', {fatal: true}).decode(bytes);

// `repeated KindDetail` is packed on both engines and unpacked on neither, but a port that changed the
// packing is exactly what this witness should report rather than mis-read, so both wire shapes decode
// and the occurrence count is filed next to the values.
function varints(f) {
  if (f.wire === 0) return [Number(BigInt.asIntN(32, f.value))];
  assert.equal(f.wire, 2, 'kind_details wire kind');
  const out = [], b = f.payload;
  for (let i = 0; i < b.length;) {
    let v = 0n, s = 0n;
    for (;;) {
      assert.ok(i < b.length, 'truncated packed varint');
      const c = b[i++];
      v |= BigInt(c & 127) << s;
      s += 7n;
      if (!(c & 128)) break;
      assert.ok(s <= 64n, 'packed varint overlong');
    }
    out.push(Number(BigInt.asIntN(32, v)));
  }
  return out;
}

function readInfo(bytes) {
  const info = {nums: new Set(), identity: null, metadata: null, name: null, details: [], rows: 0};
  for (const f of fields(bytes)) {
    info.nums.add(f.number);
    if (f.number === 18) {
      info.details.push(...varints(f));
      info.rows++;
    } else if (f.number === 2) info.identity = text(f.payload);
    else if (f.number === 5) info.metadata = text(f.payload);
    else if (f.number === 9) info.name = text(f.payload);
  }
  return info;
}

// A row that carried no field 18 at all reads `absent` rather than the empty list, because "the engine
// sent an empty repeated field" and "the engine sent nothing" are different claims about the wire.
const detailList = (info) => (info.rows ? info.details.join(',') : 'absent');
const numberSet = (info) => [...info.nums].filter((n) => !VOLATILE_NUMS.has(n)).sort((a, b) => a - b);
const names = (list) => list.map((n) => KIND_NAMES[n] ?? `UNKNOWN_${n}`).join(',');

function connect(token, label) {
  const ep = new URL(ws + '/rtc');
  ep.searchParams.set('access_token', token);
  ep.searchParams.set('protocol', '17');
  ep.searchParams.set('sdk', 'js');
  ep.searchParams.set('version', '0.0.0-parity-probe');
  const sock = new WebSocket(ep);
  sock.binaryType = 'arraybuffer';
  const peer = {label, joined: false, self: null, others: [], updates: [], parse_errors: 0,
                transport_error: false, close_code: null, close_clean: null, messages: 0};
  const waiting = [];
  const wake = () => waiting.splice(0).forEach((w) => w());
  sock.addEventListener('message', (ev) => {
    peer.messages++;
    let top;
    try {
      top = fields(Buffer.from(ev.data));
    } catch {
      peer.parse_errors++;
      return;
    }
    try {
      for (const f of top) {
        if (f.wire !== 2) continue;
        if (f.number === 1) {
          for (const g of fields(f.payload)) {
            if (g.wire !== 2) continue;
            if (g.number === 2) peer.self = readInfo(g.payload);
            else if (g.number === 3) peer.others.push(readInfo(g.payload));
          }
          peer.joined = true;
        } else if (f.number === 5) {
          for (const g of fields(f.payload)) {
            if (g.wire === 2 && g.number === 1) peer.updates.push(readInfo(g.payload));
          }
        }
      }
    } catch {
      peer.parse_errors++;
    }
    wake();
  });
  sock.addEventListener('error', () => { peer.transport_error = true; wake(); });
  sock.addEventListener('close', (ev) => {
    peer.close_code = ev.code; peer.close_clean = ev.wasClean; wake();
  });
  // Wait on the join frame, not on the socket opening. Both engines insert the participant and build
  // its `JoinResponse` inside the same room lock (livekit-stable `room.go:492` then `:506`; livekit-rs
  // `join.rs:194` then `:221`), so a subject whose own join has arrived is in the room when the watcher
  // asks. A watcher that connected at the moment its socket opened instead raced that insert and
  // listed nobody -- which would have read as a port difference rather than as the harness being early.
  peer.waitJoined = () => peer.waitFor((p) => p.joined || p.close_code !== null || p.transport_error,
                                       JOIN_BOUND_MS);
  // Wait on a fact rather than on a frame count: the two engines announce the same mutation in
  // different numbers of frames, and a leg that graded the count would be measuring scheduling.
  peer.waitFor = (pred, bound) => new Promise((res) => {
    if (pred(peer)) return res(true);
    const timer = setTimeout(() => res(pred(peer)), bound);
    waiting.push(() => {
      if (!pred(peer)) return;
      clearTimeout(timer);
      res(true);
    });
  });
  peer.close = () => new Promise((res) => {
    if (sock.readyState >= 2) return res();
    sock.addEventListener('close', res);
    try { sock.close(); } catch { res(); }
  });
  return peer;
}

async function twirp(service, method, body) {
  const r = await fetch(`${http}/twirp/livekit.${service}/${method}`, {
    method: 'POST',
    headers: {authorization: `Bearer ${tokens.admin}`, 'content-type': 'application/json'},
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(20000),
  });
  const raw = await r.text();
  let value;
  try { value = JSON.parse(raw); } catch { value = raw.slice(0, 300); }
  return {status: r.status, body: value};
}

// protojson may spell a key by its proto name or its camel name, and both at once is itself a
// divergence worth refusing rather than silently preferring one.
function jsonList(body, name) {
  const keys = Object.keys(body || {}).filter((k) => k.replace(/_(.)/g, (m, c) => c.toUpperCase())
      === name);
  assert.ok(keys.length <= 1, `duplicate ${name} spellings: ${keys.join(',')}`);
  const value = keys.length ? body[keys[0]] : undefined;
  if (value === undefined || value === null) return 'absent';
  assert.ok(Array.isArray(value), `${name} is not a list in the reply`);
  return value.map((v) => (typeof v === 'number' ? v
      : Object.keys(KIND_NAMES).find((k) => KIND_NAMES[k] === v) ?? `UNKNOWN_${v}`)).join(',');
}

const report = {status: 'RUNNING', claim, surfaces: {}, facts: {}, detail: {}};
const calls = [];
async function call(label, service, method, body) {
  const one = await twirp(service, method, body);
  calls.push([label, one]);
  return one.body;
}
const created = await call('CreateRoom', 'RoomService', 'CreateRoom',
                           {name: room, empty_timeout: 120});
report.detail.create_room = created && typeof created === 'object' ? Object.keys(created).sort() : null;

const subjectPeer = connect(tokens.subject, 'subject');
await subjectPeer.waitJoined();
// The watcher joins second so its own `JoinResponse` has somebody to list. If it listed nobody, every
// surface below would read `absent` for the reason that no subscriber was in the room to be told.
const watcherPeer = connect(tokens.watcher, 'watcher');
await watcherPeer.waitJoined();
const listed = watcherPeer.others.find((i) => i.identity === subject) || null;

await call('UpdateParticipant-both', 'RoomService', 'UpdateParticipant',
           {room, identity: subject, metadata: METADATA, name: NAME});
await watcherPeer.waitFor((p) => p.updates.some((u) => u.identity === subject
    && u.metadata === METADATA), SETTLE_BOUND_MS);
// The same values again. The write being asked for is the write the server already holds, so any
// announcement after this call belongs to the first one; how many frames an idempotent call produces
// is a scheduling figure on either engine, while whether the metadata survived is not.
const before = watcherPeer.updates.length;
await call('UpdateParticipant-repeat', 'RoomService', 'UpdateParticipant',
           {room, identity: subject, metadata: METADATA, name: NAME});
await new Promise((r) => setTimeout(r, 1500));
report.detail.repeat_announcements = watcherPeer.updates.length - before;
await call('UpdateParticipant-name-only', 'RoomService', 'UpdateParticipant',
           {room, identity: subject, name: `${NAME}-2`});
await watcherPeer.waitFor((p) => p.updates.some((u) => u.identity === subject
    && u.name === `${NAME}-2`), SETTLE_BOUND_MS);
const got = await call('GetParticipant', 'RoomService', 'GetParticipant', {room, identity: subject});
const listedNow = await call('ListParticipants', 'RoomService', 'ListParticipants', {room});

const mine = watcherPeer.updates.filter((u) => u.identity === subject);
function surface(name, infos) {
  const rows = infos.filter(Boolean);
  report.surfaces[name] = {rows: rows.length,
                           kind_details: rows.length ? [...new Set(rows.map(detailList))].sort() : [],
                           nums: [...new Set(rows.flatMap(numberSet))].sort((a, b) => a - b)};
}
surface('self-join', [subjectPeer.self]);
surface('watcher-join-list', listed ? [listed] : []);
surface('participant-update', mine);
const reply = calls.find((c) => c[0] === 'UpdateParticipant-both')[1].body;
// The JSON surfaces carry no field numbers, so their row inventory is filed in `detail` and only the
// kind-details figure is graded. `sid`/`joinedAt`/`version`/`tracks` are per-run media and clock data.
const keys = (body) => Object.keys(body || {})
    .filter((k) => !/^(sid|joinedAt|joined_at|version|tracks|state)$/i.test(k)).sort();
const rowOf = (body) => ((body || {}).participants || []).find((r) => r.identity === subject) || null;
report.surfaces['update-reply'] = {rows: reply && typeof reply === 'object' ? 1 : 0,
                                   kind_details: [jsonList(reply, 'kindDetails')], nums: []};
report.surfaces['get-reply'] = {rows: got && typeof got === 'object' ? 1 : 0,
                                kind_details: [jsonList(got, 'kindDetails')], nums: []};
const listRow = rowOf(listedNow);
report.surfaces['list-row'] = listRow ? {rows: 1, kind_details: [jsonList(listRow, 'kindDetails')],
                                         nums: []}
                                       : {rows: 0, kind_details: ['no-row'], nums: []};
report.detail.reply_keys = keys(reply);
report.detail.get_keys = keys(got);
report.detail.list_keys = listRow ? keys(listRow) : [];
report.detail.names = {last_wire_row: names(mine.length ? mine[mine.length - 1].details : [])};
// Who the watcher was told was in the room beside it. `rows: 0` above is only explainable with this.
report.detail.watcher_others = watcherPeer.others.map((o) => o.identity);
report.facts = {
  subject_joined: subjectPeer.joined, watcher_joined: watcherPeer.joined,
  // The accepted path ran if the subscriber was told the new metadata. Without this, every `absent`
  // above would be equally consistent with "nothing was ever announced".
  update_landed: mine.some((u) => u.metadata === METADATA),
  name_landed: mine.some((u) => u.name === `${NAME}-2`),
  parse_errors: watcherPeer.parse_errors + subjectPeer.parse_errors,
  watcher_messages: watcherPeer.messages,
  update_rows: mine.length,
  update_details: [...new Set(mine.map(detailList))].sort(),
};
report.detail.calls = calls.map(([label, c]) => [label, c.status]);
report.status = subjectPeer.joined && watcherPeer.joined ? 'OBSERVED' : 'NO_JOIN';
for (const p of [subjectPeer, watcherPeer]) {
  await p.close();
  report.detail[p.label] = {close_code: p.close_code, close_clean: p.close_clean,
                            transport_error: p.transport_error, messages: p.messages};
}
emit({phase: 'report', ...report});
process.exit(0);
