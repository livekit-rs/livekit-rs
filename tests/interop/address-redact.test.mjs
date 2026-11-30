import test from 'node:test';
import assert from 'node:assert/strict';
import { normalizer } from './normalize.mjs';
import { redactAddresses, redactAddressesDeep, PRIVATE_PLACEHOLDER, PUBLIC_PLACEHOLDER } from './address-redact.mjs';

test('a private address moves to TEST-NET-2 and a routable one to TEST-NET-1, last octet kept', () => {
  assert.equal(redactAddresses('10.219.4.7 172.16.0.9 172.31.255.1 192.168.1.5'),
    '198.51.100.7 198.51.100.9 198.51.100.1 198.51.100.5');
  assert.equal(redactAddresses('140.82.113.21 8.8.4.4'), '192.0.2.21 192.0.2.4');
  assert.equal(redactAddresses('172.32.0.3'), PUBLIC_PLACEHOLDER + '3');
  assert.notEqual(PRIVATE_PLACEHOLDER, PUBLIC_PLACEHOLDER, 'the two classes must stay tellable apart');
});

test('reserved space is left alone so the rule is idempotent over its own output', () => {
  const kept = ['127.0.0.1', '0.0.0.0', '255.255.255.255', '169.254.5.6', '224.0.0.251',
    '239.255.255.255', '192.0.2.21', '198.51.100.7', '203.0.113.4', '198.18.0.1', '198.19.255.254'];
  for (const quad of kept) {
    assert.equal(redactAddresses(`listen on ${quad}:${8000 + kept.indexOf(quad)}`), `listen on ${quad}:${8000 + kept.indexOf(quad)}`, quad);
  }
  for (const once of ['10.0.0.1', '140.82.113.21']) {
    const onceRedacted = redactAddresses(once);
    assert.equal(redactAddresses(onceRedacted), onceRedacted, once);
  }
});

test('a digit run that is not exactly four valid octets is not rewritten', () => {
  assert.equal(redactAddresses('10.219.300.1 1.2.3.4.5.6 1.2.3'), '10.219.300.1 1.2.3.4.5.6 1.2.3');
  assert.equal(redactAddresses('255.256.1.1 999.1.1.1'), '255.256.1.1 999.1.1.1');
});

test('a four-octet version string is redacted, which is the documented collision', () => {
  // The rule cannot tell 120.0.0.0 in a user agent from an address, so it redacts. Pinned as an
  // assertion: if this ever stops holding, the collision was resolved and this note must change.
  assert.equal(redactAddresses('Chrome/120.0.0.0 Safari/537.36'), 'Chrome/' + PUBLIC_PLACEHOLDER + '0 Safari/537.36');
  assert.equal(redactAddresses('str0m 1.13.10.2'), 'str0m ' + PUBLIC_PLACEHOLDER + '2');
});

test('the normalizer scrubs a candidate carried as an embedded JSON string', () => {
  const normalize = normalizer();
  const init = JSON.stringify({
    candidate: 'candidate:ffffff6458bbcdb2d190277e 1 udp 1694498815 140.82.113.21 51576 typ srflx raddr 10.219.4.7 rport 51576',
    sdpMid: '0', sdpMLineIndex: 0,
  });
  const encoded = JSON.stringify(normalize({ candidateInit: init, ip: '140.82.113.21' }));
  for (const secret of ['140.82.113.21', '10.219.4.7']) assert.ok(!encoded.includes(secret), secret);
  assert.ok(encoded.includes(PUBLIC_PLACEHOLDER + '21'), encoded);
  assert.ok(encoded.includes(PRIVATE_PLACEHOLDER + '7'), encoded);
  assert.ok(encoded.includes('typ srflx') && encoded.includes('51576'), 'the discriminating fields survive');
});

test('the class rule is an added pass, not a replacement of the structural rules', () => {
  const normalize = normalizer();
  const sdp = 'v=0\r\no=- 123 4 IN IP4 140.82.113.21\r\nc=IN IP4 140.82.113.21\r\n'
    + 'a=ice-ufrag:private\r\na=ice-pwd:password\r\na=fingerprint:sha-256 11:22\r\n'
    + 'a=candidate:123 1 udp 1234 140.82.113.21 12345 typ host raddr 10.219.4.7 rport 23456 ufrag private\r\n'
    + 'm=audio 9 UDP/TLS/RTP/SAVPF 111\r\n';
  const out = normalize({ sdp, ufragPair: ['private', 'private'], sid: 'PA_example' });
  assert.equal(normalize('PA_example'), out.sid, 'identifier folding still runs');
  for (const secret of ['140.82.113.21', '10.219.4.7', '12345', 'private', 'password', '11:22']) {
    assert.ok(!out.sdp.includes(secret), secret);
  }
  for (const kept of ['<foundation>', '<address>', '<port>', '<redacted>', '<fingerprint>', 'typ host', 'm=audio']) {
    assert.ok(out.sdp.includes(kept), kept);
  }
  assert.equal(out.ufragPair[0], out.ufragPair[1]);
});

test('a whole receipt redacts at depth, with keys and non-strings untouched', () => {
  const receipt = { console_lines: ['ice candidate 140.82.113.21 51576', { raddr: '10.219.4.7' }],
    browser: { static_origin: 'http://127.0.0.1:41234' }, attempts: 3, timed_out: false, error: null };
  const out = redactAddressesDeep(receipt);
  const encoded = JSON.stringify(out);
  assert.ok(!encoded.includes('140.82.113.21') && !encoded.includes('10.219.4.7'), encoded);
  assert.equal(out.console_lines[1].raddr, PRIVATE_PLACEHOLDER + '7');
  assert.equal(out.browser.static_origin, 'http://127.0.0.1:41234', 'loopback is the fixture origin, not a leak');
  assert.deepEqual([out.attempts, out.timed_out, out.error], [3, false, null]);
  assert.deepEqual(Object.keys(out), Object.keys(receipt), 'the shape must survive');
});
