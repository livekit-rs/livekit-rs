import test from 'node:test';
import assert from 'node:assert/strict';
import dgram from 'node:dgram';
import { TokenBucket, TurnUdpProxy } from './network-proxy.mjs';

test('bottleneck applies wire-byte budget and cannot accumulate an unlimited burst', () => {
  const bucket = new TokenBucket(8000, 0, 1000);
  assert.equal(bucket.take(1000, 0), true);
  assert.equal(bucket.take(1, 0), false);
  assert.equal(bucket.take(500, 500), true);
  assert.equal(bucket.take(1001, 100000), false);
  assert.equal(bucket.take(1000, 100000), true);
});
test('rate changes settle old capacity before applying the new rate', () => {
  const bucket = new TokenBucket(8000, 0, 1000);
  bucket.take(1000, 0); bucket.setRate(800, 100);
  assert.equal(bucket.take(200, 1100), true);
  assert.equal(bucket.take(1, 1100), false);
});
test('UDP proxy preserves payloads and releases sockets at shutdown', async () => {
  const server = dgram.createSocket('udp4'), client = dgram.createSocket('udp4');
  await new Promise(resolve => server.bind(0, '127.0.0.1', resolve));
  server.on('message', (bytes, peer) => server.send(bytes, peer.port, peer.address));
  const proxy = await new TurnUdpProxy({ upstreamPort: server.address().port }).start();
  try {
    const response = new Promise((resolve, reject) => {
      const timer = setTimeout(() => reject(new Error('proxy echo timed out')), 2000);
      client.once('message', bytes => { clearTimeout(timer); resolve(bytes); });
    });
    const packet = Buffer.from([0x40, 0x01, 0x00, 0x04, 0x12, 0x34, 0x56, 0x78]);
    client.send(packet, proxy.port, '127.0.0.1');
    assert.deepEqual(await response, packet);
    assert.equal(proxy.stats().forwardedPackets, 1);
    assert.equal(proxy.stats().perClient[0].forwardedPackets, 1);
    assert.equal(proxy.stats().perClient[0].expiredPackets, 0);
    assert.ok(proxy.stats().flushTiming.calls >= 1);
    assert.ok(Number.isFinite(proxy.stats().perClient[0].maxQueueAgeMs));
  } finally {
    await proxy.close(); client.close(); server.close();
  }
});

test('the reverse leg forwards on arrival until an uplink rate is asked for, then meters and drops', async () => {
  const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));
  const server = dgram.createSocket('udp4');
  const counted = { up: 0 };
  server.on('message', bytes => { if (bytes[0] === 0x55) counted.up++; });
  await new Promise(resolve => server.bind(0, '127.0.0.1', resolve));
  const proxy = await new TurnUdpProxy({ upstreamPort: server.address().port, maxQueueMs: 20 }).start();
  const client = dgram.createSocket('udp4');
  await new Promise(resolve => client.bind(0, '127.0.0.1', resolve));
  const burst = () => { for (let i = 0; i < 40; i++) client.send(Buffer.alloc(1000, 0x55), proxy.port, '127.0.0.1'); };
  try {
    burst();
    await sleep(150);
    assert.equal(counted.up, 40, 'an unrequested uplink must stay unthrottled');
    assert.equal(proxy.stats().perClient[0].upEnabled, false);
    assert.equal(proxy.stats().upForwardedPackets, 40);
    assert.equal(proxy.stats().bpsPerClient, 4000000, 'the reverse setting must not touch the downlink rate');

    counted.up = 0;
    proxy.setBandwidth(8000, { direction: 'up' });
    assert.equal(proxy.stats().perClient[0].upEnabled, true);
    burst();
    await sleep(200);
    // 8 kbps with a 4500-byte burst serves ~5kB of the 40kB offered in this window.
    assert.ok(counted.up > 0 && counted.up <= 8, `uplink metering leaked: ${counted.up} of 40 forwarded`);
    const up = proxy.stats().perClient[0].up;
    assert.ok(up.expiredPackets >= 1, 'the queue bound has to drop, not silently absorb');
    assert.ok(up.tokenBlockedFlushes >= 1);
    assert.ok(up.maxQueuedBytes > 0);
    assert.equal(proxy.stats().upForwardedPackets, 40 + counted.up, 'the aggregate must equal what the upstream counted');
  } finally {
    await proxy.close(); client.close(); server.close();
  }
});

test('controlled scheduler exposes the exact throughput lost beyond the finite burst window', () => {
  const saturate = intervalMs => {
    const bucket = new TokenBucket(4000000, 0);
    // Remove the initial burst so this measures sustained service only.
    assert.equal(bucket.take(4500, 0), true);
    let forwarded = 0;
    for (let now = intervalMs; now <= 1000; now += intervalMs) {
      while (bucket.take(1000, now)) forwarded += 1000;
    }
    return { forwarded, discarded: bucket.discardedRefillBytes };
  };
  assert.deepEqual(saturate(5), { forwarded: 500000, discarded: 0 });
  assert.deepEqual(saturate(10), { forwarded: 400000, discarded: 99500 });
  assert.deepEqual(saturate(20), { forwarded: 200000, discarded: 299500 });
  // This is diagnostic evidence, not a justification for enlarging the burst
  // or accepting a weaker capacity/decoded-media test.
});
