// Offline-path tests with synthetic dish responses (the real dish can't be taken offline on demand).
const test = require('node:test');
const assert = require('node:assert');
const { parseStatus, parseHistory, newSamples } = require('../lib/dish');

const varint = (n) => { n = BigInt(n); const o = []; while (n > 0x7fn) { o.push(Number(n & 0x7fn) | 0x80); n >>= 7n; } o.push(Number(n)); return Buffer.from(o); };
const tag = (f, w) => varint((f << 3) | w);
const vfield = (f, n) => Buffer.concat([tag(f, 0), varint(n)]);
const lfield = (f, b) => Buffer.concat([tag(f, 2), varint(b.length), b]);
const ffield = (f, x) => { const b = Buffer.alloc(4); b.writeFloatLE(x); return Buffer.concat([tag(f, 5), b]); };
const floats = (f, a) => { const b = Buffer.alloc(a.length * 4); a.forEach((x, i) => b.writeFloatLE(x, i * 4)); return lfield(f, b); };
const GPS_EPOCH_MS = 315964800000 - 18000;

test('status with an outage (BOOTING) and alerts', () => {
  const startMs = Date.parse('2026-11-24T11:07:21Z');
  const outage = Buffer.concat([vfield(1, 1), vfield(2, BigInt(startMs - GPS_EPOCH_MS) * 1000000n), vfield(3, 42n * 1000000000n), vfield(4, 0)]);
  const alerts = Buffer.concat([vfield(3, 1), vfield(8, 1), vfield(42, 1), vfield(6, 0)]);
  const status = Buffer.concat([
    lfield(1, Buffer.concat([lfield(2, Buffer.from('rev3_proto2')), lfield(3, Buffer.from('2026.11.18'))])),
    lfield(2, vfield(1, 12)), lfield(1005, alerts), lfield(1014, outage), ffield(1009, 33.5),
  ]);
  const s = parseStatus(new Map([[2004, [{ wire: 2, value: status }]]]));
  assert.strictEqual(s.hardware, 'rev3_proto2');
  assert.strictEqual(s.uptime, 12);
  assert.deepStrictEqual(s.alerts, ['alert42', 'installPending', 'thermalThrottle']);
  assert.strictEqual(s.outage.cause, 'BOOTING');
  assert.strictEqual(s.outage.duration, 42);
  assert.strictEqual(s.outage.start.toISOString(), '2026-11-24T11:07:21.000Z');
  assert.strictEqual(s.pingDropRate, 0);
  assert.ok(Math.abs(s.latency - 33.5) < 1e-6);
});

test('unknown outage cause is reported by number', () => {
  const status = lfield(1014, vfield(1, 14));
  const s = parseStatus(new Map([[2004, [{ wire: 2, value: status }]]]));
  assert.strictEqual(s.outage.cause, 'CAUSE_14');
});

test('history ring buffer and outages', () => {
  const outage = Buffer.concat([vfield(1, 6), vfield(2, 1000n), vfield(3, 3n * 1000000000n), vfield(4, 1)]);
  const hist = Buffer.concat([vfield(1, 10), floats(1001, [0, 1, 0, 0.5]), floats(1002, [20, 30, 40, 50]), lfield(1009, outage)]);
  const h = parseHistory(new Map([[2006, [{ wire: 2, value: hist }]]]));
  assert.strictEqual(h.current, 10);
  assert.strictEqual(h.outages[0].cause, 'OBSTRUCTED');
  assert.strictEqual(h.outages[0].didSwitch, true);
  // current=10, buffer of 4 → index of next write is 10%4=2; the 2 newest samples are slots 0,1
  assert.deepStrictEqual(newSamples(h.latency, 10, 8), [20, 30]);
  assert.deepStrictEqual(newSamples(h.latency, 10, undefined), [40, 50, 20, 30]);
  assert.deepStrictEqual(newSamples(h.latency, 10, 0), [40, 50, 20, 30]);
});
