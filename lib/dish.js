/*
 * Copyright 2026 Tony Bentley
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

// Minimal Starlink dish client: gRPC-web over plain HTTP (port 9201) with a tiny protobuf
// codec, using only Node built-ins. Replaces @grpc/grpc-js + bundled .proto files, which go
// stale as the dish firmware adds fields. Unknown fields are ignored; unknown enum/alert
// numbers are reported by number instead of being dropped.
//
// Field numbers: SpaceX.API.Device (device.proto / dish.proto), plus the newer firmware fields
// noted below (history outages 1009, power_in 1010, extra alerts), verified against a live dish.

const DEFAULT_URL = 'http://192.168.100.1:9201/SpaceX.API.Device.Device/Handle';

const REQ = { getStatus: 1004, getHistory: 1007, getLocation: 1017, dishStow: 2002 };
const RESP = { getStatus: 2004, getHistory: 2006, getLocation: 1017, dishStow: 2002 };

const OUTAGE_CAUSES = ['UNKNOWN', 'BOOTING', 'STOWED', 'THERMAL_SHUTDOWN', 'NO_SCHEDULE',
  'NO_SATS', 'OBSTRUCTED', 'NO_DOWNLINK', 'NO_PINGS', 'ACTUATOR_ACTIVITY', 'CABLE_TEST',
  'SLEEPING'];

const ALERTS = {
  1: 'motorsStuck', 2: 'thermalShutdown', 3: 'thermalThrottle', 4: 'unexpectedLocation',
  5: 'mastNotNearVertical', 6: 'slowEthernetSpeeds', 7: 'roaming', 8: 'installPending',
  9: 'isHeating', 10: 'powerSupplyThermalThrottle', 11: 'isPowerSaveIdle',
};

// GPS epoch (1980-01-06) in Unix ms, minus the 18 leap seconds since then.
const GPS_EPOCH_MS = 315964800000 - 18000;

// ---- protobuf ----------------------------------------------------------------------------

function readVarint(buf, pos) {
  let result = 0n;
  let shift = 0n;
  for (;;) {
    if (pos >= buf.length) throw new Error('truncated varint');
    const b = buf[pos++];
    result |= BigInt(b & 0x7f) << shift;
    if (b < 0x80) return [result, pos];
    shift += 7n;
  }
}

// Returns Map<fieldNumber, Array<{wire, value}>>; value is BigInt (varint), Buffer (len),
// or Buffer of 4/8 bytes (fixed32/fixed64).
function decode(buf) {
  const fields = new Map();
  let pos = 0;
  while (pos < buf.length) {
    let key;
    [key, pos] = readVarint(buf, pos);
    const field = Number(key >> 3n);
    const wire = Number(key & 7n);
    let value;
    if (wire === 0) {
      [value, pos] = readVarint(buf, pos);
    } else if (wire === 1) {
      value = buf.subarray(pos, pos + 8); pos += 8;
    } else if (wire === 2) {
      let len;
      [len, pos] = readVarint(buf, pos);
      value = buf.subarray(pos, pos + Number(len)); pos += Number(len);
    } else if (wire === 5) {
      value = buf.subarray(pos, pos + 4); pos += 4;
    } else {
      throw new Error(`unsupported wire type ${wire}`);
    }
    if (!fields.has(field)) fields.set(field, []);
    fields.get(field).push({ wire, value });
  }
  return fields;
}

const first = (f, n) => (f.get(n) || [])[0];
const msg = (f, n) => { const e = first(f, n); return e && e.wire === 2 ? decode(e.value) : null; };
const str = (f, n) => { const e = first(f, n); return e && e.wire === 2 ? e.value.toString('utf8') : undefined; };
const num = (f, n) => { const e = first(f, n); return e && e.wire === 0 ? Number(e.value) : undefined; };
const sint = (f, n) => { const e = first(f, n); return e && e.wire === 0 ? Number(BigInt.asIntN(64, e.value)) : undefined; };
const bool = (f, n) => num(f, n) === 1;
const f32 = (f, n) => { const e = first(f, n); return e && e.wire === 5 ? e.value.readFloatLE(0) : undefined; };
const f64 = (f, n) => { const e = first(f, n); return e && e.wire === 1 ? e.value.readDoubleLE(0) : undefined; };

function packedFloats(f, n) {
  const out = [];
  for (const e of f.get(n) || []) {
    if (e.wire === 2) for (let i = 0; i + 4 <= e.value.length; i += 4) out.push(e.value.readFloatLE(i));
    else if (e.wire === 5) out.push(e.value.readFloatLE(0));
  }
  return out;
}

function encodeVarint(n) {
  const out = [];
  while (n > 0x7f) { out.push((n & 0x7f) | 0x80); n >>>= 7; }
  out.push(n);
  return Buffer.from(out);
}

// One length-delimited field: tag(field, wire 2) + length + payload.
function lenField(field, payload) {
  return Buffer.concat([encodeVarint((field << 3) | 2), encodeVarint(payload.length), payload]);
}

// ---- transport ---------------------------------------------------------------------------

async function call(url, requestField, payload, timeoutMs) {
  const body = lenField(requestField, payload || Buffer.alloc(0));
  const frame = Buffer.alloc(5 + body.length);
  frame.writeUInt32BE(body.length, 1);
  body.copy(frame, 5);
  const res = await fetch(url, {
    method: 'POST',
    headers: { 'Content-Type': 'application/grpc-web+proto', 'X-Grpc-Web': '1' },
    body: frame,
    signal: AbortSignal.timeout(timeoutMs),
  });
  const buf = Buffer.from(await res.arrayBuffer());
  const grpcStatus = res.headers.get('grpc-status');
  if (!res.ok || (grpcStatus && grpcStatus !== '0') || buf.length < 5) {
    throw new Error(`dish HTTP ${res.status} grpc-status ${grpcStatus || '?'} ` +
      `${res.headers.get('grpc-message') || ''}`.trim());
  }
  // First frame (flag 0x00) is the message; a trailer frame (0x80) may follow.
  const len = buf.readUInt32BE(1);
  return decode(buf.subarray(5, 5 + len));
}

// ---- parsers -----------------------------------------------------------------------------

function parseOutage(f) {
  const cause = num(f, 1) || 0;
  const startNs = sint(f, 2);
  return {
    cause: OUTAGE_CAUSES[cause] || `CAUSE_${cause}`,
    start: startNs ? new Date(GPS_EPOCH_MS + startNs / 1e6) : undefined,
    duration: (num(f, 3) || 0) / 1e9,
    didSwitch: bool(f, 4),
  };
}

function parseAlerts(f) {
  const active = [];
  if (!f) return active;
  for (const [n, entries] of f) {
    if (entries[0].wire === 0 && Number(entries[0].value) !== 0) active.push(ALERTS[n] || `alert${n}`);
  }
  return active.sort();
}

function parseStatus(r) {
  const s = msg(r, RESP.getStatus);
  if (!s) throw new Error('no dish_get_status in response');
  const info = msg(s, 1) || new Map();
  const state = msg(s, 2) || new Map();
  const obs = msg(s, 1004) || new Map();
  const outage = msg(s, 1014);
  return {
    id: str(info, 1),
    hardware: str(info, 2),
    software: str(info, 3),
    uptime: num(state, 1),
    pingDropRate: f32(s, 1003) || 0,
    downlinkThroughput: f32(s, 1007) || 0,
    uplinkThroughput: f32(s, 1008) || 0,
    latency: f32(s, 1009),
    alerts: parseAlerts(msg(s, 1005)),
    obstruction: {
      currentlyObstructed: bool(obs, 5),
      fraction: f32(obs, 1) || 0,
      last24hSeconds: f32(obs, 1006),
      validSeconds: f32(obs, 4),
    },
    stowRequested: bool(s, 1010),
    outage: outage ? parseOutage(outage) : null,
  };
}

function parseHistory(r) {
  const h = msg(r, RESP.getHistory);
  if (!h) throw new Error('no dish_get_history in response');
  return {
    current: num(h, 1) || 0,
    pingDropRate: packedFloats(h, 1001),
    latency: packedFloats(h, 1002),
    downlinkThroughput: packedFloats(h, 1003),
    uplinkThroughput: packedFloats(h, 1004),
    powerIn: packedFloats(h, 1010),
    outages: (h.get(1009) || []).filter((e) => e.wire === 2).map((e) => parseOutage(decode(e.value))),
  };
}

function parseLocation(r) {
  const l = msg(r, RESP.getLocation);
  const lla = l && msg(l, 1);
  if (!lla) throw new Error('no location in response (is local location access enabled?)');
  return { latitude: f64(lla, 1), longitude: f64(lla, 2), altitude: f64(lla, 3) };
}

// Ring buffer → the samples newer than `since` (a previous `current`), oldest first.
function newSamples(arr, current, since) {
  const n = arr.length;
  if (!n) return [];
  const want = since === undefined ? n : Math.max(0, Math.min(n, current - since));
  const out = [];
  for (let i = current - want; i < current; i++) out.push(arr[((i % n) + n) % n]);
  return out;
}

class Dish {
  constructor({ url = DEFAULT_URL, timeoutMs = 10000 } = {}) {
    this.url = url;
    this.timeoutMs = timeoutMs;
  }
  async status() { return parseStatus(await call(this.url, REQ.getStatus, null, this.timeoutMs)); }
  async history() { return parseHistory(await call(this.url, REQ.getHistory, null, this.timeoutMs)); }
  async location() { return parseLocation(await call(this.url, REQ.getLocation, null, this.timeoutMs)); }
  async stow(unstow = false) {
    const payload = unstow ? Buffer.from([0x08, 0x01]) : Buffer.alloc(0); // unstow = field 1, true
    await call(this.url, REQ.dishStow, payload, this.timeoutMs);
  }
}

module.exports = { Dish, newSamples, decode, parseStatus, parseHistory, OUTAGE_CAUSES, ALERTS };
