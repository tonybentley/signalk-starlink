/*
 * Copyright 2022-2024 Ilker Temir <ilker@ilkertemir.com>
 * Copyright 2026 Tony Bentley (dependency-free client, history, reboot/outage/alert notifications)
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

const fs = require('fs');
const path = require('path');
const { Dish, newSamples } = require('./lib/dish');

const STARLINK = 'network.providers.starlink';
const NOTIFY = `notifications.${STARLINK}`;
// Alerts worth a notification. installPending / isHeating / roaming / isPowerSaveIdle are routine.
const BAD_ALERTS = ['motorsStuck', 'thermalShutdown', 'thermalThrottle', 'mastNotNearVertical',
  'slowEthernetSpeeds', 'unexpectedLocation', 'powerSupplyThermalThrottle'];
const REBOOT_NOTICE_MS = 15 * 60 * 1000;
const RESEND_MS = 15 * 60 * 1000;     // re-send slow-changing values so recorders that started late get them

module.exports = function (app) {
  const plugin = {
    id: 'signalk-starlink',
    name: 'Starlink',
    description: 'Starlink dish statistics, outage history and notifications for Signal K',
  };

  let dish;
  let timers = [];
  let unsubscribes = [];
  let stateFile;
  let saved = {};                 // persisted: { lastBoot }
  let lastStatus = null;
  let lastHistoryCurrent;
  let lastOutageSeen = 0;         // ms of the newest outage start already published
  let notifyState = {};           // path -> last state sent
  let sent = {};                  // slow-changing value key -> last JSON sent
  let lastResend = 0;
  let positions = [];
  let gpsSource;
  let stowRequested = false;
  let previousFix;
  let errorCount = 0;

  plugin.schema = {
    type: 'object',
    properties: {
      dishUrl: {
        type: 'string', title: 'Dish gRPC-web endpoint',
        default: 'http://192.168.100.1:9201/SpaceX.API.Device.Device/Handle',
      },
      pollInterval: { type: 'integer', title: 'Status poll interval (seconds)', default: 15, minimum: 5 },
      historyInterval: {
        type: 'integer', title: 'History poll interval (seconds; the dish keeps ~15 min)',
        default: 60, minimum: 30, maximum: 600,
      },
      enableStatusNotification: { type: 'boolean', title: 'Notify when Starlink is offline', default: true },
      statusNotificationState: {
        type: 'string', title: 'Offline notification state', default: 'warn',
        enum: ['alert', 'warn', 'alarm', 'emergency'],
      },
      outageNotifySeconds: {
        type: 'integer', title: 'Only notify for outages lasting at least (seconds)', default: 30, minimum: 0,
        description: 'Sub-second dropouts at satellite handoffs are normal; this keeps them quiet.',
      },
      rebootNotification: { type: 'boolean', title: 'Notify when the dish reboots (uptime reset)', default: true },
      alertNotification: {
        type: 'boolean', title: 'Notify on dish hardware alerts', default: true,
        description: `Alerts: ${BAD_ALERTS.join(', ')}`,
      },
      retrieveGps: {
        type: 'boolean', default: false,
        title: 'Use Starlink as a GPS source (requires enabling access on local network in the Starlink app)',
      },
      gpsSource: {
        type: 'string',
        title: 'GPS source for stow detection (optional; only if you have multiple GPS sources)',
      },
      stowWhileMoving: { type: 'boolean', title: 'Stow Dishy while moving', default: false },
    },
  };

  plugin.start = function (options) {
    notifyState = {}; sent = {}; lastResend = Date.now(); lastHistoryCurrent = undefined; lastStatus = null; errorCount = 0;
    options = Object.assign({
      pollInterval: 15, historyInterval: 60, statusNotificationState: 'warn', outageNotifySeconds: 30,
    }, options);
    dish = new Dish({ url: options.dishUrl || undefined });
    gpsSource = options.gpsSource;
    stateFile = path.join(app.getDataDirPath(), 'state.json');
    try { saved = JSON.parse(fs.readFileSync(stateFile, 'utf8')); } catch (e) { saved = {}; }

    if (options.stowWhileMoving) {
      app.subscriptionmanager.subscribe({
        context: 'vessels.self',
        subscribe: [{ path: 'navigation.position', period: 60 * 1000 }],
      }, unsubscribes, (err) => app.debug(`Subscription error: ${err}`), (d) => processDelta(options, d));
    }

    const every = (fn, seconds) => { fn(); timers.push(setInterval(fn, seconds * 1000)); };
    every(() => pollStatus(options).catch((e) => onError(e)), options.pollInterval);
    every(() => pollHistory(options).catch((e) => app.debug(`history: ${e.message}`)), options.historyInterval);
    if (options.retrieveGps) every(() => pollLocation(options), options.pollInterval);
    app.setPluginStatus('Starting');
  };

  plugin.stop = function () {
    timers.forEach(clearInterval);
    timers = [];
    unsubscribes.forEach((f) => f());
    unsubscribes = [];
    app.setPluginStatus('Stopped');
  };

  // ---- status ----------------------------------------------------------------------------

  async function pollStatus(options) {
    const s = await dish.status();
    errorCount = 0;
    const resend = Date.now() - lastResend > RESEND_MS;
    if (resend) lastResend = Date.now();
    const values = [
      { path: `${STARLINK}.uptime`, value: s.uptime },
      ...changed({ hardware: s.hardware, software: s.software, alerts: s.alerts }, resend),
      { path: `${STARLINK}.obstruction.currentlyObstructed`, value: s.obstruction.currentlyObstructed },
      { path: `${STARLINK}.obstruction.fraction`, value: s.obstruction.fraction },
    ];
    if (s.obstruction.last24hSeconds !== undefined) {
      values.push({ path: `${STARLINK}.obstruction.last24hSeconds`, value: s.obstruction.last24hSeconds });
    }
    if (s.outage) {
      values.push(
        { path: `${STARLINK}.status`, value: 'offline' },
        { path: `${STARLINK}.outage.cause`, value: s.outage.cause },
        { path: `${STARLINK}.outage.start`, value: s.outage.start && s.outage.start.toISOString() },
        { path: `${STARLINK}.outage.duration`, value: s.outage.duration },
      );
      app.setPluginStatus(`Offline (${s.outage.cause}) for ${Math.round(s.outage.duration)} s`);
    } else {
      values.push(
        { path: `${STARLINK}.status`, value: 'online' },
        { path: `${STARLINK}.downlink_throughput`, value: s.downlinkThroughput },
        { path: `${STARLINK}.uplink_throughput`, value: s.uplinkThroughput },
        { path: `${STARLINK}.latency`, value: s.latency },
      );
      app.setPluginStatus(`Online, ${Math.round(s.latency)} ms, up ${formatDuration(s.uptime)}`);
    }

    // Reboot detection: boot time moved forward (also across our own restarts, via state.json).
    const boot = Date.now() - s.uptime * 1000;
    const prevBoot = saved.lastBoot ? Date.parse(saved.lastBoot) : undefined;
    if (prevBoot === undefined || boot - prevBoot > 60 * 1000) {
      saved.lastBoot = new Date(boot).toISOString();
      persist();
      if (prevBoot !== undefined && options.rebootNotification !== false) {
        notify('reboot', 'alert', `Starlink dish rebooted at ${localTime(boot)} (uptime reset)`);
        timers.push(setTimeout(() => notify('reboot', 'normal', 'Starlink dish reboot acknowledged'), REBOOT_NOTICE_MS));
      }
    }
    values.push(...changed({ lastBoot: saved.lastBoot }, resend));

    app.handleMessage(plugin.id, { updates: [{ values }] });

    if (options.enableStatusNotification !== false) {
      const long = s.outage && s.outage.duration >= options.outageNotifySeconds;
      if (long) {
        notify('state', options.statusNotificationState,
          `Starlink offline (${s.outage.cause}) for ${Math.round(s.outage.duration)} s`);
      } else if (!s.outage) {
        notify('state', 'normal', 'Starlink is online');
      }
    }
    if (options.alertNotification !== false) {
      const bad = s.alerts.filter((a) => BAD_ALERTS.includes(a));
      notify('alerts', bad.length ? 'warn' : 'normal',
        bad.length ? `Starlink dish alert: ${bad.join(', ')}` : 'No Starlink dish alerts');
    }
    lastStatus = s;
  }

  function onError(e) {
    app.debug(`status: ${e.message}`);
    if (++errorCount === 3) {
      app.setPluginStatus(`Cannot reach the dish: ${e.message}`);
      app.handleMessage(plugin.id, { updates: [{ values: [{ path: `${STARLINK}.status`, value: 'unreachable' }] }] });
    }
  }

  // ---- history ---------------------------------------------------------------------------

  async function pollHistory(options) {
    const h = await dish.history();
    const since = lastHistoryCurrent === undefined ? h.current - options.historyInterval : lastHistoryCurrent;
    lastHistoryCurrent = h.current;
    const drop = newSamples(h.pingDropRate, h.current, since);
    if (!drop.length) return;
    const lat = newSamples(h.latency, h.current, since).filter((x) => Number.isFinite(x) && x > 0).sort((a, b) => a - b);
    const power = newSamples(h.powerIn, h.current, since).filter(Number.isFinite);
    const windowStart = Date.now() - drop.length * 1000;
    const recent = h.outages.filter((o) => o.start && o.start.getTime() >= windowStart);

    const values = [
      { path: `${STARLINK}.pingDropRate`, value: mean(drop) },
      { path: `${STARLINK}.outages.count`, value: recent.length },
      { path: `${STARLINK}.outages.seconds`, value: recent.reduce((a, o) => a + o.duration, 0) },
    ];
    if (lat.length) {
      values.push(
        { path: `${STARLINK}.latencyMedian`, value: quantile(lat, 0.5) },
        { path: `${STARLINK}.latencyP95`, value: quantile(lat, 0.95) },
      );
    }
    if (power.length) values.push({ path: `${STARLINK}.power`, value: mean(power) });

    const newest = h.outages.filter((o) => o.start && o.start.getTime() > lastOutageSeen);
    if (newest.length) {
      const o = newest[newest.length - 1];
      lastOutageSeen = o.start.getTime();
      values.push(
        { path: `${STARLINK}.lastOutage.cause`, value: o.cause },
        { path: `${STARLINK}.lastOutage.start`, value: o.start.toISOString() },
        { path: `${STARLINK}.lastOutage.duration`, value: o.duration },
      );
    }
    app.handleMessage(plugin.id, { updates: [{ values }] });
  }

  // Slow-changing values: send on change, and again every RESEND_MS, not every poll. The resend
  // matters: a value sent once at startup is lost if a history recorder isn't connected yet.
  function changed(obj, resend) {
    const out = [];
    for (const [k, v] of Object.entries(obj)) {
      const key = JSON.stringify(v);
      if (sent[k] === key && !resend) continue;
      sent[k] = key;
      out.push({ path: `${STARLINK}.${k}`, value: v });
    }
    return out;
  }

  // ---- notifications ---------------------------------------------------------------------

  function notify(key, state, message) {
    const p = `${NOTIFY}.${key}`;
    if (notifyState[p] === state) return;
    if (notifyState[p] === undefined && state === 'normal') { notifyState[p] = state; return; }
    notifyState[p] = state;
    const method = state === 'normal' ? [] : ['visual', 'sound'];
    app.handleMessage(plugin.id, { updates: [{ values: [{ path: p, value: { state, method, message } }] }] });
  }

  function persist() {
    try { fs.writeFileSync(stateFile, JSON.stringify(saved)); } catch (e) { app.debug(`state: ${e.message}`); }
  }

  // ---- GPS + stow (original features, off by default) ------------------------------------

  async function pollLocation(options) {
    let fix;
    try { fix = await dish.location(); } catch (e) { app.debug(`location: ${e.message}`); return; }
    const values = [{ path: 'navigation.position', value: { latitude: fix.latitude, longitude: fix.longitude } }];
    if (previousFix) {
      const cs = courseAndSpeed(previousFix, fix, options.pollInterval);
      values.push(
        { path: 'navigation.courseOverGroundTrue', value: cs.course },
        { path: 'navigation.speedOverGround', value: cs.speed },
      );
    }
    previousFix = fix;
    app.handleMessage(plugin.id, { updates: [{ values }] });
  }

  function processDelta(options, data) {
    const u = data.updates && data.updates[0];
    const v = u && u.values && u.values[0];
    if (!v || v.path !== 'navigation.position' || !v.value) return;
    const source = u.$source;
    if (!gpsSource) gpsSource = source;
    else if (gpsSource !== source) return;
    positions.unshift({ latitude: v.value.latitude, longitude: v.value.longitude });
    positions = positions.slice(0, 10);                  // ~10 minutes at one per minute
    if (positions.length < 10) return;
    let nm = 0;
    for (let i = 1; i < positions.length; i++) nm += haversine(positions[i], positions[i - 1]) / 1852;
    const online = lastStatus && !lastStatus.outage;
    const stowed = lastStatus && lastStatus.outage && lastStatus.outage.cause === 'STOWED';
    if (options.stowWhileMoving && nm >= 0.15 && online) {
      dish.stow(false).then(() => { stowRequested = true; }).catch((e) => app.debug(`stow: ${e.message}`));
    } else if (nm < 0.15 && stowed && stowRequested) {
      dish.stow(true).then(() => { stowRequested = false; }).catch((e) => app.debug(`unstow: ${e.message}`));
    }
  }

  return plugin;
};

// ---- helpers -----------------------------------------------------------------------------

function mean(a) { return a.reduce((s, x) => s + x, 0) / a.length; }
function quantile(sorted, q) { return sorted[Math.min(sorted.length - 1, Math.floor(q * sorted.length))]; }
function localTime(ms) { return new Date(ms).toLocaleString(); }

function formatDuration(seconds) {
  const d = Math.floor(seconds / 86400);
  const h = Math.floor((seconds % 86400) / 3600);
  const m = Math.floor((seconds % 3600) / 60);
  return d ? `${d}d ${h}h` : h ? `${h}h ${m}m` : `${m}m`;
}

function haversine(a, b) {
  const R = 6371e3;
  const rad = Math.PI / 180;
  const dLat = (b.latitude - a.latitude) * rad;
  const dLon = (b.longitude - a.longitude) * rad;
  const x = Math.sin(dLat / 2) ** 2 + Math.cos(a.latitude * rad) * Math.cos(b.latitude * rad) * Math.sin(dLon / 2) ** 2;
  return 2 * R * Math.atan2(Math.sqrt(x), Math.sqrt(1 - x));
}

function courseAndSpeed(a, b, seconds) {
  const speed = haversine(a, b) / seconds;
  const angle = Math.atan2(b.longitude - a.longitude, b.latitude - a.latitude);
  return { course: angle < 0 ? angle + 2 * Math.PI : angle, speed };
}
