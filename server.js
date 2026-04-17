#!/usr/bin/env node
/**
 * GeoFleet production API.
 *
 * Runs on Fly.io, backed by Supabase Postgres.
 *
 * Env vars required:
 *   DATABASE_URL            postgresql:// connection string (Supabase direct connection, port 5432)
 *   SUPABASE_URL            https://<ref>.supabase.co  (used for JWT verification later)
 *   SUPABASE_ANON_KEY       anon public key (not currently used server-side but kept for parity)
 *   ALLOWED_ORIGIN          CORS allow-list, comma-separated (default: *)
 *   PORT                    defaults to 8080 (Fly maps this to 443 externally)
 *
 * Endpoints:
 *   GET  /api/health                    DB ping
 *   POST /api/pairing/code              dashboard generates a 6-digit pairing code
 *   POST /api/devices/pair              phone exchanges code for token+deviceId
 *   GET  /api/devices                   dashboard device list
 *   GET  /api/devices/:id/commands      phone long-polls here (25s)
 *   POST /api/events                    phone posts BREACH/PING_RESPONSE/ALARM_ACK
 *   POST /api/devices/:id/ping          dashboard enqueues PING_NOW
 *   POST /api/devices/:id/alarm         dashboard enqueues ALARM_ON
 *   POST /api/devices/:id/geofence      dashboard sets polygon
 *   GET  /api/stream                    dashboard SSE (live updates)
 */

const http = require('http');
const crypto = require('crypto');
const { Pool } = require('pg');

// ----------------------- Config --------------------------

const PORT = Number(process.env.PORT ?? 8080);
const DATABASE_URL = process.env.DATABASE_URL;
const ALLOWED_ORIGIN = process.env.ALLOWED_ORIGIN ?? '*';
const DEMO_CLIENT_ID = '00000000-0000-0000-0000-000000000001';

if (!DATABASE_URL) {
  console.error('FATAL: DATABASE_URL env var is required');
  process.exit(1);
}

const pool = new Pool({
  connectionString: DATABASE_URL,
  ssl: { rejectUnauthorized: false },
  max: 10,
});

pool.on('error', (err) => console.error('pg pool error', err));

// ----------------------- In-memory (per-instance) state --------------------------
// pendingPolls and sseClients are fine in RAM because Fly free tier = single instance.
// If you scale out, move to Supabase Realtime instead of SSE+long-poll.

const pendingPolls = new Map(); // deviceId -> [res]
const sseClients = new Set();   // dashboard SSE connections

// ----------------------- Helpers --------------------------

function corsHeaders() {
  return {
    'access-control-allow-origin': ALLOWED_ORIGIN,
    'access-control-allow-headers': '*',
    'access-control-allow-methods': 'GET,POST,OPTIONS',
    'access-control-max-age': '86400',
  };
}

function sendJson(res, status, body) {
  const data = JSON.stringify(body);
  res.writeHead(status, {
    'content-type': 'application/json',
    ...corsHeaders(),
    'content-length': Buffer.byteLength(data),
  });
  res.end(data);
}

async function readJson(req) {
  return new Promise((resolve, reject) => {
    let buf = '';
    req.on('data', (c) => { buf += c; });
    req.on('end', () => {
      if (!buf) return resolve({});
      try { resolve(JSON.parse(buf)); } catch (e) { reject(e); }
    });
    req.on('error', reject);
  });
}

function broadcastSse(event, payload) {
  const line = `event: ${event}\ndata: ${JSON.stringify(payload)}\n\n`;
  for (const res of sseClients) {
    try { res.write(line); } catch { /* ignore */ }
  }
}

function deliverToDevice(deviceId, cmd) {
  const waiters = pendingPolls.get(deviceId) ?? [];
  if (waiters.length > 0) {
    const res = waiters.shift();
    clearTimeout(res.__timeoutHandle);
    pendingPolls.set(deviceId, waiters);
    sendJson(res, 200, cmd);
    return true; // delivered immediately, no need to persist
  }
  return false;
}

async function enqueueCommand(deviceId, type, payload) {
  // Try immediate delivery via long-poll first.
  const cmd = { type, ...payload };
  if (deliverToDevice(deviceId, cmd)) {
    // Still log it for audit trail.
    await pool.query(
      'insert into commands (device_id, type, payload, delivered_at) values ($1,$2,$3, now())',
      [deviceId, type, payload],
    );
  } else {
    await pool.query(
      'insert into commands (device_id, type, payload) values ($1,$2,$3)',
      [deviceId, type, payload],
    );
  }
}

function pointInPolygon(polygon, lat, lon) {
  let inside = false;
  for (let i = 0, j = polygon.length - 1; i < polygon.length; j = i++) {
    const [latI, lonI] = polygon[i];
    const [latJ, lonJ] = polygon[j];
    const intersect =
      ((lonI > lon) !== (lonJ > lon)) &&
      (lat < ((latJ - latI) * (lon - lonI)) / (lonJ - lonI) + latI);
    if (intersect) inside = !inside;
  }
  return inside;
}

function haversineMeters(lat1, lon1, lat2, lon2) {
  const R = 6371000;
  const toRad = (d) => (d * Math.PI) / 180;
  const dLat = toRad(lat2 - lat1);
  const dLon = toRad(lon2 - lon1);
  const a = Math.sin(dLat / 2) ** 2 +
    Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLon / 2) ** 2;
  return 2 * R * Math.asin(Math.sqrt(a));
}

function boundingCircle(polygon) {
  // centroid of polygon (naive) plus max distance from centroid as radius
  const n = polygon.length;
  const centerLat = polygon.reduce((s, p) => s + p[0], 0) / n;
  const centerLon = polygon.reduce((s, p) => s + p[1], 0) / n;
  const radius = Math.max(
    ...polygon.map((p) => haversineMeters(centerLat, centerLon, p[0], p[1])),
  );
  return { centerLat, centerLon, radius: Math.round(radius) };
}

// ----------------------- Routes --------------------------

const routes = [];
const R = (method, pattern, handler) => routes.push({ method, pattern, handler });

// GET /api/health
R('GET', /^\/api\/health$/, async (req, res) => {
  try {
    await pool.query('select 1');
    sendJson(res, 200, { ok: true, db: 'up', time: new Date().toISOString() });
  } catch (e) {
    sendJson(res, 500, { ok: false, db: 'down', error: String(e) });
  }
});

// POST /api/pairing/code -> { code, expiresInSec }
R('POST', /^\/api\/pairing\/code$/, async (req, res) => {
  const code = String(Math.floor(100_000 + Math.random() * 900_000));
  const expiresAt = new Date(Date.now() + 10 * 60 * 1000);
  await pool.query(
    'insert into pairing_codes (code, client_id, expires_at) values ($1,$2,$3) on conflict (code) do update set expires_at = excluded.expires_at, consumed_at = null',
    [code, DEMO_CLIENT_ID, expiresAt],
  );
  sendJson(res, 200, { code, expiresInSec: 600 });
});

// POST /api/devices/pair { code, androidId, deviceName } -> { deviceId, token }
R('POST', /^\/api\/devices\/pair$/, async (req, res) => {
  const { code, deviceName } = await readJson(req);
  const { rows } = await pool.query(
    'select client_id, expires_at, consumed_at from pairing_codes where code = $1',
    [code],
  );
  const pc = rows[0];
  if (!pc) return sendJson(res, 400, { error: 'invalid code' });
  if (pc.consumed_at) return sendJson(res, 400, { error: 'code already used' });
  if (new Date(pc.expires_at) < new Date()) return sendJson(res, 400, { error: 'code expired' });

  const token = crypto.randomBytes(32).toString('base64url');
  const name = deviceName || `Tracker ${Date.now().toString().slice(-4)}`;
  const ins = await pool.query(
    'insert into devices (client_id, name, token, status, last_seen) values ($1,$2,$3,$4, now()) returning id',
    [pc.client_id, name, token, 'ONLINE'],
  );
  const deviceId = ins.rows[0].id;

  await pool.query('update pairing_codes set consumed_at = now() where code = $1', [code]);

  broadcastSse('device', { deviceId, name, status: 'ONLINE' });
  sendJson(res, 200, { deviceId, token });
});

// GET /api/devices -> { devices: [...] }
R('GET', /^\/api\/devices$/, async (req, res) => {
  const { rows } = await pool.query(`
    select d.id, d.name, d.last_lat, d.last_lon, d.last_seen, d.battery_pct, d.status,
           g.polygon, g.center_lat, g.center_lon, g.radius_m
    from devices d
    left join geofences g on g.device_id = d.id
    order by d.created_at desc
  `);
  const devices = rows.map((r) => ({
    deviceId: r.id,
    name: r.name,
    lastLat: r.last_lat,
    lastLon: r.last_lon,
    lastSeenAt: r.last_seen,
    batteryPct: r.battery_pct,
    status: r.status,
    fence: r.polygon
      ? {
        polygon: r.polygon,
        centerLat: r.center_lat,
        centerLon: r.center_lon,
        radiusM: r.radius_m,
      }
      : null,
  }));
  sendJson(res, 200, { devices });
});

// POST /api/devices/:id/ping
R('POST', /^\/api\/devices\/([^/]+)\/ping$/, async (req, res, [id]) => {
  const requestId = crypto.randomUUID();
  await enqueueCommand(id, 'PING_NOW', { requestId });
  sendJson(res, 202, { requestId });
});

// POST /api/devices/:id/alarm
R('POST', /^\/api\/devices\/([^/]+)\/alarm$/, async (req, res, [id]) => {
  const body = await readJson(req);
  const durationSec = Math.min(Math.max(body.durationSec ?? 30, 5), 120);
  await enqueueCommand(id, 'ALARM_ON', { durationSec });
  sendJson(res, 202, { ok: true, durationSec });
});

// POST /api/devices/:id/geofence { polygon: [[lat, lon], ...] }
R('POST', /^\/api\/devices\/([^/]+)\/geofence$/, async (req, res, [id]) => {
  const { polygon } = await readJson(req);
  if (!Array.isArray(polygon) || polygon.length < 3) {
    return sendJson(res, 400, { error: 'polygon requires >=3 points' });
  }
  const { centerLat, centerLon, radius } = boundingCircle(polygon);
  await pool.query(`
    insert into geofences (device_id, polygon, center_lat, center_lon, radius_m)
    values ($1,$2,$3,$4,$5)
    on conflict (device_id) do update set
      polygon = excluded.polygon,
      center_lat = excluded.center_lat,
      center_lon = excluded.center_lon,
      radius_m = excluded.radius_m,
      updated_at = now()
  `, [id, JSON.stringify(polygon), centerLat, centerLon, radius]);

  await enqueueCommand(id, 'GEOFENCE_UPDATE', {
    polygon, centerLat, centerLon, radiusM: radius,
  });
  broadcastSse('fence', { deviceId: id, polygon, centerLat, centerLon, radiusM: radius });
  sendJson(res, 200, { ok: true });
});

// GET /api/devices/:id/commands (long-poll, 25s)
R('GET', /^\/api\/devices\/([^/]+)\/commands$/, async (req, res, [id]) => {
  // Touch lastSeen so dashboard knows the phone is alive
  await pool.query(
    "update devices set status = 'ONLINE', last_seen = now() where id = $1",
    [id],
  );

  // Drain any queued commands first
  const { rows } = await pool.query(`
    update commands set delivered_at = now()
    where id = (
      select id from commands
      where device_id = $1 and delivered_at is null
      order by id limit 1
    )
    returning type, payload
  `, [id]);

  if (rows.length > 0) {
    const cmd = { type: rows[0].type, ...(rows[0].payload ?? {}) };
    return sendJson(res, 200, cmd);
  }

  // Park the response until a command arrives or 25s timeout
  const waiters = pendingPolls.get(id) ?? [];
  waiters.push(res);
  pendingPolls.set(id, waiters);

  res.__timeoutHandle = setTimeout(() => {
    const list = pendingPolls.get(id) ?? [];
    const idx = list.indexOf(res);
    if (idx >= 0) list.splice(idx, 1);
    if (!res.writableEnded) sendJson(res, 200, { type: 'NOOP' });
  }, 25_000);

  req.on('close', () => {
    const list = pendingPolls.get(id) ?? [];
    const idx = list.indexOf(res);
    if (idx >= 0) list.splice(idx, 1);
    clearTimeout(res.__timeoutHandle);
  });
});

// POST /api/events  { deviceId, type, lat, lon, battery, requestId? }
R('POST', /^\/api\/events$/, async (req, res) => {
  const body = await readJson(req);
  const { deviceId, type, lat, lon, battery, requestId } = body;
  if (!deviceId || !type) return sendJson(res, 400, { error: 'deviceId and type required' });

  await pool.query(
    'insert into events (device_id, type, lat, lon, battery_pct, meta) values ($1,$2,$3,$4,$5,$6)',
    [deviceId, type, lat ?? null, lon ?? null, battery ?? null, requestId ? { requestId } : null],
  );

  // Update device state
  let status = 'ONLINE';
  let fenceStatus = null;
  if (type === 'BREACH') status = 'BREACHED';
  if (lat != null && lon != null) {
    const { rows: fenceRows } = await pool.query(
      'select polygon from geofences where device_id = $1', [deviceId],
    );
    if (fenceRows[0]) {
      fenceStatus = pointInPolygon(fenceRows[0].polygon, lat, lon) ? 'INSIDE' : 'BREACHED';
      if (type === 'PING_RESPONSE' && fenceStatus === 'BREACHED') status = 'BREACHED';
      if (type === 'PING_RESPONSE' && fenceStatus === 'INSIDE') status = 'ONLINE';
    }
  }

  await pool.query(`
    update devices set
      last_lat = coalesce($2, last_lat),
      last_lon = coalesce($3, last_lon),
      last_seen = now(),
      battery_pct = coalesce($4, battery_pct),
      status = $5
    where id = $1
  `, [deviceId, lat ?? null, lon ?? null, battery ?? null, status]);

  broadcastSse('event', { deviceId, type, lat, lon, battery, requestId, ts: new Date().toISOString() });
  broadcastSse('device', { deviceId, lastLat: lat, lastLon: lon, batteryPct: battery, status });

  sendJson(res, 200, { ok: true });
});

// GET /api/stream (SSE)
R('GET', /^\/api\/stream$/, (req, res) => {
  res.writeHead(200, {
    'content-type': 'text/event-stream',
    'cache-control': 'no-cache',
    'connection': 'keep-alive',
    ...corsHeaders(),
  });
  res.write(`event: hello\ndata: ${JSON.stringify({ time: new Date().toISOString() })}\n\n`);
  sseClients.add(res);
  const hb = setInterval(() => {
    try { res.write(': keepalive\n\n'); } catch { /* ignore */ }
  }, 15_000);
  req.on('close', () => { clearInterval(hb); sseClients.delete(res); });
});

// ----------------------- Dispatcher --------------------------

const server = http.createServer(async (req, res) => {
  if (req.method === 'OPTIONS') {
    res.writeHead(204, corsHeaders());
    return res.end();
  }

  const url = new URL(req.url, 'http://x');
  if (url.pathname === '/' || url.pathname === '/health') {
    res.writeHead(200, { 'content-type': 'text/plain' });
    return res.end('GeoFleet API is up. Try /api/health');
  }

  for (const { method, pattern, handler } of routes) {
    if (method !== req.method) continue;
    const m = pattern.exec(url.pathname);
    if (!m) continue;
    try {
      await handler(req, res, m.slice(1));
    } catch (e) {
      console.error('route error', e);
      if (!res.writableEnded) sendJson(res, 500, { error: String(e) });
    }
    return;
  }
  sendJson(res, 404, { error: 'no such route' });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`GeoFleet API listening on :${PORT}`);
});
