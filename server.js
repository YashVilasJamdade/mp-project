import 'dotenv/config';
import express from 'express';
import cors from 'cors';
import morgan from 'morgan';
import http from 'http';
import { Server as SocketIOServer } from 'socket.io';
import pool from './db.js';
import { sendDetectionNotification, subscribeTokenToAlerts } from './notify.js';
import { sendToToken, sendToTopic } from './notify.js';
import { fileURLToPath } from 'url';
import path from 'path';
import { startIngest } from './insertLog.js';

let app;
let server;
let io;
let started = false;

export function startServer(port = process.env.PORT || 3500) {
  if (started) return { started: true, port };
  app = express();
  server = http.createServer(app);
  io = new SocketIOServer(server, { cors: { origin: '*' } });

  app.use(cors());
  app.use(express.json());
  app.use(morgan('dev'));

  // Root landing page and favicon
  app.get('/', (req, res) => {
    res.setHeader('Content-Type', 'text/html; charset=utf-8');
    res.end(`
      <html>
        <head><title>Forest Alert API</title></head>
        <body>
          <h1>Forest Alert API</h1>
          <ul>
            <li><a href="/health">/health</a></li>
            <li><a href="/api/logs">/api/logs</a> (minutes param optional)</li>
            <li><a href="/api/redzones">/api/redzones</a></li>
            <li><a href="/test-socket">/test-socket</a> (view realtime events)</li>
          </ul>
        </body>
      </html>
    `);
  });
  app.get('/favicon.ico', (req, res) => res.status(204).end());

// Simple health
  app.get('/health', async (req, res) => {
    let dbOk = false;
    try {
      const [rows] = await pool.query('SELECT 1 AS ok');
      dbOk = Array.isArray(rows);
    } catch (e) {
      dbOk = false;
    }
    res.json({ ok: true, time: new Date().toISOString(), db: dbOk });
  });

  // Simple Socket.IO test page
  app.get('/test-socket', (req, res) => {
    res.setHeader('Content-Type', 'text/html; charset=utf-8');
    res.end(`
<!doctype html>
<html>
  <head>
    <meta charset="utf-8" />
    <title>Socket Test</title>
    <!-- Use server-hosted Socket.IO client to avoid CDN/network issues -->
    <script src="/socket.io/socket.io.js"></script>
  </head>
  <body>
    <h2>Listening for detections...</h2>
    <pre id="out"></pre>
    <script>
      const out = document.getElementById('out');
      const log = (m) => out.textContent += m + "\n";
      try {
        const socket = io();
        socket.on('connect', () => log('connected: ' + socket.id));
        socket.on('connect_error', (err) => log('connect_error: ' + (err && err.message)));
        socket.on('detection', (d) => log('detection: ' + JSON.stringify(d)));
        socket.on('disconnect', (reason) => log('disconnected: ' + reason));
      } catch (e) {
        log('socket init error: ' + (e && e.message));
      }
    </script>
  </body>
  </html>
    `);
  });

  // Debug push endpoints (use POST with JSON)
  app.post('/api/debug/push/token', async (req, res) => {
    const { token, title, body, data } = req.body || {};
    if (!token) return res.status(400).json({ error: 'token_required' });
    const result = await sendToToken(token, { title, body, data });
    res.json(result);
  });
  app.post('/api/debug/push/topic', async (req, res) => {
    const { topic = 'alerts', title, body, data } = req.body || {};
    const result = await sendToTopic(topic, { title, body, data });
    res.json(result);
  });

  // Convenience GET debug endpoints (for quick manual tests in the browser)
  app.get('/api/debug/emit', (req, res) => {
    const lat = Number(req.query.lat || 18.5204);
    const lon = Number(req.query.lon || 73.8567);
    const time = new Date().toISOString().replace('T', ' ').substring(0, 19);
    const detection = { id: 0, time, latitude: lat, longitude: lon };
    emitDetection(detection);
    res.json({ ok: true, detection });
  });
  app.get('/api/debug/push/token', async (req, res) => {
    const token = (req.query.token || '').toString();
    const title = (req.query.title || 'Test Alert').toString();
    const body = (req.query.body || 'Hello from backend').toString();
    if (!token) return res.status(400).json({ error: 'token_required' });
    const result = await sendToToken(token, { title, body });
    res.json(result);
  });
  app.get('/api/debug/push/topic', async (req, res) => {
    const topic = (req.query.topic || 'alerts').toString();
    const title = (req.query.title || 'Test Topic Alert').toString();
    const body = (req.query.body || 'Hello subscribers').toString();
    const result = await sendToTopic(topic, { title, body });
    res.json(result);
  });

// Fetch recent detection logs (optionally by minutes)
  app.get('/api/logs', async (req, res) => {
    const minutesParam = (req.query.minutes || '60').toString();
    const limitParam = Number(req.query.limit || 500);
    const limit = Number.isFinite(limitParam) && limitParam > 0 && limitParam <= 5000 ? limitParam : 500;

    try {
      let sql;
      let rows;
      if (minutesParam.toLowerCase() === 'all') {
        sql = `
          SELECT 
            id,
            DATE_FORMAT(\`time\`, '%Y-%m-%d %H:%i:%s') AS \`time\`,
            latitude,
            longitude
          FROM LogDetections
          ORDER BY \`time\` DESC
          LIMIT ${limit}
        `;
        [rows] = await pool.query(sql);
      } else {
        const minutes = Number(minutesParam);
        const windowMin = Number.isFinite(minutes) && minutes > 0 ? minutes : 60;
        sql = `
          SELECT 
            id,
            DATE_FORMAT(\`time\`, '%Y-%m-%d %H:%i:%s') AS \`time\`,
            latitude,
            longitude
          FROM LogDetections
          WHERE \`time\` BETWEEN (
            CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', '+05:30') - INTERVAL ${windowMin} MINUTE
          ) AND CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', '+05:30')
          ORDER BY \`time\` DESC
          LIMIT ${limit}
        `;
        [rows] = await pool.query(sql);
      }

      res.json(rows);
    } catch (e) {
      console.error('GET /api/logs error:', e);
      res.status(500).json({ error: 'failed_to_fetch_logs' });
    }
  });

// Get red zones: detections within last 15 minutes
  app.get('/api/redzones', async (req, res) => {
  try {
    const sql = `
      SELECT 
        id,
        DATE_FORMAT(\`time\`, '%Y-%m-%d %H:%i:%s') AS \`time\`,
        latitude,
        longitude
      FROM LogDetections
      WHERE \`time\` BETWEEN (
        CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', '+05:30') - INTERVAL 15 MINUTE
      ) AND CONVERT_TZ(UTC_TIMESTAMP(), '+00:00', '+05:30')
      ORDER BY \`time\` DESC
      LIMIT 200
    `;
    const [rows] = await pool.execute(sql);
    res.json(rows);
  } catch (e) {
    console.error('GET /api/redzones error:', e);
    res.status(500).json({ error: 'failed_to_fetch_redzones' });
  }
  });

// Register FCM token (subscribe to alerts topic)
  app.post('/api/register-token', async (req, res) => {
  const { token } = req.body || {};
  if (!token) return res.status(400).json({ error: 'token_required' });
  const out = await subscribeTokenToAlerts(token);
  res.json(out);
  });

// WebSocket for realtime alerts
  io.on('connection', (socket) => {
    console.log('client connected', socket.id);
    socket.on('disconnect', () => console.log('client disconnected', socket.id));
  });

  server.listen(3500, '0.0.0.0', () => console.log(`API running on http://localhost:${port}`));
  // Start ingestion worker (tail detections.txt) and forward detections to clients
  try {
    startIngest({ onDetection: (d) => emitDetection(d) });
  } catch (e) {
    console.error('Failed to start ingestion:', e);
  }
  started = true;
  return { started, port };
}

// Utility to push a new detection to clients (lazy-start server if needed)
export function emitDetection(detection) {
  if (!started) startServer();
  console.log('[emitDetection]', detection);
  io.emit('detection', detection);
  sendDetectionNotification(detection).catch(() => {});
}

// If executed directly (node server.js), start the server
const isDirectRun = (() => {
  try {
    const __filename = fileURLToPath(import.meta.url);
    return path.resolve(process.argv[1] || '') === path.resolve(__filename);
  } catch {
    return false;
  }
})();

if (isDirectRun) {
  startServer();
}
