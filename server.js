import express from 'express';
import { WebSocketServer } from 'ws';
import { v4 as uuidv4 } from 'uuid';
import https from 'https';
import fs from 'fs';

const PORT = process.env.PORT || 3000;
const app = express();
let server;
const SSL_KEY = process.env.SSL_KEY;
const SSL_CERT = process.env.SSL_CERT;
if (SSL_KEY && SSL_CERT && fs.existsSync(SSL_KEY) && fs.existsSync(SSL_CERT)) {
  const options = { key: fs.readFileSync(SSL_KEY), cert: fs.readFileSync(SSL_CERT) };
  server = https.createServer(options, app).listen(PORT, '0.0.0.0', () => console.log(`HTTPS server running on 0.0.0.0:${PORT}`));
} else {
  server = app.listen(PORT, '0.0.0.0', () => console.log(`HTTP server running on 0.0.0.0:${PORT} (no SSL)`));
}
const wss = new WebSocketServer({ server });

// Serve static client
app.use(express.static('public'));

// Provide ICE server configuration (supports TURN via env vars)
// Env:
//   TURN_URLS: comma-separated URLs, e.g. turn:turn.example.com:3478?transport=udp,turns:turn.example.com:5349
//   TURN_USERNAME, TURN_CREDENTIAL
app.get('/config', (req, res) => {
  const iceServers = [
    { urls: 'stun:stun.l.google.com:19302' },
    { urls: 'stun:global.stun.twilio.com:3478?transport=udp' }
  ];
  const turnUrls = process.env.TURN_URLS;
  const turnUser = process.env.TURN_USERNAME;
  const turnCred = process.env.TURN_CREDENTIAL;
  if (turnUrls) {
    const urls = turnUrls.split(',').map(u => u.trim()).filter(Boolean);
    if (urls.length) {
      if (turnUser && turnCred) {
        iceServers.push({ urls, username: turnUser, credential: turnCred });
      } else {
        iceServers.push({ urls });
      }
    }
  }
  res.json({ iceServers });
});

// Types
/**
 * @typedef {Object} Client
 * @property {string} id
 * @property {WebSocket} ws
 * @property {boolean} inQueue
 * @property {string|null} peerId
 * @property {number} enqueuedAt
 * @property {Object} [prefs]
 */

/**
 * @typedef {Object} Match
 * @property {string} a
 * @property {string} b
 * @property {number} createdAt
 */

/** State */
/** @type {Map<string, Client>} */
const clients = new Map();
/** @type {Map<string, Match>} */
const matches = new Map();
/** @type {Set<string>} */
const queue = new Set();

const MATCH_TIMEOUT_MS = 45_000; // time a match is valid before auto-disconnect if no activity
const QUEUE_REPRIORITIZE_MS = 10_000; // reprioritize queue after this duration

function safeSend(ws, data) {
  try {
    if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(data));
  } catch (e) {
    // ignore
  }
}

function notifyClient(id, data) {
  const c = clients.get(id);
  if (c) safeSend(c.ws, data);
}

function broadcastStats() {
  const payload = { type: 'stats', online: clients.size, inQueue: queue.size };
  for (const [, c] of clients) {
    safeSend(c.ws, payload);
  }
}

function partnerOf(id) {
  const c = clients.get(id);
  if (!c || !c.peerId) return null;
  return clients.get(c.peerId) || null;
}

function disconnectPair(aId, reason = 'ended') {
  const a = clients.get(aId);
  const b = a?.peerId ? clients.get(a.peerId) : null;
  if (a) {
    a.peerId = null;
    a.inQueue = false;
  }
  if (b) {
    b.peerId = null;
    b.inQueue = false;
  }
  if (a) notifyClient(a.id, { type: 'system', event: 'disconnected', reason });
  if (b) notifyClient(b.id, { type: 'system', event: 'disconnected', reason });
}

function enqueue(id, prefs = {}) {
  const c = clients.get(id);
  if (!c || c.inQueue || c.peerId) return;
  c.inQueue = true;
  c.prefs = prefs;
  c.enqueuedAt = Date.now();
  queue.add(id);
  broadcastStats();
  tryMatch();
}

function dequeue(id) {
  queue.delete(id);
  const c = clients.get(id);
  if (c) c.inQueue = false;
  broadcastStats();
}

function isCompatible(aPrefs = {}, bPrefs = {}) {
  // Extendable compatibility rules; currently supports language and topic preferences
  if (aPrefs.language && bPrefs.language && aPrefs.language !== bPrefs.language) return false;
  if (aPrefs.topic && bPrefs.topic && aPrefs.topic !== bPrefs.topic) return false;
  return true;
}

function shuffle(arr) {
  const a = arr.slice();
  for (let i = a.length - 1; i > 0; i--) {
    const j = Math.floor(Math.random() * (i + 1));
    [a[i], a[j]] = [a[j], a[i]];
  }
  return a;
}

function tryMatch() {
  if (queue.size < 2) return;

  const ids = Array.from(queue);

  // If exactly two users online, connect them immediately
  if (clients.size === 2 && ids.length >= 2) {
    const [aId, bId] = ids.slice(0, 2);
    const a = clients.get(aId); const b = clients.get(bId);
    if (a && b && a.inQueue && b.inQueue && !a.peerId && !b.peerId) {
      a.inQueue = false; b.inQueue = false;
      a.peerId = b.id; b.peerId = a.id;
      dequeue(a.id); dequeue(b.id);
      const matchId = uuidv4();
      matches.set(matchId, { a: a.id, b: b.id, createdAt: Date.now() });
      notifyClient(a.id, { type: 'match', peerId: b.id, matchId });
      notifyClient(b.id, { type: 'match', peerId: a.id, matchId });
      return;
    }
  }

  const arr = shuffle(ids);
  const used = new Set();

  for (let i = 0; i < arr.length; i++) {
    const aId = arr[i];
    if (used.has(aId)) continue;
    const a = clients.get(aId);
    if (!a || !a.inQueue || a.peerId) continue;

    // Try to find compatible partner first
    let bId = null;
    for (let j = i + 1; j < arr.length; j++) {
      const candId = arr[j];
      if (used.has(candId)) continue;
      const b = clients.get(candId);
      if (!b || !b.inQueue || b.peerId) continue;
      if (isCompatible(a.prefs, b.prefs)) { bId = candId; break; }
    }

    // Fallback: connect with anyone available
    if (!bId) {
      for (let j = i + 1; j < arr.length; j++) {
        const candId = arr[j];
        if (used.has(candId)) continue;
        const b = clients.get(candId);
        if (!b || !b.inQueue || b.peerId) continue;
        bId = candId;
        break;
      }
    }

    if (bId) {
      const b = clients.get(bId);
      if (!b) continue;
      a.inQueue = false; b.inQueue = false;
      a.peerId = b.id; b.peerId = a.id;
      dequeue(a.id); dequeue(b.id);
      const matchId = uuidv4();
      matches.set(matchId, { a: a.id, b: b.id, createdAt: Date.now() });
      used.add(aId); used.add(bId);
      notifyClient(a.id, { type: 'match', peerId: b.id, matchId });
      notifyClient(b.id, { type: 'match', peerId: a.id, matchId });
    }
  }
}

function cleanupClient(id) {
  const c = clients.get(id);
  if (!c) return;
  dequeue(id);
  if (c.peerId) disconnectPair(id, 'peer-left');
  clients.delete(id);
  broadcastStats();
}

wss.on('connection', (ws) => {
  const id = uuidv4();
  const client = { id, ws, inQueue: false, peerId: null, enqueuedAt: 0, prefs: {} };
  clients.set(id, client);
  safeSend(ws, { type: 'welcome', id });
  broadcastStats();

  ws.on('message', (raw) => {
    let msg;
    try { msg = JSON.parse(raw.toString()); } catch { return; }

    switch (msg.type) {
      case 'enqueue': {
        enqueue(id, msg.prefs || {});
        break;
      }
      case 'dequeue': {
        dequeue(id);
        break;
      }
      case 'signal': {
        const to = clients.get(msg.to);
        if (to) safeSend(to.ws, { type: 'signal', from: id, data: msg.data });
        break;
      }
      case 'relayStart': {
        const to = partnerOf(id) || clients.get(msg.to);
        if (to) safeSend(to.ws, { type: 'relayStart', from: id, mime: msg.mime });
        break;
      }
      case 'relayChunk': {
        const to = partnerOf(id) || clients.get(msg.to);
        if (to) safeSend(to.ws, { type: 'relayChunk', from: id, mime: msg.mime, data: msg.data });
        break;
      }
      case 'chat': {
        const p = partnerOf(id);
        if (p) safeSend(p.ws, { type: 'chat', from: id, text: msg.text });
        break;
      }
      case 'typing': {
        const p = partnerOf(id);
        if (p) safeSend(p.ws, { type: 'typing', from: id, state: msg.state });
        break;
      }
      case 'next': {
        // disconnect current pair and re-enqueue
        const p = partnerOf(id);
        if (p) disconnectPair(id, 'skipped');
        enqueue(id, client.prefs || {});
        break;
      }
      case 'report': {
        // Minimal placeholder for abuse reports
        console.log('Report:', { reporter: id, reason: msg.reason, target: partnerOf(id)?.id });
        break;
      }
      default:
        break;
    }
  });

  ws.on('close', () => cleanupClient(id));
  ws.on('error', () => cleanupClient(id));
});

// Periodic health checks / timeouts
setInterval(() => {
  // Drop dead sockets
  for (const [id, c] of clients) {
    if (c.ws.readyState !== c.ws.OPEN) cleanupClient(id);
  }
  // Expire stale matches without any signaling after timeout
  const now = Date.now();
  for (const [mid, m] of matches) {
    if (now - m.createdAt > MATCH_TIMEOUT_MS) {
      matches.delete(mid);
      if (clients.has(m.a)) disconnectPair(m.a, 'timeout');
      if (clients.has(m.b)) disconnectPair(m.b, 'timeout');
    }
  }
}, 5_000);

