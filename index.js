require('dotenv').config();
const crypto = require('crypto');
const express = require('express');
const rateLimit = require('express-rate-limit');
const { MongoClient } = require('mongodb');
const pino = require('pino');
const QRCode = require('qrcode');
const {
  default: makeWASocket,
  DisconnectReason,
  delay,
  initAuthCreds,
  BufferJSON,
  proto,
  fetchLatestBaileysVersion,
  Browsers,
  makeCacheableSignalKeyStore,
} = require('@whiskeysockets/baileys');

// Secrets come ONLY from environment variables (never write them in this file; the repo is public)
const clean = (v) =>
  String(v || '')
    .trim()
    .replace(/^(MONGODB_URI|MONGO_URL|MONGODB_URL|API_KEY|WA_NUMBER)\s*=\s*/i, '') // pasted "NAME=" by mistake
    .replace(/^["']+|["']+$/g, '')
    .trim();
const MONGODB_URI = clean(process.env.MONGODB_URI || process.env.MONGO_URL || process.env.MONGODB_URL);
const API_KEY = clean(process.env.API_KEY);
const WA_NUMBER = clean(process.env.WA_NUMBER);
const FIREBASE_SERVICE_ACCOUNT = process.env.FIREBASE_SERVICE_ACCOUNT;

if (!MONGODB_URI || !API_KEY) {
  console.error('MONGODB_URI and API_KEY env vars are required');
  process.exit(1);
}

// Safe check line: shows the username, password LENGTH and host only (never the password)
try {
  const u = new URL(MONGODB_URI);
  console.log(`Mongo check -> user: "${decodeURIComponent(u.username)}", password length: ${decodeURIComponent(u.password).length}, host: ${u.host}`);
} catch {
  console.log('Mongo check -> MONGODB_URI is not a valid URL (look for quotes, spaces or symbols)');
}

const OTP_TTL_MS = 5 * 60_000;
const COOLDOWN_MS = 60_000;
const MAX_ATTEMPTS = 5;

// ---------- Firebase (optional, for push) ----------
let admin = null;
if (FIREBASE_SERVICE_ACCOUNT) {
  admin = require('firebase-admin');
  admin.initializeApp({ credential: admin.credential.cert(JSON.parse(FIREBASE_SERVICE_ACCOUNT)) });
}

// ---------- State ----------
const mongoClient = new MongoClient(MONGODB_URI); // one client, reused
let db;
let sock = null;
let isConnected = false;
let latestQr = null;
let reconnectTimer = null;

// ---------- MongoDB auth state (keeps the WhatsApp login across restarts) ----------
async function useMongoAuthState(collection) {
  const writeData = (data, id) =>
    collection.updateOne(
      { _id: id },
      { $set: { value: JSON.stringify(data, BufferJSON.replacer) } },
      { upsert: true }
    );
  const readData = async (id) => {
    const doc = await collection.findOne({ _id: id });
    return doc ? JSON.parse(doc.value, BufferJSON.reviver) : null;
  };
  const removeData = (id) => collection.deleteOne({ _id: id });

  const creds = (await readData('creds')) || initAuthCreds();

  return {
    state: {
      creds,
      keys: {
        get: async (type, ids) => {
          const data = {};
          await Promise.all(
            ids.map(async (id) => {
              let val = await readData(`${type}-${id}`);
              if (type === 'app-state-sync-key' && val) {
                val = proto.Message.AppStateSyncKeyData.fromObject(val);
              }
              if (val) data[id] = val;
            })
          );
          return data;
        },
        set: async (data) => {
          const tasks = [];
          for (const category of Object.keys(data)) {
            for (const id of Object.keys(data[category])) {
              const val = data[category][id];
              const key = `${category}-${id}`;
              tasks.push(val ? writeData(val, key) : removeData(key));
            }
          }
          await Promise.all(tasks);
        },
      },
    },
    saveCreds: () => writeData(creds, 'creds'),
  };
}

// ---------- Retry support (fixes "Waiting for this message") ----------
// When a phone can't decrypt a message it asks the sender to re-send it. Baileys needs getMessage()
// to find the original, and a retry counter cache, otherwise the phone shows "Waiting for this message".
const sentStore = new Map(); // message id -> message content
const rememberSent = (sent) => {
  if (!sent?.key?.id || !sent.message) return;
  sentStore.set(sent.key.id, sent.message);
  if (sentStore.size > 500) sentStore.delete(sentStore.keys().next().value);
};
const retryMap = new Map();
const msgRetryCounterCache = {
  get: (k) => retryMap.get(k),
  set: (k, v) => retryMap.set(k, v),
  del: (k) => retryMap.delete(k),
  flushAll: () => retryMap.clear(),
};

// ---------- Sequential send queue (anti-ban pacing) ----------
const sendQueue = [];
let processing = false;

async function processQueue() {
  if (processing) return;
  processing = true;
  while (sendQueue.length > 0) {
    const { jid, text, checkExists, resolve, reject } = sendQueue.shift();
    try {
      if (!isConnected || !sock) throw new Error('WhatsApp is not connected');
      if (checkExists) {
        const [exists] = await sock.onWhatsApp(jid);
        if (!exists?.exists) throw new Error('Number is not on WhatsApp');
      }
      await sock.sendPresenceUpdate('composing', jid);
      await delay(2000 + Math.floor(Math.random() * 3000));
      await sock.sendPresenceUpdate('paused', jid);
      const sent = await sock.sendMessage(jid, { text });
      rememberSent(sent);
      resolve();
      await delay(4000 + Math.floor(Math.random() * 3000)); // spacing between recipients
    } catch (err) {
      reject(err);
    }
  }
  processing = false;
}

function enqueueMessage(jid, text, checkExists) {
  return new Promise((resolve, reject) => {
    sendQueue.push({ jid, text, checkExists, resolve, reject });
    processQueue();
  });
}

// ---------- OTP helpers ----------
const hashOtp = (otp) => crypto.createHmac('sha256', API_KEY).update(otp).digest('hex');
const makeOtp = () => crypto.randomInt(100000, 1000000).toString();

class HttpError extends Error {
  constructor(status, message) {
    super(message);
    this.status = status;
  }
}

// Saves the hash FIRST, then sends. If sending fails, the OTP and cooldown are cleared.
async function issueOtp(key, extra, jid, checkExists) {
  const col = db.collection('otps');
  const existing = await col.findOne({ _id: key });
  if (existing?.cooldownUntil && existing.cooldownUntil > new Date()) {
    const wait = Math.ceil((existing.cooldownUntil - Date.now()) / 1000);
    throw new HttpError(429, `Wait ${wait}s before requesting another OTP`);
  }
  const otp = makeOtp();
  await col.updateOne(
    { _id: key },
    {
      $set: {
        ...extra,
        hash: hashOtp(otp),
        attempts: 0,
        expiresAt: new Date(Date.now() + OTP_TTL_MS),
        cooldownUntil: new Date(Date.now() + COOLDOWN_MS),
      },
    },
    { upsert: true }
  );
  try {
    await enqueueMessage(
      jid,
      `Your UniversChat verification code is *${otp}*. It is valid for 5 minutes. Do not share it with anyone.`,
      checkExists
    );
  } catch (err) {
    await col.deleteOne({ _id: key });
    throw err;
  }
}

// ---------- WhatsApp connection ----------
// WhatsApp rejects old Web versions with "405 Connection Failure". Use the newest of:
// the version Baileys fetches, or this fallback. Override anytime with the WA_VERSION env var (e.g. 2.3000.1044015310).
const FALLBACK_WA_VERSION = [2, 3000, 1044015310];
const isNewer = (a, b) => {
  for (let i = 0; i < 3; i++) if ((a[i] || 0) !== (b[i] || 0)) return (a[i] || 0) > (b[i] || 0);
  return false;
};
async function pickWaVersion() {
  if (process.env.WA_VERSION) return process.env.WA_VERSION.split(/[.,]/).map(Number);
  let best = FALLBACK_WA_VERSION;
  try {
    const { version } = await fetchLatestBaileysVersion();
    if (isNewer(version, best)) best = version;
  } catch (e) {
    console.log('Could not fetch latest WhatsApp version:', e.message);
  }
  return best;
}

let failStreak = 0; // consecutive failed connection attempts (used for backoff)

function scheduleReconnect(ms = 3000) {
  if (reconnectTimer) return;
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null;
    startWhatsApp().catch((e) => {
      console.error('Reconnect failed:', e.message);
      scheduleReconnect(10_000);
    });
  }, ms);
}

async function startWhatsApp() {
  const { state, saveCreds } = await useMongoAuthState(db.collection('wa_auth_state'));
  console.log('Starting WhatsApp connection...');
  const version = await pickWaVersion();
  console.log('Using WhatsApp Web version:', version.join('.'));

  const logger = pino({ level: 'error' });
  sock = makeWASocket({
    version,
    auth: {
      creds: state.creds,
      keys: makeCacheableSignalKeyStore(state.keys, logger), // faster, more reliable encryption keys
    },
    logger,
    browser: Browsers.macOS('Desktop'),
    msgRetryCounterCache,
    getMessage: async (key) => sentStore.get(key.id),
    markOnlineOnConnect: false,
  });

  sock.ev.on('creds.update', saveCreds);

  sock.ev.on('connection.update', async ({ connection, lastDisconnect, qr }) => {
    try {
      if (connection) console.log('WhatsApp connection state:', connection);
      if (qr) {
        failStreak = 0;
        latestQr = await QRCode.toDataURL(qr);
        console.log('QR ready: open /qr?key=YOUR_API_KEY in a browser and scan it.');
      }
      if (connection === 'open') {
        isConnected = true;
        failStreak = 0;
        latestQr = null;
        console.log('WhatsApp connected. Session is stored in MongoDB.');
      }
      if (connection === 'close') {
        isConnected = false;
        const code = lastDisconnect?.error?.output?.statusCode;
        console.log('WhatsApp closed. code:', code, '| reason:', lastDisconnect?.error?.message);
        if (code === DisconnectReason.loggedOut) {
          console.log('Logged out from the phone. Clearing session; a new QR will appear.');
          await db.collection('wa_auth_state').deleteMany({});
        }
        failStreak += 1;
        if (failStreak > 8) {
          console.log('Too many failed connection attempts. Pausing 10 minutes to avoid getting the number flagged.');
          failStreak = 0;
          scheduleReconnect(10 * 60_000);
        } else {
          // gentle backoff: 3s, 6s, 12s ... up to 60s (never hammer WhatsApp)
          scheduleReconnect(Math.min(60_000, 3000 * 2 ** (failStreak - 1)));
        }
      }
    } catch (e) {
      console.error('connection.update error:', e.message);
    }
  });

  // User-initiated flow: user sends "VERIFY <sessionId>" from the wa.me link
  sock.ev.on('messages.upsert', async ({ messages, type }) => {
    if (type !== 'notify') return;
    for (const msg of messages) {
      try {
        if (msg.key.fromMe || !msg.message) continue;
        const text = msg.message.conversation || msg.message.extendedTextMessage?.text || '';
        const match = text.trim().match(/^VERIFY\s+([a-zA-Z0-9_-]{8,64})$/i);
        if (!match) continue;

        const sessionId = match[1];
        const replyJid = msg.key.remoteJid;
        // Newer WhatsApp may use @lid ids; the real phone is then in senderPn
        const phoneJid =
          msg.key.senderPn || (replyJid.endsWith('@s.whatsapp.net') ? replyJid : null);
        const phone = phoneJid ? phoneJid.split('@')[0] : null;

        const pending = await db.collection('wa_sessions').findOne({ _id: sessionId, status: 'pending' });
        if (!pending) continue;

        await issueOtp(sessionId, { phone }, replyJid, false);
        await db.collection('wa_sessions').updateOne({ _id: sessionId }, { $set: { status: 'sent', phone } });
      } catch (e) {
        console.error('VERIFY handler error:', e.message);
      }
    }
  });
}

// ---------- HTTP ----------
const app = express();
app.set('trust proxy', 1);
app.use(express.json());
app.use(rateLimit({ windowMs: 60_000, limit: 60, standardHeaders: true, legacyHeaders: false }));

const safeEqual = (a, b) => {
  const x = Buffer.from(String(a || ''));
  const y = Buffer.from(String(b || ''));
  return x.length === y.length && crypto.timingSafeEqual(x, y);
};

// API key must be sent in the x-api-key header (never put it in your Android app)
const requireKey = (req, res, next) =>
  safeEqual(req.headers['x-api-key'], API_KEY) ? next() : res.status(401).json({ error: 'Unauthorized' });

const wrap = (fn) => (req, res) =>
  fn(req, res).catch((err) => {
    const status = err.status || 500;
    if (status === 500) console.error(err);
    res.status(status).json({ success: false, error: err.message });
  });

const cleanPhone = (v) => String(v || '').replace(/\D/g, '');

// Keep-alive (point cron-job.org here every 10 minutes)
app.get('/ping', (req, res) => res.json({ status: 'awake', whatsappConnected: isConnected }));

// QR page: the only route that accepts the key in the URL
app.get('/qr', (req, res) => {
  if (!safeEqual(req.query.key, API_KEY)) return res.status(401).send('Unauthorized');
  if (isConnected) return res.send('<h3>WhatsApp is connected. No scan needed.</h3>');
  if (!latestQr) return res.status(503).send('<h3>QR not ready yet. Refresh in a few seconds.</h3>');
  res.send(`<html><head><meta http-equiv="refresh" content="20"></head>
    <body style="display:flex;flex-direction:column;align-items:center;font-family:sans-serif;margin-top:40px">
    <h2>WhatsApp &rarr; Linked devices &rarr; Link a device</h2>
    <img src="${latestQr}" width="300" height="300"/></body></html>`);
});

// A) Direct OTP to a phone number (your backend calls this)
app.post('/request-otp', requireKey, wrap(async (req, res) => {
  const phone = cleanPhone(req.body.phone);
  if (phone.length < 10) throw new HttpError(400, 'Valid phone required');
  await issueOtp(phone, { phone }, `${phone}@s.whatsapp.net`, true);
  res.json({ success: true });
}));

// B) User-initiated flow: create a session and return the wa.me link
app.post('/start-session', requireKey, wrap(async (req, res) => {
  if (!WA_NUMBER) throw new HttpError(500, 'WA_NUMBER env var not set');
  const sessionId = crypto.randomBytes(8).toString('hex');
  await db.collection('wa_sessions').insertOne({ _id: sessionId, status: 'pending', createdAt: new Date() });
  res.json({
    sessionId,
    link: `https://wa.me/${cleanPhone(WA_NUMBER)}?text=${encodeURIComponent('VERIFY ' + sessionId)}`,
  });
}));

app.get('/session-status/:id', requireKey, wrap(async (req, res) => {
  const s = await db.collection('wa_sessions').findOne({ _id: req.params.id });
  res.json({ status: s ? s.status : 'not_found' }); // pending | sent | not_found
}));

// Verify (phone from flow A, or sessionId from flow B)
app.post('/verify-otp', requireKey, wrap(async (req, res) => {
  const key = req.body.sessionId ? String(req.body.sessionId) : cleanPhone(req.body.phone);
  const code = String(req.body.otp || '').trim();
  if (!key || !code) throw new HttpError(400, 'phone or sessionId, and otp required');

  const col = db.collection('otps');
  const rec = await col.findOne({ _id: key });
  if (!rec || rec.expiresAt < new Date()) throw new HttpError(400, 'OTP expired or not found');
  if (rec.attempts >= MAX_ATTEMPTS) {
    await col.deleteOne({ _id: key });
    throw new HttpError(429, 'Too many wrong attempts. Request a new OTP.');
  }
  if (!safeEqual(hashOtp(code), rec.hash)) {
    await col.updateOne({ _id: key }, { $inc: { attempts: 1 } });
    throw new HttpError(400, 'Invalid OTP');
  }
  await col.deleteOne({ _id: key });
  if (req.body.sessionId) {
    await db.collection('wa_sessions').updateOne({ _id: key }, { $set: { status: 'verified' } });
  }
  res.json({ valid: true, phone: rec.phone || null });
}));

// Push notification via FCM (optional)
app.post('/send-push', requireKey, wrap(async (req, res) => {
  if (!admin) throw new HttpError(500, 'FIREBASE_SERVICE_ACCOUNT not set');
  const { fcmToken, title, body, chatId } = req.body;
  if (!fcmToken) throw new HttpError(400, 'fcmToken required');
  await admin.messaging().send({
    token: fcmToken,
    android: { priority: 'high' },
    data: { title: title || '', body: body || '', chatId: chatId || '' },
  });
  res.json({ success: true });
}));

process.on('unhandledRejection', (e) => console.error('unhandledRejection:', e));

(async () => {
  await mongoClient.connect();
  db = mongoClient.db('universchat_otp');
  await db.collection('otps').createIndex({ expiresAt: 1 }, { expireAfterSeconds: 0 });
  await db.collection('wa_sessions').createIndex({ createdAt: 1 }, { expireAfterSeconds: 900 });

  const PORT = process.env.PORT || 3000;
  app.listen(PORT, () => {
    console.log(`Server listening on port ${PORT}`);
    startWhatsApp().catch((e) => {
      console.error('WhatsApp start failed:', e.message);
      scheduleReconnect(10_000);
    });
  });
})().catch((err) => {
  console.error('Fatal startup error:', err.message);
  if (err.code === 8000 || /auth/i.test(err.message)) {
    console.error('HINT: MongoDB rejected the username/password. Compare the "Mongo check" line above with the user in Atlas > Database Access (same project as your cluster), and use a letters-and-numbers-only password.');
  }
  process.exit(1);
});
