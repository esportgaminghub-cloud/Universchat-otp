const {
  default: makeWASocket,
  DisconnectReason,
  initAuthCreds,
  BufferJSON,
  proto,
  fetchLatestBaileysVersion,
} = require('@whiskeysockets/baileys');
const { MongoClient } = require('mongodb');
const express = require('express');
const QRCode = require('qrcode');
const crypto = require('crypto');
const pino = require('pino');

const MONGO_URL = process.env.MONGO_URL; // from MongoDB Atlas
const API_KEY = process.env.API_KEY;     // your own secret password
const PORT = process.env.PORT || 3000;

if (!MONGO_URL || !API_KEY) {
  console.error('Set MONGO_URL and API_KEY environment variables');
  process.exit(1);
}

// never let a random error kill the server
process.on('uncaughtException', (e) => console.error('uncaughtException:', e));
process.on('unhandledRejection', (e) => console.error('unhandledRejection:', e));

// ---------- WhatsApp session stored in MongoDB ----------
async function useMongoAuthState(col) {
  const write = (data, id) =>
    col.replaceOne({ _id: id }, { _id: id, v: JSON.stringify(data, BufferJSON.replacer) }, { upsert: true });
  const read = async (id) => {
    const d = await col.findOne({ _id: id });
    return d ? JSON.parse(d.v, BufferJSON.reviver) : null;
  };
  const remove = (id) => col.deleteOne({ _id: id });

  const creds = (await read('creds')) || initAuthCreds();

  return {
    state: {
      creds,
      keys: {
        get: async (type, ids) => {
          const data = {};
          await Promise.all(
            ids.map(async (id) => {
              let v = await read(`${type}-${id}`);
              if (type === 'app-state-sync-key' && v) v = proto.Message.AppStateSyncKeyData.fromObject(v);
              data[id] = v;
            })
          );
          return data;
        },
        set: async (data) => {
          const tasks = [];
          for (const cat in data) {
            for (const id in data[cat]) {
              const v = data[cat][id];
              const key = `${cat}-${id}`;
              tasks.push(v ? write(v, key) : remove(key));
            }
          }
          await Promise.all(tasks);
        },
      },
    },
    saveCreds: () => write(creds, 'creds'),
  };
}

let sock;
let lastQR = null;
let connected = false;
let lastStatus = 'starting...';
let authCol;
let starting = false;

async function start() {
  if (starting) return;
  starting = true;
  try {
    const { state, saveCreds } = await useMongoAuthState(authCol);

    let version;
    try {
      ({ version } = await fetchLatestBaileysVersion());
      console.log('Using WA version', version.join('.'));
    } catch (e) {
      console.log('Could not fetch latest WA version, using default:', e.message);
    }

    sock = makeWASocket({
      ...(version ? { version } : {}),
      auth: state,
      logger: pino({ level: 'silent' }),
      browser: ['Ubuntu', 'Chrome', '22.04'],
      markOnlineOnConnect: false,
    });

    sock.ev.on('creds.update', saveCreds);

    sock.ev.on('connection.update', async ({ connection, lastDisconnect, qr }) => {
      if (qr) {
        lastQR = qr;
        lastStatus = 'QR ready - scan it';
        console.log('QR ready');
      }
      if (connection === 'open') {
        connected = true;
        lastQR = null;
        lastStatus = 'connected';
        console.log('WhatsApp connected');
      }
      if (connection === 'close') {
        connected = false;
        const code = lastDisconnect?.error?.output?.statusCode;
        const msg = lastDisconnect?.error?.message;
        lastStatus = `closed (code ${code}: ${msg})`;
        console.log('Connection closed, code:', code, msg);

        if (code === DisconnectReason.loggedOut) {
          console.log('Logged out. Clearing session. Open /qr to scan again.');
          await authCol.deleteMany({});
        }
        setTimeout(start, 5000);
      }
    });
  } catch (e) {
    console.error('start() failed:', e);
    lastStatus = 'start failed: ' + e.message;
    setTimeout(start, 10000);
  } finally {
    starting = false;
  }
}

// ---------- API ----------
const app = express();
app.use(express.json());

const otps = new Map(); // phone -> { code, expires, tries, sentAt }

function auth(req, res, next) {
  if (req.headers['x-api-key'] !== API_KEY) return res.status(401).json({ error: 'unauthorized' });
  next();
}

// keep-alive route for UptimeRobot
app.get('/', (req, res) => res.send('ok'));

// status page: https://YOUR-APP.onrender.com/status?key=YOUR_API_KEY
app.get('/status', (req, res) => {
  if (req.query.key !== API_KEY) return res.status(401).send('unauthorized');
  res.json({ connected, status: lastStatus, qrReady: !!lastQR });
});

// scan QR in browser: https://YOUR-APP.onrender.com/qr?key=YOUR_API_KEY
app.get('/qr', async (req, res) => {
  if (req.query.key !== API_KEY) return res.status(401).send('unauthorized');
  if (connected) return res.send('Already connected to WhatsApp');
  if (!lastQR) return res.send(`QR not ready yet. Status: ${lastStatus}. This page refreshes itself.<meta http-equiv="refresh" content="5">`);
  const img = await QRCode.toDataURL(lastQR);
  res.send(`<meta http-equiv="refresh" content="20"><h3>Scan with WhatsApp > Linked devices</h3><img src="${img}" width="300">`);
});

// link with a code instead of QR (easier on one phone):
// https://YOUR-APP.onrender.com/pair?key=YOUR_API_KEY&phone=919876543210
// then WhatsApp > Linked devices > Link a device > Link with phone number instead > type the code
app.get('/pair', async (req, res) => {
  if (req.query.key !== API_KEY) return res.status(401).send('unauthorized');
  if (connected) return res.send('Already connected to WhatsApp');
  const phone = String(req.query.phone || '').replace(/\D/g, '');
  if (phone.length < 10) return res.status(400).send('add &phone=91XXXXXXXXXX (with country code)');
  if (!sock) return res.status(503).send('not ready, try again in 10 seconds');
  try {
    const code = await sock.requestPairingCode(phone);
    res.send(`<h2>Your pairing code: ${code}</h2><p>WhatsApp > Linked devices > Link a device > Link with phone number instead</p>`);
  } catch (e) {
    res.status(500).send('failed: ' + e.message + ' (wait 10 seconds and try again)');
  }
});

app.post('/send-otp', auth, async (req, res) => {
  if (!connected) return res.status(503).json({ error: 'whatsapp not connected' });

  const phone = String(req.body.phone || '').replace(/\D/g, ''); // e.g. 919876543210
  if (phone.length < 10) return res.status(400).json({ error: 'bad number' });

  const prev = otps.get(phone);
  if (prev && Date.now() - prev.sentAt < 60000)
    return res.status(429).json({ error: 'wait a minute' });

  const code = crypto.randomInt(100000, 1000000).toString();
  otps.set(phone, { code, sentAt: Date.now(), expires: Date.now() + 5 * 60 * 1000, tries: 0 });

  try {
    await sock.sendMessage(phone + '@s.whatsapp.net', {
      text: `Your verification code is ${code}. It expires in 5 minutes. Don't share it with anyone.`,
    });
    res.json({ ok: true });
  } catch (e) {
    console.error(e);
    res.status(500).json({ error: 'send failed' });
  }
});

app.post('/verify-otp', auth, (req, res) => {
  const phone = String(req.body.phone || '').replace(/\D/g, '');
  const rec = otps.get(phone);
  if (!rec || rec.expires < Date.now()) return res.status(400).json({ error: 'expired' });
  if (++rec.tries > 5) {
    otps.delete(phone);
    return res.status(429).json({ error: 'too many tries' });
  }
  if (rec.code !== String(req.body.code)) return res.status(400).json({ error: 'wrong code' });
  otps.delete(phone);
  res.json({ verified: true });
});

// clean old OTPs every 10 minutes
setInterval(() => {
  const now = Date.now();
  for (const [k, v] of otps) if (v.expires < now) otps.delete(k);
}, 10 * 60 * 1000);

// ---------- boot ----------
(async () => {
  const mongo = new MongoClient(MONGO_URL);
  await mongo.connect();
  console.log('MongoDB connected');
  authCol = mongo.db('whatsapp').collection('auth');
  app.listen(PORT, () => console.log('API on :' + PORT));
  start();
})();
