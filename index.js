const {
  default: makeWASocket,
  DisconnectReason,
  initAuthCreds,
  BufferJSON,
  proto,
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
let authCol;

async function start() {
  const { state, saveCreds } = await useMongoAuthState(authCol);
  sock = makeWASocket({ auth: state, logger: pino({ level: 'silent' }) });

  sock.ev.on('creds.update', saveCreds);
  sock.ev.on('connection.update', async ({ connection, lastDisconnect, qr }) => {
    if (qr) lastQR = qr;
    if (connection === 'open') {
      connected = true;
      lastQR = null;
      console.log('WhatsApp connected');
    }
    if (connection === 'close') {
      connected = false;
      const code = lastDisconnect?.error?.output?.statusCode;
      if (code === DisconnectReason.loggedOut) {
        console.log('Logged out. Clearing session, open /qr to scan again.');
        await authCol.deleteMany({});
      }
      setTimeout(start, 3000);
    }
  });
}

// ---------- API ----------
const app = express();
app.use(express.json());

const otps = new Map(); // phone -> { code, expires, tries, sentAt }

// keep-alive route for UptimeRobot
app.get('/', (req, res) => res.send('ok'));

// scan QR in browser: https://YOUR-APP.onrender.com/qr?key=YOUR_API_KEY
app.get('/qr', async (req, res) => {
  if (req.query.key !== API_KEY) return res.status(401).send('unauthorized');
  if (connected) return res.send('Already connected to WhatsApp');
  if (!lastQR) return res.send('QR not ready yet, refresh in a few seconds');
  const img = await QRCode.toDataURL(lastQR);
  res.send(`<meta http-equiv="refresh" content="20"><img src="${img}" width="300">`);
});

function auth(req, res, next) {
  if (req.headers['x-api-key'] !== API_KEY) return res.status(401).json({ error: 'unauthorized' });
  next();
}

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

// ---------- boot ----------
(async () => {
  const mongo = new MongoClient(MONGO_URL);
  await mongo.connect();
  authCol = mongo.db('whatsapp').collection('auth');
  app.listen(PORT, () => console.log('API on :' + PORT));
  start();
})();
