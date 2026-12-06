// Runs automatically after `npm install` (see "postinstall" in package.json).
// WhatsApp has been rejecting Baileys' default "WEB" platform with 405 errors, so identify as MACOS instead.
const fs = require('fs');
const path = require('path');

const file = path.join(__dirname, 'node_modules', '@whiskeysockets', 'baileys', 'lib', 'Utils', 'validate-connection.js');
try {
  const src = fs.readFileSync(file, 'utf8');
  const from = 'proto.ClientPayload.UserAgent.Platform.WEB,';
  const to = 'proto.ClientPayload.UserAgent.Platform.MACOS,';
  if (src.includes(to)) {
    console.log('[patch-baileys] already patched');
  } else if (src.includes(from)) {
    fs.writeFileSync(file, src.replace(from, to));
    console.log('[patch-baileys] patched: UserAgent platform WEB -> MACOS');
  } else {
    console.log('[patch-baileys] pattern not found; Baileys version may differ. Skipping.');
  }
} catch (e) {
  console.log('[patch-baileys] skipped:', e.message);
}
