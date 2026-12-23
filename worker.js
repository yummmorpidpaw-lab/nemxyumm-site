// Cloudflare Worker proxy + permanent mail archive for dodo.nemxyumm.qqc.me DoDoMail (separate from NemxMail).
//
// Why: Resend keeps received mail only 30 days. This Worker copies every mail
// into Yumm's own Cloudflare D1 database (binding: DB) and never deletes it,
// so mail is kept permanently. Archive paths:
//   1. Cron (every 15 min, see wrangler.toml) syncs the Resend receiving list.
//   2. Inbox/message reads archive anything still only on Resend (backfill).
//   3. Optional Resend webhook POST /api/webhook/resend (email.received),
//      verified with RESEND_WEBHOOK_SECRET (Svix signature), archives at once.
// Attachments: metadata is stored in D1; files are copied to R2 only when an
// ATTACHMENTS R2 binding exists (optional, see DEPLOY-PERMANENT.md).
// Secrets: RESEND_API_KEY, APP_TOKEN, RESEND_WEBHOOK_SECRET (optional).
// Vars: DOMAIN (comma-separated receiving domains).
// Without the DB binding the Worker still serves live Resend data (old
// behaviour) but nothing is permanent — deploy must add the binding.
const RESEND = 'https://api.resend.com';

const ALLOWED_ORIGINS = ['https://dodo.nemxyumm.qqc.me', 'https://nemxyumm.qqc.me'];
let _origin = ALLOWED_ORIGINS[0];
function cors() {
  return {
    'Access-Control-Allow-Origin': _origin,
    'Vary': 'Origin',
    'Access-Control-Allow-Headers': 'x-app-token,content-type',
    'Access-Control-Allow-Methods': 'GET,OPTIONS',
  };
}
function json(data, status = 200) {
  return new Response(JSON.stringify(data), {
    status,
    headers: { 'content-type': 'application/json', 'cache-control': 'no-store', ...cors() },
  });
}
async function resend(env, path) {
  const r = await fetch(RESEND + path, {
    headers: { Authorization: `Bearer ${env.RESEND_API_KEY}` },
  });
  if (!r.ok) throw new Error('resend ' + r.status + ' ' + (await r.text()).slice(0, 200));
  return r.json();
}
function domains(env) {
  return String(env.DOMAIN || 'dodo.nemxyumm.qqc.me')
    .split(',').map((x) => x.trim().toLowerCase()).filter(Boolean);
}
function recipientsOf(e) {
  return (Array.isArray(e.to) ? e.to : [e.to])
    .filter(Boolean)
    .map((x) => {
      const m = String(x).toLowerCase().match(/[a-z0-9._%+-]+@[a-z0-9.-]+\.[a-z]{2,}/);
      return m ? m[0] : String(x).trim().toLowerCase();
    })
    .filter(Boolean);
}

// HTML-only mail (e.g. Magicam verification) has empty `text`; derive readable
// text from `html` so codes are visible. Strip script/style/head entirely,
// turn block tags into line breaks, decode entities, collapse blank lines.
function htmlToText(html) {
  if (!html) return '';
  let s = String(html);
  s = s.replace(/<!--[\s\S]*?-->/g, ' ');
  s = s.replace(/<(script|style|head|title|noscript|svg)[\s\S]*?<\/\1\s*>/gi, ' ');
  s = s.replace(/<br\s*\/?>/gi, '\n');
  s = s.replace(/<\/(p|div|tr|li|h[1-6]|table|section|article|header|footer|blockquote)\s*>/gi, '\n');
  s = s.replace(/<\/(td|th)\s*>/gi, ' ');
  s = s.replace(/<li[^>]*>/gi, '\n• ');
  s = s.replace(/<[^>]+>/g, ' ');
  s = s.replace(/&#x([0-9a-fA-F]+);/g, (_, h) => String.fromCodePoint(parseInt(h, 16)));
  s = s.replace(/&#(\d+);/g, (_, n) => String.fromCodePoint(Number(n)));
  const named = { amp: '&', lt: '<', gt: '>', quot: '"', apos: "'", nbsp: ' ', copy: '©', reg: '®', trade: '™', hellip: '…', mdash: '—', ndash: '–', lsquo: '‘', rsquo: '’', ldquo: '“', rdquo: '”' };
  s = s.replace(/&([a-zA-Z]+);/g, (m, name) => (name in named ? named[name] : m));
  return s.split('\n').map((line) => line.replace(/[ \t ]+/g, ' ').trim())
    .filter((line, i, arr) => line || (i > 0 && arr[i - 1]))
    .join('\n').trim();
}
function bodyText(text, html) {
  const t = String(text || '').trim();
  const fromHtml = htmlToText(html);
  if (!t) return fromHtml;
  if (!fromHtml || fromHtml === t) return t;
  const seen = new Set(t.split('\n').map((l) => l.trim()).filter(Boolean));
  const extra = fromHtml.split('\n').filter((l) => l.trim() && !seen.has(l.trim()));
  return extra.length ? t + '\n\n' + extra.join('\n') : t;
}

// ---- D1 archive (no TTL, no cleanup, no DELETE anywhere) ----
let schemaReady = null;
function ensureSchema(env) {
  if (!env.DB) return Promise.resolve(false);
  if (!schemaReady) {
    schemaReady = env.DB.batch([
      env.DB.prepare(`CREATE TABLE IF NOT EXISTS messages (
        id TEXT PRIMARY KEY,
        from_addr TEXT, subject TEXT, text TEXT, html TEXT,
        headers TEXT, message_id TEXT, attachments TEXT,
        created_at TEXT, archived_at TEXT NOT NULL
      )`),
      env.DB.prepare(`CREATE TABLE IF NOT EXISTS recipients (
        message_id TEXT NOT NULL, address TEXT NOT NULL,
        PRIMARY KEY (message_id, address)
      )`),
      env.DB.prepare('CREATE INDEX IF NOT EXISTS idx_recipients_address ON recipients(address)'),
      env.DB.prepare('CREATE INDEX IF NOT EXISTS idx_messages_created ON messages(created_at)'),
    ]).then(() => true).catch((err) => { schemaReady = null; throw err; });
  }
  return schemaReady;
}

async function archiveAttachments(env, email) {
  const meta = Array.isArray(email.attachments) ? email.attachments : [];
  if (!env.ATTACHMENTS || !meta.length) return meta;
  try {
    const list = await resend(env, `/emails/receiving/${email.id}/attachments?limit=100`);
    for (const att of list.data || []) {
      if (!att.download_url) continue;
      const key = `${email.id}/${att.id}-${att.filename || 'file'}`;
      if (await env.ATTACHMENTS.head(key)) continue;
      const r = await fetch(att.download_url);
      if (r.ok) await env.ATTACHMENTS.put(key, r.body, {
        httpMetadata: { contentType: att.content_type || 'application/octet-stream' },
      });
    }
  } catch (_) { /* attachment copy is best-effort; body archive still counts */ }
  return meta;
}

// Fetch one mail from Resend and store it permanently. Returns stored row data.
async function archiveEmail(env, id) {
  if (!env.DB) return null;
  await ensureSchema(env);
  const existing = await env.DB.prepare('SELECT id FROM messages WHERE id=?').bind(id).first();
  if (existing) return existing;
  const e = await resend(env, '/emails/receiving/' + id);
  const attachments = await archiveAttachments(env, e);
  await env.DB.prepare(
    `INSERT OR IGNORE INTO messages
       (id, from_addr, subject, text, html, headers, message_id, attachments, created_at, archived_at)
     VALUES (?,?,?,?,?,?,?,?,?,?)`
  ).bind(
    e.id, e.from || '', e.subject || '', bodyText(e.text, e.html), e.html || '',
    JSON.stringify(e.headers || {}), e.message_id || '',
    JSON.stringify(attachments || []), e.created_at || '',
    new Date().toISOString()
  ).run();
  for (const addr of recipientsOf(e)) {
    await env.DB.prepare('INSERT OR IGNORE INTO recipients (message_id, address) VALUES (?,?)')
      .bind(e.id, addr).run();
  }
  return e;
}

// Archive every mail Resend still holds (optionally for one address).
async function syncFromResend(env, address) {
  if (!env.DB) return 0;
  await ensureSchema(env);
  let after = null, archived = 0;
  for (let page = 0; page < 20; page++) {
    let path = '/emails/receiving?limit=100';
    if (address) path += '&to=' + encodeURIComponent(address);
    if (after) path += '&after=' + encodeURIComponent(after);
    const list = await resend(env, path);
    const items = list.data || [];
    for (const item of items) {
      const have = await env.DB.prepare('SELECT id FROM messages WHERE id=?').bind(item.id).first();
      if (!have) { await archiveEmail(env, item.id); archived++; }
      // Repair recipient rows archived before address normalization existed
      // (display-name form made mail invisible to plain-address inbox queries).
      for (const addr of recipientsOf(item)) {
        await env.DB.prepare('INSERT OR IGNORE INTO recipients (message_id, address) VALUES (?,?)')
          .bind(item.id, addr).run();
      }
    }
    if (!list.has_more || !items.length) break;
    after = items[items.length - 1].id;
  }
  return archived;
}

async function archivedInbox(env, address) {
  if (!env.DB) return [];
  await ensureSchema(env);
  const { results } = await env.DB.prepare(
    `SELECT m.id, m.from_addr AS "from", m.subject, m.created_at
       FROM messages m JOIN recipients r ON r.message_id = m.id
      WHERE r.address = ?
      ORDER BY m.created_at DESC LIMIT 1000`
  ).bind(address).all();
  return results || [];
}

async function archivedMessage(env, id) {
  if (!env.DB) return null;
  await ensureSchema(env);
  const row = await env.DB.prepare('SELECT * FROM messages WHERE id=?').bind(id).first();
  if (!row) return null;
  const { results } = await env.DB.prepare(
    'SELECT address FROM recipients WHERE message_id=?').bind(id).all();
  return {
    id: row.id, from: row.from_addr, to: (results || []).map((r) => r.address),
    subject: row.subject, text: bodyText(row.text, row.html), html: row.html,
    created_at: row.created_at, permanent: true,
  };
}

// ---- Resend webhook signature (Svix HMAC-SHA256) ----
async function verifyWebhook(env, req, rawBody) {
  const secret = env.RESEND_WEBHOOK_SECRET;
  if (!secret) return false;
  const id = req.headers.get('svix-id');
  const ts = req.headers.get('svix-timestamp');
  const sigHeader = req.headers.get('svix-signature') || '';
  if (!id || !ts) return false;
  if (Math.abs(Date.now() / 1000 - Number(ts)) > 300) return false;
  const keyBytes = Uint8Array.from(atob(secret.replace(/^whsec_/, '')), (c) => c.charCodeAt(0));
  const key = await crypto.subtle.importKey('raw', keyBytes, { name: 'HMAC', hash: 'SHA-256' }, false, ['sign']);
  const mac = await crypto.subtle.sign('HMAC', key, new TextEncoder().encode(`${id}.${ts}.${rawBody}`));
  const expected = btoa(String.fromCharCode(...new Uint8Array(mac)));
  return sigHeader.split(' ').some((part) => part.split(',')[1] === expected);
}

export default {
  // Cron: copy new mail into D1 before Resend's 30 days ever matter.
  async scheduled(_event, env, ctx) {
    ctx.waitUntil(syncFromResend(env).catch(() => {}));
  },

  async fetch(req, env, ctx) {
    const o = req.headers.get('origin');
    _origin = ALLOWED_ORIGINS.includes(o) ? o : ALLOWED_ORIGINS[0];
    if (req.method === 'OPTIONS') return new Response(null, { headers: cors() });
    const url = new URL(req.url);
    try {
      // Resend webhook: no app token; Svix signature is the auth.
      if (url.pathname === '/api/webhook/resend' && req.method === 'POST') {
        const raw = await req.text();
        if (!env.RESEND_WEBHOOK_SECRET) return json({ error: 'webhook not configured' }, 503);
        if (!(await verifyWebhook(env, req, raw))) return json({ error: 'bad signature' }, 401);
        const event = JSON.parse(raw);
        if (event.type === 'email.received' && event.data && event.data.email_id) {
          await archiveEmail(env, event.data.email_id);
        }
        return json({ ok: true });
      }

      if (req.headers.get('x-app-token') !== env.APP_TOKEN) return json({ error: 'unauthorized' }, 401);

      if (url.pathname === '/api/inbox') {
        const address = (url.searchParams.get('address') || '').toLowerCase();
        if (!domains(env).some((d) => address.endsWith('@' + d))) return json({ error: 'bad address' }, 400);
        // Backfill anything Resend still has, then serve from the permanent archive.
        let live = [];
        if (ctx && ctx.waitUntil) ctx.waitUntil(syncFromResend(env, address).catch(() => {}));
        try {
          const list = await resend(env, '/emails/receiving?limit=100&to=' + encodeURIComponent(address));
          live = (list.data || [])
            .filter((e) => recipientsOf(e).includes(address))
            .map((e) => ({ id: e.id, from: e.from, subject: e.subject, created_at: e.created_at }));
        } catch (err) {
          if (!env.DB) throw err; // no archive to fall back on
        }
        const archived = await archivedInbox(env, address);
        const byId = new Map();
        for (const item of [...archived, ...live]) if (!byId.has(item.id)) byId.set(item.id, item);
        const items = [...byId.values()]
          .sort((a, b) => String(b.created_at || '').localeCompare(String(a.created_at || '')));
        return json({ items, permanent: !!env.DB });
      }

      const m = url.pathname.match(/^\/api\/message\/([\w-]+)$/);
      if (m) {
        const stored = await archivedMessage(env, m[1]);
        if (stored) return json(stored);
        try { await archiveEmail(env, m[1]); } catch (_) { /* serve live copy below */ }
        const e = await resend(env, '/emails/receiving/' + m[1]);
        return json({
          id: e.id, from: e.from, to: e.to, subject: e.subject,
          text: bodyText(e.text, e.html), html: e.html, created_at: e.created_at, permanent: !!env.DB,
        });
      }

      return json({ error: 'not found' }, 404);
    } catch (err) {
      return json({ error: String((err && err.message) || err) }, 502);
    }
  },
};
