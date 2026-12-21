// مجلسنا — خادم عام (Node.js بلا تبعيات خارجية)
// REST + WebSocket (تنفيذ أصلي) + إشارات WebRTC + قاعدة JSON ملفية
'use strict';
const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');

const PORT = process.env.PORT || 8080;
const OWNER_CODE = process.env.OWNER_CODE || ''; // رمز تفعيل صاحب التطبيق (لا يُكتب في الكود)
const DB_FILE = process.env.DB_FILE || path.join(__dirname, 'data.json');
const GIFTS = JSON.parse(fs.readFileSync(path.join(__dirname, 'gifts.json'), 'utf8'));
const MAX_BODY = 64 * 1024, MAX_MSG = 2000;

// ---------- قاعدة البيانات ----------
let db = { users: {}, rooms: {}, contests: {}, reports: [], audit: [], seq: 1, salaries: null };
try { db = JSON.parse(fs.readFileSync(DB_FILE, 'utf8')); } catch (e) { /* بداية جديدة */ }
let saveTimer = null;
function save() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    try {
      if (fs.existsSync(DB_FILE)) fs.copyFileSync(DB_FILE, DB_FILE + '.bak');
      fs.writeFileSync(DB_FILE + '.tmp', JSON.stringify(db));
      fs.renameSync(DB_FILE + '.tmp', DB_FILE);
    } catch (e) { console.error('save error', e.message); }
  }, 200);
}
const id = p => p + (db.seq++);
const now = () => Date.now();
const token = () => crypto.randomBytes(24).toString('hex');
const hash = (s, salt) => crypto.scryptSync(s, salt, 32).toString('hex');

// ---------- أدوات ----------
function pubUser(u) { return u && { id: u.id, name: u.name, role: u.role, balance: u.unlimited ? null : u.balance, unlimited: !!u.unlimited, points: u.points, suspended: !!u.suspended }; }
// نظام المقاعد: مدير الغرفة يزيد ويقلل تلقائياً، حد أقصى 40 و60 لغرف صاحب التطبيق
function seatMax(r) {
  const owner = db.users[r.ownerId];
  return (owner && (owner.role === 'owner' || owner.unlimited)) ? 60 : 40;
}
function seatLimit(r) {
  const d = seatMax(r) === 60 ? 60 : (r.seatsExpanded ? 40 : 20);
  const v = parseInt(r.seatCount) || d;
  return Math.max(1, Math.min(seatMax(r), v));
}
function occupiedSeats(r) { return Object.values(r.members).filter(m => m.seat !== null && m.seat !== undefined).length; }
function pubRoom(r) {
  const memberCount = Object.keys(r.members).length, limit = seatLimit(r);
  return { id: r.id, name: r.name, ownerId: r.ownerId, managers: r.managers, managerRequests: (r.managerRequests || []),
    seatLimit: limit, seatMax: seatMax(r), occupiedSeats: occupiedSeats(r), memberCount, seatsExpanded: limit > 20,
    canExpandSeats: limit < seatMax(r),
    members: Object.values(r.members).map(m => ({ userId: m.userId, name: m.name, seat: m.seat, hand: m.hand, muted: m.muted })),
    createdAt: r.createdAt };
}
function audit(actor, action, detail) { db.audit.push({ at: now(), actor, action, detail }); if (db.audit.length > 500) db.audit.shift(); }
function tx(u, amount, label) { u.txs.push({ at: now(), amount, label }); if (u.txs.length > 200) u.txs.shift(); }
function charge(u, amount, label) { // خصم مع مراعاة الرصيد الذي لا ينفد
  if (!u.unlimited) { if (u.balance < amount) return false; u.balance -= amount; }
  tx(u, -amount, label + (u.unlimited ? ' (رصيد صاحب التطبيق لا ينفد)' : '')); return true;
}
function credit(u, amount, label) { if (!u.unlimited) u.balance += amount; tx(u, amount, label); }


// رواتب الأعضاء والمدراء بالمال الذهبي (عملات افتراضية داخل التطبيق، لا مال حقيقي)
function salaryState() {
  if (!db.salaries || typeof db.salaries !== 'object') db.salaries = {};
  db.salaries.roles = Object.assign({ user: 1000, roomManager: 5000, mod: 10000, admin: 20000 }, db.salaries.roles || {});
  db.salaries.paid = db.salaries.paid || {}; db.salaries.lastPaid = db.salaries.lastPaid || {}; db.salaries.individual = db.salaries.individual || {};
  return db.salaries;
}
function salaryRoleOf(u) {
  if (u.role === 'admin') return 'admin';
  if (u.role === 'mod') return 'mod';
  if (Object.values(db.rooms).some(r => (r.managers || []).includes(u.id))) return 'roomManager';
  return 'user';
}
function salaryOf(u) { const st = salaryState(); const ind = st.individual[u.id]; return (typeof ind === 'number' && isFinite(ind)) ? ind : (st.roles[salaryRoleOf(u)] || 0); }
function salaryMonth() { const d = new Date(); return d.getFullYear() + '-' + String(d.getMonth() + 1).padStart(2, '0'); }
function salaryTable() { const st = salaryState(), month = salaryMonth();
  return Object.values(db.users).filter(u => u.role !== 'owner').map(u => ({
    userId: u.id, name: u.name, role: salaryRoleOf(u), salary: salaryOf(u),
    individual: typeof st.individual[u.id] === 'number',
    lastPaid: st.lastPaid[u.id] || null, due: st.paid[u.id] !== month })); }

// ---------- WebSocket (تنفيذ أصلي مبسط) ----------
const clients = new Map(); // ws -> {userId, roomId}
function wsSend(ws, obj) {
  const data = Buffer.from(JSON.stringify(obj));
  const len = data.length; let head;
  if (len < 126) { head = Buffer.from([0x81, len]); }
  else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x81; head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x81; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  try { ws.write(Buffer.concat([head, data])); } catch (e) {}
}
function broadcast(roomId, obj, exceptWs) {
  for (const [ws, c] of clients) if (c.roomId === roomId && ws !== exceptWs) wsSend(ws, obj);
}
function handleWsMessage(ws, c, msg) {
  const u = db.users[c.userId]; if (!u || u.suspended) return;
  const room = db.rooms[c.roomId];
  if (msg.type === 'chat' && room) {
    const text = String(msg.text || '').slice(0, MAX_MSG).trim(); if (!text) return;
    const m = room.members[u.id]; if (m && m.muted) return wsSend(ws, { type: 'error', error: 'أنت مكتوم في هذه الغرفة' });
    const payload = { type: 'chat', roomId: room.id, from: { id: u.id, name: u.name }, text, at: now() };
    room.messages.push(payload); if (room.messages.length > 100) room.messages.shift();
    broadcast(room.id, payload); save();
  } else if (msg.type === 'rtc' && room) { // إشارات WebRTC: offer/answer/ice إلى عضو محدد
    if (!['offer', 'answer', 'ice'].includes(msg.kind) || !room.members[msg.to]) return;
    for (const [w2, c2] of clients) if (c2.userId === msg.to && c2.roomId === room.id)
      wsSend(w2, { type: 'rtc', kind: msg.kind, from: u.id, data: msg.data });
  } else if (msg.type === 'hand' && room && room.members[u.id]) {
    room.members[u.id].hand = !!msg.up;
    broadcast(room.id, { type: 'room', room: pubRoom(room) }); save();
  }
}
function upgradeWs(req, socket) {
  const url = new URL(req.url, 'http://x');
  const t = url.searchParams.get('token');
  const u = Object.values(db.users).find(x => x.token === t);
  if (!u || u.suspended) { socket.destroy(); return; }
  const key = req.headers['sec-websocket-key'];
  const accept = crypto.createHash('sha1').update(key + '258EAFA5-E914-47DA-95CA-C5AB0DC85B11').digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  const c = { userId: u.id, roomId: url.searchParams.get('room') || null };
  clients.set(socket, c);
  wsSend(socket, { type: 'hello', user: pubUser(u) });
  let buf = Buffer.alloc(0);
  socket.on('data', chunk => {
    buf = Buffer.concat([buf, chunk]);
    while (buf.length >= 2) {
      const op = buf[0] & 0x0f, masked = buf[1] & 0x80; let len = buf[1] & 0x7f, off = 2;
      if (len === 126) { if (buf.length < 4) return; len = buf.readUInt16BE(2); off = 4; }
      else if (len === 127) { if (buf.length < 10) return; len = Number(buf.readBigUInt64BE(2)); off = 10; }
      if (len > MAX_BODY) { socket.destroy(); return; }
      const maskLen = masked ? 4 : 0;
      if (buf.length < off + maskLen + len) return;
      let payload = buf.slice(off + maskLen, off + maskLen + len);
      if (masked) { const mask = buf.slice(off, off + 4); payload = Buffer.from(payload.map((b, i) => b ^ mask[i % 4])); }
      buf = buf.slice(off + maskLen + len);
      if (op === 8) { socket.end(); return; }
      if (op === 9) { try { socket.write(Buffer.from([0x8a, 0])); } catch (e) {} continue; }
      if (op === 1) { try { handleWsMessage(socket, c, JSON.parse(payload.toString())); } catch (e) {} }
    }
  });
  const cleanup = () => { clients.delete(socket); };
  socket.on('close', cleanup); socket.on('error', cleanup);
}

// ---------- HTTP API ----------
function json(res, code, obj) { const b = JSON.stringify(obj); res.writeHead(code, { 'Content-Type': 'application/json; charset=utf-8', 'Access-Control-Allow-Origin': '*', 'Access-Control-Allow-Headers': 'Content-Type,Authorization', 'Access-Control-Allow-Methods': 'GET,POST,OPTIONS' }); res.end(b); }
function auth(req) { const t = (req.headers.authorization || '').replace('Bearer ', ''); return Object.values(db.users).find(u => u.token === t) || null; }
const isAdmin = u => u && ['owner', 'admin', 'mod'].includes(u.role);
const canManageRoom = (u, r) => u && (isAdmin(u) || r.ownerId === u.id || r.managers.includes(u.id));

const server = http.createServer((req, res) => {
  if (req.method === 'OPTIONS') return json(res, 200, {});
  const url = new URL(req.url, 'http://x'); const p = url.pathname;
  let body = '';
  req.on('data', d => { body += d; if (body.length > MAX_BODY) req.destroy(); });
  req.on('end', () => {
    let b = {}; try { b = body ? JSON.parse(body) : {}; } catch (e) { return json(res, 400, { error: 'JSON غير صالح' }); }
    const me = auth(req);
    const need = () => { if (!me) { json(res, 401, { error: 'سجّل الدخول أولاً' }); return true; } if (me.suspended) { json(res, 403, { error: 'الحساب موقوف' }); return true; } return false; };
    try {
      // صحة الخادم وكتالوج الهدايا
      if (p === '/health') return json(res, 200, { ok: true, app: 'مجلسنا', gifts: GIFTS.length, users: Object.keys(db.users).length, rooms: Object.keys(db.rooms).length });
      if (p === '/gifts') return json(res, 200, { gifts: GIFTS });

      // الحسابات
      if (p === '/auth/register' && req.method === 'POST') {
        const name = String(b.name || '').trim().slice(0, 40), pin = String(b.pin || '');
        if (name.length < 2 || pin.length < 4) return json(res, 400, { error: 'الاسم ورمز دخول من 4 أرقام على الأقل' });
        if (Object.values(db.users).some(u => u.name === name)) return json(res, 409, { error: 'الاسم مستخدم، اختر غيره أو سجّل الدخول' });
        const salt = crypto.randomBytes(8).toString('hex');
        const u = { id: id('u'), name, salt, pinHash: hash(pin, salt), token: token(), role: 'user',
          balance: 20000, points: 0, unlimited: false, suspended: false, blocked: [], txs: [], createdAt: now() };
        tx(u, 20000, 'هدية المبتدئين 🎁');
        db.users[u.id] = u; save();
        return json(res, 201, { token: u.token, user: pubUser(u) });
      }
      if (p === '/auth/login' && req.method === 'POST') {
        const u = Object.values(db.users).find(x => x.name === String(b.name || '').trim());
        if (!u || hash(String(b.pin || ''), u.salt) !== u.pinHash) return json(res, 401, { error: 'الاسم أو الرمز غير صحيح' });
        u.token = token(); save();
        return json(res, 200, { token: u.token, user: pubUser(u) });
      }
      if (p === '/me') { if (need()) return; return json(res, 200, { user: pubUser(me), txs: me.txs.slice(-50).reverse() }); }

      // تفعيل صاحب التطبيق برمز خاص من متغير البيئة
      if (p === '/owner/activate' && req.method === 'POST') {
        if (need()) return;
        if (!OWNER_CODE) return json(res, 503, { error: 'رمز صاحب التطبيق غير مضبوط في الخادم' });
        if (String(b.code || '') !== OWNER_CODE) return json(res, 403, { error: 'الرمز غير صحيح' });
        me.role = 'owner'; me.unlimited = true; audit(me.name, 'owner-activate', ''); save();
        return json(res, 200, { user: pubUser(me) });
      }

      // الغرف
      if (p === '/rooms' && req.method === 'GET') return json(res, 200, { rooms: Object.values(db.rooms).map(pubRoom) });
      if (p === '/rooms' && req.method === 'POST') {
        if (need()) return;
        const name = String(b.name || '').trim().slice(0, 60); if (!name) return json(res, 400, { error: 'اسم الغرفة مطلوب' });
        const r = { id: id('r'), name, ownerId: me.id, managers: [], managerRequests: [], members: {}, messages: [], seatsExpanded: false, seatCount: (me.role === 'owner' || me.unlimited) ? 60 : 20, createdAt: now() };
        r.members[me.id] = { userId: me.id, name: me.name, seat: 0, hand: false, muted: false };
        db.rooms[r.id] = r; save();
        return json(res, 201, { room: pubRoom(r) });
      }
      const roomMatch = p.match(/^\/rooms\/([^/]+)\/(join|leave|seat|expand-seats|set-seats|kick|mute|manager|manager-request|manager-request-decide)$/);
      if (roomMatch && req.method === 'POST') {
        if (need()) return;
        const r = db.rooms[roomMatch[1]]; if (!r) return json(res, 404, { error: 'الغرفة غير موجودة' });
        const act = roomMatch[2];
        if (act === 'join') {
          if (r.banned && r.banned.includes(me.id)) return json(res, 403, { error: 'أنت محظور من هذه الغرفة' });
          if (!r.members[me.id]) r.members[me.id] = { userId: me.id, name: me.name, seat: null, hand: false, muted: false };
        } else if (act === 'leave') { delete r.members[me.id]; }
        else if (act === 'seat') {
          const m = r.members[me.id]; if (!m) return json(res, 400, { error: 'انضم للغرفة أولاً' });
          const limit = seatLimit(r);
          if (b.seat !== null && (parseInt(b.seat) || 0) >= limit)
            return json(res, 409, { error: 'المقاعد الحالية ' + limit + ' فقط', seatLimit: limit });
          const seat = b.seat === null ? null : Math.max(0, parseInt(b.seat) || 0);
          if (seat !== null && Object.values(r.members).some(x => x.seat === seat && x.userId !== me.id)) return json(res, 409, { error: 'المقعد مشغول' });
          m.seat = seat; m.hand = false;
        } else if (act === 'expand-seats' || act === 'set-seats') { // مدير الغرفة يزيد/يقلل المقاعد مباشرة
          if (!canManageRoom(me, r)) return json(res, 403, { error: 'تغيير المقاعد بيد مدير الغرفة' });
          const target = act === 'expand-seats' ? 40 : parseInt(b.seats);
          if (!target || target < 1) return json(res, 400, { error: 'عدد مقاعد غير صحيح' });
          if (target > seatMax(r)) return json(res, 400, { error: 'الحد الأقصى لمقاعد هذه الغرفة ' + seatMax(r), seatMax: seatMax(r) });
          if (target < occupiedSeats(r)) return json(res, 409, { error: 'لا يمكن التقليل تحت المقاعد المشغولة حالياً (' + occupiedSeats(r) + ')', occupiedSeats: occupiedSeats(r) });
          r.seatCount = target; r.seatsExpanded = target > 20;
          audit(me.name, 'set-seats', r.name + ' -> ' + target);
        } else if (act === 'manager-request') { // طلب إدارة الغرفة بانتظار سماح صاحب الغرفة/صاحب التطبيق
          if (!r.members[me.id]) return json(res, 400, { error: 'انضم للغرفة أولاً' });
          if (r.ownerId === me.id) return json(res, 400, { error: 'أنت صاحب الغرفة أصلاً' });
          if (r.managers.includes(me.id)) return json(res, 400, { error: 'أنت مدير غرفة أصلاً' });
          r.managerRequests = r.managerRequests || [];
          if (r.managerRequests.some(q => q.userId === me.id && q.status === 'pending'))
            return json(res, 409, { error: 'يوجد طلب معلق منك بانتظار الموافقة' });
          r.managerRequests.unshift({ userId: me.id, name: me.name, status: 'pending', at: now() });
          audit(me.name, 'manager-request', r.name);
        } else if (act === 'manager-request-decide') { // القبول/الرفض بيد صاحب الغرفة أو صاحب التطبيق/الإدارة
          if (!(r.ownerId === me.id || isAdmin(me))) return json(res, 403, { error: 'الموافقة بيد صاحب الغرفة أو صاحب التطبيق' });
          r.managerRequests = r.managerRequests || [];
          const q = r.managerRequests.find(x => x.userId === String(b.userId || '') && x.status === 'pending');
          if (!q) return json(res, 404, { error: 'لا طلب معلق لهذا العضو' });
          q.status = b.accept ? 'accepted' : 'rejected'; q.decidedBy = me.name; q.decidedAt = now();
          if (b.accept && !r.managers.includes(q.userId)) r.managers.push(q.userId);
          audit(me.name, b.accept ? 'manager-request-accept' : 'manager-request-reject', q.name + ' (' + r.name + ')');
        } else { // kick / mute / manager تحتاج صلاحية إدارة الغرفة
          if (!canManageRoom(me, r)) return json(res, 403, { error: 'لا صلاحية لك في هذه الغرفة' });
          const target = String(b.userId || '');
          if (act === 'kick' && r.members[target]) { delete r.members[target]; if (b.ban) { r.banned = r.banned || []; r.banned.push(target); } }
          if (act === 'mute' && r.members[target]) r.members[target].muted = !!b.muted;
          if (act === 'manager') { if (b.add && !r.managers.includes(target)) r.managers.push(target); if (!b.add) r.managers = r.managers.filter(x => x !== target); }
        }
        broadcast(r.id, { type: 'room', room: pubRoom(r) }); save();
        return json(res, 200, { room: pubRoom(r) });
      }

      // الهدايا
      if (p === '/gifts/send' && req.method === 'POST') {
        if (need()) return;
        const g = GIFTS.find(x => x.id === b.giftId); if (!g) return json(res, 404, { error: 'الهدية غير موجودة' });
        const to = db.users[b.toUserId]; if (!to) return json(res, 404, { error: 'المستلم غير موجود' });
        const count = Math.max(1, Math.min(99, parseInt(b.count) || 1));
        const total = g.price * count;
        if (!charge(me, total, 'هدية ' + g.name + ' ×' + count + ' إلى ' + to.name)) return json(res, 402, { error: 'رصيدك لا يكفي' });
        credit(to, total, 'هدية ' + g.name + ' ×' + count + ' من ' + me.name);
        const payload = { type: 'gift', gift: g, count, total, from: { id: me.id, name: me.name }, to: { id: to.id, name: to.name }, at: now() };
        if (b.roomId && db.rooms[b.roomId]) broadcast(b.roomId, payload);
        save();
        return json(res, 200, { ok: true, balance: me.unlimited ? null : me.balance, gift: payload });
      }

      // تحويل من الرصيد (ذري: تحقق كامل قبل أي خصم)
      if (p === '/wallet/transfer' && req.method === 'POST') {
        if (need()) return;
        const to = db.users[b.toUserId] || Object.values(db.users).find(u => u.name === String(b.toName || '').trim());
        if (!to) return json(res, 404, { error: 'المستلم غير موجود' });
        if (to.id === me.id) return json(res, 400, { error: 'لا يمكن التحويل إلى نفسك' });
        const amount = Math.floor(Number(b.amount));
        if (!amount || amount <= 0 || !Number.isFinite(amount)) return json(res, 400, { error: 'أدخل مبلغاً صحيحاً أكبر من صفر' });
        if (!me.unlimited && me.balance < amount) return json(res, 402, { error: 'رصيدك لا يكفي' });
        if (!charge(me, amount, 'تحويل إلى ' + to.name)) return json(res, 402, { error: 'رصيدك لا يكفي' });
        credit(to, amount, 'تحويل من ' + me.name);
        const payload = { type: 'transfer', amount, from: { id: me.id, name: me.name }, to: { id: to.id, name: to.name }, at: now() };
        if (b.roomId && db.rooms[b.roomId]) broadcast(b.roomId, payload);
        save();
        return json(res, 200, { ok: true, balance: me.unlimited ? null : me.balance, transfer: payload });
      }

      // المسابقات
      if (p === '/contests' && req.method === 'POST') {
        if (need()) return;
        const prize = Math.max(1, parseInt(b.prize) || 0);
        if (!charge(me, prize, 'حجز جائزة مسابقة')) return json(res, 402, { error: 'رصيدك لا يكفي للجائزة' });
        const c = { id: id('c'), title: String(b.title || 'مسابقة').slice(0, 80), roomId: b.roomId || null,
          prize, creatorId: me.id, status: 'open', winnerId: null, createdAt: now() };
        db.contests[c.id] = c; save();
        if (c.roomId) broadcast(c.roomId, { type: 'contest', contest: c });
        return json(res, 201, { contest: c });
      }
      const contestMatch = p.match(/^\/contests\/([^/]+)\/finish$/);
      if (contestMatch && req.method === 'POST') {
        if (need()) return;
        const c = db.contests[contestMatch[1]]; if (!c || c.status !== 'open') return json(res, 404, { error: 'المسابقة غير مفتوحة' });
        if (c.creatorId !== me.id && !isAdmin(me)) return json(res, 403, { error: 'لا صلاحية' });
        const winner = db.users[b.winnerId]; if (!winner) return json(res, 404, { error: 'الفائز غير موجود' });
        c.status = 'finished'; c.winnerId = winner.id; winner.points += 100;
        credit(winner, c.prize, 'جائزة مسابقة «' + c.title + '» 🏆'); save();
        if (c.roomId) broadcast(c.roomId, { type: 'contest', contest: c });
        return json(res, 200, { contest: c });
      }

      // البلاغات والحظر
      if (p === '/reports' && req.method === 'POST') {
        if (need()) return;
        const rep = { id: id('rep'), from: me.id, about: String(b.aboutUserId || ''), reason: String(b.reason || '').slice(0, 500), status: 'open', at: now() };
        db.reports.push(rep); save();
        return json(res, 201, { report: rep });
      }
      if (p === '/block' && req.method === 'POST') {
        if (need()) return;
        const t = String(b.userId || '');
        me.blocked = b.block ? [...new Set([...me.blocked, t])] : me.blocked.filter(x => x !== t);
        save(); return json(res, 200, { blocked: me.blocked });
      }

      // الإدارة
      if (p.startsWith('/admin/')) {
        if (need()) return;
        if (!isAdmin(me)) return json(res, 403, { error: 'للإدارة فقط' });
        if (p === '/admin/overview') return json(res, 200, {
          users: Object.values(db.users).map(pubUser), rooms: Object.values(db.rooms).map(pubRoom),
          contests: Object.values(db.contests), reports: db.reports.slice(-100), audit: db.audit.slice(-100).reverse() });
        if (p === '/admin/user' && req.method === 'POST') {
          const u = db.users[b.userId]; if (!u) return json(res, 404, { error: 'المستخدم غير موجود' });
          if (b.role && me.role === 'owner' && ['user', 'mod', 'admin'].includes(b.role)) u.role = b.role;
          if (typeof b.suspended === 'boolean') u.suspended = b.suspended;
          if (Number.isFinite(b.balanceDelta)) credit(u, b.balanceDelta, 'تعديل رصيد من الإدارة');
          if (b.resetPoints) u.points = 0;
          audit(me.name, 'admin-user', u.name + ' ' + JSON.stringify({ role: b.role, suspended: b.suspended, balanceDelta: b.balanceDelta }));
          save(); return json(res, 200, { user: pubUser(u) });
        }
        if (p === '/admin/salaries' && req.method === 'GET')
          return json(res, 200, { roles: salaryState().roles, month: salaryMonth(), table: salaryTable() });
        if (p === '/admin/salaries/roles' && req.method === 'POST') {
          const st = salaryState();
          ['user', 'roomManager', 'mod', 'admin'].forEach(k => { if (Number.isFinite(b[k])) st.roles[k] = Math.max(0, Math.floor(b[k])); });
          audit(me.name, 'salary-roles', JSON.stringify(st.roles)); save();
          return json(res, 200, { roles: st.roles, table: salaryTable() });
        }
        if (p === '/admin/salaries/individual' && req.method === 'POST') {
          const u = db.users[b.userId]; if (!u) return json(res, 404, { error: 'المستخدم غير موجود' });
          const st = salaryState();
          if (b.amount === null) delete st.individual[u.id];
          else if (Number.isFinite(b.amount) && b.amount >= 0) st.individual[u.id] = Math.floor(b.amount);
          else return json(res, 400, { error: 'مبلغ غير صحيح' });
          audit(me.name, 'salary-individual', u.name + ' -> ' + salaryOf(u)); save();
          return json(res, 200, { table: salaryTable() });
        }
        if (p === '/admin/salaries/pay' && req.method === 'POST') {
          const st = salaryState(), month = salaryMonth(); let paidCount = 0, total = 0;
          Object.values(db.users).forEach(u => {
            if (u.role === 'owner' || st.paid[u.id] === month) return;
            const amt = salaryOf(u); if (amt <= 0) return;
            credit(u, amt, 'راتب شهري ' + month);
            st.paid[u.id] = month; st.lastPaid[u.id] = now(); paidCount++; total += amt;
          });
          audit(me.name, 'salary-pay', month + ': ' + paidCount + ' users, total ' + total); save();
          return json(res, 200, { ok: true, month, paidCount, total, table: salaryTable() });
        }
        if (p === '/admin/report' && req.method === 'POST') {
          const rep = db.reports.find(r => r.id === b.reportId); if (!rep) return json(res, 404, { error: 'البلاغ غير موجود' });
          rep.status = b.status === 'closed' ? 'closed' : 'open';
          audit(me.name, 'admin-report', rep.id + ' ' + rep.status); save();
          return json(res, 200, { report: rep });
        }
        if (p === '/admin/room/delete' && req.method === 'POST') {
          const r = db.rooms[b.roomId]; if (!r) return json(res, 404, { error: 'الغرفة غير موجودة' });
          delete db.rooms[r.id]; audit(me.name, 'admin-room-delete', r.name); save();
          return json(res, 200, { ok: true });
        }
      }
      return json(res, 404, { error: 'غير موجود' });
    } catch (e) { console.error(e); return json(res, 500, { error: 'خطأ في الخادم' }); }
  });
});
server.on('upgrade', (req, socket) => { if (req.url.startsWith('/ws')) upgradeWs(req, socket); else socket.destroy(); });
server.listen(PORT, () => console.log('مجلسنا server listening on :' + PORT + ' gifts=' + GIFTS.length));
