// اختبار محلي: مستخدمان، غرفة، دردشة WebSocket، هدية، مسابقة، إدارة، رصيد لا ينفد
'use strict';
const { spawn } = require('child_process');
const http = require('http'); const crypto = require('crypto');
const PORT = 18080, BASE = 'http://127.0.0.1:' + PORT;
const env = { ...process.env, PORT: String(PORT), OWNER_CODE: '123456', DB_FILE: '/tmp/majlisna-test-data.json' };
require('fs').rmSync('/tmp/majlisna-test-data.json', { force: true });
const srv = spawn('node', ['server.js'], { cwd: __dirname, env });
let out = ''; srv.stdout.on('data', d => out += d); srv.stderr.on('data', d => out += d);
const wait = ms => new Promise(r => setTimeout(r, ms));
async function api(path, body, token) {
  const r = await fetch(BASE + path, { method: body ? 'POST' : 'GET',
    headers: { 'Content-Type': 'application/json', ...(token ? { Authorization: 'Bearer ' + token } : {}) },
    body: body ? JSON.stringify(body) : undefined });
  return { status: r.status, data: await r.json() };
}
function wsConnect(token, room) {
  return new Promise((resolve, reject) => {
    const key = crypto.randomBytes(16).toString('base64');
    const req = http.request({ host: '127.0.0.1', port: PORT, path: '/ws?token=' + token + '&room=' + room,
      headers: { Connection: 'Upgrade', Upgrade: 'websocket', 'Sec-WebSocket-Key': key, 'Sec-WebSocket-Version': '13' } });
    req.on('upgrade', (res, socket) => {
      const msgs = []; let buf = Buffer.alloc(0);
      socket.on('data', chunk => { buf = Buffer.concat([buf, chunk]);
        while (buf.length >= 2) { let len = buf[1] & 0x7f, off = 2;
          if (len === 126) { len = buf.readUInt16BE(2); off = 4; }
          if (buf.length < off + len) break;
          try { msgs.push(JSON.parse(buf.slice(off, off + len).toString())); } catch (e) {}
          buf = buf.slice(off + len); } });
      resolve({ socket, msgs, send(obj) {
        const data = Buffer.from(JSON.stringify(obj)); const mask = crypto.randomBytes(4);
        const head = data.length < 126 ? Buffer.from([0x81, 0x80 | data.length]) : (() => { const h = Buffer.alloc(4); h[0] = 0x81; h[1] = 0x80 | 126; h.writeUInt16BE(data.length, 2); return h; })();
        socket.write(Buffer.concat([head, mask, Buffer.from(data.map((b, i) => b ^ mask[i % 4]))]));
      } });
    });
    req.on('error', reject); req.end();
  });
}
(async () => {
  const results = []; const check = (name, cond) => results.push((cond ? '✅ ' : '❌ ') + name);
  await wait(600);
  const health = await api('/health'); check('health + 126 gifts', health.data.ok && health.data.gifts === 126);
  const a = await api('/auth/register', { name: 'احمد', pin: '1111' });
  const b = await api('/auth/register', { name: 'سارة', pin: '2222' });
  check('register + 20000 gift', a.status === 201 && a.data.user.balance === 20000 && b.data.user.balance === 20000);
  const room = await api('/rooms', { name: 'مجلس الاختبار' }, a.data.token);
  const roomId = room.data.room.id;
  const join = await api('/rooms/' + roomId + '/join', {}, b.data.token);
  check('room create+join', !!roomId && join.data.room.members.length === 2);
  check('base seats 20', room.data.room.seatLimit === 20 && room.data.room.memberCount === 1);
  const seat20 = await api('/rooms/' + roomId + '/seat', { seat: 20 }, b.data.token);
  check('seat beyond 20 rejected', seat20.status === 409);
  const earlyExpand = await api('/rooms/' + roomId + '/set-seats', { seats: 30 }, a.data.token);
  check('manager increases seats anytime', earlyExpand.status === 200 && earlyExpand.data.room.seatLimit === 30);
  const reduce = await api('/rooms/' + roomId + '/set-seats', { seats: 10 }, a.data.token);
  check('manager reduces seats', reduce.status === 200 && reduce.data.room.seatLimit === 10);
  const belowOcc = await api('/rooms/' + roomId + '/set-seats', { seats: 0 }, a.data.token);
  check('invalid seat count rejected', belowOcc.status === 400);
  const aboveMax = await api('/rooms/' + roomId + '/set-seats', { seats: 41 }, a.data.token);
  check('above max 40 rejected', aboveMax.status === 400);
  const badSet = await api('/rooms/' + roomId + '/set-seats', { seats: 40 }, b.data.token);
  check('non-manager cannot set seats', badSet.status === 403);
  await api('/rooms/' + roomId + '/set-seats', { seats: 20 }, a.data.token);
  for (let i = 1; i <= 19; i++) {
    const u = await api('/auth/register', { name: 'عضو' + i, pin: '3333' });
    await api('/rooms/' + roomId + '/join', {}, u.data.token);
  }
  const roomsNow = await api('/rooms');
  const roomNow = roomsNow.data.rooms.find(r => r.id === roomId);
  check('over 20 members can expand', roomNow.memberCount === 21 && roomNow.canExpandSeats === true && roomNow.seatLimit === 20);
  const badExpand = await api('/rooms/' + roomId + '/expand-seats', {}, b.data.token);
  check('non-manager cannot expand', badExpand.status === 403);
  const expanded = await api('/rooms/' + roomId + '/expand-seats', {}, a.data.token);
  check('manager confirms 40 seats', expanded.status === 200 && expanded.data.room.seatLimit === 40);
  const seat39 = await api('/rooms/' + roomId + '/seat', { seat: 39 }, b.data.token);
  check('seat 39 usable after expand', seat39.status === 200);
  const belowOccupied = await api('/rooms/' + roomId + '/set-seats', { seats: 1 }, a.data.token);
  check('reduce below occupied rejected', belowOccupied.status === 409);
  const mgrReq = await api('/rooms/' + roomId + '/manager-request', {}, b.data.token);
  check('manager request pending', mgrReq.status === 200 && mgrReq.data.room.managerRequests.some(q => q.userId === b.data.user.id && q.status === 'pending') && !mgrReq.data.room.managers.includes(b.data.user.id));
  const mgrDup = await api('/rooms/' + roomId + '/manager-request', {}, b.data.token);
  check('duplicate pending request rejected', mgrDup.status === 409);
  const mgrBadDecide = await api('/rooms/' + roomId + '/manager-request-decide', { userId: b.data.user.id, accept: true }, b.data.token);
  check('non-owner cannot approve own request', mgrBadDecide.status === 403);
  const mgrAccept = await api('/rooms/' + roomId + '/manager-request-decide', { userId: b.data.user.id, accept: true }, a.data.token);
  check('room owner approves -> manager', mgrAccept.status === 200 && mgrAccept.data.room.managers.includes(b.data.user.id));
  const mgrSeats = await api('/rooms/' + roomId + '/set-seats', { seats: 35 }, b.data.token);
  check('new manager can set seats', mgrSeats.status === 200 && mgrSeats.data.room.seatLimit === 35);
  await api('/rooms/' + roomId + '/set-seats', { seats: 20 }, a.data.token);
  const wsA = await wsConnect(a.data.token, roomId), wsB = await wsConnect(b.data.token, roomId);
  wsA.send({ type: 'chat', text: 'السلام عليكم' }); await wait(300);
  check('websocket chat A->B', wsB.msgs.some(m => m.type === 'chat' && m.text === 'السلام عليكم'));
  wsA.send({ type: 'rtc', kind: 'offer', to: b.data.user.id, data: { sdp: 'fake-offer' } }); await wait(300);
  check('webrtc signaling relay', wsB.msgs.some(m => m.type === 'rtc' && m.kind === 'offer'));
  const gifts = await api('/gifts');
  const kingdom = gifts.data.gifts.find(g => g.name === 'برج المملكة');
  check('kingdom tower 6500', kingdom && kingdom.price === 6500);
  const sent = await api('/gifts/send', { giftId: kingdom.id, toUserId: b.data.user.id, count: 2, roomId }, a.data.token);
  await wait(200);
  check('gift send deduct+announce', sent.data.balance === 20000 - 13000 && wsB.msgs.some(m => m.type === 'gift' && m.total === 13000));
  const meB = await api('/me', null, b.data.token);
  check('recipient credited', meB.data.user.balance === 20000 + 13000);
  const contest = await api('/contests', { title: 'مسابقة', prize: 1000, roomId }, a.data.token);
  const fin = await api('/contests/' + contest.data.contest.id + '/finish', { winnerId: b.data.user.id }, a.data.token);
  const meB2 = await api('/me', null, b.data.token);
  check('contest prize paid', fin.data.contest.status === 'finished' && meB2.data.user.balance === 34000);
  const tr = await api('/wallet/transfer', { toUserId: b.data.user.id, amount: 2000, roomId }, a.data.token);
  await wait(200);
  const meB3 = await api('/me', null, b.data.token);
  check('transfer deduct+credit+announce', tr.status === 200 && tr.data.balance === 4000 && meB3.data.user.balance === 36000 && wsB.msgs.some(m => m.type === 'transfer' && m.amount === 2000));
  const trBad = await api('/wallet/transfer', { toUserId: b.data.user.id, amount: 99999 }, a.data.token);
  check('transfer insufficient rejected', trBad.status === 402);
  const trSelf = await api('/wallet/transfer', { toUserId: a.data.user.id, amount: 100 }, a.data.token);
  check('transfer to self rejected', trSelf.status === 400);
  const own = await api('/owner/activate', { code: '123456' }, a.data.token);
  check('owner activate unlimited', own.data.user.unlimited === true && own.data.user.balance === null);
  const big = await api('/gifts/send', { giftId: kingdom.id, toUserId: b.data.user.id, count: 99, roomId }, a.data.token);
  check('unlimited never runs out', big.status === 200 && big.data.balance === null);
  const ownerRoom = await api('/rooms', { name: 'غرفة صاحب التطبيق' }, a.data.token);
  check('owner room 60 seats', ownerRoom.data.room.seatLimit === 60);
  const seat59 = await api('/rooms/' + ownerRoom.data.room.id + '/seat', { seat: 59 }, a.data.token);
  check('seat 59 usable for owner', seat59.status === 200);
  const ownerReduce = await api('/rooms/' + ownerRoom.data.room.id + '/set-seats', { seats: 50 }, a.data.token);
  check('owner manager reduces from 60', ownerReduce.status === 200 && ownerReduce.data.room.seatLimit === 50);
  const ownerAbove = await api('/rooms/' + ownerRoom.data.room.id + '/set-seats', { seats: 61 }, a.data.token);
  check('above owner max 60 rejected', ownerAbove.status === 400);
  const trOwn = await api('/wallet/transfer', { toUserId: b.data.user.id, amount: 5000 }, a.data.token);
  const meB4 = await api('/me', null, b.data.token);
  check('owner unlimited transfer full credit', trOwn.status === 200 && trOwn.data.balance === null && meB4.data.user.balance === 36000 + 99 * 6500 + 5000);
  const adm2 = await api('/admin/overview', null, a.data.token);
  check('admin overview', adm2.data.users.length === 21 && adm2.data.rooms.length === 2);
  const sal = await api('/admin/salaries', null, a.data.token);
  check('salary defaults + table', sal.data.roles.user === 1000 && sal.data.roles.roomManager === 5000 && sal.data.table.find(x => x.userId === b.data.user.id).salary === 5000);
  const salInd = await api('/admin/salaries/individual', { userId: b.data.user.id, amount: 7777 }, a.data.token);
  check('individual salary', salInd.data.table.find(x => x.userId === b.data.user.id).salary === 7777);
  const balBefore = (await api('/me', null, b.data.token)).data.user.balance;
  const salPay = await api('/admin/salaries/pay', {}, a.data.token);
  const balAfter = (await api('/me', null, b.data.token)).data.user.balance;
  check('pay salaries credits', salPay.data.paidCount >= 20 && balAfter === balBefore + 7777);
  const salPay2 = await api('/admin/salaries/pay', {}, a.data.token);
  check('no double pay same month', salPay2.data.paidCount === 0);
  const rep = await api('/reports', { aboutUserId: b.data.user.id, reason: 'اختبار' }, a.data.token);
  check('report created', rep.status === 201);
  console.log(results.join('\n'));
  console.log(results.every(r => r.startsWith('✅')) ? 'ALL PASS' : 'SOME FAILED');
  wsA.socket.destroy(); wsB.socket.destroy(); srv.kill();
  process.exit(results.every(r => r.startsWith('✅')) ? 0 : 1);
})().catch(e => { console.error(e, out); srv.kill(); process.exit(1); });
