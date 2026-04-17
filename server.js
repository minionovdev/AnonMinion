const WebSocket = require('ws');

const wss = new WebSocket.Server({ 
  port: process.env.PORT || 3000,
  maxPayload: 1024 * 10 // максимум 10KB
});

let queue = [];
let reports = {};
let banned = new Set();

const RATE_LIMIT = 20; // сообщений
const TIME_WINDOW = 10 * 1000; // 10 сек

wss.on('connection', (ws, req) => {

  const ip = req.socket.remoteAddress;

  // 🚫 бан
  if (banned.has(ip)) {
    ws.close();
    return;
  }

  ws.ip = ip;
  ws.msgCount = 0;
  ws.lastReset = Date.now();
  ws.isAlive = true;

  // ❤️ ping (чистка мёртвых)
  ws.on('pong', () => ws.isAlive = true);

  ws.on('message', msg => {
    // 🚫 защита от огромных сообщений
    if (msg.length > 10000) return ws.close();

    // 🚫 rate limit
    if (Date.now() - ws.lastReset > TIME_WINDOW) {
      ws.msgCount = 0;
      ws.lastReset = Date.now();
    }

    ws.msgCount++;
    if (ws.msgCount > RATE_LIMIT) {
      console.log('Flood detected:', ip);
      ws.close();
      return;
    }

    let data;
    try {
      data = JSON.parse(msg);
    } catch {
      return;
    }

    // 🔍 поиск
    if (data.type === 'find') {

      if (queue.length > 1000) {
        ws.close();
        return;
      }

      ws.gender = data.gender || 'any';

      const i = queue.findIndex(u =>
        u.gender === 'any' ||
        ws.gender === 'any' ||
        u.gender === ws.gender
      );

      if (i !== -1) {
        const partner = queue.splice(i, 1)[0];

        ws.partner = partner;
        partner.partner = ws;

        ws.send(JSON.stringify({ type: 'matched' }));
        partner.send(JSON.stringify({ type: 'matched' }));

      } else {
        queue.push(ws);
      }
    }

    // 🔁 WebRTC
    if (data.type === 'signal' && ws.partner) {
      ws.partner.send(JSON.stringify({
        type: 'signal',
        data: data.data
      }));
    }

    // 💬 чат
    if (data.type === 'chat' && ws.partner) {

      if (typeof data.text !== 'string' || data.text.length > 300) return;

      ws.partner.send(JSON.stringify({
        type: 'chat',
        text: data.text
      }));
    }

    // 🚨 жалобы
    if (data.type === 'report' && ws.partner) {
      const targetIP = ws.partner.ip;

      reports[targetIP] = (reports[targetIP] || 0) + 1;

      if (reports[targetIP] >= 10) {
        banned.add(targetIP);
        ws.partner.close();
        console.log('BANNED:', targetIP);
      }
    }
  });

  ws.on('close', () => {
    if (ws.partner) {
      ws.partner.send(JSON.stringify({ type: 'next' }));
      ws.partner.partner = null;
    }

    queue = queue.filter(u => u !== ws);
  });
});

// ❤️ очистка мёртвых соединений
setInterval(() => {
  wss.clients.forEach(ws => {
    if (!ws.isAlive) return ws.terminate();

    ws.isAlive = false;
    ws.ping();
  });
}, 30000);

console.log('🔒 Secure server running');
