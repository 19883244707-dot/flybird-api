// 飞鸟天气 · 抖音云后端服务（零依赖 Node.js，可直接用抖音云「模板部署 / Git 部署」）
// 运营方：辽宁省鑫莘数字科技有限责任公司
// 环境变量（抖音云控制台 → 服务 → 环境变量里配置）：
//   APPID        小程序 AppID
//   SECRET       小程序 AppSecret（不要写进代码或仓库）
//   TMPL_ID      订阅消息模板 ID
//   PUSH_KEY     手动触发推送的鉴权串（随便设一串长随机字符）
//   DATA_DIR     数据落盘目录，默认 /tmp/flybird-data
//   PUSH_HOUR    每天推送的小时（默认 7）

const http = require('http');
const https = require('https');
const crypto = require('crypto');
const fs = require('fs');
const path = require('path');

const APPID = process.env.APPID || '';
const SECRET = process.env.SECRET || '';
const TMPL_ID = process.env.TMPL_ID || '';
const PUSH_KEY = process.env.PUSH_KEY || '';
const DATA_DIR = process.env.DATA_DIR || '/tmp/flybird-data';
const PUSH_HOUR = Number(process.env.PUSH_HOUR || 7);
const PORT = Number(process.env.PORT || 8000);

const OPEN_METEO = 'https://api.open-meteo.com/v1/forecast';
const AIR = 'https://air-quality-api.open-meteo.com/v1/air-quality';
const GEO = 'https://geocoding-api.open-meteo.com/v1/search';
const API_BASE = 'https://developer.toutiao.com';

if (!fs.existsSync(DATA_DIR)) fs.mkdirSync(DATA_DIR, { recursive: true });

function json(res, code, obj) {
  const body = JSON.stringify(obj);
  res.writeHead(code, {
    'content-type': 'application/json; charset=utf-8',
    'content-length': Buffer.byteLength(body)
  });
  res.end(body);
}

// ---------- HTTP 客户端 ----------
function fetchText(url, opts) {
  const o = opts || {};
  return new Promise((resolve, reject) => {
    const req = https.request(url, {
      method: o.method || 'GET',
      headers: o.headers || {},
      timeout: 12000
    }, (r) => {
      let data = '';
      r.on('data', (c) => { data += c; });
      r.on('end', () => resolve({ status: r.statusCode, body: data, headers: r.headers }));
    });
    req.on('timeout', () => { req.destroy(new Error('upstream timeout')); });
    req.on('error', reject);
    if (o.body) req.write(o.body);
    req.end();
  });
}

async function getJson(url, opts) {
  const r = await fetchText(url, opts);
  try { return JSON.parse(r.body); } catch (e) { throw new Error('bad upstream json: ' + r.body.slice(0, 80)); }
}

// ---------- 存储（简单 JSON 文件 + 串行写） ----------
function readList(name) {
  const f = path.join(DATA_DIR, name);
  if (!fs.existsSync(f)) return [];
  try { return JSON.parse(fs.readFileSync(f, 'utf8')) || []; } catch (e) { return []; }
}
function writeList(name, list) {
  const f = path.join(DATA_DIR, name);
  const tmp = f + '.tmp';
  fs.writeFileSync(tmp, JSON.stringify(list));
  fs.renameSync(tmp, f);
}

// ---------- access_token 缓存 ----------
let tokenCache = { v: '', exp: 0 };
async function accessToken() {
  const now = Date.now();
  if (tokenCache.v && tokenCache.exp > now) return tokenCache.v;
  const r = await getJson(API_BASE + '/api/apps/v2/token', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ appid: APPID, secret: SECRET, grant_type: 'client_credential' })
  });
  const v = (r && r.data && r.data.access_token) || '';
  const exp = ((r && r.data && r.data.expires_in) || 7200) - 120;
  if (!v) throw new Error('token failed: ' + JSON.stringify(r).slice(0, 120));
  tokenCache = { v, exp: now + exp * 1000 };
  return v;
}

async function code2session(code) {
  const r = await getJson(API_BASE + '/api/apps/v2/jscode2session', {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ appid: APPID, secret: SECRET, code })
  });
  return (r && r.data) || {};
}

// ---------- 路由 ----------
async function handleProxy(req, res, q) {
  const r = q.get('r');
  const lat = q.get('latitude');
  const lon = q.get('longitude');
  if (r === 'tts') {
    const t = encodeURIComponent((q.get('t') || '').slice(0, 160));
    const spd = q.get('spd') || '5';
    const up = await fetchText('https://fanyi.baidu.com/gettts?lan=zh&spd=' + spd + '&source=web&text=' + t);
    res.writeHead(200, { 'content-type': 'audio/mpeg', 'content-length': up.body.length });
    return res.end(Buffer.from(up.body));
  }
  if (r === 'water') {
    // 水利部汛情：源站 http 明文无 CORS，只能服务端转发
    const up = await fetchText('http://www.mwr.gov.cn/'); // 占位：真实接口地址见 README，需要你补上站点路径
    return json(res, 200, { ok: false, error: 'WATER_ENDPOINT_NOT_SET', upstream: up.status });
  }
  if (r === 'geo') {
    const d = await getJson(GEO + '?name=' + encodeURIComponent(q.get('name') || '') + '&count=12');
    return json(res, 200, d);
  }
  const base = r === 'air' ? AIR : OPEN_METEO;
  const params = [];
  q.forEach((v, k) => { if (k !== 'r') params.push(encodeURIComponent(k) + '=' + encodeURIComponent(v)); });
  const d = await getJson(base + '?' + params.join('&'));
  return json(res, 200, d);
}

async function handleSubscribe(req, res, body) {
  const { code, tmpl, city, nick } = body || {};
  if (!code || !tmpl) return json(res, 400, { ok: false, error: 'missing code/tmpl' });
  const s = await code2session(code);
  const openid = s.openid || '';
  if (!openid) return json(res, 400, { ok: false, error: 'code2session failed', detail: s });
  // city 允许两种形态：字符串（城市名）或对象 { name, lat, lon }
  const c = city && typeof city === 'object' ? city : { name: String(city || '') };
  const list = readList('subscribers.json');
  const now = Math.floor(Date.now() / 1000);
  const rec = list.find((x) => x.openid === openid && x.tmpl === tmpl);
  if (rec) {
    if (c.name) rec.city = c.name;
    if (c.lat != null && c.lon != null) { rec.lat = c.lat; rec.lon = c.lon; }
    if (nick) rec.nick = nick;
    rec.t = now;
  } else {
    list.push({
      openid, tmpl, city: c.name || '', nick: nick || '',
      lat: c.lat != null ? c.lat : null, lon: c.lon != null ? c.lon : null,
      t: now, lastPush: 0
    });
  }
  writeList('subscribers.json', list);
  return json(res, 200, { ok: true, count: list.length });
}

async function handlePhone(req, res, body) {
  const { code, encryptedData, iv } = body || {};
  if (!code || !encryptedData || !iv) return json(res, 400, { ok: false, error: 'missing params' });
  const s = await code2session(code);
  const sk = s.session_key || '';
  if (!sk) return json(res, 400, { ok: false, error: 'no session_key', detail: s });
  const decipher = crypto.createDecipheriv('aes-128-cbc', Buffer.from(sk, 'base64'), Buffer.from(iv, 'base64'));
  decipher.setAutoPadding(true);
  let plain = '';
  try {
    plain = Buffer.concat([decipher.update(Buffer.from(encryptedData, 'base64')), decipher.final()]).toString('utf8');
  } catch (e) {
    return json(res, 400, { ok: false, error: 'decrypt failed' });
  }
  const data = JSON.parse(plain || '{}');
  const phone = data.phoneNumber || data.purePhoneNumber || '';
  if (!phone) return json(res, 400, { ok: false, error: 'no phone in payload' });
  const mask = phone.slice(0, 3) + '****' + phone.slice(-4);
  const list = readList('phones.json');
  if (!list.find((x) => x.mask === mask)) list.push({ mask, t: Math.floor(Date.now() / 1000) });
  writeList('phones.json', list);
  return json(res, 200, { ok: true, phone: mask });
}

function weatherText(code) {
  const m = { 0: '晴', 1: '多云', 2: '多云', 3: '阴', 45: '雾', 48: '雾凇', 51: '毛毛雨', 53: '小雨', 55: '中雨',
    61: '小雨', 63: '中雨', 65: '大雨', 71: '小雪', 73: '中雪', 75: '大雪', 80: '阵雨', 81: '阵雨', 82: '强阵雨',
    95: '雷阵雨', 96: '雷阵雨伴冰雹', 99: '强雷暴' };
  return m[code] || '多云';
}

async function handlePush(req, res, q) {
  const key = q.get('key') || (req.headers['x-push-key'] || '');
  if (PUSH_KEY && key !== PUSH_KEY) return json(res, 403, { ok: false, error: 'forbidden' });
  const all = readList('subscribers.json');
  if (!all.length) return json(res, 200, { ok: true, sent: 0, note: 'no subscribers' });
  const tk = await accessToken();
  let sent = 0, failed = 0;
  const results = [];
  for (const s of all) {
    try {
      // 城市坐标未存时按城市名查一次并回填
      if ((s.lat == null || s.lon == null) && s.city) {
        try {
          const g = await getJson(GEO + '?name=' + encodeURIComponent(s.city) + '&count=1&language=zh');
          const hit = g && g.results && g.results[0];
          if (hit) { s.lat = hit.latitude; s.lon = hit.longitude; }
        } catch (e) {}
      }
      const w = await getJson(OPEN_METEO + '?latitude=' + (s.lat || 0) + '&longitude=' + (s.lon || 0) +
        '&current=temperature_2m,relative_humidity_2m,weather_code&timezone=auto');
      const cur = (w && w.current) || {};
      const data = {
        weather: weatherText(cur.weather_code),
        temp: cur.temperature_2m != null ? Math.round(cur.temperature_2m) + '℃' : '—',
        humid: cur.relative_humidity_2m != null ? Math.round(cur.relative_humidity_2m) + '%' : '—'
      };
      const r = await getJson(API_BASE + '/api/apps/v2/subscribe_notification/developer/v1/notify', {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'X-Token': tk },
        body: JSON.stringify({
          app_id: APPID,
          access_token: tk,
          open_id: s.openid,
          template_id: s.tmpl || TMPL_ID,
          data
        })
      });
      if (r && (r.err_no === 0 || r.err_no === '0')) { sent++; s.lastPush = Math.floor(Date.now() / 1000); }
      else { failed++; results.push({ openid: s.openid, err: r && r.err_tips }); }
    } catch (e) {
      failed++; results.push({ openid: s.openid, err: e.message });
    }
  }
  writeList('subscribers.json', all);
  return json(res, 200, { ok: true, sent, failed, results: results.slice(0, 5) });
}

const server = http.createServer(async (req, res) => {
  const u = new URL(req.url, 'http://localhost');
  const q = u.searchParams;
  let body = '';
  if (req.method === 'POST') {
    body = await new Promise((resolve) => {
      let b = '';
      req.on('data', (c) => { b += c; });
      req.on('end', () => resolve(b));
    });
  }
  let obj = {};
  try { obj = body ? JSON.parse(body) : {}; } catch (e) { obj = {}; }

  try {
    if (u.pathname === '/health') return json(res, 200, { ok: true, tmpl: !!TMPL_ID, appid: !!APPID });
    if (u.pathname === '/weather') return await handleProxy(req, res, q);
    if (u.pathname === '/subscribe' && req.method === 'POST') return await handleSubscribe(req, res, obj);
    if (u.pathname === '/phone' && req.method === 'POST') return await handlePhone(req, res, obj);
    if (u.pathname === '/push') return await handlePush(req, res, q);
    return json(res, 404, { ok: false, error: 'not found' });
  } catch (e) {
    return json(res, 500, { ok: false, error: String(e && e.message || e) });
  }
});

server.listen(PORT, () => {
  console.log('[flybird] listening on ' + PORT + ', pushHour=' + PUSH_HOUR);
});

// 容器内自带定时器：每小时检查一次，命中 PUSH_HOUR 且当天未推过则推
setInterval(async () => {
  const now = new Date();
  if (now.getHours() !== PUSH_HOUR) return;
  const stamp = now.toISOString().slice(0, 10);
  const mark = path.join(DATA_DIR, 'push-' + stamp + '.lock');
  if (fs.existsSync(mark)) return;
  fs.writeFileSync(mark, String(Date.now()));
  try {
    const r = await fetchText('http://127.0.0.1:' + PORT + '/push?key=' + encodeURIComponent(PUSH_KEY));
    console.log('[flybird] scheduled push: ' + r.body.slice(0, 120));
  } catch (e) {
    console.log('[flybird] scheduled push failed: ' + e.message);
  }
}, 3600 * 1000);
