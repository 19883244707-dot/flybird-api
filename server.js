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
const net = require('net');

const APPID = process.env.APPID || '';
const SECRET = process.env.SECRET || '';
const TMPL_ID = process.env.TMPL_ID || '';
const PUSH_KEY = process.env.PUSH_KEY || '';
const DATA_DIR = process.env.DATA_DIR || '/tmp/flybird-data';
// 抖音云 Redis 组件（开通后由环境变量注入；未配置时自动退回本地文件存储）
const REDIS_HOST = process.env.REDIS_HOST || '';
const REDIS_PORT = Number(process.env.REDIS_PORT || 6379);
const REDIS_PASS = process.env.REDIS_PASS || '';
const REDIS_DB = Number(process.env.REDIS_DB || 0);
const PUSH_HOUR = Number(process.env.PUSH_HOUR || 7);
const PORT = Number(process.env.PORT || 8000);

const OPEN_METEO = 'https://api.open-meteo.com/v1/forecast';
const AIR = 'https://air-quality-api.open-meteo.com/v1/air-quality';
const GEO = 'https://geocoding-api.open-meteo.com/v1/search';
const NSMC_IR = 'https://img.nsmc.org.cn/CLOUDIMAGE/FY2H/NOM/FY2H_ETV_NOM.jpg';
const NICT = 'https://himawari8.nict.go.jp/img/D531106/1d/550/';
const NICT_LATEST = 'https://himawari8.nict.go.jp/img/D531106/latest.json';
// 统一数据代理白名单：小程序所有数据请求都经此转发，客户端不再直连任何第三方
const PROXY_KEYS = {
  forecast: OPEN_METEO,
  air: AIR,
  geo: GEO,
  reverse: 'https://api.bigdatacloud.net/data/reverse-geocode-client',
  quake: 'https://api.wolfx.jp/cenc_eqlist.json',
  alarm: 'https://www.nmc.cn/rest/findAlarm',
  typhoonList: 'https://typhoon.nmc.cn/weatherservice/typhoon/jsons/list_default',
  typhoonView: 'https://typhoon.nmc.cn/weatherservice/typhoon/jsons/view_',
  archive: 'https://archive-api.open-meteo.com/v1/archive',
  ensemble: 'https://ensemble-api.open-meteo.com/v1/ensemble',
  radarMeta: 'https://api.rainviewer.com/public/weather-maps.json'
};
const TILE_BASE = 'https://tilecache.rainviewer.com';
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
      headers: Object.assign({
        'user-agent': 'Mozilla/5.0 (Linux; Android 12) AppleWebKit/537.36 Chrome/120 Mobile Safari/537.36',
        'accept': '*/*'
      }, o.headers || {}),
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

// 取二进制（语音合成 mp3 等），不按文本拼接
function fetchBin(url, timeout) {
  return new Promise((resolve, reject) => {
    const req = https.request(url, {
      method: 'GET',
      headers: {
        'user-agent': 'Mozilla/5.0 (Linux; Android 12) AppleWebKit/537.36 Chrome/120 Mobile Safari/537.36',
        'accept': '*/*'
      },
      timeout: timeout || 12000
    }, (r) => {
      const chunks = [];
      let size = 0;
      r.on('data', (c) => {
        size += c.length;
        if (size > 1024 * 1024) { req.destroy(new Error('upstream too large')); return; }
        chunks.push(c);
      });
      r.on('end', () => resolve({ status: r.statusCode, body: Buffer.concat(chunks), headers: r.headers }));
    });
    req.on('timeout', () => req.destroy(new Error('upstream timeout')));
    req.on('error', reject);
    req.end();
  });
}

// ---------- 存储：抖音云 Redis（长期持久）+ 本地文件（兜底/缓存） ----------
// 零依赖实现的极简 RESP 客户端，只用 GET / SET / DEL / AUTH / SELECT / PING
function redisCmd(args, timeout) {
  return new Promise((resolve, reject) => {
    if (!REDIS_HOST) return reject(new Error('redis not configured'));
    const sock = net.connect(REDIS_PORT, REDIS_HOST);
    const chunks = [];
    let done = false;
    const fin = () => { if (!done) { done = true; sock.destroy(); } };
    sock.setTimeout(timeout || 4000);
    sock.on('timeout', () => { fin(); reject(new Error('redis timeout')); });
    sock.on('error', (e) => { fin(); reject(e); });
    sock.on('data', (c) => {
      chunks.push(c);
      const buf = Buffer.concat(chunks);
      const parsed = parseResp(buf.toString('utf8'));
      if (parsed.status === 'ok' || parsed.status === 'err') {
        fin();
        if (parsed.status === 'err') reject(new Error(parsed.value));
        else resolve(parsed.value);
      }
    });
    sock.on('connect', () => {
      const cmds = [];
      if (REDIS_PASS) cmds.push(['AUTH', REDIS_PASS]);
      if (REDIS_DB) cmds.push(['SELECT', String(REDIS_DB)]);
      cmds.push(args);
      sock.write(cmds.map(respEncode).join(''));
    });
  });
}
function respEncode(arr) {
  let out = '*' + arr.length + '\r\n';
  for (const a of arr) out += '$' + Buffer.byteLength(String(a)) + '\r\n' + String(a) + '\r\n';
  return out;
}
function parseResp(text) {
  if (!text) return { status: 'pending' };
  const t = text[0];
  const nl = text.indexOf('\r\n');
  if (nl < 0) return { status: 'pending' };
  if (t === '+' || t === ':') return { status: 'ok', value: text.slice(1, nl) };
  if (t === '-') return { status: 'err', value: text.slice(1, nl) };
  if (t === '$') {
    const len = Number(text.slice(1, nl));
    if (len === -1) return { status: 'ok', value: null };
    const start = nl + 2;
    if (text.length < start + len + 2) return { status: 'pending' };
    return { status: 'ok', value: text.slice(start, start + len) };
  }
  return { status: 'pending' };
}

async function redisGet(key) {
  if (!REDIS_HOST) return null;
  try {
    const v = await redisCmd(['GET', key]);
    return v == null ? null : v;
  } catch (e) {
    console.log('[flybird] redis get failed: ' + e.message);
    return null;
  }
}
async function redisSet(key, val) {
  if (!REDIS_HOST) return false;
  try {
    await redisCmd(['SET', key, val]);
    return true;
  } catch (e) {
    console.log('[flybird] redis set failed: ' + e.message);
    return false;
  }
}

async function readList(name) {
  const remote = await redisGet('flybird:' + name);
  if (remote != null) {
    try { return JSON.parse(remote) || []; } catch (e) {}
  }
  const f = path.join(DATA_DIR, name);
  if (!fs.existsSync(f)) return [];
  let local = [];
  try { local = JSON.parse(fs.readFileSync(f, 'utf8')) || []; } catch (e) { local = []; }
  // 云端为空但本地有数据时回填云端（重启/首次接 Redis 不丢名单）
  if (local.length) await redisSet('flybird:' + name, JSON.stringify(local));
  return local;
}
async function writeList(name, list) {
  const body = JSON.stringify(list);
  await redisSet('flybird:' + name, body);
  try {
    const f = path.join(DATA_DIR, name);
    fs.writeFileSync(f + '.tmp', body);
    fs.renameSync(f + '.tmp', f);
  } catch (e) {}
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
function qmap(q, body) {
  const m = {};
  if (body && typeof body === 'object' && !Array.isArray(body)) {
    Object.keys(body).forEach((k) => {
      const v = body[k];
      if (v === null || v === undefined) return;
      m[k] = typeof v === 'object' ? JSON.stringify(v) : String(v);
    });
  }
  q.forEach((v, k) => { m[k] = String(v); });
  return m;
}

async function handleProxy(req, res, q, body) {
  const P = qmap(q, body);
  const r = P.r;
  const lat = P.latitude;
  const lon = P.longitude;
  if (r === 'tts') {
    const t = encodeURIComponent((P.t || '').slice(0, 160));
    const spd = P.spd || '5';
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
    const d = await getJson(GEO + '?name=' + encodeURIComponent(P.name || '') + '&count=12');
    return json(res, 200, d);
  }
  if (!r) return json(res, 400, { ok: false, error: 'missing r' });
  const base = r === 'air' ? AIR : OPEN_METEO;
  if (!lat || !lon) return json(res, 400, { ok: false, error: 'missing latitude/longitude' });
  const params = [];
  Object.keys(P).forEach((k) => { if (k !== 'r') params.push(encodeURIComponent(k) + '=' + encodeURIComponent(P[k])); });
  const up = await getJson(base + '?' + params.join('&'));
  return json(res, 200, up);
}

async function handleTts(req, res, q, body) {
  const P = qmap(q, body);
  const text = (P.text || '').slice(0, 200);
  const spd = P.spd || '5';
  if (!text) return json(res, 400, { ok: false, error: 'missing text' });
  const url = 'https://fanyi.baidu.com/gettts?lan=zh&spd=' + encodeURIComponent(spd) +
    '&source=web&text=' + encodeURIComponent(text);
  try {
    const r = await fetchBin(url);
    const ct = (r.headers && r.headers['content-type']) || '';
    if (r.status !== 200 || !r.body || !r.body.length || ct.indexOf('audio') < 0) {
      return json(res, 502, { ok: false, error: 'tts upstream failed', status: r.status, ct: ct.slice(0, 40) });
    }
    return json(res, 200, { ok: true, mime: 'audio/mpeg', audio: r.body.toString('base64') });
  } catch (e) {
    return json(res, 502, { ok: false, error: String(e.message || e) });
  }
}


// 卫星云图：容器内取图并转 base64，规避小程序图片域名白名单限制
function p2s(n) { return (n < 10 ? '0' : '') + n; }

async function handleSat(req, res, q, body) {
  const P = qmap(q, body);
  const k = String(P.k || 'ir');
  try {
    if (k === 'list') {
      const latest = await getJson(NICT_LATEST);
      const raw = typeof latest === 'string' ? JSON.parse(latest) : latest;
      const dstr = raw && raw.date;
      const base = dstr ? new Date(dstr.replace(' ', 'T') + 'Z') : null;
      if (!base || isNaN(base.getTime())) return json(res, 502, { ok: false, error: 'latest 时间戳解析失败' });
      const frames = [];
      for (let i = 5; i >= 0; i--) {
        const t = new Date(base.getTime() - i * 600000);
        const f = t.getUTCFullYear() + '/' + p2s(t.getUTCMonth() + 1) + '/' + p2s(t.getUTCDate()) +
          '/' + p2s(t.getUTCHours()) + p2s(t.getUTCMinutes()) + '00_0_0.png';
        const hm = p2s((t.getUTCHours() + 8) % 24) + ':' + p2s(t.getUTCMinutes());
        frames.push({ f: f, hm: hm });
      }
      return json(res, 200, { ok: true, frames: frames });
    }
    const url = k === 'hw'
      ? NICT + String(P.f || '')
      : NSMC_IR;
    if (k === 'hw' && !/^\d{4}\/\d{2}\/\d{2}\/\d{6}_0_0\.png$/.test(String(P.f || ''))) {
      return json(res, 400, { ok: false, error: 'bad frame name' });
    }
    const r = await fetchBin(url);
    const ct = (r.headers && r.headers['content-type']) || '';
    if (r.status !== 200 || !r.body || !r.body.length || ct.indexOf('image') < 0) {
      return json(res, 502, { ok: false, error: 'sat upstream failed', status: r.status, ct: ct.slice(0, 40) });
    }
    if (r.body.length > 700 * 1024) return json(res, 502, { ok: false, error: 'sat too large', size: r.body.length });
    return json(res, 200, { ok: true, mime: ct.split(';')[0], b64: r.body.toString('base64') });
  } catch (e) {
    return json(res, 502, { ok: false, error: String(e && e.message || e) });
  }
}


// 统一数据代理：小程序端所有第三方数据都从这里取，避免直连与域名白名单问题
async function handleData(req, res, q, body) {
  const P = qmap(q, body);
  const k = String(P.k || '');
  if (k === 'water') return json(res, 200, { ok: false, error: 'WATER_ENDPOINT_NOT_SET' });
  const base = PROXY_KEYS[k];
  if (!base) return json(res, 400, { ok: false, error: 'unknown key ' + k });
  const params = [];
  Object.keys(P).forEach((key) => { if (key !== 'k' && key !== 'id') params.push(encodeURIComponent(key) + '=' + encodeURIComponent(P[key])); });
  let url = base;
  if (k === 'typhoonView') url = base + encodeURIComponent(String(P.id || ''));
  if (params.length) url += (url.indexOf('?') >= 0 ? '&' : '?') + params.join('&');
  try {
    const r = await fetchText(url);
    const txt = r.body || '';
    let parsed = null;
    try { parsed = JSON.parse(txt); } catch (e) { parsed = null; }
    if (parsed !== null) return json(res, 200, { ok: true, k: k, json: parsed });
    return json(res, 200, { ok: true, k: k, text: txt.slice(0, 900000) });
  } catch (e) {
    return json(res, 502, { ok: false, error: String(e && e.message || e) });
  }
}

// 雷达瓦片：RainViewer 瓦片源，容器取图转 base64
async function handleTile(req, res, q, body) {
  const P = qmap(q, body);
  const path = String(P.p || '');
  if (!/^\/v2\/radar\/[0-9a-zA-Z]+\/256\/\d{1,2}\/\d{1,3}\/\d{1,3}\/\d{1,2}\/\d{1,2}_\d{1,2}\.png$/.test(path)) {
    return json(res, 400, { ok: false, error: 'bad tile path' });
  }
  try {
    const r = await fetchBin(TILE_BASE + path);
    const ct = (r.headers && r.headers['content-type']) || '';
    if (r.status !== 200 || !r.body || !r.body.length) return json(res, 502, { ok: false, error: 'tile upstream failed', status: r.status });
    return json(res, 200, { ok: true, mime: ct || 'image/png', b64: r.body.toString('base64') });
  } catch (e) {
    return json(res, 502, { ok: false, error: String(e && e.message || e) });
  }
}

async function handleSubscribe(req, res, body) {
  const { code, tmpl, city, nick } = body || {};
  if (!code || !tmpl) return json(res, 400, { ok: false, error: 'missing code/tmpl' });
  const s = await code2session(code);
  const openid = s.openid || '';
  if (!openid) return json(res, 400, { ok: false, error: 'code2session failed', detail: s });
  // city 允许两种形态：字符串（城市名）或对象 { name, lat, lon }
  const c = city && typeof city === 'object' ? city : { name: String(city || '') };
  const list = await readList('subscribers.json');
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
  await writeList('subscribers.json', list);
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
  const list = await readList('phones.json');
  if (!list.find((x) => x.mask === mask)) list.push({ mask, t: Math.floor(Date.now() / 1000) });
  await writeList('phones.json', list);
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
  const all = await readList('subscribers.json');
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
  await writeList('subscribers.json', all);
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
    if (u.pathname === '/health') return json(res, 200, { ok: true, tmpl: !!TMPL_ID, appid: !!APPID, secret: !!SECRET, storage: REDIS_HOST ? 'redis' : 'file' });
    if (u.pathname === '/weather') { console.log('[flybird] ' + req.method + ' /weather r=' + (q.get('r') || obj.r || '-')); return await handleProxy(req, res, q, obj); }
    if (u.pathname === '/subscribe' && req.method === 'POST') return await handleSubscribe(req, res, obj);
    if (u.pathname === '/tts') return await handleTts(req, res, q, obj);
    if (u.pathname === '/sat') return await handleSat(req, res, q, obj);
    if (u.pathname === '/d') { console.log('[flybird] /d k=' + (q.get('k') || obj.k || '-')); return await handleData(req, res, q, obj); }
    if (u.pathname === '/tile') return await handleTile(req, res, q, obj);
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
