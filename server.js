// 飞鸟天气 · 抖音云后端服务（零依赖 Node.js，可直接用抖音云「模板部署 / Git 部署」）
// 运营方：辽宁省鑫莘数字科技有限责任公司
// 环境变量（抖音云控制台 → 服务 → 环境变量里配置）：
//   APPID        小程序 AppID
//   SECRET       小程序 AppSecret（不要写进代码或仓库）
//   TMPL_ID      订阅消息模板 ID
//   PUSH_KEY     手动触发推送的鉴权串（随便设一串长随机字符）
//   DATA_DIR     数据落盘目录，默认 /tmp/flybird-data
//   MONTH_CAP    单用户每月最多推送条数（默认 8，模板上限 60）
//   TOS_AK/TOS_SK 对象存储访问密钥（配置后订阅名单与预警去重记录持久化，发布不丢）
//   TOS_BUCKET   对象存储桶名（默认 ttf1cd87706fb9525501-env-t3v47mwbac）
//   REDIS_HOST/REDIS_PORT/REDIS_PASSWORD  如开通 Redis 组件则优先使用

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
const MONTH_CAP = Number(process.env.MONTH_CAP || 8);
const TOS_AK = process.env.TOS_AK || '';
const TOS_SK = process.env.TOS_SK || '';
const TOS_BUCKET = process.env.TOS_BUCKET || 'ttf1cd87706fb9525501-env-t3v47mwbac';
const TOS_ENDPOINT = process.env.TOS_ENDPOINT || 'tos-cn-beijing.volces.com';
const TOS_REGION = process.env.TOS_REGION || 'cn-beijing';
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
// 国家卫星气象中心会按 IP 频率限流（偶发 418），红外图做「成功即缓存 + 多源兜底」
const SAT_IR_CACHE = { at: 0, b64: '', mime: 'image/jpeg' };

// 云图必须压到 100KB 级再回给小程序：callContainer 响应包上限 1MB，原图 base64 会顶到边界
let SHARP = null;
function getSharp() {
  if (SHARP !== null) return SHARP;
  try { SHARP = require('sharp'); } catch (e) { SHARP = false; }
  return SHARP;
}

async function shrinkImg(buf, size, q) {
  const sh = getSharp();
  if (!sh) return { body: buf, mime: 'image/jpeg' };
  try {
    const out = await sh(buf).resize(size, size, { fit: 'inside', withoutEnlargement: true }).jpeg({ quality: q }).toBuffer();
    return { body: out, mime: 'image/jpeg' };
  } catch (e) {
    return { body: buf, mime: 'image/jpeg' };
  }
}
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
  radarMeta: 'https://api.rainviewer.com/public/weather-maps.json',
  marine: 'https://marine-api.open-meteo.com/v1/marine'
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
function fetchBin(url, timeout, extra) {
  return new Promise((resolve, reject) => {
    const req = https.request(url, {
      method: 'GET',
      headers: Object.assign({
        'user-agent': 'Mozilla/5.0 (Linux; Android 12) AppleWebKit/537.36 Chrome/120 Mobile Safari/537.36',
        'accept': '*/*'
      }, extra || {}),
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
function hmac(key, data) {
  return crypto.createHmac('sha256', key).update(data).digest();
}
function sha256hex(data) {
  return crypto.createHash('sha256').update(data).digest('hex');
}
function tosSign(method, objKey, body, contentType) {
  const d = new Date();
  const amz = d.toISOString().replace(/[-:]/g, '').replace(/\..*/, '') + 'Z';
  const day = amz.slice(0, 8);
  const host = TOS_ENDPOINT;
  const path = '/' + objKey.split('/').map(encodeURIComponent).join('/');
  const payloadHash = sha256hex(body || '');
  const canonHeaders = 'host:' + host + '\n' + 'x-tos-content-sha256:' + payloadHash + '\n' + 'x-tos-date:' + amz + '\n';
  const signed = 'host;x-tos-content-sha256;x-tos-date';
  const canonReq = method + '\n' + path + '\n' + '' + '\n' + canonHeaders + '\n' + signed + '\n' + payloadHash;
  const scope = day + '/' + TOS_REGION + '/tos/request';
  const stringToSign = 'TOS4-HMAC-SHA256\n' + amz + '\n' + scope + '\n' + sha256hex(canonReq);
  const kDate = hmac(TOS_SK, day);
  const kRegion = hmac(kDate, TOS_REGION);
  const kService = hmac(kRegion, 'tos');
  const kSigning = hmac(kService, 'request');
  const sig = crypto.createHmac('sha256', kSigning).update(stringToSign).digest('hex');
  const out = {
    'host': host,
    'x-tos-content-sha256': payloadHash,
    'x-tos-date': amz,
    'x-tos-signed-headers': signed,
    'x-tos-credential': TOS_AK + '/' + scope,
    'x-tos-algorithm': 'TOS4-HMAC-SHA256',
    'x-tos-signature': sig
  };
  if (contentType) out['content-type'] = contentType;
  return 'https://' + host + path;
}
function tosRequest(method, objKey, body, contentType) {
  return new Promise((resolve, reject) => {
    if (!TOS_AK || !TOS_SK) return reject(new Error('tos not configured'));
    const headers = tosSign(method, objKey, body, contentType);
    const url = new URL('https://' + TOS_ENDPOINT + '/' + objKey.split('/').map(encodeURIComponent).join('/'));
    const req = https.request({
      method: method,
      hostname: url.hostname,
      path: url.pathname,
      headers: headers,
      timeout: 6000
    }, (r) => {
      let b = '';
      r.on('data', c => b += c);
      r.on('end', () => resolve({ status: r.statusCode, body: b }));
    });
    req.on('timeout', () => { req.destroy(); reject(new Error('tos timeout')); });
    req.on('error', reject);
    if (body) req.write(body);
    req.end();
  });
}
async function tosGet(name) {
  if (!TOS_AK) return null;
  try {
    const r = await tosRequest('GET', 'flybird/' + name);
    if (r.status === 200) return r.body;
  } catch (e) { console.log('[flybird] tos get failed: ' + e.message); }
  return null;
}
async function tosPut(name, text) {
  if (!TOS_AK) return false;
  try {
    const body = Buffer.from(text, 'utf8');
    const r = await tosRequest('PUT', 'flybird/' + name, body, 'application/json; charset=utf-8');
    if (r.status >= 200 && r.status < 300) return true;
    console.log('[flybird] tos put status ' + r.status + ' ' + String(r.body).slice(0, 120));
  } catch (e) { console.log('[flybird] tos put failed: ' + e.message); }
  return false;
}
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
  const tos = await tosGet(name);
  if (tos) {
    try {
      const arr = JSON.parse(tos) || [];
      if (arr.length) await redisSet('flybird:' + name, JSON.stringify(arr));
      return arr;
    } catch (e) {}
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
  await tosPut(name, body);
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


// ---------- 水利部 · 全国大江大河实时水情（源站字体反爬，服务端解码后下发） ----------
// 站名字段被上游替换成随机码位（#id_tsotltag... / #FontTag），码位 = 字体 cmap 最小码位 + 2*字符序号，
// 因此先取该次响应对应的动态字体、解析 cmap 得到基准码位，再用下面的序号表还原汉字。
const WATER_TABLE = ["0","1","2","3","4","5","6","7","8","9","N","S","T","V","[","】","a","b","C","d","e","g","i","k","一","m","n","o","p","r","S","t","u","V","y","Z","一","丁","七","万","三","上","下","不","且","东","两","中","丰","串","临","丹","主","丽","举","乃","义","乌","乐","乔","九","乡","书","乾","二","云","五","井","交","亥","产","享","京","亭","亮","毫","什","仁","仕","他","付","仙","令","以","仪","任","伊","伍","会","伦","伯","位","佑","何","余","佳","依","侧","侯","保","信","修","倒","偏","儿","元","充","光","克","党","入","全","八","公","六","兰","共","关","兴","养","内","冕","军","农","冯","冰","冲","冶","冷","凉","凌","凤","凯","凰","刀","刁","分","列","刘","利","别","到","前","剑","力","功","加","务","勒","勾","勿","化","北","匡","匣","区","十","干","升","午","半","华","南","博","占","卡","卢","卧","卫","印","危","厂","厅","厉","原","县","双","发","叙","口","古","句","召","台","史","右","叶","号","司","各","合","吉","同","后","吐","向","否","含","吴","告","周","呼","咀","和","咸","哈","响","哨","唐","喀","嘉","嘴","四","回","团","园","固","国","图","土",'',"地","场","坂","坊","坎","坑","坝","坟","坡","坨","坪","型","垦","垭","皖","悍","城","域","埠","基","堂","堡","堤","堰","堵","塔","塘","塞","墓","墙","增","墩","壁","复","夏","外","多","大","天","太","夫","头","夷","夹","夺","奇","奉","奎","奔","女",'',"始","姑","姜","娄","娘","娥","婺","嫩","子","孔","字","孙","孚","孜","孝","孤","宁","宇","安","宏","官","定","宜","宝","宣","宫","家","容","宽","宾","密","寇","富","察","寨","寸","对","寺","寿","射","将","小","少","尔","尖","尚","尤","尼","尾","局","居","屈","屋","屏","屯","山","岐","岑","岔","岗","吞","岚","岢","岩","岭","岱","岳","岷","岸","峄","响","峡","峨","峪","峰","崃","崇","崖","崩","嵊","川","州","巢","左","巫","巴","巷","市","带","常","干","平","广","庄","庆","庇","库","应","底","店","庙","府","庭","庵","康","廖","延","建","开","弋","弓","引1","张","弥","弦","弹","强","归","当","彭","彰","徐","徒","御","循","微","德","徽","志","忠","怀","思","急","总","恒","恩","恭","息","惠","成","戴","房","扎","托","扬","扶","承","把","折","抚","拉","拐","拒","拓","拖","招","拿","捷","排","提","插","樱","支","攸","改","政","敏","散","文","斗","斜","断","斯","新","方","施","旌","旗","无","日","1旧","旬","旺","昆","昌","明","昕","星","春","昭","是","晋","晏","晓","晨","普","景","暨","曲","曹","曼","月","朔","朗","望","朝","木","末","本","札","朱","机","杂","杆","李","杏","村","杖","杜","条","来","杨","杭","松","板","构","林","枝","枣","枪","枫","柏","柞","柱","柳","柴","栋","栏","树","株","样","根","格","栾","桂","桃","桐","桑","桥","梁","梅","梓","梧","梨","棉","棋","棚","棠","森","棵","植","椿","楚","楼","榄","榆","槐","槽","樟","横","软","正","武","段","殿","比","毗比","毛","氏","民","气","水","永","沈","汀","汇","汉","汉","汝","江","池","汤","汨","汪","讷","汲","汶","汾","沁","沂","沅","沈","沙","沟","沣","沥","为","沭","沮","沱","河","油","治","沽","沿","河","泉","泌","泗","泡","波","泥","泰","泸","泺","泽","泾","洋","泊","洛","洞","伊","渊","津","洪","洮","洲","洗","洺","流","淡","沥","浊","济","浏","浑","浔","浙","浣","浦","浪","海","涂","涌","沫","涓","涝","涟","涡","溃","润","涧","涪","淇","淋","肥","淮","淳","清","渊","渔","渚","渠","渡","渤","温","谍","渭","港","游","湄","湍","滑",'',"湖","湘","湟","湫","湾","激","溇","源","溧","溪","溶","索","滁","瀚","漏","滋","滏","滕","混","满","滦","滨","滩","淳","漂","漆","漏","漕","漠","漫","涝","漯","漳","漾","潇","滴","潘","潜","潢","潦","潭","潮","猪","澈","潼","澄","澜","澧","濃","濂","淮","濑","蒙","濮","灌","瀑","瀛","灌","灞","灰","灵","炎","烈","周","然","照","熊","熟","牌","牙","牛","牟","牡","忙","牧","特","犁","状","独","狮","猛","玉","王","玛","环","珠","班","球","理","琳","琴","瑞","瓜","瓦","瓯","瓶","甘","生","甫","田","申","电","甸","界","留","珍","畜","略","番","疆","疏","登","白","百","皂","皇","皋","皖","皮","益","盐","监","盖","盘","盱","直","相","胎","眼","石","矶","码","砌","奢","硕","碌","碚","碧","碾","磊","磨","礼","社","祁","枋","祖","神","祠","福","禹","禾","秀","秀","秉","秦","积","稿","穴","窑","窖","窝","窟","立","站","章","童","端","竹","竿","第","箕","管","簧","米","粤","精","索","紫","綦","红","纱","纳","线","练","细","织","经","绕","绛","统","绥","绵","缸","缺","罕","罗","羊","羌","美","群","翅","耀","老","耆","耒","耙","耿","聂","聊","肃","肖","肠","股","肥","肯","背","胜","胡","胥","胭","脂","脑","腊","腰","腾","臧","自","臻","舞","舟","船","良","色","艾","节","艺","芙","芜","芦","花","苍","苏","苕","若","苦","英","范","茅","苑","茧","茨","茶","茹","荆","草","荒","荔","荡","荣","荥","药","莒","莘","菜","莲",'',"莺","菜","营","落","葛","董","葫","蒋",'',"蒙","蒲","蒸","蒿","蓉","蓝","蓟","蓬","蔚","蔡","蔷","蕲","薇","薛","藉","藕","藤","虎","虞","蚁","蚂","蚌","蛟","蛮","蜀","螂","融","螳","螺","街","衡","衢","衣","袁","裕","裴","褒","襄","襄","西","要","观","觉","角","讨","讷","词","诏","诠","诸","诺","调","谈","谟","谭","谷","豆","象","贝","贡","贵","贺","贾","资","资","赖","赣","赤","报","赵","越","跃","路","蹄","车","载","辉","辛","辰","边","辽","达","迁","过","迈","运","还","远","连","逊","通","遂","道","邑","邛","邢","那","邮","邵","邸","邻","郁","郎","郑","郝",'',"郭","郴","都","鄱","酉","里","重","野","金","釜","鉴",'',"钟","钦","钱","铁","铜","银","铺","锁","锡","锦","镇","长","门","间","闸","闻","闽","间","阁","阅","阜","阡","防","阳","阴","阿","陀","陂","陆","陇","陈","陕","陟","陡","院","陵","陶","隆","隔","雀","雁","雄","雅","集","雍","雨","雷","雾","霍","霓","露","青","靖","静","韩","音","韶","頔","顺","颊","颍","风","飞","饮","饶","首","香","马","驮","驻","驿","骇","高","魏","鱼","鲁","鲜","鲤","鲮","鸡","鸣","鸭","鸽","鹤","鹦","鹭","鹰","鹿","麒","麟","麻","黄","黎","黑","黔","鼓","鼻","齐","龙",'',''];
const WATER_PAGE = 'http://xxfb.mwr.cn/sq_djdh.html?v=1.0';
let waterApiPath = { t: 0, path: '' };
let waterFont = { id: '', base: 0 };
let waterCache = { t: 0, data: null };

function waterHttp(url, opts) {
  const o = opts || {};
  const mod = url.indexOf('https:') === 0 ? https : http;
  return new Promise((resolve, reject) => {
    const req = mod.request(url, {
      method: o.method || 'GET',
      headers: Object.assign({
        'user-agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 Chrome/120 Safari/537.36',
        'accept': '*/*',
        'accept-language': 'zh-CN,zh;q=0.9',
        ...(o.body ? { 'content-length': Buffer.byteLength(o.body) } : {})
      }, o.headers || {}),
      timeout: o.timeout || 15000
    }, (r) => {
      const chunks = [];
      let size = 0;
      r.on('data', (c) => {
        size += c.length;
        if (size > 6 * 1024 * 1024) { req.destroy(new Error('upstream too large')); return; }
        chunks.push(c);
      });
      r.on('end', () => resolve({ status: r.statusCode, buf: Buffer.concat(chunks), headers: r.headers }));
    });
    req.on('timeout', () => req.destroy(new Error('upstream timeout')));
    req.on('error', reject);
    if (o.body) req.write(o.body);
    req.end();
  });
}

// 取 TTF cmap(format 4) 的最小码位
function cmapMinCode(buf) {
  try {
    const numTables = buf.readUInt16BE(4);
    let cmapOff = 0;
    for (let i = 0; i < numTables; i++) {
      const off = 12 + i * 16;
      if (buf.toString('ascii', off, off + 4) === 'cmap') { cmapOff = buf.readUInt32BE(off + 8); break; }
    }
    if (!cmapOff) return 0;
    const n = buf.readUInt16BE(cmapOff + 2);
    let min = 0;
    for (let i = 0; i < n; i++) {
      const subOff = cmapOff + buf.readUInt32BE(cmapOff + 4 + i * 8 + 4);
      if (buf.readUInt16BE(subOff) !== 4) continue;
      const segX2 = buf.readUInt16BE(subOff + 6);
      const ends = subOff + 14;
      const starts = ends + segX2 + 2;
      for (let s = 0; s < segX2 / 2; s++) {
        const st = buf.readUInt16BE(starts + s * 2);
        const en = buf.readUInt16BE(ends + s * 2);
        if (!st || st === 0xFFFF || en < st) continue;
        if (!min || st < min) min = st;
      }
    }
    return min;
  } catch (e) {
    return 0;
  }
}

function waterText(v, base) {
  if (v === null || v === undefined) return '';
  if (typeof v === 'number') return String(v);
  const s = String(v);
  const m = s.match(/otltag([\s\S]*?)#FontTag/);
  if (!m) return s.trim();
  let out = '';
  for (const ch of m[1]) {
    const cp = ch.codePointAt(0);
    if (cp < 0x3000) { out += ch; continue; }
    const idx = Math.round((cp - base) / 2);
    const c = WATER_TABLE[idx];
    out += c ? c : '·';
  }
  return out.trim();
}

async function waterData() {
  const now = Date.now();
  if (waterCache.data && now - waterCache.t < 300000) return waterCache.data;
  try {
    if (!waterApiPath.path || now - waterApiPath.t > 1800000) {
      const p = await waterHttp(WATER_PAGE, { timeout: 12000 });
      const html = p.buf.toString('utf8');
      const m = html.match(/url:\s*"([^"]+)"/);
      if (!m) throw new Error('water endpoint not found');
      waterApiPath = { t: now, path: m[1] };
    }
    const r = await waterHttp('http://xxfb.mwr.cn' + waterApiPath.path, {
      method: 'POST',
      body: 'null',
      headers: { 'content-type': 'application/json', 'referer': 'http://xxfb.mwr.cn/sq_djdh.html', 'origin': 'http://xxfb.mwr.cn' }
    });
    if (r.status !== 200) throw new Error('water upstream ' + r.status);
    const text = r.buf.toString('utf8');
    let parsed = null;
    try { parsed = JSON.parse(text); } catch (e) { parsed = null; }
    if (!parsed || !parsed.result || !parsed.result.length) throw new Error('water payload invalid');
    const list = parsed.result;
    const fm = text.match(/#([A-Za-z0-9_]+?)otltag/);
    if (!fm) throw new Error('water font id missing');
    if (waterFont.id !== fm[1]) {
      const f = await waterHttp('http://xxfb.mwr.cn/ttf/' + fm[1] + '.ttf', { timeout: 15000 });
      if (f.status !== 200) throw new Error('water font ' + f.status);
      const base = cmapMinCode(f.buf);
      if (!base) throw new Error('water font cmap invalid');
      waterFont = { id: fm[1], base: base };
    }
    const base = waterFont.base;
    const rows = [];
    let updated = '';
    let unknown = 0;
    for (let i = 0; i < list.length; i++) {
      const it = list[i];
      const p = waterText(it.addvnm, base);
      const b = waterText(it.bsnm, base);
      const rv = waterText(it.rvnm, base);
      const st = waterText(it.stnm, base);
      const z = waterText(it.z, base);
      if (!updated && it.tm) updated = String(it.tm).slice(5, 16);
      if (!st || !z || (p + b + rv + st + z).indexOf('·') >= 0) { unknown++; continue; }
      rows.push({
        p: p, b: b, r: rv, s: st, z: z,
        imp: waterText(it.importantSection, base) === '是',
        t: String(it.tm || '').slice(5, 16)
      });
    }
    const imp = rows.filter((x) => x.imp);
    const data = {
      ok: true,
      updated: updated,
      total: list.length,
      decoded: rows.length,
      impCount: imp.length,
      rows: imp.slice(0, 300),
      source: '水利部 · 全国水雨情信息网'
    };
    waterCache = { t: now, data: data };
    return data;
  } catch (e) {
    return { ok: false, error: String((e && e.message) || e) };
  }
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
    const d = await waterData();
    return json(res, d && d.ok ? 200 : 502, d);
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
    if (k === 'hw') {
      if (!/^\d{4}\/\d{2}\/\d{2}\/\d{6}_0_0\.png$/.test(String(P.f || ''))) {
        return json(res, 400, { ok: false, error: 'bad frame name' });
      }
      for (let i = 0; i < 2; i++) {
        const r = await fetchBin(NICT + String(P.f || ''));
        const ct = (r.headers && r.headers['content-type']) || '';
        if (r.status === 200 && r.body && r.body.length && ct.indexOf('image') >= 0 && r.body.length <= 900 * 1024) {
          const sm = await shrinkImg(r.body, 640, 78);
          return json(res, 200, {
            ok: true, mime: sm.mime, b64: sm.body.toString('base64'),
            kb: Math.round(sm.body.length / 1024)
          });
        }
      }
      return json(res, 502, { ok: false, error: 'frame upstream failed' });
    }

    // 红外整图：NSMC 主源（带 Referer 更接近正常访问）→ 重试 → 缓存兜底 → 向日葵真彩兜底
    const NSMC_HEAD = { referer: 'https://www.nsmc.org.cn/nsmc/cn/satellite/weather.html', accept: 'image/*,*/*' };
    let lastStatus = 0;
    for (let i = 0; i < 3; i++) {
      try {
        const r = await fetchBin(NSMC_IR, 12000, NSMC_HEAD);
        lastStatus = r.status;
        const ct = (r.headers && r.headers['content-type']) || '';
        if (r.status === 200 && r.body && r.body.length > 3000 && ct.indexOf('image') >= 0 &&
            r.body.length <= 900 * 1024) {
          const sm = await shrinkImg(r.body, 720, 72);
          SAT_IR_CACHE.at = Date.now();
          SAT_IR_CACHE.b64 = sm.body.toString('base64');
          SAT_IR_CACHE.mime = sm.mime;
          return json(res, 200, {
            ok: true, mime: sm.mime, b64: SAT_IR_CACHE.b64,
            source: 'nsmc', kb: Math.round(sm.body.length / 1024)
          });
        }
      } catch (e) { lastStatus = lastStatus || 599 }
      await new Promise((ok) => setTimeout(ok, 400 * (i + 1)));
    }
    if (SAT_IR_CACHE.b64 && Date.now() - SAT_IR_CACHE.at < 12 * 3600 * 1000) {
      return json(res, 200, {
        ok: true, mime: SAT_IR_CACHE.mime, b64: SAT_IR_CACHE.b64,
        stale: true, ageMin: Math.round((Date.now() - SAT_IR_CACHE.at) / 60000)
      });
    }
    // 最后兜底：向日葵 9 号最新真彩（红外源被限流时至少不空白）
    try {
      const latest = await getJson(NICT_LATEST);
      const raw = typeof latest === 'string' ? JSON.parse(latest) : latest;
      const t = new Date(String(raw.date).replace(' ', 'T') + 'Z');
      const f = t.getUTCFullYear() + '/' + p2s(t.getUTCMonth() + 1) + '/' + p2s(t.getUTCDate()) +
        '/' + p2s(t.getUTCHours()) + p2s(t.getUTCMinutes()) + '00_0_0.png';
      const r2 = await fetchBin(NICT + f);
      const ct2 = (r2.headers && r2.headers['content-type']) || '';
      if (r2.status === 200 && r2.body && r2.body.length && ct2.indexOf('image') >= 0) {
        const sm = await shrinkImg(r2.body, 640, 78);
        return json(res, 200, {
          ok: true, mime: sm.mime, b64: sm.body.toString('base64'),
          mode: 'trc', fallback: true, kb: Math.round(sm.body.length / 1024)
        });
      }
    } catch (e) { /* ignore */ }
    return json(res, 502, { ok: false, error: 'sat upstream failed', status: lastStatus });
  } catch (e) {
    return json(res, 502, { ok: false, error: String(e && e.message || e) });
  }
}


// 统一数据代理：小程序端所有第三方数据都从这里取，避免直连与域名白名单问题
async function handleData(req, res, q, body) {
  const P = qmap(q, body);
  const k = String(P.k || '');
  if (k === 'water') {
    const d = await waterData();
    return json(res, d && d.ok ? 200 : 502, d);
  }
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
  let prov = '', cnty = '';
  if (c.lat != null && c.lon != null) {
    try {
      const g = await getJson(PROXY_KEYS.reverse + '?latitude=' + c.lat + '&longitude=' + c.lon +
        '&localityLanguage=zh');
      prov = (g && (g.principalSubdivision || g.principalSubdivisionCode)) || '';
      cnty = (g && (g.locality || g.city)) || '';
      if (!c.name && g && g.city) c.name = g.city;
    } catch (e) {}
  }
  if (rec) {
    if (c.name) rec.city = c.name;
    if (c.lat != null && c.lon != null) { rec.lat = c.lat; rec.lon = c.lon; }
    if (prov) rec.prov = prov;
    if (cnty) rec.cnty = cnty;
    if (nick) rec.nick = nick;
    rec.t = now;
  } else {
    list.push({
      openid, tmpl, city: c.name || '', nick: nick || '',
      lat: c.lat != null ? c.lat : null, lon: c.lon != null ? c.lon : null,
      prov, cnty, t: now, lastPush: 0
    });
  }
  await writeList('subscribers.json', list);
  return json(res, 200, { ok: true, count: list.length });
}

// 取用户 openid：客户端登录 code 换 openid，供云数据库文档 _id 使用
async function handleMe(req, res, body) {
  const { code } = body || {};
  if (!code) return json(res, 400, { ok: false, error: 'missing code' });
  const s = await code2session(code);
  const openid = (s && s.openid) || '';
  if (!openid) return json(res, 400, { ok: false, error: 'code2session failed', detail: s });
  return json(res, 200, { ok: true, openid });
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

// ---------- 预警订阅：只在橙色及以上预警时推一条 ----------
let alarmCache = { t: 0, list: [] };
async function alarmList() {
  if (Date.now() - alarmCache.t < 5 * 60 * 1000 && alarmCache.list.length) return alarmCache.list;
  try {
    const r = await getJson(PROXY_KEYS.alarm + '?pageNo=1&pageSize=200');
    let j = r;
    if (typeof j === 'string') { try { j = JSON.parse(j); } catch (e) { j = null; } }
    let list = (j && j.data && j.data.page && j.data.page.list) || (j && j.data && j.data.list) || (j && j.list) || [];
    if (!Array.isArray(list)) list = [];
    alarmCache = { t: Date.now(), list };
  } catch (e) {
    console.log('[flybird] alarm fetch failed: ' + e.message);
  }
  return alarmCache.list;
}

function matchAlarm(list, names) {
  const ns = (names || []).filter(Boolean);
  if (!ns.length) return null;
  const levels = ['红色', '橙色'];
  for (let i = 0; i < levels.length; i++) {
    for (let k = 0; k < list.length; k++) {
      const it = list[k] || {};
      const t = String(it.title || '');
      if (t.indexOf(levels[i]) < 0) continue;
      for (let n = 0; n < ns.length; n++) {
        if (t.indexOf(ns[n]) >= 0) return { it, level: levels[i] };
      }
    }
  }
  return null;
}

function alarmData(it, level) {
  const title = String((it && it.title) || '');
  const pos = title.indexOf('发布');
  const unit = pos > 0 ? title.slice(0, pos) : '中央气象台';
  const body = pos > 0 ? title.slice(pos + 2) : title;
  const clean = body.replace(/预警信号|预警/g, '');
  const cat = clean.replace(/红色|橙色|黄色|蓝色/g, '').replace(/^信号/, '').trim();
  return {
    '预警类别': cat || '气象',
    '预警级别': level || '橙色',
    '预警内容': (title.length > 60 ? title.slice(0, 60) + '…' : title),
    '发布时间': (it && it.issuetime) ? String(it.issuetime) : '',
    '发布单位': unit || '中央气象台'
  };
}
function alarmText(it) {
  const title = String((it && it.title) || '');
  const pos = title.indexOf('发布');
  return pos > 0 ? title.slice(0, pos) : title;
}

async function handlePush(req, res, q) {
  const key = q.get('key') || (req.headers['x-push-key'] || '');
  if (PUSH_KEY && key !== PUSH_KEY) return json(res, 403, { ok: false, error: 'forbidden' });
  const sample = q.get('sample') === '1';
  const alerts = sample ? [] : await alarmList();
  const all = await readList('subscribers.json');
  if (!all.length) return json(res, 200, { ok: true, sent: 0, note: 'no subscribers', alerts: alerts.length });
  const ym = new Date().toISOString().slice(0, 7);
  const tk = await accessToken();
  let sent = 0, failed = 0, skipped = 0;
  const results = [];
  for (const s of all) {
    try {
      if (s.mym !== ym) { s.mym = ym; s.mcnt = 0; }
      s.mcnt = s.mcnt || 0;
      s.ids = s.ids || [];
      const hit = sample ? null : matchAlarm(alerts, [s.city, s.cnty]);
      if (!sample) {
        if (!hit) { skipped++; continue; }                       // 无橙/红预警：不发
        if (s.mcnt >= MONTH_CAP) { skipped++; continue; }         // 每月上限，远低于模板 60 条
        const aid = (hit.it && hit.it.alertid) || alarmText(hit.it);
        if (s.ids.indexOf(aid) >= 0) { skipped++; continue; }      // 同一条预警不重复
      }
      if ((s.lat == null || s.lon == null) && s.city) {
        try {
          const g = await getJson(GEO + '?name=' + encodeURIComponent(s.city) + '&count=1&language=zh');
          const h = g && g.results && g.results[0];
          if (h) { s.lat = h.latitude; s.lon = h.longitude; }
        } catch (e) {}
      }
      const w = await getJson(OPEN_METEO + '?latitude=' + (s.lat || 0) + '&longitude=' + (s.lon || 0) +
        '&current=temperature_2m,relative_humidity_2m,weather_code&timezone=auto');
      const cur = (w && w.current) || {};
      const data = hit ? alarmData(hit.it, hit.level) : {
        '预警类别': '天气提醒',
        '预警级别': '一般',
        '预警内容': weatherText(cur.weather_code) + '，' +
          (cur.temperature_2m != null ? Math.round(cur.temperature_2m) + '℃' : '—') + '，湿度' +
          (cur.relative_humidity_2m != null ? Math.round(cur.relative_humidity_2m) + '%' : '—'),
        '发布时间': new Date().toLocaleString('zh-CN', { hour12: false }),
        '发布单位': '飞鸟天气'
      };
      const r = await getJson(API_BASE + '/api/apps/subscribe_notification/developer/v1/notify', {
        method: 'POST',
        headers: { 'content-type': 'application/json', 'X-Token': tk },
        body: JSON.stringify({
          app_id: APPID,
          access_token: tk,
          open_id: s.openid,
          tpl_id: s.tmpl || TMPL_ID,
          data,
          page: 'pages/alert/alert'
        })
      });
      if (r && (r.err_no === 0 || r.err_no === '0')) {
        sent++;
        s.lastPush = Math.floor(Date.now() / 1000);
        if (hit) {
          s.mcnt = s.mcnt + 1;
          s.ids = s.ids.concat([(hit.it && hit.it.alertid) || alarmText(hit.it)]).slice(-20);
        }
      } else {
        failed++;
        results.push({ openid: s.openid, err: (r && r.err_tips) || (r && r.err_no) });
      }
    } catch (e) {
      failed++;
      results.push({ openid: s.openid, err: e.message });
    }
  }
  await writeList('subscribers.json', all);
  return json(res, 200, { ok: true, sent, failed, skipped, alerts: alerts.length, results: results.slice(0, 5) });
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
    if (u.pathname === '/health') return json(res, 200, { ok: true, tmpl: !!TMPL_ID, appid: !!APPID, secret: !!SECRET, storage: REDIS_HOST ? 'redis' : (TOS_AK ? 'tos' : 'file') });
    if (u.pathname === '/weather') { console.log('[flybird] ' + req.method + ' /weather r=' + (q.get('r') || obj.r || '-')); return await handleProxy(req, res, q, obj); }
    if (u.pathname === '/me' && req.method === 'POST') return await handleMe(req, res, obj);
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
  console.log('[flybird] listening on ' + PORT + ', alert push every 30min');
});

// 容器内定时器：每 30 分钟检查一次中央气象台预警，命中订阅城市的橙/红预警才推送
setInterval(async () => {
  try {
    const r = await fetchText('http://127.0.0.1:' + PORT + '/push?key=' + encodeURIComponent(PUSH_KEY));
    console.log('[flybird] alert check: ' + (r.body || '').slice(0, 120));
  } catch (e) {
    console.log('[flybird] alert check failed: ' + e.message);
  }
}, 30 * 60 * 1000);
