'use strict';
const WebSocket = require('ws');
const tls = require('tls');
const http2 = require('http2');
const fs = require('fs');
const os = require('os');

try { os.setPriority(process.pid, -20); } catch {}
// dc: 9g71
//gg/zonevanity
//dengim degilsinizzzzz.
const CONFIG = {
  token:    'BURAYA_SELF_TOKEN',
  guildId:  'BURAYA_GUILD_ID', 
  poolSize: '12',                  // burayı spray den 1 fazla yap
  spray:    '11',                  
  h2Pool:   '12',                  // aynı şekilde burayıda h2sprayden +1
  h2Spray:  '11',                
};


const TOKEN = CONFIG.token;
const GUILD_ID = CONFIG.guildId;
const POOL_SIZE = Number(CONFIG.poolSize) || 1;
const SPRAY = Math.min(Math.max(Number(CONFIG.spray) || 1, 1), POOL_SIZE);
const H2_POOL = Number(CONFIG.h2Pool) || 1;
const H2_SPRAY = Math.min(Math.max(Number(CONFIG.h2Spray) || 1, 1), H2_POOL);
const DEDUP_MS = 30000; 
const API_HOST = 'discord.com';
const API_VER = 'v9';
const API_PORT = 443;

const CHROME = '131.0.0.0';
const BUILD = 373281; 
const UA =
  'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 ' +
  `(KHTML, like Gecko) Chrome/${CHROME} Safari/537.36`;
const SUPER = {
  os: 'Windows', browser: 'Chrome', device: '', system_locale: 'en-US',
  browser_user_agent: UA, browser_version: CHROME, os_version: '10',
  referrer: '', referring_domain: '', referrer_current: '',
  referring_domain_current: '', release_channel: 'stable',
  client_build_number: BUILD, client_event_source: null,
};
const XSUPER = Buffer.from(JSON.stringify(SUPER)).toString('base64');

const US_EAST = 'wss://gateway-us-east1-b.discord.gg/?v=9&encoding=json&compress=false';
const GENERIC = 'wss://gateway.discord.gg/?v=9&encoding=json&compress=false';
const WS_PRIMARY = [US_EAST, GENERIC];
const WS_COUNT = WS_PRIMARY.length;

const OP = {
  HEARTBEAT: 1, IDENTIFY: 2, RESUME: 6,
  RECONNECT: 7, INVALID_SESSION: 9, HELLO: 10, HEARTBEAT_ACK: 11,
};


function seqFromBuf(buf, from) {
  const i = buf.indexOf('"s":', from, 'latin1');
  if (i === -1) return -1;
  let j = i + 4;
  if (buf[j] === 110) return -1; 
  let n = 0, c;
  while ((c = buf[j]) >= 48 && c <= 57) { n = n * 10 + (c - 48); j++; }
  return n;
}

const TLS_OPTS = { minVersion: 'TLSv1.3', ALPNProtocols: ['http/1.1'] };
const H2_OPTS = {
  ALPNProtocols: ['h2'],
  minVersion: 'TLSv1.3',
  settings: { enablePush: false, initialWindowSize: 1 << 20, maxHeaderListSize: 8192 },
};
const WS_OPTS = {
  perMessageDeflate: false, skipUTF8Validation: true,
  followRedirects: false, handshakeTimeout: 3000, origin: 'https://discord.com',
};


const MFA_FILE = `${__dirname}/mfa.txt`;
const MFA_REFRESH_MS = 290000; 

class VanitySniper {
  constructor(token, guildId) {
    this.token = token;
    this.guildId = guildId;
    this.mfa = '';
    this.buildHead();
    this.ka = Buffer.from(
      `GET /api/${API_VER}/gateway HTTP/1.1\r\nHost: ${API_HOST}\r\nConnection: keep-alive\r\n\r\n`,
      'latin1'
    );
    this.pool = [];
    this.rr = 0;
    this.sess = null;
    for (let i = 0; i < POOL_SIZE; i++) {
      this.pool.push({ sock: null, ready: false, warming: false });
      this.warm(i);
    }
    this.keep = setInterval(() => {
      for (let i = 0; i < POOL_SIZE; i++) {
        const s = this.pool[i];
        if (s.ready && s.sock) { try { s.sock.write(this.ka); } catch {} } 
        else this.warm(i); 
      }
    }, 15000);
    if (this.keep.unref) this.keep.unref();
  }

  buildHead() {
    this.head = Buffer.from(
      `PATCH /api/${API_VER}/guilds/${this.guildId}/vanity-url HTTP/1.1\r\n` +
        `Host: ${API_HOST}\r\n` +
        `Authorization: ${this.token}\r\n` +
        (this.mfa ? `X-Discord-MFA-Authorization: ${this.mfa}\r\n` : '') +
        `Content-Type: application/json\r\n` +
        `Accept: */*\r\n` +
        `Accept-Language: en-US\r\n` +
        `Accept-Encoding: identity\r\n` +
        `Origin: https://discord.com\r\n` +
        `Referer: https://discord.com/channels/@me\r\n` +
        `User-Agent: ${UA}\r\n` +
        `X-Super-Properties: ${XSUPER}\r\n` +
        `X-Discord-Locale: en-US\r\n` +
        `X-Debug-Options: bugReporterEnabled\r\n` +
        `Connection: keep-alive\r\n`,
      'latin1'
    );
  }
  setMfa(mfa) { this.mfa = mfa; this.buildHead(); }

  warm(i) {
    const s = this.pool[i];
    if (s.ready || s.warming) return;
    s.warming = true;
    const sock = tls.connect({
      host: API_HOST, port: API_PORT, servername: API_HOST,
      session: this.sess, ...TLS_OPTS,
    });
    sock.setNoDelay(true);
    sock.setKeepAlive(true, 15000); 
    const to = setTimeout(() => { try { sock.destroy(); } catch {} }, 5000);
    sock.once('secureConnect', () => {
      clearTimeout(to);
      s.warming = false; s.ready = true; s.sock = sock;
    });
    sock.on('session', (x) => (this.sess = x));
    sock.on('data', (b) => this.onResp(b));
    sock.on('error', () => { clearTimeout(to); s.ready = false; s.warming = false; s.sock = null; });
    sock.on('close', () => {
      clearTimeout(to);
      s.ready = false; s.warming = false; s.sock = null;
      setTimeout(() => this.warm(i), 200);
    });
  }

  onResp(buf) {
    const s = buf.toString('latin1');
    const m = s.match(/^HTTP\/[\d.]+ (\d{3})/);
    if (m && +m[1] >= 400) {
      const bi = s.indexOf('\r\n\r\n');
      const body = bi !== -1 ? s.slice(bi + 4).trim() : '';
      console.log(`[H1 ${m[1]}] ${body || s.slice(0, s.indexOf('\r\n'))}`);
    }
  }

  fire(code) {
    const body = `{"code":"${code}"}`;
    const tail = `Content-Length: ${Buffer.byteLength(body)}\r\n\r\n${body}`; 
    let sent = 0;
    for (let n = 0; n < POOL_SIZE && sent < SPRAY; n++) {
      const c = this.pool[(this.rr + n) % POOL_SIZE];
      if (c.ready && c.sock && c.sock.writable) { 
        const sock = c.sock;
        sock.cork(); 
        sock.write(this.head);
        sock.write(tail);
        sock.uncork();
        sent++;
      }
    }
    this.rr = (this.rr + 1) % POOL_SIZE;
    if (sent === 0) for (let i = 0; i < POOL_SIZE; i++) this.warm(i); 
  }
}

class H2Sniper {
  constructor(token, guildId, poolSize, spray) {
    this.poolSize = Math.max(poolSize || 1, 1);
    this.spray = Math.min(Math.max(spray || 1, 1), this.poolSize);
    this.hdr = {
      ':method': 'PATCH',
      ':path': `/api/${API_VER}/guilds/${guildId}/vanity-url`,
      ':scheme': 'https',
      ':authority': API_HOST,
      authorization: token,
      'content-type': 'application/json',
      accept: '*/*',
      'accept-language': 'en-US',
      origin: 'https://discord.com',
      referer: 'https://discord.com/channels/@me',
      'user-agent': UA,
      'x-super-properties': XSUPER,
      'x-discord-locale': 'en-US',
      'x-debug-options': 'bugReporterEnabled',
    };
    this.pool = [];
    this.rr = 0;
    for (let i = 0; i < this.poolSize; i++) {
      this.pool.push({ session: null, ready: false, warming: false });
      this.warm(i);
    }
    this.keep = setInterval(() => {
      for (let i = 0; i < this.poolSize; i++) {
        const c = this.pool[i];
        if (c.session && !c.session.destroyed) { try { c.session.ping(() => {}); } catch {} } 
        else this.warm(i); 
      }
    }, 15000);
    if (this.keep.unref) this.keep.unref();
  }

  setMfa(mfa) {
    if (mfa) this.hdr['x-discord-mfa-authorization'] = mfa;
    else delete this.hdr['x-discord-mfa-authorization'];
  }

  warm(i) {
    const c = this.pool[i];
    if (c.ready || c.warming) return;
    c.warming = true;
    const s = http2.connect(`https://${API_HOST}`, H2_OPTS);
    c.session = s;
    c.ready = false;
    const to = setTimeout(() => { try { s.destroy(); } catch {} }, 5000);
    s.on('connect', () => {
      clearTimeout(to);
      c.ready = true; c.warming = false;
      try { s.socket.setNoDelay(true); } catch {}
    });
    s.on('error', () => { clearTimeout(to); c.ready = false; c.warming = false; });
    s.on('goaway', () => { try { s.destroy(); } catch {} });
    s.on('close', () => {
      clearTimeout(to);
      c.ready = false; c.warming = false; c.session = null;
      setTimeout(() => this.warm(i), 200);
    });
  }

  fire(code) {
    const body = `{"code":"${code}"}`;
    this.hdr['content-length'] = String(Buffer.byteLength(body));
    let sent = 0;
    for (let n = 0; n < this.poolSize && sent < this.spray; n++) {
      const idx = (this.rr + n) % this.poolSize;
      const c = this.pool[idx];
      if (!c.ready || !c.session || c.session.destroyed) { this.warm(idx); continue; }
      let req;
      try { req = c.session.request(this.hdr); } catch { this.warm(idx); continue; }
      req.on('response', (h) => {
        const st = h[':status'];
        if (st >= 400) { 
          let d = '';
          req.setEncoding('utf8');
          req.on('data', (ch) => (d += ch));
          req.on('end', () => console.log(`[H2 ${st}] ${d}`));
        } else req.resume(); 
      });
      req.on('error', () => {});
      req.end(body);
      sent++;
    }
    this.rr = (this.rr + 1) % this.poolSize;
    if (sent === 0) for (let i = 0; i < this.poolSize; i++) this.warm(i);
  }
}


const FATAL = new Set([4004, 4010, 4011, 4012, 4013, 4014]);

class Gateway {
  constructor(id, token, primaryUrl, onFreed) {
    this.id = id; this.token = token; this.onFreed = onFreed;
    this.primaryUrl = primaryUrl;
    this.ws = null;
    this.sessionId = null; this.resumeUrl = null; this.seq = null;
    this.hbTimer = null; this.hbMs = 0; this.ack = false;
    this.attempts = 0; this.reTimer = null; this.dead = false;
    this.vanity = new Map();
    this.primaryDead = false; this.primaryFail = 0;
    this.sawReady = false; this.onPrimary = false;
    this.connect(true);
  }

  base(fresh) {
    if (!fresh && this.resumeUrl) return this.resumeUrl;
    return this.primaryDead ? GENERIC : this.primaryUrl;
  }

  connect(fresh) {
    const t = this.base(fresh);
    this.onPrimary = t === this.primaryUrl;
    this.sawReady = false;
    const u = t.includes('?') ? t : `${t}/?v=9&encoding=json&compress=false`;
    this.ws = new WebSocket(u, WS_OPTS);
    const openTo = setTimeout(() => { try { this.ws.terminate(); } catch {} }, 10000);
    this.ws.on('open', () => clearTimeout(openTo));
    this.ws.on('message', (d) => this.onMsg(d));
    this.ws.on('error', (e) => { clearTimeout(openTo); this.log(`err ${e.message}`); });
    this.ws.on('close', (c) => { clearTimeout(openTo); this.onClose(c); });
  }

  onMsg(raw) {
    if (!Buffer.isBuffer(raw)) raw = Buffer.from(raw);

    if (raw[0] === 123 && raw[5] === 34) {
      const te = raw.indexOf(34, 6);
      const ev = raw.toString('latin1', 6, te);

      const s = seqFromBuf(raw, te);
      if (s >= 0) this.seq = s;

      if (ev === 'GUILD_UPDATE') { this.onGuildUpdate(raw); return; }
      if (ev === 'READY') { this.onReady(JSON.parse(raw).d); return; }
      return; 
    }

    let p;
    try { p = JSON.parse(raw); } catch { return; }
    if (p.s != null) this.seq = p.s;
    const op = p.op;

    if (op === OP.HELLO) {
      this.hbMs = p.d.heartbeat_interval;
      this.startHb();
      if (this.sessionId && this.resumeUrl) this.resume(); else this.identify();
    } else if (op === OP.HEARTBEAT_ACK) {
      this.ack = true;
      this.attempts = 0; this.sawReady = true;
    } else if (op === OP.HEARTBEAT) {
      this.sendHb();
    } else if (op === OP.RECONNECT) {
      this.reconnect(true);
    } else if (op === OP.INVALID_SESSION) {
      if (!p.d) this.clearSession();
      setTimeout(() => this.reconnect(Boolean(p.d)), 1000 + Math.random() * 4000);
    }
  }
  onGuildUpdate(raw) {
    const s = raw.toString('latin1');


    const vk = s.indexOf('"vanity_url_code":');
    if (vk === -1) return;

    const dPos = s.indexOf('"d":{');
    if (dPos === -1) return;
    const ip = s.indexOf('"id":"', dPos);
    if (ip === -1) return;
    const is = ip + 6;
    const gid = s.slice(is, s.indexOf('"', is));
    if (gid === GUILD_ID) return; 

    let code;
    const vv = vk + 18; 
    if (s.charCodeAt(vv) === 34) {           
      code = s.slice(vv + 1, s.indexOf('"', vv + 1));
    } else if (s.startsWith('null', vv)) {   
      code = null;
    } else return;

    const prev = this.vanity.get(gid);
    if (prev !== code) {
      if (prev) this.onFreed(prev);  
      if (code) this.vanity.set(gid, code);
      else this.vanity.delete(gid);
    }
  }

  onReady(d) {
    this.sessionId = d.session_id;
    this.resumeUrl = d.resume_gateway_url;
    this.attempts = 0; this.sawReady = true; this.primaryFail = 0;
    this.vanity.clear(); 
    const g = d.guilds;
    if (g) for (let i = 0; i < g.length; i++)
      if (g[i].id !== GUILD_ID && g[i].vanity_url_code) this.vanity.set(g[i].id, g[i].vanity_url_code);
    this.log(`READY ${d.user.username} | guild=${g ? g.length : 0} | vanity=${this.vanity.size}`);
    if (this.vanity.size) console.log(`[WS${this.id}] cached: ${[...this.vanity.values()].join(', ')}`);
  }

  startHb() {
    this.stopHb();
    this.ack = true;
    this.hbInit = setTimeout(() => {
      if (!this.open()) return;
      this.sendHb();
      this.hbTimer = setInterval(() => this.sendHb(), this.hbMs);
    }, this.hbMs * Math.random());
  }

  sendHb() {
    if (!this.open()) return;
    if (!this.ack) { try { this.ws.close(4009); } catch {} return; } 
    this.ack = false;
    this.send({ op: OP.HEARTBEAT, d: this.seq });
  }

  stopHb() {
    if (this.hbTimer) clearInterval(this.hbTimer);
    if (this.hbInit) clearTimeout(this.hbInit);
    this.hbTimer = null; this.hbInit = null;
  }

  identify() {
    this.send({
      op: OP.IDENTIFY,
      d: {
        token: this.token,
        properties: SUPER,
        presence: { status: 'online', since: 0, activities: [], afk: false },
        compress: false,
      },
    });
  }

  resume() {
    this.send({ op: OP.RESUME, d: { token: this.token, session_id: this.sessionId, seq: this.seq } });
  }

  onClose(code) {
    this.stopHb();
    if (this.dead) return;
    if (FATAL.has(code)) { this.log(`FATAL ${code}`); return; }
    if (this.onPrimary && !this.sawReady && !this.primaryDead && ++this.primaryFail >= 2) {
      this.primaryDead = true;
      this.log('bölgesel host yanıt vermedi → generic gateway');
    }
    this.reconnect(true);
  }

  reconnect(tryResume) {
    this.stopHb();
    if (this.ws) {
      try { this.ws.removeAllListeners(); if (this.open()) this.ws.close(); } catch {}
      this.ws = null;
    }
    if (!tryResume) this.clearSession();
    if (this.reTimer) return;
    const delay = Math.min(1000 * 2 ** this.attempts, 30000) + Math.random() * 1000;
    this.attempts++;
    this.reTimer = setTimeout(() => { this.reTimer = null; this.connect(!tryResume); }, delay);
  }

  clearSession() { this.sessionId = null; this.resumeUrl = null; this.seq = null; }
  send(x) { if (this.open()) { try { this.ws.send(JSON.stringify(x)); } catch {} } }
  open() { return this.ws && this.ws.readyState === WebSocket.OPEN; }
  log(m) { console.log(`[WS${this.id}] ${m}`); }
  destroy() {
    this.dead = true; this.stopHb();
    if (this.reTimer) clearTimeout(this.reTimer);
    if (this.ws) try { this.ws.removeAllListeners(); this.ws.close(1000); } catch {}
  }
}

const sniper = new VanitySniper(TOKEN, GUILD_ID); 
const h2 = new H2Sniper(TOKEN, GUILD_ID, H2_POOL, H2_SPRAY); 

function refreshMfa() {
  fs.readFile(MFA_FILE, 'utf8', (err, data) => {
    if (err) return; 
    const t = data.trim();
    if (!t) return;
    sniper.setMfa(t);
    h2.setMfa(t);
    console.log('Mfa Token Refreshed');
  });
}
refreshMfa();
const mfaTimer = setInterval(refreshMfa, MFA_REFRESH_MS);
if (mfaTimer.unref) mfaTimer.unref();

const firedAt = new Map(); 
function onFreed(code) {
  const t = Date.now();
  const last = firedAt.get(code);
  if (last && t - last < DEDUP_MS) return;
  firedAt.set(code, t);
  sniper.fire(code);
  h2.fire(code);
  console.log(`fire = ${code}`); 
}

const sweep = setInterval(() => {
  const cut = Date.now() - DEDUP_MS;
  for (const [k, v] of firedAt) if (v < cut) firedAt.delete(k);
}, 30000);
if (sweep.unref) sweep.unref();

const gateways = [];
for (let i = 0; i < WS_COUNT; i++)
  gateways.push(new Gateway(i + 1, TOKEN, WS_PRIMARY[i], onFreed));


process.on('unhandledRejection', () => {});
process.on('uncaughtException', (e) => console.error('[ERR]', e.message));
process.on('SIGINT', () => { for (const g of gateways) g.destroy(); process.exit(0); });
