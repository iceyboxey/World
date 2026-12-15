// World multiplayer server: every player owns a planet in one shared universe.
const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = process.env.PORT || 3000;
const MAX_PLAYERS = 16;
const MAX_PLANETS = 24;             // includes planets whose owner has left
const MAX_CHANGES = 10000;          // changes remembered per planet

const page = path.join(__dirname, 'index.html');
const server = http.createServer((req, res) => {
  const url = req.url.split('?')[0];
  if (url === '/healthz') return res.end('ok');
  if (url !== '/' && url !== '/index.html') { res.writeHead(404); return res.end('Not found'); }
  res.writeHead(200, { 'content-type': 'text/html; charset=utf-8', 'cache-control': 'no-cache' });
  fs.createReadStream(page).pipe(res);
});

const wss = new WebSocketServer({ server, maxPayload: 4 * 1024 * 1024 });
const planets = new Map();          // planet id -> { id, slot, key, name, seed, changes, seen }
const players = new Map();          // player id -> { ws, home, on, state }
let nextPlayer = 1, nextPlanet = 1;

// Weird planets everybody can visit. They are always there and everyone can build on them.
[['Candy', 'candy', 271828], ['Lava', 'lava', 314159], ['Cheese', 'cheese', 161803], ['Spore', 'spore', 141421]].forEach(([name, kind, seed], i) => {
  const id = nextPlanet++;
  planets.set(id, { id, slot: 100 + i, key: null, name, kind, seed, changes: [], seen: Date.now(), wild: true });
});

const send = (ws, msg) => { if (ws.readyState === WebSocket.OPEN) ws.send(JSON.stringify(msg)); };
const others = (id, msg, filter) => players.forEach((p, other) => {
  if (other !== id && p.home && (!filter || filter(p))) send(p.ws, msg);
});
const online = planet => planet.wild || [...players.values()].some(p => p.home === planet.id);
const info = p => ({ id: p.id, slot: p.slot, seed: p.seed, name: p.name, online: online(p), kind: p.kind });
const count = () => others(0, { t: 'count', n: [...players.values()].filter(p => p.home).length });

const num = v => typeof v === 'number' && Number.isFinite(v) && Math.abs(v) < 1e6;
const vec = (v, n = 3) => Array.isArray(v) && v.length === n && v.every(num);
const tag = v => typeof v === 'string' && v.length > 0 && v.length < 64;
const cleanName = v => String(v || '').trim().slice(0, 16);

function cleanChange(c) {
  if (!c) return null;
  if (c.k === 'ground' && vec(c.h) && vec(c.p) && vec(c.u) && num(c.r) && c.r > 0 && c.r <= 1.2 && [0, 1, 2].includes(c.m))
    return { k: c.k, a: !!c.a, h: c.h, r: c.r, m: c.m, p: c.p, u: c.u };
  if (c.k === 'tree' && vec(c.p)) return { k: c.k, p: c.p };
  if (c.k === 'wall' && tag(c.id) && vec(c.p) && vec(c.q, 4)) return { k: c.k, id: c.id, p: c.p, q: c.q };
  if (c.k === 'unwall' && tag(c.id)) return { k: c.k, id: c.id };
  return null;
}

// Find the planet that belongs to this browser, or make a new one.
function planetFor(key, name, save) {
  for (const p of planets.values()) if (p.key === key) return p;
  if ([...planets.values()].filter(p => !p.wild).length >= MAX_PLANETS) {
    const oldest = [...planets.values()].filter(p => !online(p)).sort((a, b) => a.seen - b.seen)[0];
    planets.delete(oldest.id);
    others(0, { t: 'removed', id: oldest.id });
  }
  const used = new Set([...planets.values()].map(p => p.slot));
  let slot = 0;
  while (used.has(slot)) slot++;
  const planet = { id: nextPlanet++, slot, key, name, seed: Math.floor(Math.random() * 1e9), changes: [], seen: Date.now() };
  // The browser kept a copy of this player's world (the server forgets everything when it restarts): bring it back.
  if (save && Number.isInteger(save.seed) && save.seed >= 0 && save.seed < 1e9 && Array.isArray(save.changes)) {
    planet.seed = save.seed;
    planet.changes = save.changes.slice(0, MAX_CHANGES).map(cleanChange).filter(Boolean);
  }
  planets.set(planet.id, planet);
  return planet;
}

wss.on('connection', ws => {
  if (players.size >= MAX_PLAYERS) return ws.close(1013, 'full');
  const id = nextPlayer++;
  const me = { ws, home: 0, on: 0, state: null };
  players.set(id, me);
  ws.alive = true;
  ws.on('pong', () => { ws.alive = true; });

  ws.on('message', data => {
    let msg;
    try { msg = JSON.parse(data); } catch { return; }
    if (!msg) return;

    if (msg.t === 'hello' && !me.home && tag(msg.key)) {
      const planet = planetFor(msg.key, cleanName(msg.name) || 'Player ' + id, msg.save);
      me.home = planet.id;
      planet.seen = Date.now();
      send(ws, {
        t: 'welcome', id, home: planet.id,
        planets: [...planets.values()].map(info),
        players: [...players].filter(([other, p]) => other !== id && p.state).map(([other, p]) => ({ id: other, ...p.state })),
      });
      others(id, { t: 'info', planet: info(planet) });
      count();
    } else if (!me.home) {
      return;
    } else if (msg.t === 'reset') {
      const planet = planets.get(me.home);
      if (!planet || Date.now() - (me.resetAt || 0) < 3000) return;
      me.resetAt = Date.now();
      planet.seed = Math.floor(Math.random() * 1e9);
      planet.changes = [];
      players.forEach(p => send(p.ws, { t: 'reset', planet: info(planet) }));
    } else if (msg.t === 'visit' && planets.has(msg.planet)) {
      me.on = msg.planet;
      send(ws, { t: 'planet', id: me.on, changes: planets.get(me.on).changes });
    } else if (msg.t === 'state' && vec(msg.p) && vec(msg.u) && vec(msg.f) && planets.has(msg.sys)) {
      const name = cleanName(msg.n) || 'Player ' + id;
      me.state = { sys: msg.sys, p: msg.p, u: msg.u, f: msg.f, s: !!msg.s, n: name };
      others(id, { t: 'state', id, ...me.state });
      const home = planets.get(me.home);
      if (home && home.name !== name) { home.name = name; others(0, { t: 'info', planet: info(home) }); }
    } else if (msg.t === 'change' && msg.planet === me.on && planets.has(me.on)) {
      const change = cleanChange(msg.c);
      if (!change) return;
      const planet = planets.get(me.on);
      if (planet.changes.length < MAX_CHANGES) planet.changes.push(change);
      others(id, { t: 'change', planet: me.on, c: change }, p => p.on === me.on);
    }
  });
  ws.on('error', () => {});
  ws.on('close', () => {
    players.delete(id);
    others(id, { t: 'leave', id });
    const home = planets.get(me.home);
    if (home) { home.seen = Date.now(); others(id, { t: 'info', planet: info(home) }); }
    count();
  });
});

// drop connections that have silently died
setInterval(() => wss.clients.forEach(ws => {
  if (!ws.alive) return ws.terminate();
  ws.alive = false;
  ws.ping();
}), 30000);

server.listen(PORT, '0.0.0.0', () => console.log(`World universe is running on port ${PORT}`));
