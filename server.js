const { WebSocketServer } = require("ws");

const port = Number(process.env.PORT) || 8080;
const wss = new WebSocketServer({ port, maxPayload: 8192 });
const users = new Map();
const pairs = new Map();
const relayed = new Set(["ring", "accept", "decline", "hangup"]);

const GUILD = "1525576639113859077";
const ROLE = "1525637138316656690";
const CLIENT_ID = process.env.DISCORD_CLIENT_ID || "1575959549473587320";
const CLIENT_SECRET = process.env.DISCORD_CLIENT_SECRET || "";
const REDIRECT_URI = process.env.DISCORD_REDIRECT_URI || "http://127.0.0.1";
const API = "https://discord.com/api/v10";
const checked = new Map();
let adminKey = "";

const send = (ws, msg) => {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(msg));
};

const unpair = (id) => {
  const other = pairs.get(id);
  pairs.delete(id);
  if (other && pairs.get(other) === id) pairs.delete(other);
  return other;
};

const adminIds = () => {
  const ids = [];
  for (const [k, u] of users) if (u.admin && u.ws.readyState === u.ws.OPEN) ids.push(k);
  return ids.sort().slice(0, 100);
};

const shareAdmins = () => {
  const ids = adminIds();
  const key = ids.join(",");
  if (key === adminKey) return;
  adminKey = key;
  const msg = JSON.stringify({ t: "admins", ids });
  for (const [, u] of users) if (u.ws.readyState === u.ws.OPEN) u.ws.send(msg);
};

const member = async (token) => {
  const hit = checked.get(token);
  if (hit && Date.now() - hit.at < 5 * 60 * 1000) return hit.result;

  const r = await fetch(`${API}/users/@me/guilds/${GUILD}/member`, { headers: { Authorization: "Bearer " + token } });
  let result;
  if (r.status === 404) result = { ok: true, admin: false, why: "You are not in the Velora Discord server" };
  else if (r.status === 401) result = { ok: false, forget: true, why: "Discord login expired, log in again" };
  else if (r.status === 429) result = { ok: false, why: "Discord is busy, try again in a minute" };
  else if (!r.ok) result = { ok: false, why: "Discord error " + r.status };
  else {
    const m = await r.json();
    const roles = Array.isArray(m.roles) ? m.roles : [];
    result = {
      ok: true,
      admin: roles.includes(ROLE),
      name: String(m.nick || m.user?.global_name || m.user?.username || "").slice(0, 32),
      why: roles.includes(ROLE) ? "" : "You don't have the admin role",
    };
  }

  if (result.ok || result.forget) {
    if (checked.size > 1000) checked.clear();
    checked.set(token, { at: Date.now(), result });
  }
  return result;
};

const exchange = async (code) => {
  const body = new URLSearchParams({
    client_id: CLIENT_ID,
    client_secret: CLIENT_SECRET,
    grant_type: "authorization_code",
    code,
    redirect_uri: REDIRECT_URI,
  });
  const r = await fetch(`${API}/oauth2/token`, {
    method: "POST",
    headers: { "Content-Type": "application/x-www-form-urlencoded" },
    body,
  });
  if (!r.ok) {
    console.log("token exchange failed " + r.status + " " + (await r.text()).slice(0, 200));
    return null;
  }
  const j = await r.json();
  return typeof j.access_token === "string" ? j.access_token : null;
};

wss.on("connection", (ws) => {
  let id = null;
  let admin = false;
  let lastAuth = 0;
  let lastCode = 0;
  let lastSay = 0;
  let lastSummon = 0;
  let budget = 20;
  let audio = 80;
  ws.alive = true;
  const refill = setInterval(() => {
    budget = 20;
    audio = 80;
  }, 1000);

  ws.on("pong", () => (ws.alive = true));

  const verify = async (token, fresh) => {
    const r = await member(token);
    if (ws.readyState !== ws.OPEN) return;
    admin = r.ok && r.admin;
    const entry = id ? users.get(id) : null;
    if (entry && entry.ws === ws) entry.admin = admin;
    send(ws, {
      t: "auth",
      ok: r.ok,
      admin,
      name: r.name || "",
      why: r.why || "",
      token: fresh && r.ok ? token : "",
      forget: !!r.forget,
    });
    shareAdmins();
  };

  const authFail = (why) => send(ws, { t: "auth", ok: false, admin: false, why, token: "", forget: false });

  ws.on("message", (raw, binary) => {
    if (binary) {
      if (--audio < 0 || !id || users.get(id)?.ws !== ws || raw.length > 4096) return;
      const other = pairs.get(id);
      const target = other && pairs.get(other) === id ? users.get(other) : null;
      if (target && target.ws.readyState === target.ws.OPEN) target.ws.send(raw, { binary: true });
      return;
    }

    if (--budget < 0) return;
    let m;
    try {
      m = JSON.parse(raw);
    } catch {
      return;
    }
    if (!m || typeof m !== "object" || typeof m.t !== "string") return;

    if (m.t === "code" || m.t === "auth") {
      const now = Date.now();
      if (m.t === "code" ? now - lastCode < 3000 : now - lastAuth < 3000) return;
      if (m.t === "code") lastCode = now;
      else lastAuth = now;

      if (m.t === "code") {
        if (typeof m.code !== "string" || m.code.length > 256) return;
        if (!CLIENT_SECRET) return authFail("Relay is missing DISCORD_CLIENT_SECRET");
        exchange(m.code)
          .then((token) => (token ? verify(token, true) : authFail("Discord login failed")))
          .catch(() => authFail("Could not reach Discord"));
      } else {
        if (typeof m.token !== "string" || m.token.length > 256) return;
        verify(m.token, false).catch(() => authFail("Could not reach Discord"));
      }
      return;
    }

    if (m.t === "logout") {
      admin = false;
      const entry = id ? users.get(id) : null;
      if (entry && entry.ws === ws) entry.admin = false;
      shareAdmins();
      return;
    }

    if (m.t === "hi") {
      if (typeof m.id !== "string" || !/^[A-Za-z0-9]{1,64}$/.test(m.id)) return;
      const held = users.get(m.id);
      if (held && held.ws !== ws && held.admin && !admin && held.ws.readyState === held.ws.OPEN) return;
      if (id && id !== m.id && users.get(id)?.ws === ws) {
        users.delete(id);
        unpair(id);
      }
      id = m.id;
      const name = String(m.name ?? "").replace(/[^\p{L}\p{N} _.-]/gu, "").slice(0, 16) || "Player";
      const room = String(m.room ?? "").replace(/[^ -~]/g, "").slice(0, 10);
      users.set(id, { ws, name, admin, room });
      send(ws, { t: "admins", ids: adminIds() });
      shareAdmins();
      return;
    }

    if (!id || users.get(id)?.ws !== ws) return;

    if (m.t === "list") {
      const list = [];
      for (const [k, u] of users) if (k !== id) list.push({ id: k, name: u.name, admin: !!u.admin, room: admin ? u.room || "" : "" });
      send(ws, { t: "users", users: list.slice(0, 50) });
      return;
    }

    if (m.t === "announce") {
      const now = Date.now();
      if (!admin || now - lastSay < 5000 || typeof m.text !== "string") return;
      const text = m.text.replace(/[<>\p{C}]/gu, "").trim().slice(0, 60);
      if (!text) return;
      lastSay = now;
      const count = Math.max(0, Math.min(10, parseInt(m.count, 10) || 0));
      const msg = JSON.stringify({ t: "announce", text, count, name: users.get(id).name });
      for (const [, u] of users) if (u.ws.readyState === u.ws.OPEN) u.ws.send(msg);
      return;
    }

    if (m.t === "summon") {
      const now = Date.now();
      const one = typeof m.to === "string";
      if (!admin || now - lastSummon < (one ? 1000 : 3000)) return;
      if (typeof m.room !== "string" || !/^[ -~]{1,10}$/.test(m.room)) return;
      lastSummon = now;
      const msg = JSON.stringify({ t: "summon", room: m.room, name: users.get(id).name });
      for (const [k, u] of users) {
        if (k === id || u.admin || u.ws.readyState !== u.ws.OPEN) continue;
        if (one && k !== m.to) continue;
        u.ws.send(msg);
      }
      return;
    }

    if (!relayed.has(m.t) || typeof m.to !== "string") return;
    const target = users.get(m.to);
    if (m.t === "hangup" || m.t === "decline") unpair(id);
    if (!target) {
      if (m.t === "ring") send(ws, { t: "offline", id: m.to });
      return;
    }

    if (m.t === "accept") {
      unpair(id);
      unpair(m.to);
      pairs.set(id, m.to);
      pairs.set(m.to, id);
    }

    send(target.ws, { t: m.t, from: id, name: users.get(id).name });
  });

  ws.on("close", () => {
    clearInterval(refill);
    if (!id || users.get(id)?.ws !== ws) return;
    users.delete(id);
    const other = unpair(id);
    const target = other ? users.get(other) : null;
    if (target) send(target.ws, { t: "hangup", from: id, name: "" });
    shareAdmins();
  });
});

setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.alive) {
      ws.terminate();
      continue;
    }
    ws.alive = false;
    ws.ping();
  }
}, 30000);

console.log("Velora relay on port " + port + (CLIENT_SECRET ? "" : " (admin login disabled: no DISCORD_CLIENT_SECRET)"));
