const { WebSocketServer } = require("ws");

const port = Number(process.env.PORT) || 8080;
const wss = new WebSocketServer({ port, maxPayload: 2048 });
const users = new Map();
const relayed = new Set(["ring", "accept", "decline", "hangup"]);

const send = (ws, msg) => {
  if (ws.readyState === ws.OPEN) ws.send(JSON.stringify(msg));
};

wss.on("connection", (ws) => {
  let id = null;
  let budget = 20;
  ws.alive = true;
  const refill = setInterval(() => (budget = 20), 1000);

  ws.on("pong", () => (ws.alive = true));

  ws.on("message", (raw) => {
    if (--budget < 0) return;
    let m;
    try {
      m = JSON.parse(raw);
    } catch {
      return;
    }
    if (!m || typeof m !== "object" || typeof m.t !== "string") return;

    if (m.t === "hi") {
      if (typeof m.id !== "string" || !/^[A-Za-z0-9]{1,64}$/.test(m.id)) return;
      if (id && id !== m.id && users.get(id)?.ws === ws) users.delete(id);
      id = m.id;
      const name = String(m.name ?? "").replace(/[^\p{L}\p{N} _.-]/gu, "").slice(0, 16) || "Player";
      users.set(id, { ws, name });
      return;
    }

    if (!id || users.get(id)?.ws !== ws) return;

    if (m.t === "list") {
      const list = [];
      for (const [k, u] of users) if (k !== id) list.push({ id: k, name: u.name });
      send(ws, { t: "users", users: list.slice(0, 50) });
      return;
    }

    if (!relayed.has(m.t) || typeof m.to !== "string") return;
    const target = users.get(m.to);
    if (!target) {
      if (m.t === "ring") send(ws, { t: "offline", id: m.to });
      return;
    }

    const out = { t: m.t, from: id, name: users.get(id).name };
    if (m.t === "accept" && typeof m.room === "string") out.room = m.room.slice(0, 32);
    send(target.ws, out);
  });

  ws.on("close", () => {
    clearInterval(refill);
    if (id && users.get(id)?.ws === ws) users.delete(id);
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

console.log("Velora relay on port " + port);
