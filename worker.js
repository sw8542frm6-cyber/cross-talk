// Crosstalk: anonymous text chat that only pairs people who picked different genders.
// One Cloudflare Worker (serves the page) + one Durable Object (the matching lobby).

const GENDERS = ["woman", "man", "nonbinary"];
const MAX_TEXT = 500;
const DAY = 24 * 60 * 60 * 1000;
const REPORTS_TO_BAN = 3;      // different people, within 24 hours
const REMATCH_PAUSE = 15000;   // don't pair the same two again this soon
const BLOCKED_CONTENT = /(https?:\/\/|www\.|\b[\w-]+\.(com|net|org|in|io|me|co|gg|ly|xyz)\b|@[\w.-]+\.\w+|(\d[\s().-]*){8,})/i;

export default {
  async fetch(request, env) {
    const url = new URL(request.url);
    if (url.pathname === "/ws") {
      if (request.headers.get("Upgrade") !== "websocket") return new Response("Expected WebSocket", { status: 426 });
      const origin = request.headers.get("Origin");
      if (!origin || new URL(origin).host !== url.host) return new Response("Forbidden", { status: 403 });
      return env.LOBBY.get(env.LOBBY.idFromName("main")).fetch(request);
    }
    return new Response(PAGE, {
      headers: {
        "content-type": "text/html; charset=utf-8",
        "x-content-type-options": "nosniff",
        "x-frame-options": "DENY",
        "referrer-policy": "no-referrer",
      },
    });
  },
};

export class Lobby {
  constructor(ctx) {
    this.ctx = ctx;
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
  }

  async fetch(request) {
    const who = await this.hash(request.headers.get("CF-Connecting-IP") || "local");
    const [client, server] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(server);
    server.serializeAttachment({
      id: crypto.randomUUID(), who, state: "idle", g: null, peer: null,
      last: null, lastAt: 0, blocked: [], times: [],
    });
    this.broadcastOnline();
    return new Response(null, { status: 101, webSocket: client });
  }

  // IP addresses are never stored as-is, only as a salted hash.
  async hash(value) {
    let salt = await this.ctx.storage.get("salt");
    if (!salt) {
      salt = crypto.randomUUID();
      await this.ctx.storage.put("salt", salt);
    }
    const bytes = await crypto.subtle.digest("SHA-256", new TextEncoder().encode(salt + value));
    return [...new Uint8Array(bytes)].slice(0, 8).map((b) => b.toString(16).padStart(2, "0")).join("");
  }

  async webSocketMessage(ws, raw) {
    if (typeof raw !== "string" || raw.length > 4000) return;
    let m;
    try { m = JSON.parse(raw); } catch { return; }
    if (!m || typeof m !== "object") return;

    if (m.t === "find") return this.find(ws, m);
    if (m.t === "stop") return this.leave(ws, "idle");

    const me = ws.deserializeAttachment();
    if (me.state !== "paired") return;
    const peer = this.byId(me.peer);
    if (!peer) return this.leave(ws, "idle");

    if (m.t === "typing") return send(peer, { t: "typing" });

    if (m.t === "msg") {
      const text = String(m.text || "").trim().slice(0, MAX_TEXT);
      if (!text) return;
      const now = Date.now();
      me.times = me.times.filter((t) => now - t < 5000);
      if (me.times.length >= 6) return send(ws, { t: "notice", text: "Slow down a little." });
      me.times.push(now);
      ws.serializeAttachment(me);
      if (BLOCKED_CONTENT.test(text)) return send(ws, { t: "notice", text: "Links, emails and phone numbers are blocked." });
      send(peer, { t: "msg", text });
      return send(ws, { t: "sent", text });
    }

    if (m.t === "report") return this.report(ws, peer);
  }

  async find(ws, m) {
    let me = ws.deserializeAttachment();
    if (m.adult !== true || !GENDERS.includes(m.g)) return;
    const until = await this.ctx.storage.get("ban:" + me.who);
    if (until > Date.now()) return send(ws, { t: "banned" });

    if (me.state === "paired") this.leave(ws, "idle");
    me = ws.deserializeAttachment();
    me.g = m.g;
    me.state = "waiting";
    me.since = me.since || Date.now();
    ws.serializeAttachment(me);

    const now = Date.now();
    const match = this.ctx.getWebSockets()
      .filter((s) => s !== ws && s.readyState === 1)
      .map((s) => ({ s, a: s.deserializeAttachment() }))
      .filter(({ a }) =>
        a.state === "waiting" &&
        a.g !== me.g &&
        !me.blocked.includes(a.who) &&
        !a.blocked.includes(me.who) &&
        !(me.last === a.id && now - me.lastAt < REMATCH_PAUSE) &&
        !(a.last === me.id && now - a.lastAt < REMATCH_PAUSE))
      .sort((x, y) => x.a.since - y.a.since)[0];

    if (!match) return send(ws, { t: "waiting" });

    const other = match.a;
    Object.assign(me, { state: "paired", peer: other.id, since: 0 });
    Object.assign(other, { state: "paired", peer: me.id, since: 0 });
    ws.serializeAttachment(me);
    match.s.serializeAttachment(other);
    send(ws, { t: "matched", g: other.g });
    send(match.s, { t: "matched", g: me.g });
  }

  async report(ws, peer) {
    const me = ws.deserializeAttachment();
    const bad = peer.deserializeAttachment();
    me.blocked = [...me.blocked, bad.who].slice(-30);
    ws.serializeAttachment(me);
    this.leave(ws, "idle");
    send(ws, { t: "reported" });

    const key = "rep:" + bad.who;
    const reports = (await this.ctx.storage.get(key)) || {};
    const now = Date.now();
    for (const k in reports) if (now - reports[k] > DAY) delete reports[k];
    reports[me.who] = now;
    await this.ctx.storage.put(key, reports);

    if (Object.keys(reports).length >= REPORTS_TO_BAN) {
      await this.ctx.storage.put("ban:" + bad.who, now + DAY);
      for (const s of this.ctx.getWebSockets()) {
        if (s.deserializeAttachment().who !== bad.who) continue;
        this.leave(s, "idle");
        send(s, { t: "banned" });
        try { s.close(1008, "banned"); } catch {}
      }
    }
  }

  leave(ws, state) {
    const me = ws.deserializeAttachment();
    if (me.state === "paired") {
      const peer = this.byId(me.peer);
      if (peer) {
        const other = peer.deserializeAttachment();
        Object.assign(other, { state: "idle", peer: null, last: me.id, lastAt: Date.now() });
        peer.serializeAttachment(other);
        send(peer, { t: "left" });
      }
      me.last = me.peer;
      me.lastAt = Date.now();
    }
    Object.assign(me, { state, peer: null, since: 0 });
    ws.serializeAttachment(me);
  }

  byId(id) {
    return this.ctx.getWebSockets().find((s) => s.readyState === 1 && s.deserializeAttachment().id === id);
  }

  broadcastOnline(gone) {
    const all = this.ctx.getWebSockets().filter((s) => s !== gone && s.readyState === 1);
    for (const s of all) send(s, { t: "online", n: all.length });
  }

  webSocketClose(ws) {
    this.leave(ws, "idle");
    try { ws.close(1000, "bye"); } catch {}
    this.broadcastOnline(ws);
  }

  webSocketError(ws) {
    this.webSocketClose(ws);
  }
}

function send(ws, data) {
  try { ws.send(JSON.stringify(data)); } catch {}
}

const PAGE = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover,interactive-widget=resizes-content">
<meta name="robots" content="noindex">
<title>Crosstalk</title>
<style>
:root{--bg:#f4f2ff;--card:#fff;--ink:#1d1a33;--muted:#6b6785;--line:#dedaf0;--accent:#5b45e0;--them:#ebe8fb}
@media (prefers-color-scheme:dark){:root{--bg:#131120;--card:#1e1b31;--ink:#f1effc;--muted:#a19dbd;--line:#322e4d;--accent:#8874ff;--them:#2a2644}}
*{box-sizing:border-box;margin:0;padding:0}
body{font:16px/1.45 system-ui,sans-serif;background:var(--bg);color:var(--ink);height:100dvh}
main{max-width:560px;height:100%;margin:0 auto;display:flex;flex-direction:column;padding:0 16px env(safe-area-inset-bottom)}
header{display:flex;justify-content:space-between;align-items:center;padding:14px 0}
h1{font-size:20px}
small,.muted{color:var(--muted)}
[hidden]{display:none!important}
#start{margin:auto 0;background:var(--card);border:1px solid var(--line);border-radius:18px;padding:22px}
h2{font-size:22px;margin-bottom:6px}
fieldset{border:0;margin:18px 0}
legend{margin-bottom:8px;font-weight:600}
.pick{display:flex;gap:8px}
.pick label{flex:1}
.pick input{position:absolute;opacity:0}
.pick span{display:block;text-align:center;border:1px solid var(--line);border-radius:12px;padding:11px 4px;font-size:14px}
.pick input:checked+span{background:var(--accent);border-color:var(--accent);color:#fff}
.pick input:focus-visible+span{outline:2px solid var(--ink)}
.check{display:flex;gap:10px;font-size:14px;margin-bottom:16px}
button{font:inherit;border:1px solid var(--line);background:var(--card);color:var(--ink);border-radius:12px;padding:10px 16px}
button.primary{background:var(--accent);border-color:var(--accent);color:#fff;font-weight:600}
button:disabled{opacity:.45}
#chat{flex:1;display:flex;flex-direction:column;min-height:0}
.bar{display:flex;gap:8px;align-items:center}
#status{flex:1;font-size:14px}
.bar button{padding:7px 12px;font-size:14px}
#log{flex:1;overflow-y:auto;display:flex;flex-direction:column;gap:8px;padding:14px 0}
.b{max-width:80%;padding:9px 13px;border-radius:16px;white-space:pre-wrap;overflow-wrap:anywhere}
.me{align-self:flex-end;background:var(--accent);color:#fff;border-bottom-right-radius:4px}
.them{align-self:flex-start;background:var(--them);border-bottom-left-radius:4px}
.sys{align-self:center;color:var(--muted);font-size:13px;text-align:center}
#typing{height:20px;font-size:13px}
form#send{display:flex;gap:8px;padding:6px 0 12px}
#text{flex:1;min-width:0;font:inherit;color:var(--ink);background:var(--card);border:1px solid var(--line);border-radius:12px;padding:10px 12px}
</style>
</head>
<body>
<main>
<header><h1>Crosstalk</h1><small id="online"></small></header>

<form id="start">
  <h2>Meet someone new</h2>
  <p class="muted">Anonymous text chat. You are only paired with someone who picked a different gender from yours.</p>
  <fieldset>
    <legend>I am a</legend>
    <div class="pick">
      <label><input type="radio" name="g" value="woman" required><span>Woman</span></label>
      <label><input type="radio" name="g" value="man"><span>Man</span></label>
      <label><input type="radio" name="g" value="nonbinary"><span>Non-binary</span></label>
    </div>
  </fieldset>
  <label class="check"><input type="checkbox" id="adult" required><span>I am 18 or older. I will be respectful and won't share personal details.</span></label>
  <button class="primary" style="width:100%">Start chatting</button>
  <p class="muted" style="font-size:13px;margin-top:12px">Gender and age are self-declared and not verified. Stay careful.</p>
</form>

<section id="chat" hidden>
  <div class="bar">
    <span id="status" role="status"></span>
    <button id="report" type="button">Report</button>
    <button id="stop" type="button">Stop</button>
    <button id="next" type="button" class="primary">Next</button>
  </div>
  <div id="log" aria-live="polite"></div>
  <div id="typing" class="muted"></div>
  <form id="send">
    <input id="text" maxlength="500" placeholder="Say hi" autocomplete="off" aria-label="Message">
    <button class="primary" id="go">Send</button>
  </form>
</section>
</main>
<script>
const $ = (id) => document.getElementById(id);
const LABEL = { woman: "a woman", man: "a man", nonbinary: "a non-binary person" };
let ws, gender, state = "idle", retry, typingOff, lastTyping = 0, banned = false;

function line(text, cls) {
  const d = document.createElement("div");
  d.className = cls === "sys" ? "sys" : "b " + cls;
  d.textContent = text;
  $("log").appendChild(d);
  $("log").scrollTop = $("log").scrollHeight;
}

function set(s, label) {
  state = s;
  $("status").textContent = label;
  const paired = s === "paired";
  $("text").disabled = $("go").disabled = $("report").disabled = !paired;
  $("stop").disabled = s === "idle";
  clearInterval(retry);
  $("typing").textContent = "";
  if (s === "waiting") retry = setInterval(find, 4000);
}

function out(o) { if (ws && ws.readyState === 1) ws.send(JSON.stringify(o)); }
function find() { out({ t: "find", g: gender, adult: true }); }

function next() {
  $("log").textContent = "";
  set("waiting", "Looking for someone...");
  if (!ws || ws.readyState > 1) connect(); else find();
}

function connect() {
  ws = new WebSocket((location.protocol === "https:" ? "wss://" : "ws://") + location.host + "/ws");
  ws.onopen = () => { if (state === "waiting") find(); };
  ws.onclose = () => { if (!banned) set("idle", "Disconnected. Tap Next to retry."); };
  ws.onmessage = (e) => {
    if (e.data === "pong") return;
    const m = JSON.parse(e.data);
    if (m.t === "online") $("online").textContent = m.n + " online";
    else if (m.t === "waiting") { if (state !== "waiting") set("waiting", "Looking for someone..."); }
    else if (m.t === "matched") { $("log").textContent = ""; set("paired", "Connected"); line("You're chatting with " + LABEL[m.g] + ". Say hi!", "sys"); }
    else if (m.t === "msg") { $("typing").textContent = ""; line(m.text, "them"); }
    else if (m.t === "sent") line(m.text, "me");
    else if (m.t === "notice") line(m.text, "sys");
    else if (m.t === "typing") { $("typing").textContent = "Stranger is typing..."; clearTimeout(typingOff); typingOff = setTimeout(() => $("typing").textContent = "", 2000); }
    else if (m.t === "left") { set("idle", "Stranger left"); line("Tap Next to find someone new.", "sys"); }
    else if (m.t === "reported") { set("idle", "Reported"); line("Thanks. You won't be matched with them again.", "sys"); }
    else if (m.t === "banned") { banned = true; set("idle", "Blocked"); $("next").disabled = true; line("You've been blocked for 24 hours after several reports.", "sys"); }
  };
}

$("start").onsubmit = (e) => {
  e.preventDefault();
  gender = new FormData($("start")).get("g");
  $("start").hidden = true;
  $("chat").hidden = false;
  next();
};
$("next").onclick = next;
$("stop").onclick = () => { out({ t: "stop" }); set("idle", "Stopped"); line("Tap Next when you're ready.", "sys"); };
$("report").onclick = () => { if (confirm("Report and leave this chat?")) out({ t: "report" }); };
$("send").onsubmit = (e) => {
  e.preventDefault();
  const text = $("text").value.trim();
  if (!text || state !== "paired") return;
  out({ t: "msg", text });
  $("text").value = "";
  $("text").focus();
};
$("text").oninput = () => { if (Date.now() - lastTyping > 1200) { lastTyping = Date.now(); out({ t: "typing" }); } };
setInterval(() => { if (ws && ws.readyState === 1) ws.send("ping"); }, 30000);
</script>
</body>
</html>`;
