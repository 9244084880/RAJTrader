const http = require("http");
const fs = require("fs");
const path = require("path");
const { SmartAPI, WebSocketV2 } = require("smartapi-javascript");
const { authenticator } = require("otplib");

const PORT = Number(process.env.PORT || 3000);
const PUBLIC_DIR = path.join(__dirname, "public");
const state = {
  server: "online", broker: "Angel One", login: "not_started",
  websocket: "disconnected", feed: "not_subscribed", liveData: false,
  lastTickAt: null, tickCount: 0, lastError: null, profile: null
};
let smartApi = null;
let marketSocket = null;
let loginPromise = null;

function envReady() {
  return Boolean(process.env.ANGEL_API_KEY && process.env.ANGEL_CLIENT_CODE &&
    process.env.ANGEL_PIN && process.env.ANGEL_TOTP_SECRET);
}
function safeError(err) {
  return String(err && (err.message || err) || "Unknown error")
    .replace(/(jwtToken|refreshToken|feedToken|password|totp|api[_-]?key)[^,\s]*/ig, "$1=[redacted]")
    .slice(0, 240);
}
async function connectAngelOne() {
  if (loginPromise) return loginPromise;
  loginPromise = (async () => {
    if (!envReady()) throw new Error("Angel One environment variables are missing.");
    state.login = "authenticating";
    state.lastError = null;
    const apiKey = process.env.ANGEL_API_KEY;
    const clientCode = process.env.ANGEL_CLIENT_CODE;
    const pin = process.env.ANGEL_PIN;
    const totp = authenticator.generate(process.env.ANGEL_TOTP_SECRET.replace(/\s/g, ""));
    smartApi = new SmartAPI({ api_key: apiKey });
    const session = await smartApi.generateSession(clientCode, pin, totp);
    if (!session || session.status !== true || !session.data) {
      throw new Error((session && session.message) || "Angel One login was not successful.");
    }
    state.login = "authenticated";
    try {
      const profile = await smartApi.getProfile();
      state.profile = profile && profile.data
        ? { clientcode: profile.data.clientcode || clientCode, name: profile.data.name || null }
        : { clientcode: clientCode };
    } catch (_) {
      state.profile = { clientcode: clientCode };
    }
    marketSocket = new WebSocketV2({
      jwttoken: session.data.jwtToken,
      apikey: apiKey,
      clientcode: clientCode,
      feedtype: "market_data",
      feedtoken: session.data.feedToken
    });
    marketSocket.on("tick", () => {
      state.tickCount += 1;
      state.lastTickAt = new Date().toISOString();
      state.liveData = true;
      state.lastError = null;
    });
    marketSocket.on("error", (err) => {
      state.websocket = "error";
      state.lastError = safeError(err);
    });
    marketSocket.on("close", () => {
      state.websocket = "disconnected";
      state.feed = "disconnected";
      state.liveData = false;
    });
    await marketSocket.connect();
    state.websocket = "connected";
    state.feed = "connected_waiting_for_subscriptions";
    return true;
  })().catch((err) => {
    state.login = "failed";
    state.lastError = safeError(err);
    throw err;
  }).finally(() => { loginPromise = null; });
  return loginPromise;
}
function publicStatus() {
  return {
    app: "RAJTrader", server: state.server, broker: state.broker,
    credentialsConfigured: envReady(), login: state.login,
    websocket: state.websocket, feed: state.feed, liveData: state.liveData,
    tickCount: state.tickCount, lastTickAt: state.lastTickAt,
    profile: state.profile, lastError: state.lastError
  };
}
const server = http.createServer(async (req, res) => {
  const pathname = new URL(req.url, "http://localhost").pathname;
  if (pathname === "/health" || pathname === "/api/status") {
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
    res.end(JSON.stringify(publicStatus()));
    return;
  }
  if (pathname === "/api/connect" && req.method === "POST") {
    try {
      await connectAngelOne();
      res.writeHead(200, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
      res.end(JSON.stringify({ ok: true, status: publicStatus() }));
    } catch (err) {
      res.writeHead(502, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
      res.end(JSON.stringify({ ok: false, status: publicStatus(), message: safeError(err) }));
    }
    return;
  }
  const requested = pathname === "/" ? "index.html" : pathname.replace(/^\/+/, "");
  const filePath = path.resolve(PUBLIC_DIR, requested);
  if (!filePath.startsWith(PUBLIC_DIR + path.sep)) {
    res.writeHead(403); res.end("Forbidden"); return;
  }
  fs.readFile(filePath, (err, data) => {
    if (err) { res.writeHead(404); res.end("Not found"); return; }
    const ext = path.extname(filePath);
    const types = { ".html": "text/html; charset=utf-8", ".css": "text/css", ".js": "text/javascript" };
    res.writeHead(200, { "Content-Type": types[ext] || "application/octet-stream" });
    res.end(data);
  });
});
server.listen(PORT, "0.0.0.0", () => {
  console.log("RAJTrader server listening on port " + PORT);
  if (envReady()) {
    connectAngelOne().then(() => console.log("Angel One authentication and WebSocket connected"))
      .catch((err) => console.error("Angel One connection failed:", safeError(err)));
  } else {
    console.log("Angel One credentials are not configured.");
  }
});
