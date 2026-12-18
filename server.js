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
  lastTickAt: null, socketConnectedAt: null, tickCount: 0, lastError: null, profile: null,
  lastSpotTickAt: Object.fromEntries(["NIFTY","BANKNIFTY","SENSEX","CRUDEOILM","NATURALGASMINI"].map(name => [name, null])),
  lastFutureTickAt: Object.fromEntries(["NIFTY","BANKNIFTY","SENSEX","CRUDEOILM","NATURALGASMINI"].map(name => [name, null])),
  lastOptionTickAt: Object.fromEntries(["NIFTY","BANKNIFTY","SENSEX","CRUDEOILM","NATURALGASMINI"].map(name => [name, null])),
  instrumentMaster: "not_loaded", subscribedTokens: 0, optionContracts: 0,
  markets: { NIFTY: null, BANKNIFTY: null, SENSEX: null, CRUDEOILM: null, NATURALGASMINI: null },
  futures: { NIFTY:null, BANKNIFTY:null, SENSEX:null, CRUDEOILM:null, NATURALGASMINI:null },
  optionMetrics: Object.fromEntries(["NIFTY","BANKNIFTY","SENSEX","CRUDEOILM","NATURALGASMINI"].map(name => [name, { ceVolume: 0, peVolume: 0, cePreviousOI: 0, pePreviousOI: 0, ceOI: 0, peOI: 0, ceChangeOI: 0, peChangeOI: 0, ceOiBaselineCount: 0, peOiBaselineCount: 0, ceAvgPrice: null, peAvgPrice: null, atmStrike: null, ceAtmLtp: null, peAtmLtp: null, ceAtmAvg: null, peAtmAvg: null, liveContracts: 0 }]))
};
const INDEXES = [
  { name: "NIFTY", exchangeType: 1, token: "99926000", optionExchange: 2, masterName: "NIFTY", step: 50 },
  { name: "BANKNIFTY", exchangeType: 1, token: "99926009", optionExchange: 2, masterName: "BANKNIFTY", step: 100 },
  { name: "SENSEX", exchangeType: 3, token: "99919000", optionExchange: 4, masterName: "SENSEX", step: 100 }
];
const tickByToken = new Map();
const optionTickAtByToken = new Map();
const previousCloseOiByToken = new Map();
const failedOiBaselineTokens = new Set();
const oiBaselineRetryAt = new Map();
const oiBaselineRetryCount = new Map();
const mcxPreviousCloseByToken = new Map();
const mcxCloseLoadInFlight = new Set();
const oiBaselineQueue = [];
const oiBaselineStats = { requested: 0, loaded: 0, failed: 0, lastError: null, lastLoadedAt: null };
let oiBaselineWorkerRunning = false;
const subscribed = new Set();
const optionSubscriptionsByMarket = new Map();
const selectedExpiryByMarket = new Map();
const optionSubscriptionMeta = new Map();
const indexOptionsInitialized = new Set();
const mcxFuturesByName = new Map();
const mcxOptionsInitialized = new Set();
const staleFeedRecoveryAt = new Map();
let instrumentRows = [];
const instrumentByToken = new Map();
let smartApi = null;
let marketSocket = null;
let loginPromise = null;
let reconnectTimer = null;
let reconnectAttempts = 0;
let activeSocketGeneration = 0;
const indexPreviousCloseByToken = new Map();
const indexCloseLoadInFlight = new Set();
const paperPositions = [];
let paperTradeSeq = 1;
let autoPaper = { enabled:false, status:"STOPPED", message:"Auto trading stopped", market:null, optionType:null, lots:1, token:null, avgPrice:null, previousLtp:null, positionId:null };

function envReady() {
  return Boolean(process.env.ANGEL_API_KEY && process.env.ANGEL_CLIENT_CODE &&
    process.env.ANGEL_PIN && process.env.ANGEL_TOTP_SECRET);
}
function safeError(err) {
  return String(err && (err.message || err) || "Unknown error")
    .replace(/(jwtToken|refreshToken|feedToken|password|totp|api[_-]?key)[^,\s]*/ig, "$1=[redacted]")
    .slice(0, 240);
}
function scheduleReconnect(reason) {
  if (!envReady() || reconnectTimer) return;
  reconnectAttempts += 1;
  const delay = Math.min(60000, 3000 * Math.pow(2, Math.min(reconnectAttempts - 1, 4)));
  state.websocket = "reconnecting";
  state.feed = "reconnecting";
  state.liveData = false;
  if (reason) state.lastError = safeError(reason);
  console.warn("Angel One reconnect scheduled in", delay, "ms; attempt", reconnectAttempts, "reason:", state.lastError || "unspecified");
  reconnectTimer = setTimeout(() => {
    reconnectTimer = null;
    connectAngelOne().catch(err => console.error("Angel One reconnect failed:", safeError(err)));
  }, delay);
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
    const socketGeneration = ++activeSocketGeneration;
    state.lastTickAt = null;
    state.socketConnectedAt = null;
    state.lastSpotTickAt = Object.fromEntries(Object.keys(state.markets).map(name => [name, null]));
    state.lastFutureTickAt = Object.fromEntries(Object.keys(state.markets).map(name => [name, null]));
    state.lastOptionTickAt = Object.fromEntries(Object.keys(state.markets).map(name => [name, null]));
    const socket = new WebSocketV2({
      jwttoken: session.data.jwtToken,
      apikey: apiKey,
      clientcode: clientCode,
      feedtype: session.data.feedToken
    });
    marketSocket = socket;
    socket.on("tick", (tick) => {
      if (socketGeneration === activeSocketGeneration) handleTick(tick);
    });
    socket.on("error", (err) => {
      if (socketGeneration !== activeSocketGeneration) return;
      const reason = safeError(err);
      console.error("Angel One WebSocket error:", reason);
      activeSocketGeneration += 1;
      state.websocket = "disconnected";
      state.feed = "disconnected";
      state.liveData = false;
      state.lastError = reason;
      try { if (typeof socket.close === "function") socket.close(); } catch (_) {}
      scheduleReconnect(reason);
    });
    socket.customError();
    socket.on("close", (code, reason) => {
      if (socketGeneration !== activeSocketGeneration) return;
      activeSocketGeneration += 1;
      const detail = "WebSocket closed" + (code ? " (code " + code + ")" : "") + (reason ? ": " + safeError(reason) : "");
      console.warn("Angel One", detail);
      state.websocket = "disconnected";
      state.feed = "disconnected";
      state.liveData = false;
      state.lastError = detail;
      scheduleReconnect(detail);
    });
    await socket.connect();
    if (socketGeneration !== activeSocketGeneration) return false;
    if (reconnectTimer) { clearTimeout(reconnectTimer); reconnectTimer = null; }
    subscribed.clear();
    optionSubscriptionsByMarket.clear();
    optionSubscriptionMeta.clear();
    indexOptionsInitialized.clear();
    mcxOptionsInitialized.clear();
    // Keep last-known market quotes across WebSocket reconnects; freshness is tracked separately.
    state.subscribedTokens = 0;
    state.optionContracts = 0;
    state.websocket = "connected";
    state.socketConnectedAt = new Date().toISOString();
    state.feed = "connected_subscribing_indices";
    await loadInstrumentMaster();
    if (socketGeneration !== activeSocketGeneration || marketSocket !== socket || state.websocket !== "connected") {
      console.warn("Skipping subscriptions for superseded WebSocket generation", socketGeneration);
      return false;
    }
    subscribeIndexSpots();
    subscribeIndexFutures();
    subscribeMcxFutures();
    for (const index of INDEXES) loadIndexPreviousClose(index).catch(err => console.warn(index.name, "previous close load failed:", safeError(err)));
    return true;
  })().catch((err) => {
    if (state.login !== "authenticated") state.login = "failed";
    state.websocket = "disconnected";
    state.feed = "reconnecting";
    state.liveData = false;
    state.lastError = safeError(err);
    scheduleReconnect(err);
    throw err;
  }).finally(() => { loginPromise = null; });
  return loginPromise;
}
async function loadInstrumentMaster() {
  try {
    state.instrumentMaster = "loading";
    const response = await fetch("https://margincalculator.angelone.in/OpenAPI_File/files/OpenAPIScripMaster.json");
    if (!response.ok) throw new Error("Instrument master HTTP " + response.status);
    instrumentRows = await response.json();
    for (const row of instrumentRows) instrumentByToken.set(String(row.token), row);
    state.instrumentMaster = "loaded";
    console.log("Instrument master loaded:", instrumentRows.length, "rows");
  } catch (err) {
    state.instrumentMaster = "failed";
    state.lastError = "Instrument master: " + safeError(err);
    console.error(state.lastError);
  }
}
function sendSubscription(exchangeType, mode, tokens) {
  const socket = marketSocket;
  if (!socket || state.websocket !== "connected") {
    console.warn("Subscription skipped: market WebSocket is not connected", exchangeType);
    return false;
  }
  const fresh = tokens.filter((token) => !subscribed.has(exchangeType + ":" + token));
  if (!fresh.length) return;
  for (let i = 0; i < fresh.length; i += 50) {
    const batch = fresh.slice(i, i + 50);
    if (socket !== marketSocket || state.websocket !== "connected") return false;
    socket.fetchData({ correlationID: "RAJ" + Date.now(), action: 1, mode, exchangeType, tokens: batch });
    batch.forEach((token) => subscribed.add(exchangeType + ":" + token));
  }
  state.subscribedTokens = subscribed.size;
  return true;
}
function sendUnsubscription(exchangeType, mode, tokens, options = {}) {
  const preserveCache = options.preserveCache === true;
  const socket=marketSocket;
  const existing=tokens.filter(token=>subscribed.has(exchangeType+":"+token));
  if(!socket||state.websocket!=="connected"||!existing.length)return false;
  for(let i=0;i<existing.length;i+=50){
    const batch=existing.slice(i,i+50);
    socket.fetchData({correlationID:"RAJUN"+Date.now(),action:0,mode,exchangeType,tokens:batch});
    batch.forEach(token=>{
      subscribed.delete(exchangeType+":"+token);
      if(!preserveCache){tickByToken.delete(String(token));optionTickAtByToken.delete(String(token));}
    });
  }
  state.subscribedTokens=subscribed.size;
  return true;
}
function subscribeIndexSpots() {
  for (const index of INDEXES) sendSubscription(index.exchangeType, 2, [index.token]);
  state.feed = "index_spot_subscribed_waiting_for_ticks";
}
function subscribeIndexFutures() {
  for (const index of INDEXES) {
    const exchange = index.optionExchange === 2 ? "NFO" : "BFO";
    const rows = instrumentRows.filter(row => row.exch_seg === exchange && row.name === index.masterName && row.instrumenttype === "FUTIDX" && row.expiry && row.token);
    const expiries = [...new Set(rows.map(row => row.expiry))].sort((a,b) => parseExpiry(a)-parseExpiry(b));
    const expiry = expiries.find(value => parseExpiry(value) >= new Date(new Date().toDateString()));
    if (!expiry) { console.warn("No current index future found for", index.name); continue; }
    const chosen = rows.find(row => row.expiry === expiry);
    if (!chosen) continue;
    sendSubscription(index.exchangeType === 1 ? 2 : 4, 2, [String(chosen.token)]);
    console.log(index.name, "future subscribed:", chosen.symbol, "token:", chosen.token);
  }
}
async function loadIndexPreviousClose(index) {
  const token = String(index.token);
  if (!smartApi || indexPreviousCloseByToken.has(token) || indexCloseLoadInFlight.has(token)) return;
  indexCloseLoadInFlight.add(token);
  try {
    const istNow = new Date(Date.now() + 330 * 60000);
    const todayStart = new Date(Date.UTC(istNow.getUTCFullYear(), istNow.getUTCMonth(), istNow.getUTCDate()) - 330 * 60000);
    const from = new Date(todayStart.getTime() - 10 * 86400000);
    const exchange = index.name === "SENSEX" ? "BSE" : "NSE";
    const response = await smartApi.getCandleData({
      exchange, symboltoken: token, interval: "ONE_DAY",
      fromdate: istDateTime(from), todate: istDateTime(new Date())
    });
    const candles = response && response.status === true && Array.isArray(response.data) ? response.data : [];
    const valid = candles.filter(c => Array.isArray(c) && c.length >= 5 &&
      Number.isFinite(Number(c[4])) && Number(c[4]) > 0 &&
      Number.isFinite(Date.parse(c[0])) && Date.parse(c[0]) < todayStart.getTime())
      .sort((a,b) => Date.parse(b[0]) - Date.parse(a[0]));
    if (!valid.length) throw new Error((response && response.message) || "No previous daily index candle returned");
    const previousClose = Number(valid[0][4]);
    indexPreviousCloseByToken.set(token, previousClose);
    const market = state.markets[index.name] || {};
    if (Number(market.ltp) > 0) {
      const change = Number(market.ltp) - previousClose;
      state.markets[index.name] = { ...market, previousClose, change, changePercent: change / previousClose * 100 };
    }
    console.log(index.name, "previous close loaded:", previousClose, "from", valid[0][0]);
  } catch (err) {
    console.warn(index.name, "previous close unavailable:", safeError(err));
  } finally {
    indexCloseLoadInFlight.delete(token);
  }
}
function handleTick(tick) {
  state.tickCount += 1;
  state.lastTickAt = new Date().toISOString();
  state.liveData = true;
  reconnectAttempts = 0;
  state.lastError = null;
  const token = String(tick && tick.token || "").replace(/"/g, "");
  if (token) {
    tickByToken.set(token, tick);
    const tickInstrument = instrumentByToken.get(token);
    if (tickInstrument && /CE$|PE$/.test(tickInstrument.symbol || "")) optionTickAtByToken.set(token, Date.now());
    evaluateAutoPaper(token, tick);
    updateOptionMetrics(token, tick);
    const instrument = instrumentByToken.get(token);
    if (instrument) {
      const indexFutureName = ["NIFTY","BANKNIFTY","SENSEX"].includes(instrument.name) ? instrument.name : null;
      const isIndexFuture = indexFutureName && instrument.instrumenttype === "FUTIDX";
      const isMcxFuture = instrument.exch_seg === "MCX" && instrument.instrumenttype === "FUTCOM";
      if (isIndexFuture || isMcxFuture) {
        const futureName = indexFutureName || normalizeMcxName(instrument.name, instrument.symbol);
        if (futureName) state.lastFutureTickAt[futureName] = state.lastTickAt;
        const rawLtp = Number(tick.last_traded_price ?? tick.lastTradedPrice ?? 0);
        const rawAvg = Number(tick.average_traded_price ?? tick.avg_traded_price ?? tick.averageTradedPrice ?? tick.avg_price ?? 0);
        state.futures[futureName] = { ltp: rawLtp > 0 ? rawLtp / 100 : null, avgPrice: rawAvg > 0 ? rawAvg / 100 : null, expiry: instrument.expiry || null, symbol: instrument.symbol || null, exchangeTimestamp: tick.exchange_timestamp || null };
      }
    }
    if (instrument && instrument.exch_seg === "MCX") {
      const name = normalizeMcxName(instrument.name, instrument.symbol);
      if (name && instrument.instrumenttype === "FUTCOM") {
        state.lastSpotTickAt[name] = state.lastTickAt;
        const raw = Number(tick.last_traded_price || 0), ltp = raw / 100;
        const closeRaw = Number(tick.closed_price ?? tick.close_price ?? tick.close ?? tick.prev_close ?? 0);
        const tickPreviousClose = closeRaw > 0 ? closeRaw / 100 : null;
        const previousClose = tickPreviousClose || mcxPreviousCloseByToken.get(token) || null;
        const change = previousClose !== null ? ltp - previousClose : null;
        const changePercent = previousClose ? change / previousClose * 100 : null;
        state.markets[name] = { ...(state.markets[name] || {}), ltp, previousClose, change, changePercent, expiry: instrument.expiry || null, symbol: instrument.symbol, exchangeTimestamp: tick.exchange_timestamp || null };
        subscribeMcxOptions(name, ltp);
      }
    }
  }
  for (const index of INDEXES) {
    if (token !== index.token) continue;
    state.lastSpotTickAt[index.name] = state.lastTickAt;
    const raw = Number(tick.last_traded_price || 0);
    const ltp = raw / 100;
    const closeRaw = Number(tick.closed_price ?? tick.close_price ?? tick.close ?? tick.prev_close ?? 0);
    const previousClose = closeRaw > 0 ? closeRaw / 100 : indexPreviousCloseByToken.get(token) || null;
    const change = previousClose !== null ? ltp - previousClose : null;
    const changePercent = previousClose ? (change / previousClose) * 100 : null;
    const oldMarket = state.markets[index.name] || {};
    state.markets[index.name] = { ...oldMarket, ltp, previousClose, change, changePercent, exchangeTimestamp: tick.exchange_timestamp || null };
    subscribeIndexOptions(index, ltp);
  }
  if (state.subscribedTokens > 0) state.feed = "market_ticks_receiving";
}

function closePaperPosition(pos, exitPrice, reason) {
  pos.exitPrice = exitPrice;
  pos.exitAt = new Date().toISOString();
  pos.pnl = (pos.action === "BUY" ? exitPrice-pos.entryPrice : pos.entryPrice-exitPrice) * pos.quantity;
  pos.status = "CLOSED";
  pos.exitReason = reason;
}
function evaluateAutoPaper(token, tick) {
  if (!autoPaper.enabled) return;
  const ltp = Number(tick && tick.last_traded_price || 0) / 100;
  if (!(ltp > 0)) return;
  if (autoPaper.status === "WAITING_FOR_CROSS") {
    const candidate = (autoPaper.candidates || []).find(item => item.token === token);
    if (!candidate) return;
    const rawAvg = Number(tick.average_traded_price ?? tick.avg_traded_price ?? tick.averageTradedPrice ?? tick.avg_price ?? tick.avgPrice ?? 0);
    const avg = rawAvg > 0 ? rawAvg / 100 : Number(candidate.avgPrice);
    const crossedUp = Number(candidate.previousLtp) <= avg && ltp > avg;
    candidate.previousLtp = ltp;
    candidate.avgPrice = avg;
    if (!crossedUp) return;
    const row = instrumentByToken.get(token);
    if (!row) return;
    const lots = autoPaper.lots;
    const lotSize = Number(row.lotsize || row.lot_size || 1);
    const pos = {
      id:"P"+paperTradeSeq++, market:autoPaper.market, symbol:row.symbol,
      optionType:String(row.symbol).endsWith("CE")?"CE":"PE", strike:Number(row.strike)/100,
      expiry:row.expiry, action:"BUY", lots, lotSize, quantity:lots*lotSize,
      entryPrice:ltp, entryAt:new Date().toISOString(), token, status:"OPEN",
      auto:true, stopLoss:ltp-5, target:ltp+Number(autoPaper.targetPoints||10), trailingActive:false,
      highWater:ltp, trailingStop:null
    };
    paperPositions.push(pos);
    autoPaper.token = token;
    autoPaper.positionId = pos.id;
    autoPaper.status = "POSITION_OPEN";
    autoPaper.message = "Auto BUY "+pos.optionType+" "+pos.strike+" at "+ltp.toFixed(2);
    return;
  }
  if (autoPaper.status !== "POSITION_OPEN" || token !== autoPaper.token) return;
  const pos = paperPositions.find(p => p.id === autoPaper.positionId && p.status === "OPEN");
  if (!pos) { autoPaper.enabled=false; autoPaper.status="STOPPED"; autoPaper.message="Auto position no longer open"; return; }
  if (ltp <= pos.stopLoss) {
    closePaperPosition(pos, ltp, "Initial stoploss hit");
    autoPaper.enabled=false; autoPaper.status="STOPPED"; autoPaper.message="Auto exit: ₹5 stoploss hit";
    return;
  }
  if (!pos.trailingActive && ltp >= pos.target) {
    pos.trailingActive = true;
    pos.highWater = ltp;
    pos.trailingStop = ltp - 1;
    autoPaper.message = "Target reached; ₹1 trailing stop active";
    return;
  }
  if (pos.trailingActive) {
    if (ltp > pos.highWater) {
      pos.highWater = ltp;
      pos.trailingStop = ltp - 1;
    }
    if (ltp <= pos.trailingStop) {
      closePaperPosition(pos, ltp, "₹1 trailing stop hit");
      autoPaper.enabled=false; autoPaper.status="STOPPED"; autoPaper.message="Auto exit: trailing stop hit";
    }
  }
}

function istDateTime(date) {
  const d = new Date(date.getTime() + 330 * 60000);
  return d.getUTCFullYear() + "-" + String(d.getUTCMonth()+1).padStart(2,"0") + "-" + String(d.getUTCDate()).padStart(2,"0") + " " + String(d.getUTCHours()).padStart(2,"0") + ":" + String(d.getUTCMinutes()).padStart(2,"0");
}
function sleep(ms) { return new Promise(resolve => setTimeout(resolve, ms)); }
function queuePreviousCloseOi(rows) {
  for (const row of rows) {
    const token = String(row.token);
    if (!previousCloseOiByToken.has(token) && !oiBaselineQueue.some(item => item.token === token)) {
      const item = { token, exchange: row.exch_seg };
      // Prioritise commodity and incomplete index baselines.
      const market = row.exch_seg === "MCX" ? normalizeMcxName(row.name, row.symbol) : row.name;
      const priority = market === "CRUDEOILM" || market === "NATURALGASMINI" ? 0
        : market === "BANKNIFTY" ? 1 : market === "NIFTY" ? 2 : market === "SENSEX" ? 3 : 4;
      const insertAt = oiBaselineQueue.findIndex(queued => {
        const queuedRow = instrumentByToken.get(String(queued.token));
        const queuedMarket = queued.exchange === "MCX" && queuedRow
          ? normalizeMcxName(queuedRow.name, queuedRow.symbol) : (queuedRow && queuedRow.name);
        const queuedPriority = queuedMarket === "CRUDEOILM" || queuedMarket === "NATURALGASMINI" ? 0
          : queuedMarket === "BANKNIFTY" ? 1 : queuedMarket === "NIFTY" ? 2 : queuedMarket === "SENSEX" ? 3 : 4;
        return queuedPriority > priority;
      });
      if (insertAt < 0) oiBaselineQueue.push(item);
      else oiBaselineQueue.splice(insertAt, 0, item);
    }
  }
  runOiBaselineQueue();
}
async function runOiBaselineQueue() {
  if (oiBaselineWorkerRunning || !smartApi) return;
  oiBaselineWorkerRunning = true;
  try {
    while (oiBaselineQueue.length) {
      const item = oiBaselineQueue.shift();
      oiBaselineStats.requested++;
      let loaded = false;
      for (let attempt = 1; attempt <= 3 && !loaded; attempt++) {
        try {
          const istNow = new Date(Date.now() + 330 * 60000);
          const todayStart = new Date(Date.UTC(istNow.getUTCFullYear(), istNow.getUTCMonth(), istNow.getUTCDate()) - 330 * 60000);
          const from = new Date(todayStart.getTime() - 7 * 86400000);
          const to = new Date(todayStart.getTime() - 60000);
          const intervals = ["ONE_DAY", "ONE_HOUR", "ONE_MINUTE"];
          const response = await smartApi.getOIData({
            exchange: item.exchange, symboltoken: item.token, interval: intervals[attempt - 1],
            fromdate: istDateTime(from), todate: istDateTime(to)
          });
          const rows = response && response.status === true && Array.isArray(response.data) ? response.data : [];
          const valid = rows.filter(x => {
            if (!x || x.oi === undefined || x.oi === null || !Number.isFinite(Number(x.oi))) return false;
            const timestamp = Date.parse(x.time || x.timestamp || "");
            return Number.isFinite(timestamp) && timestamp < todayStart.getTime();
          });
          valid.sort((a,b) => {
            const ta = Date.parse(a.time || a.timestamp || "") || 0;
            const tb = Date.parse(b.time || b.timestamp || "") || 0;
            return tb - ta;
          });
          const previous = valid[0];
          if (previous) {
            previousCloseOiByToken.set(item.token, Number(previous.oi));
            failedOiBaselineTokens.delete(item.token);
            oiBaselineStats.loaded++;
            oiBaselineStats.lastLoadedAt = new Date().toISOString();
            oiBaselineStats.lastError = null;
            const latestTick = tickByToken.get(item.token);
            if (latestTick) updateOptionMetrics(item.token, latestTick);
            loaded = true;
          } else {
            oiBaselineStats.lastError = "No historical OI rows for " + item.exchange + ":" + item.token;
            if (attempt < 3) await sleep(2000 * attempt);
          }
        } catch (err) {
          oiBaselineStats.lastError = safeError(err);
          if (attempt < 3) await sleep(2000 * attempt);
        }
      }
      if (!loaded) {
        failedOiBaselineTokens.add(item.token);
        oiBaselineStats.failed++;
        console.error("Previous-close OI baseline unavailable for", item.exchange, item.token, oiBaselineStats.lastError);
      }
      await sleep(1000);
    }
  } finally {
    oiBaselineWorkerRunning = false;
    if (oiBaselineQueue.length) runOiBaselineQueue();
  }
}
function updateOptionMetrics(token, tick) {
  const row=instrumentByToken.get(token);
  if(!row||!/CE$|PE$/.test(row.symbol||""))return;
  const underlying=["NIFTY","BANKNIFTY","SENSEX"].includes(row.name)?row.name:(row.exch_seg==="MCX"?normalizeMcxName(row.name,row.symbol):null);
  if(!underlying||!state.optionMetrics[underlying])return;
  const values={ceVolume:0,peVolume:0,cePreviousOI:0,pePreviousOI:0,ceOI:0,peOI:0,ceChangeOI:0,peChangeOI:0,ceMatchedCurrentOI:0,peMatchedCurrentOI:0,ceOiBaselineCount:0,peOiBaselineCount:0,ceOiQuoteCount:0,peOiQuoteCount:0,ceVolumeQuoteCount:0,peVolumeQuoteCount:0,ceFreshContracts:0,peFreshContracts:0,ceAvgPrice:null,peAvgPrice:null,atmStrike:null,ceAtmLtp:null,peAtmLtp:null,ceAtmAvg:null,peAtmAvg:null,ceAtmAvgStatus:"NO_AVG",peAtmAvgStatus:"NO_AVG",ceAvgPriceWeighted:0,peAvgPriceWeighted:0,ceAvgWeight:0,peAvgWeight:0,liveContracts:0,cachedContracts:0,totalSubscribedContracts:0,oiCoverage:0,volumeCoverage:0,oldestOptionTickAgeSeconds:null};
  const expiryWanted=(state.markets[underlying]||{}).optionsExpiry||null,now=Date.now();
  for(const [key,quote] of tickByToken.entries()){
    const instrument=instrumentByToken.get(key);
    if(!instrument||!/CE$|PE$/.test(instrument.symbol||""))continue;
    const instrumentUnderlying=["NIFTY","BANKNIFTY","SENSEX"].includes(instrument.name)?instrument.name:(instrument.exch_seg==="MCX"?normalizeMcxName(instrument.name,instrument.symbol):null);
    if(instrumentUnderlying!==underlying||(expiryWanted&&instrument.expiry!==expiryWanted))continue;
    const side=instrument.symbol.endsWith("CE")?"ce":"pe";values.totalSubscribedContracts++;
    const stamp=optionTickAtByToken.get(key);
    const age=stamp?Math.max(0,Math.floor((now-stamp)/1000)):null;
    values.oldestOptionTickAgeSeconds=age===null?values.oldestOptionTickAgeSeconds:(values.oldestOptionTickAgeSeconds===null?age:Math.max(values.oldestOptionTickAgeSeconds,age));
    // Never include cached/stale option quotes in totals advertised as live.
    if(age===null) continue;
    values.cachedContracts++;
    const isFresh=age<=5&&state.websocket==="connected";
    if(isFresh){values[side+"FreshContracts"]++;values.liveContracts++;}
    const volumeRaw=quote.volume_trade_for_the_day??quote.vol_traded??quote.volume??quote.volumeTradeForTheDay??quote.tradeVolume;
    const volume=volumeRaw===undefined||volumeRaw===null||volumeRaw===""?null:Number(volumeRaw);
    if(volume!==null&&Number.isFinite(volume)&&volume>=0){values[side+"Volume"]+=volume;values[side+"VolumeQuoteCount"]++;}
    const oiRaw=quote.open_interest??quote.oi??quote.openInterest??quote.opnInterest,oi=oiRaw===undefined||oiRaw===null||oiRaw===""?null:Number(oiRaw),baseline=previousCloseOiByToken.get(key);
    // Current OI is independent of the historical baseline; never hide valid live OI while baseline loads.
    if(oi!==null&&Number.isFinite(oi)&&oi>=0){values[side+"OiQuoteCount"]++;values[side+"OI"]+=oi;}
    // Change OI must compare the same contracts on both sides of the subtraction.
    // This prevents partial MCX baselines from producing inflated/incorrect change-OI totals.
    if(oi!==null&&Number.isFinite(oi)&&oi>=0&&Number.isFinite(baseline)){
      values[side+"PreviousOI"]+=baseline;
      values[side+"MatchedCurrentOI"]+=oi;
      values[side+"OiBaselineCount"]++;
    }
    const avgRaw=Number(quote.average_traded_price??quote.avg_traded_price??quote.averageTradedPrice??quote.avg_price??quote.avgPrice??0),avgPrice=avgRaw>0?avgRaw/100:null;
    if(avgPrice&&volume!==null&&volume>0){values[side+"AvgPriceWeighted"]+=avgPrice*volume;values[side+"AvgWeight"]+=volume;}
  }
  for(const side of ["ce","pe"]){
    values[side+"ChangeOI"]=values[side+"MatchedCurrentOI"]-values[side+"PreviousOI"];

    const weight=values[side+"AvgWeight"];
    values[side+"AvgPrice"]=weight>0?values[side+"AvgPriceWeighted"]/weight:null;
    delete values[side+"AvgPriceWeighted"];delete values[side+"AvgWeight"];
  }
  values.totalSubscribedContracts=(optionSubscriptionsByMarket.get(underlying)||[]).length;
  values.freshContracts=values.ceFreshContracts+values.peFreshContracts;
  values.oiCoverage=values.ceOiBaselineCount+values.peOiBaselineCount;values.volumeCoverage=values.ceVolumeQuoteCount+values.peVolumeQuoteCount;
  values.oiBaselineFailedContracts=0;
  for(const [key] of tickByToken.entries()){
    const instrument=instrumentByToken.get(key);
    if(!instrument||!/CE$|PE$/.test(instrument.symbol||""))continue;
    const marketName=["NIFTY","BANKNIFTY","SENSEX"].includes(instrument.name)?instrument.name:(instrument.exch_seg==="MCX"?normalizeMcxName(instrument.name,instrument.symbol):null);
    if(marketName===underlying&&(!expiryWanted||instrument.expiry===expiryWanted)&&failedOiBaselineTokens.has(String(key)))values.oiBaselineFailedContracts++;
  }
  values.oiBaselineStatus=values.oiCoverage>0?(values.oiBaselineFailedContracts>0?"PARTIAL":"AVAILABLE"):(values.oiBaselineFailedContracts>0?"UNAVAILABLE":(oiBaselineQueue.length>0||oiBaselineWorkerRunning?"LOADING":"UNAVAILABLE"));
  const spot=Number((state.markets[underlying]||{}).ltp||0);
  if(spot>0){const candidates=[];
    for(const [key,quote] of tickByToken.entries()){const instrument=instrumentByToken.get(key);if(!instrument||!/CE$|PE$/.test(instrument.symbol||""))continue;
      const name=["NIFTY","BANKNIFTY","SENSEX"].includes(instrument.name)?instrument.name:(instrument.exch_seg==="MCX"?normalizeMcxName(instrument.name,instrument.symbol):null);
      if(name!==underlying||(expiryWanted&&instrument.expiry!==expiryWanted))continue;
      const stamp=optionTickAtByToken.get(key),age=stamp?Math.max(0,Math.floor((now-stamp)/1000)):null;
      if(age===null)continue;
      const strike=Number(instrument.strike)/100;if(Number.isFinite(strike)&&strike>0)candidates.push({quote,instrument,strike,live:age<=5&&state.websocket==="connected"});}
    if(candidates.length){const strike=[...new Set(candidates.map(x=>x.strike))].sort((a,b)=>Math.abs(a-spot)-Math.abs(b-spot))[0];values.atmStrike=strike;
      for(const x of candidates.filter(x=>x.strike===strike)){const side=x.instrument.symbol.endsWith("CE")?"ce":"pe",l=Number(x.quote.last_traded_price??x.quote.lastTradedPrice??0),check=optionAverageCheck(x.quote);values[side+"AtmLtp"]=l>0?l/100:null;values[side+"AtmAvg"]=check.status==="OUT_OF_RANGE"?null:check.avg;values[side+"AtmAvgStatus"]=check.status;}}
  }
  state.optionMetrics[underlying]=values;
  // Record the newest actual option-contract tick for this market/expiry.
  // Do not copy the global lastTickAt: another market's tick (or a status poll
  // reprocessing a cached quote) must never make this option chain look live.
  let newestOptionTickAt = 0;
  for (const [key] of tickByToken.entries()) {
    const instrument = instrumentByToken.get(key);
    if (!instrument || !/CE$|PE$/.test(instrument.symbol || "")) continue;
    const marketName = ["NIFTY","BANKNIFTY","SENSEX"].includes(instrument.name)
      ? instrument.name
      : (instrument.exch_seg === "MCX" ? normalizeMcxName(instrument.name, instrument.symbol) : null);
    if (marketName !== underlying || (expiryWanted && instrument.expiry !== expiryWanted)) continue;
    const tickAt = optionTickAtByToken.get(key) || 0;
    if (tickAt > newestOptionTickAt) newestOptionTickAt = tickAt;
  }
  if (newestOptionTickAt > 0) state.lastOptionTickAt[underlying] = new Date(newestOptionTickAt).toISOString();
}
function normalizeMcxName(value, symbol) {
  const name = (String(value || "") + " " + String(symbol || "")).toUpperCase().replace(/[^A-Z0-9]/g, "");
  if (name.includes("CRUDEOILM")) return "CRUDEOILM";
  if (name.includes("NATURALGASMINI") || name.includes("NATGASMINI")) return "NATURALGASMINI";
  return null;
}
async function loadMcxPreviousClose(name, instrument) {
  const token = String(instrument.token);
  if (!smartApi || mcxPreviousCloseByToken.has(token) || mcxCloseLoadInFlight.has(token)) return;
  mcxCloseLoadInFlight.add(token);
  try {
    const istNow = new Date(Date.now() + 330 * 60000);
    const todayStart = new Date(Date.UTC(istNow.getUTCFullYear(), istNow.getUTCMonth(), istNow.getUTCDate()) - 330 * 60000);
    const from = new Date(todayStart.getTime() - 10 * 86400000);
    const response = await smartApi.getCandleData({
      exchange: "MCX",
      symboltoken: token,
      interval: "ONE_DAY",
      fromdate: istDateTime(from),
      todate: istDateTime(new Date())
    });
    const candles = response && response.status === true && Array.isArray(response.data) ? response.data : [];
    const valid = candles.filter(candle => {
      if (!Array.isArray(candle) || candle.length < 5 || !Number.isFinite(Number(candle[4])) || Number(candle[4]) <= 0) return false;
      const timestamp = Date.parse(candle[0]);
      return Number.isFinite(timestamp) && timestamp < todayStart.getTime();
    }).sort((a, b) => Date.parse(b[0]) - Date.parse(a[0]));
    if (!valid.length) throw new Error((response && response.message) || "No previous daily MCX candle returned");
    const previousClose = Number(valid[0][4]);
    mcxPreviousCloseByToken.set(token, previousClose);
    const market = state.markets[name] || {};
    if (Number.isFinite(Number(market.ltp)) && Number(market.ltp) > 0) {
      const change = Number(market.ltp) - previousClose;
      state.markets[name] = { ...market, previousClose, change, changePercent: change / previousClose * 100 };
    }
    console.log(name, "MCX previous close loaded:", previousClose, "from", valid[0][0]);
  } catch (err) {
    console.warn(name, "MCX previous close unavailable:", safeError(err));
  } finally {
    mcxCloseLoadInFlight.delete(token);
  }
}
function subscribeMcxFutures() {
  for (const name of ["CRUDEOILM","NATURALGASMINI"]) {
    const rows = instrumentRows.filter(row => row.exch_seg === "MCX" && normalizeMcxName(row.name, row.symbol) === name && row.instrumenttype === "FUTCOM" && row.expiry && row.token);
    const expiries = [...new Set(rows.map(row => row.expiry))].sort((a,b) => parseExpiry(a)-parseExpiry(b));
    const expiry = expiries.find(value => parseExpiry(value) >= new Date(new Date().toDateString()));
    if (!expiry) { console.warn("No current MCX futures contract found for", name); continue; }
    const chosen = rows.filter(row => row.expiry === expiry).slice(0,1);
    if (!chosen.length) continue;
    mcxFuturesByName.set(name, chosen[0]);
    sendSubscription(5, 2, chosen.map(row => String(row.token)));
    const nextExpiry = expiries.find(value => parseExpiry(value) > parseExpiry(expiry)) || null;
    state.markets[name] = { ...(state.markets[name] || {}), expiry, nextExpiry, symbol: chosen[0].symbol, status: "subscribed_waiting_for_tick" };
    console.log(name, "MCX futures subscribed:", chosen[0].symbol, "token:", chosen[0].token);
  }
}
function subscribeMcxOptions(name, spot) {
  if (!Number.isFinite(spot) || spot <= 0) return;
  const rows = instrumentRows.filter(row => row.exch_seg === "MCX" && normalizeMcxName(row.name, row.symbol) === name && row.instrumenttype === "OPTFUT" && row.expiry && row.symbol && row.token && Number(row.strike) > 0);
  if (!rows.length) { console.warn("No MCX options in instrument master for", name); return; }
  const expiries = [...new Set(rows.map(row => row.expiry))].sort((a,b) => parseExpiry(a)-parseExpiry(b));
  const expiry = selectedExpiryByMarket.get(name) || expiries.find(value => parseExpiry(value) >= new Date(new Date().toDateString()));
  if (!expiry || !expiries.includes(expiry)) return;
  const chain = rows.filter(row => row.expiry === expiry);
  const strikes = [...new Set(chain.map(row => Number(row.strike)/100))].sort((a,b)=>a-b);
  const atm = strikes.reduce((best,strike)=>Math.abs(strike-spot)<Math.abs(best-spot)?strike:best,strikes[0]);
  const ix = strikes.indexOf(atm), chosen = strikes.slice(Math.max(0,ix-5),ix+6);
  const selected = chain.filter(row => chosen.includes(Number(row.strike)/100) && /CE$|PE$/.test(row.symbol));
  if (!selected.length) return;
  const atmKey=name+":"+expiry+":"+atm;
  const currentMeta=optionSubscriptionMeta.get(name)||"";
  const metaParts=currentMeta.split(":");
  const currentExpiry=metaParts[1]||null, currentCenter=Number(metaParts[2]);
  const ixForStep=strikes.indexOf(atm);
  const gaps=[strikes[ixForStep]-strikes[ixForStep-1],strikes[ixForStep+1]-strikes[ixForStep]].filter(x=>Number.isFinite(x)&&x>0);
  const strikeStep=gaps.length?Math.min(...gaps):50;
  // Hysteresis prevents rapid resubscribe churn around adjacent ATM strikes.
  if(currentExpiry===expiry&&Number.isFinite(currentCenter)&&Math.abs(spot-currentCenter)<strikeStep*2)return;
  if(currentMeta===atmKey)return;
  const previous=optionSubscriptionsByMarket.get(name)||[];
  if(previous.length)sendUnsubscription(5,3,previous);
  const tokens=selected.map(row=>String(row.token));
  sendSubscription(5,3,tokens);
  optionSubscriptionsByMarket.set(name,tokens);
  optionSubscriptionMeta.set(name,atmKey);
  mcxOptionsInitialized.add(name);
  queuePreviousCloseOi(selected);
  state.optionContracts=[...optionSubscriptionsByMarket.values()].reduce((n,list)=>n+list.length,0);
  if (state.markets[name]) state.markets[name].optionsExpiry = expiry;
  console.log(name,"MCX options subscribed:",selected.length,"expiry:",expiry,"ATM:",atm);
}
function parseExpiry(value) {
  const match = String(value || "").match(/^(\d{1,2})([A-Z]{3})(\d{4})$/i);
  if (!match) return new Date("invalid");
  const months = { JAN:0,FEB:1,MAR:2,APR:3,MAY:4,JUN:5,JUL:6,AUG:7,SEP:8,OCT:9,NOV:10,DEC:11 };
  return new Date(Number(match[3]), months[match[2].toUpperCase()], Number(match[1]));
}
function subscribeIndexOptions(index, spot) {
  if (!instrumentRows.length || !Number.isFinite(spot) || spot <= 0) return;
  const expiryRows = instrumentRows.filter((row) =>
    row.exch_seg === (index.optionExchange === 2 ? "NFO" : "BFO") &&
    row.name === index.masterName &&
    row.instrumenttype === "OPTIDX" &&
    row.expiry && row.symbol && row.token && Number(row.strike) > 0
  );
  if (!expiryRows.length) return;
  const expiries = [...new Set(expiryRows.map((row) => row.expiry))].sort((a,b) => {
    const da = parseExpiry(a), db = parseExpiry(b);
    return da - db;
  });
  const expiry = selectedExpiryByMarket.get(index.name) || expiries.find((value) => parseExpiry(value) >= new Date(new Date().toDateString())) || expiries[0];
  if (!expiries.includes(expiry)) return;
  const chain = expiryRows.filter((row) => row.expiry === expiry);
  const strikes = [...new Set(chain.map((row) => Number(row.strike) / 100))].sort((a,b) => a-b);
  const atm = strikes.reduce((best, strike) => Math.abs(strike-spot) < Math.abs(best-spot) ? strike : best, strikes[0]);
  const chosen = strikes.slice(Math.max(0, strikes.indexOf(atm)-5), strikes.indexOf(atm)+6);
  const selected = chain.filter((row) => chosen.includes(Number(row.strike)/100) && /CE$|PE$/.test(row.symbol));
  if (selected.length) {
    const atmKey=index.name+":"+expiry+":"+atm;
    const currentMeta=optionSubscriptionMeta.get(index.name)||"";
    const metaParts=currentMeta.split(":");
    const currentExpiry=metaParts[1]||null, currentCenter=Number(metaParts[2]);
    const strikeStep=Number(index.step)||50;
    // Hysteresis: keep the existing 11-strike window until spot moves two full strike steps away.
    if(currentExpiry===expiry&&Number.isFinite(currentCenter)&&Math.abs(spot-currentCenter)<strikeStep*2)return;
    if(currentMeta===atmKey)return;
    const previous=optionSubscriptionsByMarket.get(index.name)||[];
    if(previous.length)sendUnsubscription(index.optionExchange,3,previous);
    const expiryDate = parseExpiry(expiry);
    const today = new Date(); today.setHours(0,0,0,0);
    const expiryLabel = expiryDate.toDateString() === today.toDateString() ? "Expiry Today" : "Expiry " + expiryDate.toLocaleDateString("en-IN", { weekday: "short" });
    if (state.markets[index.name]) { state.markets[index.name].expiry = expiryLabel; state.markets[index.name].optionsExpiry = expiry; state.markets[index.name].nextExpiry = expiries.find(value => parseExpiry(value) > parseExpiry(expiry)) || null; }
    indexOptionsInitialized.add(index.name);
    const tokens=selected.map(row=>String(row.token));
    sendSubscription(index.optionExchange,3,tokens);
    optionSubscriptionsByMarket.set(index.name,tokens);
    optionSubscriptionMeta.set(index.name,atmKey);
    queuePreviousCloseOi(selected);
    state.optionContracts=[...optionSubscriptionsByMarket.values()].reduce((n,list)=>n+list.length,0);
    console.log(index.name, "options subscribed:", selected.length, "expiry:", expiry, "ATM:", atm);
  }
}

function optionAverageCheck(quote) {
  const rawAvg = Number(quote.average_traded_price ?? quote.avg_traded_price ?? quote.averageTradedPrice ?? quote.avg_price ?? quote.avgPrice ?? 0);
  const rawVolume = Number(quote.volume_trade_for_the_day ?? quote.vol_traded ?? quote.volume ?? quote.volumeTradeForTheDay ?? quote.tradeVolume ?? 0);
  const rawHigh = Number(quote.high_price_of_the_day ?? quote.highPriceOfTheDay ?? quote.high_price ?? quote.high ?? 0);
  const rawLow = Number(quote.low_price_of_the_day ?? quote.lowPriceOfTheDay ?? quote.low_price ?? quote.low ?? 0);
  const avg = Number.isFinite(rawAvg) && rawAvg > 0 && rawVolume > 0 ? rawAvg / 100 : null;
  const high = Number.isFinite(rawHigh) && rawHigh > 0 ? rawHigh / 100 : null;
  const low = Number.isFinite(rawLow) && rawLow > 0 ? rawLow / 100 : null;
  let status = "NO_AVG";
  if (avg !== null) {
    if (high !== null && low !== null && high >= low) {
      status = avg >= low - 0.01 && avg <= high + 0.01 ? "VERIFIED_RANGE" : "OUT_OF_RANGE";
    } else status = "UNVERIFIED_RANGE";
  }
  return { avg, high, low, status };
}
function optionChainSnapshot(market) {
  const allowed=["NIFTY","BANKNIFTY","SENSEX","CRUDEOILM","NATURALGASMINI"];
  if(!allowed.includes(market)) return {ok:false,message:"Unsupported market"};
  const info=state.markets[market]||{}, expiry=info.optionsExpiry||null, now=Date.now(), rows=[];
  for(const [token,quote] of tickByToken.entries()){
    const instrument=instrumentByToken.get(token);
    if(!instrument||!/CE$|PE$/.test(instrument.symbol||"")) continue;
    const underlying=["NIFTY","BANKNIFTY","SENSEX"].includes(instrument.name)?instrument.name:(instrument.exch_seg==="MCX"?normalizeMcxName(instrument.name,instrument.symbol):null);
    if(underlying!==market||(expiry&&instrument.expiry!==expiry)) continue;
    const updatedAt=optionTickAtByToken.get(token)||null;
    const ageSeconds=updatedAt===null?null:Math.max(0,Math.floor((now-updatedAt)/1000));
    const rawLtp=Number(quote.last_traded_price??quote.lastTradedPrice??0);
    const avgCheck=optionAverageCheck(quote);
    const rawVolumeValue=quote.volume_trade_for_the_day??quote.vol_traded??quote.volume??quote.volumeTradeForTheDay??quote.tradeVolume;
    const rawVolume=rawVolumeValue===undefined||rawVolumeValue===null||rawVolumeValue===""?NaN:Number(rawVolumeValue);
    const rawOiValue=quote.open_interest??quote.oi??quote.openInterest??quote.opnInterest;
    const rawOi=rawOiValue===undefined||rawOiValue===null||rawOiValue===""?NaN:Number(rawOiValue);
    const baseline=previousCloseOiByToken.get(token);
    const live=ageSeconds!==null&&ageSeconds<=5&&state.websocket==="connected";
    // Show the last broker quote even when stale; the live flag and age label prevent it being mistaken for live data.
    const ltp=Number.isFinite(rawLtp)&&rawLtp>0?rawLtp/100:null;
    const oi=Number.isFinite(rawOi)&&rawOi>=0?rawOi:null;
    rows.push({token,symbol:instrument.symbol,strike:Number(instrument.strike)/100,side:String(instrument.symbol).endsWith("CE")?"CE":"PE",
      expiry:instrument.expiry,exchange:instrument.exch_seg,ltp,
      avgPrice:avgCheck.avg,avgStatus:live?avgCheck.status:(avgCheck.avg!==null?avgCheck.status:"STALE"),
      dayHigh:avgCheck.high,dayLow:avgCheck.low,
      volume:Number.isFinite(rawVolume)&&rawVolume>=0?rawVolume:null,oi,
      previousOi:Number.isFinite(baseline)?baseline:null,
      changeOi:Number.isFinite(baseline)&&oi!==null?oi-baseline:null,
      ageSeconds,live,
      exchangeTimestamp:quote.exchange_timestamp||quote.exchangeTimestamp||null});
  }
  rows.sort((a,b)=>a.strike-b.strike||(a.side==="CE"?-1:1));
  const metrics=state.optionMetrics[market]||{};
  return {ok:true,market,expiry,spot:info.ltp??null,atmStrike:metrics.atmStrike??null,websocket:state.websocket,
    rows,generatedAt:new Date().toISOString(),liveRows:rows.filter(x=>x.live).length,totalRows:rows.length};
}

function optionTickDiagnostics() {
  const result = {};
  for (const name of ["NIFTY","BANKNIFTY","SENSEX","CRUDEOILM","NATURALGASMINI"]) {
    const market = state.optionMetrics[name] || {};
    const expiry = (state.markets[name] || {}).optionsExpiry || null;
    let mapped = 0, matchingExpiry = 0, volumeFieldCount = 0, oiFieldCount = 0, avgFieldCount = 0;
    let sample = null;
    for (const [token, quote] of tickByToken.entries()) {
      const row = instrumentByToken.get(token);
      if (!row || !/CE$|PE$/.test(row.symbol || "")) continue;
      const underlying = ["NIFTY","BANKNIFTY","SENSEX"].includes(row.name) ? row.name : (row.exch_seg === "MCX" ? normalizeMcxName(row.name, row.symbol) : null);
      if (underlying !== name) continue;
      mapped++;
      if (expiry && row.expiry !== expiry) continue;
      matchingExpiry++;
      const has = keys => keys.some(k => quote[k] !== undefined && quote[k] !== null && quote[k] !== "");
      if (has(["volume_trade_for_the_day","vol_traded","volume","volumeTradeForTheDay","tradeVolume"])) volumeFieldCount++;
      if (has(["open_interest","oi","openInterest","opnInterest"])) oiFieldCount++;
      if (has(["average_traded_price","avg_traded_price","averageTradedPrice","avg_price","avgPrice"])) avgFieldCount++;
      if (!sample) sample = { token, symbol: row.symbol, expiry: row.expiry, fields: Object.keys(quote || {}), volume: quote.volume_trade_for_the_day ?? quote.vol_traded ?? quote.volume ?? quote.volumeTradeForTheDay ?? quote.tradeVolume ?? null, oi: quote.open_interest ?? quote.oi ?? quote.openInterest ?? quote.opnInterest ?? null, avg: quote.average_traded_price ?? quote.avg_traded_price ?? quote.averageTradedPrice ?? quote.avg_price ?? quote.avgPrice ?? null };
    }
    result[name] = { expiry, mappedOptionTicks: mapped, currentExpiryTicks: matchingExpiry, volumeFieldTicks: volumeFieldCount, oiFieldTicks: oiFieldCount, avgFieldTicks: avgFieldCount, metricsLiveContracts: Number(market.liveContracts || 0), sample };
  }
  return result;
}
function publicStatus() {
  // Re-evaluate cached quotes on every status request; stale quotes must age out without waiting for another tick.
  for (const name of Object.keys(state.optionMetrics)) {
    const tokens = optionSubscriptionsByMarket.get(name) || [];
    const token = tokens.find(value => tickByToken.has(String(value)));
    if (token) updateOptionMetrics(String(token), tickByToken.get(String(token)));
  }
  const lastTickMs = state.lastTickAt ? Date.parse(state.lastTickAt) : 0;
  const tickAgeSeconds = lastTickMs ? Math.max(0, Math.round((Date.now() - lastTickMs) / 1000)) : null;
  const feedFresh = tickAgeSeconds !== null && tickAgeSeconds <= 5 && state.websocket === "connected";
  const marketFreshness = {};
  for (const name of Object.keys(state.markets)) {
    const age = timestamp => timestamp ? Math.max(0, Math.round((Date.now() - Date.parse(timestamp)) / 1000)) : null;
    const spotAgeSeconds = age(state.lastSpotTickAt[name]);
    const optionAgeSeconds = age(state.lastOptionTickAt[name]);
    const futureAgeSeconds = age(state.lastFutureTickAt[name]);
    marketFreshness[name] = {
      spotAgeSeconds, optionAgeSeconds, futureAgeSeconds,
      spotLive: spotAgeSeconds !== null && spotAgeSeconds <= 5 && state.websocket === "connected",
      optionsLive: optionAgeSeconds !== null && optionAgeSeconds <= 5 && state.websocket === "connected",
      futuresLive: futureAgeSeconds !== null && futureAgeSeconds <= 5 && state.websocket === "connected"
    };
  }
  return {
    app: "RAJTrader", server: state.server, broker: state.broker,
    credentialsConfigured: envReady(), login: state.login,
    websocket: state.websocket, feed: feedFresh ? "LIVE" : (state.websocket === "connected" ? "STALE" : state.feed),
    liveData: feedFresh, feedFresh, tickAgeSeconds, reconnectAttempts,
    tickCount: state.tickCount, lastTickAt: state.lastTickAt, socketConnectedAt: state.socketConnectedAt, marketFreshness,
    lastSpotTickAt: state.lastSpotTickAt, lastFutureTickAt: state.lastFutureTickAt, lastOptionTickAt: state.lastOptionTickAt,
    profile: state.profile, lastError: state.lastError,
    instrumentMaster: state.instrumentMaster, subscribedTokens: state.subscribedTokens,
    optionContracts: state.optionContracts, markets: state.markets, futures: state.futures,
    optionMetrics: state.optionMetrics, optionTickDiagnostics: optionTickDiagnostics(),
    oiBaseline: { ...oiBaselineStats, cached: previousCloseOiByToken.size, pending: oiBaselineQueue.length }, mcxSubscriptions: [...mcxFuturesByName.keys()]
  };
}
const server = http.createServer(async (req, res) => {
  const pathname = new URL(req.url, "http://localhost").pathname;
  if (pathname === "/api/expiries") {
    const market=String(new URL(req.url,"http://localhost").searchParams.get("market")||"").toUpperCase();
    const exchange=["NIFTY","BANKNIFTY"].includes(market)?"NFO":market==="SENSEX"?"BFO":["CRUDEOILM","NATURALGASMINI"].includes(market)?"MCX":null;
    const type=exchange==="MCX"?"OPTFUT":"OPTIDX";
    const underlyingRows=instrumentRows.filter(row=>row.exch_seg===exchange&&row.instrumenttype===type&&row.expiry&&row.token&&(/CE$|PE$/.test(row.symbol||""))&&(["CRUDEOILM","NATURALGASMINI"].includes(market)?normalizeMcxName(row.name,row.symbol)===market:row.name===market));
    const today=new Date();today.setHours(0,0,0,0);
    const expiries=[...new Set(underlyingRows.map(row=>row.expiry))].filter(value=>parseExpiry(value)>=today).sort((a,b)=>parseExpiry(a)-parseExpiry(b));
    const active=(state.markets[market]||{}).optionsExpiry||expiries[0]||null;
    res.writeHead(200,{"Content-Type":"application/json; charset=utf-8","Cache-Control":"no-store"});
    res.end(JSON.stringify({ok:true,market,expiries,selected:active})); return;
  }
  if (pathname === "/api/select-expiry" && req.method === "POST") {
    try {
      let body=""; for await (const chunk of req) body+=chunk;
      const input=JSON.parse(body||"{}");
      const market=String(input.market||"").toUpperCase(), expiry=String(input.expiry||"").toUpperCase();
      const exchange=["NIFTY","BANKNIFTY"].includes(market)?"NFO":market==="SENSEX"?"BFO":["CRUDEOILM","NATURALGASMINI"].includes(market)?"MCX":null;
      const type=exchange==="MCX"?"OPTFUT":"OPTIDX";
      if(!exchange||!/^(\d{1,2}[A-Z]{3}\d{4})$/.test(expiry)) throw new Error("Invalid market or expiry.");
      const rows=instrumentRows.filter(row=>row.exch_seg===exchange&&row.instrumenttype===type&&row.expiry===expiry&&row.token&&(/CE$|PE$/.test(row.symbol||""))&&(["CRUDEOILM","NATURALGASMINI"].includes(market)?normalizeMcxName(row.name,row.symbol)===market:row.name===market));
      if(!rows.length) throw new Error("Selected expiry contracts are unavailable in broker instrument master.");
      const spot=Number((state.markets[market]||{}).ltp);
      if(!(spot>0)) throw new Error("Waiting for live underlying price before switching expiry.");
      selectedExpiryByMarket.set(market,expiry);
      optionSubscriptionMeta.delete(market);
      if(market==="CRUDEOILM"||market==="NATURALGASMINI") subscribeMcxOptions(market,spot);
      else { const index=INDEXES.find(item=>item.name===market); if(!index) throw new Error("Index configuration unavailable."); subscribeIndexOptions(index,spot); }
      const selected=(state.markets[market]||{}).optionsExpiry;
      if(selected!==expiry) throw new Error("Broker subscription did not switch to selected expiry yet.");
      res.writeHead(200,{"Content-Type":"application/json; charset=utf-8","Cache-Control":"no-store"});
      res.end(JSON.stringify({ok:true,market,expiry:selected})); return;
    } catch(error) {
      res.writeHead(400,{"Content-Type":"application/json; charset=utf-8","Cache-Control":"no-store"});
      res.end(JSON.stringify({ok:false,message:safeError(error)})); return;
    }
  }
  if (pathname === "/api/option-chain") {
    const market=String(new URL(req.url,"http://localhost").searchParams.get("market")||"NIFTY").toUpperCase();
    const payload=optionChainSnapshot(market);
    res.writeHead(payload.ok?200:400,{"Content-Type":"application/json; charset=utf-8","Cache-Control":"no-store"});
    res.end(JSON.stringify(payload)); return;
  }
  if (pathname === "/health" || pathname === "/api/status") {
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
    res.end(JSON.stringify(publicStatus()));
    return;
  }

  if (pathname === "/api/paper/strikes" && req.method === "GET") {
    const requestUrl=new URL(req.url,"http://localhost");
    const market=String(requestUrl.searchParams.get("market")||"").toUpperCase();
    const optionType=String(requestUrl.searchParams.get("optionType")||"CE").toUpperCase();
    const metrics=state.optionMetrics[market]||{};
    const marketInfo=state.markets[market]||{};
    const exchange=market==="NIFTY"||market==="BANKNIFTY"?"NFO":market==="SENSEX"?"BFO":"MCX";
    const expiry=marketInfo.optionsExpiry;
    const rows=instrumentRows.filter(r=>r.exch_seg===exchange&&r.expiry===expiry&&String(r.symbol||"").endsWith(optionType)&&(market==="CRUDEOILM"||market==="NATURALGASMINI"?normalizeMcxName(r.name,r.symbol)===market:r.name===market));
    const strikes=[...new Set(rows.map(r=>Number(r.strike)/100).filter(n=>Number.isFinite(n)&&n>0))];
    const atm=Number(metrics.atmStrike);
    const nearest=strikes.sort((a,b)=>Math.abs(a-atm)-Math.abs(b-atm)).slice(0,Math.max(5,Math.min(11,strikes.length))).sort((a,b)=>a-b);
    res.writeHead(200,{"Content-Type":"application/json; charset=utf-8","Cache-Control":"no-store"});
    res.end(JSON.stringify({ok:true,market,optionType,expiry,atmStrike:Number.isFinite(atm)?atm:null,strikes:nearest}));
    return;
  }
  if (pathname === "/api/paper/auto" && req.method === "GET") {
    res.writeHead(200, { "Content-Type":"application/json; charset=utf-8", "Cache-Control":"no-store" });
    res.end(JSON.stringify({ ok:true, auto:autoPaper }));
    return;
  }
  if (pathname === "/api/paper/auto" && req.method === "POST") {
    try {
      let body = "";
      for await (const chunk of req) body += chunk;
      const input = JSON.parse(body || "{}");
      if (input.enabled === false) {
        autoPaper.enabled=false; autoPaper.status="STOPPED"; autoPaper.message="Auto trading stopped";
      } else {
        const market=String(input.market||"").toUpperCase();
        const lots=Number(input.lots);
        const targetPoints=Number(input.targetPoints||10);
        if (![10,20,30,40].includes(targetPoints)) throw new Error("Target ₹10, ₹20, ₹30 ya ₹40 select karein.");
        if (!["NIFTY","BANKNIFTY","SENSEX","CRUDEOILM","NATURALGASMINI"].includes(market) || !Number.isInteger(lots) || lots<1 || lots>20) throw new Error("Market aur 1–20 lots select karein.");
        if (state.websocket!=="connected" || !state.liveData) throw new Error("Live broker ticks available nahi hain.");
        const spot=Number((state.markets[market]||{}).ltp);
        const metrics=state.optionMetrics[market]||{};
        if (!(spot>0) || !Number.isFinite(Number(metrics.atmStrike))) throw new Error("Live underlying spot/ATM strike available nahi hai.");
        const expiry=(state.markets[market]||{}).optionsExpiry;
        const tokens=optionSubscriptionsByMarket.get(market)||[];
        const candidates=[];
        for (const token of tokens) {
          const row=instrumentByToken.get(String(token));
          if (!row || row.expiry!==expiry) continue;
          const strike=Number(row.strike)/100;
          const side=String(row.symbol||"").endsWith("CE")?"CE":String(row.symbol||"").endsWith("PE")?"PE":null;
          const isItm=side==="CE"?strike<spot:side==="PE"?strike>spot:false;
          if (!isItm) continue;
          const tick=tickByToken.get(String(token));
          const ltp=tick&&Number(tick.last_traded_price)>0?Number(tick.last_traded_price)/100:null;
          const rawAvg=tick?Number(tick.average_traded_price??tick.avg_traded_price??tick.averageTradedPrice??tick.avg_price??tick.avgPrice??0):0;
          const avg=rawAvg>0?rawAvg/100:null;
          const tickAt=optionTickAtByToken.get(String(token))||0;
          if (!(ltp>0) || !(avg>0) || !tickAt || Date.now()-tickAt>5000) continue;
          candidates.push({token:String(token),optionType:side,strike,avgPrice:avg,previousLtp:ltp});
        }
        const ceCount=candidates.filter(x=>x.optionType==="CE").length;
        const peCount=candidates.filter(x=>x.optionType==="PE").length;
        if (!ceCount || !peCount) throw new Error("Dono taraf ke ITM CE/PE par fresh LTP aur AVG Price ticks chahiye. Live option subscription check karein.");
        const existing=paperPositions.find(p=>p.status==="OPEN"&&p.auto);
        if (existing) throw new Error("Pehle existing Auto Paper position close karein.");
        autoPaper={enabled:true,status:"WAITING_FOR_CROSS",message:"ITM CE "+ceCount+" + PE "+peCount+" scan ho rahe hain; AVG crossover ka wait",market,lots,targetPoints,token:null,avgPrice:null,previousLtp:null,candidates,positionId:null,armedAt:new Date().toISOString()};
      }
      res.writeHead(200, { "Content-Type":"application/json; charset=utf-8", "Cache-Control":"no-store" });
      res.end(JSON.stringify({ ok:true, auto:autoPaper }));
    } catch(err) {
      res.writeHead(400, { "Content-Type":"application/json; charset=utf-8", "Cache-Control":"no-store" });
      res.end(JSON.stringify({ ok:false, message:String(err.message||err) }));
    }
    return;
  }

  if (pathname === "/api/paper" && req.method === "GET") {
    const open = paperPositions.filter(p => p.status === "OPEN").map(p => {
      const tick = tickByToken.get(p.token);
      const tickAt = optionTickAtByToken.get(String(p.token));
      const ageSeconds = tickAt ? Math.max(0, Math.floor((Date.now() - tickAt) / 1000)) : null;
      const quoteFresh = ageSeconds !== null && ageSeconds <= 5 && state.websocket === "connected";
      const ltp = quoteFresh && tick && Number(tick.last_traded_price) > 0 ? Number(tick.last_traded_price) / 100 : null;
      const pnl = ltp === null ? null : (p.action === "BUY" ? ltp - p.entryPrice : p.entryPrice - ltp) * p.quantity;
      return { ...p, ltp, pnl, quoteAgeSeconds:ageSeconds, quoteFresh };
    });
    const closed = paperPositions.filter(p => p.status === "CLOSED").slice().reverse();
    res.writeHead(200, { "Content-Type": "application/json; charset=utf-8", "Cache-Control": "no-store" });
    res.end(JSON.stringify({ ok:true, open, closed, auto:autoPaper }));
    return;
  }
  if (pathname === "/api/paper/restore" && req.method === "POST") {
    try {
      let body = "";
      for await (const chunk of req) body += chunk;
      const input = JSON.parse(body || "{}");
      if (paperPositions.length === 0 && Array.isArray(input.positions)) {
        for (const p of input.positions.slice(0, 5000)) {
          if (!p || !/^P[0-9]+$/.test(String(p.id)) ||
              !["OPEN","CLOSED"].includes(p.status) ||
              !["BUY","SELL"].includes(p.action) ||
              !["CE","PE"].includes(p.optionType) ||
              !Number.isFinite(Number(p.entryPrice)) || Number(p.entryPrice) <= 0 ||
              !Number.isFinite(Number(p.quantity)) || Number(p.quantity) <= 0) continue;
          paperPositions.push({...p, token:String(p.token || ""), status:p.status});
          const n=Number(String(p.id).slice(1));
          if (Number.isFinite(n)) paperTradeSeq=Math.max(paperTradeSeq,n+1);
        }
      }
      res.writeHead(200, { "Content-Type":"application/json; charset=utf-8", "Cache-Control":"no-store" });
      res.end(JSON.stringify({ok:true, restored:paperPositions.length}));
    } catch(err) {
      res.writeHead(400, { "Content-Type":"application/json; charset=utf-8", "Cache-Control":"no-store" });
      res.end(JSON.stringify({ok:false,message:String(err.message||err)}));
    }
    return;
  }
  if (pathname === "/api/paper/clear" && req.method === "POST") {
    paperPositions.length=0; paperTradeSeq=1;
    autoPaper={enabled:false,status:"STOPPED",message:"Auto trading stopped",market:null,optionType:null,lots:1,token:null,avgPrice:null,previousLtp:null,positionId:null};
    res.writeHead(200, { "Content-Type":"application/json; charset=utf-8", "Cache-Control":"no-store" });
    res.end(JSON.stringify({ok:true}));
    return;
  }
  if (pathname === "/api/paper/order" && req.method === "POST") {
    try {
      let body = "";
      for await (const chunk of req) body += chunk;
      const input = JSON.parse(body || "{}");
      const market = String(input.market || "");
      const optionType = String(input.optionType || "").toUpperCase();
      const action = String(input.action || "").toUpperCase();
      const lots = Number(input.lots);
      if (!["NIFTY","BANKNIFTY","SENSEX","CRUDEOILM","NATURALGASMINI"].includes(market) || !["CE","PE"].includes(optionType) || !["BUY","SELL"].includes(action) || !Number.isInteger(lots) || lots < 1 || lots > 20) throw new Error("Market, CE/PE, BUY/SELL aur 1–20 lots select karein.");
      if (state.websocket !== "connected" || !state.liveData) throw new Error("Live broker ticks available nahi hain. Paper order abhi nahi khola ja sakta.");
      const metrics = state.optionMetrics[market] || {};
      if (!Number.isFinite(Number(metrics.atmStrike))) throw new Error("ATM strike available nahi hai.");
      const marketInfo = state.markets[market] || {};
      const exchange = market === "NIFTY" || market === "BANKNIFTY" ? "NFO" : market === "SENSEX" ? "BFO" : "MCX";
      const expiry = marketInfo.optionsExpiry;
      const row = instrumentRows.find(r => r.exch_seg === exchange && r.expiry === expiry && Number(r.strike)/100 === Number(input.strike || metrics.atmStrike) && String(r.symbol||"").endsWith(optionType) && (market==="CRUDEOILM"||market==="NATURALGASMINI" ? normalizeMcxName(r.name,r.symbol)===market : r.name===market));
      if (!row) throw new Error("ATM option contract instrument master mein nahi mila.");
      const token = String(row.token), tick = tickByToken.get(token);
      const entryPrice = tick && Number(tick.last_traded_price) > 0 ? Number(tick.last_traded_price)/100 : null;
      if (!(entryPrice > 0)) throw new Error("Selected ATM option ka live LTP nahi mila.");
      const lotSize = Number(row.lotsize || row.lot_size || 1);
      const quantity = lots * lotSize;
      const pos = { id:"P"+paperTradeSeq++, market, symbol:row.symbol, optionType, strike:Number(input.strike || metrics.atmStrike), expiry, action, lots, lotSize, quantity, entryPrice, entryAt:new Date().toISOString(), token, status:"OPEN" };
      paperPositions.push(pos);
      res.writeHead(201, { "Content-Type":"application/json; charset=utf-8", "Cache-Control":"no-store" });
      res.end(JSON.stringify({ ok:true, position:pos, note:"Paper trade only — no broker order sent." }));
    } catch (err) {
      res.writeHead(400, { "Content-Type":"application/json; charset=utf-8", "Cache-Control":"no-store" });
      res.end(JSON.stringify({ ok:false, message:String(err.message || err) }));
    }
    return;
  }
  if (pathname === "/api/paper/exit" && req.method === "POST") {
    try {
      let body = "";
      for await (const chunk of req) body += chunk;
      const input = JSON.parse(body || "{}");
      const pos = paperPositions.find(p => p.id === input.id && p.status === "OPEN");
      if (!pos) throw new Error("Open paper position nahi mili.");
      const tick = tickByToken.get(pos.token);
      const tickAt = optionTickAtByToken.get(String(pos.token));
      const quoteFresh = tickAt && Date.now() - tickAt <= 5000 && state.websocket === "connected";
      const exitPrice = quoteFresh && tick && Number(tick.last_traded_price) > 0 ? Number(tick.last_traded_price)/100 : null;
      if (!(exitPrice > 0)) throw new Error("Exit ke liye fresh live LTP available nahi hai. WebSocket/option quote refresh hone ka wait karein.");
      pos.exitPrice = exitPrice;
      pos.exitAt = new Date().toISOString();
      pos.pnl = (pos.action === "BUY" ? exitPrice-pos.entryPrice : pos.entryPrice-exitPrice) * pos.quantity;
      pos.status = "CLOSED";
      res.writeHead(200, { "Content-Type":"application/json; charset=utf-8", "Cache-Control":"no-store" });
      res.end(JSON.stringify({ ok:true, position:pos }));
    } catch (err) {
      res.writeHead(400, { "Content-Type":"application/json; charset=utf-8", "Cache-Control":"no-store" });
      res.end(JSON.stringify({ ok:false, message:String(err.message || err) }));
    }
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
function recoverStaleMarketFeeds(now = Date.now()) {
  if (state.websocket !== "connected" || !marketSocket) return;
  const ist = new Date(now + 330 * 60000);
  const day = ist.getUTCDay();
  const minuteOfDay = ist.getUTCHours() * 60 + ist.getUTCMinutes();
  const weekday = day >= 1 && day <= 5;
  const indexSession = weekday && minuteOfDay >= 555 && minuteOfDay <= 930;
  const mcxSession = weekday && minuteOfDay >= 540 && minuteOfDay <= 1410;
  const recover = (key, exchangeType, mode, tokens, label) => {
    if (!tokens || !tokens.length) return;
    const last = staleFeedRecoveryAt.get(key) || 0;
    if (now - last < 60000) return;
    staleFeedRecoveryAt.set(key, now);
    console.warn("Self-healing stale feed:", label, "— resubscribing", tokens.length, "tokens");
    sendUnsubscription(exchangeType, mode, tokens, { preserveCache: true });
    setTimeout(() => {
      if (state.websocket === "connected" && marketSocket) sendSubscription(exchangeType, mode, tokens);
    }, 1200);
  };
  if (indexSession) {
    for (const index of INDEXES) {
      const spotAt = state.lastSpotTickAt[index.name] ? Date.parse(state.lastSpotTickAt[index.name]) : 0;
      if (!spotAt || now - spotAt > 45000) {
        recover("spot:" + index.name, index.exchangeType, 2, [index.token], index.name + " spot");
      }
      const optionAt = state.lastOptionTickAt[index.name] ? Date.parse(state.lastOptionTickAt[index.name]) : 0;
      const optionTokens = optionSubscriptionsByMarket.get(index.name) || [];
      if (optionTokens.length && (!optionAt || now - optionAt > 45000)) {
        recover("options:" + index.name, index.optionExchange, 3, optionTokens, index.name + " options");
      }
    }
  }
  if (mcxSession) {
    for (const name of ["CRUDEOILM", "NATURALGASMINI"]) {
      const optionAt = state.lastOptionTickAt[name] ? Date.parse(state.lastOptionTickAt[name]) : 0;
      const optionTokens = optionSubscriptionsByMarket.get(name) || [];
      if (optionTokens.length && (!optionAt || now - optionAt > 45000)) {
        recover("options:" + name, 5, 3, optionTokens, name + " options");
      }
    }
  }
}

setInterval(() => {
  recoverStaleMarketFeeds();
  // Retry unavailable historical OI only for active contracts; never substitute guessed values.
  const activeOptionTokens = new Set([...optionSubscriptionsByMarket.values()].flat().map(String));
  const retryRows = [];
  for (const token of failedOiBaselineTokens) {
    if (!activeOptionTokens.has(String(token))) continue;
    const count = oiBaselineRetryCount.get(String(token)) || 0;
    const lastAttempt = oiBaselineRetryAt.get(String(token)) || 0;
    if (count >= 3 || Date.now() - lastAttempt < 5 * 60 * 1000) continue;
    const row = instrumentByToken.get(String(token));
    if (!row) continue;
    oiBaselineRetryCount.set(String(token), count + 1);
    oiBaselineRetryAt.set(String(token), Date.now());
    retryRows.push(row);
  }
  if (retryRows.length) {
    console.log("Retrying unavailable previous-session OI history:", retryRows.length, "active contracts");
    queuePreviousCloseOi(retryRows);
  }
  const ist = new Date(Date.now() + 330 * 60000);
  const day = ist.getUTCDay();
  const minuteOfDay = ist.getUTCHours() * 60 + ist.getUTCMinutes();
  const weekday = day >= 1 && day <= 5;
  const indexSession = weekday && minuteOfDay >= 555 && minuteOfDay <= 930;
  const mcxSession = weekday && minuteOfDay >= 540 && minuteOfDay <= 1410;
  if (!indexSession && !mcxSession) return;
  const lastTickMs = state.lastTickAt ? Date.parse(state.lastTickAt) : 0;
  const connectedMs = state.socketConnectedAt ? Date.parse(state.socketConnectedAt) : 0;
  const referenceMs = lastTickMs || connectedMs;
  const age = referenceMs ? Date.now() - referenceMs : 0;
  if (age > 60000 && state.websocket === "connected") {
    state.liveData = false;
    state.feed = "stale_no_recent_ticks";
    const reason = "No broker ticks during market session for " + Math.round(age / 1000) + " seconds";
    const staleSocket = marketSocket;
    activeSocketGeneration += 1;
    marketSocket = null;
    state.websocket = "disconnected";
    state.lastError = reason;
    try { if (staleSocket && typeof staleSocket.close === "function") staleSocket.close(); } catch (_) {}
    scheduleReconnect(reason);
  }
}, 5000);

server.listen(PORT, "0.0.0.0", () => {
  console.log("RAJTrader server listening on port " + PORT);
  if (envReady()) {
    connectAngelOne().then(() => console.log("Angel One authentication and WebSocket connected"))
      .catch((err) => console.error("Angel One connection failed:", safeError(err)));
  } else {
    console.log("Angel One credentials are not configured.");
  }
});
