import TradingViewPackage from "@mathieuc/tradingview";
import WebSocket from "ws";
import {
  BinanceProvider, CoinbaseProvider, KrakenProvider, AlpacaProvider,
  OandaProvider, IbkrProvider, JupiterProvider,
  checkCandles, compareCandles, rsi, macd, ema, bollinger, atr, vwap,
  backtest, SMA
} from "tickwire";
import crypto from "node:crypto";

const TradingView = TradingViewPackage?.default ?? TradingViewPackage;
const quoteCache = new Map();
const candleCache = new Map();
const providerCache = new Map();
const CACHE_MS = 5000;

function send(res, status, body) {
  res.statusCode = status;
  res.setHeader("content-type", "application/json; charset=utf-8");
  res.setHeader("cache-control", "no-store");
  res.end(JSON.stringify(body));
}
function ok(res, data) { send(res, 200, { success: true, data }); }
function fail(res, status, message) { send(res, status, { success: false, error: String(message || "request_failed").slice(0, 500) }); }
function envTrue(name) { return String(process.env[name] || "").toLowerCase() === "true"; }
function admin(req) {
  const expected = process.env.HYBRID_ADMIN_TOKEN || "";
  const supplied = String(req.headers.authorization || "").replace(/^Bearer\s+/i, "");
  if (!expected || !supplied) return false;
  const a = Buffer.from(expected), b = Buffer.from(supplied);
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}
function requireAdmin(req, res) {
  if (!process.env.HYBRID_ADMIN_TOKEN) { fail(res, 503, "Private TradingView routes are not configured. Set HYBRID_ADMIN_TOKEN in Railway."); return false; }
  if (!admin(req)) { fail(res, 401, "Admin authorization required."); return false; }
  return true;
}
async function bodyJson(req, maxBytes = 65536) {
  const chunks = [];
  let size = 0;
  for await (const chunk of req) {
    size += chunk.length;
    if (size > maxBytes) throw new Error("request_body_too_large");
    chunks.push(chunk);
  }
  if (!size) return {};
  return JSON.parse(Buffer.concat(chunks).toString("utf8"));
}
function tvClient() {
  const session = process.env.SESSION || "";
  const signature = process.env.SIGNATURE || "";
  if (session) return new TradingView.Client({ token: session, signature });
  return new TradingView.Client();
}
function tvCookie() {
  const s = process.env.SESSION || "";
  const g = process.env.SIGNATURE || "";
  if (!s) throw new Error("TradingView SESSION is not configured.");
  return "sessionid=" + s + "; sessionid_sign=" + g;
}
function timeframeSeconds(tf) {
  const map = { "1":60, "5":300, "15":900, "30":1800, "H":3600, "2H":7200, "4H":14400, "D":86400, "W":604800, "M":2592000 };
  return map[String(tf).toUpperCase()] || 86400;
}
async function tvChart(symbol, timeframe, bars, from, to) {
  const client = tvClient();
  const chart = new client.Session.Chart();
  return await new Promise((resolve, reject) => {
    let settled = false;
    const finish = (err, data) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try { chart.delete?.(); } catch {}
      try { client.end?.(); } catch {}
      if (err) reject(err); else resolve(data);
    };
    const timer = setTimeout(() => finish(new Error("TradingView chart request timed out.")), 60000);
    chart.onError((...args) => finish(new Error(args.map(String).join(" "))));
    chart.onSymbolLoaded(() => {
      chart.onUpdate(() => {
        if (Array.isArray(chart.periods) && chart.periods.length) finish(null, chart.periods);
      });
    });
    chart.setMarket(symbol, { timeframe, range: bars, ...(from ? { from } : {}), ...(to ? { to } : {}) });
  });
}
function frame(payload) {
  return "~m~" + Buffer.byteLength(payload) + "~m~" + payload;
}
function splitFrames(input) {
  const text = String(input);
  const out = [];
  let i = 0;
  while (i < text.length) {
    if (!text.startsWith("~m~", i)) break;
    const end = text.indexOf("~m~", i + 3);
    if (end < 0) break;
    const length = Number(text.slice(i + 3, end));
    if (!Number.isFinite(length) || length < 0) break;
    const start = end + 3;
    const payload = text.slice(start, start + length);
    if (payload.length !== length) break;
    out.push(payload);
    i = start + length;
  }
  return out;
}
async function liteQuote(symbol) {
  const cached = quoteCache.get(symbol);
  if (cached && Date.now() - cached.at < CACHE_MS) return cached.value;
  return await new Promise((resolve, reject) => {
    const ws = new WebSocket("wss://data.tradingview.com/socket.io/websocket", {
      headers: { Origin: "https://data.tradingview.com" },
      handshakeTimeout: 10000
    });
    const session = "qs_" + crypto.randomBytes(8).toString("hex");
    let done = false;
    const timer = setTimeout(() => finish(new Error("TradingView quote timeout.")), 12000);
    function finish(error, value) {
      if (done) return;
      done = true;
      clearTimeout(timer);
      try { ws.close(); } catch {}
      if (error) reject(error);
      else { quoteCache.set(symbol, { at: Date.now(), value }); resolve(value); }
    }
    ws.on("open", () => {
      ws.send(frame(JSON.stringify({ m: "quote_create_session", p: [session] })));
      ws.send(frame(JSON.stringify({ m: "quote_set_fields", p: [session, "lp", "volume", "ch", "chp", "bid", "ask", "update_mode"] })));
      ws.send(frame(JSON.stringify({ m: "quote_add_symbols", p: [session, symbol] })));
    });
    ws.on("message", (raw) => {
      const rawText = raw.toString();
      for (const payload of splitFrames(rawText)) {
        if (payload.startsWith("~h~")) { ws.send(frame(payload)); continue; }
        try {
          const message = JSON.parse(payload);
          if (message.m === "qsd" && message.p?.[1]?.v) {
            const v = message.p[1].v;
            const value = { symbol, price: v.lp ?? null, volume: v.volume ?? null, change: v.ch ?? null, changePercent: v.chp ?? null, bid: v.bid ?? null, ask: v.ask ?? null, receivedAt: new Date().toISOString(), source: "tradingview-lite" };
            if (value.price !== null || value.bid !== null || value.ask !== null) finish(null, value);
          }
        } catch {}
      }
    });
    ws.on("error", (e) => finish(e));
    ws.on("close", (code) => { if (!done) finish(new Error("TradingView socket closed (" + code + ").")); });
  });
}
const providerInfo = [
  { id: "binance", assets: "Crypto", gate: "TICKWIRE_BINANCE_US_ENABLED", note: "Use Binance.US endpoint for US access; Binance.com is not enabled by this adapter." },
  { id: "coinbase", assets: "Crypto", gate: "TICKWIRE_COINBASE_RIGHTS_CONFIRMED", note: "Enable only after confirming the applicable market-data rights; no AI-model training or redistribution without permission." },
  { id: "kraken", assets: "Crypto", gate: "TICKWIRE_KRAKEN_RIGHTS_CONFIRMED", note: "Enable only after confirming the applicable third-party application rights." },
  { id: "alpaca", assets: "US equities", gate: "TICKWIRE_ALPACA_RIGHTS_CONFIRMED", note: "Requires Alpaca keys and confirmation of distribution/notice requirements." },
  { id: "ibkr", assets: "Stocks and futures", gate: "TICKWIRE_IBKR_ENABLED", note: "Requires the user's own Client Portal Gateway and login; a local gateway is not automatically hosted by Railway." },
  { id: "oanda", assets: "Forex and metals", gate: "TICKWIRE_OANDA_ENABLED", note: "Requires the user's OANDA personal access token; practice is the default." },
  { id: "jupiter", assets: "Solana tokens", gate: "TICKWIRE_JUPITER_ENABLED", note: "Optional Solana token-price provider; not a BTC spot benchmark." }
];
function providerStatus() {
  return providerInfo.map((p) => {
    let enabled = envTrue(p.gate);
    let reason = enabled ? null : "Disabled until " + p.gate + "=true.";
    if (p.id === "binance" && enabled && !process.env.TICKWIRE_BINANCE_US_BASE_URL) { enabled = false; reason = "Set TICKWIRE_BINANCE_US_BASE_URL to an eligible endpoint."; }
    if (p.id === "alpaca" && enabled && !(process.env.APCA_API_KEY_ID && process.env.APCA_API_SECRET_KEY)) { enabled = false; reason = "Alpaca API credentials are missing."; }
    if (p.id === "oanda" && enabled && !(process.env.OANDA_PRACTICE_TOKEN || process.env.OANDA_LIVE_TOKEN)) { enabled = false; reason = "OANDA access token is missing."; }
    if (p.id === "ibkr" && enabled) { enabled = false; reason = "TickWire's IBKR adapter expects the user's local Client Portal Gateway; Railway cannot reach localhost on the user's computer."; }
    return { ...p, enabled, reason };
  });
}
function getProvider(id) {
  const status = providerStatus().find((p) => p.id === id);
  if (!status) throw new Error("Unknown TickWire provider.");
  if (!status.enabled) throw new Error(status.reason || "Provider disabled.");
  if (providerCache.has(id)) return providerCache.get(id);
  let provider;
  if (id === "binance") provider = new BinanceProvider({ baseUrl: process.env.TICKWIRE_BINANCE_US_BASE_URL, wsUrl: process.env.TICKWIRE_BINANCE_US_WS_URL, WebSocket });
  else if (id === "coinbase") provider = new CoinbaseProvider({ WebSocket });
  else if (id === "kraken") provider = new KrakenProvider({ WebSocket });
  else if (id === "alpaca") provider = new AlpacaProvider({ keyId: process.env.APCA_API_KEY_ID, secretKey: process.env.APCA_API_SECRET_KEY, feed: process.env.APCA_DATA_FEED || "iex", WebSocket });
  else if (id === "oanda") provider = new OandaProvider({ environment: process.env.OANDA_ENVIRONMENT === "live" ? "live" : "practice", token: process.env.OANDA_ENVIRONMENT === "live" ? process.env.OANDA_LIVE_TOKEN : process.env.OANDA_PRACTICE_TOKEN });
  else if (id === "jupiter") provider = new JupiterProvider();
  else throw new Error("Provider is not available from this Railway runtime.");
  providerCache.set(id, provider);
  return provider;
}
function lastDefined(values) {
  for (let i = values.length - 1; i >= 0; i--) if (values[i] !== undefined && values[i] !== null) return values[i];
  return null;
}
async function tickwireCandles(providerId, symbol, timeframe, limit) {
  const key = [providerId, symbol, timeframe, limit].join("|");
  const cached = candleCache.get(key);
  if (cached && Date.now() - cached.at < CACHE_MS) return cached.value;
  const provider = getProvider(providerId);
  const candles = await provider.getCandles(symbol, timeframe, { limit });
  const report = checkCandles(candles, timeframe);
  const value = { provider: providerId, symbol, timeframe, candles, count: candles.length, lastCandleAt: candles.length ? new Date(candles[candles.length - 1].time).toISOString() : null, quality: report };
  candleCache.set(key, { at: Date.now(), value });
  return value;
}
async function tvIndicators(body) {
  const session = process.env.SESSION || "";
  const signature = process.env.SIGNATURE || "";
  if (!session) throw new Error("TradingView SESSION is not configured.");
  const symbol = String(body.symbol || "");
  const timeframe = String(body.timeframe || "D");
  const ids = Array.isArray(body.indicator_ids) ? body.indicator_ids.slice(0, 20) : [];
  if (!symbol) throw new Error("symbol is required.");
  const client = tvClient();
  const chart = new client.Session.Chart();
  return await new Promise((resolve, reject) => {
    let settled = false;
    const output = [];
    const finish = (error) => {
      if (settled) return;
      settled = true;
      clearTimeout(timer);
      try { chart.delete?.(); } catch {}
      try { client.end?.(); } catch {}
      if (error) reject(error); else resolve({ symbol, timeframe, indicators: output });
    };
    const timer = setTimeout(() => finish(new Error("TradingView indicator request timed out.")), 60000);
    chart.onError((...args) => finish(new Error(args.map(String).join(" "))));
    chart.onSymbolLoaded(async () => {
      try {
        let indicators = [];
        if (ids.length) {
          for (const id of ids) {
            try { indicators.push({ id, instance: await TradingView.getIndicator(id, "last", session, signature) }); }
            catch (e) { output.push({ id, error: String(e.message || e) }); }
          }
        } else {
          const privateList = await TradingView.getPrivateIndicators(session, signature);
          for (const item of (Array.isArray(privateList) ? privateList : [])) {
            try { indicators.push({ id: item.id || item.name, instance: await item.get() }); }
            catch (e) { output.push({ id: item.id || item.name, error: String(e.message || e) }); }
          }
        }
        if (!indicators.length) return finish(null);
        let remaining = indicators.length;
        for (const item of indicators) {
          try {
            const study = new chart.Study(item.instance);
            let completed = false;
            const studyTimer = setTimeout(() => {
              if (completed) return;
              completed = true;
              output.push({ id: item.id, error: "indicator_timeout" });
              if (--remaining === 0) finish(null);
            }, 25000);
            study.onReady(() => study.onUpdate(() => {
              if (completed || !Array.isArray(study.periods) || !study.periods.length) return;
              completed = true;
              clearTimeout(studyTimer);
              output.push({ id: item.id, name: item.instance.description || item.id, periods: study.periods });
              if (--remaining === 0) finish(null);
            }));
            study.onError?.((...args) => {
              if (completed) return;
              completed = true;
              clearTimeout(studyTimer);
              output.push({ id: item.id, error: args.map(String).join(" ") });
              if (--remaining === 0) finish(null);
            });
          } catch (e) {
            output.push({ id: item.id, error: String(e.message || e) });
            if (--remaining === 0) finish(null);
          }
        }
      } catch (e) { finish(e); }
    });
    chart.setMarket(symbol, { timeframe, range: 100 });
  });
}
async function drawings(layoutId, query) {
  const cookie = tvCookie();
  const headers = { cookie, origin: "https://www.tradingview.com" };
  const tokenUrl = new URL("https://www.tradingview.com/chart-token");
  tokenUrl.searchParams.set("image_url", layoutId);
  tokenUrl.searchParams.set("user_id", query.get("user_id") || "-1");
  const tokenRes = await fetch(tokenUrl, { headers });
  if (!tokenRes.ok) throw new Error("TradingView chart-token request failed: HTTP " + tokenRes.status);
  const token = await tokenRes.json();
  if (!token.token) throw new Error("TradingView did not return a chart token.");
  const url = new URL("https://charts-storage.tradingview.com/charts-storage/get/layout/" + encodeURIComponent(layoutId) + "/sources");
  url.searchParams.set("chart_id", query.get("chart_id") || "_shared");
  url.searchParams.set("jwt", token.token);
  url.searchParams.set("symbol", query.get("symbol") || "");
  const response = await fetch(url, { headers: { origin: "https://www.tradingview.com" } });
  if (!response.ok) throw new Error("TradingView drawings request failed: HTTP " + response.status);
  const data = await response.json();
  return Object.values(data.payload?.sources || {});
}

export async function handleHybrid(req, res) {
  const url = new URL(req.url, "http://localhost");
  const path = url.pathname;
  try {
    if (path === "/api/hybrid/status" && req.method === "GET") {
      return ok(res, {
        primary: "kalshi",
        kalshi: { configured: !!process.env.KALSHI_API_KEY_ID, ...({ connected: false }) },
        bridge: { binance: "existing-bridge-feed", lastSnapshot: null },
        tradingview: { fullApi: true, liteWebSocket: true, sessionConfigured: !!process.env.SESSION, signatureConfigured: !!process.env.SIGNATURE },
        tickwire: providerStatus(),
        database: { writes: 0, mode: "in-memory-provider-cache" },
        liveOrderExecution: false
      });
    }
    if (path === "/api/tradingview/full/token/status" && req.method === "GET") {
      return ok(res, { sessionConfigured: !!process.env.SESSION, signatureConfigured: !!process.env.SIGNATURE, authTokenConfigured: !!process.env.TRADINGVIEW_AUTH_TOKEN, valuesNeverReturned: true });
    }
    if (path === "/api/tradingview/full/token/current" && req.method === "GET") {
      return ok(res, { has_session: !!process.env.SESSION, has_signature: !!process.env.SIGNATURE, secretsReturned: false });
    }
    if (path === "/api/tradingview/full/token/update" && req.method === "POST") {
      return fail(res, 405, "Credential rotation is managed through Railway encrypted variables, not a public HTTP endpoint.");
    }
    if (path === "/api/tradingview/full/user/login" && req.method === "POST") {
      return fail(res, 405, "Password login is intentionally disabled. Configure your TradingView session cookies as encrypted Railway variables; do not send account passwords to this service.");
    }
    if (path === "/api/tradingview/full/token/verify" && req.method === "POST") {
      if (!requireAdmin(req, res)) return true;
      const session = process.env.SESSION || "";
      if (!session) return fail(res, 401, "TradingView SESSION is not configured.");
      const indicators = await TradingView.getPrivateIndicators(session, process.env.SIGNATURE || "");
      return ok(res, { valid: true, privateIndicatorCount: Array.isArray(indicators) ? indicators.length : null, verifiedAt: new Date().toISOString() });
    }
    if (path === "/api/tradingview/full/search" && req.method === "GET") {
      const q = (url.searchParams.get("q") || "").slice(0, 100);
      if (!q) return fail(res, 400, "q is required.");
      return ok(res, await TradingView.searchMarketV3(q));
    }
    if (path === "/api/tradingview/full/indicators/search" && req.method === "GET") {
      return ok(res, await TradingView.searchIndicator((url.searchParams.get("q") || "").slice(0, 100)));
    }
    if (path === "/api/tradingview/full/indicators/private" && req.method === "GET") {
      if (!requireAdmin(req, res)) return true;
      if (!process.env.SESSION) return fail(res, 401, "TradingView SESSION is not configured.");
      return ok(res, await TradingView.getPrivateIndicators(process.env.SESSION, process.env.SIGNATURE || ""));
    }
    if (path === "/api/tradingview/full/indicators/values" && req.method === "POST") {
      if (!requireAdmin(req, res)) return true;
      const body = await bodyJson(req);
      return ok(res, await tvIndicators(body));
    }
    if (path.startsWith("/api/tradingview/full/market/") && req.method === "GET") {
      const symbol = decodeURIComponent(path.slice("/api/tradingview/full/market/".length));
      const timeframe = (url.searchParams.get("timeframe") || "D").toUpperCase();
      const bars = Math.max(1, Math.min(2000, Number(url.searchParams.get("bars") || 100)));
      const now = Math.floor(Date.now() / 1000);
      const from = Number(url.searchParams.get("from") || Math.max(0, now - bars * timeframeSeconds(timeframe)));
      const to = Number(url.searchParams.get("to") || now);
      const periods = await tvChart(symbol, timeframe, bars, from, to);
      return ok(res, { symbol, timeframe, from, to, bars_requested: bars, bars_returned: periods.length, periods });
    }
    if (path.startsWith("/api/tradingview/full/ta/") && req.method === "GET") {
      const symbol = decodeURIComponent(path.slice("/api/tradingview/full/ta/".length));
      const fullSymbol = symbol.includes(":") ? symbol : "BINANCE:" + symbol.toUpperCase();
      return ok(res, await TradingView.getTA(fullSymbol));
    }
    if (path === "/api/tradingview/full/scan/batch" && req.method === "POST") {
      const body = await bodyJson(req);
      const symbols = Array.isArray(body.symbols) ? body.symbols.slice(0, 30).map(String) : [];
      if (!symbols.length) return fail(res, 400, "symbols must contain at least one symbol.");
      const columns = Array.isArray(body.columns) ? body.columns.slice(0, 30) : ["Recommend.Other", "Recommend.All", "Recommend.MA", "1", "5", "15", "60", "240", "1D", "1W", "1M"];
      const response = await fetch("https://scanner.tradingview.com/global/scan", { method: "POST", headers: { "content-type": "application/json" }, body: JSON.stringify({ symbols: { tickers: symbols }, columns }) });
      if (!response.ok) throw new Error("TradingView scanner returned HTTP " + response.status);
      return ok(res, await response.json());
    }
    if (path.startsWith("/api/tradingview/full/charts/") && path.endsWith("/drawings") && req.method === "GET") {
      if (!requireAdmin(req, res)) return true;
      const layoutId = path.slice("/api/tradingview/full/charts/".length, -"/drawings".length);
      return ok(res, await drawings(layoutId, url.searchParams));
    }
    if (path === "/api/tradingview/full/user/info" && req.method === "GET") {
      if (!requireAdmin(req, res)) return true;
      const response = await fetch("https://www.tradingview.com/", { headers: { cookie: tvCookie(), "user-agent": "Mozilla/5.0 (compatible; BTCQuantum/1.0)" } });
      if (!response.ok) throw new Error("TradingView user page returned HTTP " + response.status);
      const html = await response.text();
      const match = (re) => { const m = html.match(re); return m ? m[1] : null; };
      return ok(res, { id: match(/"id":([0-9]{1,10}),/), username: match(/"username":"([^"]*)"/), firstName: match(/"first_name":"([^"]*)"/), lastName: match(/"last_name":"([^"]*)"/), followers: match(/,"followers":([0-9]*)/), following: match(/,"following":([0-9]*)/), authenticated: html.includes("auth_token"), authTokenReturned: false });
    }
    if (path === "/api/tradingview/lite/search" && req.method === "GET") {
      const q = (url.searchParams.get("q") || "").slice(0, 100);
      const category = (url.searchParams.get("category") || "crypto").slice(0, 30);
      if (!q) return fail(res, 400, "q is required.");
      const endpoint = new URL("https://symbol-search.tradingview.com/symbol_search/");
      endpoint.searchParams.set("text", q);
      endpoint.searchParams.set("type", category);
      const response = await fetch(endpoint, { headers: { origin: "https://www.tradingview.com" } });
      if (!response.ok) throw new Error("TradingView symbol search returned HTTP " + response.status);
      return ok(res, await response.json());
    }
    if (path === "/api/tradingview/lite/quote" && req.method === "GET") {
      const symbol = (url.searchParams.get("symbol") || "").slice(0, 100);
      if (!symbol) return fail(res, 400, "symbol is required.");
      return ok(res, await liteQuote(symbol));
    }
    if (path === "/api/tickwire/providers" && req.method === "GET") {
      return ok(res, { providers: providerStatus(), orderExecution: "disabled", dataPersistence: "memory-only", terms: "Each provider's own terms and written permissions apply; disabled adapters remain included but require explicit enablement." });
    }
    if (path === "/api/tickwire/candles" && req.method === "GET") {
      const provider = (url.searchParams.get("provider") || "").toLowerCase();
      const symbol = (url.searchParams.get("symbol") || "BTC/USD").slice(0, 80);
      const timeframe = (url.searchParams.get("timeframe") || "1m").slice(0, 8);
      const limit = Math.max(10, Math.min(2000, Number(url.searchParams.get("limit") || 200)));
      return ok(res, await tickwireCandles(provider, symbol, timeframe, limit));
    }
    if (path === "/api/tickwire/indicators" && req.method === "GET") {
      const provider = (url.searchParams.get("provider") || "").toLowerCase();
      const symbol = (url.searchParams.get("symbol") || "BTC/USD").slice(0, 80);
      const timeframe = (url.searchParams.get("timeframe") || "1m").slice(0, 8);
      const limit = Math.max(40, Math.min(2000, Number(url.searchParams.get("limit") || 200)));
      const result = await tickwireCandles(provider, symbol, timeframe, limit);
      const candles = result.candles;
      const closes = candles.map((c) => c.close);
      return ok(res, {
        provider, symbol, timeframe, count: candles.length, quality: result.quality,
        indicators: {
          ema21: lastDefined(ema(closes, 21)),
          rsi14: lastDefined(rsi(closes, 14)),
          macd: lastDefined(macd(closes)),
          bollinger20: lastDefined(bollinger(closes, { period: 20, stdDev: 2 })),
          atr14: lastDefined(atr(candles.map((c) => ({ high: c.high, low: c.low, close: c.close })), 14)),
          vwap: lastDefined(vwap(candles))
        }
      });
    }
    if (path === "/api/tickwire/compare" && req.method === "GET") {
      const ids = (url.searchParams.get("providers") || "").split(",").map((x) => x.trim().toLowerCase()).filter(Boolean).slice(0, 5);
      if (ids.length < 2) return fail(res, 400, "Provide at least two comma-separated provider IDs.");
      const symbol = (url.searchParams.get("symbol") || "BTC/USD").slice(0, 80);
      const timeframe = (url.searchParams.get("timeframe") || "1m").slice(0, 8);
      const sources = ids.map((id) => getProvider(id));
      return ok(res, await compareCandles(sources, symbol, timeframe, { from: url.searchParams.get("from") || "1d", tolerancePct: 0.25 }));
    }
    if (path === "/api/tickwire/check" && req.method === "GET") {
      const provider = (url.searchParams.get("provider") || "").toLowerCase();
      const symbol = (url.searchParams.get("symbol") || "BTC/USD").slice(0, 80);
      const timeframe = (url.searchParams.get("timeframe") || "1m").slice(0, 8);
      const result = await tickwireCandles(provider, symbol, timeframe, Math.max(50, Math.min(2000, Number(url.searchParams.get("limit") || 500))));
      return ok(res, { provider, symbol, timeframe, quality: result.quality, count: result.count, lastCandleAt: result.lastCandleAt });
    }
    if (path === "/api/tickwire/backtest" && req.method === "GET") {
      const provider = (url.searchParams.get("provider") || "").toLowerCase();
      const symbol = (url.searchParams.get("symbol") || "BTC/USD").slice(0, 80);
      const timeframe = (url.searchParams.get("timeframe") || "1m").slice(0, 8);
      const result = await tickwireCandles(provider, symbol, timeframe, Math.max(100, Math.min(2000, Number(url.searchParams.get("limit") || 500))));
      const candles = result.candles.filter((c) => c.closed);
      const fast = new SMA(10), slow = new SMA(30);
      const tested = backtest({ candles, initialCash: 10000, feeRate: 0.0005, slippage: 0.0002, strategy: (ctx) => {
        const f = fast.next(ctx.candle.close), s = slow.next(ctx.candle.close);
        if (f === undefined || s === undefined) return;
        if (f > s && ctx.position === 0) ctx.buy();
        else if (f < s && ctx.position > 0) ctx.sell();
      }});
      return ok(res, { provider, symbol, timeframe, candles: candles.length, metrics: tested.metrics, trades: tested.trades.slice(-100), simulationOnly: true });
    }
    return false;
  } catch (error) {
    const message = error?.message || String(error);
    const status = /disabled|missing|not configured|requires|not available/i.test(message) ? 403 : 502;
    return fail(res, status, message);
  }
}
