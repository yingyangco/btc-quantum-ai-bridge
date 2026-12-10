import http from "node:http";
import { createProvider, PROVIDER_IDS, instrument } from "tickwire";

const PORT = Number(process.env.PORT || 8080);
const providers = new Map();
const cache = new Map();
const TTL_MS = 1500;
const MAX_LIMIT = 500;

function providerState(id) {
  const has = name => Boolean(process.env[name]);
  const requirements = {
    binance: [],
    coinbase: [],
    kraken: [],
    alpaca: ["APCA_API_KEY_ID", "APCA_API_SECRET_KEY"],
    ibkr: ["IBKR_GATEWAY_URL"],
    jupiter: [],
    oanda: ["OANDA_PRACTICE_TOKEN", "OANDA_LIVE_TOKEN"]
  };
  const req = requirements[id] || [];
  const missing = req.filter(k => !has(k));
  if (id === "ibkr") return { id, included: true, enabled: false, status: "LOCAL_GATEWAY_REQUIRED", missing: req, note: "TickWire intentionally restricts the IBKR Client Portal Gateway to localhost. A private, user-operated gateway connector is required; this cloud service will not bypass that security boundary." };
  if (id === "alpaca" && missing.length) return { id, included: true, enabled: false, status: "CREDENTIALS_REQUIRED", missing };
  if (id === "oanda" && missing.length) return { id, included: true, enabled: false, status: "CREDENTIALS_REQUIRED", missing };
  return { id, included: true, enabled: true, status: "AVAILABLE", missing: [] };
}

function getProvider(id) {
  const state = providerState(id);
  if (!state.enabled) {
    const err = new Error(state.note || `Provider ${id} requires configuration: ${state.missing.join(", ")}`);
    err.status = 424;
    err.providerState = state;
    throw err;
  }
  if (!providers.has(id)) providers.set(id, createProvider(id));
  return providers.get(id);
}

function parseInstrument(symbol, assetClass) {
  const s = decodeURIComponent(symbol).trim().toUpperCase();
  if (!/^[A-Z0-9._@/-]{1,40}$/.test(s)) throw Object.assign(new Error("Invalid symbol"), { status: 400 });
  const quote = s.split("/")[1] || "";
  const forexQuotes = new Set(["USD", "EUR", "JPY", "GBP", "CHF", "CAD", "AUD", "NZD", "SGD", "HKD", "NOK", "SEK", "MXN"]);
  const inferred = assetClass || (s.includes("@") ? "future" : (s.includes("/") ? (forexQuotes.has(quote) ? "forex" : "crypto") : "stock"));
  if (!["crypto", "stock", "forex", "future"].includes(inferred)) throw Object.assign(new Error("assetClass must be crypto, stock, forex, or future"), { status: 400 });
  return instrument(s, { assetClass: inferred });
}

function json(res, status, body) {
  res.writeHead(status, { "content-type": "application/json; charset=utf-8", "cache-control": "no-store", "access-control-allow-origin": "https://btc-quantum-ai.hatchable.site", "vary": "Origin" });
  res.end(JSON.stringify(body));
}
function cached(key) {
  const x = cache.get(key);
  return x && Date.now() - x.at < TTL_MS ? x.value : undefined;
}
function setCache(key, value) {
  cache.set(key, { at: Date.now(), value });
  if (cache.size > 500) cache.delete(cache.keys().next().value);
}
const server = http.createServer(async (req, res) => {
  if (req.method === "OPTIONS") {
    res.writeHead(204, { "access-control-allow-origin": "https://btc-quantum-ai.hatchable.site", "access-control-allow-methods": "GET,OPTIONS", "access-control-allow-headers": "content-type" });
    return res.end();
  }
  const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
  try {
    if (req.method !== "GET") return json(res, 405, { ok: false, error: "method_not_allowed" });
    if (url.pathname === "/health") return json(res, 200, { ok: true, service: "btc-quantum-tickwire-gateway", providers: PROVIDER_IDS.length, at: new Date().toISOString() });
    if (url.pathname === "/providers") {
      return json(res, 200, { ok: true, toolkit: "TickWire", providers: PROVIDER_IDS.map(providerState), execution: "DISABLED", note: "Market-data and research only. No broker orders, wallet signing, swaps, or live execution are exposed." });
    }
    const quoteMatch = url.pathname.match(/^\/quote\/([a-z0-9-]+)\/(.+)$/i);
    const candleMatch = url.pathname.match(/^\/candles\/([a-z0-9-]+)\/(.+)$/i);
    if (quoteMatch) {
      const [, id, symbol] = quoteMatch;
      if (!PROVIDER_IDS.includes(id.toLowerCase())) return json(res, 404, { ok: false, error: "unknown_provider" });
      const inst = parseInstrument(symbol, url.searchParams.get("assetClass") || undefined);
      const key = `q:${id}:${inst.symbol}`;
      let data = cached(key);
      if (!data) { data = await getProvider(id.toLowerCase()).getQuote(inst); setCache(key, data); }
      return json(res, 200, { ok: true, source: id.toLowerCase(), symbol: inst.symbol, observed_at: new Date().toISOString(), quote: data });
    }
    if (candleMatch) {
      const [, id, symbol] = candleMatch;
      if (!PROVIDER_IDS.includes(id.toLowerCase())) return json(res, 404, { ok: false, error: "unknown_provider" });
      const tf = url.searchParams.get("timeframe") || "1m";
      const limit = Math.max(1, Math.min(MAX_LIMIT, Number(url.searchParams.get("limit") || 100)));
      if (!/^([1-9][0-9]*)(s|m|h|d|w|M)$/.test(tf)) return json(res, 400, { ok: false, error: "invalid_timeframe" });
      const inst = parseInstrument(symbol, url.searchParams.get("assetClass") || undefined);
      const key = `c:${id}:${inst.symbol}:${tf}:${limit}`;
      let data = cached(key);
      if (!data) { data = await getProvider(id.toLowerCase()).getCandles(inst, tf, { limit }); setCache(key, data); }
      return json(res, 200, { ok: true, source: id.toLowerCase(), symbol: inst.symbol, timeframe: tf, count: data.length, candles: data, observed_at: new Date().toISOString() });
    }
    return json(res, 404, { ok: false, error: "not_found", routes: ["/health", "/providers", "/quote/:provider/:symbol", "/candles/:provider/:symbol"] });
  } catch (error) {
    return json(res, Number(error.status || 502), { ok: false, error: error.message, provider: error.providerState || null });
  }
});
server.listen(PORT, "0.0.0.0", () => console.log(JSON.stringify({ event: "tickwire_gateway_listening", port: PORT, providerIds: PROVIDER_IDS })));
