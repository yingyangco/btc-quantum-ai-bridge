export function loadConfig() {
  const ingestUrl = process.env.HATCHABLE_INGEST_URL || "";
  const ingestSecret = process.env.MARKET_INGEST_SECRET || "";
  const keyId = process.env.KALSHI_API_KEY_ID || "";
  const privateKey = (process.env.KALSHI_PRIVATE_KEY_PEM || "").replace(/\\n/g, "\n");
  return {
    ingestUrl, ingestSecret,
    binanceRest: (process.env.BINANCE_REST_BASE || "https://data-api.binance.vision").replace(/\/$/, ""),
    binanceWs: (process.env.BINANCE_WS_BASE || "wss://data-stream.binance.vision/stream").replace(/\/$/, ""),
    symbol: (process.env.BINANCE_SYMBOL || "BTCUSDT").toUpperCase(),
    depthLimit: Math.min(1000, Math.max(100, Number(process.env.BINANCE_DEPTH_LIMIT || 1000))),
    kalshiWs: process.env.KALSHI_WS_URL || "wss://external-api-ws.kalshi.com/trade-api/ws/v2",
    kalshiBase: (process.env.KALSHI_BASE_URL || "https://api.elections.kalshi.com/trade-api/v2").replace(/\/$/, ""),
    kalshiSeries: process.env.KALSHI_SERIES_TICKER || "KXBTC15M",
    kalshiKeyId: keyId, kalshiPrivateKey: privateKey,
    kalshiConfigured: !!(keyId && privateKey),
    ingestConfigured: !!(ingestUrl && ingestSecret),
    port: Number(process.env.PORT || 8080),
    batchMs: Math.max(100, Number(process.env.INGEST_BATCH_MS || 500)),
    heartbeatMs: Math.max(5000, Number(process.env.HEARTBEAT_MS || 15000)),
    maxTicks: Math.min(5000, Math.max(50, Number(process.env.MAX_TICKS_PER_BATCH || 1000)))
  };
}
