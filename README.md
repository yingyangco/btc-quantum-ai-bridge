# BTC Quantum AI — market-data bridge

Node 20+ service for Binance BTCUSDT spot trades, klines and depth plus authenticated Kalshi market data. It forwards normalized batches to the Hatchable ingestion endpoint. **This service has no order-placement code.**

## Required Railway variables

- `HATCHABLE_INGEST_URL` — `https://btc-quantum-ai.hatchable.site/api/market/ingest` (project must be publicly reachable; a private Hatchable project sign-in wall blocks Railway)
- `MARKET_INGEST_SECRET` — must exactly match the Hatchable project secret of the same name
- `KALSHI_API_KEY_ID` — Kalshi API key ID with market-data read access
- `KALSHI_PRIVATE_KEY_PEM` — private PEM, stored only as an encrypted Railway variable; use literal `\n` between lines if required by the UI

Optional: `BINANCE_WS_BASE` (defaults to `wss://data-stream.binance.vision/stream`), `BINANCE_REST_BASE` (defaults to `https://data-api.binance.vision`), `KALSHI_WS_URL` (defaults to `wss://external-api-ws.kalshi.com/trade-api/ws/v2`), `KALSHI_BASE_URL`, `KALSHI_SERIES_TICKER` (defaults `KXBTC15M`), `BINANCE_SYMBOL`, `INGEST_BATCH_MS`, `HEARTBEAT_MS`.

Never commit credentials or paste private keys into chat. Keep live order execution disabled.

## Run

`npm install && npm start`

`/health` reports process and feed status. `/ready` returns 503 until Binance is connected and a successful Hatchable ingest has completed. Kalshi feed status is reported separately so a Binance-only partial connection is never represented as full Kalshi readiness.

## Data handling

Binance depth starts streaming before the REST snapshot is taken; buffered updates are reconciled against the snapshot and a sequence gap forces a resync. Candle aggregation marks a bar closed only after the next interval starts. Kalshi prices are normalized to probability dollars (0–1), and orderbook snapshots/deltas support the current `*_dollars_fp` fields as well as the legacy integer-cent shape.
