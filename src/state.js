export const state = {
  startedAt: new Date().toISOString(),
  binance: { connected:false, lastMessageAt:null, lastTradeAt:null, lastDepthAt:null, lastCandleAt:null, reconnects:0, depthSynced:false, error:null },
  kalshi: { configured:false, connected:false, lastMessageAt:null, lastTickerAt:null, lastTradeAt:null, lastOrderbookAt:null, reconnects:0, markets:[], activeMarketTicker:null, lastOrderbookTicker:null, activeMarketBookTicker:null, activeMarketBookAt:null, sequenceGaps:0, recoveryAttempts:0, lastRecoveryDurationMs:null, maxRecoveryDurationMs:null, bookRecoveryStatus:"IDLE", bookRecoveryPendingTickers:[], bookRecoveryStartedAt:null, bookRecoveryCompletedAt:null, lastSequenceGapAt:null, lastRecoveryError:null, recoveredSnapshots:0, error:null },
  cfbenchmarks: { configured:false, connected:false, lastMessageAt:null, lastValue:null, lastAverage:null, averageCount:0, lastError:null, source:null, restFallbackAt:null, availableIndices:[] },
  ingest: { configured:false, lastSuccessAt:null, lastError:null, batches:0, failedBatches:0, lastLatencyMs:null },
  counters: { trades:0, candles:0, kalshiEvents:0, orderbooks:0 }
};
export function snapshot(){ return JSON.parse(JSON.stringify(state)); }