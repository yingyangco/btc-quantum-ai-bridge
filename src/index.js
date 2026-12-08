import http from "node:http";
import {loadConfig} from "./config.js";
import {state,snapshot} from "./state.js";
import {IngestQueue} from "./ingest.js";
import {TradeAggregator} from "./aggregator.js";
import {BinanceFeed} from "./binance.js";
import {KalshiFeed} from "./kalshi.js";
const c=loadConfig(),q=new IngestQueue(c),a=new TradeAggregator(x=>q.addCandle(x));
const binance=new BinanceFeed(c,q,a),kalshi=new KalshiFeed(c,q);
state.ingest.configured=c.ingestConfigured;state.kalshi.configured=c.kalshiConfigured;
const server=http.createServer((req,res)=>{
  res.setHeader("content-type","application/json");
  if(req.url==="/health"||req.url==="/ready"){
    const s=snapshot(),activeBookAge=s.kalshi.activeMarketBookAt?Date.now()-new Date(s.kalshi.activeMarketBookAt).getTime():Infinity,activeBookReady=!!s.kalshi.activeMarketTicker&&s.kalshi.activeMarketBookTicker===s.kalshi.activeMarketTicker&&activeBookAge>=0&&activeBookAge<15000,ready=s.binance.connected&&s.binance.depthSynced&&s.ingest.configured&&!!s.ingest.lastSuccessAt&&s.kalshi.connected&&activeBookReady&&s.kalshi.bookRecoveryStatus!=="RECOVERING"&&s.kalshi.bookRecoveryStatus!=="FAILED";
    res.statusCode=req.url==="/ready"&&!ready?503:200;
    res.end(JSON.stringify({ok:req.url==="/health"||ready,ready,service:"btc-quantum-ai-bridge",uptime_seconds:Math.floor(process.uptime()),...s}));return;
  }
  res.statusCode=404;res.end(JSON.stringify({error:"not_found"}));
});
server.listen(c.port,()=>{
  console.log("Bridge health server listening on "+c.port);
  console.log(JSON.stringify({event:"bridge_config",ingest_configured:c.ingestConfigured,kalshi_configured:c.kalshiConfigured,heartbeat_ms:c.heartbeatMs,batch_ms:c.batchMs}));
});
q.start();
let heartbeatBusy=false;
async function sendHeartbeat(){
  if(heartbeatBusy)return;heartbeatBusy=true;
  try{
    await q.heartbeat();
    state.ingest.lastHeartbeatAt=new Date().toISOString();state.ingest.lastError=null;
    console.log(JSON.stringify({event:"heartbeat_ok",at:state.ingest.lastHeartbeatAt}));
  }catch(e){
    state.ingest.lastError=e.message;state.ingest.failedBatches++;
    console.error(JSON.stringify({event:"heartbeat_failed",message:e.message}));
  }finally{heartbeatBusy=false;}
}
sendHeartbeat();
const heartbeat=setInterval(sendHeartbeat,c.heartbeatMs);heartbeat.unref?.();
async function main(){
  try{await binance.bootstrapCandles();}catch(e){state.binance.error=e.message;console.error("Binance candle bootstrap failed:",e.message);}
  binance.run().catch(e=>{state.binance.error=e.message;console.error("Binance feed stopped:",e.message);});
  kalshi.run().catch(e=>{state.kalshi.error=e.message;console.error("Kalshi feed stopped:",e.message);});
}
main();
let shuttingDown=false;
async function shutdown(signal){
  if(shuttingDown)return;shuttingDown=true;console.log("Bridge shutting down:",signal);
  clearInterval(heartbeat);binance.stop();kalshi.stop();
  try{await q.flush();}catch(e){console.error("Final ingest flush failed:",e.message);}
  server.close(()=>process.exit(0));setTimeout(()=>process.exit(1),8000).unref();
}
process.once("SIGTERM",()=>shutdown("SIGTERM"));
process.once("SIGINT",()=>shutdown("SIGINT"));
