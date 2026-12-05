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
    const s=snapshot(),ready=s.binance.connected&&s.binance.depthSynced&&s.ingest.configured&&!!s.ingest.lastSuccessAt&&s.kalshi.connected;
    res.statusCode=req.url==="/ready"&&!ready?503:200;
    res.end(JSON.stringify({ok:req.url==="/health"||ready,ready,service:"btc-quantum-ai-bridge",uptime_seconds:Math.floor(process.uptime()),...s}));return;
  }
  res.statusCode=404;res.end(JSON.stringify({error:"not_found"}));
});
server.listen(c.port,()=>console.log("Bridge health server listening on "+c.port));
q.start();
const heartbeat=setInterval(()=>q.heartbeat().catch(e=>{state.ingest.lastError=e.message;state.ingest.failedBatches++;}),c.heartbeatMs);
async function main(){
  try{await binance.bootstrapCandles();}catch(e){state.binance.error=e.message;}
  binance.run().catch(e=>{state.binance.error=e.message;});
  kalshi.run().catch(e=>{state.kalshi.error=e.message;});
}
main();
async function shutdown(){clearInterval(heartbeat);binance.stop();kalshi.stop();try{await q.flush();}catch{}server.close(()=>process.exit(0));setTimeout(()=>process.exit(1),8000).unref();}
process.on("SIGTERM",shutdown);process.on("SIGINT",shutdown);
