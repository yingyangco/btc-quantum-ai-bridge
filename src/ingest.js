import {state} from "./state.js";
export class IngestQueue {
  constructor(config){this.c=config;this.candles=new Map();this.ticks=[];this.books=[];this.depthEvents=[];this.timer=null;this.running=false;this.lastBookFlushAt=0;this.retryAfter=0;this.failureStreak=0;}
  start(){if(!this.timer)this.timer=setInterval(()=>this.flush().catch(()=>{}),this.c.batchMs);}
  addCandle(c){const k=[c.source,c.symbol,c.timeframe,c.open_ts].join(":");this.candles.set(k,c);state.counters.candles++;}
  addTick(t){this.ticks.push(t);if(this.ticks.length>this.c.maxTicks*10)this.ticks.splice(0,this.ticks.length-this.c.maxTicks*10);}
  addDepthEvent(e){this.depthEvents.push(e);if(this.depthEvents.length>20000)this.depthEvents.splice(0,this.depthEvents.length-15000);}
  addOrderbook(b){const k=[b.source,b.market_ticker].join(":");const i=this.books.findIndex(x=>[x.source,x.market_ticker].join(":")===k);if(i>=0)this.books[i]=b;else this.books.push(b);if(this.books.length>100)this.books.shift();}
  async post(body){
    if(!this.c.ingestConfigured)throw new Error("Hatchable ingest is not configured: set HATCHABLE_INGEST_URL and MARKET_INGEST_SECRET in Railway.");
    const r=await fetch(this.c.ingestUrl,{method:"POST",headers:{"content-type":"application/json","x-ingest-secret":encodeURIComponent(this.c.ingestSecret)},body:JSON.stringify(body),signal:AbortSignal.timeout(12000)});
    if(!r.ok){const detail=(await r.text()).slice(0,240),retryHeader=Number(r.headers.get("retry-after")||0);const e=new Error(`Hatchable ingest HTTP ${r.status}: ${detail}`);e.retryAfterMs=retryHeader>0?retryHeader*1000:0;throw e;}
    return r.json();
  }
  async heartbeat(){await this.post({bridge:{service:"btc-quantum-railway-bridge",at:new Date().toISOString(),binance:state.binance,kalshi:state.kalshi,cfbenchmarks:state.cfbenchmarks,ingest:state.ingest}});}
  async flush(){
    if(this.running||!this.c.ingestConfigured||Date.now()<this.retryAfter)return;
    const candleEntries=[...this.candles.entries()].slice(0,500),candles=candleEntries.map(([,c])=>c),ticks=this.ticks.splice(0,this.c.maxTicks),bookDue=Date.now()-this.lastBookFlushAt>=1000,orderbooks=bookDue?this.books.splice(0):[],depthEvents=this.depthEvents.splice(0,2000);
    if(!candles.length&&!ticks.length&&!orderbooks.length&&!depthEvents.length)return;
    this.running=true;const started=Date.now();
    try{
      await this.post({candles,ticks,orderbooks,depth_events:depthEvents});
      for(const [key] of candleEntries)this.candles.delete(key);
      if(orderbooks.length)this.lastBookFlushAt=Date.now();
      this.failureStreak=0;this.retryAfter=0;state.ingest.lastSuccessAt=new Date().toISOString();state.ingest.lastError=null;state.ingest.batches++;state.ingest.lastLatencyMs=Date.now()-started;state.ingest.depthEventsSent=(state.ingest.depthEventsSent||0)+depthEvents.length;
    }catch(e){
      state.ingest.lastError=e.message;state.ingest.failedBatches++;this.failureStreak++;const backoff=Math.min(30000,1000*Math.pow(2,Math.min(5,this.failureStreak-1)));this.retryAfter=Date.now()+Math.max(backoff,e.retryAfterMs||0)+Math.floor(Math.random()*250);
      this.ticks=[...ticks,...this.ticks].slice(-this.c.maxTicks*10);this.books=[...orderbooks,...this.books].slice(-100);this.depthEvents=[...depthEvents,...this.depthEvents].slice(-20000);
      throw e;
    }finally{this.running=false;}
  }
}