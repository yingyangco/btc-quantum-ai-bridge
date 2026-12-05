import {state} from "./state.js";
export class IngestQueue {
  constructor(config){this.c=config;this.candles=new Map();this.ticks=[];this.books=[];this.timer=null;this.running=false;}
  start(){if(!this.timer)this.timer=setInterval(()=>this.flush().catch(()=>{}),this.c.batchMs);}
  addCandle(c){const k=[c.source,c.symbol,c.timeframe,c.open_ts].join(":");this.candles.set(k,c);state.counters.candles++;}
  addTick(t){this.ticks.push(t);if(this.ticks.length>this.c.maxTicks*10)this.ticks.splice(0,this.ticks.length-this.c.maxTicks*10);}
  addOrderbook(b){this.books.push(b);if(this.books.length>100)this.books.shift();}
  async post(body){
    if(!this.c.ingestConfigured)throw new Error("Hatchable ingest is not configured: set HATCHABLE_INGEST_URL and MARKET_INGEST_SECRET in Railway.");
    const r=await fetch(this.c.ingestUrl,{method:"POST",headers:{"content-type":"application/json","x-ingest-secret":encodeURIComponent(this.c.ingestSecret)},body:JSON.stringify(body),signal:AbortSignal.timeout(12000)});
    if(!r.ok)throw new Error(`Hatchable ingest HTTP ${r.status}: ${(await r.text()).slice(0,240)}`);
    return r.json();
  }
  async heartbeat(){
    await this.post({bridge:{service:"btc-quantum-railway-bridge",at:new Date().toISOString(),binance:state.binance,kalshi:state.kalshi,ingest:state.ingest}});
  }
  async flush(){
    if(this.running||!this.c.ingestConfigured)return;
    const candles=[...this.candles.values()],ticks=this.ticks.splice(0,this.c.maxTicks),orderbooks=this.books.splice(0);
    if(!candles.length&&!ticks.length&&!orderbooks.length)return;
    this.candles.clear();this.running=true;const started=Date.now();
    try{
      await this.post({candles,ticks,orderbooks});
      state.ingest.lastSuccessAt=new Date().toISOString();state.ingest.lastError=null;state.ingest.batches++;state.ingest.lastLatencyMs=Date.now()-started;
    }catch(e){
      state.ingest.lastError=e.message;state.ingest.failedBatches++;
      for(const c of candles)this.candles.set([c.source,c.symbol,c.timeframe,c.open_ts].join(":"),c);
      this.ticks=[...ticks,...this.ticks].slice(-this.c.maxTicks*10);this.books=[...orderbooks,...this.books].slice(-100);
      throw e;
    }finally{this.running=false;}
  }
}
