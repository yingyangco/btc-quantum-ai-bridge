import WebSocket from "ws";
import {state} from "./state.js";
import {TIMEFRAMES} from "./aggregator.js";
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
export class BinanceFeed {
  constructor(c,q,a){this.c=c;this.q=q;this.a=a;this.ws=null;this.depth=new Map();this.lastUpdateId=0;this.buffer=[];this.stopping=false;this.syncing=false;this.lastSocketMessageAt=0;this.watchdog=null;}
  async bootstrapCandles(){
    for(const tf of Object.keys(TIMEFRAMES)){
      const r=await fetch(`${this.c.binanceRest}/api/v3/klines?symbol=${this.c.symbol}&interval=${tf}&limit=1000`);
      if(!r.ok)throw new Error(`Binance ${tf} candle bootstrap HTTP ${r.status}`);
      const rows=await r.json();
      for(const x of rows)this.q.addCandle({source:"binance_bootstrap",symbol:this.c.symbol,timeframe:tf,open_ts:new Date(x[0]).toISOString(),close_ts:new Date(x[6]).toISOString(),open:+x[1],high:+x[2],low:+x[3],close:+x[4],volume:+x[5],quote_volume:+x[7],trades:+x[8],is_closed:x[6]<Date.now()});
      if(tf==="1m")this.a.seedFromOneMinute(rows);
    }
  }
  async syncDepth(){
    if(this.syncing||this.stopping)return;this.syncing=true;
    try{
      const r=await fetch(`${this.c.binanceRest}/api/v3/depth?symbol=${this.c.symbol}&limit=${this.c.depthLimit}`);
      if(!r.ok)throw new Error(`Binance depth snapshot HTTP ${r.status}`);
      const snap=await r.json();this.lastUpdateId=snap.lastUpdateId;this.depth.clear();
      for(const [p,q] of snap.bids)this.setLevel("b",p,q);
      for(const [p,q] of snap.asks)this.setLevel("a",p,q);
      this.buffer=this.buffer.filter(e=>e.u>this.lastUpdateId);
      const i=this.buffer.findIndex(e=>e.U<=this.lastUpdateId+1&&e.u>=this.lastUpdateId+1);
      if(i<0){state.binance.depthSynced=false;this.buffer=[];return;}
      const pending=this.buffer.splice(i);state.binance.depthSynced=true;
      for(const ev of pending){if(ev.u<=this.lastUpdateId)continue;if(ev.U>this.lastUpdateId+1){state.binance.depthSynced=false;this.buffer=[];return;}this.applyDepth(ev);}
      this.publishDepth();
    }catch(e){state.binance.error=e.message;state.binance.depthSynced=false;}
    finally{this.syncing=false;}
  }
  setLevel(side,p,q){const k=side+":"+p;if(+q===0)this.depth.delete(k);else this.depth.set(k,+q);}
  best(side){
    const levels=[];
    for(const [key,size] of this.depth){const [s,p]=key.split(":");if(s===side&&size>0)levels.push({price:Number(p),size});}
    levels.sort((a,b)=>side==="b"?b.price-a.price:a.price-b.price);
    return levels[0]||null;
  }
  applyDepth(ev){
    if(ev.u<=this.lastUpdateId)return;
    if(ev.U>this.lastUpdateId+1){state.binance.depthSynced=false;this.buffer=[];this.syncDepth();return;}
    const oldBid=this.best("b"),oldAsk=this.best("a");
    for(const [p,q] of ev.b||[])this.setLevel("b",p,q);
    for(const [p,q] of ev.a||[])this.setLevel("a",p,q);
    this.lastUpdateId=ev.u;state.binance.lastDepthAt=new Date().toISOString();
    const bid=this.best("b"),ask=this.best("a");
    if(bid&&ask&&bid.price>0&&ask.price>=bid.price){
      let bidFlow=0,askFlow=0;
      if(!oldBid)bidFlow=bid.size;
      else if(bid.price>oldBid.price)bidFlow=bid.size;
      else if(bid.price===oldBid.price)bidFlow=bid.size-oldBid.size;
      else bidFlow=-oldBid.size;
      if(!oldAsk)askFlow=-ask.size;
      else if(ask.price<oldAsk.price)askFlow=-ask.size;
      else if(ask.price===oldAsk.price)askFlow=oldAsk.size-ask.size;
      else askFlow=oldAsk.size;
      const mid=(bid.price+ask.price)/2,spread=ask.price-bid.price;
      this.q.addDepthEvent({source:"binance",symbol:this.c.symbol,event_ts:new Date(Number(ev.E||ev.T||Date.now())).toISOString(),sequence:Number(ev.u),best_bid:bid.price,best_ask:ask.price,bid_size:bid.size,ask_size:ask.size,mid_price:mid,spread,ofi:bidFlow+askFlow,payload:{first_update_id:ev.U,last_update_id:ev.u,bid_ofi:bidFlow,ask_ofi:askFlow}});
    }
  }
  publishDepth(){
    const bids=[],asks=[];for(const [k,size] of this.depth){const [side,p]=k.split(":");(side==="b"?bids:asks).push({price:+p,size});}
    bids.sort((a,b)=>b.price-a.price);asks.sort((a,b)=>a.price-b.price);
    this.q.addOrderbook({source:"binance",market_ticker:this.c.symbol,event_ts:new Date().toISOString(),bids:bids.slice(0,20),asks:asks.slice(0,20),sequence:this.lastUpdateId});
  }
  async run(){let delay=1000;while(!this.stopping){try{await this.connectOnce();delay=1000;}catch(e){state.binance.error=e.message;}if(!this.stopping){state.binance.reconnects++;await sleep(delay);delay=Math.min(delay*2,30000);}}}
  connectOnce(){
    return new Promise((resolve,reject)=>{
      const s=this.c.symbol.toLowerCase(),streams=[s+"@trade",s+"@depth@100ms",...Object.keys(TIMEFRAMES).map(tf=>s+"@kline_"+tf)];
      this.ws=new WebSocket(this.c.binanceWs+"?streams="+streams.join("/"));let opened=false;
      this.ws.on("open",()=>{opened=true;state.binance.connected=true;state.binance.error=null;this.buffer=[];this.lastSocketMessageAt=Date.now();this.watchdog=setInterval(()=>{if(this.ws?.readyState!==WebSocket.OPEN)return;const age=Date.now()-this.lastSocketMessageAt;if(age>15000){state.binance.error="Binance WebSocket has been silent for "+age+" ms; reconnecting to restore live trades.";console.warn(JSON.stringify({event:"binance_ws_silence_reconnect",age_ms:age}));this.ws.close();}},5000);this.watchdog.unref?.();this.syncDepth();});
      this.ws.on("message",raw=>{
        try{
          const d=JSON.parse(raw.toString()).data;if(!d)return;this.lastSocketMessageAt=Date.now();state.binance.lastMessageAt=new Date().toISOString();
          if(d.e==="trade"){const ts=d.T,receivedAt=Date.now(),price=+d.p,qty=+d.q,maker=!!d.m;this.q.addTick({source:"binance",symbol:this.c.symbol,price,size:qty,side:maker?"sell":"buy",event_ts:new Date(ts).toISOString(),payload:{trade_id:d.t,received_at:new Date(receivedAt).toISOString(),transport_latency_ms:receivedAt-ts}});state.binance.lastTradeAt=new Date().toISOString();state.counters.trades++;this.a.addTrade(price,qty,ts,maker);}
          else if(d.e==="depthUpdate"){this.buffer.push(d);if(this.buffer.length>10000)this.buffer=this.buffer.slice(-2000);if(state.binance.depthSynced){this.applyDepth(d);if(state.binance.depthSynced)this.publishDepth();}else if(this.lastUpdateId>0){if(d.u<=this.lastUpdateId)return;if(d.U<=this.lastUpdateId+1&&d.u>=this.lastUpdateId+1){state.binance.depthSynced=true;this.applyDepth(d);if(state.binance.depthSynced)this.publishDepth();}else if(!this.syncing){this.lastUpdateId=0;this.syncDepth();}}else if(!this.syncing)this.syncDepth();}
          else if(d.e==="kline"&&d.k){const k=d.k;this.q.addCandle({source:"binance",symbol:this.c.symbol,timeframe:k.i,open_ts:new Date(k.t).toISOString(),close_ts:new Date(k.T).toISOString(),open:+k.o,high:+k.h,low:+k.l,close:+k.c,volume:+k.v,quote_volume:+k.q,trades:+k.n,is_closed:!!k.x});state.binance.lastCandleAt=new Date().toISOString();}
        }catch(e){state.binance.error="message parse: "+e.message;}
      });
      this.ws.on("error",e=>{state.binance.error=e.message;});
      this.ws.on("close",()=>{if(this.watchdog)clearInterval(this.watchdog);this.watchdog=null;state.binance.connected=false;state.binance.depthSynced=false;this.lastUpdateId=0;if(opened&&!this.stopping)reject(new Error("Binance WebSocket closed; reconnect with backoff"));else if(!opened)reject(new Error("Binance socket closed before open"));else resolve();});
      this.ws.on("unexpected-response",(_req,res)=>reject(new Error("Binance WS HTTP "+res.statusCode)));
    });
  }
  stop(){this.stopping=true;this.ws?.close();}
}