import WebSocket from "ws";
import {state} from "./state.js";
import {TIMEFRAMES} from "./aggregator.js";
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
export class BinanceFeed {
  constructor(c,q,a){this.c=c;this.q=q;this.a=a;this.ws=null;this.depth=new Map();this.lastUpdateId=0;this.buffer=[];this.stopping=false;this.syncing=false;}
  async bootstrapCandles(){
    const r=await fetch(`${this.c.binanceRest}/api/v3/klines?symbol=${this.c.symbol}&interval=1m&limit=1000`);
    if(!r.ok)throw new Error(`Binance candles HTTP ${r.status}`);
    const rows=await r.json();
    for(const x of rows)this.q.addCandle({source:"binance_bootstrap",symbol:this.c.symbol,timeframe:"1m",open_ts:new Date(x[0]).toISOString(),close_ts:new Date(x[6]).toISOString(),open:+x[1],high:+x[2],low:+x[3],close:+x[4],volume:+x[5],quote_volume:+x[7],trades:+x[8],is_closed:x[6]<Date.now()});
    this.a.seedFromOneMinute(rows);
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
      if(i<0){
        // Keep the snapshot update ID. The first post-snapshot diff may arrive
        // after the REST response; the message handler will validate continuity.
        state.binance.depthSynced=false;
        this.buffer=[];
        return;
      }
      const pending=this.buffer.splice(i);
      state.binance.depthSynced=true;
      for(const ev of pending){
        if(ev.u<=this.lastUpdateId)continue;
        if(ev.U>this.lastUpdateId+1){state.binance.depthSynced=false;this.buffer=[];return;}
        this.applyDepth(ev);
      }
      this.publishDepth();
    }catch(e){state.binance.error=e.message;state.binance.depthSynced=false;}
    finally{this.syncing=false;}
  }
  setLevel(side,p,q){const k=side+":"+p;if(+q===0)this.depth.delete(k);else this.depth.set(k,+q);}
  applyDepth(ev){
    if(ev.u<=this.lastUpdateId)return;
    if(ev.U>this.lastUpdateId+1){state.binance.depthSynced=false;this.buffer=[];this.syncDepth();return;}
    for(const [p,q] of ev.b||[])this.setLevel("b",p,q);
    for(const [p,q] of ev.a||[])this.setLevel("a",p,q);
    this.lastUpdateId=ev.u;state.binance.lastDepthAt=new Date().toISOString();
  }
  publishDepth(){
    const bids=[],asks=[];
    for(const [k,size] of this.depth){const [side,p]=k.split(":");(side==="b"?bids:asks).push({price:+p,size});}
    bids.sort((a,b)=>b.price-a.price);asks.sort((a,b)=>a.price-b.price);
    this.q.addOrderbook({source:"binance",market_ticker:this.c.symbol,event_ts:new Date().toISOString(),bids:bids.slice(0,20),asks:asks.slice(0,20),sequence:this.lastUpdateId});
  }
  async run(){
    let delay=1000;
    while(!this.stopping){
      try{await this.connectOnce();delay=1000;}catch(e){state.binance.error=e.message;}
      if(!this.stopping){state.binance.reconnects++;await sleep(delay);delay=Math.min(delay*2,30000);}
    }
  }
  connectOnce(){
    return new Promise((resolve,reject)=>{
      const s=this.c.symbol.toLowerCase(),streams=[s+"@trade",s+"@depth@100ms",...Object.keys(TIMEFRAMES).map(tf=>s+"@kline_"+tf)];
      this.ws=new WebSocket(this.c.binanceWs+"?streams="+streams.join("/"));let opened=false;
      this.ws.on("open",()=>{opened=true;state.binance.connected=true;state.binance.error=null;this.buffer=[];this.syncDepth();});
      this.ws.on("message",raw=>{
        try{
          const d=JSON.parse(raw.toString()).data;if(!d)return;state.binance.lastMessageAt=new Date().toISOString();
          if(d.e==="trade"){
            const ts=d.T,price=+d.p,qty=+d.q,maker=!!d.m;
            this.q.addTick({source:"binance",symbol:this.c.symbol,price,size:qty,side:maker?"sell":"buy",event_ts:new Date(ts).toISOString(),payload:{trade_id:d.t}});
            state.binance.lastTradeAt=new Date().toISOString();state.counters.trades++;this.a.addTrade(price,qty,ts,maker);
          }else if(d.e==="depthUpdate"){
            this.buffer.push(d);if(this.buffer.length>10000)this.buffer=this.buffer.slice(-2000);
            if(state.binance.depthSynced){
              this.applyDepth(d);
              if(state.binance.depthSynced)this.publishDepth();
            }else if(this.lastUpdateId>0){
              // After the REST snapshot, wait for the first contiguous diff.
              if(d.u<=this.lastUpdateId)return;
              if(d.U<=this.lastUpdateId+1&&d.u>=this.lastUpdateId+1){
                state.binance.depthSynced=true;
                this.applyDepth(d);
                if(state.binance.depthSynced)this.publishDepth();
              }else if(!this.syncing){
                this.lastUpdateId=0;
                this.syncDepth();
              }
            }else if(!this.syncing)this.syncDepth();
          }else if(d.e==="kline"&&d.k){
            const k=d.k;this.q.addCandle({source:"binance",symbol:this.c.symbol,timeframe:k.i,open_ts:new Date(k.t).toISOString(),close_ts:new Date(k.T).toISOString(),open:+k.o,high:+k.h,low:+k.l,close:+k.c,volume:+k.v,quote_volume:+k.q,trades:+k.n,is_closed:!!k.x});
          }
        }catch(e){state.binance.error="message parse: "+e.message;}
      });
      this.ws.on("error",e=>{state.binance.error=e.message;});
      this.ws.on("close",()=>{state.binance.connected=false;state.binance.depthSynced=false;this.lastUpdateId=0;opened?resolve():reject(new Error("Binance socket closed before open"));});
      this.ws.on("unexpected-response",(_req,res)=>reject(new Error("Binance WS HTTP "+res.statusCode)));
    });
  }
  stop(){this.stopping=true;this.ws?.close();}
}
