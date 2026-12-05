import WebSocket from "ws";
import {createSign,createPrivateKey,sign,constants} from "node:crypto";
import {state} from "./state.js";
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
const num=(v,d=0)=>Number.isFinite(Number(v))?Number(v):d;
const iso=v=>{if(v==null)return new Date().toISOString();const n=Number(v);if(Number.isFinite(n)&&n>0)return new Date(n<1e12?n*1000:n).toISOString();const d=new Date(v);return Number.isNaN(d.getTime())?new Date().toISOString():d.toISOString();};
const prob=v=>{const n=num(v);return n>1?n/100:n;};
function signRequest(pem,ts){
  const key=createPrivateKey(pem);
  const message=Buffer.from(ts+"GET/trade-api/ws/v2","utf8");
  if(key.asymmetricKeyType==="ed25519"||key.asymmetricKeyType==="ed448"){
    return sign(null,message,key).toString("base64");
  }
  if(key.asymmetricKeyType==="rsa"||key.asymmetricKeyType==="rsa-pss"){
    const s=createSign("sha256");s.update(message);s.end();
    return s.sign({key,padding:constants.RSA_PKCS1_PSS_PADDING,saltLength:constants.RSA_PSS_SALTLEN_DIGEST},"base64");
  }
  throw new Error("Unsupported Kalshi private key type: "+String(key.asymmetricKeyType||"unknown"));
}
export class KalshiFeed{
  constructor(c,q){this.c=c;this.q=q;this.ws=null;this.books=new Map();this.stopping=false;this.seq=new Map();this.id=1;this.subscribedBooks=new Set();}
  authHeaders(){const ts=Date.now().toString();return {"KALSHI-ACCESS-KEY":this.c.kalshiKeyId,"KALSHI-ACCESS-TIMESTAMP":ts,"KALSHI-ACCESS-SIGNATURE":signRequest(this.c.kalshiPrivateKey,ts)};}
  async discoverMarkets(){const u=this.c.kalshiBase+"/markets?series_ticker="+encodeURIComponent(this.c.kalshiSeries)+"&status=open&limit=100";const r=await fetch(u);if(!r.ok)throw new Error("Kalshi discovery HTTP "+r.status);const d=await r.json();return(d.markets||[]).map(x=>x.ticker).filter(Boolean);}
  subscribeMarketData(markets){
    const fresh=markets.filter(x=>x.startsWith(this.c.kalshiSeries+"-")&&!this.subscribedMarketData?.has(x));
    if(!fresh.length||!this.ws||this.ws.readyState!==WebSocket.OPEN)return;
    this.subscribedMarketData ||= new Set();
    fresh.forEach(x=>this.subscribedMarketData.add(x));
    this.ws.send(JSON.stringify({id:this.id++,cmd:"subscribe",params:{channels:["ticker","trade"],market_tickers:fresh}}));
  }
  subscribeBooks(markets){
    const fresh=markets.filter(x=>x.startsWith(this.c.kalshiSeries+"-")&&!this.subscribedBooks.has(x));if(!fresh.length||!this.ws||this.ws.readyState!==WebSocket.OPEN)return;
    fresh.forEach(x=>this.subscribedBooks.add(x));
    this.ws.send(JSON.stringify({id:this.id++,cmd:"subscribe",params:{channels:["orderbook_delta"],market_tickers:fresh}}));
  }
  async run(){
    state.kalshi.configured=this.c.kalshiConfigured;
    if(!this.c.kalshiConfigured){state.kalshi.error="Kalshi feed not configured; add API key ID and PEM in Railway variables.";return;}
    let delay=1000;
    while(!this.stopping){
      try{const markets=await this.discoverMarkets();state.kalshi.markets=markets;await this.connectOnce(markets);delay=1000;}
      catch(e){state.kalshi.error=e.message;}
      if(!this.stopping){state.kalshi.reconnects++;await sleep(delay);delay=Math.min(delay*2,30000);}
    }
  }
  connectOnce(markets){
    return new Promise((resolve,reject)=>{
      this.ws=new WebSocket(this.c.kalshiWs,{headers:this.authHeaders()});let opened=false;
      this.ws.on("open",()=>{
        opened=true;state.kalshi.connected=true;state.kalshi.error=null;this.subscribedBooks.clear();this.subscribedMarketData=new Set();
        this.ws.send(JSON.stringify({id:this.id++,cmd:"subscribe",params:{channels:["market_lifecycle_v2"]}}));
        this.ws.send(JSON.stringify({id:this.id++,cmd:"subscribe",params:{channels:["cfbenchmarks_value"],index_ids:["BRTI"]}}));
        state.cfbenchmarks.configured=true;
        this.subscribeMarketData(markets);
        this.subscribeBooks(markets);
      });
      this.ws.on("message",raw=>{
        try{
          const m=JSON.parse(raw.toString()),type=m.type||m.msg?.type||m.channel,d=m.msg||m.data||m;
          state.kalshi.lastMessageAt=new Date().toISOString();state.counters.kalshiEvents++;
          if(type==="cfbenchmarks_value"){
            const indexId=d.index_id||d.indexId;
            if(indexId==="BRTI"){
              let raw={};try{raw=typeof d.data==="string"?JSON.parse(d.data):d.data||{};}catch{}
              const value=num(d.value??raw.value_usd??raw.value??raw.price??raw.index_value);
              const avg=d.avg_60s_data||{},closeAvg=d.last_60s_windowed_average_15min||null;
              const sourceMs=num(d.ts_ms??d.source_ts_ms??raw.source_ts_ms??raw.timestamp_ms??raw.ts_ms??d.received_at,Date.now());
              if(value>0){
                const receivedAt=new Date(num(d.received_at,Date.now())).toISOString();
                state.cfbenchmarks.connected=true;state.cfbenchmarks.lastMessageAt=receivedAt;state.cfbenchmarks.lastValue=value;state.cfbenchmarks.lastAverage=num(avg.value,null);state.cfbenchmarks.averageCount=num(avg.window_size,0);state.cfbenchmarks.lastError=null;
                this.q.addTick({source:"kalshi_cf",symbol:"BTC-BRTI",price:value,size:0,side:"index",event_ts:iso(sourceMs),payload:{index_id:"BRTI",avg_60s:num(avg.value,null),avg_60s_count:num(avg.window_size,0),avg_60s_start_ms:num(avg.window_start_ts_ms,null),avg_60s_end_exclusive_ms:num(avg.window_end_ts_exclusive,null),close_avg_60s:closeAvg?num(closeAvg.value,null):null,close_avg_count:closeAvg?num(closeAvg.window_size,0):null,received_at:receivedAt,raw}});
              }
            }
          }else if(type==="ticker"){
            const t=d.market_ticker;if(!t)return;state.kalshi.lastTickerAt=new Date().toISOString();
            const px=prob(d.price_dollars??d.last_price_dollars??d.yes_bid_dollars??d.price??d.yes_bid);
            if(px>0)this.q.addTick({source:"kalshi",symbol:t,price:px,size:num(d.volume_fp??d.volume),side:"ticker",event_ts:iso(d.ts_ms??d.timestamp),payload:d});
          }else if(type==="trade"){
            const t=d.market_ticker;if(!t)return;state.kalshi.lastTradeAt=new Date().toISOString();
            const px=prob(d.yes_price_dollars??d.yes_price);if(px>0)this.q.addTick({source:"kalshi",symbol:t,price:px,size:num(d.count_fp??d.count),side:d.taker_outcome_side||d.taker_side||"unknown",event_ts:iso(d.ts_ms??d.created_time),payload:d});
          }else if(type==="orderbook_snapshot"||type==="orderbook_delta")this.handleBook(type,d,m.seq??d.seq);
          else if(type==="market_lifecycle_v2"){
            const t=d.market_ticker,evt=d.event_type||d.status;
            if(t&&t.startsWith(this.c.kalshiSeries+"-")&&(evt==="created"||evt==="activated"||evt==="open")){if(!state.kalshi.markets.includes(t))state.kalshi.markets.push(t);this.subscribeMarketData([t]);this.subscribeBooks([t]);}
          }
        }catch(e){state.kalshi.error="message parse: "+e.message;}
      });
      this.ws.on("error",e=>{state.kalshi.error=e.message;});
      this.ws.on("close",()=>{state.kalshi.connected=false;state.cfbenchmarks.connected=false;this.books.clear();this.subscribedBooks.clear();resolve();});
      this.ws.on("unexpected-response",(_req,res)=>reject(new Error("Kalshi WS HTTP "+res.statusCode)));
    });
  }
  handleBook(type,d,seq){
    const t=d.market_ticker;if(!t)return;let b=this.books.get(t);
    if(type==="orderbook_snapshot"||!b){
      b={yes:new Map(),no:new Map(),seq:seq??null};this.books.set(t,b);
      for(const [p,q] of d.yes_dollars_fp||d.yes||[])b.yes.set(prob(p),num(q));
      for(const [p,q] of d.no_dollars_fp||d.no||[])b.no.set(prob(p),num(q));
    }else{
      if(seq!=null&&b.seq!=null&&seq!==b.seq+1){state.kalshi.sequenceGaps++;this.books.delete(t);return;}
      const side=String(d.side||"").toLowerCase(),map=side==="yes"?b.yes:b.no;
      const price=prob(d.price_dollars??d.price),delta=num(d.delta_fp??d.delta??d.quantity),next=(map.get(price)||0)+delta;
      if(next<=0)map.delete(price);else map.set(price,next);if(seq!=null)b.seq=seq;
    }
    const bids=[...b.yes].map(([price,size])=>({price,size})).sort((a,c)=>c.price-a.price);
    const asks=[...b.no].map(([price,size])=>({price:1-price,size})).sort((a,c)=>a.price-c.price);
    this.q.addOrderbook({source:"kalshi",market_ticker:t,event_ts:new Date().toISOString(),bids:bids.slice(0,30),asks:asks.slice(0,30),sequence:b.seq});
    state.kalshi.lastOrderbookAt=new Date().toISOString();state.counters.orderbooks++;
  }
  stop(){this.stopping=true;this.ws?.close();}
}
