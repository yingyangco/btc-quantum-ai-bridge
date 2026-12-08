import WebSocket from "ws";
import {createSign,createPrivateKey,sign,constants} from "node:crypto";
import {state} from "./state.js";
const sleep=ms=>new Promise(r=>setTimeout(r,ms));
const num=(v,d=0)=>Number.isFinite(Number(v))?Number(v):d;
const iso=v=>{if(v==null)return new Date().toISOString();const n=Number(v);if(Number.isFinite(n)&&n>0)return new Date(n<1e12?n*1000:n).toISOString();const d=new Date(v);return Number.isNaN(d.getTime())?new Date().toISOString():d.toISOString();};
const prob=v=>{const n=num(v);return n>1?n/100:n;};
function signRequest(pem,ts,path="/trade-api/ws/v2"){
  const key=createPrivateKey(pem);
  const message=Buffer.from(ts+"GET"+path,"utf8");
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
  constructor(c,q){this.c=c;this.q=q;this.ws=null;this.books=new Map();this.stopping=false;this.resyncing=new Set();this.resyncMarkets=new Map();this.resyncTimers=new Map();this.recoveryMaxSeq=new Map();this.recoveryStates=new Map();this.seq=new Map();this.id=1;this.subscribedBooks=new Set();this.subscriptionMarkets=new Map();this.pendingBookSubscriptions=new Map();this.lastCfRestPollAt=0;this.cfRestBusy=false;this.cfWatchdog=null;}
  authHeaders(path="/trade-api/ws/v2"){const ts=Date.now().toString();return {"KALSHI-ACCESS-KEY":this.c.kalshiKeyId,"KALSHI-ACCESS-TIMESTAMP":ts,"KALSHI-ACCESS-SIGNATURE":signRequest(this.c.kalshiPrivateKey,ts,path)};}
  async discoverMarkets(){const u=this.c.kalshiBase+"/markets?series_ticker="+encodeURIComponent(this.c.kalshiSeries)+"&status=open&limit=100";const r=await fetch(u);if(!r.ok)throw new Error("Kalshi discovery HTTP "+r.status);const d=await r.json(),all=d.markets||[],now=Date.now();const active=all.filter(x=>x.status==="active"&&new Date(x.close_time).getTime()>now).sort((a,b)=>new Date(a.close_time)-new Date(b.close_time))[0];const nextActive=active?.ticker||null;if(state.kalshi.activeMarketTicker!==nextActive){state.kalshi.activeMarketBookAt=null;state.kalshi.activeMarketBookTicker=null;}state.kalshi.activeMarketTicker=nextActive;return all.map(x=>x.ticker).filter(Boolean);}
  async reconcileMarkets(){const markets=await this.discoverMarkets();state.kalshi.markets=markets;if(!this.ws||this.ws.readyState!==WebSocket.OPEN)return;const current=new Set(markets),stale=[...this.subscribedBooks].filter(t=>!current.has(t));if(stale.length){this.ws.send(JSON.stringify({id:this.id++,cmd:"unsubscribe",params:{channels:["ticker","trade"],market_tickers:stale}}));this.ws.send(JSON.stringify({id:this.id++,cmd:"unsubscribe",params:{channels:["orderbook_delta"],market_tickers:stale}}));for(const t of stale){this.subscribedBooks.delete(t);this.subscribedMarketData?.delete(t);this.books.delete(t);}}this.subscribeMarketData(markets);this.subscribeBooks(markets);}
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
    const requestId=this.id++;this.pendingBookSubscriptions.set(requestId,new Set(fresh));
    this.ws.send(JSON.stringify({id:requestId,cmd:"subscribe",params:{channels:["orderbook_delta"],market_tickers:fresh}}));
  }
  recordCfBenchmark({value,sourceMs,receivedAt,avg60,count,avgStart,avgEnd,closeAvg,closeCount,raw,source="kalshi_cf"}){
    if(!(value>0)||!Number.isFinite(sourceMs))return;
    const receivedIso=new Date(receivedAt||Date.now()).toISOString();
    state.cfbenchmarks.connected=true;
    state.cfbenchmarks.lastMessageAt=receivedIso;
    state.cfbenchmarks.lastValue=value;
    state.cfbenchmarks.lastAverage=avg60;
    state.cfbenchmarks.averageCount=count||0;
    state.cfbenchmarks.lastError=null;
    state.cfbenchmarks.source=source;
    this.q.addTick({source:"kalshi_cf",symbol:"BTC-BRTI",price:value,size:0,side:"index",event_ts:new Date(sourceMs).toISOString(),payload:{transport_source:source,index_id:"BRTI",avg_60s:avg60,avg_60s_count:count||0,avg_60s_start_ms:avgStart??null,avg_60s_end_exclusive_ms:avgEnd??null,close_avg_60s:closeAvg??null,close_avg_count:closeCount??null,received_at:receivedIso,transport_latency_ms:receivedAt-sourceMs,raw}});
  }
  async pollCfRest(){
    if(this.cfRestBusy||!this.c.kalshiConfigured)return;
    const now=Date.now(),last=Date.parse(state.cfbenchmarks.lastMessageAt||"");
    if(Number.isFinite(last)&&now-last<5000)return;
    if(now-this.lastCfRestPollAt<5000)return;
    this.cfRestBusy=true;
    this.lastCfRestPollAt=now;
    try{
      const path="/trade-api/v2/cfbenchmarks/values";
      const url=this.c.kalshiBase+"/cfbenchmarks/values?id=BRTI";
      const r=await fetch(url,{headers:{...this.authHeaders(path),accept:"application/json"},signal:AbortSignal.timeout(8000)});
      if(!r.ok)throw new Error("Kalshi CF REST fallback HTTP "+r.status);
      const body=await r.json(),root=body.data||body,payload=root.payload;
      if(root.error)throw new Error("CF REST fallback: "+root.error);
      const points=Array.isArray(payload)?payload:(Array.isArray(payload?.values)?payload.values:[]);
      const valid=points.map(x=>({time:Number.isFinite(Number(x.time))?Number(x.time):Date.parse(x.time),value:Number(x.value)})).map(x=>({...x,time:x.time<1e12?x.time*1000:x.time})).filter(x=>Number.isFinite(x.time)&&x.value>0).sort((a,b)=>a.time-b.time);
      const latest=valid.at(-1);
      if(!latest)throw new Error("CF REST fallback returned no BRTI values");
      const prior=valid.filter(x=>x.time>=latest.time-60000&&x.time<latest.time);
      const avg=prior.length?prior.reduce((sum,x)=>sum+x.value,0)/prior.length:latest.value;
      const fresh=Date.now()-latest.time;
      if(fresh>10000||prior.length<45)throw new Error("CF REST fallback data stale or 60-second window under-populated ("+prior.length+"/60)");
      this.recordCfBenchmark({value:latest.value,sourceMs:latest.time,receivedAt:Date.now(),avg60:avg,count:prior.length,avgStart:latest.time-60000,avgEnd:latest.time,raw:{source:"kalshi_cf_rest_fallback",time:latest.time,value:String(latest.value),serverTime:root.serverTime,points:valid.length},source:"kalshi_cf_rest"});
      state.cfbenchmarks.restFallbackAt=new Date().toISOString();
    }catch(e){
      state.cfbenchmarks.lastError=e.message;
    }finally{
      this.cfRestBusy=false;
    }
  }
  async run(){
    state.kalshi.configured=this.c.kalshiConfigured;
    this.cfWatchdog=setInterval(()=>this.pollCfRest().catch(()=>{}),2000);this.cfWatchdog.unref?.();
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
        opened=true;this.resetConnectionState();state.kalshi.connected=true;state.kalshi.error=null;
        this.ws.send(JSON.stringify({id:this.id++,cmd:"subscribe",params:{channels:["market_lifecycle_v2"]}}));
        this.ws.send(JSON.stringify({id:this.id++,cmd:"subscribe",params:{channels:["cfbenchmarks_value"],index_ids:["BRTI"]}}));
        state.cfbenchmarks.configured=true;this.seq.clear();this.books.clear();
        this.subscribeMarketData(markets);
        this.subscribeBooks(markets);
        if(this.marketRefreshTimer)clearInterval(this.marketRefreshTimer);
        this.marketRefreshTimer=setInterval(()=>this.reconcileMarkets().catch(e=>{state.kalshi.error="market reconciliation: "+e.message;}),15000);
        this.marketRefreshTimer.unref?.();
      });
      this.ws.on("message",raw=>{
        try{
          const m=JSON.parse(raw.toString()),type=m.type||m.msg?.type||m.channel,d=m.msg||m.data||m;
          state.kalshi.lastMessageAt=new Date().toISOString();state.counters.kalshiEvents++;
          if(type==="subscribed"&&d.channel==="orderbook_delta"){
            const requestId=Number(m.id),sid=Number(d.sid),markets=this.pendingBookSubscriptions.get(requestId);
            if(Number.isInteger(sid)&&markets){this.subscriptionMarkets.set(sid,new Set(markets));this.pendingBookSubscriptions.delete(requestId);}
          }else if(type==="cfbenchmarks_value"){
            const indexId=d.index_id||d.indexId;
            if(indexId==="BRTI"){
              let raw={};try{raw=typeof d.data==="string"?JSON.parse(d.data):d.data||{};}catch{}
              const value=num(raw.value??raw.value_usd??d.value??d.value_usd??d.price??d.index_value);
              const avg=d.avg_60s_data||{},closeAvg=d.last_60s_windowed_average_15min||null;
              const sourceMs=num(raw.time??d.source_ts_ms??d.ts_ms??d.received_at,Date.now());
              const receivedAt=num(d.received_at,Date.now());
              this.recordCfBenchmark({value,sourceMs,receivedAt,avg60:num(avg.value,null),count:num(avg.window_size,0),avgStart:num(avg.window_start_ts_ms,null),avgEnd:num(avg.window_end_ts_exclusive,null),closeAvg:closeAvg?num(closeAvg.value,null):null,closeCount:closeAvg?num(closeAvg.window_size,0):null,raw});
            }
          }else if(type==="cfbenchmarks_value_indexlist"){
            state.cfbenchmarks.availableIndices=d.index_ids||[];
          }else if(type==="error"){
            const detail=typeof d.msg==="string"?d.msg:(d.msg?.message||d.message||JSON.stringify(d.msg||d));
            const code=d.code??d.msg?.code;
            state.kalshi.error="Kalshi WebSocket error"+(code?" ("+code+")":"")+": "+detail;
            // A rejected snapshot request cannot repair the current subscription.
            // Reconnect immediately rather than waiting for the recovery timer.
            if(this.resyncing.size)this.ws?.close();
          }else if(type==="ticker"){
            const t=d.market_ticker;if(!t)return;state.kalshi.lastTickerAt=new Date().toISOString();
            const px=prob(d.price_dollars??d.last_price_dollars??d.yes_bid_dollars??d.price??d.yes_bid);
            if(px>0)this.q.addTick({source:"kalshi",symbol:t,price:px,size:num(d.volume_fp??d.volume),side:"ticker",event_ts:iso(d.ts_ms??d.timestamp),payload:d});
          }else if(type==="trade"){
            const t=d.market_ticker;if(!t)return;state.kalshi.lastTradeAt=new Date().toISOString();
            const px=prob(d.yes_price_dollars??d.yes_price);if(px>0)this.q.addTick({source:"kalshi",symbol:t,price:px,size:num(d.count_fp??d.count),side:d.taker_outcome_side||d.taker_side||"unknown",event_ts:iso(d.ts_ms??d.created_time),payload:d});
          }else if(type==="orderbook_snapshot"||type==="orderbook_delta"){if(this.checkOrderbookSequence(m))this.handleBook(type,d,m.seq,m.sid);}
          else if(type==="market_lifecycle_v2"){
            const t=d.market_ticker,evt=String(d.event_type||d.status||"").toLowerCase();
            if(t&&t.startsWith(this.c.kalshiSeries+"-")){
              if(evt==="created"||evt==="activated"||evt==="open"){
                if(!state.kalshi.markets.includes(t))state.kalshi.markets.push(t);
                this.subscribeMarketData([t]);this.subscribeBooks([t]);
                // Lifecycle activation can arrive before the next REST reconciliation.
                // Promote immediately only when no contract is currently active.
                if((evt==="activated"||evt==="open")&&!state.kalshi.activeMarketTicker){
                  state.kalshi.activeMarketTicker=t;state.kalshi.activeMarketBookAt=null;state.kalshi.activeMarketBookTicker=null;
                }
              }else if(evt==="deactivated"||evt==="settled"||evt==="closed"){
                if(state.kalshi.activeMarketTicker===t){
                  state.kalshi.activeMarketTicker=null;state.kalshi.activeMarketBookAt=null;state.kalshi.activeMarketBookTicker=null;
                  // Resolve the next active contract immediately instead of waiting
                  // for the regular 15-second discovery interval.
                  const timer=setTimeout(()=>this.reconcileMarkets().catch(e=>{state.kalshi.error="post-rollover discovery: "+e.message;}),500);
                  timer.unref?.();
                }
              }
            }
          }
        }catch(e){state.kalshi.error="message parse: "+e.message;}
      });
      this.ws.on("error",e=>{state.kalshi.error=e.message;});
      this.ws.on("close",()=>{state.kalshi.connected=false;state.cfbenchmarks.connected=false;if(this.marketRefreshTimer)clearInterval(this.marketRefreshTimer);this.marketRefreshTimer=null;state.kalshi.activeMarketBookAt=null;state.kalshi.activeMarketBookTicker=null;this.resetConnectionState(true);resolve();});
      this.ws.on("unexpected-response",(_req,res)=>reject(new Error("Kalshi WS HTTP "+res.statusCode)));
    });
  }
  resetConnectionState(preserveFailure=false){
    const failedStatus=state.kalshi.bookRecoveryStatus==="FAILED"||this.recoveryStates.size>0;
    const failureMessage=state.kalshi.lastRecoveryError||"Kalshi connection closed during snapshot recovery.";
    for(const timer of this.resyncTimers.values())clearTimeout(timer);
    this.resyncTimers.clear();this.resyncing.clear();this.resyncMarkets.clear();
    this.recoveryMaxSeq.clear();this.recoveryStates.clear();this.seq.clear();this.books.clear();
    this.subscribedBooks.clear();this.subscribedMarketData=new Set();this.subscriptionMarkets.clear();this.pendingBookSubscriptions.clear();
    state.kalshi.bookRecoveryStatus=preserveFailure&&failedStatus?"FAILED":"IDLE";state.kalshi.bookRecoveryPendingTickers=[];
    state.kalshi.bookRecoveryStartedAt=null;state.kalshi.bookRecoveryCompletedAt=null;
    state.kalshi.lastRecoveryError=preserveFailure&&failedStatus?failureMessage:null;state.kalshi.activeMarketBookAt=null;state.kalshi.activeMarketBookTicker=null;
  }
  syncRecoveryStatus(completed=false){
    const pending=new Set();
    for(const recovery of this.recoveryStates.values())for(const ticker of recovery.pending)pending.add(ticker);
    state.kalshi.bookRecoveryPendingTickers=[...pending];
    if(this.recoveryStates.size){state.kalshi.bookRecoveryStatus="RECOVERING";return;}
    if(completed){
      state.kalshi.bookRecoveryStatus="RECOVERED";
      state.kalshi.bookRecoveryCompletedAt=new Date().toISOString();
      const started=Date.parse(state.kalshi.bookRecoveryStartedAt||"");
      if(Number.isFinite(started)){
        const duration=Math.max(0,Date.now()-started);
        state.kalshi.lastRecoveryDurationMs=duration;
        state.kalshi.maxRecoveryDurationMs=Math.max(state.kalshi.maxRecoveryDurationMs||0,duration);
      }
    }
  }
  checkOrderbookSequence(message){
    const sid=Number(message.sid),seq=Number(message.seq),type=message.type,ticker=message.msg?.market_ticker,d=message.msg||{};
    if(!Number.isInteger(sid)||!Number.isInteger(seq)){state.kalshi.error="Orderbook message missing subscription sid/sequence; reconnecting for a clean snapshot.";this.ws?.close();return false;}
    const recovery=this.recoveryStates.get(sid);
    if(recovery){
      // The subscription sequence is global across this order-book channel. Buffer
      // every delta while snapshots are in flight; skipping deltas would silently
      // leave already-snapshotted books behind the sequence cursor.
      if(seq!==recovery.lastSeq+1){
        state.kalshi.bookRecoveryStatus="FAILED";
        state.kalshi.lastRecoveryError="Sequence gap continued during snapshot recovery (expected "+(recovery.lastSeq+1)+", received "+seq+"); reconnecting for a clean subscription.";
        state.kalshi.error=state.kalshi.lastRecoveryError;
        state.kalshi.activeMarketBookAt=null;state.kalshi.activeMarketBookTicker=null;
        this.ws?.close();return false;
      }
      recovery.lastSeq=seq;
      if(type==="orderbook_snapshot"){
        if(!ticker||!recovery.pending.has(ticker)){
          state.kalshi.bookRecoveryStatus="FAILED";
          state.kalshi.lastRecoveryError="Unexpected Kalshi recovery snapshot for an unrequested market; reconnecting.";
          state.kalshi.error=state.kalshi.lastRecoveryError;this.ws?.close();return false;
        }
        recovery.pending.delete(ticker);recovery.snapshotSeq.set(ticker,seq);
        this.handleBook("orderbook_snapshot",d,seq,sid);
        state.kalshi.bookRecoveryPendingTickers=[...recovery.pending];
        if(recovery.pending.size===0){
          // Replay only deltas newer than each market's own replacement snapshot.
          // This preserves updates received while other markets were still syncing.
          recovery.buffered.sort((a,b)=>a.seq-b.seq);
          for(const item of recovery.buffered){
            const baseline=recovery.snapshotSeq.get(item.ticker);
            if(baseline!==undefined&&item.seq>baseline)this.handleBook("orderbook_delta",item.msg,item.seq,sid);
          }
          this.seq.set(sid,recovery.lastSeq);this.recoveryStates.delete(sid);this.resyncing.delete(sid);this.resyncMarkets.delete(sid);
          const timer=this.resyncTimers.get(sid);if(timer)clearTimeout(timer);this.resyncTimers.delete(sid);
          state.kalshi.recoveredSnapshots=(state.kalshi.recoveredSnapshots||0)+recovery.snapshotSeq.size;
          this.syncRecoveryStatus(true);
          if(this.recoveryStates.size===0){state.kalshi.lastRecoveryError=null;state.kalshi.error=null;}
        }
        return false;
      }
      if(type==="orderbook_delta"){
        recovery.buffered.push({ticker,seq,msg:d});
        return false;
      }
      return false;
    }
    const previous=this.seq.get(sid);
    if(previous!==undefined&&seq!==previous+1){
      const alreadyRecovering=this.recoveryStates.size>0;
      this.resyncing.add(sid);this.seq.set(sid,seq);
      state.kalshi.sequenceGaps++;state.kalshi.recoveryAttempts=(state.kalshi.recoveryAttempts||0)+1;
      if(!alreadyRecovering){state.kalshi.bookRecoveryStartedAt=new Date().toISOString();state.kalshi.bookRecoveryCompletedAt=null;}
      state.kalshi.lastSequenceGapAt=new Date().toISOString();
      state.kalshi.error="Kalshi orderbook sequence gap on subscription "+sid+" (expected "+(previous+1)+", received "+seq+"); requesting complete snapshots and buffering deltas.";
      state.kalshi.activeMarketBookAt=null;state.kalshi.activeMarketBookTicker=null;
      const tickers=[...(this.subscriptionMarkets.get(sid)||this.subscribedBooks)].filter(t=>state.kalshi.markets.includes(t));
      if(!tickers.length){state.kalshi.bookRecoveryStatus="FAILED";state.kalshi.lastRecoveryError="No subscribed Kalshi books available for snapshot recovery.";this.ws?.close();return false;}
      this.recoveryStates.set(sid,{pending:new Set(tickers),snapshotSeq:new Map(),buffered:[],lastSeq:seq});
      this.resyncMarkets.set(sid,new Set(tickers));this.syncRecoveryStatus();
      try{
        this.ws?.send(JSON.stringify({id:this.id++,cmd:"update_subscription",params:{sids:[sid],market_tickers:tickers,action:"get_snapshot"}}));
      }catch(e){state.kalshi.bookRecoveryStatus="FAILED";state.kalshi.lastRecoveryError="Snapshot recovery request failed: "+e.message;state.kalshi.error=state.kalshi.lastRecoveryError;this.ws?.close();return false;}
      const timer=setTimeout(()=>{
        if(this.recoveryStates.has(sid)){
          state.kalshi.bookRecoveryStatus="FAILED";
          state.kalshi.lastRecoveryError="Kalshi orderbook snapshot recovery timed out with "+this.recoveryStates.get(sid).pending.size+" pending markets; reconnecting.";
          state.kalshi.error=state.kalshi.lastRecoveryError;this.ws?.close();
        }
      },8000);
      timer.unref?.();this.resyncTimers.set(sid,timer);
      return false;
    }
    this.seq.set(sid,seq);return true;
  }
  handleBook(type,d,seq,sid){
    const t=d.market_ticker;if(!t)return;let b=this.books.get(t);
    if(type==="orderbook_snapshot"){
      b={yes:new Map(),no:new Map(),seq,clock:num(d.clock)};this.books.set(t,b);
      for(const [p,q] of d.yes_dollars_fp||d.yes||[]){const size=num(q);if(size>1e-6)b.yes.set(prob(p),size);}
      for(const [p,q] of d.no_dollars_fp||d.no||[]){const size=num(q);if(size>1e-6)b.no.set(prob(p),size);}
    }else{
      if(!b){this.resyncing.add(Number(sid));state.kalshi.bookRecoveryStatus="FAILED";state.kalshi.lastRecoveryError="Received a Kalshi orderbook delta before its snapshot; reconnecting.";state.kalshi.error=state.kalshi.lastRecoveryError;state.kalshi.activeMarketBookAt=null;state.kalshi.activeMarketBookTicker=null;this.ws?.close();return;}
      const side=String(d.side||"").toLowerCase(),map=side==="yes"?b.yes:b.no;
      const price=prob(d.price_dollars??d.price),delta=num(d.delta_fp??d.delta??d.quantity),next=(map.get(price)||0)+delta;
      // Kalshi fixed-point updates can leave floating-point dust after a level is depleted.
      // Ignore sub-micro-contract remnants so they cannot become a fake best bid/ask.
      if(next<=1e-6)map.delete(price);else map.set(price,next);b.seq=seq??b.seq;b.clock=num(d.clock,b.clock||0);
    }
    const bids=[...b.yes].map(([price,size])=>({price,size})).sort((a,c)=>c.price-a.price);
    const asks=[...b.no].map(([price,size])=>({price:1-price,size})).sort((a,c)=>a.price-c.price);
    this.q.addOrderbook({source:"kalshi",market_ticker:t,event_ts:new Date().toISOString(),bids:bids.slice(0,30),asks:asks.slice(0,30),sequence:b.seq});
    state.kalshi.lastOrderbookAt=new Date().toISOString();state.kalshi.lastOrderbookTicker=t;if(t===state.kalshi.activeMarketTicker){state.kalshi.activeMarketBookTicker=t;state.kalshi.activeMarketBookAt=state.kalshi.lastOrderbookAt;}state.counters.orderbooks++;
  }
  stop(){this.stopping=true;if(this.cfWatchdog)clearInterval(this.cfWatchdog);this.ws?.close();}
}
