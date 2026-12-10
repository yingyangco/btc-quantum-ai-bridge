import http from "node:http";
import { URL } from "node:url";
import { createRequire } from "node:module";
const require = createRequire(import.meta.url);
const TradingView = require(process.cwd() + "/node_modules/@mathieuc/tradingview/main.js");

const PORT = Number(process.env.PORT || 3000);
const SESSION = process.env.TRADINGVIEW_SESSION || process.env.SESSION || "";
const SIGNATURE = process.env.TRADINGVIEW_SIGNATURE || process.env.SIGNATURE || "";
const token = SESSION ? { token: SESSION, signature: SIGNATURE } : {};
const cache = new Map();
const server = http.createServer(async (req,res) => {
  const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
  const send = (code,body) => {res.writeHead(code,{"content-type":"application/json","cache-control":"no-store"});res.end(JSON.stringify(body));};
  if(req.method!=="GET" && req.method!=="POST") return send(405,{ok:false,error:"method_not_allowed"});
  let body={}; if(req.method==="POST"){const chunks=[];for await(const chunk of req)chunks.push(chunk);try{body=JSON.parse(Buffer.concat(chunks).toString("utf8")||"{}")}catch{return send(400,{ok:false,error:"invalid_json"})}}
  try {
    if(url.pathname==="/health") return send(200,{ok:true,service:"tradingview-advanced-api",authenticated:Boolean(SESSION),at:new Date().toISOString()});
    if(url.pathname==="/api/search") {
      const q=(url.searchParams.get("q")||"").trim();
      if(!q) return send(400,{ok:false,error:"q_required"});
      const key="s:"+q+":"+(url.searchParams.get("filter")||"");
      if(cache.has(key)&&Date.now()-cache.get(key).at<30000)return send(200,{ok:true,data:cache.get(key).data});
      const data=await TradingView.searchMarketV3(q,url.searchParams.get("filter")||"");
      cache.set(key,{at:Date.now(),data});return send(200,{ok:true,data});
    }
    if(url.pathname==="/api/indicators/values" && req.method==="POST"){
      if(!SESSION)return send(424,{ok:false,error:"Configure TRADINGVIEW_SESSION and TRADINGVIEW_SIGNATURE as Railway secrets for custom indicator values."});
      const symbol=String(body.symbol||"").trim(),timeframe=String(body.timeframe||"D"),ids=Array.isArray(body.indicator_ids)?body.indicator_ids.slice(0,20):[];
      if(!symbol)return send(400,{ok:false,error:"symbol_required"});
      const client=new TradingView.Client({token:SESSION,signature:SIGNATURE});
      try{
        const chart=new client.Session.Chart();
        await new Promise((resolve,reject)=>{
          const timer=setTimeout(()=>reject(new Error("Symbol load timeout after 30 seconds")),30000);
          chart.onSymbolLoaded(()=>{clearTimeout(timer);resolve()});
          chart.onError((...e)=>{clearTimeout(timer);reject(new Error(e.join(" ")))});
          chart.setMarket(symbol,{timeframe,range:100});
        });
        let targets=[];
        if(ids.length){
          for(const id of ids){try{const item=await TradingView.getIndicator(id,"last",SESSION,SIGNATURE);targets.push({id,name:item.description||id,instance:item})}catch(e){targets.push({id,name:id,error:String(e.message||e)})}}
        }else{
          const saved=await TradingView.getPrivateIndicators(SESSION,SIGNATURE);
          for(const item of saved){try{const instance=await item.get();targets.push({id:item.id||instance.pineId,name:item.name||instance.description,instance})}catch(e){targets.push({id:item.id||"unknown",name:item.name||"unknown",error:String(e.message||e)})}}
        }
        const results=[];
        for(const item of targets){
          if(!item.instance){results.push({id:item.id,name:item.name,error:item.error});continue}
          const study=new chart.Study(item.instance);
          const values=await new Promise(resolve=>{
            const timer=setTimeout(()=>resolve({error:"Indicator update timed out"}),30000);
            study.onError((...e)=>{clearTimeout(timer);resolve({error:e.join(" ")})});
            study.onReady(()=>study.onUpdate(()=>{
              if(!study.periods||!study.periods.length)return;
              clearTimeout(timer);
              const recent=study.periods.slice(0,5).map(p=>({time:p.$time,values:Object.fromEntries(Object.entries(p).filter(([k])=>k!=="$time"))}));
              resolve({latest_values:recent[0].values,time:recent[0].time,all_periods_count:study.periods.length,recent_periods:recent});
            }));
          });
          results.push({id:item.id,name:item.name,...values});
        }
        return send(200,{ok:true,data:{symbol,timeframe,timestamp:new Date().toISOString(),indicators:results}});
      }catch(e){return send(502,{ok:false,error:String(e.message||e)})}finally{try{client.end()}catch{}}
    }
    if(url.pathname==="/api/indicators" && req.method==="GET"){
      const data=await TradingView.searchIndicator(url.searchParams.get("q")||"",SESSION,SIGNATURE);
      return send(200,{ok:true,data});
    }
    if(url.pathname==="/api/indicators/private" && req.method==="GET"){
      if(!SESSION)return send(424,{ok:false,error:"TradingView SESSION and SIGNATURE must be configured as Railway secrets for private indicators."});
      const data=await TradingView.getPrivateIndicators(SESSION,SIGNATURE);
      return send(200,{ok:true,data});
    }
    const indicatorMatch=url.pathname.match(/^\/api\/indicators\/([^/]+)$/);
    if(indicatorMatch && req.method==="GET"){
      if(!SESSION)return send(424,{ok:false,error:"TradingView SESSION and SIGNATURE must be configured as Railway secrets for private indicator details."});
      const data=await TradingView.getIndicator(decodeURIComponent(indicatorMatch[1]),url.searchParams.get("version")||"last",SESSION,SIGNATURE);
      return send(200,{ok:true,data});
    }
    if(url.pathname==="/api/user/info" && req.method==="GET"){
      if(!SESSION)return send(424,{ok:false,error:"TradingView SESSION and SIGNATURE must be configured as Railway secrets."});
      const data=await TradingView.getUser(SESSION,SIGNATURE); const {session,signature,...safe}=data;
      return send(200,{ok:true,data:safe});
    }
    const drawingsMatch=url.pathname.match(/^\/api\/charts\/([^/]+)\/drawings$/);
    if(drawingsMatch && req.method==="GET"){
      if(!SESSION)return send(424,{ok:false,error:"TradingView SESSION and SIGNATURE must be configured as Railway secrets for chart drawings."});
      const data=await TradingView.getDrawings(decodeURIComponent(drawingsMatch[1]),url.searchParams.get("symbol")||"",{id:url.searchParams.has("user_id")?Number(url.searchParams.get("user_id")):-1,session:SESSION,signature:SIGNATURE},url.searchParams.get("chart_id")||"_shared");
      return send(200,{ok:true,data});
    }
    if(url.pathname==="/api/scan/batch" && req.method==="GET"){
      const symbols=(url.searchParams.get("symbols")||"").split(",").map(x=>x.trim()).filter(Boolean).slice(0,50);
      if(!symbols.length)return send(400,{ok:false,error:"symbols_required"});
      const columns=(url.searchParams.get("columns")||"").split(",").map(x=>x.trim()).filter(Boolean);
      const data=await Promise.all(symbols.map(symbol=>TradingView.getTA(symbol)));
      return send(200,{ok:true,data});
    }
    if(url.pathname==="/api/token/status" && req.method==="GET"){
      return send(200,{ok:true,configured:Boolean(SESSION),signature_configured:Boolean(SIGNATURE)});
    }
    const ta=url.pathname.match(/^\/api\/ta\/(.+)$/);
    if(ta) {
      const symbol=decodeURIComponent(ta[1]);
      const data=await TradingView.getTA(symbol,token);
      return send(200,{ok:true,data});
    }
    const chart=url.pathname.match(/^\/api\/market\/(.+)$/);
    if(chart) {
      const symbol=decodeURIComponent(chart[1]),requestedTf=url.searchParams.get("timeframe")||"1",timeframe=({"1m":"1","5m":"5","15m":"15","30m":"30","1h":"60","4h":"240","1d":"D","1w":"W","1M":"M"})[requestedTf]||requestedTf,bars=Math.max(1,Math.min(1000,Number(url.searchParams.get("bars")||200)));
      const key="c:"+symbol+":"+timeframe+":"+bars;
      if(cache.has(key)&&Date.now()-cache.get(key).at<5000)return send(200,{ok:true,data:cache.get(key).data});
      const client=new TradingView.Client(token);
      const session=new client.Session.Chart();
      const result=await new Promise((resolve,reject)=>{
        const timer=setTimeout(()=>{try{client.end()}catch{};reject(new Error("TradingView chart request timed out"));},25000);
        session.setMarket(symbol,{timeframe,range:bars});
        session.onError((...e)=>{clearTimeout(timer);reject(new Error(e.join(" ")))});
        session.onUpdate(()=>{const rows=Object.values(session.periods||{}).sort((a,b)=>a.time-b.time);if(rows.length){clearTimeout(timer);resolve(rows.map(x=>({time:x.time,open:x.open,high:x.max,low:x.min,close:x.close,volume:x.volume})));}});
      });
      try{session.delete();client.end()}catch{}
      const data={symbol,timeframe,bars_requested:bars,bars_returned:result.length,periods:result};
      cache.set(key,{at:Date.now(),data});return send(200,{ok:true,data});
    }
    return send(404,{ok:false,error:"not_found",routes:["/health","/api/search?q=BTCUSDT","/api/market/BINANCE:BTCUSDT","/api/ta/BINANCE:BTCUSDT","/api/indicators?q=RSI","/api/indicators/private","/api/indicators/:id","/api/charts/:layout/drawings","/api/scan/batch?symbols=BINANCE:BTCUSDT"]});
  } catch(e) { return send(502,{ok:false,error:String(e?.message||e)}); }
});
server.listen(PORT,"0.0.0.0",()=>console.log("TradingView advanced API listening on "+PORT));
