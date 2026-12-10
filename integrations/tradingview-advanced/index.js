import http from "node:http";
import { URL } from "node:url";
import TradingView from "@mathieuc/tradingview";

const PORT = Number(process.env.PORT || 3000);
const SESSION = process.env.TRADINGVIEW_SESSION || process.env.SESSION || "";
const SIGNATURE = process.env.TRADINGVIEW_SIGNATURE || process.env.SIGNATURE || "";
const token = SESSION ? { token: SESSION, signature: SIGNATURE } : {};
const cache = new Map();
const server = http.createServer(async (req,res) => {
  const url = new URL(req.url || "/", `http://${req.headers.host || "localhost"}`);
  const send = (code,body) => {res.writeHead(code,{"content-type":"application/json","cache-control":"no-store"});res.end(JSON.stringify(body));};
  if(req.method!=="GET") return send(405,{ok:false,error:"method_not_allowed"});
  try {
    if(url.pathname==="/health") return send(200,{ok:true,service:"tradingview-advanced-api",authenticated:Boolean(SESSION),at:new Date().toISOString()});
    if(url.pathname==="/api/search") {
      const q=(url.searchParams.get("q")||"").trim();
      if(!q) return send(400,{ok:false,error:"q_required"});
      const key="s:"+q+":"+(url.searchParams.get("filter")||"");
      if(cache.has(key)&&Date.now()-cache.get(key).at<30000)return send(200,{ok:true,data:cache.get(key).data});
      const data=await TradingView.searchMarket(q,url.searchParams.get("filter")||"");
      cache.set(key,{at:Date.now(),data});return send(200,{ok:true,data});
    }
    const ta=url.pathname.match(/^\/api\/ta\/(.+)$/);
    if(ta) {
      const symbol=decodeURIComponent(ta[1]);
      const data=await TradingView.getTA(symbol,token);
      return send(200,{ok:true,data});
    }
    const chart=url.pathname.match(/^\/api\/market\/(.+)$/);
    if(chart) {
      const symbol=decodeURIComponent(chart[1]),timeframe=url.searchParams.get("timeframe")||"1",bars=Math.max(1,Math.min(1000,Number(url.searchParams.get("bars")||200)));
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
    return send(404,{ok:false,error:"not_found",routes:["/health","/api/search?q=BTCUSDT","/api/market/BINANCE:BTCUSDT","/api/ta/BINANCE:BTCUSDT"]});
  } catch(e) { return send(502,{ok:false,error:String(e?.message||e)}); }
});
server.listen(PORT,"0.0.0.0",()=>console.log("TradingView advanced API listening on "+PORT));
