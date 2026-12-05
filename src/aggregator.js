const FRAMES={"1m":60000,"5m":300000,"15m":900000,"30m":1800000,"4h":14400000,"1d":86400000};
const floor=(ts,span)=>Math.floor(ts/span)*span;
export class TradeAggregator {
  constructor(onCandle){this.onCandle=onCandle;this.current=new Map();}
  addTrade(price,qty,ts,buyerIsMaker){
    for(const [tf,span] of Object.entries(FRAMES)){
      const start=floor(ts,span);let b=this.current.get(tf);
      if(b&&Number(new Date(b.open_ts).getTime())!==start){
        this.onCandle({...b,is_closed:true});b=null;
      }
      if(!b){
        b={source:"binance_aggregate",symbol:"BTCUSDT",timeframe:tf,open_ts:new Date(start).toISOString(),close_ts:new Date(start+span-1).toISOString(),open:price,high:price,low:price,close:price,volume:0,quote_volume:0,trades:0,buy_volume:0,sell_volume:0};
        this.current.set(tf,b);
      }
      b.high=Math.max(b.high,price);b.low=Math.min(b.low,price);b.close=price;b.volume+=qty;b.quote_volume+=price*qty;b.trades++;
      if(buyerIsMaker)b.sell_volume+=qty;else b.buy_volume+=qty;
      this.onCandle({...b,is_closed:false});
    }
  }
  seedFromOneMinute(rows){
    for(const tf of ["5m","15m","30m","4h","1d"]){
      const span=FRAMES[tf],groups=new Map();
      for(const r of rows){
        const ts=Number(r[0]),start=floor(ts,span);
        if(start+span>Date.now())continue;
        const o=+r[1],h=+r[2],l=+r[3],c=+r[4],v=+r[5],q=+r[7],n=+r[8];
        let b=groups.get(start);
        if(!b)b={source:"binance_bootstrap",symbol:"BTCUSDT",timeframe:tf,open_ts:new Date(start).toISOString(),close_ts:new Date(start+span-1).toISOString(),open:o,high:h,low:l,close:c,volume:v,quote_volume:q,trades:n,is_closed:true};
        else{b.high=Math.max(b.high,h);b.low=Math.min(b.low,l);b.close=c;b.volume+=v;b.quote_volume+=q;b.trades+=n;}
        groups.set(start,b);
      }
      for(const b of groups.values())this.onCandle(b);
    }
  }
}
export const TIMEFRAMES=FRAMES;
