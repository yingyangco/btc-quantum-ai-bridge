import test from "node:test";
import assert from "node:assert/strict";
import {KalshiFeed} from "../src/kalshi.js";
import {state} from "../src/state.js";

function makeFeed(){
  const published=[];
  const feed=new KalshiFeed({kalshiConfigured:true,kalshiKeyId:"",kalshiPrivateKey:"",kalshiSeries:"KXBTC15M"},{
    addOrderbook:x=>published.push(x),addTick:()=>{}
  });
  const sent=[];
  let closed=false;
  feed.ws={readyState:1,send:x=>sent.push(JSON.parse(x)),close:()=>{closed=true;}};
  feed.subscribedBooks=new Set(["A","B"]);
  state.kalshi.markets=["A","B"];
  feed.subscriptionMarkets.set(7,new Set(["A","B"]));
  feed.subscriptionMarkets.set(8,new Set(["A","B"]));
  state.kalshi.activeMarketTicker="A";
  state.kalshi.activeMarketBookAt=null;
  state.kalshi.activeMarketBookTicker=null;
  state.kalshi.sequenceGaps=0;
  state.kalshi.bookRecoveryStatus="IDLE";
  state.kalshi.bookRecoveryPendingTickers=[];
  state.kalshi.recoveredSnapshots=0;
  state.kalshi.lastRecoveryError=null;
  return {feed,published,sent,isClosed:()=>closed};
}

test("Kalshi recovery replays buffered deltas newer than each market snapshot",()=>{
  const {feed,published,sent}=makeFeed();
  assert.equal(feed.checkOrderbookSequence({sid:7,seq:10,type:"orderbook_delta",msg:{market_ticker:"A"}}),true);
  assert.equal(feed.checkOrderbookSequence({sid:7,seq:12,type:"orderbook_delta",msg:{market_ticker:"A"}}),false);
  assert.equal(state.kalshi.bookRecoveryStatus,"RECOVERING");
  assert.deepEqual(new Set(state.kalshi.bookRecoveryPendingTickers),new Set(["A","B"]));
  assert.equal(sent.length,1);
  assert.equal(sent[0].cmd,"update_subscription");

  assert.equal(feed.checkOrderbookSequence({sid:7,seq:13,type:"orderbook_snapshot",msg:{market_ticker:"A",yes:[[0.5,10]],no:[]}}),false);
  assert.equal(feed.checkOrderbookSequence({sid:7,seq:14,type:"orderbook_delta",msg:{market_ticker:"A",side:"yes",price_dollars:"0.50",delta_fp:"-2"}}),false);
  assert.equal(feed.checkOrderbookSequence({sid:7,seq:15,type:"orderbook_snapshot",msg:{market_ticker:"B",yes:[[0.4,5]],no:[]}}),false);

  assert.equal(state.kalshi.bookRecoveryStatus,"RECOVERED");
  assert.deepEqual(state.kalshi.bookRecoveryPendingTickers,[]);
  assert.equal(feed.seq.get(7),15);
  assert.equal(feed.books.get("A").yes.get(0.5),8);
  assert.equal(feed.books.get("B").yes.get(0.4),5);
  assert.equal(state.kalshi.recoveredSnapshots,2);
  assert.equal(published.length,3);

  assert.equal(feed.checkOrderbookSequence({sid:7,seq:16,type:"orderbook_delta",msg:{market_ticker:"B",side:"yes",price_dollars:"0.40",delta_fp:"2"}}),true);
  feed.handleBook("orderbook_delta",{market_ticker:"B",side:"yes",price_dollars:"0.40",delta_fp:"2"},16,7);
  assert.equal(feed.books.get("B").yes.get(0.4),7);
});

test("Kalshi recovery fails closed if sequence continuity breaks while snapshots are in flight",()=>{
  const {feed,isClosed}=makeFeed();
  feed.checkOrderbookSequence({sid:8,seq:20,type:"orderbook_delta",msg:{market_ticker:"A"}});
  feed.checkOrderbookSequence({sid:8,seq:22,type:"orderbook_delta",msg:{market_ticker:"A"}});
  assert.equal(feed.checkOrderbookSequence({sid:8,seq:24,type:"orderbook_snapshot",msg:{market_ticker:"A",yes:[],no:[]}}),false);
  assert.equal(state.kalshi.bookRecoveryStatus,"FAILED");
  assert.match(state.kalshi.lastRecoveryError,/continued during snapshot recovery/);
  assert.equal(isClosed(),true);
});


test("Kalshi recovery handles repeated gaps and keeps independent subscription recoveries visible",()=>{
  const {feed}=makeFeed();
  feed.subscribedBooks=new Set(["A","B","C"]);
  feed.subscriptionMarkets.set(20,new Set(["A","B"]));
  feed.subscriptionMarkets.set(21,new Set(["C"]));
  state.kalshi.markets=["A","B","C"];
  feed.checkOrderbookSequence({sid:20,seq:10,type:"orderbook_delta",msg:{market_ticker:"A"}});
  feed.checkOrderbookSequence({sid:20,seq:12,type:"orderbook_delta",msg:{market_ticker:"A"}});
  feed.checkOrderbookSequence({sid:21,seq:100,type:"orderbook_delta",msg:{market_ticker:"C"}});
  feed.checkOrderbookSequence({sid:21,seq:102,type:"orderbook_delta",msg:{market_ticker:"C"}});
  assert.equal(state.kalshi.bookRecoveryStatus,"RECOVERING");
  assert.deepEqual(new Set(state.kalshi.bookRecoveryPendingTickers),new Set(["A","B","C"]));
  feed.checkOrderbookSequence({sid:20,seq:13,type:"orderbook_snapshot",msg:{market_ticker:"A",yes:[[0.5,10]],no:[]}});
  feed.checkOrderbookSequence({sid:20,seq:14,type:"orderbook_snapshot",msg:{market_ticker:"B",yes:[[0.4,5]],no:[]}});
  assert.equal(state.kalshi.bookRecoveryStatus,"RECOVERING");
  assert.deepEqual(state.kalshi.bookRecoveryPendingTickers,["C"]);
  feed.checkOrderbookSequence({sid:21,seq:103,type:"orderbook_snapshot",msg:{market_ticker:"C",yes:[[0.3,4]],no:[]}});
  assert.equal(state.kalshi.bookRecoveryStatus,"RECOVERED");
  assert.deepEqual(state.kalshi.bookRecoveryPendingTickers,[]);
  feed.checkOrderbookSequence({sid:20,seq:15,type:"orderbook_delta",msg:{market_ticker:"A",side:"yes",price_dollars:"0.50",delta_fp:"1"}});
  feed.handleBook("orderbook_delta",{market_ticker:"A",side:"yes",price_dollars:"0.50",delta_fp:"1"},15,20);
  assert.equal(feed.books.get("A").yes.get(0.5),11);
  feed.checkOrderbookSequence({sid:20,seq:17,type:"orderbook_delta",msg:{market_ticker:"A"}});
  assert.equal(state.kalshi.bookRecoveryStatus,"RECOVERING");
  feed.checkOrderbookSequence({sid:20,seq:18,type:"orderbook_snapshot",msg:{market_ticker:"A",yes:[[0.5,20]],no:[]}});
  feed.checkOrderbookSequence({sid:20,seq:19,type:"orderbook_snapshot",msg:{market_ticker:"B",yes:[[0.4,8]],no:[]}});
  assert.equal(state.kalshi.bookRecoveryStatus,"RECOVERED");
  assert.equal(feed.books.get("A").yes.get(0.5),20);
  assert.equal(state.kalshi.recoveredSnapshots,5);
});

test("Kalshi reconnect reset clears all sequence and in-flight recovery state",()=>{
  const {feed}=makeFeed();
  feed.checkOrderbookSequence({sid:30,seq:1,type:"orderbook_delta",msg:{market_ticker:"A"}});
  feed.checkOrderbookSequence({sid:30,seq:3,type:"orderbook_delta",msg:{market_ticker:"A"}});
  assert.equal(state.kalshi.bookRecoveryStatus,"RECOVERING");
  feed.resetConnectionState();
  assert.equal(state.kalshi.bookRecoveryStatus,"IDLE");
  assert.deepEqual(state.kalshi.bookRecoveryPendingTickers,[]);
  assert.equal(feed.recoveryStates.size,0);
  assert.equal(feed.subscriptionMarkets.size,0);
  assert.equal(feed.seq.size,0);
  assert.equal(feed.books.size,0);
});
