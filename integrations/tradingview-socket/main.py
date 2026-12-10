import asyncio, json, os, random, re, string, time
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
import requests
import websockets

app = FastAPI(title="BTC Quantum TradingView Socket API", version="1.0.0")
app.add_middleware(CORSMiddleware, allow_origins=["https://btc-quantum-ai.hatchable.site"], allow_methods=["GET"], allow_headers=["*"])
TV_WS = "wss://data.tradingview.com/socket.io/websocket"
CATEGORIES = {"stock","futures","forex","cfd","crypto","index","economic"}

def packet(method, params):
    body=json.dumps({"m":method,"p":params},separators=(",",":"))
    return f"~m~{len(body)}~m~{body}"

def parse_packets(raw):
    out=[]
    for m in re.finditer(r"~m~\d+~m~(\{.*?\})(?=~m~|$)",raw):
        try: out.append(json.loads(m.group(1)))
        except Exception: pass
    return out

@app.get("/health")
async def health():
    return {"ok":True,"service":"tradingview-socket-api","at":time.time()}

@app.get("/api/search")
async def search(q: str = Query(...,min_length=1), category: str = "crypto"):
    category=category.lower()
    if category not in CATEGORIES: return JSONResponse({"ok":False,"error":"invalid_category","allowed":sorted(CATEGORIES)},status_code=400)
    r=requests.get("https://symbol-search.tradingview.com/symbol_search/",params={"text":q,"type":category},timeout=12)
    r.raise_for_status()
    return {"ok":True,"data":r.json()}

@app.websocket("/ws/quote")
async def quote(ws: WebSocket):
    await ws.accept()
    symbol=ws.query_params.get("symbol","BINANCE:BTCUSDT")
    if not re.fullmatch(r"[A-Za-z0-9_:.!/-]{1,80}",symbol):
        await ws.send_json({"ok":False,"error":"invalid_symbol"}); await ws.close(code=1008); return
    sid="qs_"+''.join(random.choice(string.ascii_lowercase) for _ in range(12))
    try:
        async with websockets.connect(TV_WS,origin="https://data.tradingview.com",user_agent_header="Mozilla/5.0") as remote:
            await remote.send(packet("quote_create_session",[sid]))
            await remote.send(packet("quote_set_fields",[sid,"lp","volume","ch","chp","bid","ask","high_price","low_price","open_price","prev_close_price","lp_time"]))
            await remote.send(packet("quote_add_symbols",[sid,symbol]))
            while True:
                raw=await asyncio.wait_for(remote.recv(),timeout=35)
                if raw.startswith("~h~"):
                    await remote.send("~h~"+raw[3:]); continue
                for msg in parse_packets(raw):
                    if msg.get("m")=="qsd":
                        p=msg.get("p",[])
                        if len(p)>1:
                            v=p[1].get("v",{})
                            await ws.send_json({"ok":True,"source":"tradingview_socket","symbol":p[1].get("n",symbol),"quote":v,"received_at":time.time()})
    except WebSocketDisconnect:
        return
    except Exception as e:
        try: await ws.send_json({"ok":False,"error":str(e)})
        except Exception: pass
    finally:
        try: await ws.close()
        except Exception: pass
