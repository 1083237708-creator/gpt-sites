import asyncio
import json
import logging
import os
import time
from contextlib import asynccontextmanager, suppress
from typing import Any

import akshare as ak
import pandas as pd
import websockets
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.middleware.cors import CORSMiddleware

logging.basicConfig(level=logging.INFO)
log = logging.getLogger("gpt-quant-feed")

ASHARE_POLL_SECONDS = max(300, int(os.getenv("ASHARE_POLL_SECONDS", "300")))
US_UNIVERSE_POLL_SECONDS = max(900, int(os.getenv("US_UNIVERSE_POLL_SECONDS", "900")))
ASHARE_SYMBOLS = {s.strip() for s in os.getenv("ASHARE_SYMBOLS", "").split(",") if s.strip()}  # empty = all returned A shares
US_SYMBOLS = [s.strip().upper() for s in os.getenv("US_SYMBOLS", "AAPL,MSFT,NVDA,AMZN,GOOGL,META,TSLA,SPY,QQQ").split(",") if s.strip()][:30]
ALPACA_KEY = os.getenv("ALPACA_API_KEY", "")
ALPACA_SECRET = os.getenv("ALPACA_SECRET_KEY", "")

state: dict[str, dict[str, Any]] = {"A": {}, "US": {}, "US_ALL": {}}
last_update: dict[str, float | None] = {"A": None, "US": None, "US_ALL": None}
clients: set[WebSocket] = set()
tasks: list[asyncio.Task] = []
shutdown_event = asyncio.Event()


def as_float(value: Any) -> float | None:
    try:
        if pd.isna(value):
            return None
        return float(value)
    except (TypeError, ValueError):
        return None


async def publish(market: str, symbol: str, payload: dict[str, Any]) -> None:
    state[market][symbol] = payload
    last_update[market] = time.time()
    await broadcast({"type": "quote", "market": market, "data": payload})


async def broadcast(payload: dict[str, Any]) -> None:
    message = json.dumps(payload, ensure_ascii=False)
    stale: list[WebSocket] = []
    for ws in tuple(clients):
        try:
            await ws.send_text(message)
        except Exception:
            stale.append(ws)
    for ws in stale:
        clients.discard(ws)


async def publish_snapshot(market: str, rows: dict[str, dict[str, Any]], source: str) -> None:
    state[market] = rows
    last_update[market] = time.time()
    await broadcast({
        "type": "snapshot_update",
        "market": market,
        "count": len(rows),
        "source": source,
        "received_at": last_update[market],
        "data": list(rows.values()),
    })


async def poll_ashare() -> None:
    """Fetch a broad A-share snapshot. Eastmoney's paginated endpoint is rate-limited; back off on errors."""
    failures = 0
    while not shutdown_event.is_set():
        started = time.monotonic()
        failed = False
        try:
            frame = await asyncio.to_thread(ak.stock_zh_a_spot_em)
            if frame is None or frame.empty:
                raise RuntimeError("AKShare returned an empty A-share snapshot")
            received_at = time.time()
            rows: dict[str, dict[str, Any]] = {}
            for _, row in frame.iterrows():
                symbol = str(row.get("代码", "")).strip().zfill(6)
                if not symbol or (ASHARE_SYMBOLS and symbol not in ASHARE_SYMBOLS):
                    continue
                rows[symbol] = {
                    "symbol": symbol,
                    "name": str(row.get("名称", "")),
                    "price": as_float(row.get("最新价")),
                    "change_pct": as_float(row.get("涨跌幅")),
                    "change": as_float(row.get("涨跌额")),
                    "volume": as_float(row.get("成交量")),
                    "amount": as_float(row.get("成交额")),
                    "open": as_float(row.get("今开")),
                    "high": as_float(row.get("最高")),
                    "low": as_float(row.get("最低")),
                    "prev_close": as_float(row.get("昨收")),
                    "amplitude": as_float(row.get("振幅")),
                    "turnover_rate": as_float(row.get("换手率")),
                    "volume_ratio": as_float(row.get("量比")),
                    "received_at": received_at,
                    "timestamp_kind": "server_receive_time_not_exchange_time",
                    "source": "AKShare/Eastmoney public whole-market snapshot",
                    "realtime_guarantee": False,
                }
            if not rows:
                raise RuntimeError("A-share snapshot contained no usable symbols")
            await publish_snapshot("A", rows, "AKShare/Eastmoney public whole-market snapshot")
            failures = 0
            log.info("A-share snapshot updated: %d symbols in %.2fs", len(rows), time.monotonic() - started)
        except Exception as exc:
            failures += 1
            failed = True
            log.warning("A-share feed unavailable (failure %d): %s", failures, exc)
        backoff = min(300 * (2 ** min(max(failures - 1, 0), 3)), 1800) if failed else ASHARE_POLL_SECONDS
        wait = max(1, backoff - (time.monotonic() - started))
        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=wait)
        except asyncio.TimeoutError:
            pass


async def poll_us_universe() -> None:
    """Broad US universe snapshot via public Eastmoney-backed endpoint; upstream is about 15m delayed."""
    while not shutdown_event.is_set():
        started = time.monotonic()
        try:
            frame = await asyncio.to_thread(ak.stock_us_spot_em)
            if frame is None or frame.empty:
                raise RuntimeError("US universe snapshot returned empty data")
            received_at = time.time()
            rows: dict[str, dict[str, Any]] = {}
            for _, row in frame.iterrows():
                raw_code = str(row.get("代码", "")).strip()
                symbol = raw_code.split(".")[-1] if "." in raw_code else raw_code
                if not symbol or symbol.lower() == "nan":
                    continue
                rows[symbol.upper()] = {
                    "symbol": symbol.upper(),
                    "name": str(row.get("名称", "")),
                    "price": as_float(row.get("最新价")),
                    "change": as_float(row.get("涨跌额")),
                    "change_pct": as_float(row.get("涨跌幅")),
                    "volume": as_float(row.get("成交量")),
                    "amount": as_float(row.get("成交额")),
                    "open": as_float(row.get("开盘价")),
                    "high": as_float(row.get("最高价")),
                    "low": as_float(row.get("最低价")),
                    "prev_close": as_float(row.get("昨收价")),
                    "market_cap": as_float(row.get("总市值")),
                    "pe": as_float(row.get("市盈率")),
                    "received_at": received_at,
                    "timestamp_kind": "server_receive_time_not_exchange_time",
                    "source": "AKShare/Eastmoney US universe snapshot",
                    "delay_notice": "approximately_15_minutes_upstream_delay",
                    "realtime_guarantee": False,
                }
            if not rows:
                raise RuntimeError("US universe snapshot contained no usable symbols")
            await publish_snapshot("US_ALL", rows, "AKShare/Eastmoney US universe snapshot (~15m delayed)")
            log.info("US delayed universe updated: %d symbols in %.2fs", len(rows), time.monotonic() - started)
        except Exception as exc:
            log.warning("US delayed universe unavailable: %s", exc)
        wait = max(1, US_UNIVERSE_POLL_SECONDS - (time.monotonic() - started))
        try:
            await asyncio.wait_for(shutdown_event.wait(), timeout=wait)
        except asyncio.TimeoutError:
            pass


async def alpaca_stream() -> None:
    """Free Alpaca Basic feed uses IEX; credentials are supplied only through server env vars."""
    if not (ALPACA_KEY and ALPACA_SECRET):
        log.warning("Alpaca credentials missing; US real-time stream is disabled.")
        return
    url = "wss://stream.data.alpaca.markets/v2/iex"
    backoff = 3
    while not shutdown_event.is_set():
        try:
            async with websockets.connect(url, ping_interval=20, ping_timeout=20, close_timeout=5) as ws:
                greeting = await ws.recv()
                log.info("Alpaca stream connected: %s", greeting)
                await ws.send(json.dumps({"action": "auth", "key": ALPACA_KEY, "secret": ALPACA_SECRET}))
                auth = json.loads(await ws.recv())
                if not any(item.get("T") == "success" and item.get("msg") == "authenticated" for item in auth if isinstance(item, dict)):
                    raise RuntimeError("Alpaca authentication failed: " + json.dumps(auth))
                await ws.send(json.dumps({"action": "subscribe", "trades": US_SYMBOLS, "quotes": US_SYMBOLS, "bars": US_SYMBOLS}))
                log.info("Alpaca IEX subscribed: %s", ",".join(US_SYMBOLS))
                backoff = 3
                async for raw in ws:
                    events = json.loads(raw)
                    if not isinstance(events, list):
                        events = [events]
                    for item in events:
                        if not isinstance(item, dict):
                            continue
                        typ = item.get("T")
                        symbol = item.get("S")
                        if not symbol:
                            continue
                        old = state["US"].get(symbol, {"symbol": symbol})
                        update = dict(old)
                        update.update({"symbol": symbol, "timestamp": time.time(), "source": "Alpaca IEX WebSocket", "realtime_guarantee": False})
                        if typ == "t":
                            update.update({"price": item.get("p"), "trade_size": item.get("s"), "trade_time": item.get("t")})
                        elif typ == "q":
                            update.update({"bid": item.get("bp"), "bid_size": item.get("bs"), "ask": item.get("ap"), "ask_size": item.get("as"), "quote_time": item.get("t")})
                            if item.get("bp") is not None and item.get("ap") is not None:
                                update["mid"] = (float(item["bp"]) + float(item["ap"])) / 2
                        elif typ == "b":
                            update.update({"open": item.get("o"), "high": item.get("h"), "low": item.get("l"), "price": item.get("c"), "volume": item.get("v"), "bar_time": item.get("t")})
                        else:
                            continue
                        await publish("US", symbol, update)
        except Exception as exc:
            log.warning("Alpaca stream disconnected: %s; retry in %ss", exc, backoff)
            try:
                await asyncio.wait_for(shutdown_event.wait(), timeout=backoff)
            except asyncio.TimeoutError:
                pass
            backoff = min(backoff * 2, 60)


@asynccontextmanager
async def lifespan(app: FastAPI):
    shutdown_event.clear()
    tasks.append(asyncio.create_task(poll_ashare(), name="ashare-poller"))
    tasks.append(asyncio.create_task(poll_us_universe(), name="us-universe-poller"))
    tasks.append(asyncio.create_task(alpaca_stream(), name="alpaca-iex-stream"))
    yield
    shutdown_event.set()
    for task in tasks:
        task.cancel()
    for task in tasks:
        with suppress(asyncio.CancelledError):
            await task


app = FastAPI(title="GPT Quant Market Data Gateway", version="0.1.0", lifespan=lifespan)
origins = [x.strip() for x in os.getenv("CORS_ORIGINS", "*").split(",") if x.strip()]
app.add_middleware(CORSMiddleware, allow_origins=origins, allow_credentials=False, allow_methods=["GET"], allow_headers=["*"])


@app.get("/")
async def root():
    return {"service": "GPT Quant Market Data Gateway", "status": "running", "markets": ["A", "US", "US_ALL"], "docs": "/docs"}


@app.get("/health")
async def health():
    now = time.time()
    return {
        "status": "ok",
        "server_time": now,
        "markets": {
            "A": {"symbols": len(state["A"]), "last_update": last_update["A"], "age_seconds": round(now - last_update["A"], 1) if last_update["A"] else None, "source": "AKShare/Eastmoney public whole-market snapshot", "poll_seconds": ASHARE_POLL_SECONDS, "scope": "all rows returned by upstream; no symbol allowlist by default", "exchange_timestamp_available": False},
            "US": {"symbols": len(state["US"]), "last_update": last_update["US"], "age_seconds": round(now - last_update["US"], 1) if last_update["US"] else None, "source": "Alpaca IEX WebSocket", "configured": bool(ALPACA_KEY and ALPACA_SECRET), "subscribed_symbols": US_SYMBOLS, "subscription_limit": 30, "coverage": "IEX venue only, not consolidated SIP"},
            "US_ALL": {"symbols": len(state["US_ALL"]), "last_update": last_update["US_ALL"], "age_seconds": round(now - last_update["US_ALL"], 1) if last_update["US_ALL"] else None, "source": "AKShare/Eastmoney US universe snapshot", "delay_notice": "approximately 15 minutes upstream delay; polling faster does not make it live", "poll_seconds": US_UNIVERSE_POLL_SECONDS, "exchange_timestamp_available": False},
        },
    }


@app.get("/snapshot/{market}")
async def snapshot(market: str):
    key = market.upper()
    if key not in state:
        return {"error": "market must be A, US, or US_ALL"}
    return {"market": key, "last_update": last_update[key], "data": list(state[key].values())}


@app.websocket("/ws")
async def websocket_feed(ws: WebSocket):
    await ws.accept()
    clients.add(ws)
    try:
        await ws.send_text(json.dumps({"type": "snapshot", "data": state, "last_update": last_update}, ensure_ascii=False))
        while True:
            # Keep connection alive; clients may send ping messages.
            await ws.receive_text()
    except WebSocketDisconnect:
        pass
    except Exception:
        pass
    finally:
        clients.discard(ws)
