import os
import asyncio
import time
import datetime
from typing import Dict, Tuple, List, Optional

import httpx
from fastapi import FastAPI, HTTPException, Query
from prometheus_client import Counter, Histogram, Gauge, make_asgi_app


APP_NAME = "service-arbitrage"

WALLEX_API_KEY = os.getenv("WALLEX_API_KEY", "")
TELEGRAM_BOT_TOKEN = os.getenv("TELEGRAM_BOT_TOKEN", "")
TELEGRAM_CHAT_ID = os.getenv("TELEGRAM_CHAT_ID", "")
DB_URL = os.getenv("DB_URL", "") 

POLL_INTERVAL_SEC = float(os.getenv("POLL_INTERVAL_SEC", "10"))
ALERT_THRESHOLD_PERCENT = float(os.getenv("ALERT_THRESHOLD_PERCENT", "0.5"))
ALERT_COOLDOWN_SEC = float(os.getenv("ALERT_COOLDOWN_SEC", "120"))
HYSTERESIS_DELTA = float(os.getenv("HYSTERESIS_DELTA", "0.05"))

PAIRS: List[str] = [p.strip().upper() for p in os.getenv("PAIRS", "BTCUSDT,ETHUSDT").split(",") if p.strip()]

ADMIN_TOKEN = os.getenv("ADMIN_TOKEN", "")   

app = FastAPI(title=APP_NAME, version="1.0.0")
# metrics_app = make_asgi_app()
# app.mount("/metrics", metrics_app)

REQUEST_LATENCY = Histogram(
    "exchange_request_latency_seconds",
    "Latency of HTTP requests to exchange",
    ["exchange", "endpoint"]
)
REQUEST_TOTAL = Counter(
    "exchange_request_total",
    "Total requests to exchange",
    ["exchange", "endpoint", "outcome"]
)
ARB_TOTAL = Counter(
    "arbitrage_opportunities_total",
    "Arbitrage opportunities detected",
    ["pair", "direction"]
)
SPREAD_PERCENT = Gauge(
    "last_spread_percent",
    "Last computed spread percent",
    ["pair", "direction"]
)
BEST_BID = Gauge("best_bid_price", "Best bid per exchange/pair", ["exchange", "pair"])
BEST_ASK = Gauge("best_ask_price", "Best ask per exchange/pair", ["exchange", "pair"])

http_client: Optional[httpx.AsyncClient] = None
db_pool = None  
run_task: Optional[asyncio.Task] = None

last_prices: Dict[str, Dict[str, Dict[str, float]]] = {}
last_alert_ts: Dict[Tuple[str, str], float] = {}

armed: Dict[Tuple[str, str], bool] = {}

def to_nobitex_src_dst(symbol: str) -> Tuple[str, str]:
    s = symbol.upper()
    if s.endswith("USDT"):
        return s[:-4].lower(), "usdt"
    if s.endswith("IRT") or s.endswith("IRR"):
        return s[:-3].lower(), "rls"
    return s[:-4].lower(), "usdt"

def compute_spread(buy_price: float, sell_price: float) -> float:
    if buy_price <= 0:
        return 0.0
    return (sell_price - buy_price) / buy_price * 100.0

async def nobitex_stats(symbol: str) -> Tuple[float, float]:
    """برگشت: (best_buy, best_sell) از نوبیتکس."""
    assert http_client is not None
    src, dst = to_nobitex_src_dst(symbol)
    url = "https://apiv2.nobitex.ir/market/stats"
    payload = {"srcCurrency": src, "dstCurrency": dst}
    t0 = time.perf_counter()
    try:
        r = await http_client.get(url, params=payload)
        elapsed = time.perf_counter() - t0
        REQUEST_LATENCY.labels("nobitex", "/market/stats").observe(elapsed)
        if r.status_code != 200:
            REQUEST_TOTAL.labels("nobitex", "/market/stats", "error").inc()
            raise HTTPException(status_code=502, detail=f"nobitex stats bad status: {r.status_code}")
        data = r.json()
        REQUEST_TOTAL.labels("nobitex", "/market/stats", "success").inc()
        key = f"{src}-{dst}"
        s = data["stats"][key]
        best_sell = float(s["bestSell"])
        best_buy = float(s["bestBuy"])
        return best_buy, best_sell
    except Exception:
        REQUEST_TOTAL.labels("nobitex", "/market/stats", "error").inc()
        raise

async def wallex_depth(symbol: str) -> Tuple[float, float]:
    assert http_client is not None
    url = "https://api.wallex.ir/v1/depth"
    headers = {"x-api-key": WALLEX_API_KEY} if WALLEX_API_KEY else {}
    t0 = time.perf_counter()
    try:
        r = await http_client.get(url, params={"symbol": symbol}, headers=headers)
        elapsed = time.perf_counter() - t0
        REQUEST_LATENCY.labels("wallex", "/v1/depth").observe(elapsed)
        if r.status_code != 200:
            REQUEST_TOTAL.labels("wallex", "/v1/depth", "error").inc()
            raise HTTPException(status_code=502, detail=f"wallex depth bad status: {r.status_code}")
        data = r.json()
        REQUEST_TOTAL.labels("wallex", "/v1/depth", "success").inc()
        asks = data.get("result", {}).get("ask") or []
        bids = data.get("result", {}).get("bid") or []
        best_ask = min(float(a["price"]) for a in asks) if asks else float("inf")
        best_bid = max(float(b["price"]) for b in bids) if bids else 0.0
        return best_bid, best_ask
    except Exception:
        REQUEST_TOTAL.labels("wallex", "/v1/depth", "error").inc()
        raise

async def send_telegram(msg: str):
    if not (TELEGRAM_BOT_TOKEN and TELEGRAM_CHAT_ID):
        return {"ok": False, "error": "missing TELEGRAM_BOT_TOKEN or TELEGRAM_CHAT_ID"}
    assert http_client is not None
    url = f"https://api.telegram.org/bot{TELEGRAM_BOT_TOKEN}/sendMessage"
    payload = {"chat_id": TELEGRAM_CHAT_ID, "text": msg}
    try:
        r = await http_client.post(url, json=payload)
        try:
            j = r.json()
        except Exception:
            j = None
        ok = (r.status_code == 200) and (j or {}).get("ok") is True
        return {"ok": ok, "status_code": r.status_code, "body": j or r.text}
    except Exception as e:
        return {"ok": False, "error": str(e)}

async def save_db_ticks_and_spreads(
    pair: str,
    nb_bid: float, nb_ask: float,
    wx_bid: float, wx_ask: float,
    spread_w_buy: float, spread_n_buy: float
):
    if not db_pool:
        return
    async with db_pool.acquire() as con:
        await con.executemany(
            "INSERT INTO ticks(pair, ex, bid, ask) VALUES($1,$2,$3,$4)",
            [
                (pair, "nobitex", nb_bid, nb_ask),
                (pair, "wallex",  wx_bid, wx_ask),
            ],
        )
        await con.executemany(
            "INSERT INTO spreads(pair, direction, spread_pct) VALUES($1,$2,$3)",
            [
                (pair, "Wallex->Nobitex", spread_w_buy),
                (pair, "Nobitex->Wallex", spread_n_buy),
            ],
        )

async def save_db_alert(pair: str, direction: str, diff_value: float, spread_pct: float, sent_ok: bool):
    if not db_pool:
        return
    async with db_pool.acquire() as con:
        await con.execute(
            "INSERT INTO alerts(pair, direction, diff_value, spread_pct, sent_ok) VALUES($1,$2,$3,$4,$5)",
            pair, direction, diff_value, spread_pct, sent_ok
        )

def _is_armed(pair: str, direction: str) -> bool:
    return armed.get((pair, direction), True)

def _disarm(pair: str, direction: str):
    armed[(pair, direction)] = False

def _rearm_if_below_hysteresis(pair: str, direction: str, spread_now: float):
    if spread_now < (ALERT_THRESHOLD_PERCENT - HYSTERESIS_DELTA):
        armed[(pair, direction)] = True

async def poll_once():
    assert http_client is not None
    now_str = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    global last_prices
    for pair in PAIRS:
        nb_bid, nb_ask = await nobitex_stats(pair)
        wx_bid, wx_ask = await wallex_depth(pair)

        BEST_BID.labels("nobitex", pair).set(nb_bid)
        BEST_ASK.labels("nobitex", pair).set(nb_ask)
        BEST_BID.labels("wallex", pair).set(wx_bid)
        BEST_ASK.labels("wallex", pair).set(wx_ask)
        last_prices[pair] = {
            "nobitex": {"bid": nb_bid, "ask": nb_ask},
            "wallex": {"bid": wx_bid, "ask": wx_ask},
        }
        spread_w_buy = compute_spread(wx_ask, nb_bid) 
        spread_n_buy = compute_spread(nb_ask, wx_bid)
        SPREAD_PERCENT.labels(pair, "Wallex->Nobitex").set(spread_w_buy)
        SPREAD_PERCENT.labels(pair, "Nobitex->Wallex").set(spread_n_buy)

        await save_db_ticks_and_spreads(pair, nb_bid, nb_ask, wx_bid, wx_ask, spread_w_buy, spread_n_buy)

        now = time.time()

        k1 = (pair, "Wallex->Nobitex")
        if spread_w_buy >= ALERT_THRESHOLD_PERCENT and _is_armed(*k1):
            if now - last_alert_ts.get(k1, 0) >= ALERT_COOLDOWN_SEC:
                ARB_TOTAL.labels(pair, "Wallex->Nobitex").inc()
                last_alert_ts[k1] = now
                _disarm(*k1)
                diff = nb_bid - wx_ask
                txt = (
                    f"💰 فرصت آربیتراژ کشف شد!\n"
                    f"⏰ زمان: {now_str}\n"
                    f"🔹 جفت‌ارز: {pair}\n"
                    f"🏦 خرید از Wallex: {wx_ask:.2f}\n"
                    f"🏦 فروش در Nobitex: {nb_bid:.2f}\n"
                    f"📈 اختلاف قیمتی: {diff:.2f} ({spread_w_buy:.3f}%)"
                )
                res = await send_telegram(txt)
                await save_db_alert(pair, "Wallex->Nobitex", diff, spread_w_buy, bool(res.get("ok")))
        else:
            _rearm_if_below_hysteresis(*k1, spread_now=spread_w_buy)

        k2 = (pair, "Nobitex->Wallex")
        if spread_n_buy >= ALERT_THRESHOLD_PERCENT and _is_armed(*k2):
            if now - last_alert_ts.get(k2, 0) >= ALERT_COOLDOWN_SEC:
                ARB_TOTAL.labels(pair, "Nobitex->Wallex").inc()
                last_alert_ts[k2] = now
                _disarm(*k2)
                diff = wx_bid - nb_ask
                txt = (
                    f"💰 فرصت آربیتراژ کشف شد!\n"
                    f"⏰ زمان: {now_str}\n"
                    f"🔹 جفت‌ارز: {pair}\n"
                    f"🏦 خرید از Nobitex: {nb_ask:.2f}\n"
                    f"🏦 فروش در Wallex: {wx_bid:.2f}\n"
                    f"📈 اختلاف قیمتی: {diff:.2f} ({spread_n_buy:.3f}%)"
                )
                res = await send_telegram(txt)
                await save_db_alert(pair, "Nobitex->Wallex", diff, spread_n_buy, bool(res.get("ok")))
        else:
            _rearm_if_below_hysteresis(*k2, spread_now=spread_n_buy)

async def loop_runner():
    while True:
        try:
            await poll_once()
        except Exception:
            pass
        await asyncio.sleep(POLL_INTERVAL_SEC)

@app.on_event("startup")
async def on_startup():
    global http_client, run_task, db_pool
    http_client = httpx.AsyncClient(timeout=10.0, follow_redirects=True)

    if DB_URL:
        import asyncpg
        db_pool = await asyncpg.create_pool(DB_URL, min_size=1, max_size=5)
        async with db_pool.acquire() as con:
            await con.execute("""
            CREATE TABLE IF NOT EXISTS ticks (
              id BIGSERIAL PRIMARY KEY,
              ts TIMESTAMPTZ NOT NULL DEFAULT NOW(),
              pair TEXT NOT NULL,
              ex   TEXT NOT NULL,
              bid  DOUBLE PRECISION,
              ask  DOUBLE PRECISION
            );
            CREATE INDEX IF NOT EXISTS idx_ticks_pair_ts ON ticks(pair, ts DESC);
            """)
            await con.execute("""
            CREATE TABLE IF NOT EXISTS spreads (
              id BIGSERIAL PRIMARY KEY,
              ts TIMESTAMPTZ NOT NULL DEFAULT NOW(),
              pair TEXT NOT NULL,
              direction  TEXT NOT NULL,
              spread_pct DOUBLE PRECISION NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_spreads_pair_ts ON spreads(pair, ts DESC);
            """)
            await con.execute("""
            CREATE TABLE IF NOT EXISTS alerts (
              id BIGSERIAL PRIMARY KEY,
              ts TIMESTAMPTZ NOT NULL DEFAULT NOW(),
              pair TEXT NOT NULL,
              direction  TEXT NOT NULL,
              diff_value DOUBLE PRECISION NOT NULL,
              spread_pct DOUBLE PRECISION NOT NULL,
              sent_ok    BOOLEAN NOT NULL DEFAULT FALSE
            );
            """)

    run_task = asyncio.create_task(loop_runner())

@app.on_event("shutdown")
async def on_shutdown():
    global http_client, run_task, db_pool
    if run_task:
        run_task.cancel()
    if http_client:
        await http_client.aclose()
    if db_pool:
        await db_pool.close()

@app.get("/healthz")
async def healthz():
    return {"ok": True, "pairs": PAIRS}

@app.get("/ready")
async def ready():
    ok_http = (http_client is not None)
    ok_db = True
    if DB_URL:
        ok_db = (db_pool is not None)
    return {"ok": (ok_http and ok_db), "http": ok_http, "db": ok_db}

@app.get("/latest")
async def latest():
    return {"pairs": last_prices}

@app.get("/test-alert")
async def test_alert(msg: str = Query("Telegram test OK", max_length=300)):
    res = await send_telegram(msg)
    if not res.get("ok"):
        raise HTTPException(status_code=502, detail=res)
    return res

@app.get("/history")
async def history(pair: str, limit: int = 50):
    if not DB_URL or not db_pool:
        return {"ok": False, "error": "DB not configured"}
    async with db_pool.acquire() as con:
        rows = await con.fetch(
            "SELECT ts, ex, bid, ask FROM ticks WHERE pair=$1 ORDER BY ts DESC LIMIT $2",
            pair.upper(), limit
        )
        return {"ok": True, "rows": [dict(r) for r in rows]}

@app.post("/config")
async def config(
    token: str = Query(""),
    threshold: float | None = Query(default=None),
    pairs: str | None = Query(default=None),
    cooldown: float | None = Query(default=None),
    hysteresis: float | None = Query(default=None),
):
    if not ADMIN_TOKEN or token != ADMIN_TOKEN:
        raise HTTPException(status_code=403, detail="forbidden")
    global ALERT_THRESHOLD_PERCENT, PAIRS, ALERT_COOLDOWN_SEC, HYSTERESIS_DELTA
    if threshold is not None:
        ALERT_THRESHOLD_PERCENT = float(threshold)
    if cooldown is not None:
        ALERT_COOLDOWN_SEC = float(cooldown)
    if hysteresis is not None:
        HYSTERESIS_DELTA = float(hysteresis)
    if pairs:
        PAIRS[:] = [p.strip().upper() for p in pairs.split(",") if p.strip()]
    return {
        "ok": True,
        "threshold": ALERT_THRESHOLD_PERCENT,
        "cooldown": ALERT_COOLDOWN_SEC,
        "hysteresis": HYSTERESIS_DELTA,
        "pairs": PAIRS,
    }
from prometheus_client import Counter, Histogram, Gauge, generate_latest, CONTENT_TYPE_LATEST
from fastapi import Response

@app.get("/metrics")
async def metrics():
    data = generate_latest()
    return Response(content=data, media_type=CONTENT_TYPE_LATEST)
if __name__ == "__main__":
    import uvicorn
    uvicorn.run(
        app,
        host="0.0.0.0",
        port=int(os.getenv("PORT", "8000")),
        log_level="info",
    )