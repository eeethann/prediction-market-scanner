#!/usr/bin/env python3
"""
15-minute Up/Down market collector, v6  (READ-ONLY -- places no trades).

Assets (env ASSETS="BTC,ETH,GOLD" to limit; default BTC,ETH,SOL,XRP,GOLD,WTI):
  crypto      Kalshi KX<ASSET>15M  +  Polymarket <asset>-updown-15m  +  Coinbase spot (reference)
  commodity   Kalshi KX<ASSET>15M  +  Pyth price feed (reference AND Kalshi's settlement source)
              Pyth needs an API key: env PYTH_API_KEY.  Without it the commodity assets still
              collect Kalshi books, trades and settlements; only the reference price is missing.

Kalshi data:  REST order book polled once a second (public), public trade prints polled every
              3 s and aggregated per second and taker side.  If KALSHI_KEY_ID and
              KALSHI_PRIVATE_KEY_FILE are set, the authenticated websocket streams the book and
              trades in real time instead, and REST polling drops to a slow fallback.

v5 latency changes:
  * one Kalshi websocket for the whole run; windows are added/removed with update_subscription
    instead of reconnecting (v4 reconnected up to seven times in the first minute of a window)
  * every window is looked up 60 s BEFORE it starts (both venues list a day ahead) and both the
    Kalshi and the Polymarket subscriptions are opened early, so data starts at the boundary
  * a window is registered as soon as its Kalshi market is known; the Polymarket side attaches
    when Gamma returns it (v4 waited for both, 10-46 s)
  * all SQLite writes go through one writer thread (commit once a second), so the asyncio loop
    never blocks on the SD card
  * feed latency (receive time minus the venue's own timestamp) is sampled per message and
    written once a minute to the `latency` table
  * uvloop and orjson are used when installed

Tables (btc_scanner.db), all with an `asset` column:
  windows   one row per asset x window: tickers, strike, how each venue settled
  ticks     every best-price change on either venue (size-only changes at most 1/s)
  spot      reference price (Coinbase or Pyth), at most twice a second per asset
  checks    one snapshot per second: hedge legs after fees, quote ages, reference price
  trades    Kalshi trade prints aggregated per (second, taker side): count, contracts, price range
  latency   per minute x asset x feed: n, p50, p95, max of (receive time - venue timestamp), seconds
v6 tables (new; nothing above changed):
  poly_trades  every Polymarket trade print (last_trade_price event): venue time, receive time, up/down token,
               price, size, side, fee bps -- so resting orders on Polymarket can be simulated like Kalshi's
  depth        once a second per asset x venue when changed: top 5 YES bids and NO bids as JSON [[price,size],...]
               (Polymarket: the UP token's bids play the role of YES bids, the DOWN token's of NO bids)
  spot2        second reference price, Kraken trades (venue='kraken'), at most twice a second per asset
  runs         one row per collector start: when, version, assets, note (env BTC_RUN_NOTE)
"""

import asyncio
import atexit
import base64
import gc
import json
import logging
import math
import os
import queue
import signal
import socket
import sqlite3
import threading
import time
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler, QueueHandler, QueueListener

import httpx
import websockets

try:
    import orjson

    def loads(s):
        return orjson.loads(s)
except ImportError:                                   # pragma: no cover
    loads = json.loads
try:
    import uvloop
except ImportError:                                   # pragma: no cover
    uvloop = None

HERE = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("BTC_SCANNER_DB", os.path.join(HERE, "btc_scanner.db"))
LOG_PATH = os.environ.get("BTC_SCANNER_LOG", os.path.join(HERE, "btc_scanner.log"))

PYTH = {   # Pyth price-feed ids (hex, no 0x).  Override with env PYTH_FEED_<ASSET>.
    "GOLD": "765d2ba906dbc32ca17cc11f5310a89e9ee1f6420508c63861f2f8ba4ee34bb2",     # Metal.XAU/USD
    "SILVER": "f2fb02c32b055c805e7238d628e5e9dadef274376114eb1f012337cabe93871e",   # Metal.XAG/USD
    "WTI": "f2464139c45f26097e0173b03207c4a490dbd8bf1b72dfbf064eeb832c7c2933",      # Commodities.Index.WTI1M/USD
    "BRENT": "d70cd7dd1d66508e2cc19ebb48327ce824ea075064a068a8711d40c489f33bb9",    # Commodities.Index.BRENT1M/USD
    "NATGAS": "45f95717fbe158e896415d1cea33814d73e54169022a8f7bcbb815ebef92f71c",   # Commodities.Index.NATGAS/USD
}
ALL_ASSETS = {
    "BTC": {"kind": "crypto", "kalshi": "KXBTC15M", "poly": "btc", "coinbase": "BTC-USD", "kraken": "BTC/USD"},
    "ETH": {"kind": "crypto", "kalshi": "KXETH15M", "poly": "eth", "coinbase": "ETH-USD", "kraken": "ETH/USD"},
    "SOL": {"kind": "crypto", "kalshi": "KXSOL15M", "poly": "sol", "coinbase": "SOL-USD", "kraken": "SOL/USD"},
    "XRP": {"kind": "crypto", "kalshi": "KXXRP15M", "poly": "xrp", "coinbase": "XRP-USD", "kraken": "XRP/USD"},
    "DOGE": {"kind": "crypto", "kalshi": "KXDOGE15M", "poly": "doge", "coinbase": "DOGE-USD", "kraken": "DOGE/USD"},
    "HYPE": {"kind": "crypto", "kalshi": "KXHYPE15M", "poly": "hype", "coinbase": "HYPE-USD", "kraken": "HYPE/USD"},
    "BNB": {"kind": "crypto", "kalshi": "KXBNB15M", "poly": "bnb", "coinbase": "BNB-USD", "kraken": "BNB/USD"},
    "GOLD": {"kind": "commodity", "kalshi": "KXGOLD15M"},
    "SILVER": {"kind": "commodity", "kalshi": "KXSILVER15M"},
    "WTI": {"kind": "commodity", "kalshi": "KXWTI15M"},
    "BRENT": {"kind": "commodity", "kalshi": "KXBRENT15M"},
    "NATGAS": {"kind": "commodity", "kalshi": "KXNATGAS15M"},
}
for _a, _cfg in ALL_ASSETS.items():
    if _cfg["kind"] == "commodity":
        _cfg["pyth"] = os.environ.get(f"PYTH_FEED_{_a}", PYTH.get(_a))
_ASSET_NAMES = [a.strip().upper() for a in os.environ.get("ASSETS", "BTC,ETH,SOL,XRP,GOLD,WTI").split(",") if a.strip()]
UNKNOWN_ASSETS = [a for a in _ASSET_NAMES if a not in ALL_ASSETS]
ASSETS = {a: ALL_ASSETS[a] for a in _ASSET_NAMES if a in ALL_ASSETS}

KALSHI = "https://api.elections.kalshi.com/trade-api/v2"
KALSHI_WS_URLS = [u for u in os.environ.get(
    "KALSHI_WS_URLS", "wss://api.elections.kalshi.com/trade-api/ws/v2,wss://external-api-ws.kalshi.com/trade-api/ws/v2"
).split(",") if u]
KALSHI_KEY_ID = os.environ.get("KALSHI_KEY_ID")
KALSHI_PRIVATE_KEY_FILE = os.environ.get("KALSHI_PRIVATE_KEY_FILE")
GAMMA = "https://gamma-api.polymarket.com"
POLY_WS = "wss://ws-subscriptions-clob.polymarket.com/ws/market"
COINBASE_WS = "wss://ws-feed.exchange.coinbase.com"
KRAKEN_WS = "wss://ws.kraken.com/v2"
VERSION = "7.0"
RUN_NOTE = os.environ.get("BTC_RUN_NOTE", "")
DEPTH_LEVELS = 5
PYTH_HERMES = os.environ.get("PYTH_HERMES", "https://hermes.pyth.network")
PYTH_API_KEY = os.environ.get("PYTH_API_KEY")

WINDOW = 900
KALSHI_POLL = 1.0
KALSHI_POLL_WS_OK = 5.0          # REST book poll interval while the websocket is healthy
TRADES_POLL = 3.0
TRADES_POLL_WS_OK = 15.0
WS_HEALTHY_SECS = 10
SNAPSHOT_EVERY = 1.0
SKIP_LAST_SECONDS = 30
MIN_SIZE = 100
FLAG_NET_EDGE = 0.02
PERSIST = 3
HEARTBEAT = 60
SETTLE_EVERY = 60
SETTLE_DELAY = 120
SETTLE_MAX_ATTEMPTS = 120
LOOKUP_FAST = 1.0                # window lookup retry during the first LOOKUP_FAST_SECS of a window
LOOKUP_FAST_SECS = 60
LOOKUP_SLOW = 5.0
PREFETCH_SECS = int(os.environ.get("BTC_PREFETCH_SECS", "60"))   # look the next window up this early
PREFETCH_RETRY = 10.0
STRIKE_POLL = 3.0
STRIKE_POLL_SLOW = 15.0
SPOT_MIN_INTERVAL = 0.5
POLY_FEE_DEFAULT = {"rate": 0.07, "exponent": 1.0}
COMMIT_EVERY = 1.0               # writer thread: commit at least this often ...
COMMIT_ROWS = 2000               # ... or after this many queued rows
CHECKPOINT_EVERY = 20            # explicit PASSIVE checkpoints between transactions (auto-checkpoint is off)
WAL_WARN_EVERY = 300             # seconds between "WAL did not reset" warnings
POLY_SILENCE = 25.0              # reconnect a Polymarket stream that delivers no frame (PONG included) for this long
FEED_SILENCE = 10.0              # a feed_gaps row is written when the current window's book is silent this long
TICK_LAG_MIN = 0.25              # ticks.lag is stored only when receive time minus venue time is at least this
TRADE_PAGES = 40                 # REST trade pages per poll (1000 prints each); only a mid-window restart needs many
SLOW_COMMIT_MS = 250
WAL_LIMIT = 64 * 1024 * 1024
BUSY_TIMEOUT = 15.0              # seconds to wait for the other writer (ladder_scanner) before a batch is retried
WRITER_MAX_BATCH = 200_000       # rows kept for retry before the oldest are dropped
LATENCY_FLUSH = 60
SNAPSHOT_WAIT = 3.0              # seconds to wait for an orderbook_snapshot after add_markets
# Slow-link detector: Kalshi's CloudFront front end sometimes hands out a path that is 3-4x slower (16 ms vs
# 4 ms, seen 2026-11-02) and stays that way for the life of the connection. Reconnecting fixes it.
SLOW_LINK_FACTOR = float(os.environ.get("BTC_SLOW_LINK_FACTOR", "3"))      # p50 must exceed baseline x this ...
SLOW_LINK_FLOOR = float(os.environ.get("BTC_SLOW_LINK_FLOOR_MS", "8")) / 1000   # ... and baseline + this
SLOW_LINK_MINUTES = int(os.environ.get("BTC_SLOW_LINK_MINUTES", "3"))     # consecutive slow minutes
SLOW_LINK_ABS = float(os.environ.get("BTC_SLOW_LINK_ABS_MS", "12")) / 1000  # ... and never below this absolute p50:
# Kalshi's sending_ts_ms comes from whichever server the connection lands on and their clocks differ by a few
# ms (a -2.7 ms minute was recorded 2026-11-03), so a baseline can be unrealistically low
SLOW_LINK_INTERVAL = 900                                                   # at most one such reconnect per 15 min
SLOW_LINK_SETTLE = 180                                                     # ignore the first 3 min of a connection

log = logging.getLogger("scanner")


def setup_logging():
    """Handlers run on their own thread (QueueListener): a write to the SD card or the journal pipe must never
    block the event loop, which is where every feed message is received."""
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    root = logging.getLogger()
    root.setLevel(logging.DEBUG if os.environ.get("BTC_SCANNER_DEBUG") else logging.INFO)
    handlers = [logging.StreamHandler(), RotatingFileHandler(LOG_PATH, maxBytes=5_000_000, backupCount=3)]
    for h in handlers:
        h.setFormatter(fmt)
    q = queue.SimpleQueue()
    root.addHandler(QueueHandler(q))
    listener = QueueListener(q, *handlers, respect_handler_level=True)
    listener.start()
    atexit.register(listener.stop)
    for noisy in ("httpx", "httpcore", "websockets"):
        logging.getLogger(noisy).setLevel(logging.WARNING)


# ---------------- helpers ----------------

def kalshi_fee(p):
    return math.ceil(0.07 * p * (1 - p) * 100) / 100


def poly_fee(p, sched):
    return sched["rate"] * (p * (1 - p)) ** sched["exponent"]


def valid(p):
    return p if p is not None and 0 < p < 1 else None


def as_list(v):
    return json.loads(v) if isinstance(v, str) else (v or [])


def parse_ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp()


def iso(t=None):
    return datetime.fromtimestamp(t or time.time(), timezone.utc).isoformat(timespec="milliseconds")


def fee_schedule(m):
    s = m.get("feeSchedule") or {}
    try:
        return {"rate": float(s.get("rate", POLY_FEE_DEFAULT["rate"])),
                "exponent": float(s.get("exponent", POLY_FEE_DEFAULT["exponent"]))}
    except (TypeError, ValueError):
        return dict(POLY_FEE_DEFAULT)


async def get_json(client, url, **params):
    r = await client.get(url, params=params or None)
    r.raise_for_status()
    return r.json()


async def gamma_market(client, slug):
    for params in ({"slug": slug}, {"slug": slug, "closed": "true"}):
        data = await get_json(client, f"{GAMMA}/markets", **params)
        if data:
            return data[0]
    events = await get_json(client, f"{GAMMA}/events", slug=slug)
    if events and events[0].get("markets"):
        return events[0]["markets"][0]
    return None


async def kalshi_market_for(client, cfg, start):
    """The Kalshi market closing at start+WINDOW, whatever its status (they are listed a day ahead)."""
    end = start + WINDOW
    j = await get_json(client, f"{KALSHI}/markets", series_ticker=cfg["kalshi"],
                       min_close_ts=end - 1, max_close_ts=end + 1, limit=10)
    for m in j.get("markets", []):
        if m.get("close_time") and int(parse_ts(m["close_time"])) == end:
            return m
    return None


async def poly_market_for(client, cfg, start):
    m = await gamma_market(client, f"{cfg['poly']}-updown-15m-{start}")
    if not m:
        return None
    outcomes = [o.lower() for o in as_list(m.get("outcomes"))]
    tokens = as_list(m.get("clobTokenIds"))
    if "up" not in outcomes or "down" not in outcomes or len(tokens) < 2:
        return None
    return {"poly": m.get("slug"), "up_token": tokens[outcomes.index("up")],
            "down_token": tokens[outcomes.index("down")], "fee": fee_schedule(m)}


async def find_window(client, cfg, start):
    """(window dict or None, name of the venue that was missing or None).  The window is returned as
    soon as the Kalshi market exists; the Polymarket fields stay None until Gamma lists it."""
    km = await kalshi_market_for(client, cfg, start)
    if not km:
        return None, "kalshi"
    w = {"start": start, "kalshi": km["ticker"], "strike": km.get("floor_strike"), "status": km.get("status"),
         "poly": None, "up_token": None, "down_token": None, "fee": dict(POLY_FEE_DEFAULT)}
    missing = None
    if cfg.get("poly"):
        p = await poly_market_for(client, cfg, start)
        if p:
            w.update(p)
        else:
            missing = "poly"
    return w, missing


def best_of_book(yes_bids, no_bids):
    """Kalshi books only hold bids. YES ask = 1 - best NO bid (size = that NO bid's size)."""
    yb = max(yes_bids, default=None)
    nb = max(no_bids, default=None)
    return {"yes_bid": yb[0] if yb else None, "no_bid": nb[0] if nb else None,
            "yes_ask": valid(round(1 - nb[0], 4)) if nb else None, "yes_ask_size": nb[1] if nb else 0.0,
            "no_ask": valid(round(1 - yb[0], 4)) if yb else None, "no_ask_size": yb[1] if yb else 0.0}


def levels_from_rest(j):
    """{'yes': {price: size}, 'no': {...}} from a REST orderbook response."""
    ob = j.get("orderbook_fp")
    if ob:
        return {"yes": {round(float(p), 4): float(s) for p, s in ob.get("yes_dollars") or []},
                "no": {round(float(p), 4): float(s) for p, s in ob.get("no_dollars") or []}}
    ob = j.get("orderbook") or {}
    return {"yes": {round(p / 100, 4): float(s) for p, s in ob.get("yes") or []},
            "no": {round(p / 100, 4): float(s) for p, s in ob.get("no") or []}}


def book_best(b):
    return best_of_book(list(b["yes"].items()), list(b["no"].items()))


def parse_kalshi_book(j):
    return book_best(levels_from_rest(j))


def load_kalshi_key():
    """Kalshi API private key (RSA or Ed25519) for the websocket; None when not configured."""
    if not (KALSHI_KEY_ID and KALSHI_PRIVATE_KEY_FILE):
        return None
    from cryptography.hazmat.primitives import serialization
    with open(KALSHI_PRIVATE_KEY_FILE, "rb") as f:
        return serialization.load_pem_private_key(f.read(), password=None)


def kalshi_ws_headers(priv, path="/trade-api/ws/v2"):
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import ed25519, padding
    ts = str(int(time.time() * 1000))
    msg = (ts + "GET" + path).encode()
    if isinstance(priv, ed25519.Ed25519PrivateKey):
        sig = priv.sign(msg)                       # Ed25519 keys sign the message directly
    else:                                          # RSA keys: RSA-PSS with SHA-256
        sig = priv.sign(msg, padding.PSS(mgf=padding.MGF1(hashes.SHA256()),
                                         salt_length=padding.PSS.DIGEST_LENGTH), hashes.SHA256())
    return {"KALSHI-ACCESS-KEY": KALSHI_KEY_ID, "KALSHI-ACCESS-SIGNATURE": base64.b64encode(sig).decode(),
            "KALSHI-ACCESS-TIMESTAMP": ts}


# ---------------- storage ----------------

SCHEMA = """
    CREATE TABLE IF NOT EXISTS windows (
        asset TEXT NOT NULL DEFAULT 'BTC', start INTEGER NOT NULL,
        kalshi TEXT, poly TEXT, up_token TEXT, down_token TEXT,
        poly_fee_rate REAL, poly_fee_exp REAL, spot_open REAL, spot_close REAL,
        kalshi_up INTEGER, poly_up INTEGER, kalshi_settled TEXT, poly_settled TEXT,
        settle_attempts INTEGER DEFAULT 0, found_at TEXT, strike REAL, kind TEXT,
        PRIMARY KEY (asset, start));
    CREATE TABLE IF NOT EXISTS ticks (
        t REAL, start INTEGER, venue TEXT,
        yes_ask REAL, yes_ask_size REAL, no_ask REAL, no_ask_size REAL, yes_bid REAL, no_bid REAL,
        asset TEXT NOT NULL DEFAULT 'BTC', lag REAL);
    CREATE INDEX IF NOT EXISTS idx_ticks_asset ON ticks(asset, start, venue, t);
    CREATE TABLE IF NOT EXISTS spot (t REAL, price REAL, asset TEXT NOT NULL DEFAULT 'BTC');
    CREATE INDEX IF NOT EXISTS idx_spot_asset ON spot(asset, t);
    CREATE TABLE IF NOT EXISTS checks (
        ts TEXT, t REAL, start INTEGER, secs_left INTEGER, direction TEXT,
        up_price REAL, down_price REAL, up_size REAL, down_size REAL, gross REAL, net REAL,
        kalshi_age REAL, poly_age REAL, spot REAL, asset TEXT NOT NULL DEFAULT 'BTC');
    CREATE INDEX IF NOT EXISTS idx_checks_asset ON checks(asset, start);
    CREATE TABLE IF NOT EXISTS trades (
        asset TEXT NOT NULL, start INTEGER NOT NULL, t INTEGER NOT NULL, taker TEXT NOT NULL,
        n INTEGER NOT NULL, qty REAL NOT NULL, yes_min REAL NOT NULL, yes_max REAL NOT NULL, pq REAL NOT NULL,
        PRIMARY KEY (asset, start, t, taker));
    CREATE TABLE IF NOT EXISTS latency (
        t INTEGER, asset TEXT, feed TEXT, n INTEGER, p50 REAL, p95 REAL, max REAL,
        PRIMARY KEY (asset, feed, t));
    CREATE TABLE IF NOT EXISTS poly_trades (
        asset TEXT NOT NULL, start INTEGER NOT NULL, t REAL, recv REAL, token TEXT,
        price REAL, size REAL, side TEXT, fee_bps REAL);
    CREATE INDEX IF NOT EXISTS idx_poly_trades ON poly_trades(asset, start, t);
    CREATE TABLE IF NOT EXISTS depth (
        t REAL, asset TEXT NOT NULL, start INTEGER NOT NULL, venue TEXT NOT NULL, yes_bids TEXT, no_bids TEXT);
    CREATE INDEX IF NOT EXISTS idx_depth ON depth(asset, start, t);
    CREATE TABLE IF NOT EXISTS spot2 (t REAL, price REAL, asset TEXT NOT NULL, venue TEXT NOT NULL DEFAULT 'kraken');
    CREATE INDEX IF NOT EXISTS idx_spot2 ON spot2(asset, t);
    CREATE TABLE IF NOT EXISTS runs (started TEXT, version TEXT, assets TEXT, note TEXT);
    CREATE TABLE IF NOT EXISTS trade_px (
        asset TEXT NOT NULL, start INTEGER NOT NULL, t INTEGER NOT NULL, taker TEXT NOT NULL, price REAL NOT NULL,
        n INTEGER NOT NULL, qty REAL NOT NULL, t_first REAL NOT NULL, t_last REAL NOT NULL,
        PRIMARY KEY (asset, start, t, taker, price)) WITHOUT ROWID;
    CREATE TABLE IF NOT EXISTS feed_gaps (
        asset TEXT NOT NULL, venue TEXT NOT NULL, start INTEGER, t_down REAL NOT NULL, t_up REAL NOT NULL, reason TEXT);
    CREATE INDEX IF NOT EXISTS idx_feed_gaps ON feed_gaps(asset, venue, t_down);
"""


def init_db():
    db = sqlite3.connect(DB_PATH)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.execute(f"PRAGMA journal_size_limit={WAL_LIMIT}")
    db.executescript(SCHEMA)
    cols = {r[1] for r in db.execute("PRAGMA table_info(windows)")}
    for col, typ in (("strike", "REAL"), ("kind", "TEXT")):
        if col not in cols:
            db.execute(f"ALTER TABLE windows ADD COLUMN {col} {typ}")
    db.execute("UPDATE windows SET kind='crypto' WHERE kind IS NULL AND poly IS NOT NULL")
    if "lag" not in {r[1] for r in db.execute("PRAGMA table_info(ticks)")}:
        db.execute("ALTER TABLE ticks ADD COLUMN lag REAL")
    db.commit()
    db.close()


class Writer(threading.Thread):
    """The only connection that writes.  Everything else enqueues (sql, params); this thread executes
    and commits once a second, so the asyncio loop never waits on the SD card."""

    def __init__(self, path):
        super().__init__(name="db-writer", daemon=True)
        self.path = path
        self.q = queue.Queue()
        self._stop = threading.Event()
        self.depth = 0
        self.last_commit_ms = 0.0
        self.max_commit_ms = 0.0
        self.commits = 0
        self.rows = 0
        self.slow, self.slow_logged = 0, 0.0
        self.wal_mb, self.wal_warned = 0.0, 0.0

    def wal_bytes(self):
        try:
            return os.path.getsize(self.path + "-wal")
        except OSError:
            return 0

    def execute(self, sql, params=()):
        self.q.put((sql, params))

    def close(self, timeout=20):
        self._stop.set()
        self.join(timeout)
        if self.is_alive():
            log.error("db writer did not finish within %ss (%d rows queued)", timeout, self.q.qsize())

    def run(self):
        try:
            self._run()
        except Exception:
            log.exception("db writer crashed")

    def _run(self):
        db = sqlite3.connect(self.path, timeout=BUSY_TIMEOUT)
        db.execute("PRAGMA journal_mode=WAL")
        db.execute("PRAGMA synchronous=NORMAL")
        db.execute(f"PRAGMA journal_size_limit={WAL_LIMIT}")
        db.execute(f"PRAGMA busy_timeout={int(BUSY_TIMEOUT * 1000)}")
        # No automatic checkpoint inside commit(): past a few GB that was the 500 ms "slow commit" on the SD card.
        # The writer checkpoints itself every CHECKPOINT_EVERY s, outside any transaction, so commits stay short.
        db.execute("PRAGMA wal_autocheckpoint=0")
        last_commit = last_ckpt = time.time()
        batch = []          # rows wait here, outside any transaction, so the write lock is held only for the burst
        pending = 0
        while True:
            try:
                batch.append(self.q.get(timeout=0.2))
            except queue.Empty:
                pass
            while len(batch) < COMMIT_ROWS:            # drain whatever else is queued without blocking
                try:
                    batch.append(self.q.get_nowait())
                except queue.Empty:
                    break
            now = time.time()
            stopping = self._stop.is_set() and self.q.empty()
            if batch and (now - last_commit >= COMMIT_EVERY or len(batch) >= COMMIT_ROWS or stopping):
                t0 = time.time()
                try:
                    db.execute("BEGIN")
                    for sql, params in batch:
                        try:
                            db.execute(sql, params)
                        except sqlite3.OperationalError as e:
                            if "locked" in str(e) or "busy" in str(e):
                                raise
                            log.error("db write: %s | %s", e, sql.strip()[:70])
                        except sqlite3.Error as e:
                            log.error("db write: %s | %s", e, sql.strip()[:70])
                    db.commit()
                    pending = len(batch)
                    batch = []
                except sqlite3.OperationalError as e:        # the other writer (ladder) held the lock: keep the batch
                    db.rollback()
                    pending = 0
                    if len(batch) > WRITER_MAX_BATCH:
                        log.error("db write: %s; dropping %d oldest queued rows", e, len(batch) - WRITER_MAX_BATCH)
                        batch = batch[-WRITER_MAX_BATCH:]
                    elif now - self.slow_logged >= 60:
                        log.warning("db write: %s; %d rows kept for retry", e, len(batch))
                        self.slow_logged = now
                ms = (time.time() - t0) * 1000
                self.last_commit_ms, self.commits, self.rows = ms, self.commits + 1, self.rows + pending
                self.max_commit_ms = max(self.max_commit_ms, ms)
                if ms > SLOW_COMMIT_MS:
                    self.slow += 1
                    if now - self.slow_logged >= 60:
                        log.warning("slow commit: %.0f ms for %d rows (queue %d); %d slow commits in the last minute",
                                    ms, pending, self.q.qsize(), self.slow)
                        self.slow, self.slow_logged = 0, now
                last_commit = now
            if now - last_ckpt >= CHECKPOINT_EVERY and not batch:     # only between transactions, else SQLITE_LOCKED
                last_ckpt = now
                try:
                    t0 = time.time()
                    r = db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
                    log.debug("wal_checkpoint: busy=%s log=%s checkpointed=%s (%.0f ms)", *r, (time.time() - t0) * 1000)
                    wal = self.wal_bytes()
                    if wal > 2 * WAL_LIMIT:
                        # PASSIVE only backfills; the file restarts only when a writer begins with nothing left to
                        # backfill and no reader pinned.  If that keeps not happening, force it (waits <= 2 s).
                        db.execute("PRAGMA busy_timeout=2000")
                        try:
                            r = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
                        finally:
                            db.execute(f"PRAGMA busy_timeout={int(BUSY_TIMEOUT * 1000)}")
                        if now - self.wal_warned >= WAL_WARN_EVERY:
                            self.wal_warned = now
                            log.warning("WAL was %.0f MB after a passive checkpoint; TRUNCATE busy=%s, %.0f MB now (%.0f ms)",
                                        wal / 1e6, r[0], self.wal_bytes() / 1e6, (time.time() - t0) * 1000)
                    self.wal_mb = self.wal_bytes() / 1e6
                except sqlite3.Error as e:
                    log.warning("wal_checkpoint: %s", e)
            self.depth = self.q.qsize() + len(batch)
            if stopping and not batch:
                break
        db.close()
        log.info("db writer stopped: %d commits, %d rows, slowest commit %.0f ms", self.commits, self.rows, self.max_commit_ms)


class LatencyMeter:
    """Receive time minus the venue's own timestamp, per asset and feed; one row a minute."""

    FEEDS = (("kalshi", "k"), ("poly", "p"), ("coinbase", "cb"), ("kraken", "kr"), ("pyth", "py"))

    def __init__(self, writer):
        self.w = writer
        self.samples = {}
        self.p50 = {}
        self.p95 = {}
        self.mx = {}
        self.minute = int(time.time()) // LATENCY_FLUSH * LATENCY_FLUSH

    def add(self, asset, feed, recv, sent):
        if sent is None:
            return
        self.samples.setdefault((asset, feed), []).append(recv - sent)

    def flush(self, now, force=False):
        minute = int(now) // LATENCY_FLUSH * LATENCY_FLUSH
        if minute == self.minute and not force:
            return
        for (asset, feed), xs in self.samples.items():
            if not xs:
                continue
            xs.sort()
            n = len(xs)
            p50, p95 = xs[n // 2], xs[min(n - 1, int(n * 0.95))]
            self.p50[(asset, feed)] = p50
            self.p95[(asset, feed)] = p95
            self.mx[(asset, feed)] = xs[-1]
            self.w.execute("INSERT OR REPLACE INTO latency VALUES (?,?,?,?,?,?,?)",
                           (self.minute, asset, feed, n, round(p50, 4), round(p95, 4), round(xs[-1], 4)))
        self.samples = {}
        self.minute = minute

    def note(self, asset):
        parts = [f"{short}={1000 * self.p50[(asset, feed)]:.0f}ms" for feed, short in self.FEEDS if (asset, feed) in self.p50]
        lp = self.p95.get(("PI", "loop"))
        if lp is not None:
            parts.append(f"loop p95={1000 * lp:.0f}ms max={1000 * self.mx[('PI', 'loop')]:.0f}ms")
        return " ".join(parts) if parts else "n/a"


LOOP_PROBE = 0.2    # seconds between event-loop stall probes


async def loop_lag_task():
    """Measures how late the event loop wakes a 200 ms timer: the Pi-side part of feed latency (GC, GIL,
    a blocked write). Stored as asset PI / feed loop in the latency table; p95 and max in the heartbeat."""
    while True:
        due = time.time() + LOOP_PROBE
        await asyncio.sleep(LOOP_PROBE)
        now = time.time()
        METER.add("PI", "loop", now, due)
        METER.flush(now)


def nodelay(ws):
    """websockets' asyncio client leaves Nagle on; disable it so our sends (subscriptions, pongs) go out at once."""
    try:
        sock = ws.transport.get_extra_info("socket")
        sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
    except Exception as e:
        log.debug("nodelay: %s", e)


class LinkWatch:
    """Per-minute check of the Kalshi feed's pooled median latency against the best minute ever seen."""

    def __init__(self):
        self.baseline = None
        self.slow = 0
        self.last_reconnect = float('-inf')
        self.last_minute = None

    def check(self, minute, p50s, now, connected_t):
        """p50s: last flushed minute's per-asset Kalshi p50 (s). Returns a reason string when a reconnect is due."""
        if minute == self.last_minute or not p50s:
            return None
        self.last_minute = minute
        xs = sorted(p50s)
        cur = xs[len(xs) // 2]
        if cur > 0:                 # a minute of venue clock skew (negative p50) must not become the baseline
            self.baseline = cur if self.baseline is None else min(self.baseline, cur)
        if self.baseline is None:
            return None
        limit = max(self.baseline * SLOW_LINK_FACTOR, self.baseline + SLOW_LINK_FLOOR, SLOW_LINK_ABS)
        self.slow = self.slow + 1 if cur > limit else 0
        if (self.slow >= SLOW_LINK_MINUTES and now - connected_t >= SLOW_LINK_SETTLE
                and now - self.last_reconnect >= SLOW_LINK_INTERVAL):
            self.last_reconnect = now
            self.slow = 0
            return (f"Kalshi link slow: p50 {1000 * cur:.1f} ms vs baseline {1000 * self.baseline:.1f} ms "
                    f"for {SLOW_LINK_MINUTES} min; reconnecting on the other endpoint")
        return None


LINK = LinkWatch()

WRITER = None       # type: Writer
METER = None        # type: LatencyMeter
KALSHI_BOOKS = {}   # ticker -> {'yes': {price: size}, 'no': {...}}, kept by the websocket task
POLY_TRADE_SAMPLE_LOGGED = False


# ---------------- per-asset collector ----------------

class AssetCollector:
    def __init__(self, asset, cfg, db, rdb, client):
        self.asset, self.cfg, self.db, self.rdb, self.client = asset, cfg, db, rdb, client
        self.window = None
        self.next_window = None
        self.kalshi = None
        self.kalshi_changed = self.poly_changed = 0.0
        self.kalshi_ws_t = 0.0                      # last time the websocket updated this book
        self.books = {}
        self.spot = None
        self.spot_t = self.spot_written = 0.0
        self.spot_open_set = False
        self.run = {"A": 0, "B": 0}
        self.last_heartbeat = self.last_settle = 0.0
        self.last_tick = {}
        self.trade_ids = set()
        self.trade_agg = {}                         # (sec, taker) -> [n, qty, min, max, pq]
        self.trade_px = {}                          # (sec, taker, yes price) -> [n, qty, first print time, last]
        self.rest_synced_t = 0.0                    # REST prints of the current window are complete up to here
        self.trade_floor = 0.0                      # after a restart: earlier seconds are already in the table
        self.kalshi_gap = None                      # (t_down, reason) while the Kalshi websocket is down
        self.spot2_written = {}                     # venue -> last write time
        self.last_depth = {}                        # venue -> (yes_json, no_json)

    @property
    def has_poly(self):
        return bool(self.cfg.get("poly"))

    def ws_ok(self, now):
        return now - self.kalshi_ws_t < WS_HEALTHY_SECS

    # ----- reference price (Coinbase or Pyth) -----
    def on_spot(self, price, now):
        self.spot, self.spot_t = price, now
        if now - self.spot_written >= SPOT_MIN_INTERVAL:
            self.spot_written = now
            self.db.execute("INSERT INTO spot VALUES (?,?,?)", (now, price, self.asset))

    def on_spot2(self, venue, price, now):
        """Second reference feed (Kraken): its own table, so `spot` stays the single reference for analysis."""
        if now - self.spot2_written.get(venue, 0.0) >= SPOT_MIN_INTERVAL:
            self.spot2_written[venue] = now
            self.db.execute("INSERT INTO spot2 VALUES (?,?,?,?)", (now, price, self.asset, venue))

    def window_for_token(self, token):
        for w in (self.window, self.next_window):
            if w and token in (w.get("up_token"), w.get("down_token")):
                return w
        return None

    def on_poly_trade(self, m, now):
        """A Polymarket last_trade_price event: one print on the UP or DOWN token of the current or next window."""
        w = self.window_for_token(m.get("asset_id"))
        if w is None:
            return
        try:
            ts = m.get("timestamp")
            t = float(ts) / 1000 if ts else now
            if t > 1e11:                            # some feeds send microseconds
                t /= 1000
            self.db.execute("INSERT INTO poly_trades VALUES (?,?,?,?,?,?,?,?,?)",
                            (self.asset, w["start"], t, now, "up" if m["asset_id"] == w["up_token"] else "down",
                             float(m["price"]), float(m.get("size") or 0), (m.get("side") or "").upper() or None,
                             float(m["fee_rate_bps"]) if m.get("fee_rate_bps") not in (None, "") else None))
        except (TypeError, ValueError, KeyError) as e:
            log.debug("[%s] poly trade print skipped (%s): %s", self.asset, e, m)

    @staticmethod
    def _top(levels, n=DEPTH_LEVELS):
        live = sorted(((p, s) for p, s in levels.items() if s > 0), reverse=True)[:n]   # Polymarket keeps 0-size levels
        return json.dumps([[p, round(s, 2)] for p, s in live], separators=(",", ":"))

    def write_depth(self, now):
        """Top DEPTH_LEVELS bids per side, once a second per venue, only when the levels changed."""
        w = self.window
        if not w:
            return
        kb = KALSHI_BOOKS.get(w["kalshi"])
        books = []
        if kb is not None:
            books.append(("kalshi", kb["yes"], kb["no"]))
        if w.get("up_token"):
            up, down = self.books.get(w["up_token"]), self.books.get(w["down_token"])
            if up is not None and down is not None:
                books.append(("poly", up["bids"], down["bids"]))
        for venue, yes_bids, no_bids in books:
            cur = (self._top(yes_bids), self._top(no_bids))
            if self.last_depth.get(venue) != cur:
                self.last_depth[venue] = cur
                self.db.execute("INSERT INTO depth VALUES (?,?,?,?,?,?)", (now, self.asset, w["start"], venue, *cur))

    def feed_gap(self, venue, t_down, t_up, reason):
        """One row per hole in a feed, so analysis can tell a quiet book from a dead one."""
        w = self.window
        self.db.execute("INSERT INTO feed_gaps VALUES (?,?,?,?,?,?)",
                        (self.asset, venue, w["start"] if w else None, t_down, t_up, (reason or "")[:120]))

    def write_tick(self, venue, now, yes_ask, yes_size, no_ask, no_size, yes_bid, no_bid, lag=None):
        prices = (yes_ask, no_ask, yes_bid, no_bid)
        sizes = (yes_size, no_size)
        last = self.last_tick.get(venue)
        price_changed = last is None or last[0] != prices
        if not price_changed and (last[1] == sizes or now - last[2] < 1.0):
            return False
        self.last_tick[venue] = (prices, sizes, now)
        self.db.execute("INSERT INTO ticks VALUES (?,?,?,?,?,?,?,?,?,?,?)",
                        (now, self.window["start"], venue, yes_ask, yes_size, no_ask, no_size,
                         yes_bid, no_bid, self.asset,
                         round(lag, 3) if lag is not None and lag >= TICK_LAG_MIN else None))
        return price_changed

    def apply_kalshi_book(self, book, now, via_ws=False, lag=None):
        if not self.window:
            return
        self.kalshi = book
        if via_ws:
            if self.kalshi_gap is not None:
                self.feed_gap("kalshi", self.kalshi_gap[0], now, self.kalshi_gap[1])
                self.kalshi_gap = None
            self.kalshi_ws_t = now
        if self.write_tick("kalshi", now, book["yes_ask"], book["yes_ask_size"], book["no_ask"],
                           book["no_ask_size"], book["yes_bid"], book["no_bid"], lag):
            self.kalshi_changed = now

    # ----- Kalshi trade prints, aggregated per second and taker side -----
    def on_trade(self, trade_id, t, yes_price, count, taker):
        if not self.window or trade_id in self.trade_ids or t < max(self.window["start"] - 5, self.trade_floor):
            return
        self.trade_ids.add(trade_id)
        pk = (int(t), taker, round(yes_price, 4))
        p = self.trade_px.get(pk)
        if p is None:
            self.trade_px[pk] = [1, count, t, t]
        else:
            p[0] += 1
            p[1] += count
            p[2] = min(p[2], t)
            p[3] = max(p[3], t)
        key = (int(t), taker)
        a = self.trade_agg.get(key)
        if a is None:
            self.trade_agg[key] = [1, count, yes_price, yes_price, yes_price * count]
        else:
            a[0] += 1
            a[1] += count
            a[2] = min(a[2], yes_price)
            a[3] = max(a[3], yes_price)
            a[4] += yes_price * count

    def flush_trades(self, now, force=False):
        if not self.window:
            self.trade_agg, self.trade_px = {}, {}
            return
        start = self.window["start"]
        for key in [k for k in self.trade_px if force or k[0] < now - 3]:
            n, qty, first, last = self.trade_px.pop(key)
            self.db.execute("""INSERT INTO trade_px VALUES (?,?,?,?,?,?,?,?,?)
                               ON CONFLICT(asset, start, t, taker, price) DO UPDATE SET
                               n=n+excluded.n, qty=qty+excluded.qty, t_first=MIN(t_first, excluded.t_first),
                               t_last=MAX(t_last, excluded.t_last)""",
                            (self.asset, start, key[0], key[1], key[2], n, qty, round(first, 4), round(last, 4)))
        for key in [k for k in self.trade_agg if force or k[0] < now - 3]:
            n, qty, lo, hi, pq = self.trade_agg.pop(key)
            self.db.execute("""INSERT INTO trades VALUES (?,?,?,?,?,?,?,?,?)
                               ON CONFLICT(asset, start, t, taker) DO UPDATE SET
                               n=n+excluded.n, qty=qty+excluded.qty, yes_min=MIN(yes_min, excluded.yes_min),
                               yes_max=MAX(yes_max, excluded.yes_max), pq=pq+excluded.pq""",
                            (self.asset, start, key[0], key[1], n, qty, lo, hi, pq))

    def ingest_trade_msg(self, m, ticker=None):
        """Accepts a REST trade object or a websocket trade msg.  Prints for a ticker other than the
        current window's (e.g. the pre-subscribed next window) are ignored."""
        if ticker and (not self.window or self.window["kalshi"] != ticker):
            return
        if m.get("ts_ms"):
            t = m["ts_ms"] / 1000
        elif isinstance(m.get("ts"), (int, float)):
            t = float(m["ts"])
        else:
            t = parse_ts(m["created_time"])
        taker = m.get("taker_outcome_side") or m.get("taker_side")
        if taker not in ("yes", "no"):
            return
        yes_price = float(m["yes_price_dollars"]) if m.get("yes_price_dollars") is not None else (m.get("yes_price") or 0) / 100
        count = float(m["count_fp"]) if m.get("count_fp") is not None else float(m.get("count") or 0)
        self.on_trade(m["trade_id"], t, yes_price, count, taker)

    async def trades_task(self, offset):
        await asyncio.sleep(offset)
        while True:
            t0 = time.time()
            w = self.window
            interval = TRADES_POLL_WS_OK if self.ws_ok(t0) else TRADES_POLL
            if w:
                try:
                    # The floor follows REST coverage only: a websocket print must not move it, or the prints
                    # of a websocket gap (and of the second before a window is adopted) are never fetched.
                    cursor, pages, complete = None, 0, False
                    floor_t = max(w["start"], self.rest_synced_t - 5, self.trade_floor)
                    while pages < TRADE_PAGES:
                        params = {"ticker": w["kalshi"], "limit": 1000, "min_ts": int(floor_t)}
                        if cursor:
                            params["cursor"] = cursor
                        for attempt in range(8):        # a long catch-up must survive a 429 without starting over
                            try:
                                j = await get_json(self.client, f"{KALSHI}/markets/trades", **params)
                                break
                            except httpx.HTTPStatusError as e:
                                if e.response.status_code != 429 or attempt == 7:
                                    raise
                                await asyncio.sleep(1.0 + attempt)
                        pages += 1
                        trades = j.get("trades") or []
                        if self.window is w:
                            for tr in trades:
                                self.ingest_trade_msg(tr, w["kalshi"])
                        cursor = j.get("cursor")
                        if not cursor or len(trades) < 1000:
                            complete = True
                            break
                        if self.window is not w:
                            break
                        await asyncio.sleep(0.15)        # pace multi-page catch-ups (restart, outage)
                    if self.window is w and (complete or pages >= TRADE_PAGES):
                        # Pages come newest first, so a capped pass still covers everything recent: move on rather
                        # than refetch the same 40 pages every poll.  The older part stays missing (a first start
                        # late in a busy window, or an outage longer than about ten minutes).
                        if not complete and trades:
                            log.warning("[%s] trades backfill capped at %d pages: prints from +%.0f s to +%.0f s of window %s are missing",
                                        self.asset, pages, floor_t - w["start"],
                                        parse_ts(trades[-1]["created_time"]) - w["start"], w["start"])
                        self.rest_synced_t = t0
                except httpx.HTTPStatusError as e:
                    if e.response.status_code == 429:
                        log.warning("[%s] Kalshi rate limit on trades; pausing 15s", self.asset)
                        await asyncio.sleep(15)
                    else:
                        log.error("[%s] Kalshi trades HTTP %s", self.asset, e.response.status_code)
                except Exception as e:
                    log.error("[%s] trades_task: %s: %s", self.asset, type(e).__name__, e)
            await asyncio.sleep(max(0.0, interval - (time.time() - t0)))

    # ----- window management -----
    def adopt(self, w, now, prefetched):
        start = w["start"]
        self.trade_floor = 0.0
        try:
            m = self.rdb.execute("SELECT MAX(t) FROM trades WHERE asset=? AND start=?", (self.asset, start)).fetchone()[0]
        except sqlite3.Error:
            m = None
        if m is not None:                           # rows from before a restart: redo the last 3 s, keep the rest
            self.trade_floor = float(m - 3)
            for tbl in ("trades", "trade_px"):
                self.db.execute(f"DELETE FROM {tbl} WHERE asset=? AND start=? AND t>=?", (self.asset, start, m - 3))
            log.info("[%s] window %s already has trades up to +%ds; refetching from +%ds", self.asset, start,
                     m - start, m - 3 - start)
        self.db.execute("""INSERT OR IGNORE INTO windows (asset, start, kalshi, poly, up_token, down_token,
                           poly_fee_rate, poly_fee_exp, spot_open, found_at, strike, kind)
                           VALUES (?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (self.asset, start, w["kalshi"], w["poly"], w["up_token"], w["down_token"],
                         w["fee"]["rate"], w["fee"]["exponent"], None, iso(now), w["strike"], self.cfg["kind"]))
        if w["strike"] is not None:                 # row may pre-exist from before a restart
            self.db.execute("UPDATE windows SET strike=? WHERE asset=? AND start=? AND strike IS NULL",
                            (w["strike"], self.asset, start))
        if w["up_token"]:
            self.db.execute("""UPDATE windows SET poly=?, up_token=?, down_token=?, poly_fee_rate=?, poly_fee_exp=?
                               WHERE asset=? AND start=? AND poly IS NULL""",
                            (w["poly"], w["up_token"], w["down_token"], w["fee"]["rate"], w["fee"]["exponent"],
                             self.asset, start))
        self.window = w
        self.kalshi = None
        self.last_depth = {}
        self.kalshi_changed = self.poly_changed = now
        self.spot_open_set = False
        note = f"  ref={self.spot}"
        if w["strike"] and self.spot:
            note = f"  strike={w['strike']} ref={self.spot} ({100 * (self.spot / w['strike'] - 1):+.3f}%)"
        log.info("[%s] New window %s: %s <-> %s  (%s, %+.1fs after the boundary)%s", self.asset, start, w["kalshi"],
                 w["poly"] or ("Polymarket pending" if self.has_poly else "Kalshi only"),
                 "prefetched" if prefetched else "looked up", now - start, note)
        b = KALSHI_BOOKS.get(w["kalshi"])           # the websocket may already hold this window's book
        if b is not None:
            self.apply_kalshi_book(book_best(b), now, via_ws=True)

    def attach_poly(self, p, now):
        w = self.window
        w.update(p)
        self.db.execute("""UPDATE windows SET poly=?, up_token=?, down_token=?, poly_fee_rate=?, poly_fee_exp=?
                           WHERE asset=? AND start=?""",
                        (p["poly"], p["up_token"], p["down_token"], p["fee"]["rate"], p["fee"]["exponent"],
                         self.asset, w["start"]))
        self.poly_changed = now
        log.info("[%s] Polymarket market attached to window %s: %s (%+.1fs after the boundary)",
                 self.asset, w["start"], p["poly"], now - w["start"])

    async def window_task(self, offset):
        await asyncio.sleep(offset)
        last_lookup = last_wait_log = last_strike = last_poly = last_prefetch = 0.0
        while True:
            try:
                now = time.time()
                start = int(now) - int(now) % WINDOW
                if self.window and self.window["start"] != start:
                    old = self.window
                    self.flush_trades(now, force=True)
                    self.db.execute("UPDATE windows SET spot_close=? WHERE asset=? AND start=?",
                                    (self.spot, self.asset, old["start"]))
                    self.summary(old["start"])
                    self.window, self.kalshi = None, None
                    for tok in (old.get("up_token"), old.get("down_token")):
                        self.books.pop(tok, None)
                    self.run = {"A": 0, "B": 0}
                    self.last_tick = {}
                    self.trade_ids = set()
                    self.rest_synced_t = 0.0
                    self.trade_floor = 0.0
                if self.window is None:
                    nw = self.next_window
                    if nw and nw["start"] == start:
                        self.next_window = None
                        self.adopt(nw, now, prefetched=True)
                    else:
                        if nw and nw["start"] < start:
                            self.next_window = None
                        interval = LOOKUP_FAST if now - start < LOOKUP_FAST_SECS else LOOKUP_SLOW
                        if now - last_lookup >= interval:
                            last_lookup = now
                            w, missing = await find_window(self.client, self.cfg, start)
                            if w:
                                self.adopt(w, time.time(), prefetched=False)
                            else:
                                log.debug("[%s] window %s not listed on %s yet", self.asset, start, missing)
                                if now - last_wait_log >= HEARTBEAT:
                                    last_wait_log = now
                                    log.info("[%s] Waiting for window %s to be listed on %s", self.asset, start, missing)
                w = self.window
                if w:
                    if self.has_poly and not w.get("up_token"):
                        interval = LOOKUP_FAST if now - start < LOOKUP_FAST_SECS else LOOKUP_SLOW
                        if now - last_poly >= interval:
                            last_poly = now
                            p = await poly_market_for(self.client, self.cfg, start)
                            if p and self.window is w:
                                self.attach_poly(p, time.time())
                            else:
                                log.debug("[%s] Polymarket market for %s not listed yet", self.asset, start)
                    if not self.spot_open_set and self.spot is not None and now - start < 60:
                        self.spot_open_set = True
                        self.db.execute("UPDATE windows SET spot_open=? WHERE asset=? AND start=? AND spot_open IS NULL",
                                        (self.spot, self.asset, start))
                    if w["strike"] is None:
                        # Kalshi sets the strike (price at the open) a few seconds after the window opens
                        interval = STRIKE_POLL if now - start < LOOKUP_FAST_SECS else STRIKE_POLL_SLOW
                        if now - last_strike >= interval and now >= start:
                            last_strike = now
                            m = (await get_json(self.client, f"{KALSHI}/markets/{w['kalshi']}"))["market"]
                            if m.get("floor_strike") is not None and self.window is w:
                                w["strike"] = m["floor_strike"]
                                self.db.execute("UPDATE windows SET strike=? WHERE asset=? AND start=?",
                                                (m["floor_strike"], self.asset, start))
                                log.info("[%s] Strike for window %s: %s (%+.1fs after the boundary)",
                                         self.asset, start, m["floor_strike"], time.time() - start)
                    nxt = start + WINDOW
                    if (nxt - now <= PREFETCH_SECS and (self.next_window is None or self.next_window["start"] != nxt)
                            and now - last_prefetch >= PREFETCH_RETRY):
                        last_prefetch = now
                        nw, missing = await find_window(self.client, self.cfg, nxt)
                        if nw:
                            self.next_window = nw
                            log.info("[%s] Prefetched next window %s: %s <-> %s (%s)", self.asset, nxt, nw["kalshi"],
                                     nw["poly"] or ("Polymarket pending" if self.has_poly else "Kalshi only"), nw.get("status"))
                        else:
                            log.debug("[%s] next window %s not listed on %s yet", self.asset, nxt, missing)
                    elif self.next_window and not self.next_window.get("up_token") and self.has_poly \
                            and now - last_prefetch >= PREFETCH_RETRY:
                        last_prefetch = now
                        p = await poly_market_for(self.client, self.cfg, nxt)
                        if p and self.next_window and self.next_window["start"] == nxt:
                            self.next_window.update(p)
                            log.info("[%s] Prefetched Polymarket market for %s: %s", self.asset, nxt, p["poly"])
                if now - self.last_settle >= SETTLE_EVERY:
                    self.last_settle = now
                    await self.settle(now)
            except Exception as e:
                log.error("[%s] window_task: %s: %s", self.asset, type(e).__name__, e)
            await asyncio.sleep(min(1.0, max(0.005, WINDOW - time.time() % WINDOW + 0.002)))

    # ----- Kalshi: poll the order book (fallback when the websocket is not running) -----
    async def kalshi_task(self, offset):
        await asyncio.sleep(offset)
        while True:
            t0 = time.time()
            w = self.window
            interval = KALSHI_POLL_WS_OK if self.ws_ok(t0) else KALSHI_POLL
            if w:
                try:
                    j = await get_json(self.client, f"{KALSHI}/markets/{w['kalshi']}/orderbook")
                    now = time.time()
                    if self.window is w and not self.ws_ok(now):
                        self.apply_kalshi_book(parse_kalshi_book(j), now)
                except httpx.HTTPStatusError as e:
                    if e.response.status_code == 429:
                        log.warning("[%s] Kalshi rate limit; pausing 10s", self.asset)
                        await asyncio.sleep(10)
                    else:
                        log.error("[%s] Kalshi HTTP %s", self.asset, e.response.status_code)
                except Exception as e:
                    log.error("[%s] kalshi_task: %s: %s", self.asset, type(e).__name__, e)
            await asyncio.sleep(max(0.0, interval - (time.time() - t0)))

    # ----- Polymarket: websocket book, one stream per window (the next window's opens early) -----
    def poly_best(self, token):
        b = self.books.get(token)
        if not b:
            return None, 0.0, None
        asks = [(p, s) for p, s in b["asks"].items() if s > 0]
        bids = [(p, s) for p, s in b["bids"].items() if s > 0]
        ask = min(asks, default=None)
        bid = max(bids, default=None)
        return (valid(ask[0]) if ask else None, ask[1] if ask else 0.0, bid[0] if bid else None)

    def poly_apply(self, e):
        et = e.get("event_type") or ("book" if "bids" in e else "price_change" if "price_changes" in e else None)
        if et == "book":
            self.books[e["asset_id"]] = {
                "bids": {float(x["price"]): float(x["size"]) for x in e.get("bids", [])},
                "asks": {float(x["price"]): float(x["size"]) for x in e.get("asks", [])}}
            return True
        if et == "price_change":
            changes = e.get("price_changes") or [dict(c, asset_id=e.get("asset_id")) for c in e.get("changes", [])]
            touched = False
            for c in changes:
                b = self.books.get(c.get("asset_id"))
                if b is None:
                    continue
                side = "bids" if c.get("side", "").upper() == "BUY" else "asks"
                b[side][float(c["price"])] = float(c["size"])
                touched = True
            return touched
        return False

    async def poly_task(self):
        streams = {}
        while True:
            for w in (self.window, self.next_window):
                if w and w.get("up_token") and w["start"] not in streams:
                    streams[w["start"]] = asyncio.create_task(self.poly_stream(w))
            for s, t in list(streams.items()):
                if t.done():
                    streams.pop(s)
            await asyncio.sleep(0.5)

    async def poly_stream(self, w):
        tokens = [w["up_token"], w["down_token"]]
        alive = lambda: self.window is w or self.next_window is w
        fails, last_fast = 0, 0.0
        gap_from = gap_why = None       # set when the current window's stream drops; closed by the next book event
        while alive():
            last_rx = last_book = None
            try:
                async with websockets.connect(POLY_WS, open_timeout=10, ping_interval=None) as ws:
                    nodelay(ws)
                    await ws.send(json.dumps({"assets_ids": tokens, "type": "market"}))
                    log.debug("[%s] Polymarket stream open for window %s", self.asset, w["start"])
                    last_ping = last_rx = time.time()
                    while alive():
                        if time.time() - last_ping > 10:
                            await ws.send("PING")
                            last_ping = time.time()
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=5)
                        except asyncio.TimeoutError:
                            if time.time() - last_rx > POLY_SILENCE:
                                raise RuntimeError(f"no frame (PONG included) for {POLY_SILENCE:.0f} s")
                            continue
                        now = last_rx = time.time()
                        if raw == "PONG":
                            continue
                        fails = 0
                        msgs = loads(raw)
                        msgs = msgs if isinstance(msgs, list) else [msgs]
                        touched = False
                        ev_t = None
                        for m in msgs:
                            if m.get("event_type") == "last_trade_price":
                                global POLY_TRADE_SAMPLE_LOGGED
                                if not POLY_TRADE_SAMPLE_LOGGED:
                                    POLY_TRADE_SAMPLE_LOGGED = True
                                    log.info("[%s] Polymarket last_trade_price sample: %s", self.asset, m)
                                self.on_poly_trade(m, now)
                                continue
                            if self.poly_apply(m):
                                touched = True
                                ts = m.get("timestamp")
                                if ts:
                                    try:
                                        ev_t = float(ts) / 1000
                                        METER.add(self.asset, "poly", now, ev_t)
                                    except (TypeError, ValueError):
                                        pass
                        if touched and self.window is w:
                            if gap_from is not None:
                                self.feed_gap("poly", gap_from, now, gap_why)
                                gap_from = None
                            elif last_book is not None and now - last_book > FEED_SILENCE:
                                self.feed_gap("poly", last_book, now, "silence")
                            last_book = now
                            ua, us, ub = self.poly_best(w["up_token"])
                            da, ds, dbid = self.poly_best(w["down_token"])
                            if self.write_tick("poly", now, ua, us, da, ds, ub, dbid,
                                               now - ev_t if ev_t is not None else None):
                                self.poly_changed = now
            except asyncio.CancelledError:
                raise
            except Exception as e:
                if not alive():
                    break
                if self.window is w and gap_from is None:
                    gap_from, gap_why = last_book or last_rx or time.time(), f"{type(e).__name__}: {e}"
                fails += 1
                # the first failure reconnects at once (Polymarket drops BTC as a "slow consumer" ~20 times a day);
                # at most one such immediate retry per 10 s, then 1, 2, 4 ... 30 s
                if fails == 1 and time.time() - last_fast > 10:
                    last_fast, delay = time.time(), 0
                else:
                    delay = min(2 ** max(fails - 2, 0), 30)
                log.error("[%s] poly_stream %s: %s: %s (reconnect in %ss)", self.asset, w["start"], type(e).__name__, e, delay)
                if delay:
                    await asyncio.sleep(delay)
        for tok in tokens:
            self.books.pop(tok, None)

    # ----- one snapshot per second -----
    def snapshot(self, now):
        w, k = self.window, self.kalshi
        if not w or not k:
            return
        secs_left = w["start"] + WINDOW - int(now)
        if secs_left < SKIP_LAST_SECONDS:
            return
        if self.has_poly:
            p_up, p_up_size, _ = self.poly_best(w.get("up_token"))
            p_down, p_down_size, _ = self.poly_best(w.get("down_token"))
        else:
            p_up = p_down = None
            p_up_size = p_down_size = 0.0
        pf = lambda p: poly_fee(p, w["fee"])
        k_age = round(now - self.kalshi_changed, 2)
        p_age = round(now - self.poly_changed, 2) if self.has_poly else None
        legs = [("A", p_up, pf, p_up_size, k["no_ask"], kalshi_fee, k["no_ask_size"]),
                ("B", k["yes_ask"], kalshi_fee, k["yes_ask_size"], p_down, pf, p_down_size)]
        parts = []
        for name, up_p, up_fee, up_size, down_p, down_fee, down_size in legs:
            gross = net = None
            if up_p is not None and down_p is not None:
                gross = round(1 - (up_p + down_p), 4)
                net = round(gross - up_fee(up_p) - down_fee(down_p), 4)
            self.db.execute("INSERT INTO checks VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                            (iso(now), now, w["start"], secs_left, name, up_p, down_p, up_size, down_size,
                             gross, net, k_age, p_age, self.spot, self.asset))
            sized = net is not None and net >= FLAG_NET_EDGE and up_size >= MIN_SIZE and down_size >= MIN_SIZE
            self.run[name] = self.run[name] + 1 if sized else 0
            if self.run[name] == PERSIST:
                log.warning("[%s] PERSISTENT GAP %s: up=%.3f (%.0f) down=%.3f (%.0f) NET=%+.4f | %ds left",
                            self.asset, name, up_p, up_size, down_p, down_size, net, secs_left)
            if self.has_poly:
                parts.append(f"{name} net={'n/a' if net is None else f'{net:+.4f}'} sz={up_size:.0f}/{down_size:.0f}")
        if not self.has_poly:
            ya, na = k["yes_ask"], k["no_ask"]
            mid = None if ya is None or na is None else (ya + 1 - na) / 2
            parts.append(f"Kalshi P(up)={'n/a' if mid is None else f'{mid:.2f}'} ask={ya}/{na} "
                         f"sz={k['yes_ask_size']:.0f}/{k['no_ask_size']:.0f} strike={w['strike']}")
        src = "ws" if self.ws_ok(now) else "rest"
        line = (f"[{self.asset}] " + " | ".join(parts) + f" | ages k={k_age}s" + (f" p={p_age}s" if p_age is not None else "")
                + f" ({src}) | lat {METER.note(self.asset)} | db q={WRITER.depth} c={WRITER.last_commit_ms:.0f}ms"
                + f" | ref={self.spot} | {secs_left}s left")
        if now - self.last_heartbeat >= HEARTBEAT:
            self.last_heartbeat = now
            log.info(line)
        else:
            log.debug(line)

    def summary(self, start):
        rows = self.rdb.execute("""SELECT direction, COUNT(*), MAX(net),
                                   MAX(CASE WHEN up_size>=? AND down_size>=? THEN net END)
                                   FROM checks WHERE asset=? AND start=? GROUP BY direction""",
                                (MIN_SIZE, MIN_SIZE, self.asset, start)).fetchall()
        tr = self.rdb.execute("SELECT COALESCE(SUM(n),0), COALESCE(SUM(qty),0) FROM trades WHERE asset=? AND start=?",
                              (self.asset, start)).fetchone()
        fmt = lambda v: "n/a" if v is None else f"{v:+.4f}"
        log.info("[%s] Window %s closed. %s; Kalshi trades %d (%.0f contracts)", self.asset, start,
                 "; ".join(f"{d}: n={n} best={fmt(b)} best@size={fmt(bs)}" for d, n, b, bs in rows) or "no checks",
                 tr[0], tr[1])

    async def settle(self, now):
        cutoff = now - WINDOW - SETTLE_DELAY
        rows = self.rdb.execute("""SELECT start, kalshi, poly, kalshi_up, poly_up FROM windows
                                   WHERE asset=? AND (kalshi_up IS NULL OR (poly IS NOT NULL AND poly_up IS NULL))
                                   AND start < ? AND settle_attempts < ?""",
                                (self.asset, cutoff, SETTLE_MAX_ATTEMPTS)).fetchall()
        for start, ticker, slug, k_up, p_up in rows:
            try:
                if k_up is None:
                    res = (await get_json(self.client, f"{KALSHI}/markets/{ticker}"))["market"].get("result")
                    k_up = 1 if res == "yes" else 0 if res == "no" else None
                    if k_up is not None:
                        self.db.execute("UPDATE windows SET kalshi_up=?, kalshi_settled=? WHERE asset=? AND start=?",
                                        (k_up, iso(), self.asset, start))
                if slug and p_up is None:
                    m = await gamma_market(self.client, slug)
                    if m and m.get("closed"):
                        outcomes = [o.lower() for o in as_list(m.get("outcomes"))]
                        up_price = float(as_list(m.get("outcomePrices"))[outcomes.index("up")])
                        p_up = 1 if up_price >= 0.99 else 0 if up_price <= 0.01 else None
                        if p_up is not None:
                            self.db.execute("UPDATE windows SET poly_up=?, poly_settled=? WHERE asset=? AND start=?",
                                            (p_up, iso(), self.asset, start))
                self.db.execute("UPDATE windows SET settle_attempts=settle_attempts+1 WHERE asset=? AND start=?",
                                (self.asset, start))
                if k_up is not None and (p_up is not None or not slug):
                    if slug and k_up != p_up:
                        log.warning("[%s] SETTLEMENT MISMATCH window %s: Kalshi up=%s, Polymarket up=%s",
                                    self.asset, start, k_up, p_up)
                    else:
                        log.info("[%s] Settled window %s: %s", self.asset, start, "UP" if k_up else "DOWN")
            except Exception as e:
                log.error("[%s] settle %s: %s: %s", self.asset, start, type(e).__name__, e)


# ---------------- shared feeds ----------------

async def spot_task(collectors):
    by_product = {c.cfg["coinbase"]: c for c in collectors.values() if c.cfg.get("coinbase")}
    if not by_product:
        return
    backoff = 1
    while True:
        try:
            async with websockets.connect(COINBASE_WS, open_timeout=10) as ws:
                nodelay(ws)
                await ws.send(json.dumps({"type": "subscribe", "product_ids": list(by_product),
                                          "channels": ["ticker"]}))
                backoff = 1
                async for raw in ws:
                    m = loads(raw)
                    if m.get("type") != "ticker":
                        continue
                    c = by_product.get(m.get("product_id"))
                    if c:
                        now = time.time()
                        c.on_spot(float(m["price"]), now)
                        if m.get("time"):
                            try:
                                METER.add(c.asset, "coinbase", now, parse_ts(m["time"]))
                            except ValueError:
                                pass
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.error("spot_task: %s: %s (reconnect in %ss)", type(e).__name__, e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)


async def kraken_task(collectors):
    """Kraken public trade stream (v2) as a second reference price, into `spot2`."""
    by_symbol = {c.cfg["kraken"]: c for c in collectors.values() if c.cfg.get("kraken")}
    if not by_symbol:
        return
    backoff = 1
    while True:
        try:
            async with websockets.connect(KRAKEN_WS, open_timeout=10, ping_interval=20, ping_timeout=20) as ws:
                nodelay(ws)
                await ws.send(json.dumps({"method": "subscribe", "params": {"channel": "trade", "symbol": list(by_symbol),
                                                                              "snapshot": False}}))
                backoff = 1
                async for raw in ws:
                    m = loads(raw)
                    if m.get("channel") != "trade" or m.get("type") not in ("update", "snapshot"):
                        if m.get("method") == "subscribe" and not m.get("success", True):
                            raise RuntimeError(f"Kraken subscribe failed: {m}")
                        continue
                    now = time.time()
                    for tr in m.get("data") or []:
                        c = by_symbol.get(tr.get("symbol"))
                        if not c:
                            continue
                        c.on_spot2("kraken", float(tr["price"]), now)
                        if tr.get("timestamp"):
                            try:
                                METER.add(c.asset, "kraken", now, parse_ts(tr["timestamp"]))
                            except ValueError:
                                pass
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.error("kraken_task: %s: %s (reconnect in %ss)", type(e).__name__, e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 30)


async def pyth_task(collectors):
    """Pyth Hermes price stream (server-sent events) for the commodity assets. Needs PYTH_API_KEY."""
    by_id = {c.cfg["pyth"].lower(): c for c in collectors.values() if c.cfg.get("pyth")}
    if not by_id:
        return
    if not PYTH_API_KEY:
        log.warning("PYTH_API_KEY not set: %s will have Kalshi data but no reference price",
                    ",".join(c.asset for c in by_id.values()))
        return
    headers = {"Authorization": f"Bearer {PYTH_API_KEY}"}
    # Some feeds (all the oil indices, as of 2026-10) are gated behind paid Pyth groups. Probe each
    # feed once and stream only the ones this key is entitled to; the others stay Kalshi-only.
    def drop(fid, why):
        c = by_id.pop(fid, None)
        if c:
            log.warning("Pyth feed for %s is not available to this API key (%s); %s will have Kalshi "
                        "data but no reference price", c.asset, why[:120].replace("\n", " "), c.asset)

    # Probe each feed until the probe itself succeeds (right after boot DNS may not be up yet; streaming a
    # gated feed "anyway" makes the whole stream 403 forever).
    async with httpx.AsyncClient(timeout=30, headers=headers) as client:
        for fid, c in list(by_id.items()):
            for attempt in range(60):
                try:
                    r = await client.get(f"{PYTH_HERMES}/v2/updates/price/latest", params=[("ids[]", fid)])
                except Exception as e:
                    log.warning("pyth probe %s: %s (retry %d)", c.asset, e, attempt + 1)
                    await asyncio.sleep(min(2 * (attempt + 1), 30))
                    continue
                if r.status_code == 403:
                    drop(fid, r.text)
                break
    if not by_id:
        return
    backoff = 1
    while by_id:
        params = [("ids[]", i) for i in by_id] + [("parsed", "true")]
        try:
            async with httpx.AsyncClient(timeout=httpx.Timeout(30, read=60), headers=headers) as client:
                async with client.stream("GET", f"{PYTH_HERMES}/v2/updates/price/stream", params=params) as r:
                    if r.status_code != 200:
                        body = (await r.aread())[:300].decode(errors="replace")
                        if r.status_code == 403:
                            # "Not entitled: feed <id> ..." -> drop that feed and reconnect at once
                            bad = [f for f in by_id if f in body.lower()]
                            if bad:
                                for f in bad:
                                    drop(f, body)
                                continue
                        raise RuntimeError(f"HTTP {r.status_code} {body[:200]!r}")
                    backoff = 1
                    log.info("Pyth stream connected: %s", ",".join(c.asset for c in by_id.values()))
                    async for line in r.aiter_lines():
                        if not line.startswith("data:"):
                            continue
                        now = time.time()
                        for p in loads(line[5:]).get("parsed", []):
                            c = by_id.get(p["id"].lower().removeprefix("0x"))
                            pr = p.get("price") or {}
                            if c and pr.get("price") is not None:
                                c.on_spot(int(pr["price"]) * 10 ** int(pr["expo"]), now)
                                if pr.get("publish_time") is not None:
                                    METER.add(c.asset, "pyth", now, float(pr["publish_time"]))
        except asyncio.CancelledError:
            raise
        except Exception as e:
            log.error("pyth_task: %s: %s (reconnect in %ss)", type(e).__name__, e, backoff)
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


def _wanted_tickers(collectors):
    """ticker -> collector for every current and prefetched window."""
    out = {}
    for c in collectors.values():
        for w in (c.window, c.next_window):
            if w:
                out[w["kalshi"]] = c
    return out


async def kalshi_ws_task(collectors, priv, client):
    """Authenticated Kalshi websocket: order books and public trades.  One connection; markets are added
    and removed with update_subscription as windows roll over.  Any rejected update falls back to a
    full reconnect, and a market that gets no orderbook_snapshot within SNAPSHOT_WAIT s is asked for one
    (get_snapshot) and, failing that, seeded from the REST order book."""
    url_i = 0
    backoff = 1
    last_fast = 0.0
    while True:
        live = _wanted_tickers(collectors)
        if not live:
            await asyncio.sleep(1)
            continue
        url = KALSHI_WS_URLS[url_i % len(KALSHI_WS_URLS)]
        try:
            async with websockets.connect(url, additional_headers=kalshi_ws_headers(priv), open_timeout=10,
                                          ping_interval=10, ping_timeout=10, max_size=None) as ws:
                nodelay(ws)
                KALSHI_BOOKS.clear()
                subscribed = set(live)
                await ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {
                    "channels": ["orderbook_delta", "trade"], "market_tickers": sorted(subscribed)}}))
                log.info("Kalshi websocket connected (%s): %s", url, ",".join(sorted(subscribed)))
                backoff = 1
                connected_t = time.time()
                sids = {}                     # channel -> sid
                seqs, seq_gaps = {}, 0        # sid -> last seq seen (log only for now)
                pending = {}                  # request id -> (action, channel, tickers)
                await_snap = {}               # ticker -> {"t": when, "stage": 0 (added) / 1 (get_snapshot sent)}
                req_id = 1
                last_reconcile = 0.0
                while True:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1)
                    except asyncio.TimeoutError:
                        raw = None
                    now = time.time()
                    stale = [p for p in pending.values() if p[0] != "get_snapshot" and now - p[3] > 5]
                    if stale:
                        raise RuntimeError(f"update_subscription {stale[0][0]} unanswered for 5 s; reconnecting")
                    slow = LINK.check(METER.minute, [v for (a, f), v in METER.p50.items() if f == "kalshi"], now, connected_t)
                    if slow:
                        log.warning(slow)
                        raise RuntimeError(slow)
                    live = _wanted_tickers(collectors)
                    if set(live) != subscribed and now - last_reconcile >= 0.5:
                        if len(sids) < 2 or pending:
                            if now - connected_t > 15 and len(sids) < 2:
                                raise RuntimeError("no subscription ids received; reconnecting")
                        else:
                            last_reconcile = now
                            add = sorted(set(live) - subscribed)
                            rem = sorted(subscribed - set(live))
                            for action, tks in (("add_markets", add), ("delete_markets", rem)):
                                if not tks:
                                    continue
                                for ch, sid in sids.items():
                                    req_id += 1
                                    pending[req_id] = (action, ch, tks, now)
                                    await ws.send(json.dumps({"id": req_id, "cmd": "update_subscription", "params": {
                                        "sids": [sid], "market_tickers": tks, "action": action}}))
                            subscribed = set(live)
                            for tk in add:
                                await_snap[tk] = {"t": now, "stage": 0}
                            for tk in rem:
                                KALSHI_BOOKS.pop(tk, None)
                                await_snap.pop(tk, None)
                            log.info("Kalshi websocket: subscription update sent (+%s -%s)",
                                     ",".join(add) or "none", ",".join(rem) or "none")
                    for tk, st in list(await_snap.items()):
                        if tk in KALSHI_BOOKS:
                            await_snap.pop(tk)
                        elif now - st["t"] > SNAPSHOT_WAIT:
                            st["t"] = now
                            if st["stage"] == 0 and "orderbook_delta" in sids:
                                st["stage"] = 1
                                req_id += 1         # not tracked in `pending`: an unanswered one must not block updates
                                await ws.send(json.dumps({"id": req_id, "cmd": "update_subscription", "params": {
                                    "sids": [sids["orderbook_delta"]], "market_tickers": [tk], "action": "get_snapshot"}}))
                                log.info("Kalshi websocket: no snapshot for %s after add_markets, requested one", tk)
                            else:
                                await_snap.pop(tk)
                                try:
                                    KALSHI_BOOKS[tk] = levels_from_rest(await get_json(client, f"{KALSHI}/markets/{tk}/orderbook"))
                                    log.warning("Kalshi websocket: seeded %s from the REST order book", tk)
                                except Exception as e:
                                    log.error("Kalshi websocket: REST seed for %s failed: %s", tk, e)
                    if raw is None:
                        continue
                    m = loads(raw)
                    typ, msg = m.get("type"), m.get("msg") or {}
                    seq, sid = m.get("seq"), m.get("sid")
                    if seq is not None and sid is not None:      # every message on a subscription counts, acks included
                        prev = seqs.get(sid)
                        if prev is not None and seq != prev + 1 and sid == sids.get("orderbook_delta"):
                            seq_gaps += 1
                            if seq_gaps <= 10 or seq_gaps % 1000 == 0:
                                log.warning("Kalshi orderbook seq gap on sid %s: %s -> %s (%s, %d so far)",
                                            sid, prev, seq, typ, seq_gaps)
                        seqs[sid] = seq
                    if typ == "subscribed":
                        sids[msg.get("channel")] = msg.get("sid")
                        log.info("Kalshi websocket: subscribed %s (sid %s)", msg.get("channel"), msg.get("sid"))
                        continue
                    if typ == "ok":
                        p = pending.pop(m.get("id"), None)
                        if p:
                            log.info("Kalshi websocket: %s on %s ok (%d markets now)", p[0], p[1],
                                     len(msg.get("market_tickers") or []))
                        continue
                    if typ == "error":
                        p = pending.pop(m.get("id"), None)
                        if p and p[0] != "get_snapshot":
                            raise RuntimeError(f"update_subscription {p[0]} rejected: {m.get('msg')}; reconnecting")
                        log.error("Kalshi websocket error: %s", m)
                        continue
                    tk = msg.get("market_ticker")
                    c = live.get(tk)
                    if c is None:
                        continue
                    sent = m.get("sending_ts_ms")
                    if sent:
                        METER.add(c.asset, "kalshi", now, sent / 1000)
                    lag = now - sent / 1000 if sent else None
                    if typ == "orderbook_snapshot":
                        b = KALSHI_BOOKS[tk] = {"yes": {}, "no": {}}
                        for side in ("yes", "no"):
                            for p, s in msg.get(f"{side}_dollars_fp") or []:
                                b[side][round(float(p), 4)] = float(s)
                            for p, s in msg.get(side) or []:
                                b[side][round(p / 100, 4)] = float(s)
                        await_snap.pop(tk, None)
                    elif typ == "orderbook_delta":
                        b = KALSHI_BOOKS.get(tk)
                        if b is None:
                            continue
                        side = msg.get("side")
                        price = round(float(msg["price_dollars"]), 4) if "price_dollars" in msg else round(msg["price"] / 100, 4)
                        delta = float(msg.get("delta_fp", msg.get("delta", 0)))
                        q = b[side].get(price, 0.0) + delta
                        if q > 1e-9:
                            b[side][price] = q
                        else:
                            b[side].pop(price, None)
                    elif typ == "trade":
                        c.ingest_trade_msg(msg, tk)
                        continue
                    else:
                        continue
                    if c.window and c.window["kalshi"] == tk:
                        c.apply_kalshi_book(book_best(KALSHI_BOOKS[tk]), now, via_ws=True, lag=lag)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            KALSHI_BOOKS.clear()
            t_err = time.time()
            for c in collectors.values():
                if c.kalshi_gap is None and c.window:
                    c.kalshi_gap = (c.kalshi_ws_t or t_err, f"{type(e).__name__}: {e}")
            delay = 0 if t_err - last_fast > 30 else backoff     # first drop in 30 s: reconnect at once
            if delay == 0:
                last_fast = t_err
            log.error("kalshi_ws_task: %s: %s (reconnect in %ss)", type(e).__name__, e, delay)
            url_i += 1
            if delay:
                await asyncio.sleep(delay)
                backoff = min(backoff * 2, 60)


async def snapshot_task(collectors):
    while True:
        t0 = time.time()
        if not WRITER.is_alive():
            raise RuntimeError("db writer thread died; restarting the collector")
        for c in collectors.values():
            try:
                c.snapshot(t0)
                c.write_depth(t0)
                c.flush_trades(t0)
            except Exception as e:
                log.error("[%s] snapshot: %s: %s", c.asset, type(e).__name__, e)
        METER.flush(t0)
        await asyncio.sleep(max(0.0, SNAPSHOT_EVERY - (time.time() - t0)))


async def main():
    global WRITER, METER
    setup_logging()
    for a in UNKNOWN_ASSETS:
        log.error("ASSETS names an unknown asset %r; known: %s", a, ",".join(ALL_ASSETS))
    if not ASSETS:
        log.error("ASSETS is empty after parsing; nothing to collect")
        raise SystemExit(2)
    init_db()
    WRITER = Writer(DB_PATH)
    WRITER.start()
    METER = LatencyMeter(WRITER)
    rdb = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True)
    priv = None
    try:
        priv = load_kalshi_key()
    except Exception as e:
        log.error("Kalshi key not usable (%s: %s); using REST polling", type(e).__name__, e)
    WRITER.execute("INSERT INTO runs VALUES (?,?,?,?)", (iso(), VERSION, ",".join(ASSETS), RUN_NOTE))
    log.info("Collector v%s started (read-only). assets=%s db=%s kalshi_ws=%s pyth=%s loop=%s json=%s tables=+poly_trades,depth,spot2,runs,trade_px,feed_gaps",
             VERSION, ",".join(ASSETS), DB_PATH, "on" if priv else "off (REST)", "on" if PYTH_API_KEY else "off",
             "uvloop" if uvloop else "asyncio", "orjson" if loads is not json.loads else "json")
    headers = {"User-Agent": f"crypto-15m-scanner/{VERSION} (read-only research)"}
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    async with httpx.AsyncClient(timeout=10, headers=headers) as client:
        cols = {a: AssetCollector(a, cfg, WRITER, rdb, client) for a, cfg in ASSETS.items()}
        coros = [spot_task(cols), kraken_task(cols), pyth_task(cols), snapshot_task(cols), loop_lag_task()]
        # everything allocated at startup (modules, configs, book dicts) is long-lived: keep the cyclic GC
        # from rescanning it, and collect the young generation less often than every 2000 allocations
        gc.collect()
        gc.freeze()
        gc.set_threshold(20000, 10, 10)
        if priv:
            coros.append(kalshi_ws_task(cols, priv, client))
        n = len(cols)
        for i, c in enumerate(cols.values()):
            coros += [c.window_task(i * 0.3), c.kalshi_task(i * KALSHI_POLL / n), c.trades_task(1 + i * TRADES_POLL / n)]
            if c.has_poly:
                coros.append(c.poly_task())
        tasks = [asyncio.create_task(co) for co in coros]

        def task_done(t):
            if not t.cancelled() and t.exception() is not None:
                log.error("task %s died: %r; shutting down for a restart", t.get_coro().__qualname__, t.exception())
                stop.set()
        for t in tasks:
            t.add_done_callback(task_done)
        await stop.wait()
        log.info("Stopping: cancelling tasks and flushing the database")
        for t in tasks:
            t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    now = time.time()
    for c in cols.values():
        c.flush_trades(now, force=True)
    METER.flush(now, force=True)
    WRITER.close()
    rdb.close()
    log.info("Stopped.")


if __name__ == "__main__":
    if uvloop:
        uvloop.run(main())
    else:
        asyncio.run(main())
