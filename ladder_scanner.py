#!/usr/bin/env python3
"""
Kalshi strike-ladder collector (READ-ONLY -- places no trades).  Companion to btc_scanner.py: records the
hourly crypto above/below ladders (many strikes per expiry, e.g. KXBTCD-26NOV0316-T86799.99 = "BTC at or
above $86,800 at 4pm EST") that the 15-minute collector never sees.

Series (env LADDER_SERIES, default KXBTCD,KXETHD,KXSOLD,KXXRPD; the KXBTC/KXETH "range" series hold the same
strikes plus between/less variants): every hour a new expiry opens one hour ahead with 80-300 strikes, plus a
few multi-day expiries.  For each series the LADDER_EXPIRIES (2) nearest expiries are tracked:
  * every LADDER_REFRESH (60) s the full market list is fetched over REST: metadata for every strike goes to
    ladder_markets, and the list's own best bid/ask gives a 1-minute top-of-book for every strike (src='rest')
  * the strikes within LADDER_BAND_PCT (1.5 %) of the at-the-money strike, at most LADDER_MAX_WS (40) per
    expiry, are streamed over the authenticated websocket (orderbook_delta + trade), one connection, markets
    added/removed with update_subscription as the ladder moves and expiries roll (src='ws')
  * without a usable key the REST list is polled every LADDER_POLL (5) s instead (top of book only)
  * expired markets are settled from GET /markets/{ticker} (result) with retries

Tables (same database as btc_scanner.py, env BTC_SCANNER_DB; own connection, WAL, busy_timeout):
  ladder_markets  ticker, series, asset, expiry (close_time epoch), strike, strike_type, found_at, result, settled_at
  ladder_ticks    t, ticker, yes_bid, yes_ask, yes_bid_size, yes_ask_size, no_bid, no_ask, src   (best-price changes;
                  size-only changes at most once a second)
  ladder_trades   ticker, t (second), taker, n, qty, yes_min, yes_max, pq   (aggregated per second and taker side)
  latency         feed='ladder', asset=series: receive time minus Kalshi's sending_ts_ms, per minute
"""

import asyncio
import atexit
import json
import logging
import os
import queue
import signal
import sqlite3
import statistics
import threading
import time
from logging.handlers import RotatingFileHandler, QueueHandler, QueueListener

import httpx
import websockets

import btc_scanner as S          # helpers only; importing runs no collector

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
LOG_PATH = os.environ.get("LADDER_SCANNER_LOG", os.path.join(HERE, "ladder_scanner.log"))
SERIES = [s for s in os.environ.get("LADDER_SERIES", "KXBTCD,KXETHD,KXSOLD,KXXRPD").split(",") if s]
EXPIRIES = int(os.environ.get("LADDER_EXPIRIES", "2"))
BAND_PCT = float(os.environ.get("LADDER_BAND_PCT", "1.5"))
MAX_WS = int(os.environ.get("LADDER_MAX_WS", "40"))
REFRESH = float(os.environ.get("LADDER_REFRESH", "60"))
POLL = float(os.environ.get("LADDER_POLL", "5"))
SETTLE_DELAY = 120
SETTLE_EVERY = 60
SETTLE_MAX_ATTEMPTS = 120
SNAPSHOT_WAIT = 3.0
LATENCY_FLUSH = 60
COMMIT_EVERY = 1.0
KALSHI = S.KALSHI

log = logging.getLogger("ladder")


def setup_logging():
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


def series_asset(series):
    for a in ("BTC", "ETH", "SOL", "XRP", "DOGE"):
        if a in series:
            return a
    return series


# ---------------- storage ----------------

SCHEMA = """
    CREATE TABLE IF NOT EXISTS ladder_markets (
        ticker TEXT PRIMARY KEY, series TEXT, asset TEXT, expiry INTEGER, strike REAL, strike_type TEXT,
        found_at TEXT, result TEXT, settled_at TEXT, settle_attempts INTEGER DEFAULT 0);
    CREATE INDEX IF NOT EXISTS idx_ladder_markets_expiry ON ladder_markets(series, expiry);
    CREATE TABLE IF NOT EXISTS ladder_ticks (
        t REAL, ticker TEXT, yes_bid REAL, yes_ask REAL, yes_bid_size REAL, yes_ask_size REAL,
        no_bid REAL, no_ask REAL, src TEXT);
    CREATE INDEX IF NOT EXISTS idx_ladder_ticks ON ladder_ticks(ticker, t);
    CREATE TABLE IF NOT EXISTS ladder_trades (
        ticker TEXT NOT NULL, t INTEGER NOT NULL, taker TEXT NOT NULL,
        n INTEGER NOT NULL, qty REAL NOT NULL, yes_min REAL NOT NULL, yes_max REAL NOT NULL, pq REAL NOT NULL,
        PRIMARY KEY (ticker, t, taker));
    CREATE TABLE IF NOT EXISTS latency (
        t INTEGER, asset TEXT, feed TEXT, n INTEGER, p50 REAL, p95 REAL, max REAL,
        PRIMARY KEY (asset, feed, t));
"""


def connect_rw():
    db = sqlite3.connect(DB_PATH, timeout=15)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA synchronous=NORMAL")
    db.execute("PRAGMA busy_timeout=15000")
    db.execute("PRAGMA wal_autocheckpoint=0")       # see btc_scanner.py: checkpoints are explicit, between transactions
    return db


class Writer(threading.Thread):
    """The only writing connection: everything else enqueues (sql, params); commits once a second."""

    def __init__(self):
        super().__init__(name="ladder-writer", daemon=True)
        self.q = queue.Queue()
        self._stop = threading.Event()
        self.rows = self.commits = 0

    def execute(self, sql, params=()):
        self.q.put((sql, params))

    def close(self, timeout=20):
        self._stop.set()
        self.join(timeout)

    def run(self):
        try:
            db = connect_rw()
            # the 15-minute collector writes to the same file; a CREATE needs the write lock, so retry on "locked"
            for attempt in range(60):
                try:
                    for stmt in SCHEMA.split(";"):
                        if stmt.strip():
                            db.execute(stmt)
                    db.commit()
                    break
                except sqlite3.OperationalError as e:
                    if "locked" not in str(e) or attempt == 59:
                        raise
                    log.warning("schema: %s (retry %d)", e, attempt + 1)
                    time.sleep(1)
            last = last_ckpt = time.time()
            batch = []
            while True:
                try:
                    batch.append(self.q.get(timeout=0.2))
                except queue.Empty:
                    pass
                while len(batch) < 2000:
                    try:
                        batch.append(self.q.get_nowait())
                    except queue.Empty:
                        break
                now = time.time()
                stopping = self._stop.is_set() and self.q.empty()
                if batch and (now - last >= COMMIT_EVERY or len(batch) >= 2000 or stopping):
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
                        self.commits += 1
                        self.rows += len(batch)
                        batch = []
                    except sqlite3.OperationalError as e:      # the 15-minute collector held the lock: retry the batch
                        db.rollback()
                        if len(batch) > 200_000:
                            log.error("db write: %s; dropping %d oldest queued rows", e, len(batch) - 200_000)
                            batch = batch[-200_000:]
                        else:
                            log.warning("db write: %s; %d rows kept for retry", e, len(batch))
                    last = now
                # Checkpoint right after a commit (batch is empty, no transaction open).  Tested before the drain
                # it almost never fired under a steady stream.  PASSIVE cannot restart the WAL while the other
                # writer is mid-commit, so past 128 MB force it once (waits at most 2 s for the lock).
                if not batch and now - last_ckpt >= 20:
                    last_ckpt = now
                    try:
                        db.execute("PRAGMA wal_checkpoint(PASSIVE)").fetchone()
                        try:
                            wal = os.path.getsize(DB_PATH + "-wal")
                        except OSError:
                            wal = 0
                        if wal > 128 * 1024 * 1024:
                            db.execute("PRAGMA busy_timeout=2000")
                            try:
                                r = db.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone()
                            finally:
                                db.execute("PRAGMA busy_timeout=15000")
                            log.warning("WAL was %.0f MB after a passive checkpoint; TRUNCATE busy=%s", wal / 1e6, r[0])
                    except sqlite3.Error as e:
                        log.warning("wal_checkpoint: %s", e)
                if stopping and not batch:
                    break
            db.close()
            log.info("ladder writer stopped: %d commits, %d rows", self.commits, self.rows)
        except Exception:
            log.exception("ladder writer crashed; exiting so systemd restarts the collector")
            os._exit(1)


class LatencyMeter:
    def __init__(self, writer):
        self.w = writer
        self.samples = {}
        self.minute = None

    def add(self, series, now, sent):
        self.samples.setdefault(series, []).append(now - sent)

    def flush(self, now, force=False):
        minute = int(now // LATENCY_FLUSH) * LATENCY_FLUSH
        if self.minute is None:
            self.minute = minute
        if minute == self.minute and not force:
            return
        for series, xs in self.samples.items():
            if xs:
                xs.sort()
                self.w.execute("INSERT OR REPLACE INTO latency VALUES (?,?,?,?,?,?,?)",
                               (self.minute, series, "ladder", len(xs), round(xs[len(xs) // 2], 4),
                                round(xs[min(len(xs) - 1, int(0.95 * len(xs)))], 4), round(xs[-1], 4)))
        self.samples = {}
        self.minute = minute


# ---------------- state ----------------

class Ladder:
    """One series: its tracked markets, the websocket wish-list, books and trade aggregation."""

    def __init__(self, series, writer, client):
        self.series, self.db, self.client = series, writer, client
        self.asset = series_asset(series)
        self.markets = {}          # ticker -> market dict from REST (current expiries only)
        self.wanted = set()        # tickers to stream over the websocket
        self.last_tick = {}        # ticker -> (prices, sizes, t)
        self.trade_ids = set()
        self.trade_agg = {}
        self.known = set()         # tickers already inserted into ladder_markets
        self.last_refresh = 0.0
        self.atm = {}              # expiry -> at-the-money strike

    async def refresh(self, now, write_ticks):
        """Fetch every open market of the series, keep the nearest EXPIRIES expiries, update metadata and
        (write_ticks) the 1-minute REST top of book, and recompute the websocket wish-list."""
        ms, cursor = [], None
        while True:
            params = {"series_ticker": self.series, "status": "open", "limit": 200}
            if cursor:
                params["cursor"] = cursor
            j = await S.get_json(self.client, f"{KALSHI}/markets", **params)
            ms += j.get("markets", [])
            cursor = j.get("cursor")
            if not cursor:
                break
        by_exp = {}
        for m in ms:
            if not m.get("close_time"):
                continue
            exp = int(S.parse_ts(m["close_time"]))
            if exp <= now:
                continue
            by_exp.setdefault(exp, []).append(m)
        keep = sorted(by_exp)[:EXPIRIES]
        self.markets = {m["ticker"]: m for exp in keep for m in by_exp[exp]}
        wanted = set()
        for exp in keep:
            lst = sorted((m for m in by_exp[exp] if m.get("floor_strike") is not None), key=lambda m: float(m["floor_strike"]))
            for m in lst:
                tk = m["ticker"]
                if tk not in self.known:
                    self.known.add(tk)
                    self.db.execute("""INSERT OR IGNORE INTO ladder_markets
                                       (ticker, series, asset, expiry, strike, strike_type, found_at)
                                       VALUES (?,?,?,?,?,?,?)""",
                                    (tk, self.series, self.asset, exp, float(m["floor_strike"]), m.get("strike_type"), S.iso(now)))
                if write_ticks:
                    self.write_rest_tick(m, now)
            # at-the-money: the strike where the YES mid crosses 0.5 (greater-type ladders fall in strike)
            mids = []
            for m in lst:
                yb, ya = _f(m.get("yes_bid_dollars")), _f(m.get("yes_ask_dollars"))
                if yb is not None and ya is not None and (yb > 0 or ya < 1):
                    mids.append((float(m["floor_strike"]), (yb + ya) / 2))
            atm = None
            if mids:
                above = [k for k, p in mids if p <= 0.5]
                below = [k for k, p in mids if p > 0.5]
                if above and below:
                    atm = (min(above) + max(below)) / 2
                elif above:
                    atm = min(above)
                else:
                    atm = max(below)
            atm = atm or self.atm.get(exp)
            if atm:
                self.atm[exp] = atm
                near = sorted(lst, key=lambda m: abs(float(m["floor_strike"]) - atm))
                # the band, but never fewer than the 10 strikes nearest the money (XRP's 1c steps fit 4 in 1.5 %)
                band = [m["ticker"] for m in near if abs(float(m["floor_strike"]) - atm) <= atm * BAND_PCT / 100]
                wanted.update(([m["ticker"] for m in near[:10]] + band)[:max(10, MAX_WS)])
        self.wanted = wanted
        self.last_refresh = now
        return keep

    def write_rest_tick(self, m, now):
        yb, ya = _f(m.get("yes_bid_dollars")), _f(m.get("yes_ask_dollars"))
        ybs, yas = _f(m.get("yes_bid_size_fp")) or 0.0, _f(m.get("yes_ask_size_fp")) or 0.0
        yb = yb if yb and yb > 0 else None
        ya = ya if ya and ya < 1 else None
        self.write_tick(m["ticker"], now, yb, ya, ybs if yb else 0.0, yas if ya else 0.0,
                        round(1 - ya, 4) if ya else None, round(1 - yb, 4) if yb else None, "rest")

    def write_tick(self, ticker, now, yes_bid, yes_ask, yes_bid_size, yes_ask_size, no_bid, no_ask, src):
        prices = (yes_bid, yes_ask, no_bid, no_ask)
        sizes = (yes_bid_size, yes_ask_size)
        last = self.last_tick.get(ticker)
        changed = last is None or last[0] != prices
        if not changed and (last[1] == sizes or now - last[2] < 1.0):
            return False
        self.last_tick[ticker] = (prices, sizes, now)
        self.db.execute("INSERT INTO ladder_ticks VALUES (?,?,?,?,?,?,?,?,?)",
                        (now, ticker, yes_bid, yes_ask, yes_bid_size, yes_ask_size, no_bid, no_ask, src))
        return changed

    def apply_book(self, ticker, book, now):
        b = S.book_best(book)
        self.write_tick(ticker, now, b["yes_bid"], b["yes_ask"], book["yes"].get(b["yes_bid"], 0.0) if b["yes_bid"] else 0.0,
                        b["yes_ask_size"], b["no_bid"], b["no_ask"], "ws")

    def on_trade(self, msg, ticker):
        tid = msg.get("trade_id")
        if tid in self.trade_ids:
            return
        self.trade_ids.add(tid)
        t = msg["ts_ms"] / 1000 if msg.get("ts_ms") else float(msg.get("ts") or time.time())
        taker = msg.get("taker_outcome_side") or msg.get("taker_side")
        if taker not in ("yes", "no"):
            return
        yes_price = float(msg["yes_price_dollars"]) if msg.get("yes_price_dollars") is not None else (msg.get("yes_price") or 0) / 100
        count = float(msg["count_fp"]) if msg.get("count_fp") is not None else float(msg.get("count") or 0)
        key = (ticker, int(t), taker)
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
        for key in [k for k in self.trade_agg if force or k[1] < now - 3]:
            n, qty, lo, hi, pq = self.trade_agg.pop(key)
            self.db.execute("""INSERT INTO ladder_trades VALUES (?,?,?,?,?,?,?,?)
                               ON CONFLICT(ticker, t, taker) DO UPDATE SET
                               n=n+excluded.n, qty=qty+excluded.qty, yes_min=MIN(yes_min, excluded.yes_min),
                               yes_max=MAX(yes_max, excluded.yes_max), pq=pq+excluded.pq""",
                            (key[0], key[1], key[2], n, qty, lo, hi, pq))
        if len(self.trade_ids) > 50000:
            self.trade_ids = set(list(self.trade_ids)[-20000:])


def _f(v):
    try:
        return float(v) if v is not None else None
    except (TypeError, ValueError):
        return None


# ---------------- tasks ----------------

async def refresh_task(ladders, have_ws):
    """REST market lists: every REFRESH s with the websocket, every POLL s without (then the list is the feed)."""
    interval = REFRESH if have_ws else POLL
    while True:
        now = time.time()
        for L in ladders:
            try:
                keep = await L.refresh(now, write_ticks=True)
                if int(now) % 600 < interval:
                    log.info("[%s] %d markets in %d expiries %s; streaming %d; atm %s", L.series, len(L.markets), len(keep),
                             [time.strftime("%m-%d %H:%M", time.gmtime(e)) for e in keep], len(L.wanted),
                             {time.strftime("%H:%M", time.gmtime(e)): round(v, 2) for e, v in L.atm.items() if e in keep})
            except Exception as e:
                log.error("[%s] refresh: %s: %s", L.series, type(e).__name__, e)
        await asyncio.sleep(max(0.5, interval - (time.time() - now)))


async def flush_task(ladders, meter):
    while True:
        await asyncio.sleep(1)
        now = time.time()
        for L in ladders:
            L.flush_trades(now)
        meter.flush(now)


async def settle_task(ladders, writer, client):
    rdb = sqlite3.connect(f"file:{DB_PATH}?mode=ro", uri=True)
    while True:
        await asyncio.sleep(SETTLE_EVERY)
        now = time.time()
        try:
            rows = rdb.execute("""SELECT ticker FROM ladder_markets WHERE result IS NULL AND expiry < ?
                                  AND settle_attempts < ? ORDER BY expiry LIMIT 400""",
                               (now - SETTLE_DELAY, SETTLE_MAX_ATTEMPTS)).fetchall()
        except sqlite3.Error as e:
            log.warning("settle query: %s", e)
            continue
        done = 0
        for (tk,) in rows:
            try:
                res = (await S.get_json(client, f"{KALSHI}/markets/{tk}"))["market"].get("result")
                if res in ("yes", "no"):
                    writer.execute("UPDATE ladder_markets SET result=?, settled_at=? WHERE ticker=?", (res, S.iso(now), tk))
                    done += 1
                else:
                    writer.execute("UPDATE ladder_markets SET settle_attempts=settle_attempts+1 WHERE ticker=?", (tk,))
            except Exception as e:
                log.error("settle %s: %s: %s", tk, type(e).__name__, e)     # an outage must not use up attempts
            await asyncio.sleep(0.05)
        if rows:
            log.info("settled %d of %d expired ladder markets", done, len(rows))


async def ws_task(ladders, priv, client, meter):
    """One authenticated websocket for every wanted ladder market (orderbook_delta + trade), reconciled with
    update_subscription as the wish-lists change; snapshots requested or REST-seeded when missing."""
    url_i = 0
    backoff = 1
    books = {}
    by_ticker = lambda: {tk: L for L in ladders for tk in L.wanted}
    while True:
        live = by_ticker()
        if not live:
            await asyncio.sleep(1)
            continue
        url = S.KALSHI_WS_URLS[url_i % len(S.KALSHI_WS_URLS)]
        try:
            async with websockets.connect(url, additional_headers=S.kalshi_ws_headers(priv), open_timeout=10,
                                          ping_interval=10, ping_timeout=10, max_size=None) as ws:
                S.nodelay(ws)
                books.clear()
                subscribed = set(live)
                await ws.send(json.dumps({"id": 1, "cmd": "subscribe", "params": {
                    "channels": ["orderbook_delta", "trade"], "market_tickers": sorted(subscribed)}}))
                log.info("ladder websocket connected (%s): %d markets", url, len(subscribed))
                backoff = 1
                connected_t = time.time()
                sids, pending, await_snap = {}, {}, {}
                req_id = 1
                last_reconcile = 0.0
                n_msgs = 0
                while True:
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=1)
                    except asyncio.TimeoutError:
                        raw = None
                    now = time.time()
                    stale = [p for p in pending.values() if p[0] != "get_snapshot" and now - p[3] > 5]
                    if stale:
                        raise RuntimeError(f"update_subscription {stale[0][0]} unanswered for 5 s; reconnecting")
                    live = by_ticker()
                    if set(live) != subscribed and now - last_reconcile >= 1.0:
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
                                books.pop(tk, None)
                                await_snap.pop(tk, None)
                            log.info("ladder websocket: subscription update (+%d -%d), %d markets", len(add), len(rem), len(subscribed))
                    for tk, st in list(await_snap.items()):
                        if tk in books:
                            await_snap.pop(tk)
                        elif now - st["t"] > SNAPSHOT_WAIT:
                            st["t"] = now
                            if st["stage"] == 0 and "orderbook_delta" in sids:
                                st["stage"] = 1
                                req_id += 1
                                pending[req_id] = ("get_snapshot", "orderbook_delta", [tk], now)
                                await ws.send(json.dumps({"id": req_id, "cmd": "update_subscription", "params": {
                                    "sids": [sids["orderbook_delta"]], "market_tickers": [tk], "action": "get_snapshot"}}))
                            else:
                                await_snap.pop(tk)
                                try:
                                    books[tk] = S.levels_from_rest(await S.get_json(client, f"{KALSHI}/markets/{tk}/orderbook"))
                                    log.warning("ladder websocket: seeded %s from the REST order book", tk)
                                except Exception as e:
                                    log.error("ladder websocket: REST seed for %s failed: %s", tk, e)
                    if raw is None:
                        continue
                    m = loads(raw)
                    typ, msg = m.get("type"), m.get("msg") or {}
                    if typ == "subscribed":
                        sids[msg.get("channel")] = msg.get("sid")
                        continue
                    if typ == "ok":
                        pending.pop(m.get("id"), None)
                        continue
                    if typ == "error":
                        p = pending.pop(m.get("id"), None)
                        if p and p[0] != "get_snapshot":
                            raise RuntimeError(f"update_subscription {p[0]} rejected: {m.get('msg')}; reconnecting")
                        log.error("ladder websocket error: %s", m)
                        continue
                    tk = msg.get("market_ticker")
                    L = live.get(tk)
                    if L is None:
                        continue
                    n_msgs += 1
                    sent = m.get("sending_ts_ms")
                    if sent:
                        meter.add(L.series, now, sent / 1000)
                    if typ == "orderbook_snapshot":
                        b = books[tk] = {"yes": {}, "no": {}}
                        for side in ("yes", "no"):
                            for p, s in msg.get(f"{side}_dollars_fp") or []:
                                b[side][round(float(p), 4)] = float(s)
                            for p, s in msg.get(side) or []:
                                b[side][round(p / 100, 4)] = float(s)
                        await_snap.pop(tk, None)
                    elif typ == "orderbook_delta":
                        b = books.get(tk)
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
                        L.on_trade(msg, tk)
                        continue
                    else:
                        continue
                    L.apply_book(tk, books[tk], now)
        except asyncio.CancelledError:
            raise
        except Exception as e:
            books.clear()
            log.error("ladder ws_task: %s: %s (reconnect in %ss)", type(e).__name__, e, backoff)
            url_i += 1
            await asyncio.sleep(backoff)
            backoff = min(backoff * 2, 60)


async def heartbeat_task(ladders, writer):
    while True:
        await asyncio.sleep(60)
        log.info("ladder heartbeat: " + "  ".join(f"{L.series} mk={len(L.markets)} ws={len(L.wanted)} ticks={len(L.last_tick)}"
                                                for L in ladders) + f"  rows={writer.rows} queue={writer.q.qsize()}")


async def main():
    setup_logging()
    writer = Writer()
    writer.start()
    meter = LatencyMeter(writer)
    priv = None
    try:
        priv = S.load_kalshi_key()
    except Exception as e:
        log.error("Kalshi key not usable (%s: %s); polling the REST market lists instead", type(e).__name__, e)
    log.info("Ladder collector started (read-only). series=%s expiries=%d band=%.2f%% max_ws=%d db=%s ws=%s",
             ",".join(SERIES), EXPIRIES, BAND_PCT, MAX_WS, DB_PATH, "on" if priv else "off (REST)")
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        loop.add_signal_handler(sig, stop.set)
    headers = {"User-Agent": "crypto-15m-scanner/5.0 ladder (read-only research)"}
    async with httpx.AsyncClient(timeout=15, headers=headers) as client:
        ladders = [Ladder(s, writer, client) for s in SERIES]
        coros = [refresh_task(ladders, bool(priv)), flush_task(ladders, meter), settle_task(ladders, writer, client),
                 heartbeat_task(ladders, writer)]
        if priv:
            coros.append(ws_task(ladders, priv, client, meter))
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
        for L in ladders:
            L.flush_trades(now, force=True)
    meter.flush(time.time(), force=True)
    writer.close()
    log.info("Stopped.")


if __name__ == "__main__":
    if uvloop:
        uvloop.run(main())
    else:
        asyncio.run(main())
