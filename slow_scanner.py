#!/usr/bin/env python3
"""
slow_scanner.py - read-only recorder for two paper tests on slow Kalshi markets.  No key, no orders:
only Kalshi's public market-data endpoints.

  1. Liquidity Incentive Program ("lip"): a fixed pseudo-random sample of the markets that pay a liquidity
     reward (picked by hash of the ticker, so the sample does not favour big pools).  Question: is the reward
     for resting 100 contracts a side larger than what those quotes lose to informed fills?
  2. Weather ("weather"): the daily high-temperature brackets of a few cities.  Question: does a resting bid
     that leans against one-sided flow make money (Bartlett and O'Hara 2026: such flow settled against itself)?

Tables in slow_markets.db (separate from the 15-minute scanner's database, so the two never share a write lock):
  programs  one row per incentive program seen (pool in dollars per period, target size, discount, dates)
  markets   every tracked market: group, title, close time, status, result
  books     order book as-of rows, best level first, written when the book changed (and at least every 15 min)
  prints    every public trade print of a tracked market
  polls     one row per minute: requests ok / failed, so a quiet book can be told from a dead recorder

Run:  .venv/bin/python slow_scanner.py        (systemd user unit: ops/btc-slow.service)
"""
import hashlib
import json
import logging
import os
import signal
import sqlite3
import sys
import time
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler

import httpx

HERE = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("SLOW_DB", os.path.join(HERE, "slow_markets.db"))
LOG_PATH = os.environ.get("SLOW_LOG", os.path.join(HERE, "slow_scanner.log"))
KALSHI = "https://api.elections.kalshi.com/trade-api/v2"
VERSION = "1.0"

LIP_SAMPLE = int(os.environ.get("SLOW_LIP_SAMPLE", "40"))
WEATHER_SERIES = [s for s in os.environ.get("SLOW_WEATHER_SERIES", "KXHIGHNY,KXHIGHCHI,KXHIGHMIA,KXHIGHLAX").split(",") if s]
RATE = float(os.environ.get("SLOW_RATE", "1.0"))            # requests per second, everything included (the public
                                                            # endpoints 429 near 2/s while the 15-minute scanner runs)
BOOK_EVERY = float(os.environ.get("SLOW_BOOK_EVERY", "120"))
PRINTS_EVERY = float(os.environ.get("SLOW_PRINTS_EVERY", "600"))
PROGRAMS_EVERY = 1800
WEATHER_LIST_EVERY = 600
META_EVERY = 6 * 3600           # status / close time of a live market
META_CLOSED_EVERY = 600         # result of a market past its close
BOOK_HEARTBEAT = 900            # rewrite an unchanged book this often
BOOK_LEVELS = 30
DROP_AFTER = 8 * 86400          # stop tracking a market this long after its close if it never settled

log = logging.getLogger("slow")

SCHEMA = """
CREATE TABLE IF NOT EXISTS programs (
    id TEXT PRIMARY KEY, market_ticker TEXT, type TEXT, reward REAL, target_size REAL, discount REAL,
    start_ts REAL, end_ts REAL, first_seen REAL, last_seen REAL);
CREATE INDEX IF NOT EXISTS idx_programs_ticker ON programs(market_ticker);
CREATE TABLE IF NOT EXISTS markets (
    ticker TEXT PRIMARY KEY, grp TEXT NOT NULL, series TEXT, event TEXT, title TEXT, sub_title TEXT,
    strike TEXT, tick TEXT, open_ts REAL, close_ts REAL, status TEXT, result TEXT, settled_ts REAL,
    added_ts REAL, meta_ts REAL, dropped_ts REAL);
CREATE TABLE IF NOT EXISTS books (t REAL NOT NULL, ticker TEXT NOT NULL, yes TEXT, no TEXT);
CREATE INDEX IF NOT EXISTS idx_books ON books(ticker, t);
CREATE TABLE IF NOT EXISTS prints (
    trade_id TEXT PRIMARY KEY, ticker TEXT NOT NULL, t REAL NOT NULL, yes_price REAL, count REAL, taker TEXT) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS idx_prints ON prints(ticker, t);
CREATE TABLE IF NOT EXISTS polls (t INTEGER PRIMARY KEY, ok INTEGER, err INTEGER, tracked INTEGER);
CREATE TABLE IF NOT EXISTS runs (started TEXT, version TEXT, note TEXT);
"""


def ts(s):
    return datetime.fromisoformat(s.replace("Z", "+00:00")).timestamp() if s else None


def iso(t=None):
    return datetime.fromtimestamp(t or time.time(), timezone.utc).isoformat(timespec="seconds")


class Api:
    """Rate-limited GETs.  A 429 pauses everything for 30 s; other errors are logged and returned as None."""

    def __init__(self):
        self.c = httpx.Client(timeout=15, headers={"User-Agent": f"slow-market-recorder/{VERSION} (read-only research)"})
        self.next_t = 0.0
        self.ok = self.err = 0

    def get(self, path, **params):
        wait = self.next_t - time.time()
        if wait > 0:
            time.sleep(wait)
        self.next_t = time.time() + 1.0 / RATE
        try:
            r = self.c.get(f"{KALSHI}{path}", params=params)
            if r.status_code == 429:
                self.err += 1
                log.warning("rate limited on %s; pausing 30 s", path)
                self.next_t = time.time() + 30
                return None
            if r.status_code == 404:
                self.err += 1
                return {"_missing": True}
            r.raise_for_status()
            self.ok += 1
            return r.json()
        except Exception as e:
            self.err += 1
            log.error("GET %s: %s: %s", path, type(e).__name__, e)
            return None


class Recorder:
    def __init__(self):
        self.db = sqlite3.connect(DB_PATH)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("PRAGMA synchronous=NORMAL")
        self.db.executescript(SCHEMA)
        self.db.execute("INSERT INTO runs VALUES (?,?,?)", (iso(), VERSION, os.environ.get("SLOW_RUN_NOTE", "")))
        self.db.commit()
        self.api = Api()
        self.live = {}              # ticker -> {"grp", "close_ts", "book_t", "prints_t", "meta_t", "last_print_ts", "last_book", "book_written"}
        for tk, grp, close_ts in self.db.execute(
                "SELECT ticker, grp, close_ts FROM markets WHERE result IS NULL AND dropped_ts IS NULL"):
            mx = self.db.execute("SELECT MAX(t) FROM prints WHERE ticker=?", (tk,)).fetchone()[0]
            self.live[tk] = self._state(grp, close_ts, mx)
        self.programs_t = self.weather_t = self.commit_t = 0.0
        self.poll_minute = int(time.time()) // 60
        self.stop = False

    @staticmethod
    def _state(grp, close_ts, last_print_ts=None):
        return {"grp": grp, "close_ts": close_ts, "book_t": 0.0, "prints_t": 0.0, "meta_t": time.time(),
                "last_print_ts": last_print_ts, "last_book": None, "book_written": 0.0}

    # ----- which markets to track -----
    def add_market(self, m, grp):
        tk = m["ticker"]
        if tk in self.live:
            return
        close_ts = ts(m.get("close_time"))
        now = time.time()
        self.db.execute("""INSERT OR IGNORE INTO markets (ticker, grp, series, event, title, sub_title, strike, tick,
                           open_ts, close_ts, status, result, added_ts, meta_ts) VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
                        (tk, grp, (m.get("event_ticker") or tk).split("-")[0], m.get("event_ticker"), m.get("title"),
                         m.get("yes_sub_title"), json.dumps({k: m.get(k) for k in ("strike_type", "floor_strike", "cap_strike")}),
                         m.get("price_level_structure"), ts(m.get("open_time")), close_ts, m.get("status"),
                         m.get("result") or None, now, now))
        self.live[tk] = self._state(grp, close_ts)
        log.info("tracking %s (%s): %s | closes %s", tk, grp, (m.get("title") or "")[:70], m.get("close_time"))

    def refresh_programs(self):
        now = time.time()
        cursor, progs = None, []
        for _ in range(20):
            j = self.api.get("/incentive_programs", status="active", limit=1000, **({"cursor": cursor} if cursor else {}))
            if not j or j.get("_missing"):
                return
            progs += j.get("incentive_programs") or []
            cursor = j.get("next_cursor")
            if not cursor:
                break
        for p in progs:
            self.db.execute("""INSERT INTO programs VALUES (?,?,?,?,?,?,?,?,?,?)
                               ON CONFLICT(id) DO UPDATE SET last_seen=excluded.last_seen, reward=excluded.reward,
                               end_ts=excluded.end_ts""",
                            (p["id"], p.get("market_ticker"), p.get("incentive_type"), (p.get("period_reward") or 0) / 10000,
                             float(p.get("target_size_fp") or 0), (p.get("discount_factor_bps") or 0) / 10000,
                             ts(p.get("start_date")), ts(p.get("end_date")), now, now))
        liq = sorted({p["market_ticker"] for p in progs if p.get("incentive_type") == "liquidity" and p.get("market_ticker")},
                     key=lambda t: hashlib.sha1(t.encode()).hexdigest())
        have = sum(1 for s in self.live.values() if s["grp"] == "lip")
        known = {r[0] for r in self.db.execute("SELECT ticker FROM markets")}
        added = 0
        for tk in liq:
            if have + added >= LIP_SAMPLE:
                break
            if tk in known:
                continue
            j = self.api.get(f"/markets/{tk}")
            m = (j or {}).get("market")
            if not m or m.get("status") not in ("active", "open"):
                continue
            self.add_market(m, "lip")
            added += 1
        log.info("incentive programs: %d active (%d liquidity markets); tracking %d lip markets (+%d)",
                 len(progs), len(liq), have + added, added)
        self.db.commit()

    def refresh_weather(self):
        added = 0
        for series in WEATHER_SERIES:
            cursor = None
            for _ in range(5):
                j = self.api.get("/markets", series_ticker=series, status="open", limit=200, **({"cursor": cursor} if cursor else {}))
                if not j or j.get("_missing"):
                    break
                for m in j.get("markets") or []:
                    if m["ticker"] not in self.live:
                        self.add_market(m, "weather")
                        added += 1
                cursor = j.get("cursor")
                if not cursor:
                    break
        if added:
            log.info("weather: +%d markets", added)
        self.db.commit()

    # ----- per-market jobs -----
    @staticmethod
    def _levels(rows):
        """Kalshi lists bids worst first; keep the best BOOK_LEVELS, best first, as [[price, size], ...]."""
        out = [[round(float(p), 4), round(float(s), 2)] for p, s in (rows or []) if float(s) > 0]
        out.sort(reverse=True)
        return json.dumps(out[:BOOK_LEVELS], separators=(",", ":"))

    def poll_book(self, tk, st, now):
        j = self.api.get(f"/markets/{tk}/orderbook")
        if not j or j.get("_missing"):
            return
        ob = j.get("orderbook_fp") or {}
        cur = (self._levels(ob.get("yes_dollars")), self._levels(ob.get("no_dollars")))
        if cur != st["last_book"] or now - st["book_written"] >= BOOK_HEARTBEAT:
            st["last_book"], st["book_written"] = cur, now
            self.db.execute("INSERT INTO books VALUES (?,?,?,?)", (time.time(), tk, *cur))

    def poll_prints(self, tk, st, now):
        floor = int((st["last_print_ts"] or now - 3600) - 5)
        cursor = None
        for _ in range(10):
            j = self.api.get("/markets/trades", ticker=tk, limit=1000, min_ts=floor, **({"cursor": cursor} if cursor else {}))
            if not j or j.get("_missing"):
                return
            trades = j.get("trades") or []
            for tr in trades:
                t = ts(tr["created_time"])
                taker = tr.get("taker_outcome_side") or tr.get("taker_side")
                self.db.execute("INSERT OR IGNORE INTO prints VALUES (?,?,?,?,?,?)",
                                (tr["trade_id"], tk, t, float(tr["yes_price_dollars"]), float(tr.get("count_fp") or 0), taker))
                st["last_print_ts"] = max(st["last_print_ts"] or 0, t)
            cursor = j.get("cursor")
            if not cursor or len(trades) < 1000:
                break

    def poll_meta(self, tk, st, now):
        j = self.api.get(f"/markets/{tk}")
        m = (j or {}).get("market")
        if not m:
            if st["close_ts"] and now - st["close_ts"] > DROP_AFTER:
                self.db.execute("UPDATE markets SET dropped_ts=? WHERE ticker=?", (now, tk))
                self.live.pop(tk, None)
            return
        close_ts = ts(m.get("close_time"))
        st["close_ts"] = close_ts
        res = m.get("result") if m.get("result") in ("yes", "no") else None
        self.db.execute("UPDATE markets SET status=?, close_ts=?, meta_ts=?, result=COALESCE(?, result), settled_ts=CASE WHEN ? IS NOT NULL THEN ? ELSE settled_ts END WHERE ticker=?",
                        (m.get("status"), close_ts, now, res, res, now, tk))
        if res:
            self.poll_prints(tk, st, now)           # last prints before it leaves the list
            self.live.pop(tk, None)
            log.info("settled %s: %s", tk, res)
        elif close_ts and now - close_ts > DROP_AFTER:
            self.db.execute("UPDATE markets SET dropped_ts=? WHERE ticker=?", (now, tk))
            self.live.pop(tk, None)
            log.warning("dropping %s: no result %d days after its close", tk, DROP_AFTER // 86400)

    def step(self):
        """Do the most overdue job; returns False when nothing is due."""
        now = time.time()
        if now - self.programs_t >= PROGRAMS_EVERY:
            self.programs_t = now
            self.refresh_programs()
            return True
        if now - self.weather_t >= WEATHER_LIST_EVERY:
            self.weather_t = now
            self.refresh_weather()
            return True
        best, due = None, 0.0
        for tk, st in self.live.items():
            closed = st["close_ts"] is not None and now > st["close_ts"]
            jobs = [("meta", now - st["meta_t"] - (META_CLOSED_EVERY if closed else META_EVERY))]
            if not closed:
                jobs += [("book", now - st["book_t"] - BOOK_EVERY), ("prints", now - st["prints_t"] - PRINTS_EVERY)]
            for name, over in jobs:
                if over > due:
                    best, due = (tk, st, name), over
        if best is None:
            return False
        tk, st, name = best
        st[{"meta": "meta_t", "book": "book_t", "prints": "prints_t"}[name]] = now
        getattr(self, f"poll_{name}")(tk, st, now)
        return True

    def run(self):
        log.info("slow recorder v%s started: db=%s lip sample=%d weather=%s rate=%.1f/s tracking %d from before",
                 VERSION, DB_PATH, LIP_SAMPLE, ",".join(WEATHER_SERIES), RATE, len(self.live))
        last_hb = 0.0
        while not self.stop:
            try:
                busy = self.step()
            except Exception:
                log.exception("step failed")
                busy = False
                time.sleep(5)
            now = time.time()
            if now - self.commit_t >= 5:
                self.commit_t = now
                minute = int(now) // 60
                if minute != self.poll_minute:
                    self.db.execute("INSERT OR REPLACE INTO polls VALUES (?,?,?,?)",
                                    (self.poll_minute * 60, self.api.ok, self.api.err, len(self.live)))
                    self.poll_minute, self.api.ok, self.api.err = minute, 0, 0
                self.db.commit()
            if now - last_hb >= 600:
                last_hb = now
                n = {g: sum(1 for s in self.live.values() if s["grp"] == g) for g in ("lip", "weather")}
                rows = {t: self.db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in ("books", "prints")}
                log.info("tracking %d lip + %d weather markets; %d book rows, %d prints", n["lip"], n["weather"], rows["books"], rows["prints"])
            if not busy:
                time.sleep(0.5)
        self.db.commit()
        self.db.close()
        log.info("stopped")


def main():
    fmt = logging.Formatter("%(asctime)s %(levelname)s %(message)s")
    for h in (logging.StreamHandler(), RotatingFileHandler(LOG_PATH, maxBytes=2_000_000, backupCount=2)):
        h.setFormatter(fmt)
        log.addHandler(h)
    log.setLevel(logging.INFO)
    logging.getLogger("httpx").setLevel(logging.WARNING)
    rec = Recorder()

    def _stop(*_):
        rec.stop = True
    signal.signal(signal.SIGTERM, _stop)
    signal.signal(signal.SIGINT, _stop)
    rec.run()


if __name__ == "__main__":
    sys.exit(main())
