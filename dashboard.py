#!/usr/bin/env python3
"""
Local web dashboard for btc_scanner.db (v5). Standard library only.

Headline is the maker simulation (analysis.simulate_maker with the frozen A.MAKER parameters): resting bid
2c under the leader, fills only when a print goes through strictly after the placement second, cancelled when
the leader reverts, held to settlement.  The taker follow trade is shown for reference only.  The ideas under test (calib.py: calibration + favourite
taker; arb.py: cross-venue hedge; fade.py: overreaction fade + adverse-selection diagnostic; lastmin.py: last-minute
favourite; quote.py: calm two-sided quoting; openlag.py: window-open staleness; btclead.py: BTC leads the alts) are
judged only on data collected since analysis.IDEAS_SINCE, or since the latest collector run (`runs` table) when that
is later: the header shows "fresh run started ... day N of 5".

  /                          page; ?asset=BTC|ETH|SOL|XRP|GOLD|WTI|ALL  ?kiosk=1  ?theme=dark
  /api/live?asset=BTC        cheap, every few seconds: reference price, current window, implied series
  /api/stats?asset=BTC       simulations; computed on request (POST /api/refresh) and cached to disk, or every
                             STATS_TTL s when BTC_DASHBOARD_TTL > 0
"""

import json
import os
import threading
import time
import traceback
from datetime import datetime, timezone
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import urlparse, parse_qs

import analysis as A
import arb
import btclead
import calib
import fade
import lastmin
import openlag
import quote

HERE = os.path.dirname(os.path.abspath(__file__))
DB_PATH = os.environ.get("BTC_SCANNER_DB", os.path.join(HERE, "btc_scanner.db"))
PORT = int(os.environ.get("BTC_DASHBOARD_PORT", "8080"))
STATS_TTL = int(os.environ.get("BTC_DASHBOARD_TTL", "0"))          # 0 = only when the refresh button is pressed
CACHE_PATH = os.environ.get("BTC_DASHBOARD_CACHE", DB_PATH + ".stats.json")
WINDOW = 900

_cache, _lock = {}, threading.Lock()
_refresh_req = threading.Event()


def _asset(q):
    a = (q.get("asset", ["BTC"])[0] or "BTC").upper()
    return None if a == "ALL" else a


def active_assets(db, days=1):
    """Assets with a window listed within `days` of the newest window (WTI was dropped but its old windows remain).
    Relative to the newest window, not the clock, so a collector outage does not empty the tabs."""
    rows = db.execute("SELECT asset, MAX(start) FROM windows GROUP BY asset").fetchall()
    newest = max((mx for _, mx in rows if mx), default=0)
    return [a for a, mx in sorted(rows) if mx and mx >= newest - 86400 * days]


RUN_DAYS = 21         # the fresh-data run the header counts down ("day N of 5")
COVERAGE_TABLES = (   # (table, how to count, column holding the newest time)
    ("windows", "count", "start"), ("ticks", "rowid", "t"), ("spot", "rowid", "t"), ("checks", "rowid", "t"),
    ("trades", "rowid", "t"), ("latency", "count", "t"), ("poly_trades", "rowid", "t"), ("depth", "rowid", "t"),
    ("spot2", "rowid", "t"), ("ladder_markets", "count", "expiry"), ("ladder_ticks", "rowid", "t"),
    ("ladder_trades", "rowid", "t"), ("runs", "count", "started"), ("trade_px", "count", "t"),
    ("feed_gaps", "rowid", "t_up"))


def _tables(db):
    return {r[0] for r in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}


def run_info(db, now=None):
    """First row of the collector's `runs` table (the run starts when the database does; restarts add rows but
    do not reset the day count), with the day count; None if absent."""
    try:
        if "runs" not in _tables(db):
            return None
        r = db.execute("SELECT started, version, assets, note FROM runs ORDER BY started ASC LIMIT 1").fetchone()
    except Exception:
        return None
    if not r or not r[0]:
        return None
    try:
        t0 = datetime.fromisoformat(r[0].replace("Z", "+00:00")).timestamp()
    except ValueError:
        return None
    now = now or time.time()
    return {"started": r[0], "started_t": t0, "version": r[1], "assets": r[2], "note": r[3],
            "day": max(1, int((now - t0) // 86400) + 1), "days": RUN_DAYS}


def fresh_t0(run):
    """Epoch from which an idea's trades count as fresh: IDEAS_SINCE (local midnight) or the run start, whichever is later."""
    t0 = time.mktime(time.strptime(A.IDEAS_SINCE, "%Y-%m-%d"))
    if run and run["started_t"] > t0:
        t0 = run["started_t"]
    return t0


def _oos(trades, t0, pnl_key="pnl"):
    """Tally of the trades at or after t0 plus the trades still needed for t = 2 (A.out_of_sample with an epoch)."""
    sel = [t for t in trades if t["t"] >= t0]
    out = A._tally(sel, pnl_key)
    out["need_for_t2"] = A.trades_for_t(sel, pnl_key=pnl_key)
    out["since_t"] = t0
    return out


def coverage_tables(db):
    """Row counts (exact for small tables, MAX(rowid) estimates for the big ones) and the newest timestamp per table,
    tolerant of tables the collector version in use does not write."""
    have = _tables(db)
    out = []
    for name, how, tcol in COVERAGE_TABLES:
        row = {"table": name, "rows": None, "approx": how == "rowid", "newest": None, "present": name in have}
        if name in have:
            try:
                if how == "count":
                    row["rows"] = db.execute(f"SELECT COUNT(*) FROM {name}").fetchone()[0]
                    v = db.execute(f"SELECT MAX({tcol}) FROM {name}").fetchone()[0]
                else:
                    row["rows"] = db.execute(f"SELECT MAX(rowid) FROM {name}").fetchone()[0] or 0
                    v = db.execute(f"SELECT {tcol} FROM {name} WHERE rowid=(SELECT MAX(rowid) FROM {name})").fetchone()
                    v = v[0] if v else None
                if isinstance(v, str):
                    try:
                        v = datetime.fromisoformat(v.replace("Z", "+00:00")).timestamp()
                    except ValueError:
                        v = None
                row["newest"] = round(v, 0) if isinstance(v, (int, float)) else None
            except Exception:
                pass
        out.append(row)
    return out


def live(asset):
    db = A.connect(DB_PATH)
    now = time.time()
    shown = asset or "BTC"
    cur = A.current_window(db, now, shown)
    out = {"generated": datetime.now(timezone.utc).isoformat(timespec="seconds"), "asset": asset or "ALL",
           "shown": shown, "current": cur, "kinds": A.asset_kinds(db),
           "implied": A.implied_series(db, shown, cur["start"]),
           "spot_series": [(round(t, 1), round(p, 5)) for t, p in A.spot_series(db, shown, cur["start"], 5)],
           "assets": active_assets(db)}
    out["spots"] = {}
    for a in out["assets"]:
        r = db.execute("SELECT price, t FROM spot WHERE asset=? ORDER BY t DESC LIMIT 1", (a,)).fetchone()
        w = db.execute("SELECT strike FROM windows WHERE asset=? AND start=?", (a, cur["start"])).fetchone()
        if r:
            out["spots"][a] = {"price": r[0], "open": (w[0] if w and w[0] else None) or A.spot_at(db, a, cur["start"]),
                               "age": round(now - r[1], 1)}
    db.close()
    return out


def _sim_summary(sim):
    return {k: v for k, v in sim.items() if k != "list"}


def _curve(lst, key="pnl"):
    cum, out = 0.0, []
    for e in lst:
        cum += e[key]
        out.append([e["t"], round(cum, 3)])
    return out


def _no_list(d):
    return {k: v for k, v in d.items() if k != "list"}


def _finish(out, paper, real, maker, dis, ref, latency, cal, ab, fd, adv, lm, qt, ol, bl):
    """Fill the derived fields (tables, curve, buckets) from the simulation results."""
    out["paper"], out["follow"] = _sim_summary(paper), _sim_summary(real)
    out["maker"], out["maker_trades"] = _sim_summary(maker), maker["list"][-10:][::-1]
    for k in ("cancel_second", "live"):
        if isinstance(out["maker"].get(k), dict):
            out["maker"][k] = _no_list(out["maker"][k])
    out["disagree"], out["ref"] = _sim_summary(dis), _sim_summary(ref)
    out["latency"] = latency
    out["frozen_since"] = A.FROZEN_SINCE
    cum = 0.0
    out["curve_maker"] = []
    for e in maker["list"]:
        cum += e["pnl"]
        out["curve_maker"].append([e["t"], round(cum, 3)])
    cum = 0.0
    out["curve_follow"] = []
    for e in real["list"]:
        cum += e["pnl"]
        out["curve_follow"].append([e["t"], round(cum, 3)])
    L = maker["list"]
    out["buckets"] = {
        "bid": A.buckets(L, "bid", [0.05, 0.3, 0.5, 0.7, 0.951], ["5-30c", "30-50c", "50-70c", "70-95c"]),
        "secs_left": A.buckets(L, "secs_left", [30, 120, 300, 600, 901], ["30-120 s", "2-5 min", "5-10 min", "10-15 min"]),
        "behind": A.buckets(L, "kalshi_behind", [0.05, 0.08, 0.12, 0.2, 1.0], ["0.05-0.08", "0.08-0.12", "0.12-0.20", "0.20+"])}
    # ideas under test (judged only on data since A.IDEAS_SINCE)
    out["ideas_since"] = A.IDEAS_SINCE
    try:
        out["disagree"]["oos"] = A.out_of_sample(dis["list"], since=A.IDEAS_SINCE)
    except (KeyError, TypeError):
        pass
    out["calib"] = {**{k: v for k, v in cal.items() if k not in ("favourite", "favourite_model")},
                    "favourite": _no_list(cal["favourite"]), "favourite_model": _no_list(cal["favourite_model"]),
                    "favourite_trades": cal["favourite"]["list"][-10:][::-1]}
    out["arb"] = {k: v for k, v in ab.items() if k != "hedge_list"}
    out["fade"] = {**_no_list(fd), "fade_trades": fd["list"][-10:][::-1],
                   "oos_scalp": A.out_of_sample(fd["list"], since=A.IDEAS_SINCE, pnl_key="scalp_pnl")}
    out["adverse"] = _no_list(adv)
    out["curve_fade"] = _curve(fd["list"])
    out["curve_fav"] = _curve(cal["favourite"]["list"])
    # second batch of ideas (lastmin / quote / openlag / btclead), summaries only
    out["lastmin"] = {**{k: v for k, v in lm.items() if k not in ("favourite", "favourite_100")},
                      "favourite": _no_list(lm["favourite"]),
                      "favourite_100": {k: v for k, v in lm["favourite_100"].items() if k != "_list"}}
    out["quote"] = {k: v for k, v in qt.items() if k not in ("list", "_adverse_rows", "_slots")}
    out["openlag"] = {**{k: v for k, v in ol.items() if k not in ("taker", "maker")},
                      "taker": _no_list(ol["taker"]), "maker": _no_list(ol["maker"])}
    out["btclead"] = None if bl is None else {**{k: v for k, v in bl.items() if k not in ("taker", "maker", "lags")},
                                              "taker": _no_list(bl["taker"]), "maker": _no_list(bl["maker"])}
    # fresh tallies from the later of IDEAS_SINCE and the current collector run (the modules' own `oos` use IDEAS_SINCE)
    t0 = fresh_t0(out.get("run"))
    out["fresh_t0"] = t0
    out["fresh_since"] = datetime.fromtimestamp(t0, timezone.utc).isoformat(timespec="seconds")
    hedge_list = ab.get("hedge_list", []) if ab.get("poly") else None
    out["fresh"] = {"maker": _oos(maker["list"], t0),
                    "maker_live": _oos((maker.get("live") or {}).get("list", []), t0),
                    "maker_cancel_second": _oos((maker.get("cancel_second") or {}).get("list", []), t0),
                    "quote_slots": _oos(qt.get("_slots", []), t0),
                    "favourite": _oos(cal["favourite"]["list"], t0),
                    "favourite_model": _oos(cal["favourite_model"]["list"], t0),
                    "hedge": _oos(hedge_list, t0) if hedge_list is not None else None,
                    "fade": _oos(fd["list"], t0), "fade_scalp": _oos(fd["list"], t0, "scalp_pnl"),
                    "disagree": _oos(dis["list"], t0) if dis.get("list") and all("cost" in e for e in dis["list"]) else None}
    sc = qt.get("unwind") or {}
    out["ideas2"] = [
        {"name": "Last-minute favourite: 90-98c, 2+ bps past the strike, 20+ showing (taker)",
         "ins": _no_list(lm["favourite"]), "fresh": _oos(lm["favourite"]["list"], t0)},
        {"name": "Last-minute favourite, 100+ showing",
         "ins": {k: v for k, v in lm["favourite_100"].items() if k != "_list"},
         "fresh": _oos(lm["favourite_100"].get("_list", []), t0)},
        {"name": "Calm quoting: both sides 2c off the leader's mid, hold", "ins": out["quote"], "fresh": _oos(qt["list"], t0)},
        {"name": "Calm quoting, unwind at the bid 60 s later",
         "ins": {"trades": qt.get("trades"), "wins": sc.get("wins"), "pnl": sc.get("pnl"), "roi": sc.get("roi"),
                 "t_stat": sc.get("t_stat"), "per_trade": sc.get("per_trade")},
         "fresh": _oos(qt["list"], t0, "pnl_unwind")},
        {"name": "Window open: buy the side spot favours in the first 60 s (taker)",
         "ins": _no_list(ol["taker"]), "fresh": _oos(ol["taker"]["list"], t0)},
        {"name": "Window open, rest 1c inside the bid for 30 s", "ins": _no_list(ol["maker"]), "fresh": _oos(ol["maker"]["list"], t0)},
        {"name": "BTC leads the alts: take the alt's Kalshi side 1 s after a BTC move",
         "ins": None if bl is None else _no_list(bl["taker"]), "fresh": None if bl is None else _oos(bl["taker"]["list"], t0)},
        {"name": "BTC leads the alts, rest 1c inside the bid for 60 s",
         "ins": None if bl is None else _no_list(bl["maker"]), "fresh": None if bl is None else _oos(bl["maker"]["list"], t0)},
    ]
    out["ideas_reading"] = ("Dead on the first five days of data: the last-minute favourite wins 98% at a 98c ask, which is "
                            "fair, and past 5 bps the favoured side's ask vanishes or sits at 99c where the 1c fee beats any "
                            "win rate; calm quoting is flat because the leader drifts 2 points against each fill within "
                            "30 s; the open-window direction is informative but already priced by Kalshi and Polymarket; "
                            "the alt books reprice within seconds of a BTC move (t −2.5 to −2.9). "
                            "They stay here so the fresh columns can overrule that.")
    out["_lists"] = {"paper": paper, "real": real, "maker": maker, "dis": dis, "ref": ref, "latency": latency,
                     "calib": cal, "arb": ab, "fade": fd, "adverse": adv, "lastmin": lm, "quote": qt, "openlag": ol,
                     "btclead": bl}
    out["per_asset"] = []
    out["computed"] = datetime.now(timezone.utc).isoformat(timespec="seconds")
    return out


def _base(db, asset):
    out = {"asset": asset or "ALL", "coverage": A.coverage(db, asset), "poly": A.has_poly(db, asset),
           "kinds": A.asset_kinds(db), "quote_age": A.quote_age(db, asset)}
    s = A.settlement(db, asset)
    out["settlement"] = {k: s[k] for k in ("settled", "both", "mismatches", "pending", "grid", "ups", "mismatch_list")}
    out["recent_windows"] = A.recent_windows(db, asset)
    out["run"] = run_info(db)
    out["coverage_tables"] = coverage_tables(db)
    return out


def compute_stats(db, asset):
    out = _base(db, asset)
    paper = A.simulate_lag(db, "leader", asset, latency=0.0)
    real = A.simulate_lag(db, "leader", asset, latency=A.LATENCY)
    maker = A.simulate_maker(db, asset)
    dis = A.simulate_disagree(db, asset)
    ref = A.simulate_lag(db, "ref", asset, latency=A.LATENCY)
    latency = A.feed_latency(db, asset)
    cal = calib.run(db, asset)
    ab = arb.run(db, asset)
    fd = fade.run(db, asset)
    adv = fade.adverse(db, maker["list"], asset)
    lm = lastmin.run(db, asset)
    qt = quote.run(db, asset)
    ol = openlag.run(db, asset)
    bl = btclead.run(db, asset) if asset in btclead.ALTS else None
    return _finish(out, paper, real, maker, dis, ref, latency, cal, ab, fd, adv, lm, qt, ol, bl)


def _merge_lag(parts, trigger):
    """Combine per-asset simulate_lag results into the all-assets result without recomputing."""
    trades = sorted((e for p in parts for e in p["list"]), key=lambda e: e["t"])
    out = A._tally(trades)
    scalp = A._tally(trades, "scalp_pnl")
    lags = [l for p in parts for l in p.get("_lags", [])]
    out.update(trigger=trigger, events=sum(p["events"] for p in parts), followed=sum(p["followed"] for p in parts),
               median_lag=round(A.statistics.median(lags), 1) if lags else None, signals=sum(p["signals"] for p in parts),
               avg_slip=round(A.statistics.mean(e["slip"] for e in trades), 4) if trades else None,
               scalp_pnl=scalp["pnl"], scalp_wins=scalp["wins"], scalp_roi=scalp["roi"], scalp_per_trade=scalp["per_trade"],
               scalp_t=scalp["t_stat"], list=trades, latency=parts[0]["latency"] if parts else A.LATENCY)
    return out


def _base_all(db, blocks):
    """_base(db, None) without its full-table scans: counts and quote ages are sums over the finished blocks."""
    if not blocks:
        return _base(db, None)
    cv = [b["coverage"] for b in blocks]
    ticks = {}
    for c in cv:
        for venue, n in (c.get("ticks") or {}).items():
            ticks[venue] = ticks.get(venue, 0) + n
    firsts, lasts = [c["first"] for c in cv if c.get("first")], [c["last"] for c in cv if c.get("last")]
    coverage = {k: sum(c.get(k) or 0 for c in cv) for k in ("windows", "checks", "spot_rows", "trades", "contracts", "trade_windows")}
    coverage.update(ticks=ticks, first=min(firsts) if firsts else None, last=max(lasts) if lasts else None,
                    hours=max((c.get("hours") or 0 for c in cv), default=0))
    qa = [(b["quote_age"], b["coverage"].get("checks") or 0) for b in blocks if b.get("quote_age")]

    def wavg(i):
        xs = [(q[i], n) for q, n in qa if q[i] is not None and n]
        return sum(x * n for x, n in xs) / sum(n for _, n in xs) if xs else None

    def wmax(i):
        return max((q[i] for q, _ in qa if q[i] is not None), default=None)
    out = {"asset": "ALL", "coverage": coverage, "poly": A.has_poly(db, None), "kinds": A.asset_kinds(db),
           "quote_age": (wavg(0), wavg(1), wmax(2), wmax(3))}
    st = A.settlement(db, None)
    out["settlement"] = {k: st[k] for k in ("settled", "both", "mismatches", "pending", "grid", "ups", "mismatch_list")}
    out["recent_windows"] = A.recent_windows(db, None)
    out["run"] = run_info(db)
    out["coverage_tables"] = coverage_tables(db)
    return out


def merge_all(db, blocks):
    out = _base_all(db, blocks)
    ls = [b["_lists"] for b in blocks]
    paper = _merge_lag([x["paper"] for x in ls], "leader")
    real = _merge_lag([x["real"] for x in ls], "leader")
    ref = _merge_lag([x["ref"] for x in ls], "ref")
    mk = sorted((e for x in ls for e in x["maker"]["list"]), key=lambda e: e["t"])
    maker = A._tally(mk)
    orders = sum(x["maker"]["orders"] for x in ls)
    m0 = ls[0]["maker"] if ls else {}
    maker.update(orders=orders, fills=len(mk), cancelled=sum(x["maker"].get("cancelled", 0) for x in ls),
                 fill_rate=round(100 * len(mk) / orders, 1) if orders else None,
                 windows_with_trades=sum(x["maker"]["windows_with_trades"] for x in ls),
                 margin=m0.get("margin", A.MAKER["margin"]), skip_first=m0.get("skip_first", A.MAKER["skip_first"]),
                 fee_rate=m0.get("fee_rate", A.MAKER_FEE_RATE), cancel=m0.get("cancel", A.MAKER["cancel"]),
                 by_day=A.per_day(mk), need_for_t2=A.trades_for_t(mk), oos=A.out_of_sample(mk), list=mk)
    for k in ("cancel_second", "live"):
        sub = sorted((e for x in ls for e in (x["maker"].get(k) or {}).get("list", [])), key=lambda e: e["t"])
        maker[k] = {**A._tally(sub), "need_total": A.trades_for_t(sub), "list": sub}
    lv = [x["maker"].get("live") or {} for x in ls]
    maker["live"].update(orders=sum(v.get("orders", 0) for v in lv), rejected=sum(v.get("rejected", 0) for v in lv),
                         fills=len(maker["live"]["list"]), order_lat=A.MAKER_LIVE["order_lat"],
                         cancel_lat=A.MAKER_LIVE["cancel_lat"], eval_fills=A.MAKER_LIVE["eval_fills"],
                         have_px=any(v.get("have_px") for v in lv))
    dl = sorted((e for x in ls for e in x["dis"]["list"]), key=lambda e: e["t"])
    dis = A._tally(dl)
    dis.update(edge=0.05, persist=10, list=dl)
    latency = {}
    for x in ls:
        for feed, v in (x.get("latency") or {}).items():
            cur = latency.setdefault(feed, {"n": 0, "p50s": [], "p95": None, "max": None, "last": None})
            cur["n"] += v.get("n") or 0
            if v.get("p50") is not None:
                cur["p50s"].append(v["p50"])
            for k in ("p95", "max", "last"):
                if v.get(k) is not None:
                    cur[k] = v[k] if cur[k] is None else max(cur[k], v[k])
    for feed, cur in latency.items():
        p50s = cur.pop("p50s")
        cur["p50"] = round(sum(p50s) / len(p50s), 3) if p50s else None
    cal = calib.merge([x["calib"] for x in ls])
    ab = arb.merge([x["arb"] for x in ls])
    fd = fade.merge([x["fade"] for x in ls])
    adv = fade.merge_adverse([x["adverse"] for x in ls])
    lm = lastmin.merge([x["lastmin"] for x in ls])
    qt = quote.merge([x["quote"] for x in ls])
    ol = openlag.merge([x["openlag"] for x in ls])
    blp = [x["btclead"] for x in ls if x.get("btclead")]
    bl = btclead.merge(blp) if blp else None
    return _finish(out, paper, real, maker, dis, ref, latency, cal, ab, fd, adv, lm, qt, ol, bl)


def summary_row(res):
    F, M, st, cv = res["follow"], res["maker"], res["settlement"], res["coverage"]
    return {"asset": res["asset"], "kind": res["kinds"].get(res["asset"]), "windows": cv["windows"], "settled": st["settled"],
            "mismatches": st["mismatches"] if res["poly"] else None,
            "maker_fills": M["fills"], "maker_orders": M["orders"], "maker_cancelled": M.get("cancelled", 0),
            "maker_pnl": M["pnl"], "maker_roi": M["roi"], "maker_t": M.get("t_stat"),
            "signals": F["events"], "trades": F["trades"], "hold_pnl": F["pnl"], "hold_roi": F["roi"],
            "median_lag": F["median_lag"], "contracts": cv["contracts"],
            "favourite_trades": res["calib"]["favourite"]["trades"], "favourite_pnl": res["calib"]["favourite"]["pnl"],
            "fade_fills": res["fade"]["fills"], "fade_pnl": res["fade"]["pnl"]}


_status = {"refreshes": 0, "last_start": None, "last_end": None, "last_secs": None, "errors": [], "assets": {}, "running": False,
           "mode": "on request" if STATS_TTL <= 0 else f"every {STATS_TTL}s"}


def _err(where):
    _status["errors"] = (_status["errors"] + [f"{datetime.now(timezone.utc).isoformat(timespec='seconds')} {where}: "
                                              + traceback.format_exc().strip().splitlines()[-1]])[-10:]
    traceback.print_exc()


def _now():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def _db_identity(db=None):
    """The first collector start recorded in the database: which run a cached block belongs to. None if unknown."""
    own = db is None
    try:
        if own:
            if not os.path.exists(DB_PATH):
                return None
            db = A.connect(DB_PATH)
        r = run_info(db)
        return r["started"] if r else None
    except Exception:
        return None
    finally:
        if own and db is not None:
            db.close()


def _publish(results):
    """Put the finished blocks in the cache with the per-asset table built from what is done so far, and save."""
    table = [summary_row(r) for a, r in results.items() if a is not None]
    with _lock:
        for asset, res in results.items():
            pub = {k: v for k, v in res.items() if k != "_lists"}     # merge_all still needs res["_lists"]
            pub["per_asset"] = table
            _cache[asset] = (time.time(), pub)
    save_cache()


def refresh_all():
    """Recompute every asset once, publishing each block as it finishes (a full pass can take hours on the Pi,
    so the page shows and the disk keeps whatever is done), then share the per-asset table between them.
    _status["assets"] records ok/failed/secs per asset; a failed asset keeps its old block, marked stale."""
    _status["last_start"] = _now()
    _status["assets"] = {}
    t_all = time.time()
    db = A.connect(DB_PATH)
    A.clear_cache()
    results = {}
    try:
        _status["db_id"] = _db_identity(db)
        for asset in active_assets(db):
            t0 = time.time()
            _status["assets"][asset] = {"state": "running", "at": _now()}
            try:
                res = compute_stats(db, asset)
                res["compute_secs"] = round(time.time() - t0, 1)
                results[asset] = res
                _status["assets"][asset] = {"state": "ok", "secs": res["compute_secs"], "at": _now()}
                _publish(results)
            except Exception:
                _err(asset)
                _status["assets"][asset] = {"state": "failed", "secs": round(time.time() - t0, 1), "at": _now(),
                                            "error": _status["errors"][-1]}
                with _lock:                     # the old block stays visible, but says so
                    old = _cache.get(asset)
                    if old:
                        old[1]["stale_error"] = _status["assets"][asset]
            finally:
                A.clear_cache()   # per-window tick series; keeping every asset's would hold gigabytes
            print(f"refresh {asset}: {_status['assets'][asset]}", flush=True)
        t0 = time.time()
        try:                                   # with no assets yet (fresh database) this still yields an ALL block
            res = merge_all(db, list(results.values()))   # with the run info and the coverage table
            res["compute_secs"] = round(time.time() - t0, 1)
            results[None] = res
            _status["assets"]["ALL"] = {"state": "ok", "secs": res["compute_secs"], "at": _now()}
        except Exception:
            _err("ALL")
            _status["assets"]["ALL"] = {"state": "failed", "at": _now(), "error": _status["errors"][-1]}
            with _lock:
                old = _cache.get(None)
                if old:
                    old[1]["stale_error"] = _status["assets"]["ALL"]
        failed_now = [a for a, st in _status["assets"].items() if st["state"] == "failed"]
        if None in results:
            results[None]["missing"] = [a for a in failed_now if a != "ALL"]
        with _lock:                             # blocks of assets no longer collected belong to another run
            for k in [k for k in _cache if k not in results and (k or "ALL") not in failed_now]:
                del _cache[k]
    finally:
        db.close()
    _status["refreshes"] += 1
    _status["last_end"] = _now()
    _status["last_secs"] = round(time.time() - t_all, 1)
    _publish(results)
    failed = [a for a, s in _status["assets"].items() if s["state"] == "failed"]
    print(f"refresh done in {_status['last_secs']} s; failed: {failed or 'none'}", flush=True)


MAX_RSS_MB = int(os.environ.get("BTC_DASHBOARD_MAX_RSS_MB", "1500"))


def _rss_mb():
    try:
        with open("/proc/self/statm") as f:
            return int(f.read().split()[1]) * os.sysconf("SC_PAGE_SIZE") // (1024 * 1024)
    except Exception:
        return 0


def save_cache():
    """Persist the last results so a restart serves them without recomputing (the refresh takes minutes)."""
    try:
        with _lock:
            data = {"saved": time.time(), "db_id": _status.get("db_id"),
                    "status": {k: _status.get(k) for k in ("refreshes", "last_start", "last_end",
                                                           "last_secs", "errors", "assets")},
                    "cache": {k or "ALL": {"t": v[0], "res": v[1]} for k, v in _cache.items()}}
        tmp = CACHE_PATH + ".tmp"
        with open(tmp, "w") as f:
            json.dump(data, f)
        os.replace(tmp, CACHE_PATH)
    except Exception:
        _err("save_cache")


def load_cache():
    try:
        with open(CACHE_PATH) as f:
            data = json.load(f)
    except FileNotFoundError:
        return False
    except Exception:
        _err("load_cache")
        return False
    cur = _db_identity()
    if data.get("db_id") != cur or cur is None:
        print(f"ignoring {CACHE_PATH}: it belongs to run {data.get('db_id')!r}, the database is run {cur!r}", flush=True)
        return False
    _status["db_id"] = cur
    with _lock:
        for k, v in data.get("cache", {}).items():
            _cache[None if k == "ALL" else k] = (v["t"], v["res"])
    _status.update({k: v for k, v in data.get("status", {}).items() if v is not None})
    print(f"loaded {len(data.get('cache', {}))} cached stat blocks from {CACHE_PATH}", flush=True)
    return bool(data.get("cache"))


def request_refresh():
    """Called by the page's button. Returns the status; the worker thread does the work."""
    if not _status["running"]:
        _refresh_req.set()
    return {**_status, "accepted": True}


def _do_refresh():
    _status["running"] = True
    try:
        refresh_all()
        save_cache()
    except Exception:                      # e.g. the database file does not exist yet: stay alive and retry later
        _err("refresh")
    finally:
        _status["running"] = False
    rss = _rss_mb()
    _status["rss_mb"] = rss
    if MAX_RSS_MB and rss > MAX_RSS_MB:
        # glibc rarely returns freed memory to the OS; restart (systemd Restart=always) rather than push the
        # collector into swap. The results were just saved, so the restart serves them straight away.
        print(f"dashboard RSS {rss} MB > {MAX_RSS_MB} MB after refresh; exiting for a clean restart", flush=True)
        os._exit(3)


def stats_worker():
    if not load_cache():
        _do_refresh()                      # nothing to show yet (first run): compute once
    while True:
        # on request, or on a timer when BTC_DASHBOARD_TTL > 0; with nothing cached yet (no database when the
        # dashboard started) try again every minute until a first pass succeeds
        timeout = STATS_TTL if STATS_TTL > 0 else None
        with _lock:
            if not _cache:
                timeout = 60
        _refresh_req.wait(timeout=timeout)
        _refresh_req.clear()
        _do_refresh()


def stats(asset):
    """Cached result from the background worker; never computes in the request thread (a full refresh takes
    minutes on the Pi and concurrent on-demand computes would stack up)."""
    with _lock:
        hit = _cache.get(asset)
    if hit:
        return hit[1]
    return {"pending": True, "asset": asset or "ALL", "started": _status["last_start"], "refreshes": _status["refreshes"]}


PAGE = r"""<!doctype html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1"><title>15-minute Market Scanner</title>
<style>
:root{color-scheme:light;
 --surface:#fcfcfb;--plane:#f9f9f7;--ink:#0b0b0b;--ink2:#52514e;--muted:#898781;--grid:#e1e0d9;--axis:#c3c2b7;--ring:rgba(11,11,11,.10);
 --kalshi:#2a78d6;--leader:#eb6834;--spot:#1baf7a;--hold:#2a78d6;--scalp:#1baf7a;
 --good:#006300;--bad:#d03b3b;--warn:#fab219;--fade:#8a4fd1;--fav:#b8860b}
@media (prefers-color-scheme:dark){:root:not([data-theme=light]){color-scheme:dark;
 --surface:#1a1a19;--plane:#0d0d0d;--ink:#f0efec;--ink2:#c3c2b7;--muted:#898781;--grid:#2c2c2a;--axis:#383835;--ring:rgba(255,255,255,.10);
 --kalshi:#3987e5;--leader:#d95926;--spot:#199e70;--hold:#3987e5;--scalp:#199e70;--good:#0ca30c;--bad:#e66767;--fade:#a985ea;--fav:#d6b14a}}
:root[data-theme=dark]{color-scheme:dark;
 --surface:#1a1a19;--plane:#0d0d0d;--ink:#f0efec;--ink2:#c3c2b7;--muted:#898781;--grid:#2c2c2a;--axis:#383835;--ring:rgba(255,255,255,.10);
 --kalshi:#3987e5;--leader:#d95926;--spot:#199e70;--hold:#3987e5;--scalp:#199e70;--good:#0ca30c;--bad:#e66767;--fade:#a985ea;--fav:#d6b14a}
*{box-sizing:border-box}
body{margin:0;padding:16px;font:14px/1.45 system-ui,-apple-system,"Segoe UI",sans-serif;color:var(--ink);background:var(--plane)}
.wrap{max-width:1180px;margin:0 auto}
header{display:flex;flex-wrap:wrap;align-items:baseline;gap:8px 16px;margin-bottom:12px}
h1{font-size:18px;font-weight:600;margin:0} .sub{color:var(--ink2);font-size:13px}
.filters{display:flex;flex-wrap:wrap;gap:8px;align-items:center;margin:0 0 14px}
.tabs{display:inline-flex;border:1px solid var(--ring);border-radius:8px;overflow:hidden;background:var(--surface)}
.tabs a{padding:6px 12px;text-decoration:none;color:var(--ink2);font-weight:500;border-right:1px solid var(--ring)}
.tabs a:last-child{border-right:0} .tabs a.on{background:var(--kalshi);color:#fff}
.grid{display:grid;gap:12px;grid-template-columns:repeat(auto-fit,minmax(300px,1fr))}
.card{background:var(--surface);border:1px solid var(--ring);border-radius:12px;padding:14px 16px;min-width:0}
.card h2{font-size:13px;font-weight:600;color:var(--ink2);margin:0 0 8px;letter-spacing:.01em}
.card h2 small{font-weight:400;color:var(--muted)}
.kpis{display:grid;gap:12px;grid-template-columns:repeat(auto-fit,minmax(170px,1fr));margin-bottom:12px}
@media (min-width:980px){.kpis{grid-template-columns:repeat(7,1fr)}}
body.kiosk .kpis{grid-template-columns:repeat(4,1fr)} body.kiosk .tile.lat{grid-column:span 2}
.tile .label{font-size:12px;color:var(--ink2)} .tile .value{font-size:26px;font-weight:600;line-height:1.15;margin:2px 0}
.tile.hero .value{font-size:48px} .tile .delta{font-size:12px;color:var(--ink2)} .delta.good{color:var(--good)} .delta.bad{color:var(--bad)}
.hero{grid-column:span 2}
.days{font-size:13px;margin-top:4px;font-variant-numeric:tabular-nums} .days div{display:flex;justify-content:space-between;gap:8px;padding:1px 0}
.days .d{color:var(--ink2)} .days .n{color:var(--muted)}
table{border-collapse:collapse;width:100%;font-size:13px} th,td{padding:5px 8px;border-bottom:1px solid var(--grid);text-align:right;white-space:nowrap;font-variant-numeric:tabular-nums}
th{font-weight:500;color:var(--muted);text-align:right} th:first-child,td:first-child{text-align:left}
tr:last-child td{border-bottom:0} .scroll{overflow-x:auto} .good{color:var(--good)} .bad{color:var(--bad)} .mut{color:var(--muted)}
.key{display:inline-block;width:14px;height:2px;vertical-align:middle;margin-right:6px;border-radius:1px}
.legend{display:flex;gap:14px;font-size:12px;color:var(--ink2);margin:0 0 4px}
.chart{position:relative;width:100%;height:190px} .chart svg{width:100%;height:100%;display:block;overflow:visible}
.chart .tip{position:absolute;pointer-events:none;background:var(--surface);border:1px solid var(--ring);border-radius:8px;padding:6px 8px;font-size:12px;box-shadow:0 2px 8px rgba(0,0,0,.12);display:none;z-index:2;white-space:nowrap}
.tip b{font-weight:600} .tip .k{display:inline-block;width:10px;height:2px;margin-right:5px;vertical-align:middle}
.note{color:var(--muted);font-size:12px;margin-top:6px}
footer{color:var(--muted);font-size:12px;margin-top:16px}
body.kiosk{padding:10px;cursor:none;user-select:none;-webkit-user-select:none;-webkit-tap-highlight-color:transparent}
body.kiosk .tile.hero .value{font-size:40px} body.kiosk .chart{height:150px} body.kiosk footer{display:none}
.stale{opacity:.6;transition:opacity .3s}
.btn{margin-left:auto;padding:8px 14px;border-radius:8px;border:1px solid var(--line);background:var(--card);color:var(--ink);font:inherit;font-size:13px;cursor:pointer;white-space:nowrap}
.btn:disabled{opacity:.55;cursor:default} body.kiosk .btn{padding:14px 20px;font-size:16px}
header{display:flex;align-items:center;gap:12px;flex-wrap:wrap}
.cal td,.cal th{text-align:center;padding:4px 6px} .cal td:first-child,.cal th:first-child{text-align:left} .cal small{display:block;color:var(--muted);font-size:10px;line-height:1.1}
.cal td.pos{background:rgba(0,99,0,.08)} .cal td.neg{background:rgba(208,59,59,.08)}
.ideas td.v{text-align:left} .ideas .dead{color:var(--bad)} .ideas .edge{color:var(--good);font-weight:600} .ideas td.sep,.ideas th.sep{border-left:1px solid var(--grid)}
.kv{display:grid;grid-template-columns:auto 1fr;gap:3px 12px;font-size:13px;font-variant-numeric:tabular-nums} .kv .k{color:var(--ink2)}
.verdict{margin-top:8px;font-size:13px;padding:8px 10px;border-radius:8px;background:var(--plane);border:1px solid var(--ring)}
</style></head><body>
<div class="wrap">
<header><h1>15-minute market scanner <span class="sub">Kalshi vs the leader, read-only</span></h1><span class="sub" id="meta">loading&hellip;</span><button id="refresh" class="btn" title="Recompute every simulation from the database (takes a few minutes on the Pi)">Refresh stats</button></header>
<div class="filters"><nav class="tabs" id="tabs"></nav><span class="sub" id="spotbar"></span></div>

<section class="kpis">
 <div class="card tile hero"><div class="label">Maker on Kalshi: bid 2c under the leader, filled only if traded through, held to settlement <span class="mut" id="mk-asset"></span></div><div class="value" id="k-maker">&ndash;</div><div class="delta" id="k-maker-d"></div></div>
 <div class="card tile"><div class="label">Fills still needed for t = 2, out of sample since 2026-11-02</div><div class="value" id="k-need">&ndash;</div><div class="delta" id="k-need-d"></div></div>
 <div class="card tile"><div class="label">Maker P&amp;L by day</div><div class="days" id="k-days"></div></div>
 <div class="card tile"><div class="label">Taker follow, 1 s late (reference)</div><div class="value" id="k-hold">&ndash;</div><div class="delta" id="k-hold-d"></div></div>
 <div class="card tile"><div class="label">Fade the overreaction: Kalshi jumped, the leader did not; rest a bid the other way</div><div class="value" id="k-dis">&ndash;</div><div class="delta" id="k-dis-d"></div></div>
 <div class="card tile lat"><div class="label">Kalshi reaction / feed latency</div><div class="value" id="k-lagsec">&ndash;</div><div class="delta" id="k-lagsec-d"></div></div>
</section>

<section class="grid" style="margin-bottom:12px">
 <div class="card"><h2>Implied probability of UP, this window <small id="win-title"></small></h2>
  <div class="legend"><span><i class="key" style="background:var(--kalshi)"></i>Kalshi</span><span><i class="key" style="background:var(--leader)"></i><span id="leader-name">Leader</span></span></div>
  <div class="chart" id="c-implied"></div><div class="note" id="win-note"></div></div>
 <div class="card"><h2>Reference price, this window <small id="spot-title"></small></h2><div class="chart" id="c-spot"></div><div class="note" id="spot-note"></div></div>
</section>

<section class="grid" style="margin-bottom:12px">
 <div class="card"><h2>Cumulative P&amp;L, held to settlement <small>1 contract per order, first signal per window, real settlement</small></h2>
  <div class="legend"><span><i class="key" style="background:var(--hold)"></i>Maker (resting bid)</span><span><i class="key" style="background:var(--muted)"></i>Taker follow, 1 s late</span><span><i class="key" style="background:var(--fade)"></i>Fade, hold</span><span><i class="key" style="background:var(--fav)"></i>Favourite 85-95c</span></div>
  <div class="chart" id="c-lag"></div><div class="note" id="lag-note"></div></div>
 <div class="card"><h2>By asset <small>maker first, then taker follow</small></h2><div class="scroll"><table id="t-assets"></table></div></div>
</section>

<section class="grid" style="margin-bottom:12px">
 <div class="card"><h2>Where the maker trade works <small>P&amp;L by bucket; hypotheses until each has 100+ fills</small></h2><div class="scroll"><table id="t-buckets"></table></div></div>
 <div class="card"><h2>Last 10 maker fills <small>bid rested 1 s after the signal</small></h2><div class="scroll"><table id="t-lag"></table></div></div>
</section>

<section style="margin-bottom:12px">
 <div class="card"><h2>Ideas under test <small>in sample = all data; fresh = collected since <span id="ideas-since">2026-11-04</span>, after each rule was written. Only the fresh columns count.</small></h2>
  <div class="scroll"><table id="t-ideas" class="ideas"></table></div><div class="note" id="ideas-reading"></div><div class="note" id="ideas-note"></div></div>
</section>

<section class="grid" style="margin-bottom:12px">
 <div class="card"><h2>Is Kalshi calibrated? <small>won minus priced, in points, by time left and price; n below</small></h2>
  <div class="scroll"><table id="t-cal" class="cal"></table></div><div class="note" id="cal-note"></div></div>
 <div class="card"><h2>Adverse selection on maker fills <small>what the market did right after we were filled</small></h2>
  <div id="adv-body"></div></div>
</section>

<section class="grid" style="margin-bottom:12px">
 <div class="card"><h2>Cross-venue arbitrage <small>Kalshi YES + Polymarket NO (or the reverse) under $1 after fees</small></h2>
  <div id="arb-body"></div></div>
 <div class="card"><h2>Last fade fills <small>bid rested against a Kalshi jump the leader did not confirm</small></h2>
  <div class="scroll"><table id="t-fade"></table></div></div>
</section>

<section class="grid" style="margin-bottom:12px">
 <div class="card"><h2>Data coverage <small>rows per table (≈ from the newest rowid) and the newest timestamp; new tables fill from the v6 collector</small></h2>
  <div class="scroll"><table id="t-cov"></table></div><div class="note" id="cov-note"></div></div>
</section>

<section class="grid">
 <div class="card"><h2>Recent windows <small>how they settled</small></h2><div class="scroll"><table id="t-wins"></table></div></div>
 <div class="card"><h2>Live quotes <small id="live-title"></small></h2><div class="scroll"><table id="t-live"></table></div><div class="note" id="live-note"></div></div>
</section>
<footer id="foot"></footer>
</div>
<script>
const q=new URLSearchParams(location.search);
const ASSET=(q.get('asset')||'BTC').toUpperCase();
if(q.get('theme'))document.documentElement.dataset.theme=q.get('theme');
if(q.get('kiosk')){document.body.classList.add('kiosk');setInterval(()=>location.reload(),6*3600*1000);}
const $=id=>document.getElementById(id);
const f=(v,d=4)=>v==null?'–':Number(v).toFixed(d);
const money=v=>v==null?'–':(v<0?'−$':'$')+Math.abs(v).toFixed(2);
const sgn=v=>v==null?'':v>0?'good':v<0?'bad':'';
const ud=v=>v==null?'?':v?'UP':'DOWN';
const pctf=v=>v==null?'–':(v>=0?'+':'')+Number(v).toFixed(1)+'%';
const tloc=s=>new Date(s*1000).toLocaleTimeString([],{hour:'2-digit',minute:'2-digit'});
const dloc=s=>new Date(s*1000).toLocaleString([],{month:'short',day:'numeric',hour:'2-digit',minute:'2-digit'});
const dec=v=>v==null?2:Math.abs(v)<10?4:Math.abs(v)<1000?2:0;
const px=v=>v==null?'–':'$'+Number(v).toLocaleString(undefined,{minimumFractionDigits:dec(v),maximumFractionDigits:dec(v)});
const esc=s=>{const d=document.createElement('div');d.textContent=s==null?'':String(s);return d.innerHTML;};
const link=x=>`?asset=${x}${q.get('kiosk')?'&kiosk=1':''}${q.get('theme')?'&theme='+q.get('theme'):''}`;

function lineChart(el,series,o={}){
 el.innerHTML='';
 const W=el.clientWidth||600,H=el.clientHeight||190,m={l:44,r:12,t:8,b:22};
 const xs=series.flatMap(s=>s.pts.map(p=>p[0])),ys=series.flatMap(s=>s.pts.map(p=>p[1]));
 if(!xs.length){el.innerHTML='<div class="mut" style="padding:60px 0;text-align:center">'+esc(o.empty||'no data yet')+'</div>';return;}
 let x0=Math.min(...xs),x1=Math.max(...xs),y0=o.y0??Math.min(...ys),y1=o.y1??Math.max(...ys);
 if(x1===x0)x1=x0+1; if(y1===y0){y0-=1;y1+=1;} const pad=(y1-y0)*0.08; if(o.y0==null)y0-=pad; if(o.y1==null)y1+=pad;
 const X=x=>m.l+(x-x0)/(x1-x0)*(W-m.l-m.r),Y=y=>m.t+(y1-y)/(y1-y0)*(H-m.t-m.b);
 const ns='http://www.w3.org/2000/svg',svg=document.createElementNS(ns,'svg');svg.setAttribute('viewBox',`0 0 ${W} ${H}`);
 const add=(t,a,parent=svg)=>{const e=document.createElementNS(ns,t);for(const k in a)e.setAttribute(k,a[k]);parent.appendChild(e);return e;};
 const nice=(lo,hi,n)=>{const raw=(hi-lo)/n,p=Math.pow(10,Math.floor(Math.log10(raw))),c=raw/p,step=(c<1.5?1:c<3?2:c<7?5:10)*p,out=[];for(let v=Math.ceil(lo/step)*step;v<=hi+1e-9;v+=step)out.push(+v.toFixed(10));return out;};
 const tv=(o.y0!=null&&o.y1!=null)?[0,1,2,3,4].map(i=>y0+(y1-y0)*i/4):nice(y0,y1,4);
 for(const v of tv){const y=Y(v);
  add('line',{x1:m.l,x2:W-m.r,y1:y,y2:y,stroke:'var(--grid)','stroke-width':1});
  const t=add('text',{x:m.l-6,y:y+4,'text-anchor':'end',fill:'var(--muted)','font-size':11});t.textContent=(o.yfmt||(v=>v.toFixed(2)))(v);}
 if(o.zero&&y0<0&&y1>0)add('line',{x1:m.l,x2:W-m.r,y1:Y(0),y2:Y(0),stroke:'var(--axis)','stroke-width':1});
 if(o.hline!=null&&o.hline>y0&&o.hline<y1)add('line',{x1:m.l,x2:W-m.r,y1:Y(o.hline),y2:Y(o.hline),stroke:'var(--axis)','stroke-width':1,'stroke-dasharray':'4 4'});
 for(let i=0;i<=3;i++){const v=x0+(x1-x0)*i/3;const t=add('text',{x:X(v),y:H-6,'text-anchor':i===0?'start':i===3?'end':'middle',fill:'var(--muted)','font-size':11});t.textContent=(o.xfmt||tloc)(v);}
 series.forEach(s=>{if(!s.pts.length)return;const d=s.pts.map((p,i)=>(i?'L':'M')+X(p[0]).toFixed(1)+' '+Y(p[1]).toFixed(1)).join(' ');
  if(o.area)add('path',{d:d+` L${X(s.pts[s.pts.length-1][0]).toFixed(1)} ${Y(y0)} L${X(s.pts[0][0]).toFixed(1)} ${Y(y0)} Z`,fill:s.color,opacity:.1});
  add('path',{d,fill:'none',stroke:s.color,'stroke-width':2,'stroke-linejoin':'round','stroke-linecap':'round'});
  const l=s.pts[s.pts.length-1];add('circle',{cx:X(l[0]),cy:Y(l[1]),r:4,fill:s.color,stroke:'var(--surface)','stroke-width':2});});
 const cross=add('line',{x1:0,x2:0,y1:m.t,y2:H-m.b,stroke:'var(--axis)','stroke-width':1,visibility:'hidden'});
 const dots=series.map(s=>add('circle',{r:4,fill:s.color,stroke:'var(--surface)','stroke-width':2,visibility:'hidden'}));
 el.appendChild(svg);const tip=document.createElement('div');tip.className='tip';el.appendChild(tip);
 const nearest=(s,x)=>{let b=s.pts[0],bd=1e18;for(const p of s.pts){const d=Math.abs(p[0]-x);if(d<bd){bd=d;b=p;}}return b;};
 const move=ev=>{const r=svg.getBoundingClientRect(),cx=(ev.clientX-r.left)*W/r.width;const x=x0+(cx-m.l)/(W-m.l-m.r)*(x1-x0);
  if(x<x0||x>x1){leave();return;}cross.setAttribute('x1',X(x));cross.setAttribute('x2',X(x));cross.setAttribute('visibility','visible');
  let html='<b>'+esc((o.xfmt||tloc)(x))+'</b><br>';
  series.forEach((s,i)=>{if(!s.pts.length)return;const p=nearest(s,x);dots[i].setAttribute('cx',X(p[0]));dots[i].setAttribute('cy',Y(p[1]));dots[i].setAttribute('visibility','visible');
   html+=`<span class="k" style="background:${s.color}"></span><b>${esc((o.yfmt||(v=>v.toFixed(3)))(p[1]))}</b> <span class="mut">${esc(s.name)}</span><br>`;});
  tip.innerHTML=html;tip.style.display='block';const left=(ev.clientX-r.left);tip.style.left=(left>r.width*0.6?left-tip.offsetWidth-12:left+12)+'px';tip.style.top='6px';};
 const leave=()=>{cross.setAttribute('visibility','hidden');dots.forEach(d=>d.setAttribute('visibility','hidden'));tip.style.display='none';};
 svg.addEventListener('pointermove',move);svg.addEventListener('pointerleave',leave);
}

const C=getComputedStyle(document.documentElement),col=n=>C.getPropertyValue(n).trim();
let liveData=null,statsData=null;

function renderLive(s){
 liveData=s;const a=s.shown,c=s.current,kind=s.kinds[a]||c.kind||'crypto',crypto=kind==='crypto';
 $('tabs').innerHTML=[...s.assets,'ALL'].map(x=>`<a href="${link(x)}" class="${x===ASSET?'on':''}">${x}</a>`).join('');
 $('spotbar').innerHTML=Object.entries(s.spots).map(([k,v])=>{const d=v.open?100*(v.price-v.open)/v.open:null;return `<b>${k}</b> ${px(v.price)} <span class="${sgn(d)}">${d==null?'':(d>=0?'+':'')+d.toFixed(2)+'%'}</span>`;}).join(' &nbsp;·&nbsp; ');
 $('win-title').textContent=c.kalshi?`${c.kalshi} · ${c.secs_left}s left`:`waiting for window ${c.start} to be listed`;
 $('leader-name').textContent=crypto?'Polymarket':'Model fair value from Pyth';
 $('spot-title').textContent=crypto?`${a}-USD, Coinbase`:`${a}, Pyth (Kalshi's settlement feed)`;
 const imp=s.implied,kal=imp.filter(p=>p.kalshi_up!=null).map(p=>[p.t,p.kalshi_up]),led=imp.filter(p=>(crypto?p.poly_up:p.fair_up)!=null).map(p=>[p.t,crypto?p.poly_up:p.fair_up]);
 lineChart($('c-implied'),[{name:'Kalshi',color:col('--kalshi'),pts:kal},{name:crypto?'Polymarket':'Model fair',color:col('--leader'),pts:led}],{y0:0,y1:1,yfmt:v=>(100*v).toFixed(0)+'%'});
 const last=imp[imp.length-1];
 $('win-note').textContent=last?`Latest: Kalshi ${f(last.kalshi_up,2)}`+(crypto?` · Polymarket ${f(last.poly_up,2)}`:(last.fair_up!=null?` · model ${f(last.fair_up,2)}`:' · no reference feed yet (needs PYTH_API_KEY)'))+(c.strike?` · strike ${px(c.strike)}`:''):'';
 lineChart($('c-spot'),[{name:a,color:col('--spot'),pts:s.spot_series}],{area:true,hline:c.strike||c.spot_open,yfmt:v=>v.toFixed(dec(v)),empty:crypto?'no data yet':'no reference feed yet: add PYTH_API_KEY'});
 const d=c.spot&&c.spot_open?c.spot-c.spot_open:null;
 $('spot-note').innerHTML=c.spot?`${c.strike?'Strike':'Open'} ${px(c.spot_open)} · now ${px(c.spot)} · <span class="${sgn(d)}">${d==null?'–':(d>=0?'+':'')+d.toFixed(dec(c.spot))} (${c.spot_open?((100*d/c.spot_open)>=0?'+':'')+(100*d/c.spot_open).toFixed(3)+'%':''})</span>`:(crypto?'':`Strike ${px(c.strike)} · Kalshi settles on the Pyth 1-minute close`);
 $('live-title').textContent=`${a}, last snapshot ${c.legs[0]?c.legs[0].ts.slice(11,19)+'Z':'–'}`;
 if(crypto){const dn={A:'UP on Polymarket + NO on Kalshi',B:'YES on Kalshi + DOWN on Polymarket'};
  $('t-live').innerHTML='<tr><th>hedge leg</th><th>UP ask</th><th>size</th><th>DOWN ask</th><th>size</th><th>net after fees</th><th>Kalshi age</th><th>Poly age</th></tr>'+c.legs.map(l=>`<tr><td>${l.direction}: ${dn[l.direction]}</td><td>${f(l.up_price,3)}</td><td>${f(l.up_size,0)}</td><td>${f(l.down_price,3)}</td><td>${f(l.down_size,0)}</td><td class="${sgn(l.net)}">${f(l.net)}</td><td>${f(l.kalshi_age,1)}s</td><td>${f(l.poly_age,1)}s</td></tr>`).join('')||'<tr><td class="mut">no snapshot yet</td></tr>';}
 else{const A_=c.legs.find(l=>l.direction==='A'),B_=c.legs.find(l=>l.direction==='B');
  $('t-live').innerHTML='<tr><th>Kalshi</th><th>ask</th><th>size</th><th>age</th></tr>'+(A_&&B_?`<tr><td>YES (up)</td><td>${f(B_.up_price,2)}</td><td>${f(B_.up_size,0)}</td><td>${f(B_.kalshi_age,1)}s</td></tr><tr><td>NO (down)</td><td>${f(A_.down_price,2)}</td><td>${f(A_.down_size,0)}</td><td>${f(A_.kalshi_age,1)}s</td></tr>`:'<tr><td class="mut">no snapshot yet</td></tr>');}
 $('live-note').textContent=`Kalshi trades this window: ${c.trades.toLocaleString()} prints, ${c.contracts.toLocaleString()} contracts`;
}

let lastComputed=null;
function fmtAgo(iso){if(!iso)return '';const m=Math.round((Date.now()-Date.parse(iso))/60000);return m<1?'just now':m<60?`${m} min ago`:`${Math.round(m/60)} h ago`;}
async function pollStatus(){try{const st=await (await fetch('/api/status')).json();const b=$('refresh');
 if(st.running){b.disabled=true;b.textContent=`Computing… started ${st.last_start.slice(11,16)}Z` + (st.last_secs?` (last run ${Math.round(st.last_secs)} s)`:'');}
 else{b.disabled=false;b.textContent='Refresh stats';}
 if(st.last_end&&st.last_end!==lastComputed){lastComputed=st.last_end;loadStats();}
 else if(st.cached&&st.cached[ASSET]&&statsData&&st.cached[ASSET].computed&&st.cached[ASSET].computed!==statsData.computed){loadStats();}
 }catch(e){console.error(e);}}
$('refresh').addEventListener('click',async()=>{const b=$('refresh');b.disabled=true;b.textContent='Starting…';try{await fetch('/api/refresh',{method:'POST'});}catch(e){console.error(e);}setTimeout(pollStatus,1500);});
function renderStats(s){
 if(s.pending){$('meta').textContent=`${s.asset}: no stats yet, press Refresh stats (takes a few minutes on the Pi)`;return;}
 statsData=s;const cv=s.coverage,F=s.follow,P=s.paper,M=s.maker,D=s.disagree,st=s.settlement,LT=s.latency||{};
 const RUN=s.run;const runTxt=RUN?` · fresh run started ${RUN.started.slice(0,10)} · day ${RUN.day} of ${RUN.days||5}`:'';
 $('meta').textContent=`${s.asset}: ${cv.windows} windows, ${cv.hours} h, ${st.settled} settled · stats from ${s.computed.slice(11,16)}Z, ${fmtAgo(s.computed)}${runTxt}`+(s.stale_error?` · STALE: the last refresh failed (${s.stale_error.error||''})`:'')+(s.missing&&s.missing.length?` · missing: ${s.missing.join(', ')}`:'');
 $('mk-asset').textContent=s.asset==='ALL'?'(all assets)':'';
 const have=M.windows_with_trades>0;
 $('k-maker').textContent=have?money(M.pnl):'–';$('k-maker').className='value '+sgn(M.pnl);
 $('k-maker-d').textContent=have?(M.orders?`${M.fills} of ${M.orders} orders filled · ${M.cancelled||0} cancelled · ROI ${pctf(M.roi)} on ${money(M.cost)} · t = ${f(M.t_stat,1)} · ±${f(M.ci95,3)} per contract`:`no orders yet (${M.windows_with_trades} windows with trade data)`):'collecting Kalshi trade prints…';
 $('k-maker-d').className='delta '+sgn(M.pnl);
 const per=M.per_trade;
 const O=M.oos||{trades:0};const oneed=O.need_for_t2==null?null:Math.max(0,O.need_for_t2-O.trades);
 $('k-need').textContent=oneed==null?(O.trades<5?`${O.trades} / 5`:'–'):oneed.toLocaleString();
 $('k-need-d').textContent=O.trades?`${O.trades} out-of-sample fills · ${money(O.pnl)} · t = ${f(O.t_stat,1)}`+(O.need_for_t2==null?(O.trades<5?' · needs 5 fills to estimate':O.per_trade!=null&&O.per_trade<=0?' · mean is not positive':''):'')+` · in sample ${M.fills} fills, t = ${f(M.t_stat,1)} (rules were tuned on these)`:`no out-of-sample fills yet · in sample ${M.fills} fills, t = ${f(M.t_stat,1)}`;
 const LV=(s.fresh||{}).maker_live||{trades:0},LVM=M.live||{};
 $('k-need-d').textContent+=LVM.have_px?` · DECISION COLUMN (order live +${LVM.order_lat}s, cancel +${LVM.cancel_lat}s, post-only): ${LV.trades} fills · ${money(LV.pnl)} · t = ${f(LV.t_stat,1)} · read once at ${LVM.eval_fills} fills, BTC only`:' · decision column needs trade_px data (v7 run)';
 $('k-need-d').className='delta';
 const days=(M.by_day||[]).slice(-4);
 $('k-days').innerHTML=days.length?days.map(d=>`<div><span class="d">${esc(d.day.slice(5))}</span><span class="n">${d.wins}/${d.trades}</span><span class="${sgn(d.pnl)}">${money(d.pnl)}</span></div>`).join(''):'<div class="mut">no fills yet</div>';
 $('k-hold').textContent=money(F.pnl);$('k-hold').className='value '+sgn(F.pnl);
 $('k-hold-d').textContent=F.trades?`${F.wins} of ${F.trades} won · ROI ${pctf(F.roi)} · t = ${f(F.t_stat,1)} · paper (0 s) ${money(P.pnl)}, 1 s of delay costs ${f(F.avg_slip,3)}`:`no settled trades yet (${F.signals} signals with size, ${F.events} leader jumps)`;
 $('k-hold-d').className='delta '+sgn(F.pnl);
 const FD=s.fade;
 if(FD){$('k-dis').textContent=money(FD.pnl);$('k-dis').className='value '+sgn(FD.pnl);
  $('k-dis-d').textContent=FD.orders?`${FD.fills} of ${FD.orders} orders filled · ${FD.cancelled} cancelled because the leader confirmed the move · ROI ${pctf(FD.roi)} · t = ${f(FD.t_stat,1)} · scalp ${money(FD.scalp&&FD.scalp.pnl)}`:'no fade signals yet';$('k-dis-d').className='delta '+sgn(FD.pnl);}
 else{$('k-dis').textContent='–';$('k-dis-d').textContent='press Refresh stats to compute the new ideas';}
 $('k-lagsec').textContent=F.median_lag==null?'–':F.median_lag+' s';
 const feeds=Object.keys(LT).sort();
 const lat=feeds.length?'feed p50 '+feeds.map(k=>`${k} ${LT[k].p50==null?'–':(LT[k].p50*1000).toFixed(0)+' ms'}`).join(', '):'feed latency: collecting…';
 $('k-lagsec-d').textContent=(F.events?`median after a leader jump · followed ${Math.round(100*F.followed/F.events)}% of ${F.events} · `:'no leader jumps yet · ')+lat+(s.poly?` · ${st.mismatches} settlement mismatch${st.mismatches==1?'':'es'} of ${st.both}`:'');
 lineChart($('c-lag'),[{name:'Maker',color:col('--hold'),pts:s.curve_maker},{name:'Taker follow',color:col('--muted'),pts:s.curve_follow},{name:'Fade, hold',color:col('--fade'),pts:s.curve_fade||[]},{name:'Favourite',color:col('--fav'),pts:s.curve_fav||[]}],{zero:true,xfmt:dloc,yfmt:v=>'$'+v.toFixed(2),empty:'no fills yet'});
 $('lag-note').textContent=`Reference-move trigger (Coinbase/Pyth moved 3σ, Kalshi had not): ${s.ref.trades} trades, hold ${money(s.ref.pnl)} · quote age Kalshi ${f(s.quote_age[0],1)}s`+(s.quote_age[1]!=null?`, Polymarket ${f(s.quote_age[1],1)}s`:'')+` · parameters frozen since ${s.frozen_since||'2026-11-02'}`;
 $('t-assets').innerHTML='<tr><th>asset</th><th>windows</th><th>settled</th><th>mismatch</th><th>maker fills</th><th>cancelled</th><th>maker P&L</th><th>ROI</th><th>t</th><th>follow P&L</th><th>favourite P&L</th><th>fade P&L</th><th>Kalshi delay</th></tr>'+s.per_asset.map(a=>`<tr><td><a href="${link(a.asset)}">${a.asset}</a> <span class="mut">${a.kind==='commodity'?'Pyth':''}</span></td><td>${a.windows}</td><td>${a.settled}</td><td class="${a.mismatches?'bad':'mut'}">${a.mismatches==null?'n/a':a.mismatches}</td><td>${a.maker_orders?a.maker_fills+'/'+a.maker_orders:'–'}</td><td>${a.maker_orders?a.maker_cancelled:'–'}</td><td class="${sgn(a.maker_pnl)}">${a.maker_fills?money(a.maker_pnl):'–'}</td><td class="${sgn(a.maker_roi)}">${a.maker_fills?pctf(a.maker_roi):'–'}</td><td>${a.maker_t==null?'–':f(a.maker_t,1)}</td><td class="${sgn(a.hold_pnl)}">${a.trades?money(a.hold_pnl):'–'}</td><td class="${sgn(a.favourite_pnl)}">${a.favourite_trades?money(a.favourite_pnl)+' <span class="mut">'+a.favourite_trades+'</span>':'–'}</td><td class="${sgn(a.fade_pnl)}">${a.fade_fills?money(a.fade_pnl)+' <span class="mut">'+a.fade_fills+'</span>':'–'}</td><td>${a.median_lag==null?'–':a.median_lag+' s'}</td></tr>`).join('');
 const B=s.buckets,row=(title,rs)=>`<tr><td colspan="5" class="mut" style="text-align:left;padding-top:8px">${title}</td></tr>`+rs.map(r=>`<tr><td>${r.label}</td><td>${r.trades}</td><td>${r.wins}</td><td class="${sgn(r.pnl)}">${money(r.pnl)}</td><td class="${sgn(r.roi)}">${r.roi==null?'–':pctf(r.roi)}</td></tr>`).join('');
 $('t-buckets').innerHTML='<tr><th>bucket</th><th>fills</th><th>wins</th><th>P&L</th><th>ROI</th></tr>'+row('Bid price',B.bid)+row('Time left in the window',B.secs_left)+row('How far Kalshi was behind the leader',B.behind);
 $('t-lag').innerHTML='<tr><th>when</th><th>asset</th><th>side @ bid</th><th>filled after</th><th>through</th><th>settled</th><th>P&L</th></tr>'+(s.maker_trades.length?s.maker_trades.map(e=>`<tr><td>${dloc(e.t)}</td><td>${e.asset}</td><td>${e.side} @ ${f(e.bid,2)} <span class="mut">(ask was ${f(e.ask_then,2)})</span></td><td>${e.fill_secs} s</td><td>${e.qty_through==null?'–':Number(e.qty_through).toLocaleString()}</td><td>${ud(e.kalshi_up)}</td><td class="${sgn(e.pnl)}">${f(e.pnl,3)}</td></tr>`).join(''):'<tr><td class="mut" colspan="7">no settled maker fills yet</td></tr>');
 renderIdeas(s);
 renderCoverage(s);
 $('t-wins').innerHTML='<tr><th>window</th><th>asset</th><th>move</th><th>Kalshi</th><th>Polymarket</th><th></th></tr>'+s.recent_windows.map(w=>{const hasP=w.poly_up!=null,agree=w.kalshi_up!=null&&hasP;return `<tr><td>${dloc(w.start)}</td><td>${w.asset}</td><td class="${sgn(w.move_pct)}">${w.move_pct==null?'–':(w.move_pct>=0?'+':'')+w.move_pct.toFixed(3)+'%'}</td><td>${ud(w.kalshi_up)}</td><td class="mut">${hasP?ud(w.poly_up):'—'}</td><td class="${agree&&w.kalshi_up!=w.poly_up?'bad':'mut'}">${agree?(w.kalshi_up!=w.poly_up?'✕ mismatch':'✓ agree'):(w.kalshi_up==null?'pending':'')}</td></tr>`;}).join('');
 $('foot').textContent=`Data since ${cv.first?cv.first.slice(0,16).replace('T',' ')+'Z':'–'} · ${cv.checks.toLocaleString()} snapshots · ${cv.trades.toLocaleString()} Kalshi trade prints (${cv.contracts.toLocaleString()} contracts) · maker simulation: 1 contract per order, bid 2c under the leader placed 1 s after the signal, a fill must print strictly after the placement second, cancelled when the leader reverts to the bid, maker fee rate ${M.fee_rate||0} · taker simulations pay the Kalshi taker fee. Nothing here is a trade.`;
}
function verdict(ins,fr){
 if(fr&&fr.trades>=5&&fr.t_stat!=null&&fr.t_stat>=2)return ['edge?','edge'];
 if(!fr||fr.trades<5){if(ins.trades>=100&&ins.pnl<0||(ins.t_stat!=null&&ins.t_stat<=-1.5))return ['dead','dead'];return ['collecting','mut'];}
 if(fr.t_stat!=null&&fr.t_stat<=-1.5||(fr.trades>=100&&fr.pnl<0))return ['dead','dead'];
 return ['no edge yet',''];}
function renderIdeas(s){
 const M=s.maker,CAL=s.calib,AR=s.arb,FD=s.fade,AD=s.adverse,D=s.disagree;
 $('ideas-since').textContent=(s.fresh_since||s.ideas_since||'2026-11-04').slice(0,10);
 if(!CAL||!FD){$('ideas-reading').textContent='';$('t-ideas').innerHTML='<tr><td class="mut">press Refresh stats to compute the new ideas</td></tr>';$('t-cal').innerHTML='';$('cal-note').textContent='';$('adv-body').innerHTML='<div class="mut">no data yet</div>';$('arb-body').innerHTML='<div class="mut">no data yet</div>';$('t-fade').innerHTML='';return;}
 const hedge=AR&&AR.poly?AR.hedge['0.00']:null,FR=s.fresh||{},fr=(k,fb)=>FR[k]!==undefined?FR[k]:fb;
 const rows=[['Maker: rest 2c under the leader (frozen 2026-11-02)',M,M.oos,'out of sample since 2026-11-02'],
  ['Maker, this run only',M,fr('maker',null)],
  ['Favourite: buy the 85-95c side 1-3 min out (taker)',CAL.favourite,fr('favourite',CAL.favourite.oos)],
  ['Favourite, only when the model agrees',CAL.favourite_model,fr('favourite_model',CAL.favourite_model.oos)],
  ['Cross-venue hedge at the worst fill',hedge,fr('hedge',AR&&AR.poly?AR.oos:null)],
  ['Fade the overreaction, hold',FD,fr('fade',FD.oos)],
  ['Fade the overreaction, scalp 3c',{trades:FD.trades,wins:FD.scalp?FD.scalp.wins:null,pnl:FD.scalp?FD.scalp.pnl:null,roi:FD.scalp?FD.scalp.roi:null,t_stat:FD.scalp?FD.scalp.t_stat:null},fr('fade_scalp',FD.oos_scalp)],
  ['Persistent 5c disagreement, taker',D,fr('disagree',D.oos)]];
 for(const r of (s.ideas2||[]))rows.push([r.name,r.ins,r.fresh]);
 const cell=(T,k,fn)=>T&&T[k]!=null?fn(T[k]):'–';
 $('t-ideas').innerHTML='<tr><th>idea</th><th>n</th><th>P&L</th><th>ROI</th><th>t</th><th class="sep">fresh n</th><th>P&L</th><th>t</th><th>more for t=2</th><th class="v">verdict</th></tr>'+rows.map(([name,T,F,note])=>{
  if(!T)return `<tr><td>${name}</td><td colspan="9" class="mut">not applicable</td></tr>`;
  const [v,cls]=verdict(T,F);const need=F&&F.need_for_t2!=null?Math.max(0,F.need_for_t2-F.trades):null;
  return `<tr><td>${name}</td><td>${T.trades??'–'}</td><td class="${sgn(T.pnl)}">${money(T.pnl)}</td><td class="${sgn(T.roi)}">${cell(T,'roi',pctf)}</td><td>${cell(T,'t_stat',x=>f(x,1))}</td><td class="sep">${F?F.trades:'–'}</td><td class="${sgn(F&&F.pnl)}">${F?money(F.pnl):'–'}</td><td>${cell(F,'t_stat',x=>f(x,1))}</td><td>${need==null?(F&&F.trades>=5&&F.per_trade!=null&&F.per_trade<=0?'mean ≤ 0':'–'):need.toLocaleString()}</td><td class="v ${cls}">${v}${note?' <span class="mut">('+note+')</span>':''}</td></tr>`;}).join('');
 $('ideas-reading').textContent=s.ideas2?('Reading: '+(s.ideas_reading||'')):'';
 $('ideas-note').textContent='Verdicts: dead = losing on 100+ trades or t ≤ −1.5; edge? = fresh t ≥ 2 on 5+ trades; otherwise no edge yet. Fresh = trades since '+(s.fresh_since||s.ideas_since||'2026-11-04').slice(0,10)+(s.run?' (this collector run)':'')+'. 1 contract per trade, real settlement, fees paid. Nothing here is a trade.';
 const SO=['30-120 s','2-5 min','5-10 min','10-15 min'],PL=['5-15c','15-30c','30-50c','50-70c','70-85c','85-95c'];
 const cm={};for(const r of CAL.calibration||[])cm[r.secs+'|'+r.price]=r;
 $('t-cal').innerHTML='<tr><th>time left</th>'+PL.map(p=>`<th>${p}</th>`).join('')+'</tr>'+SO.map(sc=>`<tr><td>${sc}</td>`+PL.map(p=>{const r=cm[sc+'|'+p];if(!r||!r.n)return '<td class="mut">–</td>';const g=100*r.gap;const cls=r.n>=50?(g>=2?'pos':g<=-2?'neg':''):'';return `<td class="${cls}"><span class="${r.n>=50?sgn(g):'mut'}">${(g>=0?'+':'')+g.toFixed(1)}</span><small>n ${r.n}</small></td>`;}).join('')+'</tr>').join('');
 const B=CAL.brier||{};
 $('cal-note').textContent=`Brier score, lower is better: Kalshi ${B.kalshi_all==null?'–':B.kalshi_all.toFixed(3)} on ${(B.n_all||0).toLocaleString()} points`+(B.n?` · on the ${B.n.toLocaleString()} points with a model price, Kalshi ${B.kalshi.toFixed(3)} vs the fair-value model ${B.model.toFixed(3)}`:'')+` · cells with 50+ points are coloured when the gap is 2 points or more · favourite trades by ask: `+(CAL.favourite_by_price||[]).map(b=>`${b.label} ${b.trades?money(b.pnl)+' ('+b.trades+')':'–'}`).join(', ');
 if(AD&&AD.n){const m=k=>AD.mtm[k]==null?'–':(AD.mtm[k]>=0?'+':'')+(100*AD.mtm[k]).toFixed(1)+'c';const u=k=>AD.underwater[k]==null?'–':AD.underwater[k].toFixed(0)+'%';const d=k=>AD.leader_drift[k]==null?'–':(AD.leader_drift[k]>=0?'+':'')+(100*AD.leader_drift[k]).toFixed(1)+'c';
  const W=AD.split.wins,L=AD.split.losses;
  $('adv-body').innerHTML=`<div class="kv"><span class="k">fills diagnosed</span><span>${AD.n}</span>`+['15','30','60'].map(k=>`<span class="k">${k} s after the fill</span><span>Kalshi marks our side <b class="${sgn(AD.mtm[k])}">${m(k)}</b> vs the bid, ${u(k)} under water · leader drifted <span class="${sgn(AD.leader_drift[k])}">${d(k)}</span></span>`).join('')+`<span class="k">wins (${W.n})</span><span>mark at 30 s ${W.mtm['30']==null?'–':(100*W.mtm['30']).toFixed(1)+'c'}, leader drift ${W.leader_drift['30']==null?'–':(100*W.leader_drift['30']).toFixed(1)+'c'}</span><span class="k">losses (${L.n})</span><span>mark at 30 s ${L.mtm['30']==null?'–':(100*L.mtm['30']).toFixed(1)+'c'}, leader drift ${L.leader_drift['30']==null?'–':(100*L.leader_drift['30']).toFixed(1)+'c'}</span><span class="k">by fill speed</span><span>${(AD.by_fill_secs||[]).map(b=>`${b.label}: ${b.trades} fills ${money(b.pnl)}${b.mtm30!=null?', mark '+(100*b.mtm30).toFixed(1)+'c':''}`).join(' · ')}</span></div><div class="verdict">${esc(AD.verdict||'')}</div>`;}
 else $('adv-body').innerHTML='<div class="mut">no maker fills to diagnose yet</div>';
 if(AR&&AR.poly){const E=AR.episodes,G=AR.ages,SM=AR.settlement_mismatch,ths=Object.keys(AR.hedge).sort();
  $('arb-body').innerHTML=`<div class="kv"><span class="k">snapshots with size on both legs</span><span>${AR.snapshots.toLocaleString()} · <b>${AR.pct_positive}%</b> under $1 after fees · net p50 ${f(AR.net_pcts.p50,3)}, p90 ${f(AR.net_pcts.p90,3)}, p99 ${f(AR.net_pcts.p99,3)}, max ${f(AR.net_pcts.max,3)}</span><span class="k">episodes</span><span>${E.count.toLocaleString()} in ${E.windows} windows · median ${E.median_secs==null?'–':E.median_secs+' s'} · ${E.persistent} lasted ≥ ${AR.persist} snapshots, ${E.persistent_2x} lasted ≥ ${2*AR.persist}</span><span class="k">quote age when under $1</span><span>Kalshi ${f(G.positive.kalshi,1)} s vs ${f(G.all.kalshi,1)} s overall · Polymarket ${f(G.positive.poly,1)} s vs ${f(G.all.poly,1)} s overall</span><span class="k">hedge, one per window</span><span>${ths.map(t=>{const h=AR.hedge[t];return `net > ${t}: ${h.trades} trades <span class="${sgn(h.pnl)}">${money(h.pnl)}</span>`;}).join(' · ')}</span><span class="k">slower by ${AR.persist} snapshots</span><span>${AR.latency_adjusted.trades} trades <span class="${sgn(AR.latency_adjusted.pnl)}">${money(AR.latency_adjusted.pnl)}</span></span><span class="k">settlement mismatch</span><span>${SM.mismatches} of ${SM.both} windows (${SM.pct==null?'–':SM.pct+'%'}) · a hedge at 0.00 paid $0 ${AR.hedge['0.00'].zero} times and $2 ${AR.hedge['0.00'].double} times in ${AR.hedge['0.00'].trades}</span></div><div class="verdict">${AR.hedge['0.00'].pnl<0?'No arbitrage: the sub-$1 moments cluster in windows where the two venues settle differently, and the hedge then loses both legs. Winners make about 1c each.':'Hedge is positive in sample; watch the fresh columns above before believing it.'}</div>`;}
 else $('arb-body').innerHTML='<div class="mut">no Polymarket leg for this asset, so no cross-venue hedge</div>';
 const FT=FD.fade_trades||[];
 $('t-fade').innerHTML='<tr><th>when</th><th>asset</th><th>jump</th><th>side @ bid</th><th>filled after</th><th>settled</th><th>hold</th><th>scalp</th></tr>'+(FT.length?FT.map(e=>`<tr><td>${dloc(e.t)}</td><td>${e.asset}</td><td>${(100*e.jump).toFixed(0)}c <span class="mut">leader ${(100*e.leader_move).toFixed(0)}c</span></td><td>${e.side} @ ${f(e.bid,2)}</td><td>${e.fill_secs} s</td><td>${ud(e.kalshi_up)}</td><td class="${sgn(e.pnl)}">${f(e.pnl,3)}</td><td class="${sgn(e.scalp_pnl)}">${f(e.scalp_pnl,3)}</td></tr>`).join(''):'<tr><td class="mut" colspan="8">no fade fills yet</td></tr>');
}
function renderCoverage(s){
 const C=s.coverage_tables;if(!C||!C.length){$('t-cov').innerHTML='<tr><td class="mut">press Refresh stats</td></tr>';$('cov-note').textContent='';return;}
 const ago=t=>t==null?'–':fmtAgo(new Date(t*1000).toISOString());
 $('t-cov').innerHTML='<tr><th>table</th><th>rows</th><th>newest</th><th></th></tr>'+C.map(r=>`<tr><td>${r.table}</td><td>${r.present?(r.approx?'≈ ':'')+(r.rows==null?'–':Number(r.rows).toLocaleString()):'<span class="mut">not yet</span>'}</td><td>${r.present&&r.newest!=null?dloc(r.newest):'<span class="mut">–</span>'}</td><td class="${r.present&&r.newest!=null&&Date.now()/1000-r.newest>900?'bad':'mut'}">${r.present?ago(r.newest):''}</td></tr>`).join('');
 const R=s.run;$('cov-note').textContent=R?`Collector ${R.version||''} run started ${R.started.replace('T',' ').slice(0,16)}Z${R.note?' ('+R.note+')':''} · assets ${R.assets||'–'} · day ${R.day} of ${R.days||5}`:'No `runs` table yet: the v6 collector writes one row per start.';
}
async function loadLive(){try{const r=await fetch('/api/live?asset='+ASSET);renderLive(await r.json());}catch(e){console.error(e);}}
async function loadStats(){document.body.classList.add('stale');try{const r=await fetch(`/api/stats?asset=${ASSET}`);renderStats(await r.json());}catch(e){console.error(e);}document.body.classList.remove('stale');}
loadLive();loadStats();pollStatus();setInterval(loadLive,5000);setInterval(pollStatus,15000);
window.addEventListener('resize',()=>{if(liveData)renderLive(liveData);if(statsData)renderStats(statsData);});
</script></body></html>"""


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_POST(self):
        u = urlparse(self.path)
        if u.path == "/api/refresh":
            self._send(json.dumps(request_refresh()).encode(), "application/json")
        else:
            try:
                self.send_error(404)
            except (BrokenPipeError, ConnectionResetError):
                pass

    def do_GET(self):
        u = urlparse(self.path)
        q = parse_qs(u.query)
        try:
            if u.path == "/api/refresh":
                body, ctype = json.dumps(request_refresh()).encode(), "application/json"
            elif u.path == "/api/live":
                body, ctype = json.dumps(live(_asset(q))).encode(), "application/json"
            elif u.path == "/api/stats":
                body, ctype = json.dumps(stats(_asset(q))).encode(), "application/json"
            elif u.path == "/api/status":
                with _lock:
                    cached = {k or "ALL": {"computed": v[1].get("computed"), "secs": v[1].get("compute_secs"),
                                           "per_asset": len(v[1].get("per_asset", []))} for k, v in _cache.items()}
                body, ctype = json.dumps({**_status, "cached": cached}).encode(), "application/json"
            elif u.path == "/":
                body, ctype = PAGE.encode(), "text/html; charset=utf-8"
            else:
                try:
                    self.send_error(404)
                except (BrokenPipeError, ConnectionResetError):
                    pass
                return
        except Exception as e:
            body, ctype = json.dumps({"error": f"{type(e).__name__}: {e}"}).encode(), "application/json"
        self._send(body, ctype)

    def _send(self, body, ctype):
        try:
            self.send_response(200)
            self.send_header("Content-Type", ctype)
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.end_headers()
            self.wfile.write(body)
        except (BrokenPipeError, ConnectionResetError):
            return


if __name__ == "__main__":
    print(f"dashboard on http://0.0.0.0:{PORT}/  db={DB_PATH}  stats {_status['mode']}  cache={CACHE_PATH}", flush=True)
    threading.Thread(target=stats_worker, daemon=True).start()
    ThreadingHTTPServer(("0.0.0.0", PORT), H).serve_forever()
