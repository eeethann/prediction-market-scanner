"""
Shared analysis over btc_scanner.db for report.py and dashboard.py (collector v4).  All functions
take an `asset` ('BTC', 'GOLD', ...) or None for every asset combined.

The "leader" is the price we think moves first:
  crypto      Polymarket's implied P(up) (its order book, real time)
  commodity   a model fair value from the Pyth reference price: P(up) = Phi(ln(S/K) / (sigma sqrt(T)))
The "reference" is the Coinbase spot (crypto) or Pyth price (commodity) stored in the spot table.

Simulations (1 contract, real Kalshi settlement, taker fee unless noted):
  follow     leader jumped >= move within 5 s and Kalshi is still >= edge behind: buy the Kalshi side the
             leader favours.  Entry at Kalshi's quote `latency` seconds after the signal (default 1 s,
             the honest version; latency=0 is the paper version).  Exits: hold, or scalp once Kalshi follows.
  ref        reference moved >= k sigma within 5 s and Kalshi's mid has not reacted yet.  Same exits.
  disagree   leader and Kalshi differ by >= edge for >= persist seconds (latency-proof).  Hold.
  maker      on a follow signal, rest a limit order on Kalshi `margin` below the leader's price instead of
             lifting the ask.  Filled only if a Kalshi trade printed THROUGH that price (trades table) in a
             second strictly after the one the order was placed in (`skip_first`, the honest version), and
             before the leader reverted below our bid (`cancel`).  Optional maker fee.  Hold.

Maker parameters are FROZEN as of 2026-11-02 (MAKER below): every run after that date is out of sample.
  hedge      persistent cross-venue gap (crypto only), kept for reference.
"""

import math
import os
import sqlite3
import statistics
import time

MIN_SIZE = 100
THRESHOLDS = (0.0, 0.01, 0.02, 0.03, 0.05)
PERSIST = 3
WINDOW = 900
LATENCY = 1.0
SKIP_LAST = 30
PRICE_BAND = (0.05, 0.95)
FROZEN_SINCE = "2026-11-02"
IDEAS_SINCE = "2026-11-03"      # ideas designed on the v5 data; the fresh-data boundary is the later of this and the current run start (dashboard)
# Kalshi maker fee: 0 on standard series; non-standard series charge 0.0175 p (1-p) per contract.
# Set KALSHI_MAKER_FEE=0.0175 once the KX*15M multiplier is confirmed from the fee schedule.
MAKER_FEE_RATE = float(os.environ.get("KALSHI_MAKER_FEE", "0"))
MAKER = {"move": 0.10, "edge": 0.05, "margin": 0.02, "horizon": 60, "skip_first": 1, "cancel": True}
# Pre-registered 2026-11-09, before the v7 run started (see README "v7 run"): the column a real-money decision is
# read from.  Same signals and bids as the frozen MAKER; the order is live `order_lat` s after it is priced and is
# rejected (post-only) if the ask has reached the bid by then; a cancel takes `cancel_lat` s; a fill is the first
# print strictly through the bid while the order is live, timed from trade_px.  Read ONCE, at `eval_fills` fills
# of the v7 run on BTC; t >= 2 there or the idea is closed.  No peeking rule, no retuning.
MAKER_LIVE = {"order_lat": 0.10, "cancel_lat": 0.10, "eval_fills": 300}
SERIES_CACHE_MAX = int(os.environ.get("BTC_SERIES_CACHE_MAX", "400"))   # memoised per-window series (about 1.2 MB each)


def connect(path):
    return sqlite3.connect(f"file:{path}?mode=ro", uri=True)


def one(db, sql, *a):
    return db.execute(sql, a).fetchone()[0]


def kalshi_fee(p):
    return math.ceil(0.07 * p * (1 - p) * 100) / 100


def maker_fee(p, rate=MAKER_FEE_RATE):
    return math.ceil(rate * p * (1 - p) * 100) / 100 if rate else 0.0


def _where(asset, col="asset"):
    return ("", ()) if asset is None else (f" AND {col} = ?", (asset,))


def assets_present(db):
    return [r[0] for r in db.execute("SELECT DISTINCT asset FROM windows ORDER BY asset")]


def asset_kinds(db):
    out = {}
    for a, kind, poly in db.execute("SELECT asset, MAX(kind), MAX(poly) FROM windows GROUP BY asset"):
        out[a] = kind or ("crypto" if poly else "commodity")
    return out


def has_poly(db, asset):
    if asset is None:
        return True
    return one(db, "SELECT COUNT(*) FROM windows WHERE asset=? AND poly IS NOT NULL", asset) > 0


# ---------- coverage / gaps / settlement ----------

def coverage(db, asset=None):
    w, p = _where(asset)
    first, last = db.execute(f"SELECT MIN(ts), MAX(ts) FROM checks WHERE 1{w}", p).fetchone()
    hours = one(db, f"SELECT (MAX(t) - MIN(t)) / 3600.0 FROM checks WHERE 1{w}", *p) or 0
    tr = db.execute(f"SELECT COALESCE(SUM(n),0), COALESCE(SUM(qty),0), COUNT(DISTINCT asset||start) FROM trades WHERE 1{w}", p).fetchone()
    return {"windows": one(db, f"SELECT COUNT(*) FROM windows WHERE 1{w}", *p),
            "checks": one(db, f"SELECT COUNT(*) FROM checks WHERE 1{w}", *p),
            "ticks": dict(db.execute(f"SELECT venue, COUNT(*) FROM ticks WHERE 1{w} GROUP BY venue", p).fetchall()),
            "spot_rows": one(db, f"SELECT COUNT(*) FROM spot WHERE 1{w}", *p),
            "trades": int(tr[0]), "contracts": round(tr[1]), "trade_windows": tr[2],
            "first": first, "last": last, "hours": round(hours, 1)}


def runs(db, threshold, min_size, asset=None):
    w, p = _where(asset)
    rows = db.execute(f"""SELECT asset, start, direction, t, net, secs_left FROM checks
                          WHERE net IS NOT NULL{w} ORDER BY asset, start, direction, t""", p).fetchall()
    sized = db.execute(f"""SELECT asset, start, direction, t FROM checks
                           WHERE net>? AND up_size>=? AND down_size>=?{w}""", (threshold, min_size, min_size, *p)).fetchall()
    ok = set(sized)
    out, cur = [], None
    for a, s, d, t, net, left in rows:
        key = (a, s, d, t)
        if key in ok:
            if cur and cur["asset"] == a and cur["start"] == s and cur["direction"] == d and t - cur["last_t"] <= 1.5:
                cur["len"] += 1
                cur["last_t"] = t
                cur["worst"] = min(cur["worst"], net)
            else:
                cur = {"asset": a, "start": s, "direction": d, "t": t, "last_t": t, "len": 1, "worst": net, "secs_left": left}
                out.append(cur)
        else:
            cur = None
    return out


def quote_age(db, asset=None):
    """Average and worst quote ages (s) from the checks table; a single aggregate query, no run analysis."""
    w, p = _where(asset)
    return db.execute(f"SELECT AVG(kalshi_age), AVG(poly_age), MAX(kalshi_age), MAX(poly_age) FROM checks WHERE 1{w}", p).fetchone()


def gap_stats(db, min_size=MIN_SIZE, persist=PERSIST, asset=None):
    w, p = _where(asset)
    checks = one(db, f"SELECT COUNT(*) FROM checks WHERE net IS NOT NULL AND up_size>=? AND down_size>=?{w}",
                 min_size, min_size, *p)
    windows = one(db, f"SELECT COUNT(DISTINCT asset || start) FROM checks WHERE net IS NOT NULL{w}", *p)
    table = []
    for t in THRESHOLDS:
        rs = runs(db, t, min_size, asset)
        persistent = [r for r in rs if r["len"] >= persist]
        table.append({"threshold": t,
                      "checks": one(db, f"SELECT COUNT(*) FROM checks WHERE net>? AND up_size>=? AND down_size>=?{w}",
                                    t, min_size, min_size, *p),
                      "runs": len(rs), "persistent_runs": len(persistent),
                      "windows_persistent": len({(r["asset"], r["start"]) for r in persistent}),
                      "longest_run": max((r["len"] for r in rs), default=0),
                      "median_run": statistics.median([r["len"] for r in rs]) if rs else 0})
    ages = db.execute(f"SELECT AVG(kalshi_age), AVG(poly_age), MAX(kalshi_age), MAX(poly_age) FROM checks WHERE 1{w}", p).fetchone()
    return {"checks_sized": checks, "windows": windows, "table": table, "quote_age": ages,
            "best_sized": one(db, f"SELECT MAX(net) FROM checks WHERE up_size>=? AND down_size>=?{w}", min_size, min_size, *p)}


def spot_at(db, asset, t, tol=3.0):
    r = db.execute("""SELECT price FROM spot WHERE asset=? AND t BETWEEN ? AND ?
                      ORDER BY ABS(t - ?) LIMIT 1""", (asset, t - tol, t + tol, t)).fetchone()
    return r[0] if r else None


def settlement(db, asset=None):
    w, p = _where(asset)
    settled = one(db, f"SELECT COUNT(*) FROM windows WHERE kalshi_up IS NOT NULL{w}", *p)
    both, mism = db.execute(f"""SELECT COUNT(*), COALESCE(SUM(kalshi_up != poly_up), 0) FROM windows
                                WHERE kalshi_up IS NOT NULL AND poly_up IS NOT NULL{w}""", p).fetchone()
    grid = dict(db.execute(f"""SELECT kalshi_up || poly_up, COUNT(*) FROM windows
                               WHERE kalshi_up IS NOT NULL AND poly_up IS NOT NULL{w} GROUP BY 1""", p).fetchall())
    ups = one(db, f"SELECT COALESCE(SUM(kalshi_up),0) FROM windows WHERE kalshi_up IS NOT NULL{w}", *p)
    rows = db.execute(f"""SELECT asset, start, kalshi_up, poly_up, strike FROM windows
                          WHERE kalshi_up IS NOT NULL{w} ORDER BY start DESC LIMIT 400""", p).fetchall()
    close_calls = []
    for a, start, k, pu, strike in rows:
        so, sc = strike or spot_at(db, a, start), spot_at(db, a, start + WINDOW)
        if so and sc:
            pct = 100 * (sc - so) / so
            if abs(pct) < 0.02:
                close_calls.append((a, start, so, sc, round(pct, 4), k, pu))
    mismatches = db.execute(f"""SELECT asset, start, kalshi_up, poly_up FROM windows
                                WHERE kalshi_up IS NOT NULL AND poly_up IS NOT NULL AND kalshi_up != poly_up{w}
                                ORDER BY start DESC LIMIT 20""", p).fetchall()
    return {"settled": settled, "both": both, "mismatches": mism, "ups": ups,
            "pending": one(db, f"""SELECT COUNT(*) FROM windows WHERE (kalshi_up IS NULL OR
                                   (poly IS NOT NULL AND poly_up IS NULL)){w}""", *p),
            "grid": {k: grid.get(k, 0) for k in ("11", "00", "10", "01")},
            "close_calls": close_calls[:10], "mismatch_list": mismatches}


# ---------- series helpers ----------

def _outcomes(db, asset=None):
    w, p = _where(asset)
    return {(a, s): (k, pu, strike, so) for a, s, k, pu, strike, so in db.execute(
        f"SELECT asset, start, kalshi_up, poly_up, strike, spot_open FROM windows WHERE kalshi_up IS NOT NULL{w}", p)}


_series_cache = {}
_sigma_cache = {}


def clear_cache():
    """Drop memoised per-window series (call between dashboard refreshes so new data is picked up)."""
    _series_cache.clear()
    _sigma_cache.clear()
    _table_cache.clear()


def _memo(kind, db, asset, start, fn):
    key = (kind, id(db), asset, start)
    if key not in _series_cache:
        while len(_series_cache) >= SERIES_CACHE_MAX:       # bounded: a long run held gigabytes here
            _series_cache.pop(next(iter(_series_cache)))
        _series_cache[key] = fn()
    return _series_cache[key]


_table_cache = {}


def has_table(db, name):
    key = (id(db), name)
    if key not in _table_cache:
        _table_cache[key] = one(db, "SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?", name) > 0
    return _table_cache[key]


def _kalshi_series(db, asset, start):
    return _memo("k", db, asset, start, lambda: db.execute(
        """SELECT t, yes_ask, no_ask, yes_bid, no_bid, yes_ask_size, no_ask_size FROM ticks
           WHERE asset=? AND start=? AND venue='kalshi' AND yes_ask IS NOT NULL AND no_ask IS NOT NULL
           ORDER BY t""", (asset, start)).fetchall())


def _poly_series(db, asset, start):
    return _memo("p", db, asset, start, lambda: [(t, _mid(ya, na)) for t, ya, na in db.execute(
        """SELECT t, yes_ask, no_ask FROM ticks WHERE asset=? AND start=? AND venue='poly'
           AND yes_ask IS NOT NULL AND no_ask IS NOT NULL ORDER BY t""", (asset, start))])


def _ref_series(db, asset, start):
    return _memo("r", db, asset, start, lambda: db.execute(
        "SELECT t, price FROM spot WHERE asset=? AND t BETWEEN ? AND ? ORDER BY t",
        (asset, start, start + WINDOW)).fetchall())


def _mid(ya, na):
    return (ya + (1 - na)) / 2            # implied P(up) from the two asks


def _idx_at(series, t, j=0):
    """Index of the last element with time <= t, starting the scan at j (series sorted by time)."""
    while j + 1 < len(series) and series[j + 1][0] <= t:
        j += 1
    return j


MIN_SIGMA_RETURNS = 2000


def sigma_per_sec(db, asset, before=None):
    """Realised volatility of the reference price per sqrt(second), from 5-second returns over the 24 h that end
    at `before` (unix time, rounded DOWN to the hour, so a window starting at `before` only ever sees data strictly
    before it: no look-ahead, and the same answer however often the stats are recomputed).  With before=None the
    last 24 h in the table are used; that is for the live page only, never for a simulation."""
    if before is not None:
        before = int(before) // 3600 * 3600
    key = (id(db), asset, before)
    if key in _sigma_cache:
        return _sigma_cache[key]
    if before is None:
        t_max = one(db, "SELECT MAX(t) FROM spot WHERE asset=?", asset)
        t_end = (t_max or 0) + 1
    else:
        t_end = before
    rows = db.execute("""SELECT MIN(t), AVG(price) FROM spot WHERE asset=? AND t >= ? AND t < ?
                         GROUP BY CAST(t / 5 AS INTEGER) ORDER BY 1""", (asset, t_end - 86400, t_end)).fetchall()
    rets = [math.log(b[1] / a[1]) / math.sqrt(max(b[0] - a[0], 1)) for a, b in zip(rows, rows[1:])
            if a[1] and b[1] and b[0] - a[0] <= 30 and b[1] != a[1]]
    # Exact-zero returns are a feed repeating its last price while the market is closed (gold and silver at the
    # weekend).  Counting them made Sunday-evening sigma 0-50% of normal and the fair value saturate; with fewer
    # than MIN_SIGMA_RETURNS moving returns (about 3 h) there is no usable estimate.
    sig = statistics.pstdev(rets) if len(rets) >= MIN_SIGMA_RETURNS else None
    _sigma_cache[key] = sig
    return sig


def ref_move_threshold(db, asset, k=3.0, before=None):
    """Percent move within 5 s that counts as a 'ref' event: k sigma of 5-second returns (floor 0.02%).
    Pass before=window start in simulations so the threshold is frozen per window."""
    sig = sigma_per_sec(db, asset, before)
    if sig is None:
        return 0.10
    return max(0.02, round(100 * k * sig * math.sqrt(5), 3))


def fair_prob(spot, strike, secs_left, sigma):
    if not spot or not strike or secs_left <= 0 or not sigma:
        return None
    d = math.log(spot / strike) / (sigma * math.sqrt(secs_left))
    return min(0.999, max(0.001, 0.5 * (1 + math.erf(d / math.sqrt(2)))))


def leader_series(db, asset, start, kind, strike=None, spot_open=None):
    """[(t, P(up))] from the leader: Polymarket for crypto, model fair value for commodities."""
    if kind == "crypto":
        return _poly_series(db, asset, start)
    k = strike or spot_open
    sig = sigma_per_sec(db, asset, before=start)     # frozen per window: only data before the window
    if not k or not sig:
        return []
    out = []
    for t, price in _ref_series(db, asset, start):
        fp = fair_prob(price, k, start + WINDOW - t, sig)
        if fp is not None:
            out.append((t, fp))
    return out


# ---------- simulations ----------

def _tally(trades, pnl_key="pnl"):
    pnl = sum(t[pnl_key] for t in trades)
    cost = sum(t["cost"] for t in trades)
    out = {"trades": len(trades), "wins": sum(t[pnl_key] > 0 for t in trades),
           "double": sum(t.get("payout") == 2 for t in trades), "zero": sum(t.get("payout") == 0 for t in trades),
           "pnl": round(pnl, 2), "cost": round(cost, 2),
           "roi": round(100 * pnl / cost, 2) if cost else None,
           "per_trade": round(pnl / len(trades), 4) if trades else None}
    if len(trades) > 1:
        sd = statistics.stdev([t[pnl_key] for t in trades])
        se = sd / math.sqrt(len(trades))
        out["t_stat"] = round((pnl / len(trades)) / se, 2) if sd else None
        out["ci95"] = round(1.96 * se, 4)
    else:
        out["t_stat"] = out["ci95"] = None
    return out


def tally_clustered(trades, key="start", pnl_key="pnl"):
    """_tally over P&L summed per cluster (default: per 15-minute slot).  Use it wherever several trades share an
    outcome: both sides of one window (their payoffs sum to a constant) or several assets in the same slot.
    Per-trade t-statistics treat those as independent and are wrong by up to a factor of two either way."""
    cl = {}
    for e in trades:
        c = cl.setdefault(e[key], {"t": e[key], "pnl": 0.0, "cost": 0.0})
        c["pnl"] += e[pnl_key]
        c["cost"] += e.get("cost", 0.0)
    rows = sorted(cl.values(), key=lambda c: c["t"])
    out = _tally(rows)
    out.update(clusters=len(rows), need_total=trades_for_t(rows), list=rows)
    return out


def per_day(trades, pnl_key="pnl"):
    """P&L per local calendar day, oldest first."""
    days = {}
    for t in trades:
        d = days.setdefault(time.strftime("%Y-%m-%d", time.localtime(t["t"])), [])
        d.append(t[pnl_key])
    return [{"day": k, "trades": len(v), "wins": sum(x > 0 for x in v), "pnl": round(sum(v), 2)}
            for k, v in sorted(days.items())]


def out_of_sample(trades, since=FROZEN_SINCE, pnl_key="pnl"):
    """Tally of the trades made on or after the parameter freeze (local midnight of `since`).  `need_for_t2` and
    `need_total` are the TOTAL sample size at which t would reach 2 at the current mean and spread; `need_more`
    is that minus the trades already made.  These are planning figures only: a decision is read once at a sample
    size fixed in advance (MAKER_LIVE["eval_fills"]), never "when the counter reaches zero" (that is optional
    stopping: with zero edge it fires in about one run in four)."""
    t0 = time.mktime(time.strptime(since, "%Y-%m-%d"))
    sel = [t for t in trades if t["t"] >= t0]
    out = _tally(sel, pnl_key)
    out["need_for_t2"] = out["need_total"] = trades_for_t(sel, pnl_key=pnl_key)
    out["need_more"] = None if out["need_total"] is None else max(0, out["need_total"] - len(sel))
    out["since"] = since
    return out


def trades_for_t(trades, target=2.0, pnl_key="pnl"):
    """TOTAL trades (including those already made) for the t-statistic to reach `target` if the mean and spread
    stay what they are now.  None below 30 trades: the estimate is noise before that."""
    if len(trades) < 30:
        return None
    xs = [t[pnl_key] for t in trades]
    m, sd = statistics.mean(xs), statistics.stdev(xs)
    if m <= 0 or sd == 0:
        return None
    return math.ceil((target * sd / m) ** 2)


def simulate_hedge(db, threshold, min_size=MIN_SIZE, persist=PERSIST, asset=None):
    outcomes = _outcomes(db, asset)
    trades, seen = [], set()
    for r in runs(db, threshold, min_size, asset):
        key = (r["asset"], r["start"])
        if r["len"] < persist or key in seen or key not in outcomes or outcomes[key][1] is None:
            continue
        seen.add(key)
        k_up, p_up = outcomes[key][:2]
        net = r["worst"]
        payout = (p_up + (1 - k_up)) if r["direction"] == "A" else (k_up + (1 - p_up))
        trades.append({"asset": r["asset"], "start": r["start"], "direction": r["direction"], "net": net,
                       "held": r["len"], "secs_left": r["secs_left"], "kalshi_up": k_up, "poly_up": p_up,
                       "payout": payout, "pnl": round(net + payout - 1, 4), "cost": round(1 - net, 4)})
    out = _tally(trades)
    out.update(threshold=threshold, list=trades)
    return out


def _exits(km, j, side, entry_price, t, k_up, target=0.03, horizon=60):
    """Hold-to-settlement and scalp exits for a Kalshi position opened at km[j] (taker fees)."""
    cost = entry_price + kalshi_fee(entry_price)
    hold_pnl = (1 if (k_up == 1) == (side == "YES") else 0) - cost
    kmid0 = _mid(km[j][1], km[j][2])
    sgn = 1 if side == "YES" else -1
    exit_price = exit_t = None
    for kt, ya, na, yb, nb, *_ in km[j + 1:]:
        if kt - t > horizon:
            break
        bid = yb if side == "YES" else nb
        if bid is None:
            continue
        exit_price, exit_t = bid, kt
        if (_mid(ya, na) - kmid0) * sgn >= target:
            break
    if exit_price is None:
        scalp_pnl, scalp_secs = hold_pnl, None
    else:
        scalp_pnl = exit_price - kalshi_fee(exit_price) - cost
        scalp_secs = round(exit_t - t, 1)
    return {"cost": round(cost, 4), "pnl": round(hold_pnl, 4), "scalp_pnl": round(scalp_pnl, 4),
            "scalp_secs": scalp_secs, "scalp_exit": exit_price}


def lag_events(db, trigger="leader", move=0.10, edge=0.05, move_pct=None, stale=0.02, asset=None,
               follow_secs=60, min_size=MIN_SIZE, target=0.03, latency=LATENCY):
    """
    trigger='leader' (alias 'poly'): leader P(up) moved >= `move` within 5 s; trade if Kalshi >= `edge` behind.
    trigger='ref' (alias 'spot'): reference moved >= move_pct % within 5 s (default: 3 sigma for the asset);
                                  trade if Kalshi's mid moved < `stale` in the last 5 s.
    Trade = buy that Kalshi side at the ask quoted `latency` seconds after the signal, only inside PRICE_BAND
    and with >= min_size contracts showing.
    """
    trigger = {"poly": "leader", "spot": "ref"}.get(trigger, trigger)
    outcomes = _outcomes(db, asset)
    kinds = asset_kinds(db)
    events = []
    w, p = _where(asset)
    thresholds = {}
    for a, start in db.execute(f"SELECT DISTINCT asset, start FROM ticks WHERE 1{w} ORDER BY asset, start", p).fetchall():
        km = _kalshi_series(db, a, start)
        if len(km) < 2:
            continue
        meta = outcomes.get((a, start))
        if trigger == "leader":
            src = leader_series(db, a, start, kinds.get(a, "crypto"), meta[2] if meta else None, meta[3] if meta else None)
            lim = move
        else:
            src = _ref_series(db, a, start)
            lim = move_pct if move_pct is not None else ref_move_threshold(db, a, before=start)
        if len(src) < 2:
            continue
        j = 0
        last_event_t = -1e9
        for i in range(1, len(src)):
            t, v = src[i]
            k = i - 1
            while k > 0 and t - src[k][0] < 5:
                k -= 1
            ref = src[k][1]
            delta = (v - ref) if trigger == "leader" else 100 * (v - ref) / ref
            if abs(delta) < lim or t - last_event_t < 30 or (start + WINDOW - t) < SKIP_LAST:
                continue
            j = _idx_at(km, t, j)
            kt, kya, kna, *_ = km[j]
            kmid = _mid(kya, kna)
            jj = j
            while jj > 0 and t - km[jj - 1][0] < 5:
                jj -= 1
            kalshi_recent = kmid - _mid(km[jj][1], km[jj][2])
            direction = 1 if delta > 0 else -1
            followed_at = None
            for kt2, ya2, na2, *_ in km[j:]:
                if kt2 - t > follow_secs:
                    break
                if (_mid(ya2, na2) - kmid) * direction >= 0.03:
                    followed_at = kt2
                    break
            last_event_t = t
            ev = {"asset": a, "start": start, "t": t, "trigger": trigger, "move": round(delta, 3),
                  "leader": round(v, 3) if trigger == "leader" else None,
                  "kalshi_mid": round(kmid, 3), "kalshi_recent": round(kalshi_recent * direction, 3),
                  "kalshi_age": round(t - kt, 2), "secs_left": start + WINDOW - int(t),
                  "lag_secs": None if followed_at is None else round(followed_at - t, 1)}
            if trigger == "leader":
                behind = (v - kmid) * direction
                ev["kalshi_behind"] = round(behind, 3)
                take = behind >= edge
            else:
                take = kalshi_recent * direction < stale
            if take:
                side = "YES" if direction > 0 else "NO"
                je = _idx_at(km, t + latency, j)
                _, eya, ena, _, _, eys, ens = km[je]
                price = eya if side == "YES" else ena
                size = eys if side == "YES" else ens
                paper = kya if side == "YES" else kna
                if price is not None and size >= min_size and PRICE_BAND[0] <= price <= PRICE_BAND[1]:
                    ev.update(side=side, price=price, size=size, paper_price=paper, slip=round(price - paper, 3))
                    if meta:
                        ev["kalshi_up"] = meta[0]
                        ev.update(_exits(km, je, side, price, t + latency, meta[0], target))
            events.append(ev)
    return events


def simulate_lag(db, trigger="leader", asset=None, all_signals=False, **kw):
    events = lag_events(db, trigger, asset=asset, **kw)
    trades, seen = [], set()
    for e in events:
        key = (e["asset"], e["start"])
        if "pnl" in e and (all_signals or key not in seen):
            seen.add(key)
            trades.append(e)
    out = _tally(trades)
    scalp = _tally(trades, "scalp_pnl")
    followed = [e for e in events if e["lag_secs"] is not None]
    out.update(trigger=trigger, events=len(events), followed=len(followed),
               median_lag=statistics.median([e["lag_secs"] for e in followed]) if followed else None,
               signals=sum("side" in e for e in events),
               avg_slip=round(statistics.mean(e["slip"] for e in trades), 4) if trades else None,
               scalp_pnl=scalp["pnl"], scalp_wins=scalp["wins"], scalp_roi=scalp["roi"],
               scalp_per_trade=scalp["per_trade"], scalp_t=scalp["t_stat"], list=trades, latency=kw.get("latency", LATENCY),
               _lags=[e["lag_secs"] for e in followed])
    return out


def buckets(trades, key, edges, labels=None, pnl_key="pnl"):
    """Tally trades into [edges[i], edges[i+1]) buckets of trade[key]."""
    out = []
    for i in range(len(edges) - 1):
        lo, hi = edges[i], edges[i + 1]
        sel = [t for t in trades if t.get(key) is not None and lo <= t[key] < hi]
        row = _tally(sel, pnl_key)
        row["label"] = labels[i] if labels else f"{lo}-{hi}"
        out.append(row)
    return out


def simulate_disagree(db, asset=None, edge=0.05, persist=10, min_size=MIN_SIZE, latency=LATENCY):
    """Leader and Kalshi differ by >= edge for >= persist seconds: buy the Kalshi side the leader favours, hold."""
    outcomes = _outcomes(db, asset)
    kinds = asset_kinds(db)
    trades = []
    for (a, start), (k_up, _, strike, so) in outcomes.items():
        km = _kalshi_series(db, a, start)
        ls = leader_series(db, a, start, kinds.get(a, "crypto"), strike, so)
        if len(km) < 2 or len(ls) < 2:
            continue
        j = 0
        run_start = None
        for t, lp in ls:
            if start + WINDOW - t < SKIP_LAST:
                break
            j = _idx_at(km, t, j)
            kmid = _mid(km[j][1], km[j][2])
            d = lp - kmid
            if abs(d) < edge:
                run_start = None
                continue
            if run_start is None:
                run_start = t
            if t - run_start < persist:
                continue
            side = "YES" if d > 0 else "NO"
            je = _idx_at(km, t + latency, j)
            _, ya, na, _, _, ys, ns = km[je]
            price = ya if side == "YES" else na
            size = ys if side == "YES" else ns
            if price is None or size < min_size or not (PRICE_BAND[0] <= price <= PRICE_BAND[1]):
                run_start = None
                continue
            cost = price + kalshi_fee(price)
            win = (k_up == 1) == (side == "YES")
            trades.append({"asset": a, "start": start, "t": t, "side": side, "price": price, "size": size,
                           "leader": round(lp, 3), "kalshi_mid": round(kmid, 3), "edge": round(abs(d), 3),
                           "secs_left": start + WINDOW - int(t), "kalshi_up": k_up,
                           "cost": round(cost, 4), "pnl": round((1 if win else 0) - cost, 4)})
            break
    out = _tally(trades)
    out.update(edge=edge, persist=persist, list=trades)
    return out


def maker_fill_px(db, asset, start, side, bid, live_t, t_end, cancel_eff=None):
    """Time of the first print strictly through `bid` while the order is live (from `live_t` to `t_end`, or to
    `cancel_eff` when the cancel lands first), from trade_px: one row per second, taker side and price with the
    first and last print time.  A price that printed both before and after `live_t` inside one second counts
    from `live_t`.  None if there is no such print."""
    if side == "YES":
        rows = db.execute("""SELECT t_first, t_last FROM trade_px WHERE asset=? AND start=? AND taker='no'
                             AND t BETWEEN ? AND ? AND price < ?""",
                          (asset, start, int(live_t), int(t_end), bid - 1e-9)).fetchall()
    else:
        rows = db.execute("""SELECT t_first, t_last FROM trade_px WHERE asset=? AND start=? AND taker='yes'
                             AND t BETWEEN ? AND ? AND price > ?""",
                          (asset, start, int(live_t), int(t_end), round(1 - bid, 4) + 1e-9)).fetchall()
    best = None
    for first, last in rows:
        if last <= live_t:
            continue
        ft = first if first > live_t else live_t
        if best is None or ft < best:
            best = ft
    if best is None or best > t_end or (cancel_eff is not None and best > cancel_eff):
        return None
    return best


def maker_fill(db, asset, start, side, bid, placed, horizon, skip_first, cancel_t=None, cancel_second=False):
    """
    Would a bid of `bid` for `side`, resting from `placed` for `horizon` s, have been filled?  A fill needs a
    print THROUGH the bid in the per-second trades table (a taker selling our side below our price) in a second
    >= int(placed) + skip_first and <= that + horizon, and with `cancel_t` the print-second must end before the
    cancel.  Returns (first fill second, contracts traded through) or None.
    """
    t0 = int(placed) + skip_first
    t_end = t0 + horizon
    if side == "YES":      # we bid for YES; a taker buying NO at no_price < 1 - bid sells YES below our bid
        rows = db.execute("""SELECT t, qty FROM trades WHERE asset=? AND start=? AND taker='no'
                             AND t BETWEEN ? AND ? AND yes_min < ? ORDER BY t""",
                          (asset, start, t0, t_end, bid)).fetchall()
    else:                  # we bid for NO (yes price > 1 - bid); a taker buying YES above that sells NO below our bid
        rows = db.execute("""SELECT t, qty FROM trades WHERE asset=? AND start=? AND taker='yes'
                             AND t BETWEEN ? AND ? AND yes_max > ? ORDER BY t""",
                          (asset, start, t0, t_end, round(1 - bid, 2))).fetchall()
    if cancel_t is not None and cancel_second:   # pessimistic: the order was still live when the print second began
        rows = [r for r in rows if r[0] < cancel_t]
    elif cancel_t is not None:                   # frozen rule: the whole print-second must end before the cancel
        rows = [r for r in rows if r[0] + 1 <= cancel_t]
    if not rows:
        return None
    return rows[0][0], round(sum(r[1] for r in rows))


def simulate_maker(db, asset=None, move=MAKER["move"], edge=MAKER["edge"], margin=MAKER["margin"],
                   horizon=MAKER["horizon"], latency=LATENCY, min_size=MIN_SIZE, skip_first=MAKER["skip_first"],
                   cancel=MAKER["cancel"], fee_rate=MAKER_FEE_RATE):
    """
    On each follow signal, rest a limit order on the favoured Kalshi side at
        min(leader price - margin, best ask - 0.01)
    placed `latency` s after the signal and left for `horizon` s.  It counts as filled only if a trade printed
    THROUGH that price (a taker sold to a bid below ours), from the per-second trades table, in a second at least
    `skip_first` after the placement second (the trades table cannot order prints inside one second).  With
    `cancel`, the order is pulled the moment the leader's price for our side falls to our bid or below, so a
    print after that does not count.  Filled orders pay `fee_rate` p (1-p) and are held to settlement.
    Windows without trade data are skipped.
    """
    events = [e for e in lag_events(db, "leader", move=move, edge=edge, asset=asset, min_size=0, latency=latency)
              if "side" in e and e.get("kalshi_up") is not None]
    w, p = _where(asset)
    have = {(a, s) for a, s in db.execute(f"SELECT DISTINCT asset, start FROM trades WHERE 1{w}", p)}
    outcomes = _outcomes(db, asset)
    kinds = asset_kinds(db)
    orders, cancelled, filled, seen = 0, 0, [], set()
    csec = []                       # same orders, prints in the cancel second count (works on any archive)
    live, live_orders, live_rejected = [], 0, 0      # MAKER_LIVE column (needs trade_px, i.e. the v7 run)
    px = has_table(db, "trade_px")
    have_px = {(a, s) for a, s in db.execute(f"SELECT DISTINCT asset, start FROM trade_px WHERE 1{w}", p)} if px else set()
    o_lat, c_lat = MAKER_LIVE["order_lat"], MAKER_LIVE["cancel_lat"]

    def trade(e, side, bid, fill_secs, extra):
        fee = maker_fee(bid, fee_rate)
        win = (e["kalshi_up"] == 1) == (side == "YES")
        return {**{k: e[k] for k in ("asset", "start", "t", "side", "leader", "kalshi_mid", "kalshi_behind",
                                     "move", "secs_left", "kalshi_up")},
                "bid": bid, "ask_then": e["price"], "fill_secs": fill_secs, "fee": fee, **extra,
                "cost": round(bid + fee, 4), "pnl": round((1 if win else 0) - bid - fee, 4)}
    for e in events:
        key = (e["asset"], e["start"])
        if key not in have or key in seen:
            continue
        seen.add(key)
        side = e["side"]
        leader_side = e["leader"] if side == "YES" else 1 - e["leader"]
        bid = round(min(leader_side - margin, e["price"] - 0.01), 2)
        if not (PRICE_BAND[0] <= bid <= PRICE_BAND[1]):
            continue
        orders += 1
        placed = e["t"] + latency
        t0 = int(placed) + skip_first
        t_end = t0 + horizon
        cancel_t = None
        if cancel:
            meta = outcomes.get(key)
            for lt, lp in leader_series(db, e["asset"], e["start"], kinds.get(e["asset"], "crypto"),
                                        meta[2] if meta else None, meta[3] if meta else None):
                if lt < placed:
                    continue
                if lt > t_end:
                    break
                if (lp if side == "YES" else 1 - lp) <= bid:
                    cancel_t = lt
                    break
        if cancel_t is not None:
            f2 = maker_fill(db, e["asset"], e["start"], side, bid, placed, horizon, skip_first, cancel_t, cancel_second=True)
        else:
            f2 = None
        if key in have_px:
            live_orders += 1
            live_t = placed + o_lat
            ks = _kalshi_series(db, e["asset"], e["start"])
            q = ks[_idx_at(ks, live_t)] if ks else None
            ask_live = None if q is None else (q[1] if side == "YES" else q[2])
            if ask_live is not None and ask_live <= bid + 1e-9:
                live_rejected += 1                  # post-only: the ask reached our bid before the order landed
            else:
                ft = maker_fill_px(db, e["asset"], e["start"], side, bid, live_t, t_end + 1,
                                   None if cancel_t is None else cancel_t + c_lat)
                if ft is not None:
                    live.append(trade(e, side, bid, round(ft - placed, 3), {}))
        fill = maker_fill(db, e["asset"], e["start"], side, bid, placed, horizon, skip_first, cancel_t)
        if fill is None and f2 is not None:
            csec.append(trade(e, side, bid, int(f2[0] - int(placed)), {"cancel_second": True}))
        elif fill is not None:
            csec.append(trade(e, side, bid, int(fill[0] - int(placed)), {}))
        if fill is None:
            if cancel_t is not None:
                cancelled += 1
            continue
        fee = maker_fee(bid, fee_rate)
        win = (e["kalshi_up"] == 1) == (side == "YES")
        filled.append({**{k: e[k] for k in ("asset", "start", "t", "side", "leader", "kalshi_mid", "kalshi_behind",
                                            "move", "secs_left", "kalshi_up")},
                       "bid": bid, "ask_then": e["price"], "fill_secs": int(fill[0] - int(placed)),
                       "qty_through": fill[1], "fee": fee,
                       "cancelled_at": None if cancel_t is None else round(cancel_t - placed, 1),
                       "cost": round(bid + fee, 4), "pnl": round((1 if win else 0) - bid - fee, 4)})
    out = _tally(filled)
    out.update(orders=orders, fills=len(filled), cancelled=cancelled,
               fill_rate=round(100 * len(filled) / orders, 1) if orders else None,
               windows_with_trades=len(have), margin=margin, skip_first=skip_first, fee_rate=fee_rate,
               cancel=cancel, by_day=per_day(filled), need_for_t2=trades_for_t(filled),
               oos=out_of_sample(filled), list=filled)
    out["cancel_second"] = {**_tally(csec), "need_total": trades_for_t(csec), "list": csec}
    out["live"] = {**_tally(live), "orders": live_orders, "rejected": live_rejected, "fills": len(live),
                   "need_total": trades_for_t(live), "order_lat": o_lat, "cancel_lat": c_lat,
                   "eval_fills": MAKER_LIVE["eval_fills"], "have_px": bool(have_px), "list": live}
    return out


def feed_latency(db, asset=None, minutes=60):
    """Feed latency (message timestamp vs receive time) per feed over the last `minutes`, from the collector's
    latency table; {} when the table does not exist yet."""
    try:
        w, p = _where(asset)
        t_max = one(db, f"SELECT MAX(t) FROM latency WHERE 1{w}", *p)
        if t_max is None:
            return {}
        rows = db.execute(f"""SELECT feed, SUM(n), AVG(p50), MAX(p95), MAX(max), MAX(t) FROM latency
                              WHERE t >= ?{w} GROUP BY feed""", (t_max - 60 * minutes, *p)).fetchall()
        return {f: {"n": int(n or 0), "p50": round(p50, 3) if p50 is not None else None,
                    "p95": round(p95, 3) if p95 is not None else None, "max": round(mx, 3) if mx is not None else None,
                    "last": tl} for f, n, p50, p95, mx, tl in rows}
    except sqlite3.OperationalError:
        return {}


# ---------- live ----------

def current_window(db, now, asset):
    start = int(now) - int(now) % WINDOW
    w = db.execute("SELECT kalshi, poly, spot_open, strike, kind FROM windows WHERE asset=? AND start=?", (asset, start)).fetchone()
    legs = db.execute("""SELECT direction, up_price, down_price, up_size, down_size, net, kalshi_age, poly_age, ts, spot
                         FROM checks WHERE asset=? AND start=? ORDER BY t DESC LIMIT 2""", (asset, start)).fetchall()
    spot = db.execute("SELECT price, t FROM spot WHERE asset=? ORDER BY t DESC LIMIT 1", (asset,)).fetchone()
    tr = db.execute("SELECT COALESCE(SUM(n),0), COALESCE(SUM(qty),0) FROM trades WHERE asset=? AND start=?", (asset, start)).fetchone()
    return {"asset": asset, "start": start, "secs_left": start + WINDOW - int(now),
            "kalshi": w[0] if w else None, "poly": w[1] if w else None, "strike": w[3] if w else None,
            "kind": (w[4] if w else None) or ("crypto" if (w and w[1]) else None),
            "spot_open": (w[3] if w and w[3] else None) or spot_at(db, asset, start) or (w[2] if w else None),
            "spot": spot[0] if spot else None, "spot_age": round(now - spot[1], 1) if spot else None,
            "trades": int(tr[0]), "contracts": round(tr[1]),
            "legs": [dict(zip(("direction", "up_price", "down_price", "up_size", "down_size", "net",
                               "kalshi_age", "poly_age", "ts", "spot"), r)) for r in legs]}


def recent_windows(db, asset=None, n=10):
    w, p = _where(asset)
    out = []
    for a, s, k, pu, strike in db.execute(f"""SELECT asset, start, kalshi_up, poly_up, strike FROM windows WHERE 1{w}
                                              ORDER BY start DESC LIMIT ?""", (*p, n)):
        so, sc = strike or spot_at(db, a, s), spot_at(db, a, s + WINDOW)
        out.append({"asset": a, "start": s, "kalshi_up": k, "poly_up": pu, "spot_open": so, "spot_close": sc,
                    "move_pct": round(100 * (sc - so) / so, 3) if so and sc else None})
    return out


def spot_series(db, asset, since_t, step=5):
    return db.execute("""SELECT MIN(t), AVG(price) FROM spot WHERE asset=? AND t>=?
                         GROUP BY CAST(t / ? AS INTEGER) ORDER BY 1""", (asset, since_t, step)).fetchall()


def implied_series(db, asset, start):
    """Per-second implied P(up): Kalshi and the leader (Polymarket, or model fair value) for the live chart."""
    rows = db.execute("""SELECT t, direction, up_price, down_price FROM checks WHERE asset=? AND start=?
                         ORDER BY t""", (asset, start)).fetchall()
    out = {}
    for t, d, up, down in rows:
        o = out.setdefault(int(t), {"t": int(t)})
        if d == "A":                     # A: up = poly UP ask, down = kalshi NO ask
            if down is not None:
                o["kalshi_up"] = round(1 - down, 3)
            if up is not None:
                o["poly_up"] = up
        elif up is not None:             # B: up = kalshi YES ask
            o["kalshi_up_ask"] = up
    w = db.execute("SELECT kind, poly, strike, spot_open FROM windows WHERE asset=? AND start=?", (asset, start)).fetchone()
    if w and not w[1]:
        fair = leader_series(db, asset, start, "commodity", w[2], w[3])
        for t, fp in fair:
            o = out.get(int(t))
            if o is not None:
                o["fair_up"] = round(fp, 3)
    return list(out.values())
