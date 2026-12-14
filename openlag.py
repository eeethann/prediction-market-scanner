#!/usr/bin/env python3
"""
Idea: stale Kalshi books at window open.  The strike is fixed at the start, Kalshi lists the market about half a
second later with a thin book near 50/50, and spot keeps moving.  In the first 60 s, does Kalshi's price lag the
direction spot has already moved relative to the strike, and is that direction informative about the outcome?

  _samples   each settled window at 5/10/15/20/30/45/60 s after the open: spot vs strike (bps), the favoured side,
             Kalshi's mid / favoured ask / size, Polymarket P(up) for crypto, the outcome; plus per-window timing
             (first Kalshi quote, first Kalshi reprice >= 5c off 0.50, first spot move >= 2 bps)
  run        timing medians, a table of favoured-side win rate vs Kalshi's price by seconds x distance, a taker test
             (buy the favoured side at the ask) and a maker test (rest one tick inside the bid, cancel if spot crosses
             back through the strike, fill via analysis.maker_fill), both held to settlement

Usage:  python openlag.py [--asset BTC] [--db PATH] [--min-dist 2.0] [--max-price 0.60]
"""

import argparse
import os
import statistics
import time

import analysis as A

SECS = (5, 10, 15, 20, 30, 45, 60)
SECS_BUCKETS = ([0, 10, 20, 30, 61], ["0-10 s", "10-20 s", "20-30 s", "30-60 s"])
DIST_BUCKETS = ([0, 1, 2, 5, 1e9], ["0-1 bps", "1-2 bps", "2-5 bps", "5+ bps"])
PRICE_BUCKETS = ([0.05, 0.45, 0.52, 0.61], ["<45c", "45-52c", "52-60c"])
SPOT_TOL = 3.0
QUOTE_TOL = 5.0
REPRICE = 0.05
SPOT_MOVE_BPS = 2.0
MAKER_HORIZON = 30


def _label(v, edges, labels):
    for lo, hi, lab in zip(edges, edges[1:], labels):
        if lo <= v < hi:
            return lab
    return None


def _near(series, t, j, tol):
    """(row, j) for the last row at or before t if it is within tol seconds, else (None, j)."""
    if not series or series[0][0] > t:
        return None, j
    j = A._idx_at(series, t, j)
    return (series[j] if t - series[j][0] <= tol else None), j


def _samples(db, asset):
    outcomes, kinds = A._outcomes(db, asset), A.asset_kinds(db)
    samples, timing = [], []
    for (a, start), (k_up, p_up, strike, spot_open) in sorted(outcomes.items()):
        K = strike or spot_open
        if not K:
            continue
        km = A._kalshi_series(db, a, start)
        ref = A._ref_series(db, a, start)
        if not km or len(ref) < 2:
            continue
        ld = A.leader_series(db, a, start, kinds.get(a, "crypto"), strike, spot_open) if kinds.get(a, "crypto") == "crypto" else []
        reprice = next((r[0] - start for r in km if abs(A._mid(r[1], r[2]) - 0.5) >= REPRICE), None)
        spot_move = next((r[0] - start for r in ref if abs(1e4 * (r[1] - K) / K) >= SPOT_MOVE_BPS), None)
        timing.append({"asset": a, "start": start, "first_quote": round(km[0][0] - start, 2),
                       "first_reprice": None if reprice is None else round(reprice, 1),
                       "first_spot_move": None if spot_move is None else round(spot_move, 1)})
        jr = jk = jl = 0
        for secs in SECS:
            t = start + secs
            r, jr = _near(ref, t, jr, SPOT_TOL)
            if r is None or not r[1]:
                continue
            dist = 1e4 * (r[1] - K) / K
            if dist == 0:
                continue
            side = "YES" if dist > 0 else "NO"
            s = {"asset": a, "start": start, "t": t, "secs": secs, "spot": r[1], "strike": K, "dist_bps": round(dist, 2),
                 "side": side, "kalshi_up": k_up, "win": (k_up == 1) == (side == "YES"),
                 "k_mid": None, "k_fav": None, "ask": None, "size": None, "bid": None, "p_fav": None}
            q, jk = _near(km, t, jk, QUOTE_TOL)
            if q is not None and q[1] is not None and q[2] is not None:
                mid = A._mid(q[1], q[2])
                s.update(k_mid=round(mid, 3), k_fav=round(mid if side == "YES" else 1 - mid, 3),
                         ask=q[1] if side == "YES" else q[2], size=q[5] if side == "YES" else q[6],
                         bid=q[3] if side == "YES" else q[4])
            if ld:
                l, jl = _near(ld, t, jl, QUOTE_TOL)
                if l is not None:
                    s["p_fav"] = round(l[1] if side == "YES" else 1 - l[1], 3)
            samples.append(s)
    return samples, timing


# ---------- aggregation ----------

def _cells(samples):
    cells = {}
    for s in samples:
        if s["k_fav"] is None:
            continue
        key = (_label(s["secs"], *SECS_BUCKETS), _label(abs(s["dist_bps"]), *DIST_BUCKETS))
        c = cells.setdefault(key, {"n": 0, "wins": 0, "k_sum": 0.0, "n_p": 0, "p_sum": 0.0})
        c["n"] += 1
        c["wins"] += s["win"]
        c["k_sum"] += s["k_fav"]
        if s["p_fav"] is not None:
            c["n_p"] += 1
            c["p_sum"] += s["p_fav"]
    return cells


def _rows(cells):
    rows = []
    for sb in SECS_BUCKETS[1]:
        for dbk in DIST_BUCKETS[1]:
            c = cells.get((sb, dbk))
            if not c or not c["n"]:
                continue
            wr, kp = c["wins"] / c["n"], c["k_sum"] / c["n"]
            rows.append({"secs": sb, "dist": dbk, "n": c["n"], "wins": c["wins"], "win_rate": round(wr, 4),
                         "kalshi_p": round(kp, 4), "gap": round(wr - kp, 4),
                         "poly_p": round(c["p_sum"] / c["n_p"], 4) if c["n_p"] else None, "n_p": c["n_p"],
                         "k_sum": round(c["k_sum"], 4), "p_sum": round(c["p_sum"], 4)})
    return rows


def _timing(timing):
    def med(key):
        xs = [t[key] for t in timing if t[key] is not None]
        return round(statistics.median(xs), 2) if xs else None
    both = [t for t in timing if t["first_reprice"] is not None and t["first_spot_move"] is not None]
    return {"windows": len(timing), "first_quote": med("first_quote"), "first_reprice": med("first_reprice"),
            "first_spot_move": med("first_spot_move"),
            "repriced": sum(t["first_reprice"] is not None for t in timing),
            "spot_moved": sum(t["first_spot_move"] is not None for t in timing),
            "spot_first_n": len(both), "spot_first": sum(t["first_spot_move"] < t["first_reprice"] for t in both),
            "spot_first_pct": round(100 * sum(t["first_spot_move"] < t["first_reprice"] for t in both) / len(both), 1) if both else None}


def _finish(trades, **extra):
    out = A._tally(trades)
    out.update(by_day=A.per_day(trades), oos=A.out_of_sample(trades, since=A.IDEAS_SINCE),
               need_for_t2=A.trades_for_t(trades),
               buckets={"dist": A.buckets(trades, "abs_dist", DIST_BUCKETS[0], DIST_BUCKETS[1]),
                        "price": A.buckets(trades, "price", PRICE_BUCKETS[0], PRICE_BUCKETS[1])},
               list=sorted(trades, key=lambda e: e["t"]), **extra)
    return out


def _signals(samples, min_dist, max_price, min_size):
    """First sample per window with |dist| >= min_dist and a usable favoured-side ask."""
    seen = set()
    for s in samples:
        key = (s["asset"], s["start"])
        if key in seen or abs(s["dist_bps"]) < min_dist or s["ask"] is None:
            continue
        if s["ask"] > max_price or (s["size"] or 0) < min_size or not A.PRICE_BAND[0] <= s["ask"] <= A.PRICE_BAND[1]:
            continue
        seen.add(key)
        yield s


def _base(s, **kw):
    return {"asset": s["asset"], "start": s["start"], "t": s["t"], "secs": s["secs"], "side": s["side"],
            "dist_bps": s["dist_bps"], "abs_dist": abs(s["dist_bps"]), "kalshi_up": s["kalshi_up"], **kw}


def _taker(samples, min_dist, max_price, min_size):
    trades = []
    for s in _signals(samples, min_dist, max_price, min_size):
        fee = A.kalshi_fee(s["ask"])
        trades.append(_base(s, price=s["ask"], size=s["size"], fee=fee, cost=round(s["ask"] + fee, 4),
                            pnl=round((1 if s["win"] else 0) - s["ask"] - fee, 4)))
    return _finish(trades, min_dist=min_dist, max_price=max_price)


def _maker(db, samples, min_dist, max_price, min_size, horizon=MAKER_HORIZON):
    trades, orders, cancelled = [], 0, 0
    for s in _signals(samples, min_dist, max_price, min_size):
        ask = s["ask"]
        bid = round(min((s["bid"] if s["bid"] is not None else ask - 0.01) + 0.01, ask - 0.01), 2)
        if not A.PRICE_BAND[0] <= bid <= A.PRICE_BAND[1]:
            continue
        orders += 1
        placed = s["t"] + A.LATENCY
        K, up = s["strike"], s["side"] == "YES"
        cancel_t = next((t for t, p in A._ref_series(db, s["asset"], s["start"])
                         if t >= placed and ((p < K) if up else (p > K))), None)
        fill = A.maker_fill(db, s["asset"], s["start"], s["side"], bid, placed, horizon, A.MAKER["skip_first"], cancel_t)
        if fill is None:
            cancelled += cancel_t is not None
            continue
        fee = A.maker_fee(bid)
        trades.append(_base(s, price=bid, bid=bid, ask_then=ask, fill_secs=int(fill[0] - int(placed)), qty_through=fill[1],
                            fee=fee, cost=round(bid + fee, 4), pnl=round((1 if s["win"] else 0) - bid - fee, 4),
                            cancelled_at=None if cancel_t is None else round(cancel_t - placed, 1)))
    out = _finish(trades, min_dist=min_dist, max_price=max_price, horizon=horizon)
    out.update(orders=orders, fills=len(trades), cancelled=cancelled,
               fill_rate=round(100 * len(trades) / orders, 1) if orders else None)
    return out


def run(db, asset=None, min_dist=2.0, max_price=0.60, min_size=A.MIN_SIZE):
    samples, timing = _samples(db, asset)
    return {"asset": asset or "ALL", "samples": len(samples), "windows": len(timing),
            "with_kalshi": sum(s["k_fav"] is not None for s in samples),
            "timing": _timing(timing), "table": _rows(_cells(samples)),
            "taker": _taker(samples, min_dist, max_price, min_size),
            "maker": _maker(db, samples, min_dist, max_price, min_size), "since": A.IDEAS_SINCE}


def merge(parts):
    """Combine per-asset results into ALL without the database."""
    cells = {}
    for p in parts:
        for r in p["table"]:
            c = cells.setdefault((r["secs"], r["dist"]), {"n": 0, "wins": 0, "k_sum": 0.0, "n_p": 0, "p_sum": 0.0})
            c["n"] += r["n"]
            c["wins"] += r["wins"]
            c["k_sum"] += r["k_sum"]
            c["n_p"] += r["n_p"]
            c["p_sum"] += r["p_sum"]
    T = [p["timing"] for p in parts]
    nw = sum(t["windows"] for t in T)

    def wmed(key):
        pairs = [(t[key], t["windows"]) for t in T if t[key] is not None and t["windows"]]
        return round(sum(v * w for v, w in pairs) / sum(w for _, w in pairs), 2) if pairs else None
    sf, sfn = sum(t["spot_first"] for t in T), sum(t["spot_first_n"] for t in T)
    timing = {"windows": nw, "first_quote": wmed("first_quote"), "first_reprice": wmed("first_reprice"),
              "first_spot_move": wmed("first_spot_move"), "repriced": sum(t["repriced"] for t in T),
              "spot_moved": sum(t["spot_moved"] for t in T), "spot_first_n": sfn, "spot_first": sf,
              "spot_first_pct": round(100 * sf / sfn, 1) if sfn else None,
              "note": "ALL: medians are window-weighted means of per-asset medians"}
    tk = [e for p in parts for e in p["taker"]["list"]]
    mk = [e for p in parts for e in p["maker"]["list"]]
    p0 = parts[0] if parts else {"taker": {"min_dist": 2.0, "max_price": 0.60}, "maker": {"horizon": MAKER_HORIZON}}
    maker = _finish(mk, min_dist=p0["taker"]["min_dist"], max_price=p0["taker"]["max_price"], horizon=p0["maker"]["horizon"])
    orders = sum(p["maker"]["orders"] for p in parts)
    maker.update(orders=orders, fills=len(mk), cancelled=sum(p["maker"]["cancelled"] for p in parts),
                 fill_rate=round(100 * len(mk) / orders, 1) if orders else None)
    return {"asset": "ALL", "samples": sum(p["samples"] for p in parts), "windows": nw,
            "with_kalshi": sum(p["with_kalshi"] for p in parts), "timing": timing, "table": _rows(cells),
            "taker": _finish(tk, min_dist=p0["taker"]["min_dist"], max_price=p0["taker"]["max_price"]),
            "maker": maker, "since": A.IDEAS_SINCE}


# ---------- text ----------

def _ts(v):
    return "n/a" if v is None else f"{v:+.2f}"


def _tline(label, T):
    if not T["trades"]:
        return f"  {label:34s} no trades"
    return (f"  {label:34s} n={T['trades']:4d} wins={T['wins']:4d}  P&L ${T['pnl']:+7.2f} on ${T['cost']:7.2f}  "
            f"ROI {T['roi']:+7.2f}%  per trade {T['per_trade']:+.4f}  t={_ts(T.get('t_stat'))}")


def _detail(T):
    if not T["trades"]:
        return
    print(_tline(f"  out of sample since {A.IDEAS_SINCE}", T["oos"]) + f"  need {T['oos']['need_for_t2'] or 'n/a'}")
    print("  by day: " + "  ".join(f"{d['day'][5:]} n={d['trades']} ${d['pnl']:+.2f}" for d in T["by_day"]))
    for title, rows in (("by |spot - strike|", T["buckets"]["dist"]), ("by price", T["buckets"]["price"])):
        print(f"    {title}: " + "; ".join(f"{r['label']} n={r['trades']} ${r['pnl']:+.2f} t={_ts(r['t_stat'])}"
                                            for r in rows if r["trades"]))


def print_section(res):
    T = res["timing"]
    print(f"\n--- WINDOW OPEN: {res['windows']} settled windows, {res['samples']} sample points ({res['with_kalshi']} with a Kalshi quote) ---")
    print(f"  median seconds after the open: first Kalshi quote {T['first_quote']}   first Kalshi reprice (>= {REPRICE:.2f} off 0.50) "
          f"{T['first_reprice']} ({T['repriced']} windows)   first spot move >= {SPOT_MOVE_BPS:g} bps {T['first_spot_move']} ({T['spot_moved']} windows)")
    print(f"  spot moved {SPOT_MOVE_BPS:g} bps before Kalshi repriced: {T['spot_first']} of {T['spot_first_n']} ({T['spot_first_pct']}%)"
          + (f"   note: {T['note']}" if T.get("note") else ""))
    print(f"  favoured side (spot vs strike) win rate vs Kalshi's price for that side (gap > 0: Kalshi underprices the favoured side)")
    print(f"  {'secs':8s} {'|dist|':8s} {'n':>5s} {'won':>6s} {'kalshi':>7s} {'gap':>7s} {'poly':>7s}")
    for r in res["table"]:
        pp = "    n/a" if r["poly_p"] is None else f"{r['poly_p']:7.3f}"
        print(f"  {r['secs']:8s} {r['dist']:8s} {r['n']:5d} {r['win_rate']:6.3f} {r['kalshi_p']:7.3f} {r['gap']:+7.3f} {pp}")
    tk, mk = res["taker"], res["maker"]
    print(f"\n--- OPEN TAKER: first sample with |spot - strike| >= {tk['min_dist']:g} bps, buy the favoured side at the ask "
          f"(<= {tk['max_price']:.2f}, size >= {A.MIN_SIZE}), taker fee, hold ---")
    print(_tline("taker, hold", tk))
    _detail(tk)
    print(f"\n--- OPEN MAKER: same signal, rest 1c inside the favoured side's bid for {mk['horizon']} s, cancel if spot crosses back "
          f"through the strike, fill only if traded through, hold ---")
    print(f"  orders {mk['orders']}   filled {mk['fills']} ({mk['fill_rate']}%)   cancelled (spot crossed back) {mk['cancelled']}")
    print(_tline("maker, hold", mk))
    _detail(mk)
    for e in mk["list"][-4:]:
        print(f"    {e['asset']} {time.strftime('%m-%d %H:%M', time.gmtime(e['t']))}Z +{e['secs']}s spot {e['dist_bps']:+.1f} bps"
              f" -> {e['side']} bid {e['bid']:.2f} (ask {e['ask_then']:.2f}) filled after {e['fill_secs']}s"
              f"  settled {'UP' if e['kalshi_up'] else 'DOWN'}  {e['pnl']:+.3f}")


if __name__ == "__main__":
    HERE = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=os.environ.get("BTC_SCANNER_DB", os.path.join(HERE, "btc_scanner.db")))
    ap.add_argument("--asset", default=None, help="one asset, or every asset then ALL (merged)")
    ap.add_argument("--min-dist", type=float, default=2.0, help="bps spot must be from the strike to trade")
    ap.add_argument("--max-price", type=float, default=0.60, help="highest favoured-side ask to pay")
    args = ap.parse_args()
    db = A.connect(args.db)
    if args.asset:
        t0 = time.time()
        print(f"##### {args.asset}")
        print_section(run(db, args.asset, args.min_dist, args.max_price))
        print(f"({time.time() - t0:.0f} s)")
    else:
        parts = []
        for a in A.assets_present(db):
            t0 = time.time()
            r = run(db, a, args.min_dist, args.max_price)
            A.clear_cache()
            print(f"\n##### {a}  ({time.time() - t0:.0f} s)")
            print_section(r)
            parts.append(r)
        if len(parts) > 1:
            print("\n##### ALL ASSETS")
            print_section(merge(parts))
