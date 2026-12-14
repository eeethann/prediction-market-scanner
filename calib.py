#!/usr/bin/env python3
"""
Idea 1: is Kalshi's price a calibrated probability?  Sample every settled window at fixed seconds-left points, bucket
Kalshi's implied P(up), and compare the bucket's average price with how often it actually settled UP (a positive gap
means the bucket was underpriced).  The model fair value (spot vs strike, realised sigma) is scored on the same points.
Then the cheapest trade that follows from a longshot bias: buy the favourite (ask 85-95c, one trade per window, 1-3 min
before settlement) at the ask, pay the taker fee, hold.

Usage:  python calib.py [--asset BTC] [--db PATH] [--min-price 0.85]
"""

import argparse
import math
import os
import time

import analysis as A

SAMPLE_SECS = (60, 120, 180, 300, 450, 600, 750)
SECS_LABEL = {60: "30-120 s", 120: "2-5 min", 180: "2-5 min", 300: "2-5 min", 450: "5-10 min", 600: "5-10 min", 750: "10-15 min"}
SECS_ORDER = ("30-120 s", "2-5 min", "5-10 min", "10-15 min")
PRICE_EDGES = (0.05, 0.15, 0.30, 0.50, 0.70, 0.85, 0.95)
PRICE_LABELS = tuple(f"{int(100 * lo)}-{int(100 * hi)}c" for lo, hi in zip(PRICE_EDGES, PRICE_EDGES[1:]))
QUOTE_TOL = 20            # a sample point needs a Kalshi quote within this many seconds before it
FAV_SECS = (60, 180)      # favourite trade: first sample point with secs_left in this range
MIN_PRICE = 0.85
MAX_PRICE = 0.95
MODEL_EDGE = 0.02
BY_PRICE = ([0.85, 0.88, 0.91, 0.951], ["85-88c", "88-91c", "91-95c"])


def _price_label(p):
    for lo, hi, lab in zip(PRICE_EDGES, PRICE_EDGES[1:], PRICE_LABELS):
        if lo <= p < hi:
            return lab
    return None


def _samples(db, asset):
    """One record per (settled window, sample point) with Kalshi's book and the model probability at that moment."""
    outcomes = A._outcomes(db, asset)
    out = []
    for (a, start), (k_up, _, strike, spot_open) in sorted(outcomes.items()):
        km = A._kalshi_series(db, a, start)
        if len(km) < 2:
            continue
        sig = A.sigma_per_sec(db, a, before=start)     # frozen per window, no look-ahead
        ref = A._ref_series(db, a, start) if sig and (strike or spot_open) else []
        j = jr = 0
        for secs in sorted(SAMPLE_SECS, reverse=True):
            t = start + A.WINDOW - secs
            j = A._idx_at(km, t, j)
            kt, ya, na, _, _, ys, ns = km[j]
            if kt > t or t - kt > QUOTE_TOL:
                continue
            fair = None
            if ref:
                jr = A._idx_at(ref, t, jr)
                if abs(ref[jr][0] - t) <= QUOTE_TOL:
                    fair = A.fair_prob(ref[jr][1], strike or spot_open, secs, sig)
            out.append({"asset": a, "start": start, "t": t, "secs_left": secs, "p_up": A._mid(ya, na),
                        "yes_ask": ya, "no_ask": na, "yes_size": ys, "no_size": ns, "fair": fair, "kalshi_up": k_up})
    return out


def _calibration(samples):
    cells = {}
    for s in samples:
        lab = _price_label(s["p_up"])
        if lab is None:
            continue
        c = cells.setdefault((SECS_LABEL[s["secs_left"]], lab), {"n": 0, "price": 0.0, "wins": 0, "mn": 0, "model": 0.0})
        c["n"] += 1
        c["price"] += s["p_up"]
        c["wins"] += s["kalshi_up"]
        if s["fair"] is not None:
            c["mn"] += 1
            c["model"] += s["fair"]
    return _cells_to_rows(cells)


def _cells_to_rows(cells):
    rows = []
    for secs in SECS_ORDER:
        for lab in PRICE_LABELS:
            c = cells.get((secs, lab))
            if not c:
                continue
            avg, wr = c["price"] / c["n"], c["wins"] / c["n"]
            mavg = c["model"] / c["mn"] if c["mn"] else None
            rows.append({"secs": secs, "price": lab, "n": c["n"], "wins": c["wins"], "avg_price": round(avg, 4),
                         "win_rate": round(wr, 4), "gap": round(wr - avg, 4), "model_n": c["mn"],
                         "model_avg": None if mavg is None else round(mavg, 4),
                         "model_gap": None if mavg is None else round(wr - mavg, 4)})
    return rows


def _brier(samples):
    both = [s for s in samples if s["fair"] is not None]
    k = [(s["p_up"] - s["kalshi_up"]) ** 2 for s in both]
    m = [(s["fair"] - s["kalshi_up"]) ** 2 for s in both]
    allk = [(s["p_up"] - s["kalshi_up"]) ** 2 for s in samples]
    return {"n": len(both), "kalshi": round(sum(k) / len(k), 4) if k else None,
            "model": round(sum(m) / len(m), 4) if m else None,
            "n_all": len(samples), "kalshi_all": round(sum(allk) / len(allk), 4) if allk else None}


def _favourite(samples, min_price, min_size, need_model):
    trades, seen = [], set()
    for s in samples:
        key = (s["asset"], s["start"])
        if key in seen or not FAV_SECS[0] <= s["secs_left"] <= FAV_SECS[1]:
            continue
        for side, price, size, fair in (("YES", s["yes_ask"], s["yes_size"], s["fair"]),
                                        ("NO", s["no_ask"], s["no_size"], None if s["fair"] is None else 1 - s["fair"])):
            if price is None or not min_price <= price <= MAX_PRICE or (size or 0) < min_size:
                continue
            if need_model and (fair is None or fair - price < MODEL_EDGE):
                continue
            fee = A.kalshi_fee(price)
            win = (s["kalshi_up"] == 1) == (side == "YES")
            trades.append({"asset": s["asset"], "start": s["start"], "t": s["t"], "secs_left": s["secs_left"], "side": side,
                           "price": price, "size": size, "fee": fee, "cost": round(price + fee, 4),
                           "pnl": round((1 if win else 0) - price - fee, 4), "kalshi_up": s["kalshi_up"],
                           "fair": None if fair is None else round(fair, 4)})
            seen.add(key)
            break
    return trades


def _tally_list(trades, min_price):
    out = A._tally(trades)
    out.update(by_day=A.per_day(trades), oos=A.out_of_sample(trades, since=A.IDEAS_SINCE),
               need_for_t2=A.trades_for_t(trades), list=sorted(trades, key=lambda e: e["t"]), min_price=min_price)
    return out


def run(db, asset=None, min_price=MIN_PRICE, min_size=A.MIN_SIZE):
    samples = _samples(db, asset)
    fav = _favourite(samples, min_price, min_size, False)
    favm = _favourite(samples, min_price, min_size, True)
    return {"asset": asset or "ALL", "samples": len(samples), "windows": len({(s["asset"], s["start"]) for s in samples}),
            "calibration": _calibration(samples), "brier": _brier(samples),
            "favourite": _tally_list(fav, min_price), "favourite_model": _tally_list(favm, min_price),
            "favourite_by_price": A.buckets(fav, "price", *BY_PRICE), "since": A.IDEAS_SINCE}


def merge(parts):
    """Combine per-asset run() results into the ALL result without the database."""
    cells = {}
    for p in parts:
        for r in p["calibration"]:
            c = cells.setdefault((r["secs"], r["price"]), {"n": 0, "price": 0.0, "wins": 0, "mn": 0, "model": 0.0})
            c["n"] += r["n"]
            c["price"] += r["avg_price"] * r["n"]
            c["wins"] += r["wins"]
            if r["model_avg"] is not None:
                c["mn"] += r["model_n"]
                c["model"] += r["model_avg"] * r["model_n"]
    b = {"n": 0, "k": 0.0, "m": 0.0, "n_all": 0, "k_all": 0.0}
    for p in parts:
        br = p["brier"]
        if br["n"]:
            b["n"] += br["n"]
            b["k"] += br["kalshi"] * br["n"]
            b["m"] += br["model"] * br["n"]
        if br["n_all"]:
            b["n_all"] += br["n_all"]
            b["k_all"] += br["kalshi_all"] * br["n_all"]
    brier = {"n": b["n"], "kalshi": round(b["k"] / b["n"], 4) if b["n"] else None,
             "model": round(b["m"] / b["n"], 4) if b["n"] else None,
             "n_all": b["n_all"], "kalshi_all": round(b["k_all"] / b["n_all"], 4) if b["n_all"] else None}
    fav = sorted((e for p in parts for e in p["favourite"]["list"]), key=lambda e: e["t"])
    favm = sorted((e for p in parts for e in p["favourite_model"]["list"]), key=lambda e: e["t"])
    mp = parts[0]["favourite"]["min_price"] if parts else MIN_PRICE
    return {"asset": "ALL", "samples": sum(p["samples"] for p in parts), "windows": sum(p["windows"] for p in parts),
            "calibration": _cells_to_rows(cells), "brier": brier,
            "favourite": _tally_list(fav, mp), "favourite_model": _tally_list(favm, mp),
            "favourite_by_price": A.buckets(fav, "price", *BY_PRICE), "since": A.IDEAS_SINCE}


def _tline(label, T):
    if not T["trades"]:
        return f"  {label:34s} no trades"
    ts = T.get("t_stat")
    return (f"  {label:34s} n={T['trades']:4d} wins={T['wins']:4d}  P&L ${T['pnl']:+7.2f} on ${T['cost']:7.2f}  "
            f"ROI {T['roi']:+7.2f}%  per trade {T['per_trade']:+.4f}  t={'n/a' if ts is None else f'{ts:+.2f}'}")


def print_section(res):
    print(f"\n--- CALIBRATION: Kalshi's implied P(up) vs how often the window settled UP, {res['samples']} sample points in "
          f"{res['windows']} settled windows (gap > 0: bucket underpriced) ---")
    print(f"  {'time left':10s} {'price':8s} {'n':>5s} {'avg':>6s} {'won':>6s} {'gap':>7s}   {'model':>6s} {'m.gap':>7s}")
    for r in res["calibration"]:
        m = "   n/a" if r["model_avg"] is None else f"{r['model_avg']:6.3f}"
        mg = "    n/a" if r["model_gap"] is None else f"{r['model_gap']:+7.3f}"
        print(f"  {r['secs']:10s} {r['price']:8s} {r['n']:5d} {r['avg_price']:6.3f} {r['win_rate']:6.3f} {r['gap']:+7.3f}   {m} {mg}")
    b = res["brier"]
    print(f"  Brier score (lower is better): Kalshi {b['kalshi_all']} on {b['n_all']} points"
          + (f"; on the {b['n']} points with a model price: Kalshi {b['kalshi']} vs model {b['model']}" if b["n"] else "; no model prices"))
    F, FM = res["favourite"], res["favourite_model"]
    print(f"\n--- FAVOURITE (taker): buy the side asking {F['min_price']:.2f}-{MAX_PRICE:.2f} with size, {FAV_SECS[0]}-{FAV_SECS[1]} s "
          f"before settlement, pay the taker fee, hold; one per window ---")
    print(_tline("all trades", F))
    if F["trades"]:
        print(_tline(f"  out of sample since {res['since']}", F["oos"]))
        print(f"  mean per contract {F['per_trade']:+.4f} +/- {'n/a' if F['ci95'] is None else format(F['ci95'], '.4f')} (95%)   trades needed for t=2 at this mean: "
              f"{F['need_for_t2'] if F['need_for_t2'] else 'n/a'}")
        print("  by day: " + "  ".join(f"{d['day'][5:]} n={d['trades']} ${d['pnl']:+.2f}" for d in F["by_day"]))
        print("  by ask: " + "  ".join(f"{r['label']} n={r['trades']} ${r['pnl']:+.2f}" for r in res["favourite_by_price"] if r["trades"]))
    print(_tline(f"model agrees (fair >= ask + {MODEL_EDGE:.2f})", FM))
    if FM["trades"]:
        print(_tline(f"  out of sample since {res['since']}", FM["oos"]))
    for e in F["list"][-4:]:
        print(f"    {e['asset']} {time.strftime('%m-%d %H:%M', time.gmtime(e['t']))}Z {e['side']} @ {e['price']:.2f} "
              f"({e['size']:.0f} showing, {e['secs_left']} s left"
              + (f", model {e['fair']:.2f}" if e["fair"] is not None else "") + f")  settled {'UP' if e['kalshi_up'] else 'DOWN'}  {e['pnl']:+.3f}")


if __name__ == "__main__":
    here = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=os.environ.get("BTC_SCANNER_DB", os.path.join(here, "btc_scanner.db")))
    ap.add_argument("--asset", default=None, help="one asset, or every asset then combined")
    ap.add_argument("--min-price", type=float, default=MIN_PRICE)
    args = ap.parse_args()
    db = A.connect(args.db)
    if args.asset:
        print(f"##### {args.asset}")
        print_section(run(db, args.asset, args.min_price))
    else:
        parts = []
        for a in A.assets_present(db):
            r = run(db, a, args.min_price)
            A.clear_cache()
            print(f"\n##### {a}")
            print_section(r)
            parts.append(r)
        if len(parts) > 1:
            print("\n##### ALL ASSETS")
            print_section(merge(parts))
