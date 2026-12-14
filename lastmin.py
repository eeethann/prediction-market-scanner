#!/usr/bin/env python3
"""
Idea: the LAST-MINUTE FAVOURITE, with the settlement rule on our side.

Kalshi settles the crypto windows on a 60-second AVERAGE of the CF Benchmarks index over the final minute, so with
20 s left two thirds of the settlement value is already fixed and the outcome is nearer certain than the spot price
alone says.  Prices cap at 99c, the taker fee rounds up to a whole cent, and every other analysis here skips the
last 30 s, so this one deliberately samples the final minute: the running settlement estimate (final-minute average
so far, projected forward with the current price) versus the strike, Kalshi's ask on the favoured side, and whether
it won.  Commodities (Pyth 1-minute close) use the point price instead of a running average.

Usage:  python lastmin.py [--asset BTC] [--db PATH] [--min-size 20] [--min-price 0.90] [--min-dist 2]
"""

import argparse
import os
import statistics
import time

import analysis as A

SAMPLE_SECS = (55, 45, 35, 25, 15, 8)
SECS_LABEL = {55: "45-60 s", 45: "45-60 s", 35: "25-45 s", 25: "25-45 s", 15: "8-25 s", 8: "8-25 s"}
SECS_ORDER = ("45-60 s", "25-45 s", "8-25 s")
ASK_EDGES = ([0.90, 0.95, 0.97, 0.99, 1.0], ["90-94c", "95-96c", "97-98c", "99c+"])
DIST_EDGES = ([0, 1, 2, 5, 10, 1e9], ["0-1 bps", "1-2 bps", "2-5 bps", "5-10 bps", "10+ bps"])
QUOTE_TOL = 10          # Kalshi book row must be within this many seconds before the sample point
LAST_FROM = 780         # read the raw Kalshi book rows from this many seconds into the window (one-sided books included)
REF_TOL = 10            # reference price must be within this many seconds of the sample point
FINAL = 60              # settlement averaging period (crypto), seconds


def _label(v, edges, labels):
    for lo, hi, lab in zip(edges, edges[1:], labels):
        if lo <= v < hi:
            return lab
    return None


def _last_book(db, asset, start):
    """Raw Kalshi book rows for the end of the window.  Unlike analysis._kalshi_series this keeps one-sided books:
    near settlement the favoured side often has NO ask at all, which is itself the finding."""
    return db.execute("""SELECT t, yes_ask, no_ask, yes_ask_size, no_ask_size FROM ticks
                         WHERE asset=? AND start=? AND venue='kalshi' AND t >= ? ORDER BY t""",
                      (asset, start, start + LAST_FROM)).fetchall()


def _samples(db, asset):
    """One record per (settled window, sample point) in the final minute, plus the proxy-agreement count."""
    outcomes, kinds = A._outcomes(db, asset), A.asset_kinds(db)
    out, proxy = [], {"n": 0, "agree": 0}
    for (a, start), (k_up, _, strike, spot_open) in sorted(outcomes.items()):
        k = strike or spot_open
        if not k:
            continue
        km = _last_book(db, a, start)
        ref = A._ref_series(db, a, start)
        if not km or not ref:
            continue
        crypto = kinds.get(a, "crypto") == "crypto"
        t_avg = start + A.WINDOW - FINAL
        final = [p for t, p in ref if t >= t_avg]
        if crypto and final:
            proxy["n"] += 1
            proxy["agree"] += (statistics.mean(final) > k) == (k_up == 1)
        j = jr = 0
        for secs in SAMPLE_SECS:
            t = start + A.WINDOW - secs
            jr = A._idx_at(ref, t, jr)
            rt, spot = ref[jr]
            if rt > t or t - rt > REF_TOL:
                continue
            if crypto:
                so_far = [p for rt2, p in ref[:jr + 1] if rt2 >= t_avg] or [spot]
                elapsed = FINAL - secs
                projected = (statistics.mean(so_far) * elapsed + spot * secs) / FINAL
            else:
                elapsed, projected = 0, spot
            dist = 1e4 * (projected - k) / k
            side = "YES" if projected > k else "NO"
            j = A._idx_at(km, t, j)
            kt, ya, na, ys, ns = km[j]
            if kt > t or t - kt > QUOTE_TOL:
                continue
            ask, size = (ya, ys) if side == "YES" else (na, ns)
            out.append({"asset": a, "start": start, "t": t, "secs_left": secs, "side": side, "ask": ask, "size": size,
                        "p_up": round(A._mid(ya, na), 3) if ya is not None and na is not None else None,
                        "no_ask": ask is None, "dist_bps": round(dist, 2), "adist": round(abs(dist), 2),
                        "locked": round(elapsed / FINAL, 2), "kalshi_up": k_up,
                        "won": int((k_up == 1) == (side == "YES"))})
    return out, proxy


def _cells(samples):
    ask_c, dist_c = {}, {}
    for s in samples:
        sl = SECS_LABEL[s["secs_left"]]
        if s["ask"] is not None:
            al = _label(s["ask"], *ASK_EDGES)
            if al:
                c = ask_c.setdefault((sl, al), {"n": 0, "wins": 0, "ask_sum": 0.0})
                c["n"] += 1
                c["wins"] += s["won"]
                c["ask_sum"] += s["ask"]
        dl = _label(s["adist"], *DIST_EDGES)
        c = dist_c.setdefault((dl, sl), {"n": 0, "wins": 0, "ask_sum": 0.0, "n_ask": 0})
        c["n"] += 1
        c["wins"] += s["won"]
        if s["ask"] is not None:
            c["n_ask"] += 1
            c["ask_sum"] += s["ask"]
    return ask_c, dist_c


def _rows(ask_c, dist_c):
    by_ask = []
    for sl in SECS_ORDER:
        for al in ASK_EDGES[1]:
            c = ask_c.get((sl, al))
            if c:
                by_ask.append({"secs": sl, "ask": al, "n": c["n"], "wins": c["wins"], "ask_sum": round(c["ask_sum"], 4),
                               "avg_ask": round(c["ask_sum"] / c["n"], 4), "win_rate": round(c["wins"] / c["n"], 4),
                               "gap": round(c["wins"] / c["n"] - c["ask_sum"] / c["n"], 4)})
    by_dist = []
    for dl in DIST_EDGES[1]:
        for sl in SECS_ORDER:
            c = dist_c.get((dl, sl))
            if c:
                by_dist.append({"dist": dl, "secs": sl, "n": c["n"], "wins": c["wins"], "n_ask": c["n_ask"],
                                "no_ask_pct": round(100 * (1 - c["n_ask"] / c["n"]), 1),
                                "ask_sum": round(c["ask_sum"], 4), "win_rate": round(c["wins"] / c["n"], 4),
                                "mean_ask": round(c["ask_sum"] / c["n_ask"], 4) if c["n_ask"] else None})
    return by_ask, by_dist


def _favourite(samples, min_size, min_price, max_price, min_dist):
    trades, seen = [], set()
    for s in samples:                       # samples are in time order inside each window
        key = (s["asset"], s["start"])
        if key in seen or s["ask"] is None or not min_price <= s["ask"] <= max_price:
            continue
        if (s["size"] or 0) < min_size or s["adist"] < min_dist:
            continue
        seen.add(key)
        fee = A.kalshi_fee(s["ask"])
        trades.append({"asset": s["asset"], "start": s["start"], "t": s["t"], "secs_left": s["secs_left"],
                       "side": s["side"], "price": s["ask"], "size": s["size"], "dist_bps": s["dist_bps"],
                       "adist": s["adist"], "locked": s["locked"], "fee": fee, "cost": round(s["ask"] + fee, 4),
                       "pnl": round(s["won"] - s["ask"] - fee, 4), "kalshi_up": s["kalshi_up"]})
    return trades


def _tally_list(trades, params, with_list=True):
    out = A._tally(trades)
    sizes = sorted(t["size"] for t in trades)
    out.update(by_day=A.per_day(trades), oos=A.out_of_sample(trades, since=A.IDEAS_SINCE),
               need_for_t2=A.trades_for_t(trades), params=params,
               buckets={"price": A.buckets(trades, "price", *ASK_EDGES),
                        "secs_left": A.buckets(trades, "secs_left", [8, 25, 45, 61], ["8-25 s", "25-45 s", "45-60 s"]),
                        "dist": A.buckets(trades, "adist", *DIST_EDGES)},
               size_available={"mean": round(statistics.mean(sizes), 1) if sizes else None,
                               "median": statistics.median(sizes) if sizes else None,
                               "p25": sizes[len(sizes) // 4] if sizes else None})
    out["list" if with_list else "_list"] = sorted(trades, key=lambda e: e["t"])
    return out


def run(db, asset=None, min_size=20, min_price=0.90, max_price=0.98, min_dist=2.0):
    params = dict(min_size=min_size, min_price=min_price, max_price=max_price, min_dist=min_dist, since=A.IDEAS_SINCE)
    samples, proxy = _samples(db, asset)
    ask_c, dist_c = _cells(samples)
    by_ask, by_dist = _rows(ask_c, dist_c)
    fav = _favourite(samples, min_size, min_price, max_price, min_dist)
    fav100 = _favourite(samples, 100, min_price, max_price, min_dist)
    return {"asset": asset or "ALL", "samples": len(samples), "windows": len({(s["asset"], s["start"]) for s in samples}),
            "proxy": proxy, "proxy_agree_pct": round(100 * proxy["agree"] / proxy["n"], 2) if proxy["n"] else None,
            "calibration": {"by_ask": by_ask, "by_dist": by_dist},
            "favourite": _tally_list(fav, params),
            "favourite_100": _tally_list(fav100, {**params, "min_size": 100}, with_list=False),
            "params": params, "since": A.IDEAS_SINCE}


def merge(parts):
    """Combine per-asset run() results into ALL without the database (cells are re-summed from their counts)."""
    ask_c, dist_c = {}, {}
    for p in parts:
        for r in p["calibration"]["by_ask"]:
            c = ask_c.setdefault((r["secs"], r["ask"]), {"n": 0, "wins": 0, "ask_sum": 0.0})
            c["n"] += r["n"]
            c["wins"] += r["wins"]
            c["ask_sum"] += r["ask_sum"]
        for r in p["calibration"]["by_dist"]:
            c = dist_c.setdefault((r["dist"], r["secs"]), {"n": 0, "wins": 0, "ask_sum": 0.0, "n_ask": 0})
            c["n"] += r["n"]
            c["wins"] += r["wins"]
            c["ask_sum"] += r["ask_sum"]
            c["n_ask"] += r["n_ask"]
    by_ask, by_dist = _rows(ask_c, dist_c)
    proxy = {"n": sum(p["proxy"]["n"] for p in parts), "agree": sum(p["proxy"]["agree"] for p in parts)}
    fav = [e for p in parts for e in p["favourite"]["list"]]
    fav100 = [e for p in parts for e in p["favourite_100"].get("_list", [])]
    params = parts[0]["params"] if parts else {}
    return {"asset": "ALL", "samples": sum(p["samples"] for p in parts), "windows": sum(p["windows"] for p in parts),
            "proxy": proxy, "proxy_agree_pct": round(100 * proxy["agree"] / proxy["n"], 2) if proxy["n"] else None,
            "calibration": {"by_ask": by_ask, "by_dist": by_dist},
            "favourite": _tally_list(fav, params),
            "favourite_100": _tally_list(fav100, {**params, "min_size": 100}, with_list=False),
            "params": params, "since": A.IDEAS_SINCE}


def _tline(label, T):
    if not T["trades"]:
        return f"  {label:36s} no trades"
    ts = T.get("t_stat")
    return (f"  {label:36s} n={T['trades']:4d} wins={T['wins']:4d}  P&L ${T['pnl']:+7.2f} on ${T['cost']:7.2f}  "
            f"ROI {T['roi']:+6.2f}%  per trade {T['per_trade']:+.4f}  t={'n/a' if ts is None else f'{ts:+.2f}'}")


def print_section(res):
    P = res["params"]
    print(f"\n--- LAST-MINUTE FAVOURITE: running settlement estimate vs strike in the final minute, {res['samples']} sample points "
          f"in {res['windows']} settled windows ---")
    if res["proxy"]["n"]:
        print(f"  proxy check: our Coinbase final-minute average agreed with Kalshi's settlement in {res['proxy']['agree']} of "
              f"{res['proxy']['n']} crypto windows ({res['proxy_agree_pct']}%)")
    print(f"  {'time left':9s} {'ask':7s} {'n':>5s} {'avg ask':>8s} {'won':>6s} {'gap':>7s}     (favoured side, gap > 0: ask too cheap)")
    for r in res["calibration"]["by_ask"]:
        print(f"  {r['secs']:9s} {r['ask']:7s} {r['n']:5d} {r['avg_ask']:8.4f} {r['win_rate']:6.3f} {r['gap']:+7.3f}")
    print(f"  {'|distance|':10s} {'time left':9s} {'n':>5s} {'won':>6s} {'mean ask':>9s} {'no ask':>7s}   (favoured side by projected distance from the strike)")
    for r in res["calibration"]["by_dist"]:
        ma = "     n/a" if r["mean_ask"] is None else f"{r['mean_ask']:8.4f}"
        print(f"  {r['dist']:10s} {r['secs']:9s} {r['n']:5d} {r['win_rate']:6.3f} {ma} {r['no_ask_pct']:6.1f}%")
    F, F100 = res["favourite"], res["favourite_100"]
    print(f"\n  taker: first point in the last minute where the favoured side asks {P['min_price']:.2f}-{P['max_price']:.2f} with "
          f">= {P['min_size']} showing and |distance| >= {P['min_dist']} bps; pay the taker fee; hold; one per window")
    print(_tline(f"size >= {P['min_size']}", F))
    if F["trades"]:
        print(_tline(f"  out of sample since {res['since']}", F["oos"]))
        print(f"  mean per contract {F['per_trade']:+.4f} +/- {'n/a' if F['ci95'] is None else format(F['ci95'], '.4f')}   trades for t=2 at this mean: {F['need_for_t2'] or 'n/a'}"
              f"   size at the ask: mean {F['size_available']['mean']}, median {F['size_available']['median']}, p25 {F['size_available']['p25']}")
        print("  by day:  " + "  ".join(f"{d['day'][5:]} n={d['trades']} ${d['pnl']:+.2f}" for d in F["by_day"]))
        for title, rows in (("by ask", F["buckets"]["price"]), ("by time left", F["buckets"]["secs_left"]), ("by |distance|", F["buckets"]["dist"])):
            print(f"  {title:14s}" + "  ".join(f"{r['label']} n={r['trades']} w={r['wins']} ${r['pnl']:+.2f}" for r in rows if r["trades"]))
    print(_tline("size >= 100", F100))
    if F100["trades"]:
        print(f"  by day:  " + "  ".join(f"{d['day'][5:]} n={d['trades']} ${d['pnl']:+.2f}" for d in F100["by_day"]))
    for e in F["list"][-4:]:
        print(f"    {e['asset']} {time.strftime('%m-%d %H:%M', time.gmtime(e['t']))}Z {e['secs_left']:2d} s left {e['side']} @ {e['price']:.2f} "
              f"({e['size']:.0f} showing, {e['dist_bps']:+.1f} bps, {int(100 * e['locked'])}% locked)  settled {'UP' if e['kalshi_up'] else 'DOWN'}  {e['pnl']:+.3f}")


if __name__ == "__main__":
    here = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=os.environ.get("BTC_SCANNER_DB", os.path.join(here, "btc_scanner.db")))
    ap.add_argument("--asset", default=None, help="one asset, or every asset then combined")
    ap.add_argument("--min-size", type=float, default=20)
    ap.add_argument("--min-price", type=float, default=0.90)
    ap.add_argument("--max-price", type=float, default=0.98, help="99c and above cannot beat the 1c fee")
    ap.add_argument("--min-dist", type=float, default=2.0, help="projected distance from the strike, basis points")
    args = ap.parse_args()
    db = A.connect(args.db)
    kw = dict(min_size=args.min_size, min_price=args.min_price, max_price=args.max_price, min_dist=args.min_dist)
    if args.asset:
        t0 = time.time()
        r = run(db, args.asset, **kw)
        print(f"##### {args.asset}  ({time.time() - t0:.0f} s)")
        print_section(r)
    else:
        parts = []
        for a in A.assets_present(db):
            t0 = time.time()
            r = run(db, a, **kw)
            A.clear_cache()
            print(f"\n##### {a}  ({time.time() - t0:.0f} s)")
            print_section(r)
            parts.append(r)
        if len(parts) > 1:
            print("\n##### ALL ASSETS")
            print_section(merge(parts))
