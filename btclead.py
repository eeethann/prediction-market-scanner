#!/usr/bin/env python3
"""
Idea 4: BTC's spot move as the leader for the alt-coin Kalshi markets (ETH, SOL, XRP).

Signal: BTC spot (Coinbase) moved >= `move_pct` % within 5 s (default 3 sigma, analysis.ref_move_threshold) while
the alt's Kalshi mid had moved < `stale` in the same direction over the previous 5 s.  For each signal we record
whether the alt's own spot followed (half the BTC move within 10 s), whether the alt's Polymarket and Kalshi books
followed (>= 0.03 within 60 s) and how long each took.  Trades, first signal per window:
  taker: buy the alt's Kalshi side in BTC's direction at the ask quoted LATENCY s later, hold (and a 3c scalp exit)
  maker: rest a bid one tick inside the best bid for 60 s, cancel if BTC gives back half the move, fill only if
         traded through (analysis.maker_fill), hold

Usage:  python btclead.py [--asset ETH] [--db PATH] [--move-pct 0.05] [--stale 0.02]
"""

import argparse
import math
import os
import statistics
import time

import analysis as A

ALTS = ("ETH", "SOL", "XRP")
FOLLOW = 0.03
HORIZON = 60
ALT_SECS = 10


def _at(series, t, j=0):
    if not series or series[0][0] > t:
        return None, j
    j = A._idx_at(series, t, j)
    return series[j], j


def _side_val(p_up, side):
    return p_up if side == "YES" else 1 - p_up


def _first(series, j, t, horizon, pred):
    """Seconds until pred(row) first holds among rows with t < row.t <= t + horizon, else None."""
    for row in series[j + 1:]:
        if row[0] - t > horizon:
            break
        if pred(row):
            return round(row[0] - t, 1)
    return None


def run_one(db, alt, move_pct=None, stale=0.02, min_size=A.MIN_SIZE, latency=A.LATENCY,
            skip_first=A.MAKER["skip_first"], fee_rate=A.MAKER_FEE_RATE):
    outcomes = A._outcomes(db, alt)
    have = {(a, s) for a, s in db.execute("SELECT DISTINCT asset, start FROM trades WHERE asset=?", (alt,))}
    sig_n = windows = 0
    lags = {"alt": [], "poly": [], "kalshi": []}
    followed = {"alt": 0, "poly": 0, "kalshi": 0}
    takers, makers = [], []
    orders = cancelled = 0
    lim = move_pct          # per-window threshold below; stays None when no window has usable data
    for (a, start), (k_up, _, _, _) in sorted(outcomes.items()):
        km = A._kalshi_series(db, a, start)
        btc = A._ref_series(db, "BTC", start)
        if len(km) < 2 or len(btc) < 2:
            continue
        alt_ref = A._ref_series(db, a, start)
        poly = A.leader_series(db, a, start, "crypto")
        windows += 1
        lim = move_pct if move_pct is not None else A.ref_move_threshold(db, "BTC", before=start)
        j = jr = jp = 0
        last_sig, traded = -1e9, False
        for i in range(1, len(btc)):
            t, v = btc[i]
            if t - last_sig < 30 or (start + A.WINDOW - t) < A.SKIP_LAST:
                continue
            k = i - 1
            while k > 0 and t - btc[k][0] < 5:
                k -= 1
            delta = 100 * (v - btc[k][1]) / btc[k][1]
            if abs(delta) < lim:
                continue
            d = 1 if delta > 0 else -1
            j = A._idx_at(km, t, j)
            kt, kya, kna, kyb, knb, kys, kns = km[j]
            if kt > t:
                continue
            kmid = A._mid(kya, kna)
            jj = j
            while jj > 0 and t - km[jj - 1][0] < 5:
                jj -= 1
            if (kmid - A._mid(km[jj][1], km[jj][2])) * d >= stale:
                continue                              # the alt's book already moved
            last_sig = t
            sig_n += 1
            side = "YES" if d > 0 else "NO"
            # did the alt's spot, Polymarket and Kalshi follow, and how fast
            r0, jr = _at(alt_ref, t, jr)
            alt_lag = _first(alt_ref, jr, t, ALT_SECS, lambda r: 100 * (r[1] - r0[1]) / r0[1] * d >= abs(delta) / 2) if r0 else None
            p0, jp = _at(poly, t, jp)
            poly_lag = _first(poly, jp, t, HORIZON, lambda r: (r[1] - p0[1]) * d >= FOLLOW) if p0 else None
            kalshi_lag = _first(km, j, t, HORIZON, lambda r: (A._mid(r[1], r[2]) - kmid) * d >= FOLLOW)
            for key, lag in (("alt", alt_lag), ("poly", poly_lag), ("kalshi", kalshi_lag)):
                if lag is not None:
                    followed[key] += 1
                    lags[key].append(lag)
            if traded:
                continue
            traded = True
            base = {"asset": a, "start": start, "t": t, "side": side, "btc_move_pct": round(abs(delta), 4),
                    "alt_followed": alt_lag is not None, "poly_lag": poly_lag, "kalshi_lag": kalshi_lag,
                    "secs_left": start + A.WINDOW - int(t), "kalshi_up": k_up, "kalshi_mid": round(kmid, 3),
                    "poly_up": round(p0[1], 3) if p0 else None}
            win = (k_up == 1) == (side == "YES")
            placed = t + latency
            je = A._idx_at(km, placed, j)
            _, eya, ena, eyb, enb, eys, ens = km[je]
            price, size, best_bid = (eya, eys, eyb) if side == "YES" else (ena, ens, enb)
            # taker
            if price is not None and size >= min_size and A.PRICE_BAND[0] <= price <= A.PRICE_BAND[1]:
                fee = A.kalshi_fee(price)
                pnl = round((1 if win else 0) - price - fee, 4)
                scalp_pnl, scalp_secs = pnl, None
                for kt2, xya, xna, xyb, xnb, *_ in km[je + 1:]:
                    if kt2 - placed > HORIZON:
                        break
                    if _side_val(A._mid(xya, xna), side) - price >= FOLLOW:
                        xb = xyb if side == "YES" else xnb
                        if xb is None:
                            continue
                        scalp_pnl, scalp_secs = round(xb - A.kalshi_fee(xb) - price - fee, 4), round(kt2 - placed, 1)
                        break
                takers.append({**base, "price": price, "size": size, "fee": fee, "cost": round(price + fee, 4),
                               "pnl": pnl, "scalp_pnl": scalp_pnl, "scalp_secs": scalp_secs})
            # maker (needs the trades table for this window)
            if (a, start) not in have or price is None:
                continue
            bid = round(min((best_bid if best_bid is not None else price - 0.02) + 0.01, price - 0.01), 2)
            if not (A.PRICE_BAND[0] <= bid <= A.PRICE_BAND[1]):
                continue
            orders += 1
            t_end = int(placed) + skip_first + HORIZON
            cancel_t = None
            for bt, bp in btc[i + 1:]:
                if bt < placed:
                    continue
                if bt > t_end:
                    break
                if 100 * (bp - v) / v * d <= -abs(delta) / 2:
                    cancel_t = bt
                    break
            fill = A.maker_fill(db, a, start, side, bid, placed, HORIZON, skip_first, cancel_t)
            if fill is None:
                cancelled += cancel_t is not None
                continue
            fee = A.maker_fee(bid, fee_rate)
            makers.append({**base, "bid": bid, "ask_then": price, "fill_secs": int(fill[0] - int(placed)),
                           "qty_through": fill[1], "fee": fee, "cost": round(bid + fee, 4),
                           "pnl": round((1 if win else 0) - bid - fee, 4),
                           "cancelled_at": None if cancel_t is None else round(cancel_t - placed, 1)})
    return _finish(sig_n, windows, followed, lags, takers, makers, orders, cancelled,
                   dict(move_pct=round(lim if lim is not None else 0.10, 4), stale=stale, min_size=min_size, latency=latency, since=A.IDEAS_SINCE))


def _finish(sig_n, windows, followed, lags, takers, makers, orders, cancelled, params):
    lim = params["move_pct"]
    T = A._tally(takers)
    sc = A._tally(takers, "scalp_pnl")
    T.update(by_day=A.per_day(takers), oos=A.out_of_sample(takers, since=A.IDEAS_SINCE), need_for_t2=A.trades_for_t(takers),
             scalp={k: sc.get(k) for k in ("pnl", "wins", "roi", "t_stat", "per_trade")},
             buckets={"btc_move": A.buckets(takers, "btc_move_pct", [lim, 2 * lim, 3 * lim, 1e9], ["1-2x", "2-3x", "3x+"]),
                      "secs_left": A.buckets(takers, "secs_left", [30, 120, 300, 600, 901],
                                             ["30-120 s", "2-5 min", "5-10 min", "10-15 min"])},
             list=takers)
    M = A._tally(makers)
    M.update(orders=orders, fills=len(makers), cancelled=cancelled,
             fill_rate=round(100 * len(makers) / orders, 1) if orders else None,
             by_day=A.per_day(makers), oos=A.out_of_sample(makers, since=A.IDEAS_SINCE), need_for_t2=A.trades_for_t(makers),
             list=makers)
    pct = lambda k: round(100 * followed[k] / sig_n, 1) if sig_n else None
    med = lambda k: round(statistics.median(lags[k]), 1) if lags[k] else None
    return {"asset": params.get("asset", "ALL"), "signals": sig_n, "windows": windows,
            "alt_followed_pct": pct("alt"), "alt_median_lag": med("alt"),
            "poly_followed_pct": pct("poly"), "poly_median_lag": med("poly"),
            "kalshi_followed_pct": pct("kalshi"), "kalshi_median_lag": med("kalshi"),
            "followed": followed, "lags": lags, "taker": T, "maker": M, "params": params}


def merge(parts):
    if not parts:
        return None
    followed = {k: sum(p["followed"][k] for p in parts) for k in ("alt", "poly", "kalshi")}
    lags = {k: [x for p in parts for x in p["lags"][k]] for k in ("alt", "poly", "kalshi")}
    takers = sorted((e for p in parts for e in p["taker"]["list"]), key=lambda e: e["t"])
    makers = sorted((e for p in parts for e in p["maker"]["list"]), key=lambda e: e["t"])
    params = {**parts[0]["params"], "asset": "ALL"}
    return _finish(sum(p["signals"] for p in parts), sum(p["windows"] for p in parts), followed, lags, takers, makers,
                   sum(p["maker"]["orders"] for p in parts), sum(p["maker"]["cancelled"] for p in parts), params)


def run(db, asset=None, **kw):
    if asset:
        r = run_one(db, asset, **kw)
        r["asset"] = r["params"]["asset"] = asset
        return r
    parts = []
    for alt in ALTS:
        r = run_one(db, alt, **kw)
        r["asset"] = r["params"]["asset"] = alt
        parts.append(r)
        A.clear_cache()
    return merge(parts)


def _ts(v):
    return "n/a" if v is None else f"{v:+.2f}"


def _tl(label, T):
    if not T["trades"]:
        return f"  {label:30s} no trades"
    return (f"  {label:30s} n={T['trades']:4d} wins={T['wins']:4d}  P&L ${T['pnl']:+7.2f} on ${T['cost']:7.2f}  "
            f"ROI {T['roi']:+7.2f}%  per trade {T['per_trade']:+.4f}  t={_ts(T.get('t_stat'))}")


def print_section(res):
    P = res["params"]
    print(f"--- BTC LEADS THE ALTS ({res['asset']}, judged out of sample from {P['since']}): BTC spot moved >= {P['move_pct']:.3f}% "
          f"in 5 s, alt Kalshi mid had moved < {P['stale']:.2f} ---")
    print(f"  windows {res['windows']}   signals {res['signals']}   followed within 60 s: alt spot (half the move, 10 s) "
          f"{res['alt_followed_pct']}% median {res['alt_median_lag']} s   Polymarket {res['poly_followed_pct']}% median "
          f"{res['poly_median_lag']} s   Kalshi {res['kalshi_followed_pct']}% median {res['kalshi_median_lag']} s")
    T, M = res["taker"], res["maker"]
    print(_tl(f"taker ({P['latency']:.0f} s later), hold", T))
    if T["trades"]:
        sc = T["scalp"]
        print(f"  {'taker, scalp 3c':30s} wins={sc['wins']}  P&L ${sc['pnl']:+.2f}  ROI {sc['roi']:+.2f}%  t={_ts(sc['t_stat'])}")
        o = T["oos"]
        print(f"  {'  out of sample':30s} n={o['trades']} P&L ${o['pnl']:+.2f} t={_ts(o['t_stat'])}  need {o['need_for_t2'] or 'n/a'}")
        print("  by day: " + "  ".join(f"{d['day'][5:]} n={d['trades']} ${d['pnl']:+.2f}" for d in T["by_day"]))
        for title, rows in (("by BTC move", T["buckets"]["btc_move"]), ("by time left", T["buckets"]["secs_left"])):
            print(f"    {title}: " + "; ".join(f"{r['label']} n={r['trades']} ${r['pnl']:+.2f}" for r in rows if r["trades"]))
    print(f"  maker: orders {M['orders']}   filled {M['fills']} ({M['fill_rate']}%)   cancelled (BTC reverted) {M['cancelled']}")
    print(_tl("maker, hold", M))
    if M["trades"]:
        o = M["oos"]
        print(f"  {'  out of sample':30s} n={o['trades']} P&L ${o['pnl']:+.2f} t={_ts(o['t_stat'])}  need {o['need_for_t2'] or 'n/a'}")
        print("  by day: " + "  ".join(f"{d['day'][5:]} n={d['trades']} ${d['pnl']:+.2f}" for d in M["by_day"]))
    for e in T["list"][-4:]:
        print(f"    {e['asset']} {time.strftime('%m-%d %H:%M', time.gmtime(e['t']))}Z BTC {e['btc_move_pct']:+.3f}% -> {e['side']} @ {e['price']:.2f}"
              f"  alt spot {'followed' if e['alt_followed'] else 'did not follow'}  poly lag {e['poly_lag']}  kalshi lag {e['kalshi_lag']}"
              f"  settled {'UP' if e['kalshi_up'] else 'DOWN'}  hold {e['pnl']:+.3f} scalp {e['scalp_pnl']:+.3f}")


if __name__ == "__main__":
    HERE = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=os.environ.get("BTC_SCANNER_DB", os.path.join(HERE, "btc_scanner.db")))
    ap.add_argument("--asset", default=None, help="ETH, SOL or XRP; default all three then merged")
    ap.add_argument("--move-pct", type=float, default=None, help="BTC move in 5 s that counts (default 3 sigma)")
    ap.add_argument("--stale", type=float, default=0.02)
    args = ap.parse_args()
    db = A.connect(args.db)
    if args.asset:
        t0 = time.time()
        print_section(run(db, args.asset, move_pct=args.move_pct, stale=args.stale))
        print(f"({time.time() - t0:.0f} s)")
    else:
        parts = []
        for alt in ALTS:
            t0 = time.time()
            r = run(db, alt, move_pct=args.move_pct, stale=args.stale)
            A.clear_cache()
            print(f"\n##### {alt}  ({time.time() - t0:.0f} s)")
            print_section(r)
            parts.append(r)
        print("\n##### ALL ALTS")
        print_section(merge(parts))
