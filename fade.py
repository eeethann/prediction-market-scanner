#!/usr/bin/env python3
"""
Idea 3: resting orders that are NOT racing the leader.

  adverse(db, maker_list)  diagnostic for the frozen maker fills: after we were filled, did the leader keep moving
                           against us and did Kalshi mark our side below our bid?  (adverse selection)
  run(db, asset)           the FADE: Kalshi's implied P(up) jumps >= `move` in 5 s while the leader (Polymarket, or
                           the model for commodities) and the reference price did not move; rest a bid on the
                           opposite side one tick inside the best bid, cancel if the leader confirms the move,
                           fill only if traded through (analysis.maker_fill), hold to settlement; plus a scalp exit.

Usage:  python fade.py [--asset BTC] [--db PATH] [--move 0.10] [--max-leader 0.03] [--margin 0.01] [--horizon 60]
"""

import argparse
import math
import os
import statistics
import time

import analysis as A

OFFSETS = (15, 30, 60)
FADE = {"move": 0.10, "max_leader": 0.03, "margin": 0.01, "horizon": 60, "scalp": 0.03}


def _side_val(p_up, side):
    return p_up if side == "YES" else 1 - p_up


def _at(series, t, j=0):
    """Value of a sorted [(t, v, ...)] series at time t (last point <= t), or None before the first point."""
    if not series or series[0][0] > t:
        return None, j
    j = A._idx_at(series, t, j)
    return series[j], j


def _leader(db, asset, start, kinds, outcomes):
    meta = outcomes.get((asset, start))
    return A.leader_series(db, asset, start, kinds.get(asset, "crypto"), meta[2] if meta else None, meta[3] if meta else None)


# ---------- adverse selection on the maker fills ----------

def _mean(xs):
    return round(statistics.mean(xs), 4) if xs else None


def _adverse_stats(rows):
    out = {"n": len(rows), "mtm": {}, "underwater": {}, "leader_drift": {}}
    for off in OFFSETS:
        k = str(off)
        m = [r[f"mtm{off}"] for r in rows if r.get(f"mtm{off}") is not None]
        d = [r[f"drift{off}"] for r in rows if r.get(f"drift{off}") is not None]
        out["mtm"][k] = _mean(m)
        out["underwater"][k] = round(100 * sum(x < 0 for x in m) / len(m), 1) if m else None
        out["leader_drift"][k] = _mean(d)
    return out


def _verdict(s):
    if not s["n"]:
        return "no fills to diagnose"
    m30, d30, uw = s["mtm"].get("30"), s["leader_drift"].get("30"), s["underwater"].get("30")
    if m30 is None:
        return "fills found but no Kalshi quotes after them"
    if m30 < -0.01 and (d30 or 0) < 0:
        return (f"adverse selection: 30 s after a fill the leader has drifted {d30:+.3f} against us and Kalshi marks "
                f"our side {m30:+.3f} vs the bid ({uw:.0f}% of fills under water)")
    if m30 > 0.01:
        return f"no adverse selection: 30 s after a fill Kalshi marks our side {m30:+.3f} above the bid ({uw:.0f}% under water)"
    return f"neutral: 30 s after a fill the mark is {m30:+.3f} vs the bid, leader drift {d30:+.3f}" if d30 is not None else f"neutral: mark {m30:+.3f}"


def adverse(db, maker_list, asset=None):
    """Per maker fill: leader P(our side) and Kalshi mid for our side at the fill and 15/30/60 s later."""
    kinds, outcomes = A.asset_kinds(db), A._outcomes(db, asset)
    rows = []
    for e in maker_list:
        if asset and e["asset"] != asset:
            continue
        km = A._kalshi_series(db, e["asset"], e["start"])
        ld = _leader(db, e["asset"], e["start"], kinds, outcomes)
        tf = int(e["t"] + A.LATENCY) + e["fill_secs"] + 1         # end of the print-second that filled us
        r = {**e}
        k0, _ = _at(km, tf)
        l0, _ = _at(ld, tf)
        base_l = _side_val(l0[1], e["side"]) if l0 else None
        for off in (0,) + OFFSETS:
            kr, _ = _at(km, tf + off)
            lr, _ = _at(ld, tf + off)
            if kr is not None and kr[0] >= tf - 60:
                r[f"mtm{off}"] = round(_side_val(A._mid(kr[1], kr[2]), e["side"]) - e["bid"], 4)
            if lr is not None and base_l is not None:
                r[f"drift{off}"] = round(_side_val(lr[1], e["side"]) - base_l, 4)
        rows.append(r)
    return adverse_from_rows(rows)


def merge_adverse(parts):
    rows = [r for p in parts for r in p.get("list", [])]
    return adverse_from_rows(rows)


def adverse_from_rows(rows):
    out = _adverse_stats(rows)
    out["split"] = {"wins": _adverse_stats([r for r in rows if r["pnl"] > 0]),
                    "losses": _adverse_stats([r for r in rows if r["pnl"] <= 0])}
    out["by_fill_secs"] = A.buckets(rows, "fill_secs", [1, 5, 15, 61], ["1-5 s", "5-15 s", "15-60 s"])
    for b, lo, hi in zip(out["by_fill_secs"], [1, 5, 15], [5, 15, 61]):
        b["mtm30"] = _mean([r["mtm30"] for r in rows if lo <= r["fill_secs"] < hi and r.get("mtm30") is not None])
    out["verdict"] = _verdict(out)
    out["list"] = rows
    return out


# ---------- the fade ----------

def _finish(filled, signals, orders, cancelled, windows, params):
    out = A._tally(filled)
    sc = A._tally(filled, "scalp_pnl")
    out.update(signals=signals, orders=orders, fills=len(filled), cancelled=cancelled,
               fill_rate=round(100 * len(filled) / orders, 1) if orders else None, windows=windows,
               by_day=A.per_day(filled), oos=A.out_of_sample(filled, since=A.IDEAS_SINCE),
               need_for_t2=A.trades_for_t(filled),
               scalp={k: sc.get(k) for k in ("pnl", "wins", "roi", "t_stat", "per_trade")},
               buckets={"jump": A.buckets(filled, "jump", [0.10, 0.15, 0.20, 1.0], ["10-15c", "15-20c", "20c+"]),
                        "secs_left": A.buckets(filled, "secs_left", [30, 120, 300, 600, 901],
                                               ["30-120 s", "2-5 min", "5-10 min", "10-15 min"])},
               params=params, list=filled)
    return out


def run(db, asset=None, move=FADE["move"], max_leader=FADE["max_leader"], margin=FADE["margin"],
        horizon=FADE["horizon"], skip_first=A.MAKER["skip_first"], min_size=A.MIN_SIZE, latency=A.LATENCY,
        scalp=FADE["scalp"], fee_rate=A.MAKER_FEE_RATE):
    """
    Signal: Kalshi's implied P(up) moved >= `move` within 5 s while the leader's P(up) moved < `max_leader` and
    the reference price moved < 2 sigma over the same 5 s.  Rest a bid on the opposite side at
    min(best bid + margin, best ask - 0.01) `latency` s later for `horizon` s; cancel if the leader then moves
    >= move/2 in the jump's direction.  Filled (analysis.maker_fill) orders are held to settlement; the scalp
    variant exits at our side's best bid once Kalshi's mid for our side is >= `scalp` above the bid.
    One order per window (the first signal), like the maker.  `min_size` is accepted for interface parity and
    not used: a resting bid needs no displayed size.
    """
    params = dict(move=move, max_leader=max_leader, margin=margin, horizon=horizon, skip_first=skip_first,
                  latency=latency, scalp=scalp, fee_rate=fee_rate, since=A.IDEAS_SINCE)
    w, p = A._where(asset)
    have = {(a, s) for a, s in db.execute(f"SELECT DISTINCT asset, start FROM trades WHERE 1{w}", p)}
    outcomes, kinds = A._outcomes(db, asset), A.asset_kinds(db)
    signals, orders, cancelled, filled = 0, 0, 0, []
    for a, start in sorted(have):
        meta = outcomes.get((a, start))
        if not meta:
            continue
        km = A._kalshi_series(db, a, start)
        if len(km) < 2:
            continue
        ld = _leader(db, a, start, kinds, outcomes)
        if len(ld) < 2:
            continue
        ref = A._ref_series(db, a, start)
        sig = A.sigma_per_sec(db, a, before=start) if ref else None     # frozen per window, no look-ahead
        ref_lim = 2 * sig * math.sqrt(5) if sig else None
        last_sig, jl, jr, traded = -1e9, 0, 0, False
        for i in range(1, len(km)):
            t, ya, na = km[i][0], km[i][1], km[i][2]
            if t - last_sig < 30 or (start + A.WINDOW - t) < A.SKIP_LAST:
                continue
            k = i - 1
            while k > 0 and t - km[k][0] < 5:
                k -= 1
            jump = A._mid(ya, na) - A._mid(km[k][1], km[k][2])
            if abs(jump) < move:
                continue
            l1, jl = _at(ld, t, jl)
            l0, _ = _at(ld, t - 5, 0)
            if l1 is None or l0 is None:
                continue
            lmove = l1[1] - l0[1]
            d = 1 if jump > 0 else -1
            if lmove * d >= max_leader:
                continue                              # the leader moved too: not an overreaction
            if ref_lim is not None:
                r1, jr = _at(ref, t, jr)
                r0, _ = _at(ref, t - 5, 0)
                if r1 and r0 and r0[1] and abs(math.log(r1[1] / r0[1])) >= ref_lim:
                    continue
            signals += 1
            last_sig = t
            if traded:
                continue
            traded = True
            side = "NO" if d > 0 else "YES"
            placed = t + latency
            q, _ = _at(km, placed, i)
            _, qya, qna, qyb, qnb, *_ = q
            best_bid, best_ask = (qyb, qya) if side == "YES" else (qnb, qna)
            if best_ask is None:
                continue
            bid = round(min((best_bid if best_bid is not None else best_ask - margin) + margin, best_ask - 0.01), 2)
            if not (A.PRICE_BAND[0] <= bid <= A.PRICE_BAND[1]):
                continue
            orders += 1
            t_end = int(placed) + skip_first + horizon
            cancel_t = None
            for lt, lp in ld:
                if lt < placed:
                    continue
                if lt > t_end:
                    break
                if (lp - l1[1]) * d >= move / 2:
                    cancel_t = lt
                    break
            fill = A.maker_fill(db, a, start, side, bid, placed, horizon, skip_first, cancel_t)
            if fill is None:
                cancelled += cancel_t is not None
                continue
            fee = A.maker_fee(bid, fee_rate)
            win = (meta[0] == 1) == (side == "YES")
            pnl = round((1 if win else 0) - bid - fee, 4)
            tf = fill[0] + 1
            scalp_pnl, scalp_secs = pnl, None
            jx = A._idx_at(km, tf)
            for kt, xya, xna, xyb, xnb, *_ in km[jx + 1:]:
                if kt - tf > horizon:
                    break
                if _side_val(A._mid(xya, xna), side) - bid >= scalp:
                    xb = xyb if side == "YES" else xnb
                    if xb is None:
                        continue
                    scalp_pnl, scalp_secs = round(xb - A.kalshi_fee(xb) - bid - fee, 4), round(kt - tf, 1)
                    break
            filled.append({"asset": a, "start": start, "t": t, "side": side, "bid": bid, "jump": round(abs(jump), 3),
                           "leader_move": round(lmove * d, 3), "leader": round(l1[1], 3),
                           "fill_secs": int(fill[0] - int(placed)), "qty_through": fill[1],
                           "secs_left": start + A.WINDOW - int(t), "kalshi_up": meta[0], "fee": fee,
                           "cost": round(bid + fee, 4), "pnl": pnl, "scalp_pnl": scalp_pnl, "scalp_secs": scalp_secs,
                           "cancelled_at": None if cancel_t is None else round(cancel_t - placed, 1)})
    return _finish(filled, signals, orders, cancelled, len(have), params)


def merge(parts):
    filled = sorted((e for p in parts for e in p["list"]), key=lambda e: e["t"])
    return _finish(filled, sum(p["signals"] for p in parts), sum(p["orders"] for p in parts),
                   sum(p["cancelled"] for p in parts), sum(p["windows"] for p in parts),
                   parts[0]["params"] if parts else dict(FADE))


# ---------- text ----------

def _ts(v):
    return "n/a" if v is None else f"{v:+.2f}"


def print_section(res, adv=None):
    if adv is not None:
        print(f"--- ADVERSE SELECTION on the maker fills (n={adv['n']}) ---")
        if adv["n"]:
            print("  after the fill:      " + "  ".join(
                f"+{o}s mark {adv['mtm'][str(o)]:+.3f} ({adv['underwater'][str(o)]:.0f}% under water), leader drift {adv['leader_drift'][str(o)]:+.3f}"
                if adv["mtm"][str(o)] is not None else f"+{o}s n/a" for o in OFFSETS))
            for k in ("wins", "losses"):
                s = adv["split"][k]
                if s["n"] and s["mtm"]["30"] is not None:
                    print(f"  {k:7s} (n={s['n']:3d}): +30 s mark {s['mtm']['30']:+.3f}, leader drift {s['leader_drift']['30']:+.3f}")
            for b in adv["by_fill_secs"]:
                if b["trades"]:
                    m30 = "n/a" if b["mtm30"] is None else f"{b['mtm30']:+.3f}"
                    print(f"  filled after {b['label']:8s} n={b['trades']:3d} P&L ${b['pnl']:+6.2f} ROI {b['roi']:+6.1f}%  +30 s mark {m30}")
        print(f"  verdict: {adv['verdict']}")
    P = res["params"]
    print(f"--- FADE Kalshi overreactions (new idea, judged out of sample from {P['since']}): Kalshi jumped >= {P['move']:.2f} in 5 s, "
          f"leader moved < {P['max_leader']:.2f}; bid the other side {P['margin']:.2f} inside the best bid, hold ---")
    print(f"  windows {res['windows']}   signals {res['signals']}   orders {res['orders']}   filled {res['fills']}"
          f" ({res['fill_rate']}%)   cancelled (leader confirmed) {res['cancelled']}")
    if res["trades"]:
        print(f"  hold:  n={res['trades']} wins={res['wins']}  P&L ${res['pnl']:+.2f} on ${res['cost']:.2f}  ROI {res['roi']:+.2f}%  "
              f"per fill {res['per_trade']:+.4f} +/- {'n/a' if res['ci95'] is None else format(res['ci95'], '.4f')}  t={_ts(res['t_stat'])}  fills for t=2: {res['need_for_t2'] or 'n/a'}")
        sc = res["scalp"]
        print(f"  scalp: wins={sc['wins']}  P&L ${sc['pnl']:+.2f}  ROI {sc['roi']:+.2f}%  t={_ts(sc['t_stat'])}")
        o = res["oos"]
        print(f"  out of sample since {o['since']}: n={o['trades']} P&L ${o['pnl']:+.2f} t={_ts(o['t_stat'])}  need {o['need_for_t2'] or 'n/a'}")
        print("  by day: " + "  ".join(f"{d['day'][5:]} n={d['trades']} ${d['pnl']:+.2f}" for d in res["by_day"]))
        for title, rows in (("by jump size", res["buckets"]["jump"]), ("by time left", res["buckets"]["secs_left"])):
            print(f"    {title}: " + "; ".join(f"{r['label']} n={r['trades']} ${r['pnl']:+.2f}" for r in rows if r["trades"]))
        for e in res["list"][-5:]:
            print(f"    {e['asset']} {time.strftime('%m-%d %H:%M', time.gmtime(e['t']))}Z Kalshi jumped {e['jump']:.2f} (leader {e['leader_move']:+.2f})"
                  f" -> {e['side']} bid {e['bid']:.2f} filled after {e['fill_secs']}s  settled {'UP' if e['kalshi_up'] else 'DOWN'}"
                  f"  hold {e['pnl']:+.3f} scalp {e['scalp_pnl']:+.3f}")


if __name__ == "__main__":
    HERE = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=os.environ.get("BTC_SCANNER_DB", os.path.join(HERE, "btc_scanner.db")))
    ap.add_argument("--asset", default=None)
    ap.add_argument("--move", type=float, default=FADE["move"])
    ap.add_argument("--max-leader", type=float, default=FADE["max_leader"])
    ap.add_argument("--margin", type=float, default=FADE["margin"])
    ap.add_argument("--horizon", type=int, default=FADE["horizon"])
    ap.add_argument("--no-adverse", action="store_true", help="skip the (slow) maker replay for the adverse diagnostic")
    args = ap.parse_args()
    db = A.connect(args.db)
    assets = [args.asset] if args.asset else A.assets_present(db)
    fades, advs = [], []
    for a in assets:
        t0 = time.time()
        adv = None if args.no_adverse else adverse(db, A.simulate_maker(db, a)["list"], a)
        res = run(db, a, move=args.move, max_leader=args.max_leader, margin=args.margin, horizon=args.horizon)
        A.clear_cache()
        print(f"\n##### {a}  ({time.time() - t0:.0f} s)")
        print_section(res, adv)
        fades.append(res)
        if adv:
            advs.append(adv)
    if len(assets) > 1:
        print("\n##### ALL ASSETS")
        print_section(merge(fades), merge_adverse(advs) if advs else None)
