#!/usr/bin/env python3
"""
Idea: two-sided quoting during CALM minutes (what a market maker does), instead of resting a bid right after a
leader move (when the flow is informed).  Every `requote` seconds, if neither the leader nor Kalshi moved
`calm_move` in the last `calm_secs`, rest a YES bid and a NO bid `half_spread` either side of the leader's mid
(never crossing Kalshi's ask), for `requote` seconds, pulled as soon as the leader moves `cancel_move` against
that side.  A fill needs a taker print THROUGH our price (analysis.maker_fill).  At most one fill per side per
window keeps inventory bounded (one YES and one NO fill in the same window is a locked pair).  P&L held to
settlement (maker fee 0 on these series) and "unwind": sold at Kalshi's best bid 60 s after the fill (taker fee).

Usage:  python quote.py [--asset BTC] [--db PATH] [--half-spread 0.02] [--requote 15]
"""

import argparse
import os
import time

import analysis as A
import fade

QUOTE = {"half_spread": 0.02, "requote": 15, "calm_secs": 10, "calm_move": 0.03, "cancel_move": 0.02,
         "min_bid": 0.05, "max_bid": 0.95, "unwind_after": 60, "start_after": 30}
WIDE = 0.03
BID_BUCKETS = ([0.05, 0.3, 0.5, 0.7, 0.951], ["5-30c", "30-50c", "50-70c", "70-95c"])
SECS_BUCKETS = ([30, 120, 300, 600, 901], ["30-120 s", "2-5 min", "5-10 min", "10-15 min"])


def _at(series, t, j=0):
    """(row at the last time <= t, index) or (None, j) when t is before the first point."""
    if not series or series[0][0] > t:
        return None, j
    j = A._idx_at(series, t, j)
    return series[j], j


def _summ(t):
    return {k: t.get(k) for k in ("trades", "wins", "pnl", "cost", "roi", "per_trade", "t_stat", "ci95")}


def _finish(filled, quotes, cancelled, windows, steps, calm, params, adv_rows=None, wide=None):
    out = A._tally(filled)
    un = A._tally(filled, "pnl_unwind")
    hours = windows * A.WINDOW / 3600
    out.update(quotes=quotes, fills=len(filled), fill_rate=round(100 * len(filled) / quotes, 1) if quotes else None,
               cancelled=cancelled, windows=windows, steps=steps, calm_steps=calm,
               calm_pct=round(100 * calm / steps, 1) if steps else None,
               fills_per_hour=round(len(filled) / hours, 2) if hours else None,
               unwind=_summ(un), unwind_fallbacks=sum(1 for e in filled if e.get("unwind_fallback")),
               by_day=A.per_day(filled), oos=A.out_of_sample(filled, since=A.IDEAS_SINCE),
               need_for_t2=A.trades_for_t(filled),
               by_side={s: _summ(A._tally([e for e in filled if e["side"] == s])) for s in ("YES", "NO")},
               buckets={"bid": A.buckets(filled, "bid", *BID_BUCKETS),
                        "secs_left": A.buckets(filled, "secs_left", *SECS_BUCKETS)},
               params=params, list=filled)
    sl = A.tally_clustered(filled)          # YES and NO fills of one window (and assets in one slot) are not independent
    out["by_slot"] = {**_summ(sl), "slots": sl["clusters"], "need_total": sl["need_total"]}
    out["_slots"] = sl["list"]
    if adv_rows is not None:
        adv = fade.adverse_from_rows(adv_rows)
        out["_adverse_rows"] = adv.pop("list")
        out["adverse"] = adv
    if wide is not None:
        out["wide"] = wide
    return out


def run(db, asset=None, half_spread=QUOTE["half_spread"], requote=QUOTE["requote"], calm_secs=QUOTE["calm_secs"],
        calm_move=QUOTE["calm_move"], cancel_move=QUOTE["cancel_move"], skip_first=A.MAKER["skip_first"],
        latency=A.LATENCY, min_bid=QUOTE["min_bid"], max_bid=QUOTE["max_bid"], fee_rate=A.MAKER_FEE_RATE, wide=True):
    params = dict(half_spread=half_spread, requote=requote, calm_secs=calm_secs, calm_move=calm_move,
                  cancel_move=cancel_move, skip_first=skip_first, latency=latency, min_bid=min_bid, max_bid=max_bid,
                  fee_rate=fee_rate, since=A.IDEAS_SINCE)
    w, p = A._where(asset)
    have = {(a, s) for a, s in db.execute(f"SELECT DISTINCT asset, start FROM trades WHERE 1{w}", p)}
    outcomes, kinds = A._outcomes(db, asset), A.asset_kinds(db)
    quotes = cancelled = windows = steps = calm = 0
    filled = []
    for a, start in sorted(have):
        meta = outcomes.get((a, start))
        if not meta:
            continue
        km = A._kalshi_series(db, a, start)
        ld = A.leader_series(db, a, start, kinds.get(a, "crypto"), meta[2], meta[3])
        if len(km) < 2 or len(ld) < 2:
            continue
        windows += 1
        open_sides = set()
        jl = jl0 = jk = jk0 = 0
        for t in range(start + QUOTE["start_after"], start + A.WINDOW - A.SKIP_LAST, requote):
            steps += 1
            l1, jl = _at(ld, t, jl)
            l0, jl0 = _at(ld, t - calm_secs, jl0)
            k1, jk = _at(km, t, jk)
            k0, jk0 = _at(km, t - calm_secs, jk0)
            if not (l1 and l0 and k1 and k0):
                continue
            kmid1, kmid0 = A._mid(k1[1], k1[2]), A._mid(k0[1], k0[2])
            if abs(l1[1] - l0[1]) >= calm_move or abs(kmid1 - kmid0) >= calm_move:
                continue
            calm += 1
            m = l1[1]
            placed = t + latency
            q, _ = _at(km, placed, jk)
            if q is None:
                continue
            for side in ("YES", "NO"):
                if side in open_sides:
                    continue
                ask = q[1] if side == "YES" else q[2]
                want = (m if side == "YES" else 1 - m) - half_spread
                if ask is None:
                    continue
                bid = round(min(want, ask - 0.01), 2)
                if bid < min_bid or bid > max_bid:
                    continue
                quotes += 1
                t_end = int(placed) + skip_first + requote
                cancel_t = None
                for lt, lp in ld[jl:]:
                    if lt <= placed:
                        continue
                    if lt > t_end:
                        break
                    if (m - lp if side == "YES" else lp - m) >= cancel_move:
                        cancel_t = lt
                        break
                fill = A.maker_fill(db, a, start, side, bid, placed, requote, skip_first, cancel_t)
                if fill is None:
                    cancelled += cancel_t is not None
                    continue
                open_sides.add(side)
                fee = A.maker_fee(bid, fee_rate)
                win = (meta[0] == 1) == (side == "YES")
                pnl = round((1 if win else 0) - bid - fee, 4)
                tf = fill[0] + 1
                x, _ = _at(km, tf + QUOTE["unwind_after"], jk)
                exit_bid = None
                if x is not None and x[0] >= tf:
                    exit_bid = x[3] if side == "YES" else x[4]
                if exit_bid is not None:
                    pnl_un, fallback = round(exit_bid - A.kalshi_fee(exit_bid) - bid - fee, 4), False
                else:
                    pnl_un, fallback = pnl, True
                filled.append({"asset": a, "start": start, "t": t, "side": side, "bid": bid, "leader": round(m, 3),
                               "kalshi_mid": round(kmid1, 3), "fill_secs": int(fill[0] - int(placed)),
                               "qty_through": fill[1], "secs_left": start + A.WINDOW - t, "kalshi_up": meta[0],
                               "fee": fee, "cost": round(bid + fee, 4), "pnl": pnl, "pnl_unwind": pnl_un,
                               "exit_bid": exit_bid, "unwind_fallback": fallback,
                               "cancelled_at": None if cancel_t is None else round(cancel_t - placed, 1)})
    adv_rows = fade.adverse(db, filled, asset)["list"] if filled else []
    wide_res = None
    if wide:
        wr = run(db, asset, half_spread=WIDE, requote=requote, calm_secs=calm_secs, calm_move=calm_move,
                 cancel_move=cancel_move, skip_first=skip_first, latency=latency, min_bid=min_bid, max_bid=max_bid,
                 fee_rate=fee_rate, wide=False)
        wide_res = {k: wr[k] for k in ("quotes", "fills", "fill_rate", "cancelled", "trades", "wins", "pnl", "cost",
                                       "roi", "t_stat", "per_trade", "unwind", "fills_per_hour")}
        wide_res["half_spread"] = WIDE
    return _finish(filled, quotes, cancelled, windows, steps, calm, params, adv_rows, wide_res)


def merge(parts):
    """Combine per-asset results into ALL without the database."""
    filled = sorted((e for x in parts for e in x["list"]), key=lambda e: e["t"])
    adv_rows = [r for x in parts for r in x.get("_adverse_rows", [])]
    wides = [x["wide"] for x in parts if x.get("wide")]
    wide = None
    if wides:
        q, f, c = sum(x["quotes"] for x in wides), sum(x["fills"] for x in wides), sum(x["cost"] for x in wides)
        pnl, upnl = sum(x["pnl"] for x in wides), sum(x["unwind"]["pnl"] or 0 for x in wides)
        wide = {"half_spread": WIDE, "quotes": q, "fills": f, "fill_rate": round(100 * f / q, 1) if q else None,
                "cancelled": sum(x["cancelled"] for x in wides), "trades": f, "wins": sum(x["wins"] for x in wides),
                "pnl": round(pnl, 2), "cost": round(c, 2), "roi": round(100 * pnl / c, 2) if c else None,
                "per_trade": round(pnl / f, 4) if f else None, "t_stat": None,
                "unwind": {"pnl": round(upnl, 2), "roi": round(100 * upnl / c, 2) if c else None, "t_stat": None},
                "fills_per_hour": None}
    out = _finish(filled, sum(x["quotes"] for x in parts), sum(x["cancelled"] for x in parts),
                  sum(x["windows"] for x in parts), sum(x["steps"] for x in parts), sum(x["calm_steps"] for x in parts),
                  parts[0]["params"] if parts else dict(QUOTE), adv_rows, wide)
    if wide and out["windows"]:
        wide["fills_per_hour"] = round(wide["fills"] / (out["windows"] * A.WINDOW / 3600), 2)
    return out


def _ts(v):
    return "n/a" if v is None else f"{v:+.2f}"


def _tl(label, T):
    if not T.get("trades"):
        return f"  {label:30s} no fills"
    return (f"  {label:30s} n={T['trades']:4d} wins={T['wins']:4d}  P&L ${T['pnl']:+7.2f} on ${T['cost']:7.2f}  "
            f"ROI {T['roi']:+7.2f}%  per fill {T['per_trade']:+.4f}  t={_ts(T.get('t_stat'))}")


def print_section(res):
    P = res["params"]
    print(f"--- CALM-MINUTE QUOTING (new idea, judged out of sample from {P['since']}): both sides {P['half_spread']:.2f} off the "
          f"leader's mid every {P['requote']} s when nothing moved {P['calm_move']:.2f} in {P['calm_secs']} s; pulled when the "
          f"leader moves {P['cancel_move']:.2f} against the side; one fill per side per window ---")
    print(f"  windows {res['windows']}   calm steps {res['calm_steps']}/{res['steps']} ({res['calm_pct']}%)   quotes {res['quotes']}"
          f"   filled {res['fills']} ({res['fill_rate']}%)   pulled before a fill {res['cancelled']}   fills/hour {res['fills_per_hour']}")
    if res["trades"]:
        print(_tl("hold to settlement", res))
        print(_tl(f"unwind at the bid +{QUOTE['unwind_after']} s (taker fee)", {**res["unwind"], "cost": res["cost"]})
              + (f"  ({res['unwind_fallbacks']} fills had no later quote: hold P&L used)" if res["unwind_fallbacks"] else ""))
        for s in ("YES", "NO"):
            print(_tl(f"  {s} fills", {**res["by_side"][s]}))
        o = res["oos"]
        print(f"  out of sample since {o['since']}: n={o['trades']} P&L ${o['pnl']:+.2f} t={_ts(o['t_stat'])}  need {o['need_for_t2'] or 'n/a'}"
              f"   fills for t=2 at this mean: {res['need_for_t2'] or 'n/a'}")
        print("  by day: " + "  ".join(f"{d['day'][5:]} n={d['trades']} ${d['pnl']:+.2f}" for d in res["by_day"]))
        for title, rows in (("by bid", res["buckets"]["bid"]), ("by time left", res["buckets"]["secs_left"])):
            print(f"    {title}: " + "; ".join(f"{r['label']} n={r['trades']} ${r['pnl']:+.2f}" for r in rows if r["trades"]))
        adv = res.get("adverse")
        if adv and adv["n"]:
            print("  after the fill:  " + "  ".join(
                f"+{o}s mark {adv['mtm'][str(o)]:+.3f} ({adv['underwater'][str(o)]:.0f}% under water), leader drift {adv['leader_drift'][str(o)]:+.3f}"
                if adv["mtm"][str(o)] is not None else f"+{o}s n/a" for o in fade.OFFSETS))
            print(f"  verdict: {adv['verdict']}")
    W = res.get("wide")
    if W:
        print(f"  wider ({W['half_spread']:.2f} off the mid): quotes {W['quotes']} filled {W['fills']} ({W['fill_rate']}%)  "
              f"hold P&L ${W['pnl']:+.2f} ROI {_ts(W['roi'])}% t={_ts(W['t_stat'])}  unwind P&L ${W['unwind']['pnl']:+.2f}")
    for e in res["list"][-4:]:
        print(f"    {e['asset']} {time.strftime('%m-%d %H:%M', time.gmtime(e['t']))}Z {e['side']} bid {e['bid']:.2f} (leader {e['leader']:.2f})"
              f" filled after {e['fill_secs']}s  settled {'UP' if e['kalshi_up'] else 'DOWN'}  hold {e['pnl']:+.3f} unwind {e['pnl_unwind']:+.3f}")


if __name__ == "__main__":
    HERE = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=os.environ.get("BTC_SCANNER_DB", os.path.join(HERE, "btc_scanner.db")))
    ap.add_argument("--asset", default=None)
    ap.add_argument("--half-spread", type=float, default=QUOTE["half_spread"])
    ap.add_argument("--requote", type=int, default=QUOTE["requote"])
    ap.add_argument("--no-wide", action="store_true")
    args = ap.parse_args()
    db = A.connect(args.db)
    assets = [args.asset] if args.asset else A.assets_present(db)
    parts = []
    for a in assets:
        t0 = time.time()
        r = run(db, a, half_spread=args.half_spread, requote=args.requote, wide=not args.no_wide)
        A.clear_cache()
        print(f"\n##### {a}  ({time.time() - t0:.0f} s)")
        print_section(r)
        parts.append(r)
    if len(parts) > 1:
        print("\n##### ALL ASSETS")
        print_section(merge(parts))
