#!/usr/bin/env python3
"""
Resting maker bids on POLYMARKET's 15-minute up/down markets (not Kalshi), with and without a maker rebate.

'kalshi' mode (primary): every `requote` s, on the side Kalshi's book favours over Polymarket (Kalshi's implied price
for that side above Polymarket's mid for it), rest a bid at min(Kalshi price - margin, Polymarket best bid + 0.01),
placed LATENCY s after the decision and pulled when Kalshi's price for our side falls to the bid or below.
'sym' mode (the comparison, calm quoting on Polymarket itself): both sides `margin` below Polymarket's own mid,
pulled when that mid falls to the bid.  A fill needs a Polymarket print that SOLD our token through our price in a
second strictly after placement: a taker SELL of our token at <= bid, or a taker BUY of the other token at
>= 1 - bid (the same event, and almost all of Polymarket's flow).  One fill per side per window, held to Polymarket's
settlement (poly_up).  P&L = payout - bid - taker fee (fee_bps of the print, 0 in this run) + `rebate` per contract.
The rebate numbers are hypothetical: Polymarket's liquidity programme and US access are checked separately.

Usage:  python polyrebate.py [--asset BTC] [--db PATH] [--margin 0.02] [--requote 15] [--rebate 0] [--no-sym]
"""

import argparse
import os
import statistics
import time

import analysis as A

PR = {"margin": 0.02, "requote": 15, "rebate": 0.0, "start_after": 15}
REBATES = (0.0, 0.005, 0.01)
OFFSETS = (15, 30, 60)
BID_BUCKETS = ([0.05, 0.3, 0.5, 0.7, 0.951], ["5-30c", "30-50c", "50-70c", "70-95c"])
SECS_BUCKETS = ([30, 120, 300, 600, 901], ["30-120 s", "2-5 min", "5-10 min", "10-15 min"])
SUMM = ("quotes", "fills", "fill_rate", "cancelled", "trades", "wins", "pnl", "cost", "roi", "per_trade", "t_stat",
        "ci95", "break_even_rebate", "fills_per_hour")


def _sv(p_up, side):
    return p_up if side == "up" else 1 - p_up


def _at(series, t, j=0):
    """(row at the last time <= t, index) or (None, j) when t is before the first point."""
    if not series or series[0][0] > t:
        return None, j
    j = A._idx_at(series, t, j)
    return series[j], j


def _book(db, asset, start):
    """One window's Kalshi asks, Polymarket top of book and Polymarket prints (not memoised: memory stays flat)."""
    km = db.execute("""SELECT t, yes_ask, no_ask FROM ticks WHERE asset=? AND start=? AND venue='kalshi'
                       AND yes_ask IS NOT NULL AND no_ask IS NOT NULL ORDER BY t""", (asset, start)).fetchall()
    pm = db.execute("""SELECT t, yes_ask, no_ask, yes_bid, no_bid FROM ticks WHERE asset=? AND start=? AND venue='poly'
                       AND yes_ask IS NOT NULL AND no_ask IS NOT NULL ORDER BY t""", (asset, start)).fetchall()
    tr = db.execute("""SELECT t, token, price, size, side, fee_bps FROM poly_trades WHERE asset=? AND start=? AND t >= ?
                       ORDER BY t""", (asset, start, start)).fetchall()
    return km, pm, tr


def _fill(tr, jt, side, bid, t0, t_end, cancel_t):
    """First print-second in [t0, t_end] (ending before cancel_t) that sold `side` through `bid`:
    (second, contracts through, fee_bps of the first print) or None."""
    other, lim = ("down" if side == "up" else "up"), round(1 - bid, 2)
    first, qty, bps = None, 0.0, 0.0
    for t, token, price, size, taker, fee_bps in tr[jt:]:
        s = int(t)
        if s > t_end or (cancel_t is not None and s + 1 > cancel_t):
            break
        if s < t0:
            continue
        if (token == side and taker == "SELL" and price <= bid + 1e-9) or \
           (token == other and taker == "BUY" and price >= lim - 1e-9):
            if first is None:
                first, bps = s, fee_bps or 0.0
            qty += size
    return None if first is None else (first, round(qty), bps)


def _adverse(filled):
    out = {"n": len(filled), "mtm": {}, "underwater": {}}
    for off in OFFSETS:
        m = [e[f"mtm{off}"] for e in filled if e.get(f"mtm{off}") is not None]
        out["mtm"][str(off)] = round(statistics.mean(m), 4) if m else None
        out["underwater"][str(off)] = round(100 * sum(x < 0 for x in m) / len(m), 1) if m else None
    return out


def _finish(filled, quotes, cancelled, windows, params, fees, sym=None):
    out = A._tally(filled)
    hours = windows * A.WINDOW / 3600
    out.update(quotes=quotes, fills=len(filled), fill_rate=round(100 * len(filled) / quotes, 1) if quotes else None,
               cancelled=cancelled, windows=windows, fills_per_hour=round(len(filled) / hours, 2) if hours else None,
               by_day=A.per_day(filled), oos=A.out_of_sample(filled, since=A.IDEAS_SINCE),
               need_for_t2=A.trades_for_t(filled),
               by_side={s: A._tally([e for e in filled if e["side"] == s]) for s in ("up", "down")},
               buckets={"bid": A.buckets(filled, "bid", *BID_BUCKETS),
                        "secs_left": A.buckets(filled, "secs_left", *SECS_BUCKETS)},
               rebates={str(r): A._tally([{"pnl": e["pnl0"] + r, "cost": e["cost"]} for e in filled]) for r in REBATES},
               break_even_rebate=round(-statistics.mean(e["pnl0"] for e in filled), 4) if filled else None,
               adverse=_adverse(filled), fees=fees, params=params, list=filled)
    if sym is not None:                      # the symmetric variant: summary plus its fills (for merge)
        out["sym"] = {k: sym.get(k) for k in SUMM}
        out["sym"]["adverse"] = sym["adverse"]
        out["_sym_list"] = sym["list"]
    out["verdict"] = _verdict(out)
    return out


def _verdict(o):
    if not o["fills"]:
        return "no Polymarket maker fills"
    r5, r10 = o["rebates"]["0.005"], o["rebates"]["0.01"]
    s = o.get("sym")
    return (f"{o['fills']} fills from {o['quotes']} quotes ({o['fill_rate']}%): P&L ${o['pnl']:+.2f} ({o['per_trade']:+.4f}/fill, "
            f"t={o['t_stat']}), {o['adverse']['underwater'].get('30')}% under water 30 s after the fill; break-even rebate "
            f"${o['break_even_rebate']:+.4f}/contract{' (already profitable without one)' if o['break_even_rebate'] < 0 else ''} (hypothetical rebates: +0.005 -> ${r5['pnl']:+.2f}, +0.01 -> ${r10['pnl']:+.2f})"
            + (f"; symmetric 2c quoting {s['fills']} fills P&L ${s['pnl']:+.2f} (t={s['t_stat']})" if s else ""))


def _simulate(a, start, pu, km, pm, tr, mode, margin, requote, rebate, latency, start_after):
    """One window in one mode: (quotes, cancelled, fills)."""
    quotes = cancelled = 0
    fills, done, jk, jp, jt = [], set(), 0, 0, 0
    for t in range(start + start_after, start + A.WINDOW - A.SKIP_LAST, requote):
        placed = t + latency
        k, jk = _at(km, placed, jk)
        q, jp = _at(pm, placed, jp)
        if k is None or q is None:
            continue
        kup, pup = A._mid(k[1], k[2]), A._mid(q[1], q[2])
        t0, t_end = int(placed) + 1, int(placed) + requote
        while jt < len(tr) and tr[jt][0] < t0:
            jt += 1
        for side in ("up", "down"):
            if side in done:
                continue
            ks, ps = _sv(kup, side), _sv(pup, side)
            pbid, pask = (q[3], q[1]) if side == "up" else (q[4], q[2])
            if mode == "kalshi":
                if ks <= ps or pbid is None:
                    continue
                bid, ref, j0 = min(ks - margin, pbid + 0.01), km, jk
            else:
                bid, ref, j0 = ps - margin, pm, jp
            bid = round(min(bid, pask - 0.01), 2)
            if not (A.PRICE_BAND[0] <= bid <= A.PRICE_BAND[1]):
                continue
            quotes += 1
            cancel_t = None
            for row in ref[j0:]:
                if row[0] <= placed:
                    continue
                if row[0] > t_end + 1:
                    break
                if _sv(A._mid(row[1], row[2]), side) <= bid:
                    cancel_t = row[0]
                    break
            fill = _fill(tr, jt, side, bid, t0, t_end, cancel_t)
            if fill is None:
                cancelled += cancel_t is not None
                continue
            done.add(side)
            tf = fill[0] + 1
            fee = round(fill[2] / 1e4 * min(bid, 1 - bid), 4)
            pnl0 = round((1 if (pu == 1) == (side == "up") else 0) - bid - fee, 4)
            e = {"asset": a, "start": start, "t": t, "side": side, "bid": bid, "kalshi": round(ks, 3),
                 "poly_mid": round(ps, 3), "poly_bid": pbid, "edge": round(ks - ps, 3),
                 "fill_secs": fill[0] - int(placed), "qty_through": fill[1], "fee_bps": fill[2], "fee": fee,
                 "secs_left": start + A.WINDOW - t, "poly_up": pu, "rebate": rebate, "cost": round(bid + fee, 4),
                 "pnl0": pnl0, "pnl": round(pnl0 + rebate, 4),
                 "cancelled_at": None if cancel_t is None else round(cancel_t - placed, 1)}
            for off in OFFSETS:
                r, _ = _at(pm, tf + off, jp)
                if r is not None and r[0] >= tf - 60:
                    e[f"mtm{off}"] = round(_sv(A._mid(r[1], r[2]), side) - bid, 4)
            fills.append(e)
    return quotes, cancelled, fills


def run(db, asset=None, margin=PR["margin"], requote=PR["requote"], rebate=PR["rebate"], latency=A.LATENCY,
        start_after=PR["start_after"], sym=True):
    """Primary ('kalshi') result with the symmetric variant attached under 'sym' (one read of the data for both)."""
    params = dict(margin=margin, requote=requote, rebate=rebate, mode="kalshi", latency=latency,
                  start_after=start_after, skip_first=1, since=A.IDEAS_SINCE)
    w, p = A._where(asset)
    outcomes = {(a, s): pu for a, s, pu in db.execute(
        f"SELECT asset, start, poly_up FROM windows WHERE poly_up IS NOT NULL AND poly IS NOT NULL{w}", p)}
    fees = {"fee_bps": {str(k): n for k, n in db.execute(f"SELECT fee_bps, COUNT(*) FROM poly_trades WHERE 1{w} GROUP BY 1", p)},
            "poly_fee_rate": {str(k): n for k, n in db.execute(
                f"SELECT poly_fee_rate, COUNT(*) FROM windows WHERE poly IS NOT NULL{w} GROUP BY 1", p)}}
    modes = ("kalshi", "sym") if sym else ("kalshi",)
    acc = {m: [0, 0, []] for m in modes}
    windows = 0
    for (a, start), pu in sorted(outcomes.items()):
        km, pm, tr = _book(db, a, start)
        if len(km) < 2 or len(pm) < 2:
            continue
        windows += 1
        for m in modes:
            q, c, f = _simulate(a, start, pu, km, pm, tr, m, margin, requote, rebate, latency, start_after)
            acc[m][0] += q
            acc[m][1] += c
            acc[m][2].extend(f)
    sym_res = _finish(acc["sym"][2], acc["sym"][0], acc["sym"][1], windows, params, fees) if sym else None
    return _finish(acc["kalshi"][2], acc["kalshi"][0], acc["kalshi"][1], windows, params, fees, sym_res)


def merge(parts):
    """Combine per-asset results into ALL without the database."""
    filled = sorted((e for x in parts for e in x["list"]), key=lambda e: e["t"])
    fees = {k: {} for k in ("fee_bps", "poly_fee_rate")}
    for x in parts:
        for k in fees:
            for v, n in x["fees"][k].items():
                fees[k][v] = fees[k].get(v, 0) + n
    sym_res, syms = None, [x for x in parts if x.get("sym")]
    if syms:
        sym_res = _finish(sorted((e for x in syms for e in x["_sym_list"]), key=lambda e: e["t"]),
                          sum(x["sym"]["quotes"] for x in syms), sum(x["sym"]["cancelled"] for x in syms),
                          sum(x["windows"] for x in syms), parts[0]["params"], fees)
    return _finish(filled, sum(x["quotes"] for x in parts), sum(x["cancelled"] for x in parts),
                   sum(x["windows"] for x in parts), parts[0]["params"] if parts else dict(PR), fees, sym_res)


def _ts(v):
    return "n/a" if v is None else f"{v:+.2f}"


def _tl(label, T):
    if not T.get("trades"):
        return f"  {label:34s} no fills"
    return (f"  {label:34s} n={T['trades']:4d} wins={T['wins']:4d}  P&L ${T['pnl']:+8.2f} on ${T['cost']:8.2f}  "
            f"ROI {T['roi']:+7.2f}%  per fill {T['per_trade']:+.4f}  t={_ts(T.get('t_stat'))}")


def print_section(res):
    P = res["params"]
    print(f"--- POLYMARKET MAKER (judged out of sample from {P['since']}): bid on the side Kalshi favours over Polymarket at "
          f"min(Kalshi - {P['margin']:.2f}, poly bid + 0.01), requote {P['requote']} s, pulled when Kalshi reaches the bid; "
          f"fill = print sold through the bid; hold to poly settlement ---")
    print(f"  windows {res['windows']}   quotes {res['quotes']}   filled {res['fills']} ({res['fill_rate']}%)   pulled before a fill "
          f"{res['cancelled']}   fills/hour {res['fills_per_hour']}   fee_bps seen {res['fees']['fee_bps']}  poly_fee_rate {res['fees']['poly_fee_rate']}")
    if res["trades"]:
        print(_tl(f"hold to settlement (rebate {P['rebate']:.3f})", res))
        for r in REBATES[1:]:
            print(_tl(f"  hypothetical rebate {r:.3f}/contract", res["rebates"][str(r)]))
        print(f"  break-even rebate ${res['break_even_rebate']:+.4f}/contract   fills for t=2 at this mean: {res['need_for_t2'] or 'n/a'}")
        for s in ("up", "down"):
            print(_tl(f"  {s} fills", res["by_side"][s]))
        o = res["oos"]
        print(f"  out of sample since {o['since']}: n={o['trades']} P&L ${o['pnl']:+.2f} t={_ts(o['t_stat'])}  need {o['need_for_t2'] or 'n/a'}")
        print("  by day: " + "  ".join(f"{d['day'][5:]} n={d['trades']} ${d['pnl']:+.2f}" for d in res["by_day"]))
        for title, rows in (("by bid", res["buckets"]["bid"]), ("by time left", res["buckets"]["secs_left"])):
            print(f"    {title}: " + "; ".join(f"{r['label']} n={r['trades']} ${r['pnl']:+.2f} ({r['per_trade']:+.3f})" for r in rows if r["trades"]))
        adv = res["adverse"]
        print("  poly mid of our side after the fill vs bid:  " + "  ".join(
            f"+{o}s {adv['mtm'][str(o)]:+.3f} ({adv['underwater'][str(o)]:.0f}% under water)" if adv["mtm"][str(o)] is not None
            else f"+{o}s n/a" for o in OFFSETS))
    S = res.get("sym")
    if S:
        print(f"  symmetric {P['margin']:.2f} off poly mid both sides: quotes {S['quotes']} filled {S['fills']} ({S['fill_rate']}%)  "
              f"P&L ${S['pnl']:+.2f} on ${S['cost']:.2f} ROI {_ts(S['roi'])}% per fill {_ts(S['per_trade'])} t={_ts(S['t_stat'])}  "
              f"break-even rebate {_ts(S['break_even_rebate'])}  +30s under water {S['adverse']['underwater'].get('30')}%")
    print(f"  verdict: {res['verdict']}")
    for e in res["list"][-3:]:
        print(f"    {e['asset']} {time.strftime('%m-%d %H:%M', time.gmtime(e['t']))}Z {e['side']} bid {e['bid']:.2f} (kalshi {e['kalshi']:.2f} "
              f"poly {e['poly_mid']:.2f}) filled after {e['fill_secs']}s qty {e['qty_through']}  settled {'UP' if e['poly_up'] else 'DOWN'}  {e['pnl']:+.3f}")


if __name__ == "__main__":
    HERE = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=os.environ.get("BTC_SCANNER_DB", os.path.join(HERE, "btc_scanner.db")))
    ap.add_argument("--asset", default=None)
    ap.add_argument("--margin", type=float, default=PR["margin"])
    ap.add_argument("--requote", type=int, default=PR["requote"])
    ap.add_argument("--rebate", type=float, default=PR["rebate"])
    ap.add_argument("--no-sym", action="store_true")
    args = ap.parse_args()
    db = A.connect(args.db)
    assets = [args.asset] if args.asset else [a for a in A.assets_present(db) if A.has_poly(db, a)]
    parts = []
    for a in assets:
        t0 = time.time()
        r = run(db, a, margin=args.margin, requote=args.requote, rebate=args.rebate, sym=not args.no_sym)
        print(f"\n##### {a}  ({time.time() - t0:.0f} s)")
        print_section(r)
        parts.append(r)
    if len(parts) > 1:
        print("\n##### ALL ASSETS")
        print_section(merge(parts))
