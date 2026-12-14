#!/usr/bin/env python3
"""
Cross-venue arbitrage readout (idea 2): how often Kalshi + Polymarket together price both outcomes below $1
after fees, whether it persists long enough to hit, what stale quotes explain, and what a hedge would have
earned at the worst fill including the settlement-mismatch risk (a hedge loses BOTH legs when the venues
settle differently).  Reads the checks table that the collector fills every snapshot (direction A = Polymarket
UP ask + Kalshi NO ask, B = Kalshi YES ask + Polymarket DOWN ask, net = gross after both venues' fees).

Usage:  python arb.py [--db PATH] [--asset BTC]
"""

import argparse
import os
import statistics
import time

import analysis as A

SECS_BUCKETS = ([30, 120, 300, 600, 901], ["30-120 s", "2-5 min", "5-10 min", "10-15 min"])


def _pct(xs_sorted, q):
    if not xs_sorted:
        return None
    return round(xs_sorted[min(len(xs_sorted) - 1, int(q * len(xs_sorted)))], 4)


def _runs(rows, ok, threshold):
    """Contiguous runs of net > threshold among the sized rows (same logic as analysis.runs, one pass)."""
    out, cur = [], None
    for a, s, d, t, net, left in rows:
        if (a, s, d, t) in ok and net > threshold:
            if cur and cur["asset"] == a and cur["start"] == s and cur["direction"] == d and t - cur["last_t"] <= 1.5:
                cur["len"] += 1
                cur["last_t"] = t
                cur["worst"] = min(cur["worst"], net)
                cur["best"] = max(cur["best"], net)
            else:
                cur = {"asset": a, "start": s, "direction": d, "t": t, "last_t": t, "len": 1, "worst": net, "best": net,
                       "secs_left": left}
                out.append(cur)
        else:
            cur = None
    return out


def _hedge(rs, outcomes, threshold, persist):
    """One hedge per window at the worst fill of the first persistent run (mirrors analysis.simulate_hedge, keeps t)."""
    trades, seen = [], set()
    for r in rs:
        key = (r["asset"], r["start"])
        if r["len"] < persist or key in seen or key not in outcomes or outcomes[key][1] is None:
            continue
        seen.add(key)
        k_up, p_up = outcomes[key][:2]
        payout = (p_up + (1 - k_up)) if r["direction"] == "A" else (k_up + (1 - p_up))
        trades.append({"asset": r["asset"], "start": r["start"], "t": r["t"], "direction": r["direction"],
                       "net": r["worst"], "held": r["len"], "secs_left": r["secs_left"], "kalshi_up": k_up,
                       "poly_up": p_up, "payout": payout, "pnl": round(r["worst"] + payout - 1, 4),
                       "cost": round(1 - r["worst"], 4)})
    out = A._tally(trades)
    out.update(threshold=threshold, persist=persist, list=trades)
    return out


def _summ(sim):
    return {k: v for k, v in sim.items() if k != "list"}


def _mismatch(db, asset, hedge_list):
    s = A.settlement(db, asset)
    rate = s["mismatches"] / s["both"] if s["both"] else None
    # a mismatch pays 0 or 2 instead of 1: expected loss per hedge = rate * mean(1 - payout_if_zero) = rate * cost
    mean_cost = statistics.mean(t["cost"] for t in hedge_list) if hedge_list else None
    return {"both": s["both"], "mismatches": s["mismatches"], "pct": round(100 * rate, 2) if rate is not None else None,
            "expected_loss_per_hedge": round(rate * mean_cost, 4) if rate is not None and mean_cost else None}


def run(db, asset=None):
    if asset is not None and A.asset_kinds(db).get(asset) != "crypto" or not A.has_poly(db, asset):
        return {"poly": False}
    w, p = A._where(asset)
    kinds = A.asset_kinds(db)
    if asset is None:
        crypto = [a for a, k in kinds.items() if k == "crypto"]
        if not crypto:
            return {"poly": False}
        w = f" AND asset IN ({','.join('?' * len(crypto))})"
        p = tuple(crypto)
    ms = A.MIN_SIZE
    sized_sql = f"up_size>=? AND down_size>=? AND net IS NOT NULL{w}"
    snapshots = A.one(db, f"SELECT COUNT(*) FROM checks WHERE {sized_sql}", ms, ms, *p)
    positive = A.one(db, f"SELECT COUNT(*) FROM checks WHERE net>0 AND {sized_sql}", ms, ms, *p)
    # percentiles of net over sized rows via ORDER BY ... OFFSET (no Python list of millions)
    pcts = {}
    for name, q in (("p50", 0.5), ("p90", 0.9), ("p99", 0.99)):
        off = min(snapshots - 1, int(q * snapshots)) if snapshots else 0
        r = db.execute(f"SELECT net FROM checks WHERE {sized_sql} ORDER BY net LIMIT 1 OFFSET ?", (ms, ms, *p, off)).fetchone()
        pcts[name] = round(r[0], 4) if r else None
    pcts["max"] = A.one(db, f"SELECT MAX(net) FROM checks WHERE {sized_sql}", ms, ms, *p)
    pcts["max"] = round(pcts["max"], 4) if pcts["max"] is not None else None
    ages_all = db.execute(f"SELECT AVG(kalshi_age), AVG(poly_age) FROM checks WHERE {sized_sql}", (ms, ms, *p)).fetchone()
    ages_pos = db.execute(f"SELECT AVG(kalshi_age), AVG(poly_age) FROM checks WHERE net>0 AND {sized_sql}", (ms, ms, *p)).fetchone()
    ages = {"all": {"kalshi": round(ages_all[0] or 0, 2), "poly": round(ages_all[1] or 0, 2)},
            "positive": {"kalshi": round(ages_pos[0] or 0, 2) if ages_pos[0] is not None else None,
                         "poly": round(ages_pos[1] or 0, 2) if ages_pos[1] is not None else None}}

    rows = db.execute(f"""SELECT asset, start, direction, t, net, secs_left FROM checks
                          WHERE net IS NOT NULL{w} ORDER BY asset, start, direction, t""", p).fetchall()
    ok = set(db.execute(f"SELECT asset, start, direction, t FROM checks WHERE net>0 AND {sized_sql}", (ms, ms, *p)).fetchall())
    rs0 = _runs(rows, ok, 0.0)
    outcomes = A._outcomes(db, asset)
    durations = [r["last_t"] - r["t"] for r in rs0]
    eps = {"count": len(rs0), "median_secs": round(statistics.median(durations), 1) if rs0 else None,
           "median_len": statistics.median(r["len"] for r in rs0) if rs0 else None,
           "best_net": round(max((r["best"] for r in rs0), default=0), 4),
           "persistent": sum(r["len"] >= A.PERSIST for r in rs0),
           "persistent_2x": sum(r["len"] >= 2 * A.PERSIST for r in rs0),
           "windows": len({(r["asset"], r["start"]) for r in rs0})}
    edges, labels = SECS_BUCKETS
    by = []
    for lo, hi, lab in zip(edges, edges[1:], labels):
        sel = [r for r in rs0 if lo <= r["secs_left"] < hi]
        by.append({"label": lab, "count": len(sel), "mean_best": round(statistics.mean(r["best"] for r in sel), 4) if sel else None,
                   "persistent": sum(r["len"] >= A.PERSIST for r in sel)})
    eps["by_secs_left"] = by

    hedge = {}
    for th in A.THRESHOLDS:
        rs = rs0 if th == 0.0 else _runs(rows, ok, th)
        hedge[f"{th:.2f}"] = _summ(_hedge(rs, outcomes, th, A.PERSIST))
    h0 = _hedge(rs0, outcomes, 0.0, A.PERSIST)
    lat = _summ(_hedge(rs0, outcomes, 0.0, 2 * A.PERSIST))
    del rows, ok
    return {"poly": True, "asset": asset or "ALL", "min_size": ms, "persist": A.PERSIST,
            "snapshots": snapshots, "positive": positive,
            "pct_positive": round(100 * positive / snapshots, 3) if snapshots else None,
            "net_pcts": pcts, "episodes": eps, "ages": ages,
            "hedge": hedge, "hedge_list": h0["list"],
            "oos": A.out_of_sample(h0["list"], since=A.IDEAS_SINCE), "by_day": A.per_day(h0["list"]),
            "latency_adjusted": lat, "settlement_mismatch": _mismatch(db, asset, h0["list"]), "ideas_since": A.IDEAS_SINCE}


def merge(parts):
    """Combine per-asset results into ALL without the database."""
    parts = [x for x in parts if x.get("poly")]
    if not parts:
        return {"poly": False}
    snaps = sum(x["snapshots"] for x in parts)
    pos = sum(x["positive"] for x in parts)

    def wmean(key_fn, weight_fn):
        pairs = [(key_fn(x), weight_fn(x)) for x in parts if key_fn(x) is not None and weight_fn(x)]
        tot = sum(w for _, w in pairs)
        return round(sum(v * w for v, w in pairs) / tot, 2) if tot else None

    ages = {"all": {"kalshi": wmean(lambda x: x["ages"]["all"]["kalshi"], lambda x: x["snapshots"]),
                    "poly": wmean(lambda x: x["ages"]["all"]["poly"], lambda x: x["snapshots"])},
            "positive": {"kalshi": wmean(lambda x: x["ages"]["positive"]["kalshi"], lambda x: x["positive"]),
                         "poly": wmean(lambda x: x["ages"]["positive"]["poly"], lambda x: x["positive"])}}
    pcts = {k: max((x["net_pcts"][k] for x in parts if x["net_pcts"][k] is not None), default=None)
            for k in ("p50", "p90", "p99", "max")}
    E = [x["episodes"] for x in parts]
    eps = {"count": sum(e["count"] for e in E),
           "median_secs": wmean(lambda x: x["episodes"]["median_secs"], lambda x: x["episodes"]["count"]),
           "median_len": wmean(lambda x: x["episodes"]["median_len"], lambda x: x["episodes"]["count"]),
           "best_net": max(e["best_net"] for e in E), "persistent": sum(e["persistent"] for e in E),
           "persistent_2x": sum(e["persistent_2x"] for e in E), "windows": sum(e["windows"] for e in E)}
    by = []
    for i, lab in enumerate(SECS_BUCKETS[1]):
        bs = [e["by_secs_left"][i] for e in E]
        n = sum(b["count"] for b in bs)
        by.append({"label": lab, "count": n, "persistent": sum(b["persistent"] for b in bs),
                   "mean_best": round(sum(b["mean_best"] * b["count"] for b in bs if b["mean_best"] is not None) / n, 4) if n else None})
    eps["by_secs_left"] = by
    hl = sorted((t for x in parts for t in x["hedge_list"]), key=lambda t: t["t"])
    hedge = {}
    for th in parts[0]["hedge"]:
        hs = [x["hedge"][th] for x in parts]
        t = {"trades": sum(h["trades"] for h in hs), "wins": sum(h["wins"] for h in hs), "double": sum(h["double"] for h in hs),
             "zero": sum(h["zero"] for h in hs), "pnl": round(sum(h["pnl"] for h in hs), 2), "cost": round(sum(h["cost"] for h in hs), 2),
             "threshold": hs[0]["threshold"], "persist": hs[0]["persist"]}
        t["roi"] = round(100 * t["pnl"] / t["cost"], 2) if t["cost"] else None
        t["per_trade"] = round(t["pnl"] / t["trades"], 4) if t["trades"] else None
        t["t_stat"] = t["ci95"] = None
        hedge[th] = t
    h0 = A._tally(hl)
    h0.update(threshold=0.0, persist=A.PERSIST)
    hedge["0.00"] = h0
    lats = [x["latency_adjusted"] for x in parts]
    lat = {"trades": sum(h["trades"] for h in lats), "wins": sum(h["wins"] for h in lats),
           "double": sum(h["double"] for h in lats), "zero": sum(h["zero"] for h in lats),
           "pnl": round(sum(h["pnl"] for h in lats), 2), "cost": round(sum(h["cost"] for h in lats), 2),
           "threshold": 0.0, "persist": 2 * A.PERSIST, "t_stat": None, "ci95": None}
    lat["roi"] = round(100 * lat["pnl"] / lat["cost"], 2) if lat["cost"] else None
    lat["per_trade"] = round(lat["pnl"] / lat["trades"], 4) if lat["trades"] else None
    both = sum(x["settlement_mismatch"]["both"] for x in parts)
    mism = sum(x["settlement_mismatch"]["mismatches"] for x in parts)
    rate = mism / both if both else None
    mean_cost = statistics.mean(t["cost"] for t in hl) if hl else None
    return {"poly": True, "asset": "ALL", "min_size": parts[0]["min_size"], "persist": A.PERSIST,
            "snapshots": snaps, "positive": pos, "pct_positive": round(100 * pos / snaps, 3) if snaps else None,
            "net_pcts": pcts, "episodes": eps, "ages": ages, "hedge": hedge, "hedge_list": hl,
            "oos": A.out_of_sample(hl, since=A.IDEAS_SINCE), "by_day": A.per_day(hl), "latency_adjusted": lat,
            "settlement_mismatch": {"both": both, "mismatches": mism, "pct": round(100 * rate, 2) if rate is not None else None,
                                    "expected_loss_per_hedge": round(rate * mean_cost, 4) if rate is not None and mean_cost else None},
            "ideas_since": A.IDEAS_SINCE,
            "note": "ALL: net percentiles are the max over assets; episode medians are count-weighted means of per-asset medians; "
                    "t-stats only for threshold 0.00 (re-tallied from the trade list)"}


def _tl(label, T):
    if not T["trades"]:
        return f"  {label:40s} no trades"
    ts = T.get("t_stat")
    return (f"  {label:40s} n={T['trades']:4d} wins={T['wins']:4d} double={T['double']:3d} zero={T['zero']:3d}  "
            f"P&L ${T['pnl']:+7.2f} on ${T['cost']:7.2f}  ROI {T['roi']:+7.2f}%  t={'n/a' if ts is None else f'{ts:+.2f}'}")


def print_section(res):
    if not res.get("poly"):
        print("  no Polymarket leg for this asset: cross-venue arbitrage not applicable")
        return
    E, G, M = res["episodes"], res["ages"], res["settlement_mismatch"]
    print(f"  snapshots with >= {res['min_size']} showing on both legs: {res['snapshots']:,}   net > 0 after fees: {res['positive']:,} "
          f"({res['pct_positive']}%)   net percentiles p50 {res['net_pcts']['p50']} p90 {res['net_pcts']['p90']} "
          f"p99 {res['net_pcts']['p99']} max {res['net_pcts']['max']}")
    print(f"  episodes (contiguous net > 0): {E['count']} in {E['windows']} windows   median {E['median_secs']} s / {E['median_len']} snapshots"
          f"   best net {E['best_net']}   lasting >= {res['persist']} snapshots: {E['persistent']}   >= {2 * res['persist']}: {E['persistent_2x']}")
    print("  episode starts by time left: " + "  ".join(
        f"{b['label']} n={b['count']} (persistent {b['persistent']}, mean best {b['mean_best']})" for b in E["by_secs_left"]))
    print(f"  quote age at net > 0 vs overall (s): Kalshi {G['positive']['kalshi']} vs {G['all']['kalshi']}   "
          f"Polymarket {G['positive']['poly']} vs {G['all']['poly']}")
    print(f"  hedge at the worst fill of the first run lasting >= {res['persist']} snapshots, one per window, real settlement:")
    for th, T in res["hedge"].items():
        print(_tl(f"net > {th}", T))
    print(_tl(f"net > 0.00, run >= {res['latency_adjusted']['persist']} snapshots (1 s slower)", res["latency_adjusted"]))
    O = res["oos"]
    print(f"  net > 0.00 since {res['ideas_since']} (fresh data): n={O['trades']} P&L ${O['pnl']:+.2f}"
          f"  t={'n/a' if O['t_stat'] is None else f'{O['t_stat']:+.2f}'}"
          + ("   by day: " + "  ".join(f"{d['day'][5:]} n={d['trades']} ${d['pnl']:+.2f}" for d in res["by_day"]) if res["by_day"] else ""))
    print(f"  settlement mismatches: {M['mismatches']} of {M['both']} ({M['pct']}%)   expected loss per hedge from mismatches "
          f"{'n/a' if M['expected_loss_per_hedge'] is None else f'{M['expected_loss_per_hedge']:+.4f}'}")
    if res.get("note"):
        print(f"  note: {res['note']}")


if __name__ == "__main__":
    HERE = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=os.environ.get("BTC_SCANNER_DB", os.path.join(HERE, "btc_scanner.db")))
    ap.add_argument("--asset", default=None, help="BTC, ETH, SOL, XRP; default = each crypto asset then ALL (merged)")
    args = ap.parse_args()
    db = A.connect(args.db)
    t0 = time.time()
    if args.asset:
        print(f"##### {args.asset}: cross-venue arbitrage")
        print_section(run(db, args.asset))
    else:
        parts = []
        for a in A.assets_present(db):
            r = run(db, a)
            if r.get("poly"):
                print(f"\n##### {a}: cross-venue arbitrage")
                print_section(r)
                parts.append(r)
                A.clear_cache()
        if len(parts) > 1:
            print("\n##### ALL crypto assets: cross-venue arbitrage (merged)")
            print_section(merge(parts))
    print(f"\n({time.time() - t0:.1f} s)")
