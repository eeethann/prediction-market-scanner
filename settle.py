#!/usr/bin/env python3
"""
Settlement feeds (idea: WHICH FEED SETTLES WHAT).  Near the strike in the last seconds of a 15-minute window the
reference feeds can disagree about the direction.  Per settled crypto window this measures:
  1. the direction implied at the end by several feeds (Coinbase last trade, Kraken last trade, pooled Coinbase+Kraken
     mean over the last 5 s, the collector's spot_close, the Coinbase final-minute mean = the proxy for Kalshi's
     published 60-s averaging rule; all versus the Kalshi strike) plus each feed's own window return (end versus that
     feed's open: Polymarket's "price to beat" is its own Chainlink open, not Kalshi's strike), its agreement with each
     venue's settlement by distance from the strike, and which feed explains the mismatches (kalshi_up != poly_up);
  2. divergence episodes in the last 60 s (fresh Coinbase and Kraken prices on opposite sides of the strike): count,
     length, gap, and both books at that moment;
  3. a taker simulation: at the first divergence buy on each venue the side favoured by "its" feed, at the ask quoted
     LATENCY s later, inside PRICE_BAND, hold.  "fitted" picks the feed per venue from step 1 (estimated on the SAME
     data: look-ahead); "fixed" uses the prior Coinbase -> Kalshi, Kraken -> Polymarket;
  4. the plain mismatch list with every feed's reading at the end.  Commodities (no Polymarket, no Kraken) are skipped.

Usage:  python settle.py [--db PATH] [--asset BTC] [--last 60] [--fresh 10]
"""

import argparse
import os
import statistics
import time

import analysis as A

FEEDS = ("coinbase", "kraken", "avg5", "spot_close", "cb_avg60", "cb_ret", "kr_ret")
PRIOR = {"kalshi": "coinbase", "poly": "kraken"}
DIST_EDGES = ([0, 1, 2, 5, 10, 1e9], ["0-1 bps", "1-2 bps", "2-5 bps", "5-10 bps", "10+ bps"])
SECS_EDGES = ([0, 10, 25, 45, 61], ["0-10 s", "10-25 s", "25-45 s", "45-60 s"])
GAP_EDGES = ([0, 1, 2, 5, 1e9], ["0-1 bps", "1-2 bps", "2-5 bps", "5+ bps"])
MAX_LIST = 400          # episodes kept in the output


def _label(v, edges, labels):
    for lo, hi, lab in zip(edges, edges[1:], labels):
        if lo <= v < hi:
            return lab
    return None


def _bps(p, strike):
    return None if p is None else round(1e4 * (p - strike) / strike, 2)


def _end_feeds(db, asset, start, strike, spot_close):
    """Each feed's (price at the window end, age in seconds, reference it is compared with); None price = nothing."""
    end = start + A.WINDOW
    cb = db.execute("SELECT t, price FROM spot WHERE asset=? AND t BETWEEN ? AND ? ORDER BY t", (asset, end - 60, end)).fetchall()
    kr = db.execute("SELECT t, price FROM spot2 WHERE asset=? AND t BETWEEN ? AND ? ORDER BY t", (asset, end - 600, end)).fetchall()
    cb0 = db.execute("SELECT price FROM spot WHERE asset=? AND t BETWEEN ? AND ? ORDER BY t LIMIT 1", (asset, start, start + 10)).fetchone()
    kr0 = db.execute("SELECT price FROM spot2 WHERE asset=? AND t BETWEEN ? AND ? ORDER BY ABS(t - ?) LIMIT 1", (asset, start - 30, start + 30, start)).fetchone()
    last5 = [p for t, p in cb if t >= end - 5] + [p for t, p in kr if t >= end - 5]
    out = {"coinbase": (cb[-1][1], round(end - cb[-1][0], 2), strike) if cb else (None, None, strike),
           "kraken": (kr[-1][1], round(end - kr[-1][0], 2), strike) if kr else (None, None, strike),
           "avg5": (statistics.mean(last5), 0.0, strike) if last5 else (None, None, strike),
           "spot_close": (spot_close, None, strike),
           "cb_avg60": (statistics.mean(p for _, p in cb), 0.0, strike) if cb else (None, None, strike),
           "cb_ret": (cb[-1][1], None, cb0[0]) if cb and cb0 else (None, None, strike),
           "kr_ret": (kr[-1][1], None, kr0[0]) if kr and kr0 else (None, None, strike)}
    return out, cb, kr


def _book(db, asset, start, venue, t_from):
    return db.execute("""SELECT t, yes_ask, no_ask, yes_ask_size, no_ask_size FROM ticks
                         WHERE asset=? AND start=? AND venue=? AND t >= ? ORDER BY t""",
                      (asset, start, venue, t_from)).fetchall()


def _quote(book, j, t):
    """Last book row at or before t (None if the first row is later), plus the advanced index."""
    j = A._idx_at(book, t, j)
    return (book[j] if book and book[j][0] <= t else None), j


def _episodes(cb, kr, strike, start, last, fresh):
    """Spans in the last `last` s where fresh Coinbase and Kraken prices sit on opposite sides of the strike."""
    end = start + A.WINDOW
    ev = sorted([(t, 0, p) for t, p in cb if t >= end - last - fresh] + [(t, 1, p) for t, p in kr if t >= end - last - fresh])
    px, at = [None, None], [None, None]
    out, ep = [], None
    for t, src, p in ev:
        px[src], at[src] = p, t
        if t < end - last:
            continue
        ok = px[0] is not None and px[1] is not None and t - at[0] <= fresh and t - at[1] <= fresh
        if ok and (px[0] > strike) != (px[1] > strike):
            gap = 1e4 * abs(px[0] - px[1]) / strike
            if ep is None:
                ep = {"t": round(t, 3), "last_t": t, "secs_left": round(end - t, 1), "gap_bps": round(gap, 2), "max_gap": gap,
                      "cb_bps": _bps(px[0], strike), "kr_bps": _bps(px[1], strike), "cb_up": int(px[0] > strike), "kr_up": int(px[1] > strike)}
            else:
                ep["last_t"], ep["max_gap"] = t, max(ep["max_gap"], gap)
        elif ep is not None:
            out.append(ep)
            ep = None
    if ep is not None:
        ep["last_t"] = end
        out.append(ep)
    for e in out:
        e["dur"] = round(max(0.0, e.pop("last_t") - e["t"]), 1)
        e["max_gap"] = round(e["max_gap"], 2)
    return out


def _scan(db, asset, last, fresh, latency):
    """One pass over the settled windows: feed readings, agreement counts, divergence episodes, candidate trades."""
    rows = db.execute("""SELECT start, strike, spot_close, kalshi_up, poly_up FROM windows WHERE asset=? AND strike IS NOT NULL
                         AND kalshi_up IS NOT NULL AND poly_up IS NOT NULL ORDER BY start""", (asset,)).fetchall()
    cells, split, mism, episodes, cands, ages = {}, {}, [], [], {(v, f): [] for v in PRIOR for f in ("coinbase", "kraken")}, {f: [] for f in FEEDS}
    n_windows = 0
    for start, strike, spot_close, k_up, p_up in rows:
        feeds, cb, kr = _end_feeds(db, asset, start, strike, spot_close)
        if feeds["coinbase"][0] is None:
            continue
        n_windows += 1
        dist = abs(_bps(feeds["coinbase"][0], strike))
        dl = _label(dist, *DIST_EDGES)
        c = cells.setdefault(dl, {"n": 0, "mismatches": 0, **{f: {"n": 0, "kalshi": 0, "poly": 0} for f in FEEDS}})
        c["n"] += 1
        c["mismatches"] += k_up != p_up
        dirs = {}
        for f in FEEDS:
            p, age, ref = feeds[f]
            if age is not None:
                ages[f].append(age)
            if p is None:
                continue
            dirs[f] = int(p > ref)
            c[f]["n"] += 1
            c[f]["kalshi"] += dirs[f] == k_up
            c[f]["poly"] += dirs[f] == p_up
        if "kraken" in dirs and dirs["coinbase"] != dirs["kraken"]:   # the feeds split at the end: who does each venue follow?
            s = split.setdefault("end", {"n": 0, **{f: {"kalshi": 0, "poly": 0} for f in ("coinbase", "kraken")}})
            s["n"] += 1
            for f in ("coinbase", "kraken"):
                s[f]["kalshi"] += dirs[f] == k_up
                s[f]["poly"] += dirs[f] == p_up
        if k_up != p_up:
            mism.append({"asset": asset, "start": start, "strike": strike, "kalshi_up": k_up, "poly_up": p_up, "dist_bps": round(dist, 2),
                         **{f: _bps(feeds[f][0], feeds[f][2]) for f in FEEDS},
                         "cb_age": feeds["coinbase"][1], "kr_age": feeds["kraken"][1], "kraken_follows": dirs.get("kraken")})
        eps = _episodes(cb, kr, strike, start, last, fresh)
        if not eps:
            continue
        books = {v: _book(db, asset, start, v, start + A.WINDOW - last - 15) for v in PRIOR}
        js = {v: 0 for v in PRIOR}
        taken = set()
        for e in eps:
            e.update(asset=asset, start=start, kalshi_up=k_up, poly_up=p_up)
            for v in PRIOR:
                q, js[v] = _quote(books[v], js[v], e["t"])
                e[f"{v[0]}_yes_ask"], e[f"{v[0]}_no_ask"] = (q[1], q[2]) if q else (None, None)
                e[f"{v[0]}_age"] = round(e["t"] - q[0], 2) if q else None
                qe, _ = _quote(books[v], js[v], e["t"] + latency)
                for f in ("coinbase", "kraken"):
                    if (v, f) in taken or qe is None:
                        continue
                    side = "YES" if e["cb_up" if f == "coinbase" else "kr_up"] else "NO"
                    price, size = (qe[1], qe[3]) if side == "YES" else (qe[2], qe[4])
                    if price is None or not (A.PRICE_BAND[0] <= price <= A.PRICE_BAND[1]):
                        continue
                    taken.add((v, f))
                    fee = A.kalshi_fee(price) if v == "kalshi" else 0.0
                    won = int(((k_up if v == "kalshi" else p_up) == 1) == (side == "YES"))
                    cands[(v, f)].append({"asset": asset, "start": start, "t": e["t"], "venue": v, "feed": f, "side": side, "price": price,
                                          "size": size, "secs_left": e["secs_left"], "gap_bps": e["gap_bps"], "dur": e["dur"],
                                          "cb_bps": e["cb_bps"], "kr_bps": e["kr_bps"], "kalshi_up": k_up, "poly_up": p_up, "fee": fee,
                                          "cost": round(price + fee, 4), "pnl": round(won - price - fee, 4)})
            episodes.append(e)
    return n_windows, cells, split, mism, episodes, cands, ages


def _agreement(cells, split, ages):
    table = []
    for dl in DIST_EDGES[1]:
        c = cells.get(dl)
        if c:
            table.append({"dist": dl, "n": c["n"], "mismatches": c["mismatches"],
                          "feeds": {f: {"n": c[f]["n"], "kalshi": c[f]["kalshi"], "poly": c[f]["poly"],
                                        "kalshi_pct": round(100 * c[f]["kalshi"] / c[f]["n"], 1) if c[f]["n"] else None,
                                        "poly_pct": round(100 * c[f]["poly"] / c[f]["n"], 1) if c[f]["n"] else None} for f in FEEDS}})
    total = {f: {"n": sum(c[f]["n"] for c in cells.values()), "kalshi": sum(c[f]["kalshi"] for c in cells.values()),
                 "poly": sum(c[f]["poly"] for c in cells.values()),
                 "age_median": round(statistics.median(ages[f]), 2) if ages[f] else None} for f in FEEDS}
    for f in FEEDS:
        for v in PRIOR:
            total[f][f"{v}_pct"] = round(100 * total[f][v] / total[f]["n"], 2) if total[f]["n"] else None
    s = split.get("end", {"n": 0, "coinbase": {"kalshi": 0, "poly": 0}, "kraken": {"kalshi": 0, "poly": 0}})
    best = {}
    for v in PRIOR:                       # decided on the windows where Coinbase and Kraken disagreed at the end
        cb, kr = s["coinbase"][v], s["kraken"][v]
        best[v] = "coinbase" if cb > kr else "kraken" if kr > cb else PRIOR[v]
    return table, total, s, best


def _sim(trades, params):
    out = A._tally(trades)
    out.update(by_day=A.per_day(trades), oos=A.out_of_sample(trades, since=A.IDEAS_SINCE), need_for_t2=A.trades_for_t(trades),
               by_venue={v: A._tally([t for t in trades if t["venue"] == v]) for v in PRIOR},
               buckets={"secs_left": A.buckets(trades, "secs_left", *SECS_EDGES), "gap": A.buckets(trades, "gap_bps", *GAP_EDGES)},
               params=params, list=sorted(trades, key=lambda t: (t["t"], t["venue"])))
    return out


def _divergence(episodes, n_windows):
    d = {"episodes": len(episodes), "windows": len({(e["asset"], e["start"]) for e in episodes}), "windows_scanned": n_windows,
         "median_secs": round(statistics.median(e["dur"] for e in episodes), 1) if episodes else None,
         "mean_gap_bps": round(statistics.mean(e["gap_bps"] for e in episodes), 2) if episodes else None,
         "max_gap_bps": max((e["max_gap"] for e in episodes), default=None),
         "by_secs_left": [{"label": lab, "n": sum(lo <= e["secs_left"] < hi for e in episodes)} for lo, hi, lab in zip(SECS_EDGES[0], SECS_EDGES[0][1:], SECS_EDGES[1])],
         "by_gap": [{"label": lab, "n": sum(lo <= e["gap_bps"] < hi for e in episodes)} for lo, hi, lab in zip(GAP_EDGES[0], GAP_EDGES[0][1:], GAP_EDGES[1])],
         "book": {}}
    for v in PRIOR:
        ya = [e[f"{v[0]}_yes_ask"] for e in episodes if e.get(f"{v[0]}_yes_ask") is not None]
        na = [e[f"{v[0]}_no_ask"] for e in episodes if e.get(f"{v[0]}_no_ask") is not None]
        both = [e for e in episodes if e.get(f"{v[0]}_yes_ask") is not None and e.get(f"{v[0]}_no_ask") is not None]
        sides = {"coinbase": 0, "kraken": 0}
        for e in both:
            mid = A._mid(e[f"{v[0]}_yes_ask"], e[f"{v[0]}_no_ask"])
            if mid != 0.5:
                sides["coinbase" if (mid > 0.5) == bool(e["cb_up"]) else "kraken"] += 1
        d["book"][v] = {"quoted": len(both), "no_yes_ask": len(episodes) - len(ya), "no_no_ask": len(episodes) - len(na),
                        "mean_yes_ask": round(statistics.mean(ya), 3) if ya else None, "mean_no_ask": round(statistics.mean(na), 3) if na else None,
                        "book_sides_with": sides}
    return d


def run(db, asset, last=60, fresh=10.0, latency=A.LATENCY):
    if A.asset_kinds(db).get(asset) != "crypto":
        return {"poly": False, "asset": asset}
    params = dict(last=last, fresh=fresh, latency=latency, price_band=list(A.PRICE_BAND), since=A.IDEAS_SINCE, prior=PRIOR)
    n_windows, cells, split, mism, episodes, cands, ages = _scan(db, asset, last, fresh, latency)
    table, total, s, best = _agreement(cells, split, ages)
    fitted = _sim(cands[("kalshi", best["kalshi"])] + cands[("poly", best["poly"])], {**params, "feeds": best, "note": "feeds chosen on the same data (look-ahead)"})
    fixed = _sim(cands[("kalshi", PRIOR["kalshi"])] + cands[("poly", PRIOR["poly"])], {**params, "feeds": dict(PRIOR)})
    out = {"poly": True, "asset": asset, "windows": n_windows, "mismatches": len(mism),
           "agreement": {"by_dist": table, "total": total, "split_end": s, "best": best,
                         "mismatch_feeds": {f: sum(m[f] is not None and (m[f] > 0) == bool(m["kalshi_up"]) for m in mism) for f in FEEDS},
                         "mismatch_feeds_poly": {f: sum(m[f] is not None and (m[f] > 0) == bool(m["poly_up"]) for m in mism) for f in FEEDS}},
           "divergence": _divergence(episodes, n_windows), "episodes": episodes[:MAX_LIST], "mismatch_list": mism,
           "fixed": fixed, "candidates": {f"{v}:{f}": A._tally(tr) for (v, f), tr in cands.items()}, "params": params}
    out.update({k: fitted[k] for k in fitted})     # the fitted simulation is the headline tally (trades, pnl, t_stat, by_day, oos, list ...)
    out["verdict"] = _verdict(out)
    return out


def _verdict(r):
    T, F, s, b = r, r["fixed"], r["agreement"]["split_end"], r["agreement"]["best"]
    ts = lambda x: "n/a" if x.get("t_stat") is None else f"{x['t_stat']:+.2f}"
    return (f"{r['asset']}: feeds split at the end in {s['n']} of {r['windows']} windows; Kalshi sided with Coinbase {s['coinbase']['kalshi']}x / Kraken "
            f"{s['kraken']['kalshi']}x, Polymarket with Coinbase {s['coinbase']['poly']}x / Kraken {s['kraken']['poly']}x; {r['divergence']['episodes']} divergence "
            f"episodes in {r['divergence']['windows']} windows; taker fitted ({b['kalshi']}/{b['poly']}) n={T['trades']} ${T['pnl']:+.2f} t={ts(T)}, "
            f"fixed n={F['trades']} ${F['pnl']:+.2f} t={ts(F)}: "
            + ("edge candidate, needs fresh data" if (T.get("t_stat") or 0) >= 2 and (F.get("t_stat") or 0) >= 2 else "no exploitable disagreement"))


def merge(parts):
    """Pool per-asset results without the database (counts summed, trades re-tallied)."""
    parts = [p for p in parts if p.get("poly")]
    if not parts:
        return {"poly": False}
    cells, ages = {}, {f: [] for f in FEEDS}
    for p in parts:
        for row in p["agreement"]["by_dist"]:
            c = cells.setdefault(row["dist"], {"n": 0, "mismatches": 0, **{f: {"n": 0, "kalshi": 0, "poly": 0} for f in FEEDS}})
            c["n"] += row["n"]
            c["mismatches"] += row["mismatches"]
            for f in FEEDS:
                for k in ("n", "kalshi", "poly"):
                    c[f][k] += row["feeds"][f][k]
    split = {"end": {"n": sum(p["agreement"]["split_end"]["n"] for p in parts),
                     **{f: {v: sum(p["agreement"]["split_end"][f][v] for p in parts) for v in PRIOR} for f in ("coinbase", "kraken")}}}
    table, total, s, best = _agreement(cells, split, ages)
    eps = [e for p in parts for e in p["episodes"]]
    mism = [m for p in parts for m in p["mismatch_list"]]
    params = {**parts[0]["params"], "feeds": best, "note": "pooled: feeds chosen per pooled split table (look-ahead)"}
    fitted = _sim([t for p in parts for t in p["list"]], params)
    fixed = _sim([t for p in parts for t in p["fixed"]["list"]], {**parts[0]["fixed"]["params"]})
    out = {"poly": True, "asset": "ALL", "windows": sum(p["windows"] for p in parts), "mismatches": len(mism),
           "agreement": {"by_dist": table, "total": total, "split_end": s, "best": best,
                         "mismatch_feeds": {f: sum(p["agreement"]["mismatch_feeds"][f] for p in parts) for f in FEEDS},
                         "mismatch_feeds_poly": {f: sum(p["agreement"]["mismatch_feeds_poly"][f] for p in parts) for f in FEEDS}},
           "divergence": _divergence(eps, sum(p["windows"] for p in parts)), "episodes": [], "mismatch_list": mism, "fixed": fixed,
           "candidates": {}, "note": "ALL: fitted list is the union of the per-asset fitted lists (each asset's own best feeds)"}
    out.update({k: fitted[k] for k in fitted})
    out["verdict"] = _verdict(out)
    return out


def _tl(label, T):
    if not T["trades"]:
        return f"  {label:44s} no trades"
    ts = T.get("t_stat")
    return (f"  {label:44s} n={T['trades']:4d} wins={T['wins']:4d}  P&L ${T['pnl']:+7.2f} on ${T['cost']:7.2f}  ROI {T['roi']:+7.2f}%  "
            f"per trade {T['per_trade']:+.4f}  t={'n/a' if ts is None else f'{ts:+.2f}'}")


def print_section(r):
    if not r.get("poly"):
        print("  not a crypto asset with a Polymarket leg and a Kraken feed: skipped")
        return
    G, D, s = r["agreement"], r["divergence"], r["agreement"]["split_end"]
    pct = lambda c: f"{c['kalshi_pct'] or 0:5.1f}/{c['poly_pct'] or 0:5.1f}"
    print(f"  settled windows {r['windows']}, mismatches {r['mismatches']}   feed agreement with settlement, kalshi%/poly%, by |Coinbase close - strike|:")
    print(f"  {'dist':10s} {'n':>4s} {'mism':>4s}  " + "  ".join(f"{f:>11s}" for f in FEEDS))
    for row in G["by_dist"]:
        print(f"  {row['dist']:10s} {row['n']:4d} {row['mismatches']:4d}  " + "  ".join(pct(row["feeds"][f]) for f in FEEDS))
    print(f"  {'all':10s} {'':9s}  " + "  ".join(pct(G["total"][f]) for f in FEEDS))
    if G["total"]["coinbase"]["age_median"] is not None:
        print("  median feed age at the end (s): " + "  ".join(f"{f} {G['total'][f]['age_median']}" for f in FEEDS if G["total"][f]["age_median"] is not None))
    print(f"  Coinbase and Kraken on opposite sides at the end: {s['n']} windows -> Kalshi followed Coinbase {s['coinbase']['kalshi']}, Kraken {s['kraken']['kalshi']};"
          f" Polymarket followed Coinbase {s['coinbase']['poly']}, Kraken {s['kraken']['poly']}   => best feeds {G['best']}")
    print(f"  mismatched windows ({r['mismatches']}): feed agreed with Kalshi " + ", ".join(f"{f} {G['mismatch_feeds'][f]}" for f in FEEDS)
          + " | with Polymarket " + ", ".join(f"{f} {G['mismatch_feeds_poly'][f]}" for f in FEEDS))
    for m in r["mismatch_list"][:12]:
        print(f"    {m['asset']} {time.strftime('%m-%d %H:%M', time.gmtime(m['start'] + A.WINDOW))}Z K={m['kalshi_up']} P={m['poly_up']}  "
              + "  ".join(f"{f} {m[f]:+.1f}" if m[f] is not None else f"{f} n/a" for f in FEEDS) + f" bps  (ages cb {m['cb_age']} kr {m['kr_age']} s)")
    print(f"  divergence (last {r['params']['last']} s, both feeds fresh <= {r['params']['fresh']} s): {D['episodes']} episodes in {D['windows']} of "
          f"{D['windows_scanned']} windows, median {D['median_secs']} s, mean gap {D['mean_gap_bps']} bps, max {D['max_gap_bps']}")
    print("  by time left: " + "  ".join(f"{b['label']} n={b['n']}" for b in D["by_secs_left"]) + "   by gap: " + "  ".join(f"{b['label']} n={b['n']}" for b in D["by_gap"]))
    for v, b in D["book"].items():
        print(f"  {v:7s} book at the signal: two-sided {b['quoted']}, no YES ask {b['no_yes_ask']}, no NO ask {b['no_no_ask']}, mean YES ask {b['mean_yes_ask']}, "
              f"mean NO ask {b['mean_no_ask']}, book sides with Coinbase {b['book_sides_with']['coinbase']} / Kraken {b['book_sides_with']['kraken']}")
    for label, T in (("taker, fitted feeds " + str(r["params"]["feeds"]), r), ("taker, fixed prior " + str(r["fixed"]["params"]["feeds"]), r["fixed"])):
        print(_tl(label, T))
        if T["trades"]:
            print(_tl("    kalshi leg", T["by_venue"]["kalshi"]) + "\n" + _tl("    poly leg", T["by_venue"]["poly"]))
            print(_tl(f"    since {A.IDEAS_SINCE} (fresh data)", T["oos"]) + f"   trades for t=2: {T['need_for_t2'] or 'n/a'}")
            print("    by day:  " + "  ".join(f"{d['day'][5:]} n={d['trades']} ${d['pnl']:+.2f}" for d in T["by_day"]))
            for title, rows in (("by time left", T["buckets"]["secs_left"]), ("by gap", T["buckets"]["gap"])):
                print(f"    {title:13s}" + "  ".join(f"{x['label']} n={x['trades']} w={x['wins']} ${x['pnl']:+.2f}" for x in rows if x["trades"]))
    if r.get("candidates"):
        print("  all venue:feed combinations: " + "  ".join(f"{k} n={c['trades']} ${c['pnl']:+.2f}" for k, c in r["candidates"].items()))
    print("  verdict: " + r["verdict"])


if __name__ == "__main__":
    HERE = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=os.environ.get("BTC_SCANNER_DB", os.path.join(HERE, "btc_scanner.db")))
    ap.add_argument("--asset", default=None, help="one crypto asset; default = every crypto asset then ALL (merged)")
    ap.add_argument("--last", type=int, default=60, help="seconds before the end in which to look for divergence")
    ap.add_argument("--fresh", type=float, default=10.0, help="both feeds must have printed within this many seconds")
    args = ap.parse_args()
    db = A.connect(args.db)
    assets = [args.asset] if args.asset else [a for a, k in A.asset_kinds(db).items() if k == "crypto"]
    parts = []
    for a in assets:
        t0 = time.time()
        r = run(db, a, last=args.last, fresh=args.fresh)
        print(f"\n##### {a}: settlement feeds  ({time.time() - t0:.0f} s)")
        print_section(r)
        parts.append(r)
    if len(parts) > 1:
        print("\n##### ALL crypto assets (merged)")
        print_section(merge(parts))
