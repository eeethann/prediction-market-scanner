#!/usr/bin/env python3
"""
Strike-ladder consistency and forecast readout for Kalshi's hourly crypto ladders (KXBTCD, KXETHD, KXSOLD, KXXRPD:
"Will <asset> be above $K at <expiry>?" for many strikes K), from the ladder_* tables that ladder_scanner.py fills.

1. MONOTONICITY.  With K1 < K2, P(above K2) <= P(above K1) always.  The payoffs of the two YES contracts obey
   YES(K2) <= YES(K1), so the DIGITAL SPREAD  YES(K1) - YES(K2)  pays 1 when K1 < S <= K2 and 0 otherwise: never
   negative.  A ladder is inconsistent in a way a taker can lock in when it PAYS you to own that spread, i.e. when
       yes_ask(K1) < yes_bid(K2)
   (note: the opposite pairing, buying YES on the higher strike and selling YES on the lower one, has payoff
   YES(K2) - YES(K1) in {0, -1}: it is a bet that the settlement lands outside (K1, K2], not a lock).
   Trade (1 contract each leg, both taker, fee A.kalshi_fee per leg at its price):
       buy YES(K1) at a1 = yes_ask(K1)      -> pays 1 if S > K1
       buy NO(K2)  at 1 - b2, b2 = yes_bid(K2) (= selling YES(K2) to its bid)  -> pays 1 if S <= K2
       cost   = a1 + (1 - b2) + fee(a1) + fee(1 - b2) = 1 - (b2 - a1) + fees
       payout = 1 if S <= K1,   2 if K1 < S <= K2,   1 if S > K2      (0 only if the two markets settle inconsistently)
       pnl    >= (b2 - a1) - fees  with certainty; +1 extra when the settlement lands between the strikes.
   Scan: per (series, expiry) all ladder_ticks (ws and rest) in time order, aligned to the second; at each second
   with a tick the latest quote per ticker is used if it is younger than MAX_AGE (60 s), otherwise the strike is
   invisible.  Strikes that cannot take part (ask >= 0.99 or empty, and bid <= 0.01 or empty) are skipped, which loses
   nothing.  For every strike i the cheapest ask among lower strikes j is the partner; a violation is bid_i > ask_j.
   An EPISODE is a (K1, K2) pair violated at consecutive evaluated seconds; it ends at the first evaluated second it
   is gone (or when the data ends).  One simulated trade per episode at its FIRST snapshot's prices, size = min of the
   two showing sizes, held to settlement (ladder_markets.result on both legs).  "Persistent" = lasting >= PERSIST s,
   tallied at the worst net seen during the episode (the honest, latency-robust version).  Mid-price inversions
   between adjacent two-sided strikes are counted as a non-tradeable diagnostic.
   Assumptions: fills at the top of book for 1 contract (the ladder sizes are usually huge); the two legs' quotes may
   come from different feeds (src='ws' is real time, 'rest' is a 1-minute snapshot) -- a violation that needs a rest
   quote is likely a stale snapshot, so the "both ws" subset is also tallied; Kalshi settles both legs on the same
   reference print so the inconsistent 0 payout is counted but should not happen.

2. LADDER vs 15-MINUTE MARKET vs SPOT.  For every settled 15-minute window, at the time t_q of the 15-minute
   market's first Kalshi quote (ticks venue='kalshi'; it is usually a few minutes after the window start, so all three
   forecasts are read at the same t_q): p15 = that quote's mid; p_lad = P(above the 15-min strike) read off the
   nearest ladder expiring at or after the window end by linear interpolation of the mids of the two strikes
   bracketing the 15-min strike (quotes <= 60 s old, both sides present; one step outward if a bracket strike is
   unquoted); p_spot = 1 if the Coinbase spot (within 30 s of t_q) is above the 15-min strike else 0.  Brier scores
   on the windows where all three exist, a 10-bucket calibration table, and the same for the "horizon-matched" subset
   whose window end coincides with the ladder expiry (otherwise the ladder prices a longer horizon: 15-45 min more).

Usage:  python ladder.py [--db PATH] [--asset BTC] [--max-ladders N]
"""

import argparse
import os
import statistics
import time

import analysis as A

MAX_AGE = 60            # a quote older than this is not a quote
PERSIST = 2             # seconds an episode must last to count as persistent
SPOT_TOL = 30
BUCKETS = [i / 10 for i in range(11)]


def _assets(db):
    return [r[0] for r in db.execute("SELECT DISTINCT asset FROM ladder_markets ORDER BY asset")]


def _ladders(db, asset):
    """{(series, expiry): [(ticker, strike, result), ...] sorted by strike}."""
    out = {}
    for s, e, tk, k, res in db.execute("""SELECT series, expiry, ticker, strike, result FROM ladder_markets
                                          WHERE asset=? AND strike_type='greater' ORDER BY series, expiry, strike""", (asset,)):
        out.setdefault((s, e), []).append((tk, k, res))
    return out


def _scan(db, series, expiry, markets, stats, episodes):
    """Walk one ladder's ticks second by second, record violation episodes (see module docstring, part 1)."""
    n = len(markets)
    idx = {m[0]: i for i, m in enumerate(markets)}
    q = [None] * n                                   # (t, bid, ask, bid_size, ask_size, src)
    active, dirty = set(), False
    rows = db.execute(f"""SELECT t, ticker, yes_bid, yes_ask, yes_bid_size, yes_ask_size, src FROM ladder_ticks
                          WHERE ticker IN ({','.join('?' * n)}) ORDER BY t""", [m[0] for m in markets])
    live = {}                                        # (j, i) -> episode
    order, sec = [], None

    def evaluate(s):
        nonlocal order, dirty
        stats["snapshots"] += 1
        if dirty:
            order = sorted(active)
            dirty = False
        best_ask, best_j, now, prev_mid, prev_i = None, None, set(), None, None
        for i in order:
            t, bid, ask, bsz, asz, src = q[i]
            if s - t > MAX_AGE:
                continue
            if bid is not None and ask is not None:
                mid = (bid + ask) / 2
                if prev_mid is not None and i == prev_i + 1:
                    stats["adjacent_pairs"] += 1
                    if mid > prev_mid + 1e-9:
                        stats["mid_inversions"] += 1
                prev_mid, prev_i = mid, i
            if bid is not None and best_ask is not None and bid > best_ask + 1e-9:
                stats["pair_violations"] += 1
                key = (best_j, i)
                now.add(key)
                tj = q[best_j]
                gross = bid - best_ask
                net = gross - A.kalshi_fee(best_ask) - A.kalshi_fee(1 - bid)
                size = min(tj[4] or 0, bsz or 0)
                e = live.get(key)
                if e is None:
                    live[key] = e = {"series": series, "expiry": expiry, "t": s, "end": None, "k1": markets[best_j][1],
                                     "k2": markets[i][1], "ask1": best_ask, "bid2": bid, "gross": round(gross, 4),
                                     "fee": round(gross - net, 4), "net": round(net, 4), "worst": net, "size": size,
                                     "min_size": size, "src": f"{tj[5]}/{src}", "age": round(max(s - tj[0], s - t, 0.0), 1),
                                     "res1": markets[best_j][2], "res2": markets[i][2]}
                else:
                    e["worst"] = min(e["worst"], net)
                    e["min_size"] = min(e["min_size"], size)
            if ask is not None and (best_ask is None or ask < best_ask):
                best_ask, best_j = ask, i
        if now:
            stats["violated_snapshots"] += 1
        for key in [k for k in live if k not in now]:
            e = live.pop(key)
            e["end"] = s
            episodes.append(e)

    for t, tk, bid, ask, bsz, asz, src in rows:
        s = int(t)
        if sec is not None and s != sec:
            evaluate(sec)
        sec = s
        i = idx[tk]
        q[i] = (t, bid, ask, bsz, asz, src)
        want = (ask is not None and ask < 0.99) or (bid is not None and bid > 0.01)
        if want != (i in active):
            (active.add if want else active.discard)(i)
            dirty = True
    if sec is not None:
        evaluate(sec)
    for e in live.values():
        e["end"] = sec
        episodes.append(e)


def _trades(episodes):
    out = []
    for e in episodes:
        if e["net"] <= 0 or e["res1"] is None or e["res2"] is None:
            continue
        payout = (e["res1"] == "yes") + (e["res2"] == "no")
        cost = round(1 - e["net"], 4)
        out.append({**e, "dur": round(e["end"] - e["t"], 1), "worst": round(e["worst"], 4), "payout": payout,
                    "cost": cost, "pnl": round(payout - cost, 4), "pnl_worst": round(payout - 1 + e["worst"], 4)})
    return out


def _tally(trades, pnl_key="pnl"):
    out = A._tally(trades, pnl_key)
    out.update(need_for_t2=A.trades_for_t(trades, pnl_key=pnl_key), by_day=A.per_day(trades, pnl_key),
               oos=A.out_of_sample(trades, since=A.IDEAS_SINCE, pnl_key=pnl_key))
    return out


def _quote_at(db, ticker, t):
    r = db.execute("""SELECT t, yes_bid, yes_ask FROM ladder_ticks WHERE ticker=? AND t<=? AND t>?
                      ORDER BY t DESC LIMIT 1""", (ticker, t, t - MAX_AGE)).fetchone()
    return (r[1] + r[2]) / 2 if r and r[1] is not None and r[2] is not None else None


def _forecasts(db, asset, series_of):
    """One row per settled 15-minute window: (t, start, expiry, up, p_ladder, p_15min, p_spot)."""
    rows = []
    expiries = sorted(e for s, e in series_of)
    for start, strike, up in db.execute("""SELECT start, strike, kalshi_up FROM windows WHERE asset=? AND kalshi_up IS NOT NULL
                                           AND strike IS NOT NULL ORDER BY start""", (asset,)):
        end = start + A.WINDOW
        expiry = next((e for e in expiries if e >= end), None)
        tick = db.execute("""SELECT t, yes_bid, yes_ask FROM ticks WHERE asset=? AND start=? AND venue='kalshi'
                             AND yes_bid IS NOT NULL AND yes_ask IS NOT NULL ORDER BY t LIMIT 1""", (asset, start)).fetchone()
        if expiry is None or tick is None or tick[0] >= end - 60:
            continue
        tq, p15 = tick[0], (tick[1] + tick[2]) / 2
        series = next(s for s, e in series_of if e == expiry)
        lad = db.execute("SELECT ticker, strike FROM ladder_markets WHERE series=? AND expiry=? ORDER BY strike", (series, expiry)).fetchall()
        hi = next((i for i, (_, k) in enumerate(lad) if k > strike), None)
        p_lad = None
        if hi is not None and hi > 0:
            for lo_i, hi_i in ((hi - 1, hi), (hi - 2, hi), (hi - 1, hi + 1), (hi - 2, hi + 1)):
                if lo_i < 0 or hi_i >= len(lad):
                    continue
                m_lo, m_hi = _quote_at(db, lad[lo_i][0], tq), _quote_at(db, lad[hi_i][0], tq)
                if m_lo is not None and m_hi is not None:
                    k_lo, k_hi = lad[lo_i][1], lad[hi_i][1]
                    p_lad = m_lo + (m_hi - m_lo) * (strike - k_lo) / (k_hi - k_lo)
                    break
        spot = A.spot_at(db, asset, tq, SPOT_TOL)
        if p_lad is None or spot is None:
            continue
        rows.append({"t": tq, "start": start, "expiry": expiry, "up": up, "lag": round(tq - start),
                     "ladder": round(min(max(p_lad, 0.0), 1.0), 4), "k15": round(p15, 4), "spot": 1 if spot > strike else 0})
    return rows


def _brier(rows):
    def b(key):
        return round(statistics.mean((r[key] - r["up"]) ** 2 for r in rows), 4) if rows else None
    table = []
    for lo, hi in zip(BUCKETS, BUCKETS[1:]):
        cell = {}
        for key in ("ladder", "k15"):
            sel = [r for r in rows if lo <= r[key] < hi or (hi == 1.0 and r[key] == 1.0)]
            cell[key] = {"n": len(sel), "mean": round(statistics.mean(r[key] for r in sel), 3) if sel else None,
                         "up_rate": round(sum(r["up"] for r in sel) / len(sel), 3) if sel else None}
        table.append({"bucket": f"{lo:.1f}-{hi:.1f}", **cell})
    matched = [r for r in rows if r["start"] + A.WINDOW == r["expiry"]]
    return {"n": len(rows), "brier": {k: b(k) for k in ("ladder", "k15", "spot")},
            "base_rate": round(statistics.mean(r["up"] for r in rows), 4) if rows else None,
            "median_lag": statistics.median(r["lag"] for r in rows) if rows else None,
            "horizon_matched": {"n": len(matched), "brier": {k: (round(statistics.mean((r[k] - r["up"]) ** 2 for r in matched), 4)
                                                                 if matched else None) for k in ("ladder", "k15", "spot")}},
            "calibration": table}


def _verdict(res):
    T, P, B = res["sim"], res["persistent"], res["forecast"]["brier"]
    t = T.get("t_stat")
    return (f"{res['violations']['episodes']} violation episodes, {res['violations']['tradeable']} tradeable net of fees "
            f"({P['trades']} persisting >= {PERSIST} s, {res['violations']['both_ws']} on two live quotes); simulated P&L "
            f"${T['pnl']:+.2f} on {T['trades']} trades (t={'n/a' if t is None else f'{t:+.1f}'}); Brier ladder {B['ladder']} "
            f"vs 15-min {B['k15']} vs spot {B['spot']} on {res['forecast']['n']} windows")


def run(db, asset=None, max_ladders=None):
    """JSON-serialisable readout for one asset, or every asset merged (asset=None)."""
    if asset is None:
        return merge([_run_one(db, a, max_ladders) for a in _assets(db)])
    return _finish(_run_one(db, asset, max_ladders))


def _run_one(db, asset, max_ladders=None):
    params = {"max_age": MAX_AGE, "persist": PERSIST, "spot_tol": SPOT_TOL, "max_ladders": max_ladders, "since": A.IDEAS_SINCE}
    ladders = _ladders(db, asset)
    keys = sorted(ladders)[:max_ladders] if max_ladders else sorted(ladders)
    stats = {"ladders": len(keys), "strikes": sum(len(ladders[k]) for k in keys), "snapshots": 0, "violated_snapshots": 0,
             "pair_violations": 0, "adjacent_pairs": 0, "mid_inversions": 0}
    episodes = []
    for s, e in keys:
        _scan(db, s, e, ladders[s, e], stats, episodes)
    return _assemble(asset, stats, episodes, _forecasts(db, asset, keys), params)


def _assemble(asset, stats, episodes, rows, params):
    trades = sorted(_trades(episodes), key=lambda e: e["t"])
    persistent = [t for t in trades if t["dur"] >= PERSIST and t["worst"] > 0]
    durs = sorted(e["end"] - e["t"] for e in episodes)
    nets = sorted(e["net"] for e in episodes)
    res = {"asset": asset, **stats,
           "violations": {"episodes": len(episodes), "tradeable": len(trades),
                          "persistent": sum(d >= PERSIST for d in durs), "both_ws": sum(t["src"] == "ws/ws" for t in trades),
                          "median_secs": statistics.median(durs) if durs else None,
                          "p90_secs": durs[int(0.9 * len(durs))] if durs else None,
                          "median_net_cents": round(100 * statistics.median(nets), 2) if nets else None,
                          "max_net_cents": round(100 * nets[-1], 2) if nets else None,
                          "median_size": statistics.median(t["size"] for t in trades) if trades else None,
                          "locked_edge": round(sum(t["net"] for t in trades), 2), "between": sum(t["payout"] == 2 for t in trades),
                          "impossible": sum(t["payout"] == 0 for t in trades),
                          "mid_inversion_pct": round(100 * stats["mid_inversions"] / stats["adjacent_pairs"], 3) if stats["adjacent_pairs"] else None},
           "sim": _tally(trades), "persistent": _tally(persistent, "pnl_worst"),
           "both_ws": A._tally([t for t in trades if t["src"] == "ws/ws"]),
           "list": trades, "forecast": _brier(rows), "_rows": rows, "params": params}
    res["verdict"] = _verdict(res)
    return res


def _finish(res):
    res.pop("_rows", None)
    return res


def merge(parts):
    """Pool per-asset results into ALL without the database (only the tradeable episodes are carried in the lists)."""
    stats = {k: sum(p[k] for p in parts) for k in ("ladders", "strikes", "snapshots", "violated_snapshots", "pair_violations",
                                                   "adjacent_pairs", "mid_inversions")}
    eps = [dict(e, end=e["t"] + e["dur"]) for p in parts for e in p["list"]]
    res = _assemble("ALL", stats, eps, [r for p in parts for r in p.get("_rows", [])], parts[0]["params"] if parts else {})
    for k in ("episodes", "persistent"):
        res["violations"][k] = sum(p["violations"][k] for p in parts)
    res["per_asset"] = {p["asset"]: _finish(p)["verdict"] for p in parts}
    res["verdict"] = _verdict(res)
    return _finish(res)


def _tl(label, T):
    if not T["trades"]:
        return f"  {label:36s} no trades"
    ts = T.get("t_stat")
    return (f"  {label:36s} n={T['trades']:4d} wins={T['wins']:4d}  P&L ${T['pnl']:+7.2f} on ${T['cost']:7.2f}  ROI {T['roi']:+6.2f}%"
            f"  per trade {T['per_trade']:+.4f}  t={'n/a' if ts is None else f'{ts:+.2f}'}")


def print_section(res):
    V, F, B = res["violations"], res["forecast"], res["forecast"]["brier"]
    print(f"  ladders {res['ladders']}  strikes {res['strikes']}  snapshots {res['snapshots']:,}  violated {res['violated_snapshots']:,}"
          f"  pair-snapshots {res['pair_violations']:,}  mid inversions {res['mid_inversions']:,} of {res['adjacent_pairs']:,} "
          f"adjacent pairs ({V['mid_inversion_pct']}%)")
    print(f"  episodes {V['episodes']}  tradeable net of fees {V['tradeable']}  persistent >= {PERSIST} s {V['persistent']}  both legs ws {V['both_ws']}"
          f"  median {V['median_secs']} s  p90 {V['p90_secs']} s  net median {V['median_net_cents']}c max {V['max_net_cents']}c"
          f"  median size {V['median_size']}  locked edge ${V['locked_edge']}  settled between {V['between']}  impossible {V['impossible']}")
    print(_tl("all tradeable episodes, first quote", res["sim"]))
    print(_tl("persistent, worst quote", res["persistent"]))
    print(_tl("both legs ws", res["both_ws"]))
    if res["sim"]["trades"]:
        O = res["sim"]["oos"]
        print(f"  since {O['since']}: n={O['trades']} P&L ${O['pnl']:+.2f}  by day: " +
              "  ".join(f"{d['day'][5:]} n={d['trades']} ${d['pnl']:+.2f}" for d in res["sim"]["by_day"]))
        for e in res["list"][-3:]:
            print(f"    {time.strftime('%m-%d %H:%M:%S', time.gmtime(e['t']))}Z {e['series']} K1={e['k1']} K2={e['k2']} ask1={e['ask1']} "
                  f"bid2={e['bid2']} net={e['net']} size={e['size']} {e['src']} age={e['age']}s dur={e['dur']}s payout={e['payout']} pnl={e['pnl']:+.3f}")
    print(f"  forecast at the 15-min market's first quote (median {F['median_lag']} s after window start), {F['n']} windows, "
          f"base rate {F['base_rate']}:  Brier ladder {B['ladder']}  15-min {B['k15']}  spot sign {B['spot']}"
          f"   horizon-matched ({F['horizon_matched']['n']}): {F['horizon_matched']['brier']}")
    print("  bucket     ladder n  mean    up   15-min n  mean    up")
    for c in F["calibration"]:
        l, k = c["ladder"], c["k15"]
        if l["n"] or k["n"]:
            print(f"  {c['bucket']:9s} {l['n']:6d}  {l['mean'] or 0:.3f} {l['up_rate'] or 0:.3f}   {k['n']:6d}  {k['mean'] or 0:.3f} {k['up_rate'] or 0:.3f}")
    print(f"  verdict: {res['verdict']}")


if __name__ == "__main__":
    here = os.path.dirname(os.path.abspath(__file__))
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=os.environ.get("BTC_SCANNER_DB", os.path.join(here, "btc_scanner.db")))
    ap.add_argument("--asset", default=None, help="BTC, ETH, SOL, XRP; default = every asset then ALL (merged)")
    ap.add_argument("--max-ladders", type=int, default=None, help="only the first N (series, expiry) ladders (quick test)")
    args = ap.parse_args()
    db = A.connect(args.db)
    parts = []
    for a in ([args.asset] if args.asset else _assets(db)):
        t0 = time.time()
        parts.append(_run_one(db, a, args.max_ladders))
        print(f"\n##### {a}: strike ladder  ({time.time() - t0:.0f} s)")
        print_section(parts[-1])
    if len(parts) > 1:
        print("\n##### ALL assets: strike ladder (merged)")
        print_section(merge(parts))
