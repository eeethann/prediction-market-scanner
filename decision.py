#!/usr/bin/env python3
"""
decision.py - the two read-outs a real-money decision is taken from, and nothing else.

Both rules were fixed on 2026-11-09, before the v7 run started (README, "v7 run").  Each is read ONCE, at a
sample fixed in advance; the running numbers this prints before that point are for monitoring only.

  1. BTC maker, decision column (analysis.MAKER_LIVE): frozen signals and bids, order live 0.10 s after it is
     priced, post-only, cancel takes 0.10 s, fills timed from trade_px.  Read at the first 300 fills of this run,
     or on its first 21 days if 300 fills have not come by then (time cap added 2026-11-15, day 7, at 26 fills:
     the pace was 4.3 fills a day, so 300 fills meant mid-January; the cap date was fixed without regard to the
     running P&L and is the same day rule 2 is read).  Pass: t >= 2.
  2. Calm quoting, the six cryptos pooled, fills as coded, P&L summed per 15-minute slot.  Read on the first
     21 days of this run.  Pass: slot t >= 2.
  3. Rule Q (lip.py) and rule W (weather.py), pre-registered 2026-11-15 on slow_markets.db: printed below from
     their own modules; the rules are in those modules' docstrings.

Usage:  nice -n 15 .venv/bin/python decision.py [--db btc_scanner.db]
"""
import argparse
import os
import time
from datetime import datetime

import analysis as A
import quote

QUOTE_ASSETS = ("BTC", "ETH", "SOL", "XRP", "HYPE", "BNB")
QUOTE_DAYS = 21


def run_start(db):
    r = db.execute("SELECT started FROM runs ORDER BY started ASC LIMIT 1").fetchone()
    return datetime.fromisoformat(r[0].replace("Z", "+00:00")).timestamp() if r and r[0] else None


def line(name, t):
    ts = "n/a" if t.get("t_stat") is None else f"{t['t_stat']:+.2f}"
    per = "n/a" if t.get("per_trade") is None else f"{100 * t['per_trade']:+.2f}c"
    return f"  {name}: n={t['trades']}  P&L ${t['pnl']:+.2f}  mean {per}  t={ts}"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=os.environ.get("BTC_SCANNER_DB", os.path.join(os.path.dirname(os.path.abspath(__file__)), "btc_scanner.db")))
    a = ap.parse_args()
    db = A.connect(a.db)
    t0 = run_start(db)
    if t0 is None:
        print("no run recorded in this database")
        return
    print(f"run started {datetime.fromtimestamp(t0):%Y-%m-%d %H:%M}, day {int((time.time() - t0) // 86400) + 1}")

    n = A.MAKER_LIVE["eval_fills"]
    m = A.simulate_maker(db, "BTC")
    cap = t0 + QUOTE_DAYS * 86400
    lv = [e for e in m["live"]["list"] if t0 <= e["t"] < cap]
    print(f"\n1. BTC maker, decision column ({m['live']['orders']} orders, {m['live']['rejected']} post-only rejects)")
    if not m["live"]["have_px"]:
        print("  no trade_px data in this database (collector older than v7): the column cannot be computed")
    elif len(lv) < n and time.time() < cap:
        print(line(f"so far, {len(lv)} of {n} fills, read at {n} fills or on {datetime.fromtimestamp(cap):%Y-%m-%d %H:%M} "
                   f"(monitoring only, NOT a decision)", A._tally(lv)))
    else:
        t = A._tally(lv[:n])
        print(line(f"FIRST {n} FILLS, the decision" if len(lv) >= n else f"FIRST {QUOTE_DAYS} DAYS ({len(lv)} fills), the decision", t))
        print("  PASS: next step is the staged plan in the README (shadow, demo, one contract)" if (t["t_stat"] or 0) >= 2
              else "  FAIL: close the BTC maker; do not extend the sample")
    fr = [e for e in m["list"] if e["t"] >= t0]
    cs = [e for e in m["cancel_second"]["list"] if e["t"] >= t0]
    print(line("frozen column, same run (context)", A._tally(fr)))
    print(line("frozen + cancel-second prints (context)", A._tally(cs)))

    print(f"\n2. Calm quoting, {', '.join(QUOTE_ASSETS)} pooled, per 15-minute slot")
    end = t0 + QUOTE_DAYS * 86400
    fills = []
    for asset in QUOTE_ASSETS:
        fills += [e for e in quote.run(db, asset, wide=False)["list"] if t0 <= e["t"] < end]
        A.clear_cache()
    sl = A.tally_clustered(fills)
    done = time.time() >= end
    print(line(f"{'FIRST ' + str(QUOTE_DAYS) + ' DAYS, the decision' if done else 'so far (monitoring only, NOT a decision)'}; "
               f"{len(fills)} fills in {sl['clusters']} slots", sl))
    if done:
        print("  PASS: next step is a pre-registered queue-aware fill test and the staged plan" if (sl["t_stat"] or 0) >= 2
              else "  FAIL: close calm quoting")

    slow = os.path.join(os.path.dirname(os.path.abspath(__file__)), "slow_markets.db")
    if os.path.exists(slow):
        import sqlite3
        import lip
        import weather
        sdb = sqlite3.connect(f"file:{slow}?mode=ro", uri=True)
        series = sorted({r[0] for r in sdb.execute("SELECT series FROM markets WHERE grp='lip'")})
        lip.prereg(sdb, lip.fee_types(series, os.path.join(os.path.dirname(slow), "lip_fees.json"), fetch=False))
        weather.prereg(weather.load(slow))


if __name__ == "__main__":
    main()
