#!/usr/bin/env python3
"""
weather.py - paper test of resting bids on Kalshi's daily high-temperature brackets (slow_markets.db, grp='weather').
Read-only: opens the database with mode=ro, places nothing.

THE RULE (written 2026-11-15 before any P&L of it was computed; anything else this prints is labelled post-hoc)
  Clock      every market is looked at on a 10-minute grid (unix time divisible by 600) from its first book to its close.
  Signal     taker flow of that market in the 30 minutes STRICTLY before the grid time tau:
             Y = contracts bought by yes-takers, N = contracts bought by no-takers.  The flow is one-sided when
             Y + N >= 50 contracts and |Y - N| / (Y + N) >= 0.60.
  Quote      one-sided yes buying -> rest a NO bid at the best no bid; one-sided no buying -> rest a YES bid at the
             best yes bid.  The best bid is read from the last book at or before tau (at most 300 s old, else no quote).
             Only bids between 0.02 and 0.98.  Size 10 contracts.  The order lives until tau + 600 s or the close,
             whichever is first, then the unfilled part is cancelled.
  Fill       queue-aware: we stand behind the size displayed at our price in that book.  Taker prints against our side
             at exactly our price, after tau, eat that queue first and then fill us.  A print that trades through
             our price (a worse bid on our side got hit) fills whatever is left.
  Exit       held to settlement.  Maker fee 0 (series fee_type is "quadratic": takers pay 0.07 p (1-p), makers
             nothing); a what-if line charges 0.0175 p (1-p) per contract as if the series had maker fees.
  Baseline   same clock, size, life and fill rule, but a bid on BOTH sides at every grid time, no signal.

STATISTICS  the six brackets of one city-day are one bet (exactly one settles yes), so P&L is summed per event and
            the t statistic is taken over events.  Mark-outs use the mid of the last book at or before fill + 10 / 60 min.

LIMITS      books are 2-minute snapshots: the queue and the best bid can be up to 300 s old when we "post";
            cancels ahead of us are ignored (we never move up the queue except by prints); hidden self-impact ignored.

VERDICT of the first read (2026-11-15, 23 settled city-days): THE RULE lost 3.56c a contract (event t -1.4), the
baseline 1.33c (t -1.6), fills were under water after 10 minutes at t -4 to -8, and one-sided flow did not settle
against itself.  Both are closed.  The only bias found: takers paying 5c or less lose 1.15c a contract (t -6.3).

RULE W (pre-registered 2026-11-15 from that bias; read-out: --prereg)
  Every 10 minutes, when a bracket's best NO bid is 0.97-0.99 (book at most 1200 s old), join it behind the displayed
  size until the next grid time; same fill rule as above; at most 10 contracts held per bracket; held to settlement.
  Only orders posted from 2026-11-16 04:00 UTC count.  P&L is summed per city-day.  Read ONCE at the first 60 settled
  city-days that have a fill (in close order).  Pass: event t >= 2 AND the total still positive after subtracting one
  more full loss ($9.90).  Anything else closes it; the sample is not extended.  Expect cents a day at this size.

Usage:  nice -n 15 .venv/bin/python weather.py [--db slow_markets.db] [--prereg]
"""
import argparse
import bisect
import json
import math
import os
import sqlite3
from collections import defaultdict

GRID = 600
LOOKBACK = 1800
MIN_FLOW = 50.0
MIN_IMB = 0.60
MAX_BOOK_AGE = 300
SIZE = 10.0
LO, HI = 0.02, 0.98
EPS = 1e-6


def tstat(xs):
    n = len(xs)
    if n < 2:
        return None
    m = sum(xs) / n
    v = sum((x - m) ** 2 for x in xs) / (n - 1)
    return m / math.sqrt(v / n) if v > 0 else None


def load(path):
    db = sqlite3.connect(f"file:{path}?mode=ro", uri=True)
    mk = {}
    for tk, ev, series, close_ts, result, sub in db.execute(
            "SELECT ticker, event, series, close_ts, result, sub_title FROM markets WHERE grp='weather'"):
        mk[tk] = {"event": ev, "series": series, "close": close_ts, "result": result, "sub": sub,
                  "bt": [], "by": [], "bn": [], "pr": []}
    for t, tk, yes, no in db.execute(
            "SELECT t, ticker, yes, no FROM books WHERE ticker IN (SELECT ticker FROM markets WHERE grp='weather') ORDER BY t"):
        m = mk[tk]
        y, n = json.loads(yes or "[]"), json.loads(no or "[]")
        m["bt"].append(t)
        m["by"].append(tuple(y[0]) if y else None)       # best yes bid (price, size)
        m["bn"].append(tuple(n[0]) if n else None)       # best no bid
    for tk, t, p, c, taker in db.execute(
            "SELECT ticker, t, yes_price, count, taker FROM prints WHERE ticker IN (SELECT ticker FROM markets WHERE grp='weather') ORDER BY t, trade_id"):
        mk[tk]["pr"].append((t, p, c, taker))
    for m in mk.values():
        m["pt"] = [x[0] for x in m["pr"]]
    return mk


def book_at(m, t, max_age=None):
    i = bisect.bisect_right(m["bt"], t) - 1
    if i < 0 or (max_age is not None and t - m["bt"][i] > max_age):
        return None
    return m["by"][i], m["bn"][i], m["bt"][i]


def mid_at(m, t):
    if t > m["close"]:
        return None
    b = book_at(m, t, 1800)
    if not b or not b[0] or not b[1]:
        return None
    return (b[0][0] + 1 - b[1][0]) / 2


def try_fill(m, side, price, queue, t0, t1):
    """Rest SIZE at `price` on `side` ('yes' or 'no') from t0 to t1 behind `queue`.  Returns [(t, qty)]."""
    out, left = [], SIZE
    i = bisect.bisect_right(m["pt"], t0)
    while i < len(m["pr"]) and left > EPS:
        t, p, c, taker = m["pr"][i]
        i += 1
        if t > t1:
            break
        if side == "yes":                   # we are hit by no-takers (they sell yes at our bid)
            if taker != "no":
                continue
            at, through = abs(p - price) < EPS, p < price - EPS
        else:                               # no bid at q == yes offer at 1-q, lifted by yes-takers
            if taker != "yes":
                continue
            at, through = abs(p - (1 - price)) < EPS, p > 1 - price + EPS
        if through:
            out.append((t, left))
            left = 0
        elif at:
            eat = min(queue, c)
            queue -= eat
            c -= eat
            if c > EPS:
                q = min(left, c)
                out.append((t, q))
                left -= q
    return out


def pnl_unit(side, price, result):
    win = (result == "yes") if side == "yes" else (result == "no")
    return (1 - price) if win else -price


def simulate(mk, use_signal):
    fills = []          # dict per fill
    orders = 0
    for tk, m in mk.items():
        if not m["bt"]:
            continue
        tau = (int(m["bt"][0]) // GRID + 1) * GRID
        while tau < m["close"]:
            b = book_at(m, tau, MAX_BOOK_AGE)
            if b:
                sides = []
                if use_signal:
                    lo = bisect.bisect_left(m["pt"], tau - LOOKBACK)
                    hi = bisect.bisect_left(m["pt"], tau)          # strictly before tau
                    y = sum(x[2] for x in m["pr"][lo:hi] if x[3] == "yes")
                    n = sum(x[2] for x in m["pr"][lo:hi] if x[3] == "no")
                    if y + n >= MIN_FLOW and abs(y - n) / (y + n) >= MIN_IMB:
                        sides = ["no"] if y > n else ["yes"]
                else:
                    sides = ["yes", "no"]
                for side in sides:
                    best = b[0] if side == "yes" else b[1]
                    if not best or not (LO - EPS <= best[0] <= HI + EPS):
                        continue
                    orders += 1
                    for t, q in try_fill(m, side, best[0], best[1], tau, min(tau + GRID, m["close"])):
                        fills.append({"tk": tk, "event": m["event"], "series": m["series"], "side": side,
                                      "price": best[0], "t": t, "qty": q, "result": m["result"],
                                      "ttc": m["close"] - t})
            tau += GRID
    return orders, fills


def summarize(name, mk, orders, fills):
    print(f"\n{name}: {orders} orders, {len(fills)} fills, {sum(f['qty'] for f in fills):.0f} contracts")
    st = [f for f in fills if f["result"] in ("yes", "no")]
    if not st:
        print("  no settled fills")
        return
    ev = defaultdict(float)
    evfee = defaultdict(float)
    for f in st:
        u = pnl_unit(f["side"], f["price"], f["result"])
        ev[f["event"]] += u * f["qty"]
        evfee[f["event"]] += (u - 0.0175 * f["price"] * (1 - f["price"])) * f["qty"]
    q = sum(f["qty"] for f in st)
    tot = sum(ev.values())
    xs = sorted(ev.values())
    t = tstat(xs)
    print(f"  settled: {len(st)} fills, {q:.0f} contracts, {len(ev)} city-days;  P&L ${tot:+.2f}  mean {100 * tot / q:+.2f}c/contract"
          f"  event-clustered t={t:+.2f}" if t is not None else "  t n/a")
    print(f"  city-days positive {sum(1 for x in xs if x > 0)}/{len(xs)};  best ${xs[-1]:+.2f}  worst ${xs[0]:+.2f};"
          f"  without best day ${tot - xs[-1]:+.2f}, without worst ${tot - xs[0]:+.2f}")
    tf = tstat(list(evfee.values()))
    print(f"  what-if maker fee 1.75% p(1-p): P&L ${sum(evfee.values()):+.2f}  t={tf:+.2f}")
    for side in ("yes", "no"):
        s = [f for f in st if f["side"] == side]
        if s:
            qq = sum(f["qty"] for f in s)
            pp = sum(pnl_unit(side, f["price"], f["result"]) * f["qty"] for f in s)
            print(f"    {side} bids: {qq:.0f} contracts  ${pp:+.2f}  {100 * pp / qq:+.2f}c")
    for lab, lo, hi in (("bid <= 0.10", 0, 0.105), ("0.11-0.40", 0.105, 0.405), ("0.41-0.60", 0.405, 0.605),
                        ("0.61-0.90", 0.605, 0.905), ("> 0.90", 0.905, 1.01)):
        s = [f for f in st if lo <= f["price"] < hi]
        if s:
            qq = sum(f["qty"] for f in s)
            pp = sum(pnl_unit(f["side"], f["price"], f["result"]) * f["qty"] for f in s)
            print(f"    {lab:11s}: {qq:7.0f} contracts  ${pp:+8.2f}  {100 * pp / qq:+.2f}c")
    for lab, lo, hi in (("<3h to close", 0, 3), ("3-9h", 3, 9), ("9-18h", 9, 18), (">18h", 18, 99)):
        s = [f for f in st if lo * 3600 <= f["ttc"] < hi * 3600]
        if s:
            qq = sum(f["qty"] for f in s)
            pp = sum(pnl_unit(f["side"], f["price"], f["result"]) * f["qty"] for f in s)
            print(f"    {lab:11s}: {qq:7.0f} contracts  ${pp:+8.2f}  {100 * pp / qq:+.2f}c")
    for h in (600, 3600):                       # mark-outs, all fills (settled or not)
        evm, n = defaultdict(float), 0.0
        for f in fills:
            md = mid_at(mk[f["tk"]], f["t"] + h)
            if md is None:
                continue
            val = md if f["side"] == "yes" else 1 - md
            evm[f["event"]] += (val - f["price"]) * f["qty"]
            n += f["qty"]
        if n:
            tm = tstat(list(evm.values()))
            print(f"  mark-out +{h // 60} min: {100 * sum(evm.values()) / n:+.2f}c/contract on {n:.0f} contracts"
                  f"  (event t={tm:+.2f})" if tm is not None else "")


def flow(mk):
    print("FLOW AND CALIBRATION (settled markets only for results)")
    st = {k: m for k, m in mk.items() if m["result"] in ("yes", "no")}
    events = {m["event"] for m in st.values()}
    vol = defaultdict(float)
    for m in mk.values():
        for t, p, c, taker in m["pr"]:
            vol[taker] += c
    print(f"  markets {len(mk)} ({len(st)} settled, {len(events)} city-days); taker volume: yes-buy {vol['yes']:.0f}, no-buy {vol['no']:.0f} contracts")

    def table(title, keyf, labels):
        print(f"  {title}")
        print(f"    {'bucket':14s} {'contracts':>10s} {'paid':>6s} {'won':>6s} {'gross c':>8s} {'net c':>7s} {'event t(gross)':>14s}")
        agg = defaultdict(lambda: [0.0, 0.0, 0.0, 0.0, defaultdict(float)])
        for m in st.values():
            for t, p, c, taker in m["pr"]:
                paid = p if taker == "yes" else 1 - p
                won = 1.0 if taker == m["result"] else 0.0
                k = keyf(m, t, p, taker, paid)
                if k is None:
                    continue
                a = agg[k]
                a[0] += c
                a[1] += paid * c
                a[2] += won * c
                a[3] += 0.07 * paid * (1 - paid) * c
                a[4][m["event"]] += (won - paid) * c
        for k in labels:
            if k not in agg:
                continue
            c, paid, won, fee, ev = agg[k]
            t = tstat(list(ev.values()))
            print(f"    {str(k):14s} {c:10.0f} {paid / c:6.3f} {won / c:6.3f} {100 * (won - paid) / c:+8.2f} {100 * (won - paid - fee) / c:+7.2f} "
                  f"{(f'{t:+.2f}' if t is not None else 'n/a'):>14s}")

    pb = [(0, .05), (.05, .15), (.15, .30), (.30, .50), (.50, .70), (.70, .85), (.85, .95), (.95, 1.01)]
    plab = [f"{a:.2f}-{min(b, 1):.2f}" for a, b in pb]

    def pk(paid):
        for (a, b), l in zip(pb, plab):
            if a <= paid < b:
                return l
    table("takers, all (gross = settlement minus price paid, i.e. minus the makers' result; net = after the 7% p(1-p) taker fee)",
          lambda m, t, p, tk, paid: "all", ["all"])
    table("takers by side", lambda m, t, p, tk, paid: f"buy {tk}", ["buy yes", "buy no"])
    table("takers by price paid (calibration of prints: 'paid' vs 'won')", lambda m, t, p, tk, paid: pk(paid), plab)
    table("YES-takers by yes price", lambda m, t, p, tk, paid: pk(paid) if tk == "yes" else None, plab)
    table("NO-takers by no price", lambda m, t, p, tk, paid: pk(paid) if tk == "no" else None, plab)
    tl = ["<3h", "3-9h", "9-18h", ">18h"]

    def tk_(m, t):
        h = (m["close"] - t) / 3600
        return tl[0] if h < 3 else tl[1] if h < 9 else tl[2] if h < 18 else tl[3]
    table("takers by hours to close", lambda m, t, p, tk, paid: tk_(m, t), tl)

    # mid calibration on the 10-minute grid
    agg = defaultdict(lambda: [0, 0.0, 0.0])
    for m in st.values():
        if not m["bt"]:
            continue
        tau = (int(m["bt"][0]) // GRID + 1) * GRID
        while tau < m["close"]:
            md = mid_at(m, tau)
            if md is not None:
                a = agg[pk(md)]
                a[0] += 1
                a[1] += md
                a[2] += m["result"] == "yes"
            tau += GRID
    print("  mid calibration (10-minute grid samples, heavily autocorrelated: 23 city-days, not thousands of points)")
    for l in plab:
        if l in agg:
            n, s, w = agg[l]
            print(f"    mid {l}: n={n:6d}  mean mid {s / n:.3f}  settled yes {w / n:.3f}")

    # does one-sided flow settle against itself?  the signal windows of the rule, taker side P&L after the window
    evs, n, drift = defaultdict(float), 0, 0.0
    for m in st.values():
        if not m["bt"]:
            continue
        tau = (int(m["bt"][0]) // GRID + 1) * GRID
        while tau < m["close"]:
            lo, hi = bisect.bisect_left(m["pt"], tau - LOOKBACK), bisect.bisect_left(m["pt"], tau)
            y = sum(x[2] for x in m["pr"][lo:hi] if x[3] == "yes")
            nn = sum(x[2] for x in m["pr"][lo:hi] if x[3] == "no")
            md = mid_at(m, tau)
            if md is not None and y + nn >= MIN_FLOW and abs(y - nn) / (y + nn) >= MIN_IMB:
                s = 1 if y > nn else -1
                d = s * ((1.0 if m["result"] == "yes" else 0.0) - md)       # value to the flow's side from mid at tau
                evs[m["event"]] += d
                drift += d
                n += 1
            tau += GRID
    t = tstat(list(evs.values()))
    print(f"  one-sided 30-min flow windows: {n}; settlement minus mid at the window end, signed with the flow: "
          f"{100 * drift / max(n, 1):+.2f}c per window (event t={t:+.2f}); negative = the flow settles against itself")


# ----- rule W: the pre-registered longshot-selling test (fixed 2026-11-15; see the docstring) -----
W_START = 1794801600.0      # 2026-11-16 04:00 UTC: only orders posted from here on count
W_LO, W_HI = 0.97, 0.99
W_EVENTS = 60
W_MAX_AGE = 1200            # an unchanged book is rewritten every 900 s


def rule_w(mk):
    """Join the best NO bid when it is 0.97-0.99; at most SIZE contracts held per bracket; held to settlement."""
    fills = []
    for tk, m in mk.items():
        if not m["bt"]:
            continue
        held = 0.0
        tau = max((int(m["bt"][0]) // GRID + 1) * GRID, W_START)
        while tau < m["close"] and held < SIZE - EPS:
            b = book_at(m, tau, W_MAX_AGE)
            best = b[1] if b else None
            if best and W_LO - EPS <= best[0] <= W_HI + EPS:
                for t, q in try_fill(m, "no", best[0], best[1], tau, min(tau + GRID, m["close"])):
                    q = min(q, SIZE - held)
                    if q > EPS:
                        held += q
                        fills.append({"event": m["event"], "price": best[0], "qty": q, "result": m["result"], "close": m["close"]})
            tau += GRID
    return fills


def prereg(mk):
    fills = rule_w(mk)
    print(f"\nRule W, weather longshots: NO bids at {W_LO:.2f}-{W_HI:.2f}, at most {SIZE:.0f} contracts a bracket, orders from 2026-11-16 04:00 UTC")
    unsettled = {m["event"] for m in mk.values() if m["result"] not in ("yes", "no") and m["close"] >= W_START}
    ev, closes = defaultdict(float), {}
    for f in fills:
        if f["event"] in unsettled:
            continue
        ev[f["event"]] += pnl_unit("no", f["price"], f["result"]) * f["qty"]
        closes[f["event"]] = f["close"]
    order = sorted(ev, key=lambda e: (closes[e], e))
    done = len(order) >= W_EVENTS
    xs = [ev[e] for e in order[:W_EVENTS]]
    if not xs:
        print(f"  no settled city-day with a fill yet ({len(fills)} fills waiting on settlement)")
        return
    tot, t = sum(xs), tstat(xs)
    print(f"  {'FIRST ' + str(W_EVENTS) + ' CITY-DAYS, THE DECISION' if done else f'so far, {len(xs)} of {W_EVENTS} city-days (monitoring only, NOT a decision)'}: "
          f"P&L ${tot:+.2f}, city-days with a loss {sum(1 for x in xs if x < 0)}, t {'n/a' if t is None else f'{t:+.2f}'}, "
          f"after one more full loss (-${SIZE * W_HI:.2f}) ${tot - SIZE * W_HI:+.2f}")
    if done:
        print("  PASS: next step is the staged plan (one contract on a trade-only key)" if (t or 0) >= 2 and tot - SIZE * W_HI > 0
              else "  FAIL: close the weather longshot idea; do not extend the sample")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=os.path.join(os.path.dirname(os.path.abspath(__file__)), "slow_markets.db"))
    ap.add_argument("--prereg", action="store_true", help="print only the pre-registered rule W read-out")
    a = ap.parse_args()
    mk = load(a.db)
    if a.prereg:
        prereg(mk)
        return
    flow(mk)
    o, f = simulate(mk, True)
    summarize("STRATEGY (pre-registered rule: bid against one-sided flow)", mk, o, f)
    o, f = simulate(mk, False)
    summarize("BASELINE (join the best bid on both sides, every 10 minutes)", mk, o, f)


if __name__ == "__main__":
    main()
