#!/usr/bin/env python3
"""
lip.py - paper test of Kalshi's Liquidity Incentive Program on the hash-sampled grp='lip' markets recorded by
slow_scanner.py.  Read-only: opens slow_markets.db with mode=ro, places nothing.

Question: is the reward for resting N contracts a side at the best bid larger than what those quotes lose to fills?

Scoring rule (help.kalshi.com/incentive-programs/liquidity-incentive-program, read 2026-11-15):
  * one snapshot a second; on each side walk down from the best bid, whole price levels, until the cumulative
    resting size reaches Target Size: those orders qualify.  A side that never reaches Target Size has no
    qualifying orders, and a snapshot counts only if BOTH sides reach it;
  * raw score = size x Discount Factor ^ (ticks below the Reference Price), 1.0 at or above it; the Reference
    Price is the first level where cumulative size reaches Target Size / 5 (--ref fifth, Kalshi's help page)
    or the best bid (--ref best, the wording of the CFTC-filed version of this kind of programme);
  * a side's scores are normalised to sum to 1, a participant's snapshot score is yes share + no share, and the
    period reward is split by summed snapshot scores, times (counted snapshots / all snapshots).  So each side
    of each counted second carries reward / period_seconds / 2.  Programmes paying under $1.00 pay nothing.

Simulation (no look-ahead: a quote is priced from the book row at time t_k and is live on (t_k, t_k+1]):
  * at every book row we rest N contracts at the best yes bid and N at the best no bid (--back k: k ticks
    behind), behind the size displayed at that price.  The queue ahead only shrinks: by prints at our price,
    and to the displayed size when that is smaller (assumes every cancel was ahead of us: more fills, so the
    loss side is if anything overstated);
  * a print through our price fills us in full; a print at our price fills what is left after the queue;
  * after a fill at our price we rest again at the back; after a trade-through nothing rests on that side
    until the next book row (the price is stale).  A moved best bid means cancel and re-post at the back.
    --cap c: a side stops quoting once the net position on it reaches c x N contracts (0 = no cap);
  * each fill is marked to the mid 1 h and 24 h later, to the settlement value where the result is known, and
    to the last mid in the sample (settlement value if settled).  Fill P&L therefore is spread earned minus
    adverse selection.  Maker fee 0.0175 x P x (1 - P) per contract on series whose fee_type is
    quadratic_with_maker_fees (looked up once from the public API, cached in lip_fees.json).

RULE Q (pre-registered 2026-11-15, read-out: --prereg).  The first read (2026-11-10 to 11-15, 51 markets) lost money
quoting everything: the losses were news jumps and markets near their close.  Rule Q quotes N=100 a side at the best
bid, inventory cap N, only on UTC days where, at the start of the day, the market has been recorded for 72 h, its
taker volume in those 72 h is at most 1,000 contracts, and its close is more than 7 days away.  Scoring days
2026-11-17 to 2026-12-07 UTC, read ONCE on or after 2026-12-08.  Statistic: net (reward under the "fifth" reference
price, plus fill P&L marked to settlement or the last mid, minus fees) summed per market, t across markets.
Pass: t >= 2, net still positive without the best market, at least 30 markets with an eligible day.  Anything else
closes liquidity-reward quoting; the sample is not extended.  The thresholds were picked on 2-3 in-sample days
(--explore), which is why only days from 2026-11-17 count.

Usage:  nice -n 15 .venv/bin/python lip.py [--db slow_markets.db] [--n 100] [--back 0] [--ref fifth|best] [--cap 1 0] [--detail]
"""
import argparse
import bisect
import json
import math
import os
import sqlite3
import statistics
import time
from collections import defaultdict

HERE = os.path.dirname(os.path.abspath(__file__))
KALSHI = "https://api.elections.kalshi.com/trade-api/v2"
MAX_GAP = 1200.0        # a book row is trusted this long (heartbeat is 900 s); longer gaps are recorder holes
MAKER_FEE = 0.0175


def tick_at(p, structure):
    if structure == "tapered_deci_cent" and (p < 0.10 - 1e-9 or p > 0.90 - 1e-9):
        return 0.001
    return 0.01


def ticks_between(hi, lo, structure):
    """Number of price ticks from lo up to hi (hi >= lo)."""
    if structure != "tapered_deci_cent":
        return int(round((hi - lo) / 0.01))
    n, p = 0, lo
    while p < hi - 1e-9 and n < 2000:
        p = round(p + tick_at(p, structure), 4)
        n += 1
    return n


def step_down(p, k, structure):
    for _ in range(k):
        t = 0.001 if (structure == "tapered_deci_cent" and (p <= 0.10 + 1e-9 or p > 0.90 + 1e-9)) else 0.01
        p = round(p - t, 4)
    return p


def side_share(levels, our_px, n, target, disc, ref_mode, structure):
    """Our share of one side's normalised score with n contracts added at our_px; 0 if the side does not qualify
    or our level is outside the qualifying set.  levels: [[price, size], ...] best first, without us."""
    lv = [list(x) for x in levels]
    if n > 0:
        for x in lv:
            if abs(x[0] - our_px) < 1e-9:
                x[1] += n
                break
        else:
            lv.append([our_px, n])
            lv.sort(reverse=True)
    cum, qual = 0.0, []
    for p, s in lv:
        qual.append((p, s))
        cum += s
        if cum >= target - 1e-9:
            break
    if cum < target - 1e-9:
        return 0.0, False
    ref = qual[0][0]
    if ref_mode == "fifth":
        c = 0.0
        for p, s in qual:
            c += s
            if c >= target / 5 - 1e-9:
                ref = p
                break
    tot = ours = 0.0
    for p, s in qual:
        m = 1.0 if p >= ref - 1e-9 else disc ** ticks_between(ref, p, structure)
        tot += s * m
        if n > 0 and abs(p - our_px) < 1e-9:
            ours += n * m
    return (ours / tot if tot > 0 else 0.0), True


def fee_types(series, cache_path, fetch=True):
    cache = {}
    if os.path.exists(cache_path):
        with open(cache_path) as f:
            cache = json.load(f)
    todo = [s for s in series if s not in cache]
    if todo and fetch:
        import httpx
        c = httpx.Client(timeout=15, headers={"User-Agent": "slow-market-recorder/1.0 (read-only research)"})
        for s in todo:
            for attempt in range(3):
                time.sleep(1.6)
                try:
                    r = c.get(f"{KALSHI}/series/{s}")
                    if r.status_code == 429:
                        time.sleep(30)
                        continue
                    if r.status_code == 200:
                        cache[s] = r.json()["series"].get("fee_type")
                    else:
                        cache[s] = None
                    break
                except Exception:
                    continue
        with open(cache_path, "w") as f:
            json.dump(cache, f, indent=0, sort_keys=True)
    return cache


class Market:
    def __init__(self, db, row):
        (self.ticker, self.series, self.title, self.structure, self.close_ts, self.result, self.settled_ts) = row
        self.structure = self.structure or "linear_cent"
        self.books = [(t, json.loads(y or "[]"), json.loads(n or "[]")) for t, y, n in
                      db.execute("SELECT t, yes, no FROM books WHERE ticker=? ORDER BY t", (self.ticker,))]
        self.prints = db.execute("SELECT t, yes_price, count, taker FROM prints WHERE ticker=? ORDER BY t",
                                 (self.ticker,)).fetchall()
        self.programs = db.execute("SELECT id, reward, target_size, discount, start_ts, end_ts FROM programs "
                                   "WHERE market_ticker=? AND type='liquidity'", (self.ticker,)).fetchall()
        self.bt = [b[0] for b in self.books]
        self.mids = [self._mid(b) for b in self.books]

    @staticmethod
    def _mid(b):
        bid = b[1][0][0] if b[1] else 0.0
        ask = 1.0 - b[2][0][0] if b[2] else 1.0
        return (bid + ask) / 2

    def settle_value(self):
        return {"yes": 1.0, "no": 0.0}.get(self.result)

    def mid_at(self, t):
        """Yes mid from the last book row at or before t; the settlement value once the market has closed with a
        known result; None when the sample has no information for t."""
        last = self.bt[-1] if self.bt else None
        sv = self.settle_value()
        if sv is not None and self.close_ts and t >= self.close_ts:
            return sv
        if last is None or t > last + MAX_GAP:
            return sv if (sv is not None and t > last) else None
        i = bisect.bisect_right(self.bt, t) - 1
        return self.mids[i] if i >= 0 else None

    def final_mark(self):
        sv = self.settle_value()
        return sv if sv is not None else (self.mids[-1] if self.mids else None)


def simulate(m, n, back, ref_mode, maker_fee, cap=None, active=None):
    """Returns the per-market dict.  Sides: 'yes' = our yes bid, 'no' = our no bid.
    active(t): when given, quotes rest (and reward accrues) only at book rows where it is true; inventory is kept."""
    out = {"ticker": m.ticker, "title": m.title, "secs": 0.0, "reward": 0.0, "reward_by_prog": defaultdict(float),
           "pool": 0.0, "qual_secs": 0.0, "fills": [], "fees": 0.0, "collateral_sum": 0.0, "share_sum": 0.0, "pos_sum": 0.0, "pos_max": 0.0}
    q = {"yes": None, "no": None}       # side -> [price, queue_ahead, remaining, displayed size at the row]
    pos = 0.0                           # net yes contracts held (no contracts count negative)
    pi = 0
    P = m.prints
    for k, (t, ybook, nbook) in enumerate(m.books):
        t_next = m.books[k + 1][0] if k + 1 < len(m.books) else t
        if m.close_ts:
            t_next = min(t_next, m.close_ts)
        dt = max(0.0, min(t_next - t, MAX_GAP))
        live_to = t + dt
        if active is not None and not active(t):
            q = {"yes": None, "no": None}
            continue
        # ----- quotes from this book row only -----
        for side, book in (("yes", ybook), ("no", nbook)):
            if not book:
                q[side] = None
                continue
            px = step_down(book[0][0], back, m.structure) if back else book[0][0]
            if px < 0.01 - 1e-9 and m.structure != "tapered_deci_cent" or px <= 0:
                q[side] = None
                continue
            shown = next((s for p, s in book if abs(p - px) < 1e-9), 0.0)
            room = n if cap is None else max(0.0, min(n, cap - (pos if side == "yes" else -pos)))
            if room <= 1e-9:
                q[side] = None                                 # inventory cap: stop adding on this side
                continue
            cur = q[side]
            if cur is None or abs(cur[0] - px) > 1e-9 or cur[2] <= 1e-9:
                q[side] = [px, shown, room, shown]             # new price or refilled: back of the queue
            else:
                cur[1], cur[3] = min(cur[1], shown), shown     # cancels ahead of us
                cur[2] = min(cur[2], room)
        # ----- reward for (t, live_to] -----
        if dt > 0:
            out["secs"] += dt
            for pid, reward, target, disc, s_ts, e_ts in m.programs:
                lo, hi = max(t, s_ts), min(live_to, e_ts)
                if hi <= lo or e_ts <= s_ts:
                    continue
                rate = reward / (e_ts - s_ts)
                out["pool"] += rate * (hi - lo)
                sh = {}
                ok = True
                for side, book in (("yes", ybook), ("no", nbook)):
                    cur = q[side]
                    sh[side], qual = side_share(book, cur[0] if cur else 0.0, cur[2] if cur else 0, target, disc, ref_mode, m.structure)
                    ok = ok and qual
                if ok:
                    out["qual_secs"] += hi - lo
                    got = rate * (hi - lo) * (sh["yes"] + sh["no"]) / 2
                    out["reward"] += got
                    out["reward_by_prog"][pid] += got
                    out["share_sum"] += (hi - lo) * (sh["yes"] + sh["no"]) / 2
            out["collateral_sum"] += dt * sum(c[0] * c[2] for c in q.values() if c)
            out["pos_sum"] += dt * abs(pos)
            out["pos_max"] = max(out["pos_max"], abs(pos))
        # ----- fills from prints in (t, live_to] -----
        while pi < len(P) and P[pi][0] <= t:
            pi += 1
        while pi < len(P) and P[pi][0] <= live_to:
            pt, yp, cnt, taker = P[pi]
            pi += 1
            side = "yes" if taker == "no" else "no"            # a taker buying NO hits resting yes bids
            cur = q[side]
            if cur is None or cur[2] <= 1e-9:
                continue
            hit_px = yp if side == "yes" else round(1.0 - yp, 4)
            through = hit_px < cur[0] - 1e-9
            if through:
                got = cur[2]                                   # traded through our level
            elif abs(hit_px - cur[0]) < 1e-9:
                eat = min(cur[1], cnt)
                cur[1] -= eat
                got = min(cur[2], cnt - eat)
            else:
                continue
            if got <= 1e-9:
                continue
            yes_px = cur[0] if side == "yes" else round(1.0 - cur[0], 4)
            fee = maker_fee * got * cur[0] * (1 - cur[0])
            out["fees"] += fee
            out["fills"].append({"t": pt, "side": side, "px": cur[0], "yes_px": yes_px, "qty": got, "fee": fee})
            cur[2] -= got
            pos += got if side == "yes" else -got
            if cur[2] <= 1e-9 and not through:
                # rest again at the back of the level as last displayed; after a trade-through the price is
                # stale, so nothing rests on this side until the next book row
                room = n if cap is None else max(0.0, min(n, cap - (pos if side == "yes" else -pos)))
                q[side] = [cur[0], cur[3], room, cur[3]] if room > 1e-9 else None
    # ----- marks -----
    sv, fm = m.settle_value(), m.final_mark()
    for f in out["fills"]:
        sgn = 1.0 if f["side"] == "yes" else -1.0
        for name, mark in (("m1h", m.mid_at(f["t"] + 3600)), ("m24h", m.mid_at(f["t"] + 86400)), ("settle", sv), ("last", fm)):
            f[name] = None if mark is None else sgn * (mark - f["yes_px"]) * f["qty"]
    out["reward_paid"] = sum(v for v in out["reward_by_prog"].values() if v >= 1.0)
    return out


def tstat(xs):
    xs = [x for x in xs if x is not None]
    if len(xs) < 2:
        return None
    sd = statistics.stdev(xs)
    return statistics.mean(xs) / (sd / math.sqrt(len(xs))) if sd > 0 else None


def pct(xs, p):
    xs = sorted(xs)
    if not xs:
        return float("nan")
    i = (len(xs) - 1) * p
    lo, hi = int(math.floor(i)), int(math.ceil(i))
    return xs[lo] + (xs[hi] - xs[lo]) * (i - lo)


def run(db, n, back, ref_mode, fees, detail=False, quiet=False, cap=None):
    rows = db.execute("SELECT ticker, series, title, tick, close_ts, result, settled_ts FROM markets WHERE grp='lip' ORDER BY ticker").fetchall()
    res = []
    for r in rows:
        m = Market(db, r)
        if len(m.books) < 2:
            continue
        mf = MAKER_FEE if (fees.get(m.series) or "").endswith("maker_fees") else 0.0
        o = simulate(m, n, back, ref_mode, mf, cap=None if cap is None else cap * n)
        o["maker_fee"] = mf > 0
        o["settled"] = m.result
        res.append(o)
    out = []
    for o in res:
        days = o["secs"] / 86400
        if days <= 0:
            continue
        d = {"ticker": o["ticker"], "days": days, "pool_day": o["pool"] / days, "reward_day": o["reward_paid"] / days,
             "reward_raw_day": o["reward"] / days, "share": o["share_sum"] / o["secs"],
             "qual": o["qual_secs"] / o["secs"], "fills": len(o["fills"]), "qty": sum(f["qty"] for f in o["fills"]),
             "fees_day": o["fees"] / days, "collateral": o["collateral_sum"] / o["secs"], "settled": o["settled"],
             "cost_filled": sum(f["qty"] * f["px"] for f in o["fills"]), "maker_fee": o["maker_fee"],
             "pos_mean": o["pos_sum"] / o["secs"], "pos_max": o["pos_max"]}
        for k in ("m1h", "m24h", "last"):
            v = [f[k] for f in o["fills"] if f[k] is not None]
            d[k + "_day"] = sum(v) / days
            d[k + "_n"] = len(v)
        d["settle_pnl"] = sum(f["settle"] for f in o["fills"]) if o["settled"] else None
        d["net_last_day"] = d["reward_day"] + d["last_day"] - d["fees_day"]
        d["net_24h_day"] = d["reward_day"] + d["m24h_day"] - d["fees_day"]
        d["net_1h_day"] = d["reward_day"] + d["m1h_day"] - d["fees_day"]
        out.append(d)
    if quiet:
        return out
    k = len(out)
    print(f"\n=== N={n} a side, {back} tick(s) behind the best bid, reference price = {ref_mode}, "
          f"inventory cap {'none' if cap is None else f'{cap:g} x N'}; {k} markets, "
          f"{sum(d['days'] for d in out):.0f} market-days ===")
    if detail:
        print(f"{'ticker':38s} {'days':>5s} {'pool/d':>7s} {'qual%':>6s} {'share%':>7s} {'rew/d':>7s} {'fills':>5s} {'qty':>7s} "
              f"{'1h/d':>7s} {'24h/d':>7s} {'last/d':>8s} {'fee/d':>6s} {'net/d':>8s} {'coll$':>6s}")
        for d in sorted(out, key=lambda d: d["net_last_day"]):
            print(f"{d['ticker'][:38]:38s} {d['days']:5.1f} {d['pool_day']:7.2f} {100 * d['qual']:6.1f} {100 * d['share']:7.2f} "
                  f"{d['reward_day']:7.2f} {d['fills']:5d} {d['qty']:7.0f} {d['m1h_day']:+7.2f} {d['m24h_day']:+7.2f} "
                  f"{d['last_day']:+8.2f} {d['fees_day']:6.2f} {d['net_last_day']:+8.2f} {d['collateral']:6.0f}")

    def dist(key, label):
        xs = [d[key] for d in out]
        t = tstat(xs)
        print(f"  {label:44s} mean {statistics.mean(xs):+8.3f}  median {pct(xs, .5):+7.3f}  p10 {pct(xs, .1):+8.3f}  "
              f"p90 {pct(xs, .9):+7.3f}  sum {sum(xs):+9.2f}  t {'n/a' if t is None else f'{t:+.2f}'}")
    print("  per market, dollars per market-day (t clustered by market):")
    dist("pool_day", "pool on offer")
    dist("reward_day", "reward earned (programmes >= $1)")
    dist("reward_raw_day", "reward before the $1 minimum")
    dist("m1h_day", "fill P&L marked to mid +1 h")
    dist("m24h_day", "fill P&L marked to mid +24 h")
    dist("last_day", "fill P&L marked to last mid / settlement")
    dist("fees_day", "maker fees")
    dist("net_1h_day", "NET, fills marked +1 h")
    dist("net_24h_day", "NET, fills marked +24 h")
    dist("net_last_day", "NET, fills marked to last mid / settlement")
    st = [d for d in out if d["settled"]]
    if st:
        sp = sum(d["settle_pnl"] for d in st)
        rw = sum(d["reward_day"] * d["days"] for d in st)
        fe = sum(d["fees_day"] * d["days"] for d in st)
        print(f"  settled markets only ({len(st)}): reward ${rw:.2f}, fill P&L to settlement ${sp:+.2f}, fees ${fe:.2f}, "
              f"net ${rw + sp - fe:+.2f}; t on per-market net "
              f"{tstat([d['reward_day'] * d['days'] + d['settle_pnl'] - d['fees_day'] * d['days'] for d in st]) or float('nan'):+.2f}")
    tot = sorted((d["net_last_day"] * d["days"] for d in out))
    s = sum(tot)
    print(f"  totals over the sample: reward ${sum(d['reward_day'] * d['days'] for d in out):.2f}, fill P&L(last) "
          f"${sum(d['last_day'] * d['days'] for d in out):+.2f}, fees ${sum(d['fees_day'] * d['days'] for d in out):.2f}, net ${s:+.2f}; "
          f"best market ${tot[-1]:+.2f}, worst ${tot[0]:+.2f}, net without best ${s - tot[-1]:+.2f}, without worst ${s - tot[0]:+.2f}; "
          f"{sum(1 for x in tot if x > 0)} of {k} markets positive")
    print(f"  fills {sum(d['fills'] for d in out)} ({sum(d['qty'] for d in out):.0f} contracts, ${sum(d['cost_filled'] for d in out):.0f} bought); "
          f"markets with no fill {sum(1 for d in out if not d['fills'])}; mean share of pool {100 * statistics.mean(d['share'] for d in out):.2f}%, "
          f"both sides qualify {100 * statistics.mean(d['qual'] for d in out):.0f}% of the time; resting collateral per market "
          f"mean ${statistics.mean(d['collateral'] for d in out):.0f}, all markets ${sum(d['collateral'] for d in out):.0f}; "
          f"inventory (contracts, worst case $1 each) mean {statistics.mean(d['pos_mean'] for d in out):.0f}, "
          f"largest {max(d['pos_max'] for d in out):.0f}")
    return out


# ----- rule Q: the pre-registered quiet-market test (fixed 2026-11-15, before any of its scoring data existed) -----
def _utc(y, mo, d):
    import calendar
    return float(calendar.timegm((y, mo, d, 0, 0, 0)))


Q_RULE = {
    "start": _utc(2026, 11, 17),    # first scoring day (UTC); nothing before it counts
    "days": 21,                     # scoring days; read once, on or after start + days
    "n": 100, "cap": 1.0, "back": 0, "ref": "fifth",
    "lookback": 72 * 3600,          # a market must have been recorded this long before a scoring day
    "max_vol": 1000.0,              # taker contracts in the lookback at or under this = quiet (10 x N)
    "min_to_close": 7 * 86400,      # and its close must be further away than this at the start of the day
    "min_markets": 30,              # fewer markets with an eligible day = no verdict, closed
}


def quiet_days(m, rule, t_from, t_to):
    """UTC day starts in [t_from, t_to) on which the market is quoted.  Uses only what was known at the day start."""
    out = set()
    if not m.bt:
        return out
    pt = [p[0] for p in m.prints]
    cum = [0.0]
    for p in m.prints:
        cum.append(cum[-1] + p[2])
    d = t_from
    while d < t_to:
        if m.bt[0] <= d - rule["lookback"] and (m.close_ts is None or m.close_ts > d + rule["min_to_close"]):
            vol = cum[bisect.bisect_left(pt, d)] - cum[bisect.bisect_left(pt, d - rule["lookback"])]
            if vol <= rule["max_vol"] + 1e-9:
                out.add(d)
        d += 86400
    return out


def quiet_run(db, fees, rule, t_from, t_to, ref=None):
    """Per-market totals of rule Q over the scoring days in [t_from, t_to)."""
    res = []
    for r in db.execute("SELECT ticker, series, title, tick, close_ts, result, settled_ts FROM markets WHERE grp='lip' ORDER BY ticker").fetchall():
        m = Market(db, r)
        if len(m.books) < 2:
            continue
        days = quiet_days(m, rule, t_from, t_to)
        if not days:
            continue
        mf = MAKER_FEE if (fees.get(m.series) or "").endswith("maker_fees") else 0.0
        o = simulate(m, rule["n"], rule["back"], ref or rule["ref"], mf, cap=rule["cap"] * rule["n"],
                     active=lambda t: (t // 86400) * 86400 in days)
        fill = sum(f["last"] for f in o["fills"] if f["last"] is not None)
        res.append({"ticker": m.ticker, "days": o["secs"] / 86400, "reward": o["reward_paid"], "fill": fill, "fees": o["fees"],
                    "net": o["reward_paid"] + fill - o["fees"], "fills": len(o["fills"]),
                    "collateral": o["collateral_sum"] / o["secs"] if o["secs"] else 0.0})
    return res


def quiet_line(res):
    if not res:
        return "no market had an eligible day"
    nets = sorted(r["net"] for r in res)
    tot, md = sum(nets), sum(r["days"] for r in res)
    t = tstat(nets)
    return (f"{len(res)} markets, {md:.0f} market-days: reward ${sum(r['reward'] for r in res):.2f}, fills ${sum(r['fill'] for r in res):+.2f} "
            f"({sum(r['fills'] for r in res)}), fees ${sum(r['fees'] for r in res):.2f}, NET ${tot:+.2f} (${tot / md if md else 0:+.3f} per market-day), "
            f"t by market {'n/a' if t is None else f'{t:+.2f}'}; without best ${tot - nets[-1]:+.2f}, worst market ${nets[0]:+.2f}; "
            f"collateral ${sum(r['collateral'] for r in res):.0f}")


def prereg(db, fees, now=None):
    rule, now = Q_RULE, now or time.time()
    t0, t1 = rule["start"], rule["start"] + rule["days"] * 86400
    done = now >= t1
    print(f"\nRule Q, quiet-market liquidity rewards: scoring days {time.strftime('%Y-%m-%d', time.gmtime(t0))} to "
          f"{time.strftime('%Y-%m-%d', time.gmtime(t1 - 86400))} UTC, N={rule['n']:g} a side, at most {rule['max_vol']:g} taker contracts "
          f"in the prior 72 h, close more than 7 days away")
    if now < t0:
        print("  scoring has not started")
        return
    res = quiet_run(db, fees, rule, t0, min(t1, now))
    print(f"  {'THE DECISION' if done else 'so far (monitoring only, NOT a decision)'}: {quiet_line(res)}")
    print(f"  context, reference price = best bid: {quiet_line(quiet_run(db, fees, rule, t0, min(t1, now), ref='best'))}")
    print(f"  context, no volume filter (close > 7 days only): {quiet_line(quiet_run(db, fees, dict(rule, max_vol=1e12), t0, min(t1, now)))}")
    if done:
        nets = sorted(r["net"] for r in res)
        t = tstat(nets) or 0.0
        if len(res) < rule["min_markets"]:
            print(f"  NO VERDICT: fewer than {rule['min_markets']} markets had an eligible day; closed, do not extend")
        elif t >= 2 and sum(nets) - nets[-1] > 0:
            print("  PASS: next step is the staged plan (shadow quotes, then the smallest live size on a trade-only key)")
        else:
            print("  FAIL: close liquidity-reward quoting; do not extend the sample")


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--db", default=os.path.join(HERE, "slow_markets.db"))
    ap.add_argument("--n", type=float, nargs="*", default=[100, 1000])
    ap.add_argument("--back", type=int, nargs="*", default=[0])
    ap.add_argument("--ref", nargs="*", default=["fifth", "best"])
    ap.add_argument("--cap", type=float, nargs="*", default=[1.0, 0.0], help="inventory cap in multiples of N; 0 = none")
    ap.add_argument("--detail", action="store_true")
    ap.add_argument("--no-fetch", action="store_true", help="do not look up missing series fee types")
    ap.add_argument("--prereg", action="store_true", help="print only the pre-registered rule Q read-out")
    ap.add_argument("--explore", action="store_true", help="in-sample look at rule Q thresholds on days before its start")
    a = ap.parse_args()
    db = sqlite3.connect(f"file:{os.path.abspath(a.db)}?mode=ro", uri=True)
    series = sorted({r[0] for r in db.execute("SELECT series FROM markets WHERE grp='lip'")})
    fees = fee_types(series, os.path.join(HERE, "lip_fees.json"), fetch=not a.no_fetch)
    mk = sum(1 for s in series if (fees.get(s) or "").endswith("maker_fees"))
    if a.prereg:
        prereg(db, fees)
        return
    if a.explore:
        lo = db.execute("SELECT MIN(t) FROM books").fetchone()[0]
        t_from = (lo // 86400 + 1) * 86400
        for q in (0, 10, 50, 200, 1000, 1e12):
            for mtc in (0, 7 * 86400):
                rule = dict(Q_RULE, max_vol=q, min_to_close=mtc)
                print(f"  max_vol {q:g}, close > {mtc // 86400} d: {quiet_line(quiet_run(db, fees, rule, t_from, Q_RULE['start']))}")
        return
    print(f"{len(series)} series; fee types known for {sum(1 for s in series if fees.get(s))}, maker fees on {mk}")
    t0, t1 = db.execute("SELECT MIN(t), MAX(t) FROM books WHERE ticker IN (SELECT ticker FROM markets WHERE grp='lip')").fetchone()
    print(f"book rows span {(t1 - t0) / 86400:.1f} days")
    for n in a.n:
        for back in a.back:
            for ref in a.ref:
                for cap in a.cap:
                    run(db, n, back, ref, fees, detail=a.detail, cap=cap or None)


if __name__ == "__main__":
    main()
