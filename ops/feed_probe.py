#!/usr/bin/env python3
"""
Feed probe: does a Binance / Binance.US / Kraken trade feed lead the Coinbase ticker the scanner uses?

Records every trade from each venue for --minutes, then prints feed latency, an event-study lead/lag,
cross-correlation of 250 ms returns, and trade rates.  Standalone; touches nothing in the scanner.

Usage:  .venv/bin/python ops/feed_probe.py [--minutes 10] [--out DIR] [--product BTC]
"""

import argparse
import asyncio
import json
import os
import statistics
import time

import websockets

COINBASE_WS = "wss://ws-feed.exchange.coinbase.com"
VENUES = {
    "coinbase": COINBASE_WS,
    "binance": "wss://stream.binance.com:9443/ws/{sym_lower}@trade",
    "binance_us": "wss://stream.binance.us:9443/ws/{sym_lower}@trade",
    "kraken": "wss://ws.kraken.com",
}
SYMBOLS = {  # product -> per venue symbol
    "BTC": {"coinbase": "BTC-USD", "binance": "BTCUSDT", "binance_us": "BTCUSD", "kraken": "XBT/USD"},
    "ETH": {"coinbase": "ETH-USD", "binance": "ETHUSDT", "binance_us": "ETHUSD", "kraken": "ETH/USD"},
}

records = []          # (recv_epoch, venue, price, exch_ts or None)
errors = {}


def rec(venue, price, ts):
    records.append((time.time(), venue, price, ts))


async def coinbase(sym, stop):
    async with websockets.connect(COINBASE_WS, open_timeout=10) as ws:
        await ws.send(json.dumps({"type": "subscribe", "product_ids": [sym], "channels": ["ticker"]}))
        async for raw in ws:
            if time.time() > stop:
                return
            m = json.loads(raw)
            if m.get("type") != "ticker":
                continue
            ts = None
            if m.get("time"):
                from datetime import datetime
                ts = datetime.fromisoformat(m["time"].replace("Z", "+00:00")).timestamp()
            rec("coinbase", float(m["price"]), ts)


async def binance(venue, url, sym, stop):
    async with websockets.connect(url.format(sym_lower=sym.lower()), open_timeout=10) as ws:
        async for raw in ws:
            if time.time() > stop:
                return
            m = json.loads(raw)
            if m.get("e") != "trade":
                continue
            rec(venue, float(m["p"]), m["T"] / 1000.0)      # T = trade time ms


async def kraken(sym, stop):
    async with websockets.connect(VENUES["kraken"], open_timeout=10) as ws:
        await ws.send(json.dumps({"event": "subscribe", "pair": [sym], "subscription": {"name": "trade"}}))
        async for raw in ws:
            if time.time() > stop:
                return
            m = json.loads(raw)
            if not isinstance(m, list) or len(m) < 4 or m[2] != "trade":
                continue
            for tr in m[1]:                                  # [price, volume, time, side, orderType, misc]
                rec("kraken", float(tr[0]), float(tr[2]))


async def guarded(name, coro):
    try:
        await coro
    except Exception as e:
        errors[name] = f"{type(e).__name__}: {e}"


async def collect(product, minutes):
    stop = time.time() + minutes * 60
    syms = SYMBOLS[product]
    tasks = [asyncio.create_task(c) for c in (
        guarded("coinbase", coinbase(syms["coinbase"], stop)),
        guarded("binance", binance("binance", VENUES["binance"], syms["binance"], stop)),
        guarded("binance_us", binance("binance_us", VENUES["binance_us"], syms["binance_us"], stop)),
        guarded("kraken", kraken(syms["kraken"], stop)))]
    await asyncio.wait(tasks, timeout=minutes * 60 + 2)      # a silent venue never sees `stop`: cut it off here
    for t in tasks:
        if not t.done():
            t.cancel()
    await asyncio.gather(*tasks, return_exceptions=True)


# ---------------- analysis ----------------

def pct(xs, q):
    if not xs:
        return None
    xs = sorted(xs)
    return xs[min(len(xs) - 1, int(q * len(xs)))]


def series(venue):
    return [(t, p) for t, v, p, _ in records if v == venue]


def first_move(ser, t0, direction, bps, before, after):
    """Earliest time in [t0-before, t0+after] at which `ser` had moved >= bps in `direction` relative to its
    price at t0-before.  Returns signed offset vs t0 or None."""
    lo, hi = t0 - before, t0 + after
    base = None
    for t, p in ser:
        if t < lo:
            base = p
            continue
        if base is None:
            base = p
        if t > hi:
            break
        if direction * (p - base) / base * 1e4 >= bps:
            return t - t0
    return None


def events(ser, bps=3.0, win=2.0):
    """Times at which `ser` completed a move >= bps within `win` s (first trade that completes it); 10 s refractory."""
    out, last = [], -1e9
    j = 0
    for i, (t, p) in enumerate(ser):
        while ser[j][0] < t - win:
            j += 1
        ref = ser[j][1]
        d = (p - ref) / ref * 1e4
        if abs(d) >= bps and t - last >= 10:
            out.append((t, 1 if d > 0 else -1))
            last = t
    return out


def event_study(ev_venue, others, bps=3.0, resp=1.5):
    ev = events(series(ev_venue), bps)
    lines = [f"  event venue {ev_venue}: {len(ev)} moves >= {bps} bps within 2 s"]
    for v in others:
        ser = series(v)
        if not ser:
            lines.append(f"    {v:11s} no data")
            continue
        leads = []
        for t0, d in ev:
            off = first_move(ser, t0, d, resp, 5.0, 5.0)
            if off is not None:
                leads.append(off * 1000)
        if leads:
            first = sum(x < 0 for x in leads)
            lines.append(f"    {v:11s} matched {len(leads)}/{len(ev)}  median lead {statistics.median(leads):+.0f} ms "
                         f"(p25 {pct(leads, .25):+.0f}, p75 {pct(leads, .75):+.0f})  moved first {100 * first / len(leads):.0f}%")
        else:
            lines.append(f"    {v:11s} matched 0/{len(ev)}")
    return lines


def grid_returns(ser, t0, t1, step=0.25):
    """Log returns of the last price on a step grid."""
    import math
    n = int((t1 - t0) / step)
    px, j, last = [], 0, None
    for i in range(n):
        t = t0 + (i + 1) * step
        while j < len(ser) and ser[j][0] <= t:
            last = ser[j][1]
            j += 1
        px.append(last)
    rets = []
    for a, b in zip(px, px[1:]):
        rets.append(math.log(b / a) if a and b else 0.0)
    return rets


def xcorr(a, b, max_lag):
    def corr(x, y):
        n = len(x)
        mx, my = sum(x) / n, sum(y) / n
        sx = (sum((v - mx) ** 2 for v in x)) ** .5
        sy = (sum((v - my) ** 2 for v in y)) ** .5
        return sum((p - mx) * (q - my) for p, q in zip(x, y)) / (sx * sy) if sx and sy else 0.0
    out = {}
    for lag in range(-max_lag, max_lag + 1):
        if lag >= 0:
            x, y = a[lag:], b[:len(b) - lag] if lag else b
        else:
            x, y = a[:lag], b[-lag:]
        n = min(len(x), len(y))
        out[lag] = corr(x[:n], y[:n]) if n > 10 else 0.0
    return out


def analyse(minutes, out_dir):
    lines = [f"feed probe: {len(records)} records over {minutes} min; errors: {errors or 'none'}"]
    venues = ["coinbase", "binance", "binance_us", "kraken"]
    lines.append("1. feed latency, receive - exchange timestamp (clock skew between the Pi and each venue is included):")
    for v in venues:
        lat = [(t - ts) * 1000 for t, vv, _, ts in records if vv == v and ts]
        n = len(series(v))
        if lat:
            lines.append(f"    {v:11s} n={n:6d}  p50 {pct(lat, .5):7.1f} ms  p95 {pct(lat, .95):7.1f} ms  min {min(lat):7.1f} ms")
        else:
            lines.append(f"    {v:11s} n={n:6d}  no timestamps")
    lines.append("2. event study (negative lead = that venue moved >= 1.5 bps the same way BEFORE the event venue completed its move):")
    lines += event_study("coinbase", [v for v in venues if v != "coinbase"])
    for ev in ("binance", "binance_us", "kraken"):
        if series(ev):
            lines += event_study(ev, [v for v in venues if v != ev])
    lines.append("3. cross-correlation of 250 ms log returns vs coinbase (lag > 0 means coinbase lags that venue):")
    t0 = min(t for t, *_ in records) + 5
    t1 = max(t for t, *_ in records) - 5
    cb = grid_returns(series("coinbase"), t0, t1)
    for v in venues:
        if v == "coinbase" or not series(v):
            continue
        xc = xcorr(cb, grid_returns(series(v), t0, t1), 8)
        best = max(xc, key=lambda k: xc[k])
        lines.append(f"    {v:11s} best lag {best * 250:+5d} ms  corr {xc[best]:.3f}   (lag 0 {xc[0]:.3f}, -250 {xc[-1]:.3f}, +250 {xc[1]:.3f})")
    lines.append("4. trades per second:")
    span = t1 - t0 + 10
    for v in venues:
        lines.append(f"    {v:11s} {len(series(v)) / span:6.2f}/s")
    text = "\n".join(lines)
    print(text)
    with open(os.path.join(out_dir, "feed_probe.txt"), "w") as f:
        f.write(text + "\n")
    with open(os.path.join(out_dir, "feed_probe.jsonl"), "w") as f:
        for t, v, p, ts in records:
            f.write(json.dumps({"t": t, "venue": v, "price": p, "ts": ts}) + "\n")


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("--minutes", type=float, default=10)
    ap.add_argument("--product", default="BTC")
    ap.add_argument("--out", default=".")
    args = ap.parse_args()
    asyncio.run(collect(args.product, args.minutes))
    analyse(args.minutes, args.out)
