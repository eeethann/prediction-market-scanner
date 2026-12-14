#!/usr/bin/env python3
"""
Summarize btc_scanner.db (collector v4).  Per asset, then all assets combined:
  1. coverage, quote freshness, Kalshi trade volume
  2. FOLLOW THE LEADER on Kalshi (taker; reference only): paper (0 s) vs honest (1 s latency) entries
  3. MAKER (the headline): rest a limit order instead of lifting the ask; strict fills, cancel rule, maker fee,
     per-day P&L, fills needed for t = 2
  4. persistent DISAGREEMENT trade (latency-proof)
  5. reference-move trigger (Coinbase / Pyth moved, Kalshi had not)
  6. settlement (and Kalshi vs Polymarket mismatches for crypto), hedge summary for crypto
  7. ideas under test, judged only on data since analysis.IDEAS_SINCE:
       calib.py  Kalshi calibration grid, Brier vs the fair-value model, favourite (85-95c) taker
       arb.py    cross-venue hedge readout: how often both legs sum under $1, episodes, quote age, mismatch risk
       fade.py   adverse-selection diagnostic on the maker fills, and the overreaction fade (maker, hold / scalp)
  9-12. second batch (2026-11-03), same rule:
       lastmin.py  last-minute favourite with the 60-s settlement-average projection (taker, 90-98c)
       quote.py    calm-minute two-sided quoting around the leader's mid (maker), hold and unwind
       openlag.py  window-open staleness: spot vs strike in the first 60 s, taker and maker
       btclead.py  BTC's spot move as the leader for the ETH/SOL/XRP books (printed once, merged, in ALL)

Usage:  python report.py [--asset BTC] [--db PATH] [--latency 1.0] [--move 0.10] [--edge 0.05]
                         [--margin 0.02] [--maker-fee 0] [--no-cancel] [--skip-first 1] [--persist 10]
                         [--min-size 100] [--all-signals]
"""

import argparse
import os
import time

import analysis as A
import arb
import btclead
import calib
import fade
import lastmin
import openlag
import quote

HERE = os.path.dirname(os.path.abspath(__file__))
_parts = {"calib": [], "arb": [], "fade": [], "adverse": [], "lastmin": [], "quote": [], "openlag": [], "btclead": []}    # per-asset idea results, merged for ALL
ap = argparse.ArgumentParser()
ap.add_argument("--db", default=os.environ.get("BTC_SCANNER_DB", os.path.join(HERE, "btc_scanner.db")))
ap.add_argument("--asset", default=None, help="BTC, ETH, SOL, XRP, GOLD, WTI; default = each asset then combined")
ap.add_argument("--min-size", type=float, default=A.MIN_SIZE)
ap.add_argument("--latency", type=float, default=A.LATENCY, help="seconds between signal and our fill (honest case)")
ap.add_argument("--move", type=float, default=0.10, help="leader P(up) jump within 5 s that defines a signal")
ap.add_argument("--edge", type=float, default=0.05, help="Kalshi must still be this far behind the leader")
ap.add_argument("--margin", type=float, default=A.MAKER["margin"], help="maker: rest the order this far below the leader's price")
ap.add_argument("--maker-fee", type=float, default=A.MAKER_FEE_RATE, help="maker fee rate (0 standard, 0.0175 non-standard series)")
ap.add_argument("--no-cancel", action="store_true", help="maker: leave the order resting even if the leader reverts")
ap.add_argument("--skip-first", type=int, default=A.MAKER["skip_first"], help="maker: fill must print this many seconds after placement")
ap.add_argument("--persist", type=int, default=10, help="disagreement must last this many seconds")
ap.add_argument("--target", type=float, default=0.03, help="scalp exit once Kalshi's mid moves this far our way")
ap.add_argument("--all-signals", action="store_true", help="count every signal, not just the first per window")
args = ap.parse_args()
db = A.connect(args.db)


def pct(n, d):
    return f"{100 * n / d:6.2f}%" if d else "   n/a"


def f(v, d=4):
    return "n/a" if v is None else f"{v:+.{d}f}"


def tline(label, T, pnl="pnl"):
    if not T["trades"]:
        return f"  {label:34s} no trades"
    roi = T["roi"] if pnl == "pnl" else T["scalp_roi"]
    wins = T["wins"] if pnl == "pnl" else T["scalp_wins"]
    per = T["per_trade"] if pnl == "pnl" else T["scalp_per_trade"]
    pv = T["pnl"] if pnl == "pnl" else T["scalp_pnl"]
    ts = T.get("t_stat") if pnl == "pnl" else T.get("scalp_t")
    return (f"  {label:34s} n={T['trades']:4d} wins={wins:4d}  P&L ${pv:+7.2f} on ${T['cost']:7.2f}  "
            f"ROI {roi:+7.2f}%  per trade {per:+.4f}  t={'n/a' if ts is None else f'{ts:+.2f}'}")


def bucket_table(title, rows):
    print(f"    {title}")
    for r in rows:
        if r["trades"]:
            ts = r["t_stat"]
            print(f"      {r['label']:16s} n={r['trades']:3d} wins={r['wins']:3d} P&L ${r['pnl']:+6.2f} ROI {r['roi']:+7.1f}%"
                  f"  t={'n/a' if ts is None else f'{ts:+.2f}'}")
        else:
            print(f"      {r['label']:16s} none")


def section(asset):
    label = asset or "ALL ASSETS"
    c = A.coverage(db, asset)
    if not c["checks"]:
        print(f"\n##### {label}: no data yet")
        return
    poly = A.has_poly(db, asset)
    kinds = A.asset_kinds(db)
    print(f"\n{'#' * 78}\n##### {label}" + (f"  ({kinds.get(asset)})" if asset else "") + f"\n{'#' * 78}")
    print(f"Period: {c['first'][:19]}  ->  {c['last'][:19]}  ({c['hours']} h)   windows {c['windows']}   "
          f"snapshots {c['checks']}   ticks {c['ticks']}   ref rows {c['spot_rows']}")
    print(f"Kalshi trades recorded: {c['trades']:,} prints, {c['contracts']:,} contracts, in {c['trade_windows']} windows")
    g = A.gap_stats(db, args.min_size, A.PERSIST, asset)
    ka, pa, kmax, pmax = g["quote_age"]
    print("Quote age at snapshot (s): Kalshi avg %s max %s" % (f"{ka:.1f}" if ka is not None else "n/a", f"{kmax:.0f}" if kmax is not None else "n/a")
          + (f" | Polymarket avg {pa:.1f} max {pmax:.0f}" if pa is not None else ""))
    lat = A.feed_latency(db, asset)
    if lat:
        print("Feed latency, last hour (message time -> received), p50/p95 s: " + "  ".join(
            f"{k} {v['p50']}/{v['p95']}" for k, v in sorted(lat.items())))
    if asset and kinds.get(asset) == "commodity":
        sig = A.sigma_per_sec(db, asset)
        print(f"Reference volatility: {'no reference feed yet (set PYTH_API_KEY)' if sig is None else f'{100 * sig * 60 ** 0.5:.4f}% per sqrt(minute); ref-move trigger {A.ref_move_threshold(db, asset):.3f}% in 5 s'}")

    kw = dict(move=args.move, edge=args.edge, min_size=args.min_size, target=args.target)
    print(f"\n--- 1. FOLLOW THE LEADER on Kalshi (taker, reference only: dead at 1 s latency): leader P(up) jumped >= {args.move:.2f} in 5 s, Kalshi >= {args.edge:.2f} behind ---")
    paper = A.simulate_lag(db, "leader", asset, all_signals=args.all_signals, latency=0.0, **kw)
    real = A.simulate_lag(db, "leader", asset, all_signals=args.all_signals, latency=args.latency, **kw)
    print(f"  signals {paper['events']}   Kalshi followed within 60 s {paper['followed']} {pct(paper['followed'], paper['events'])}"
          f"   median lag {paper['median_lag']} s   with size {paper['signals']}   settled trades {paper['trades']}"
          f"   ({'all signals' if args.all_signals else 'first per window'})")
    print(tline("paper (fill at the quote we saw)", paper))
    print(tline(f"honest ({args.latency:.0f} s later), hold", real))
    print(tline(f"honest ({args.latency:.0f} s later), scalp", real, "scalp_pnl"))
    if real["trades"]:
        print(f"  average slip after {args.latency:.0f} s: {real['avg_slip']:+.3f} per contract")
        L = real["list"]
        bucket_table("honest hold, by how far Kalshi was behind:",
                     A.buckets(L, "kalshi_behind", [0.05, 0.08, 0.12, 0.2, 1.0], ["0.05-0.08", "0.08-0.12", "0.12-0.20", "0.20+"]))
        bucket_table("honest hold, by seconds left in the window:",
                     A.buckets(L, "secs_left", [30, 120, 300, 600, 901], ["30-120 s", "120-300 s", "300-600 s", "600-900 s"]))
        bucket_table("honest hold, by entry price:",
                     A.buckets(L, "price", [0.05, 0.3, 0.5, 0.7, 0.951], ["0.05-0.30", "0.30-0.50", "0.50-0.70", "0.70-0.95"]))
        for e in L[-6:]:
            print(f"    {e['asset']} {time.strftime('%m-%d %H:%M', time.gmtime(e['t']))}Z leader {e['leader']:.2f} vs Kalshi {e['kalshi_mid']:.2f}"
                  f" -> {e['side']} @ {e['price']:.2f} (paper {e['paper_price']:.2f}, {e['size']:.0f} showing)"
                  f"  settled {'UP' if e['kalshi_up'] else 'DOWN'}  hold {e['pnl']:+.3f}  scalp {e['scalp_pnl']:+.3f}"
                  + (f" ({e['scalp_secs']}s)" if e['scalp_secs'] is not None else ""))

    print(f"\n--- 2. MAKER (headline, parameters frozen {A.FROZEN_SINCE}): bid {args.margin:.2f} under the leader, filled only if "
          f"traded through >= {args.skip_first} s after placement, {'cancel if the leader reverts' if not args.no_cancel else 'never cancelled'}, "
          f"maker fee {args.maker_fee:g}, hold ---")
    M = A.simulate_maker(db, asset, move=args.move, edge=args.edge, margin=args.margin, latency=args.latency,
                         skip_first=args.skip_first, cancel=not args.no_cancel, fee_rate=args.maker_fee)
    if not M["windows_with_trades"]:
        print("  no Kalshi trade data yet (collector v4 records it from now on)")
    else:
        print(f"  windows with trade data {M['windows_with_trades']}   orders {M['orders']}   filled {M['fills']}"
              f" ({M['fill_rate']}%)   cancelled before a fill {M['cancelled']}")
        print(tline("filled orders, hold", M))
        if M["trades"]:
            print(f"  mean per contract {M['per_trade']:+.4f} +/- {f(M['ci95'])} (95%)   TOTAL fills for t=2 at this mean (planning only): "
                  f"{M['need_for_t2'] if M['need_for_t2'] else 'n/a'}")
            C, L = M.get("cancel_second") or {}, M.get("live") or {}
            if C.get("trades"):
                print(f"  if prints in the cancel second also fill: {C['trades']} fills  ${C['pnl']:+.2f}  "
                      f"per fill {f(C['per_trade'])}  t={f(C['t_stat'], 2)}")
            if L.get("have_px"):
                print(f"  DECISION COLUMN (order live +{L['order_lat']}s, cancel +{L['cancel_lat']}s, post-only, from trade_px): "
                      f"{L['fills']} fills of {L['orders']} orders ({L['rejected']} rejected)  ${L['pnl']:+.2f}  "
                      f"per fill {f(L['per_trade'])}  t={f(L['t_stat'], 2)}   read once at {L['eval_fills']} fills")
            print("  by day: " + "  ".join(f"{d['day'][5:]} n={d['trades']} ${d['pnl']:+.2f}" for d in M["by_day"]))
            L = M["list"]
            bucket_table("maker hold, by bid price:",
                         A.buckets(L, "bid", [0.05, 0.3, 0.5, 0.7, 0.951], ["0.05-0.30", "0.30-0.50", "0.50-0.70", "0.70-0.95"]))
            bucket_table("maker hold, by seconds left in the window:",
                         A.buckets(L, "secs_left", [30, 120, 300, 600, 901], ["30-120 s", "120-300 s", "300-600 s", "600-900 s"]))
            bucket_table("maker hold, by how far Kalshi was behind:",
                         A.buckets(L, "kalshi_behind", [0.05, 0.08, 0.12, 0.2, 1.0], ["0.05-0.08", "0.08-0.12", "0.12-0.20", "0.20+"]))
        for e in M["list"][-5:]:
            print(f"    {e['asset']} {time.strftime('%m-%d %H:%M', time.gmtime(e['t']))}Z {e['side']} bid {e['bid']:.2f}"
                  f" (ask was {e['ask_then']:.2f}) filled after {e['fill_secs']}s, {e['qty_through']:,} through"
                  f"  settled {'UP' if e['kalshi_up'] else 'DOWN'}  {e['pnl']:+.3f}")

    print(f"\n--- 3. DISAGREEMENT: leader vs Kalshi differ >= {args.edge:.2f} for >= {args.persist} s, buy Kalshi's cheap side, hold ---")
    D = A.simulate_disagree(db, asset, edge=args.edge, persist=args.persist, min_size=args.min_size, latency=args.latency)
    print(tline(f"honest ({args.latency:.0f} s later), hold", D))

    print(f"\n--- 4. REFERENCE MOVE: Coinbase/Pyth moved >= 3 sigma in 5 s and Kalshi's mid had not moved 0.02 ---")
    R = A.simulate_lag(db, "ref", asset, all_signals=args.all_signals, latency=args.latency, min_size=args.min_size, target=args.target)
    print(f"  events {R['events']}   Kalshi followed within 60 s {R['followed']} {pct(R['followed'], R['events'])}"
          f"   median lag {R['median_lag']} s   with size {R['signals']}   settled trades {R['trades']}")
    print(tline(f"honest ({args.latency:.0f} s later), hold", R))
    print(tline(f"honest ({args.latency:.0f} s later), scalp", R, "scalp_pnl"))

    s = A.settlement(db, asset)
    print(f"\n--- 5. Settlement ---  Kalshi settled {s['settled']} (UP {s['ups']}, DOWN {s['settled'] - s['ups']})   pending {s['pending']}"
          + (f"   settled on both venues {s['both']}   mismatches {s['mismatches']} {pct(s['mismatches'], s['both'])}" if poly else ""))
    for a, start, so, sc, mp, k, pu in s["close_calls"][:5]:
        print(f"  close call {a} {start}: {so:,.2f} -> {sc:,.2f} ({mp:+.3f}%)  kalshi={k}" + (f" poly={pu}" if pu is not None else ""))
    for a, start, k, pu in s["mismatch_list"]:
        print(f"  MISMATCH {a} {start}: kalshi_up={k} poly_up={pu}")
    if poly:
        h = [A.simulate_hedge(db, t, args.min_size, A.PERSIST, asset) for t in A.THRESHOLDS]
        print("  Hedge (persistent cross-venue gap, worst fill): " + "; ".join(
            f"net>{x['threshold']:.2f}: {x['trades']} trades ${x['pnl']:+.2f}" for x in h if x["trades"]) or "  Hedge: no persistent gaps")

    print(f"\n--- 6. IDEAS UNDER TEST: written on data before {A.IDEAS_SINCE}; only trades since then count ---")
    if asset is None and _parts["calib"]:
        cal, ab = calib.merge(_parts["calib"]), arb.merge(_parts["arb"])
        fd, adv = fade.merge(_parts["fade"]), fade.merge_adverse(_parts["adverse"])
    else:
        cal, ab, fd = calib.run(db, asset), arb.run(db, asset), fade.run(db, asset)
        adv = fade.adverse(db, M["list"], asset) if M["windows_with_trades"] else fade.adverse_from_rows([])
        if asset is not None:
            for k, v in (("calib", cal), ("arb", ab), ("fade", fd), ("adverse", adv)):
                _parts[k].append(v)
    calib.print_section(cal)
    print("\n--- 7. CROSS-VENUE ARBITRAGE: both legs under $1 after fees ---")
    arb.print_section(ab)
    print("\n--- 8. ADVERSE SELECTION on the maker fills, and the overreaction FADE ---")
    fade.print_section(fd, adv)

    if asset is None and _parts["lastmin"]:
        lm, qt, ol = lastmin.merge(_parts["lastmin"]), quote.merge(_parts["quote"]), openlag.merge(_parts["openlag"])
        bl = btclead.merge(_parts["btclead"]) if _parts["btclead"] else None
    else:
        lm, qt, ol = lastmin.run(db, asset), quote.run(db, asset), openlag.run(db, asset)
        bl = btclead.run(db, asset) if asset in btclead.ALTS else (btclead.run(db, None) if asset is None else None)
        if asset is not None:
            for k, v in (("lastmin", lm), ("quote", qt), ("openlag", ol)):
                _parts[k].append(v)
            if bl is not None:
                _parts["btclead"].append(bl)
    print("\n--- 9. LAST-MINUTE FAVOURITE: the 60-s settlement average projected from spot, buy the favoured side 90-98c ---")
    lastmin.print_section(lm)
    print("\n--- 10. CALM QUOTING: both sides 2c off the leader's mid in calm minutes, pulled on any leader move ---")
    quote.print_section(qt)
    print("\n--- 11. WINDOW OPEN: spot vs strike in the first 60 s, taker and resting bid ---")
    openlag.print_section(ol)
    if bl is not None and (asset is None or asset in btclead.ALTS):
        print("\n--- 12. BTC LEADS THE ALTS: alt Kalshi book after a BTC spot move (ETH/SOL/XRP) ---")
        btclead.print_section(bl)


if args.asset:
    section(args.asset)
else:
    present = A.assets_present(db)
    for a in present:
        section(a)
        A.clear_cache()
    if len(present) > 1:
        section(None)
