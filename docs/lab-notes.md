# Lab notes: 15-minute market scanner

These are the working notes kept while the scanner ran, lightly edited for publication. The short version is in the [README](../README.md).

Read-only research collector on the Pi. It watches Kalshi's 15-minute "price up or down" markets,
records what a faster "leader" price was doing at the same moment, records how every window
settled, and simulates whether following the leader on Kalshi would have made money. It never
places a trade.

| Asset | Kalshi series | Leader / reference | Kalshi settles on |
|---|---|---|---|
| BTC, ETH, SOL, XRP | `KX<ASSET>15M` | Polymarket `<asset>-updown-15m-<start>` book (leader), Coinbase spot (reference) | CF Benchmarks 60-s average |
| GOLD, SILVER | `KXGOLD15M`, `KXSILVER15M` | Pyth XAU/XAG feed (needs `PYTH_API_KEY`); model fair value P(up) = Phi(ln(S/K)/(sigma sqrt T)) | Pyth 1-minute close vs strike |
| WTI | `KXWTI15M` | none: every Pyth oil feed is gated behind a paid group, so WTI is Kalshi-only (books, trades, settlement) | Pyth 1-minute close vs strike |

Also configured but off by default: BRENT, NATGAS (Pyth, gated like WTI), DOGE (Kalshi + Coinbase).
`.env` sets `ASSETS=BTC,ETH,SOL,XRP,GOLD,SILVER` (WTI dropped 2026-11-02: no leader feed, so nothing to simulate).

## History and what we learned

- **v6 fresh run** (2026-11-03, 21:50 local): after eleven strategy tests on the v5 data all came back dead or flat
  (see *Ideas under test*), the collector was widened and restarted on a clean database for a five-day run ending
  2026-11-08: Polymarket trade prints (`poly_trades`), top-5 book depth on both venues (`depth`), Kraken as a second
  settlement reference (`spot2`), DOGE/HYPE/BNB added (both venues list them), a `runs` marker (the dashboard shows
  "day N of 5"), and a separate `ladder_scanner.py` service recording Kalshi's hourly strike ladders (`ladder_*`).
  The v5 database (2026-10-29 to 11-03, 4.1 GB) is at `archive/v5_2026-10-29_to_11-03.db`; every module takes `--db`.
- **v1** (2026-10-29, 2.5 h, 3-s polling): a 21% hedge "ROI" that was a flicker artifact.
- **v2/v3** (BTC then four cryptos, 1-s snapshots, persistent-gap rules): the cross-venue hedge is dead.
  Persistent after-fee gaps above 2c are rare, and Kalshi and Polymarket settle on different feeds:
  they disagreed on 3 of the first 198 windows (all moves under 0.06%), which wipes out a hedge.
  The Polymarket-led lag trade looked like +19% on paper, but Kalshi reprices within a median of
  0.9 s and the average slip one second after the signal is 7-8c, more than the edge.
- **v4** (2026-10-30, 12:09 local): honest simulations (fill 1 s after the signal), Kalshi trade
  prints recorded so a maker strategy can be tested, Pyth-settled commodities added, optional
  Kalshi websocket, dashboard stats moved to a background thread.
- **v4 review** (2026-11-01, 78 h of data): nothing significant yet (every t below 2). Taker follow is dead at
  1 s latency (5c slip on BTC, nothing left at 2 s); scalp exits lose everywhere; the reference-move trade on BTC
  is a significant loser (t = -2.2). The one candidate is the **maker** variant: BTC +29% on 29 strict fills
  (t = 1.2), pooled cryptos +12% on 165 fills, positive every day, survives a 1.75% maker fee. Size is not the
  limit (median 47k contracts traded through the resting price within 60 s).
- **v5** (2026-11-02): maker is the headline and its parameters are frozen (see below) so that everything
  collected from now on is out of sample. Dashboard hero is the maker trade with P&L per day and the number
  of fills still needed for t = 2. Kiosk runs on a schedule. Collector: one Kalshi websocket with
  `update_subscription` instead of reconnecting; each window is prefetched 60 s early on both venues so data
  starts within a second of the boundary (was 12-46 s); all SQLite writes go through a writer thread so the
  event loop never blocks on the SD card; feed latency (receive time minus the venue's timestamp) is written per
  minute to the `latency` table and shown in the heartbeat as `lat k=... p=... cb=... py=...` and on the dashboard.
  uvloop and orjson are used when installed. `BTC_PREFETCH_SECS` sets how early the next window is subscribed.
  Measured feed latency medians: Kalshi 4 ms, Coinbase 11 ms, Polymarket 50 ms, Pyth about 170 ms.
  Later the same day: logging moved to its own thread (`QueueHandler`), so a stalled SD-card or journal write can
  never block the event loop; an event-loop stall probe (200 ms timer overshoot) is stored as asset `PI`, feed
  `loop` in the `latency` table and shown in the heartbeat as `loop p95=... max=...`, which tells Pi-side stalls
  apart from venue delays; `TCP_NODELAY` on every websocket; the cyclic GC is frozen after startup. Slow-link detector (2026-11-03):
  Kalshi's front end sometimes hands out a connection that is 3-4x slower for its whole life (16 ms vs 4 ms);
  once a minute the pooled Kalshi p50 is compared with the best minute seen so far, and after three consecutive
  minutes above 3x the baseline, baseline + 8 ms and an absolute 12 ms the websocket reconnects on the other
  endpoint, at most once per 15 minutes (`BTC_SLOW_LINK_FACTOR`, `_FLOOR_MS`, `_ABS_MS`, `_MINUTES`). Log:
  `Kalshi link slow: ...`. The absolute floor exists because `sending_ts_ms` is stamped by whichever Kalshi server
  the connection lands on and their clocks differ by a few ms (one connection read -3 ms), so a baseline alone
  can be unrealistically low.

## v6 run closed (2026-11-03 to 2026-11-09) and what changed after it

Five days, 134 h, 4,356 settled windows on nine assets. Nothing reached t = 2 out of sample: pooled maker -$26
(t -2.1), follow -$33, favourite -$21, hedge -$5, disagreement -$15, calm quoting +$20 on 6,732 fills (0.3c a fill),
fade +$5. Per asset the maker was +$5.0 on BTC (69 fills, t 1.3, the only cell with a reachable sample), flat on
ETH/SOL/XRP/HYPE, -$4 on BNB and -$9.4 on DOGE (t -2.6, also negative on v5). The three analyses the v6 tables
were collected for were written and judged on the archive, all dead: `polyrebate.py` (resting on Polymarket:
+0.3c a fill, t 0.4, a 1c rebate would still only reach t 1.7), `ladder.py` (no tradeable inconsistency between two
live ladder quotes in 2.4M snapshots; the 33 apparent locks all rest on a stale 1-minute REST quote), `settle.py`
(both venues settle off the same thing, closest to the Coinbase final-minute mean; feed disagreement near the
strike is not exploitable, -$12, t -1.3). Each runs standalone: `python <module>.py --db archive/v6_2026-11-03_to_11-09.db [--asset BTC]`.

Fixes made before any next run: `analysis.sigma_per_sec(db, asset, before=window_start)` freezes the commodity
fair value and the ref threshold per window (the old version used the 24 h before the refresh, so gold and silver
results changed every time they were recomputed; with the fix GOLD maker is +$1.3, t 0.25, and SILVER +$2.2, t 0.5);
both collectors run with `wal_autocheckpoint=0` and checkpoint PASSIVE themselves between transactions (the 500 ms
"slow commit" was the auto-checkpoint on the SD card); the dashboard publishes and saves each asset's block as it
finishes and reports per-asset ok/failed/secs in `/api/status` (`assets`), marking a failed asset's old block
`stale_error`; DOGE was dropped from `ASSETS` and its rows deleted from the v6 archive. Archive:
`archive/v6_2026-11-03_to_11-09.db` with `archive/v6_stats_cache_2026-11-09.json` (pre-change code in `archive/v6c_*.py`).

## v7 run (started 2026-11-09): what is collected, what decides, what changed

After the v6 run the whole code base was reviewed by ten independent readers, the 69 simulated BTC maker fills
were re-scored against real queue depth and latency by two agents working separately, and five research passes
looked for documented ways to make money on Kalshi and Polymarket.  Most of the automatic second-opinion pass was
cut short by a usage limit, so the fixes below are the ones re-checked by hand against the code or the archive.

**What the review found about the BTC maker** (archive, frozen parameters, reproduced exactly: 98 orders, 69
fills, +$4.99):

- Queue position is not the problem for one contract: every simulated fill is a print strictly through the bid,
  which means the whole level above us was swept.
- The cancel is.  In 7 orders the simulation says "cancelled, no fill" although a print went through the bid in
  the cancel second, and the tick clock shows the level had already cleared before the Polymarket revert reached
  the Pi (by 0.08 to 13 s).  Those 7 fills are real and 6 lose: 76 fills, +$3.22, +4.2c a fill, t 0.80.
- 38 of the 69 fills land in the first eligible second and carry +$4.70 of the +$4.99.
- The quote is "join Kalshi's best bid": the "2c under Polymarket" term binds in 6 of 98 orders.
- The profit is the direction signal held to settlement (50 wins in 98 at about 44c), not a spread: Kalshi's
  mid is flat against our bid 10 to 60 s after a fill.
- By UTC day, 7 and 8 November made +$7.93 and the other four days lost $2.94.
- "Fills needed for t = 2" was read as "more fills"; `trades_for_t` returns the total.  And a gate that fires the
  first time t reaches 2 is optional stopping: with zero edge it fires in about one run in four.

**The decision rules, fixed before the run started (`decision.py` prints them, nothing else decides):**

1. *BTC maker, decision column* (`analysis.MAKER_LIVE`).  Same signals and bids as the frozen `MAKER`.  The order
   is live 0.10 s after it is priced and is rejected (post-only) if the ask has reached the bid by then; a cancel
   takes 0.10 s; a fill is the first print strictly through the bid while the order is live, timed to the
   millisecond from `trade_px`.  Read once, at the first 300 fills of this run (about three weeks).  t >= 2 or the
   idea is closed.  No extension, no retuning.
2. *Calm quoting, six cryptos pooled.*  Fills as coded, P&L summed per 15-minute slot (the YES and NO fills of one
   window pay a fixed sum; per-fill t was half the real figure).  On v6 this is +$29.99, slot t 1.67; on v5 it lost.
   Read once on the first 21 days of this run.  Slot t >= 2 or closed.

**Changes on 2026-11-15 (day 7):**

- *Time cap on rule 1.*  The decision column had 26 fills in six days (4.3 a day), so 300 fills meant
  mid-January.  Rule 1 is now read at 300 fills or on the first 21 days of the run (2026-11-30 20:13 EST),
  whichever comes first; t >= 2 or closed either way.  The cap was set at t 0.71 without regard to the running
  P&L and is the same day rule 2 is read.
- *First read of the slow recorder* (`lip.py`, `weather.py`, six days).  Quoting every liquidity-reward market
  loses: $0.37-0.79 of reward per market-day at 100 a side against $1.49 lost on fills, from news jumps and
  markets near their close.  On the weather brackets the flow-fade maker lost 3.56c a contract and joining both
  bids 1.33c, with fills under water after ten minutes (t -4 to -8).  Those three ideas are closed.
- *Rule Q, quiet-market liquidity rewards* (`lip.py --prereg`).  100 a side at the best bid, only on days where
  the market has 72 h of history with at most 1,000 taker contracts in it and closes more than 7 days out.
  Scoring days 2026-11-17 to 2026-12-07 UTC, read once from 2026-12-08: net t by market >= 2, positive without
  the best market, at least 30 markets; otherwise closed.
- *Rule W, weather longshots* (`weather.py --prereg`).  NO bids at 0.97-0.99, at most 10 contracts a bracket,
  orders from 2026-11-16 04:00 UTC, read once at the first 60 settled city-days with a fill: event t >= 2 and
  still positive after one more full loss; otherwise closed.  On the six earlier days the same rule made +$1.49
  on 19 city-days with one losing day, so expect it to fail.
- The slow recorder's sample is widened for rule Q: `SLOW_LIP_SAMPLE=100`, books every 240 s, prints every 900 s
  (same request rate as before, about 0.8 a second).

Passing either rule does not mean funding it.  It opens the staged path: (0) shadow mode, a live signal loop that
only logs intended orders and is diffed against the simulation order by order; (1) Kalshi's demo exchange for the
plumbing (signing, NO-side mapping to a YES ask at 1 - p on the V2 order endpoint, post-only reject, expiry,
cancel-all on restart, order-group kill switch); (2) one contract with a trade-only API key, every fill tagged
with the simulation's verdict for the same order.  At one contract the maker is worth well under a dollar a day
even if it passes, and nothing is known about fills above one contract.

**Collected:** BTC, ETH, SOL, XRP, HYPE, BNB.  Gold and silver are dropped: after the fix below their only
positive number (+$1.33 on gold) came from 15 Sunday-evening windows with a broken volatility estimate.  The
strike-ladder collector is not started (zero live inconsistencies in 2.4 million snapshots, and a second writer
on the same database).  Start it with `systemctl --user start btc-ladder` if that changes.

**New in the collector (v7.0):**

- `trade_px`: Kalshi prints per second, taker side and price, with the first and last print time.  This is what
  lets a fill be ordered against an order going live or a cancel, and gives volume at a price for queue models.
- `feed_gaps`: one row per hole in a feed (venue, from, to, reason): Kalshi websocket reconnects, Polymarket
  stream drops, and any 10 s of silence on the current window's Polymarket book.
- `ticks.lag`: receive time minus the venue's timestamp, stored when it is 0.25 s or more.
- Trades backfill follows REST coverage, not the newest websocket print.  Before, every reconnect and the first
  second of every window lost prints for good (verified against Kalshi's public prints).
- A restart inside a window no longer double-counts that window's trades (v6: +29.5% on the one restart window).
- Polymarket streams reconnect when no frame arrives for 25 s (a half-open socket used to sit "connected"), and
  the first reconnect is immediate.  Polymarket closes the BTC stream as a slow consumer about 20 times a day.
- The window loop wakes at the 15-minute boundary instead of up to 1 s late.
- The WAL is bounded: passive checkpoint every 20 s and a forced TRUNCATE past 128 MB.  With automatic
  checkpoints off, a passive checkpoint alone never restarts the file while another connection is mid-commit.
- Kalshi order-book sequence numbers are checked, log only for now ("seq gap" in the log).
- `ASSETS` is trimmed and upper-cased; an unknown name is logged, an empty list stops the collector.

**New in the analysis:**

- `simulate_maker` returns three columns: frozen, frozen plus cancel-second prints, and the decision column.
- t-statistics use the sample standard deviation; `need_total` and `need_more` are separate and are planning
  figures only.
- `sigma_per_sec` ignores exact-zero returns (a closed market) and needs 2,000 moving returns; `fade.py` and
  `calib.py` now freeze it per window like the rest.
- The per-window series cache is bounded (400 entries), so a refresh no longer grows with the run.
- Dashboard: the ALL block is recomputed again (a regression from 2026-11-09 broke it), its counts come from the
  per-asset blocks instead of full scans, a missing database no longer kills the worker, a stats cache from another
  run is ignored, and a failed block says so on the page.
- Open, not fixed: `polyrebate.py` counts at-touch prints with no queue (strict fills give about -1c a fill on
  BTC, so its "dead" verdict stands for a different reason), `ladder.py` samples its forecast test 1 s into the
  window, pooled t-statistics in `btclead`/`openlag`/`lastmin` are not clustered per slot, fees are rounded per
  single contract, and the ladder collector still has the ATM and stale-REST-quote bugs.

**Second recorder, `slow_scanner.py` -> `slow_markets.db`** (no key, about one request a second): two paper tests
that do not depend on speed.

It has been running as the user unit `btc-slow` since 2026-11-09 21:44 EST (log: `slow_scanner.log`).  First
check four minutes in: 4,281 programs read, 88 markets tracked (40 reward markets, 48 weather brackets), no request
errors, and no rate-limit lines in the 15-minute scanner's log.  It was installed with:

    cp ops/btc-slow.service ~/.config/systemd/user/ && systemctl --user daemon-reload
    systemctl --user enable --now btc-slow

The analysis for it (`lip.py`, the reward formula and the fill model) is not written yet; it needs a week of data
first.  The public endpoints answered 429 at 2 requests a second while the 15-minute scanner was running, hence
the 1 request a second default.

1. *Liquidity Incentive Program.*  Kalshi pays a fixed pool per market for resting size (4,270 programs, about
   $418,000 per period on 2026-11-09, open to any account, none on the 15-minute crypto series).  A hash-picked
   sample of 40 rewarded markets is recorded: books every 2 minutes, every print, the result.  Rule to test,
   fixed now: join the best bid on both sides with 100 contracts, hold fills to settlement; reward share by the
   filed formula (size x 0.5^ticks from the reference price, both sides must hold the target size); net = reward
   minus the loss on fills.  Read after 14 days.
2. *Weather.*  Daily high-temperature brackets of four cities (they settle on The Weather Company now, not the
   NWS report).  Rule to test: rest bids against sustained one-sided flow.  Read after 21 days.

## Strategies simulated (`analysis.py`)

1 contract, real Kalshi settlement, Kalshi taker fee `ceil(0.07 p (1-p))` unless noted.

**Headline: maker.** Parameters frozen 2026-11-02 (`analysis.MAKER`): leader jump 0.10 in 5 s, Kalshi 0.05
behind, bid 0.02 under the leader (and 1c under the ask), 60 s horizon, hold to settlement. Honest fill rule:
a Kalshi trade must print *through* the bid in a second strictly after the placement second (`skip_first=1`; the
per-second trades table cannot order prints inside one second). Cancel rule: the order is pulled when the
leader's price for our side falls to the bid or below. Maker fee: `KALSHI_MAKER_FEE` (0 by default; Kalshi
charges `0.0175 p (1-p)` only on series it flags as non-standard, check the KX*15M multiplier in the
[fee schedule](https://kalshi.com/docs/kalshi-fee-schedule.pdf)). Decision rule: do not touch real money until
the dashboard's "fills needed for t = 2" reaches zero, and do not retune the parameters before then.
- **follow**: leader P(up) jumped >= 0.10 in 5 s and Kalshi is >= 0.05 behind: buy the Kalshi side the leader
  favours at the ask quoted `latency` seconds later (1 s = honest, 0 s = paper). Exits: hold, or scalp once
  Kalshi's mid moves 0.03 our way (else sell at the bid after 60 s). Entries only between 5c and 95c with
  100+ contracts showing. First signal per window unless `--all-signals`.
- **maker**: see above. Needs trade data, which v4 records from 2026-10-30 12:09 local.
  `report.py --no-cancel --skip-first 0` reproduces the v4 (optimistic) version.
- **disagree**: leader and Kalshi differ by >= 5c for 10 s straight; buy Kalshi's cheap side, hold. Latency-proof.
- **ref**: the reference price moved 3 sigma (per-asset, from its own 5-s returns) within 5 s and Kalshi's mid
  had not moved 0.02; same exits as follow.
- **hedge** (crypto only, for reference): persistent cross-venue gap, worst fill in the run.

### Ideas under test (`calib.py`, `arb.py`, `fade.py`, `lastmin.py`, `quote.py`, `openlag.py`, `btclead.py`)

Three further ideas were written on 2026-11-03 against the data collected up to then. `analysis.IDEAS_SINCE =
"2026-11-04"`: every idea's in-sample numbers are shown for context, but only trades on data collected from that day
on count ("fresh" columns on the dashboard, `fresh since` lines in the report), the same rule the maker trade
follows with `FROZEN_SINCE`. The modules share `analysis.maker_fill` (the fill-through rule factored out of
`simulate_maker`; the frozen maker numbers are unchanged). Each module has `run(db, asset)`, `merge(parts)` for
the ALL view without recomputation, `print_section(res)`, and a CLI:
```bash
python3 calib.py --asset BTC            # calibration grid, Brier, favourite taker (--min-price 0.85)
python3 arb.py --asset BTC              # cross-venue hedge readout (crypto only)
python3 fade.py --asset BTC             # adverse selection on the maker fills + the fade (--no-adverse to skip)
```
- **calibration / favourite** (`calib.py`): Kalshi's implied P(up) is sampled at 60/120/180/300/450/600/750 s
  before settlement in every settled window and bucketed by time left and price; gap = win rate minus price.
  The fair-value model (`analysis.fair_prob` from the reference price, strike and 24 h realised vol) is scored
  against Kalshi with the Brier score. **Favourite**: buy whichever side asks 85-95c with 1-3 min left, one per
  window, Kalshi taker fee, hold. First look (2026-11-03, 15,314 points): Kalshi is well calibrated, most
  gaps within 2 points, Brier 0.127 vs 0.140 for the model (the model is worse everywhere and underconfident
  near expiry). The favourite wins 90.3% of 547 trades, exactly what it pays for, and the 1c fee turns that
  into −$4.91. No longshot bias to harvest.
- **cross-venue arbitrage** (`arb.py`): how often Kalshi YES + Polymarket NO (or the reverse) costs under $1
  after both venues' fees with 100+ showing on each leg, episode lengths, quote age at those moments versus
  overall, the hedge at the worst fill for each threshold, a version that waits twice as long, and the
  settlement-mismatch rate. First look: 1.3% of snapshots, median episode one snapshot, quotes *fresher* than
  average at those moments, hedge −$9.78 on 263 (t −2.9) with 12 windows paying $0 and none paying $2. The
  sub-$1 moments cluster in windows where the two venues settle differently, so the hedge loses both legs.
  No arbitrage.
- **fade** (`fade.py`): Kalshi's mid jumped >= 0.10 in 5 s while the leader moved < 0.03 (and the reference
  under 2 sigma); rest a bid on the opposite side at best bid + 1c, cancel if the leader confirms half the
  jump, hold to settlement or scalp 3c. First look: 3,418 signals, 1,177 orders, 92% cancelled because the
  leader did follow (most jumps are real), 77 fills, −$0.99 hold, −$2.43 scalp. No edge.
- **adverse selection** (`fade.adverse`): for every maker fill, the leader's price for our side and Kalshi's
  mark 15/30/60 s after the fill. First look on 261 fills: 30 s later the leader has drifted 2.8c against us
  and Kalshi marks our side 1.6c below the bid, 59% of fills under water; losses show 8.5c of leader drift.
  Fills inside 5 s carry all the P&L. The maker bid is being picked off when the move continues.

Second batch, written the same afternoon (2026-11-03) and judged by the same rule. Same `run / merge /
print_section` shape and CLI (`python3 lastmin.py --asset BTC`, `quote.py`, `openlag.py`, `btclead.py`; the last
covers ETH/SOL/XRP only). `report.py` prints them as sections 9-12; the dashboard adds their rows to the ideas
table.
- **last-minute favourite** (`lastmin.py`): Kalshi settles the crypto windows on a 60-s average, so in the final
  minute part of the settlement is already locked in. The module projects that average from Coinbase (matches
  Kalshi's result in 94.8% of windows), buckets the favoured side's ask by time left and distance from the
  strike, and buys it at 90-98c with 20+ (or 100+) showing, taker fee, hold. First look (1,799 crypto windows):
  97-98c asks win 97.8-98.1%, exactly fair; past 5 bps the favoured side's ask vanishes in 43-98% of samples
  and otherwise sits at 99.1-99.8c, where the 1c fee beats any win rate. −$5.48 on 204 (t −1.6). The rule is
  priced in.
- **calm quoting** (`quote.py`): what a market maker does: both sides 2c off the leader's mid every 15 s while
  nothing has moved for 10 s, pulled on any 2c leader move, at most one fill per side per window, hold or
  unwind at the bid 60 s later. First look: 59% of steps calm, 30,666 quotes, 3,186 fills (6.8 an hour across
  six assets), hold −$10.54 on $1,615 (t −0.4), unwind −$104. The leader drifts 2 points against each fill within
  30 s (54% under water), which is the whole spread. Flat, not profitable; 3c wide is flat with half the fills.
- **window open** (`openlag.py`): spot vs strike in the first 60 s against Kalshi's first quotes. Crypto books
  are one-sided for the first ~16 s and spot moves 2 bps before Kalshi reprices 5c in 58-72% of windows, but the
  first two-sided quote already carries the move and Polymarket matches it within a point: the favoured side
  wins 55-64% and is priced at that. Taker −$49.49 on 970 (t −3.2), resting bid −$27.11 (t −2.2). Dead.
- **BTC leads the alts** (`btclead.py`): a 3-sigma BTC spot move as the signal for the ETH/SOL/XRP Kalshi
  books. The alt's own spot follows only half the time (median 2.2 s), and when it does Polymarket and Kalshi
  both reprice within 8-9 s of each other. Taker −$25.43 on 462 (t −2.5), maker −$26.22 on 389 fills (t −2.9),
  70% fill rate which is the adverse-selection signature again. Dead.
- **feed probe** (`ops/feed_probe.py --minutes 10`): is there a faster reference than Coinbase? Binance.com is
  geo-blocked from the Pi (HTTP 451); Binance.US trades once every ~12 s; Kraken trails Coinbase by about 500 ms
  (250-ms return cross-correlation). Coinbase is the fastest US-reachable feed, and CF Benchmarks (Kalshi's
  settlement index) is built from the same venues, so no head start is available without a non-US relay.

After these eleven tests on the same five days of data the picture is consistent: at one second of latency
Kalshi's 15-minute prices already contain everything visible in the public feeds, and resting orders are picked
off. The v6 collector widens the data (Polymarket trade prints, book depth, a Kraken reference, the hourly strike
ladders) so the next ideas can be simulated on something these tests could not see.

## Running

Everything is a user-level systemd unit (no sudo; lingering is enabled so it survives reboots).

```bash
systemctl --user status btc-scanner btc-dashboard
tail -f ~/code/btc_scanner.log                 # journalctl is not readable for this user
grep -E "MISMATCH|rate limit|ERROR" ~/code/btc_scanner.log
systemctl --user restart btc-scanner           # after editing btc_scanner.py or .env
cd ~/code && .venv/bin/python report.py        # full report, per asset then combined
.venv/bin/python report.py --asset GOLD --latency 2 --all-signals
.venv/bin/python report.py --asset BTC --maker-fee 0.0175      # if KXBTC15M turns out to charge makers
```

Unit files live in `ops/` (copy to `~/.config/systemd/user/` and `systemctl --user daemon-reload` after editing).
The dashboard runs at `Nice=10`, idle I/O and a 15-minute stats interval so its simulations never compete with
the collector for CPU.

### API keys (both optional, both free tiers)

Copy `.env.example` to `~/code/.env`, fill in, then `systemctl --user restart btc-scanner`.
- **Kalshi** (`KALSHI_KEY_ID`, `KALSHI_PRIVATE_KEY_FILE`): account -> settings -> API keys; save the private
  key PEM on the Pi and `chmod 600` it. Ed25519 and RSA keys both work (Ed25519 signs the message directly,
  RSA uses PSS/SHA-256). Turns on the authenticated websocket (order book deltas and trades in real time);
  REST polling continues as a slow fallback. Both keys were installed 2026-10-30 14:06 local; the key is
  read-only. Check the log for `Kalshi websocket connected`.
- **Pyth** (`PYTH_API_KEY`): free Pyth Terminal key. Turns on the reference price stream for GOLD and SILVER.
  At start the collector probes each feed and drops the ones the key is not entitled to (log: `Pyth feed for
  WTI is not available`). The log line `New window ... strike=... ref=...` shows the Pyth price against
  Kalshi's strike at each open; if they differ by more than a few hundredths of a percent the feed id in
  `PYTH` is wrong (override with `PYTH_FEED_<ASSET>=<id>`).

### Dashboard

`http://<pi-address>:8080/?asset=BTC` (tabs for every asset and ALL). `?theme=dark`, `?kiosk=1` for the
touchscreen. Stats are computed only when the page's **Refresh stats** button is pressed (`POST /api/refresh`;
`BTC_DASHBOARD_TTL=0`, set it above 0 for a timer) and the result is saved to `btc_scanner.db.stats.json`, so a
restart serves the last result without recomputing. The header shows how old the stats are. The hero number is
the maker trade. Below the maker cards: **Ideas under test** (one row per idea: in-sample n / P&L / ROI / t,
then the fresh columns since `IDEAS_SINCE` and a verdict: dead, no edge yet, collecting, or edge? when fresh t
reaches 2; the second batch of ideas adds eight rows and a one-line reading), the **calibration grid** (gap in
points, coloured at 2+ points on 50+ samples, Brier line), **adverse selection** on the maker fills, the
**cross-venue arbitrage** readout, the last fade fills, and the cumulative P&L chart carries the fade and
favourite curves. The header shows **fresh run started <date> · day N of 5** from the collector's `runs` table
(v6 writes a row per start); the ideas table's fresh columns count trades since the later of `IDEAS_SINCE` and
that run start, and a "Maker, this run only" row sits beside the frozen maker's out-of-sample row. A **Data
coverage** card lists every table (including the v6 and ladder tables, "not yet" until they exist) with its row
count (≈ from the newest rowid on the big tables) and newest timestamp, red when older than 15 min. The page
renders on an empty database (every endpoint answers, the refresh takes under a second). Assets with no window
within a day of the newest window (WTI) are left out of the tabs and the refresh. The dashboard unit is capped at
one core (`CPUQuota=100%`, raised from 50% when the refresh grew to eleven simulations per asset; `CPUWeight=20`) and the collector
has `CPUWeight=400` and top best-effort I/O priority, so a refresh never stalls the feeds (the feed-latency tail
of 0.5-2.5 s in about one minute in ten was the Pi, not the network: ping to every venue is 4-9 ms).
Root-only tuning (CPU governor `performance`, memory-controller delegation so `MemoryMax=` applies, Wi-Fi off)
is in `ops/install-pi-tuning.sh`: `sudo bash ~/code/ops/install-pi-tuning.sh`. A USB SSD for the database would
end the slow-commit warnings from the SD card. Memory: the per-window series cache is dropped after
each asset and quote ages come from one aggregate query (the old path replayed the whole `checks` table and the
process reached 4 GB, pushing the Pi into swap). The worker exits for a clean restart if its RSS is still above
`BTC_DASHBOARD_MAX_RSS_MB` (700 since 2026-11-06; was 1500) after a refresh; a systemd `MemoryMax=` would need the memory controller delegated
to user units, which needs root on this Pi. `/api/status` reports `rss_mb`.

## Database (`btc_scanner.db`, SQLite WAL)

Two processes write to this file (`btc_scanner.py` and `ladder_scanner.py`). Each has one writer thread that collects
rows in memory and writes each batch in one short transaction (tens of ms), waits up to 15 s for the lock, and keeps the
batch for the next attempt if the other writer still holds it, so a lock can delay rows but not drop them (v6a fix,
2026-11-04: the first 20 h of the fresh run lost about 1,600 of 15 million rows to "database is locked" before this).
A persistent lock shows up as a "kept for retry" warning in the log; the writer drops the oldest rows only past 200k queued.

Expected gaps and warnings (seen in the v6 run, not faults):

- Kalshi's standing maintenance window is Thursdays 03:00-05:00 ET; no 15-minute markets exist then, so `windows`,
  `ticks` and `trades` have a two-hour hole every Thursday while `spot`/`spot2` keep flowing. The last window before it
  (02:45) settles during the outage and exhausts its 120 settle attempts; reset `settle_attempts` to 0 on those rows and
  the collector picks them up on its next pass (done by hand on 2026-11-06 for 2026-11-05).
- "slow commit: ~500 ms" warnings from `btc_scanner.py` once the DB passes ~5 GB: SQLite's auto-checkpoint runs inside
  the commit that crosses 1000 WAL pages, and on the SD card that copy takes 300-700 ms. The write lock itself is free
  (a 60 s probe on 2026-11-06 saw 0 ms waits), the queue stays under 300 rows and no rows are lost. Post-run fix:
  `PRAGMA wal_autocheckpoint=0` in both writers with the existing idle PASSIVE checkpoint doing the work.

| table | one row per | notes |
|---|---|---|
| `windows` | asset x window | tickers, `strike`, `kind`, `spot_open/close`, `kalshi_up`, `poly_up` (NULL for Kalshi-only assets) |
| `ticks` | best-price change | `venue` kalshi/poly; Kalshi asks are derived from the opposite side's best bid |
| `spot` | reference price, <= 2/s | Coinbase for crypto, Pyth for commodities |
| `checks` | second x hedge leg | after-fee hedge cost (crypto), quote ages, reference price |
| `trades` | second x taker side | Kalshi prints: `n`, `qty`, `yes_min`, `yes_max`, `pq` (price x qty) |
| `latency` | asset x feed x minute | receive time minus venue timestamp: `n`, `p50`, `p95`, `max` seconds |

Storage: about 320 MB/day for seven assets (BTC alone is 40k Kalshi prints a window, aggregated per second).
90 GB free on the card, so roughly 10 months. `archive/` holds the v1 database and the v3 source.
