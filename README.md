# prediction-market-scanner

A read-only research collector for 15-minute "price up or down" markets on Kalshi and Polymarket, with the simulations that tested whether any trading idea survived fees and delay. None did. It never places a trade.

I ran it on a Raspberry Pi 5 from late October to November 2026. The write-up is on my portfolio: [A prediction-market scanner on a Raspberry Pi](https://eeethann.github.io/projects/prediction-market-scanner/).

## What it does

- **Collects.** `btc_scanner.py` watches Kalshi's 15-minute markets for Bitcoin, Ethereum, Solana, XRP and other assets. For the same moment it records the matching Polymarket market, which acts as a faster "leader" price, and the Coinbase spot price as a reference. It records how every window settled.
- **Simulates honestly.** `analysis.py` and the idea modules replay the data: following the leader with a one-second delay, resting an order instead of taking the price, hedging across the two venues, and more. Fills, fees and cancels are modelled from recorded trade prints.
- **Reports.** `report.py` prints the results per asset, and `dashboard.py` serves them as a web page.

## Result

No strategy passed, and no real money was traded.

- **The first result was an illusion.** A 2.5-hour first version showed a 21% return on a cross-venue hedge. It was an artifact of polling every 3 seconds.
- **The hedge does not work.** Price gaps above 2 cents after fees are rare, and the two venues settle on different price feeds. They disagreed on 3 of the first 198 windows, which wipes out a hedge.
- **Following the faster market does not work.** It looked like +19% on paper. But Kalshi reprices within a median of 0.9 seconds, and one second after the signal the price has slipped 7 to 8 cents, more than the edge.
- **A longer run confirmed it.** Over five days, 134 hours and 4,356 settled windows on nine assets, nothing reached a t-statistic of 2 out of sample.

For later runs the decision rules were written down before the data came in: each idea is read once, at a set point, and it either reaches a t-statistic of 2 or it is closed. The full history, including eleven further ideas that were tested and closed, is in [docs/lab-notes.md](docs/lab-notes.md).

## How it is built

- **One event loop, one writer thread.** Order books and trades stream in over websockets with `asyncio`. All SQLite writes go through a single writer thread, so a slow SD card never blocks the collector. In its last run it wrote 66,415,126 rows in 521,961 commits.
- **Data from the first second.** Each window is looked up 60 seconds before it starts, so data begins within a second of the boundary.
- **Measured delay.** The delay of every feed is recorded per minute. Median delays were 4 ms for Kalshi, 11 ms for Coinbase and 50 ms for Polymarket.
- **Gaps are recorded, not hidden.** Reconnects, dropped streams and silences are written to a `feed_gaps` table.

## Files

| File | What it is |
|---|---|
| `btc_scanner.py` | The collector for the 15-minute markets |
| `ladder_scanner.py`, `slow_scanner.py` | Two further recorders: hourly strike ladders, and slower markets (liquidity rewards, weather) |
| `analysis.py` | Shared simulation code: fills, fees, t-statistics |
| `arb.py`, `btclead.py`, `calib.py`, `fade.py`, `ladder.py`, `lastmin.py`, `lip.py`, `openlag.py`, `polyrebate.py`, `quote.py`, `settle.py`, `weather.py` | One trading idea each, with its own command line |
| `decision.py` | Prints the decision rules that were fixed before a run |
| `report.py`, `dashboard.py` | The text report and the web dashboard |
| `ops/` | The systemd user units it ran under, and a feed-speed probe |

## Running it

This is how it ran on the Pi (Raspberry Pi OS, Python 3). I have not tested it on other systems.

```sh
python3 -m venv .venv
.venv/bin/pip install -r requirements.txt
.venv/bin/python btc_scanner.py        # collects into btc_scanner.db until stopped
.venv/bin/python report.py             # full report, per asset then combined
.venv/bin/python report.py --asset BTC
```

It works without any keys by polling public endpoints. Two optional free keys add more: copy `.env.example` to `.env` to use them. Keep `.env` and any key file out of version control; `.gitignore` already excludes them.

The dashboard has no login and listens on every network interface, so run it only on a network you trust.

## Notes

- This is a research record, not a trading tool, and nothing here is financial advice.
- It reads public market data only. Check each venue's terms before running it.
- Built partly by hand and partly with AI coding assistants.
