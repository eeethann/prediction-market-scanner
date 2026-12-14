Kalshi strike-ladder collector (ladder_scanner.py) -- companion user service to btc-scanner.

Install / start:
  cp ~/code/ops/btc-ladder.service ~/.config/systemd/user/
  systemctl --user daemon-reload
  systemctl --user enable --now btc-ladder
Check:
  systemctl --user status btc-ladder
  journalctl --user -u btc-ladder -n 50
  tail -f ~/code/ladder_scanner.log

Settings (in ~/code/.env, all optional):
  LADDER_SERIES=KXBTCD,KXETHD,KXSOLD,KXXRPD   hourly above/below ladders (KXBTC, KXETH ... are the range variants)
  LADDER_EXPIRIES=2        nearest expiries per series to track
  LADDER_BAND_PCT=1.5      strikes within this % of the at-the-money strike are streamed over the websocket
  LADDER_MAX_WS=40         at most this many streamed strikes per expiry
  LADDER_REFRESH=60        seconds between REST market-list refreshes (writes a 1-minute top of book for EVERY strike)
  LADDER_POLL=5            REST poll interval when no Kalshi key is configured

It writes only to new tables (ladder_markets, ladder_ticks, ladder_trades) plus feed='ladder' rows in latency,
in the same database as btc-scanner (BTC_SCANNER_DB), through its own WAL connection.
