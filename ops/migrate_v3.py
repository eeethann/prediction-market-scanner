"""One-off: add the asset column to a v2 btc_scanner.db (all existing rows are BTC)."""
import sqlite3, sys
path = sys.argv[1]
db = sqlite3.connect(path)
cols = lambda t: [r[1] for r in db.execute(f"PRAGMA table_info({t})")]
if "asset" in cols("windows"):
    print("already migrated"); sys.exit()
db.executescript("""
    BEGIN;
    ALTER TABLE windows RENAME TO windows_v2;
    CREATE TABLE windows (
        asset TEXT NOT NULL DEFAULT 'BTC', start INTEGER NOT NULL,
        kalshi TEXT, poly TEXT, up_token TEXT, down_token TEXT,
        poly_fee_rate REAL, poly_fee_exp REAL, spot_open REAL, spot_close REAL,
        kalshi_up INTEGER, poly_up INTEGER, kalshi_settled TEXT, poly_settled TEXT,
        settle_attempts INTEGER DEFAULT 0, found_at TEXT,
        PRIMARY KEY (asset, start));
    INSERT INTO windows SELECT 'BTC', start, kalshi, poly, up_token, down_token, poly_fee_rate, poly_fee_exp,
        spot_open, spot_close, kalshi_up, poly_up, kalshi_settled, poly_settled, settle_attempts, found_at
        FROM windows_v2;
    DROP TABLE windows_v2;
    ALTER TABLE ticks ADD COLUMN asset TEXT NOT NULL DEFAULT 'BTC';
    ALTER TABLE spot ADD COLUMN asset TEXT NOT NULL DEFAULT 'BTC';
    ALTER TABLE checks ADD COLUMN asset TEXT NOT NULL DEFAULT 'BTC';
    CREATE INDEX IF NOT EXISTS idx_ticks_asset ON ticks(asset, start, venue, t);
    CREATE INDEX IF NOT EXISTS idx_spot_asset ON spot(asset, t);
    CREATE INDEX IF NOT EXISTS idx_checks_asset ON checks(asset, start);
    COMMIT;
""")
print("migrated:", {t: db.execute(f"SELECT COUNT(*) FROM {t}").fetchone()[0] for t in ("windows","ticks","spot","checks")})
