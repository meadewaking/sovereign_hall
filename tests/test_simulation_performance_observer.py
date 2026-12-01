from contextlib import closing
from datetime import datetime, timedelta
import sqlite3

import pytest

from sovereign_hall.domain.portfolio.quote_freshness import MARKET_ZONE
from sovereign_hall.services.market_data import MarketDataService
from sovereign_hall.services.simulation_performance import collect_simulation_performance


def legacy_book(path):
    with closing(sqlite3.connect(path)) as conn:
        conn.executescript("""
            PRAGMA journal_mode=WAL;
            CREATE TABLE system_stats (key TEXT PRIMARY KEY, value TEXT);
            CREATE TABLE simulation_positions (ticker TEXT PRIMARY KEY, shares INT, avg_cost REAL, updated_at TEXT);
            CREATE TABLE simulation_trades (id INTEGER PRIMARY KEY, ticker TEXT, direction TEXT, fee REAL, traded_at TEXT);
            CREATE TABLE simulation_snapshots (id INTEGER PRIMARY KEY, total_assets REAL, cash REAL,
               positions_value REAL, snapshot_date TEXT, created_at TEXT);
            INSERT INTO system_stats VALUES ('simulation_cash', '4900');
            INSERT INTO simulation_positions VALUES ('600519', 100, 49.5, '2026-11-27T10:11:00');
            INSERT INTO simulation_trades VALUES (1, '600519.SH', 'buy', 5.5, '2026-11-27T10:10:00');
            INSERT INTO simulation_snapshots VALUES (1, 9850, 4900, 4950, '2026-11-27', '2026-11-27T14:59:00');
        """)


def quote(ticker, *, age=0):
    now = datetime.now(MARKET_ZONE)
    return {
        "ticker": ticker, "price": 51.25, "source": "tencent_realtime_quote",
        "quoted_at": (now - timedelta(seconds=age)).isoformat(), "fetched_at": now.isoformat(),
    }


async def test_realtime_observer_values_legacy_book_without_mutation(tmp_path, monkeypatch):
    path = tmp_path / "existing.db"
    legacy_book(path)
    before = path.read_bytes()

    async def fresh(self, ticker):
        return quote(ticker)

    monkeypatch.setattr(MarketDataService, "get_valuation_quote", fresh)
    metrics = await collect_simulation_performance(path, window_start="2026-11-27T10:00:00")
    assert metrics["performance_standard"] == "simulation_account_realtime_v1"
    assert metrics["score"] == pytest.approx(10025 / 10000 - 1)
    assert metrics["recorded_fees"] == 5.5
    assert metrics["trade_count"] == metrics["trades_since_window_start"] == 1
    assert metrics["position_lifecycle_reviews"][0]["opened_at"] == "2026-11-27T10:10:00"
    assert path.read_bytes() == before
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("PRAGMA table_info(simulation_positions)").fetchall()[-1][1] == "updated_at"
        assert conn.execute("SELECT * FROM system_stats").fetchall() == [("simulation_cash", "4900")]

    async def stale(self, ticker):
        return quote(ticker, age=1800)

    monkeypatch.setattr(MarketDataService, "get_valuation_quote", stale)
    incomplete = await collect_simulation_performance(path)
    assert incomplete["score"] is None
    assert incomplete["missing_price_tickers"] == ["600519"]
    assert path.read_bytes() == before


async def test_realtime_observer_does_not_mix_account_commits(tmp_path, monkeypatch):
    path = tmp_path / "concurrent.db"
    legacy_book(path)

    async def fresh_during_write(self, ticker):
        with closing(sqlite3.connect(path)) as writer:
            writer.executescript("""
                UPDATE system_stats SET value='0' WHERE key='simulation_cash';
                INSERT INTO simulation_trades VALUES (2, '510300', 'buy', 6, '2026-11-30T10:00:00');
                INSERT INTO simulation_snapshots VALUES (2, 5000, 0, 5000, '2026-11-30', '2026-11-30T10:00:00');
            """)
        return quote(ticker)

    monkeypatch.setattr(MarketDataService, "get_valuation_quote", fresh_during_write)
    metrics = await collect_simulation_performance(path)
    assert metrics["cash"] == 4900
    assert metrics["trade_count"] == 1
    assert metrics["recorded_fees"] == 5.5
    assert metrics["max_drawdown_from_simulation_snapshots"] == 0
    with closing(sqlite3.connect(path)) as conn:
        assert conn.execute("SELECT COUNT(*) FROM simulation_trades").fetchone()[0] == 2


async def test_realtime_observer_leaves_missing_database_uncreated(tmp_path):
    missing = tmp_path / "not-initialized.db"
    metrics = await collect_simulation_performance(missing)
    assert not metrics["valuation_complete"]
    assert metrics["score"] is None
    assert not missing.exists()


async def test_observer_reports_position_contract_limits_used_by_maintenance(tmp_path, monkeypatch):
    path = tmp_path/'contract.db'
    legacy_book(path)
    with closing(sqlite3.connect(path)) as conn, conn:
        for name in ('strategy_stop_loss_pct', 'strategy_take_profit_pct', 'holding_period_days'):
            conn.execute(f'ALTER TABLE simulation_positions ADD COLUMN {name} REAL')
        conn.execute('UPDATE simulation_positions SET strategy_stop_loss_pct=-.03, strategy_take_profit_pct=.02, holding_period_days=7')
        conn.execute("UPDATE simulation_trades SET traded_at=? WHERE direction='buy'", (datetime.now().isoformat(),))
    async def realtime(self, ticker):
        return quote(ticker)
    monkeypatch.setattr(MarketDataService, 'get_valuation_quote', realtime)
    review, = (await collect_simulation_performance(path))['position_lifecycle_reviews']
    assert (review['action'], review['max_holding_days']) == ('exit', 7)
    assert review['take_profit_price'] == pytest.approx(49.5 * 1.02)
    assert review['stop_price'] == pytest.approx(49.5 * .97)
