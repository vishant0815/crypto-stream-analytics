"""Unit tests for the db-writer's running stats: totals, Prometheus counters and trade-to-DB latency."""

import logging
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import pytest
from prometheus_client import REGISTRY

from app import main
from app.db import WriteResult
from app.main import Stats
from app.mapping import TradeRow


def trade(seconds_ago: float, *, replay: bool = False, trade_id: int = 1) -> TradeRow:
    now = datetime.now(timezone.utc)
    return TradeRow(
        time=now - timedelta(seconds=seconds_ago),
        symbol="BTC-USD",
        trade_id=trade_id,
        price=Decimal("67000"),
        size=Decimal("0.01"),
        side="BUY",
        ingest_time=now,
        is_replay=replay,
    )


def sample(name: str, labels: dict[str, str] | None = None) -> float:
    return REGISTRY.get_sample_value(name, labels or {}) or 0.0


@pytest.fixture()
def clock(monkeypatch):
    """A controllable stand-in for time.monotonic inside app.main."""

    class Clock:
        now = 1000.0

    fake = Clock()
    monkeypatch.setattr(main.time, "monotonic", lambda: fake.now)
    return fake


def test_totals_add_up_across_batches():
    stats = Stats()
    stats.add(WriteResult(trades_inserted=3, tickers_inserted=1, duplicates=2, rejected=0), [])
    stats.add(WriteResult(trades_inserted=4, tickers_inserted=2, duplicates=0, rejected=1), [])

    assert (stats.trades, stats.tickers, stats.duplicates, stats.rejected) == (7, 3, 2, 1)


def test_prometheus_row_counters_go_up_by_each_outcome():
    labels = {
        "trades_inserted": {"table": "trades", "outcome": "inserted"},
        "tickers_inserted": {"table": "ticker", "outcome": "inserted"},
        "duplicates": {"table": "all", "outcome": "duplicate"},
        "rejected": {"table": "all", "outcome": "rejected"},
    }
    before = {key: sample("dbwriter_rows_total", value) for key, value in labels.items()}

    Stats().add(WriteResult(trades_inserted=5, tickers_inserted=2, duplicates=3, rejected=1), [])

    after = {key: sample("dbwriter_rows_total", value) for key, value in labels.items()}
    assert {key: after[key] - before[key] for key in labels} == {
        "trades_inserted": 5,
        "tickers_inserted": 2,
        "duplicates": 3,
        "rejected": 1,
    }


def test_latency_is_measured_from_the_exchange_time():
    stats = Stats()
    stats.add(WriteResult(trades_inserted=2), [trade(2.0, trade_id=1), trade(4.0, trade_id=2)])

    assert stats.latency_samples == 2
    assert stats.latency_ms_total / stats.latency_samples == pytest.approx(3000, abs=250)


def test_replayed_trades_are_left_out_of_latency():
    count_before = sample("dbwriter_trade_to_db_seconds_count")
    stats = Stats()

    stats.add(WriteResult(trades_inserted=3), [trade(1.0, trade_id=1), trade(600, replay=True, trade_id=2), trade(1.0, trade_id=3)])

    assert stats.latency_samples == 2
    assert stats.latency_ms_total / stats.latency_samples < 2000
    assert sample("dbwriter_trade_to_db_seconds_count") - count_before == 2


def test_a_trade_from_the_future_records_zero_seconds_in_the_histogram():
    # Clock skew between Coinbase and this machine must not push the histogram sum below zero.
    sum_before = sample("dbwriter_trade_to_db_seconds_sum")

    Stats().add(WriteResult(trades_inserted=1), [trade(-5.0)])

    assert sample("dbwriter_trade_to_db_seconds_sum") - sum_before == 0


def test_report_logs_rates_and_average_latency_then_starts_a_new_window(clock, caplog):
    stats = Stats()
    stats.add(WriteResult(trades_inserted=50, tickers_inserted=20, duplicates=4, rejected=1), [trade(0.5)])
    stats.bad = 2
    clock.now += 10

    with caplog.at_level(logging.INFO, logger="db-writer"):
        stats.report()

    message = caplog.records[-1].getMessage()
    assert "trades/s=5.0 tickers/s=2.0 duplicates=4 rejected=1 bad=2" in message
    assert "avg_trade_to_db_ms=" in message
    assert (stats.trades, stats.tickers, stats.duplicates, stats.rejected, stats.bad) == (0, 0, 0, 0, 0)
    assert stats.latency_samples == 0
    assert stats.window_start == clock.now


def test_report_with_no_trades_shows_zero_latency(clock, caplog):
    stats = Stats()
    clock.now += 5

    with caplog.at_level(logging.INFO, logger="db-writer"):
        stats.report()

    assert "avg_trade_to_db_ms=0" in caplog.records[-1].getMessage()
