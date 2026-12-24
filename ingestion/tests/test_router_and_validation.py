"""The paths through route() other than trades, the stats log line, and what a trade must look like."""

import logging

import pytest
from prometheus_client import REGISTRY

from app import main
from app.main import Stats, route
from app.models import _to_datetime, parse_market_trades

from .test_models import TICKER_MESSAGE, FakeSink


def value(name: str, **labels: str) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0.0


def trade(**changes) -> dict:
    raw = {"trade_id": "1", "product_id": "BTC-USD", "price": "67000", "size": "0.1",
           "side": "BUY", "time": "2026-10-29T12:00:00Z"}
    return raw | changes


def parse(*trades: dict):
    return parse_market_trades({"channel": "market_trades", "events": [{"type": "update", "trades": list(trades)}]})


class TestRoute:
    def test_tickers_go_to_the_ticker_topic_keyed_by_pair(self):
        sink, stats = FakeSink(), Stats()
        tickers = value("ingestion_events_total", kind="ticker")

        route(TICKER_MESSAGE, sink, stats)

        [(topic, key, payload)] = sink.messages
        assert (topic, key, payload["price"]) == ("raw.ticker", "ETH-USD", "2500.5")
        assert (stats.tickers, stats.trades, stats.dlq) == (1, 0, 0)
        assert value("ingestion_events_total", kind="ticker") == tickers + 1

    def test_unreadable_frames_go_to_the_dlq_with_the_raw_payload(self):
        sink, stats = FakeSink(), Stats()
        dlq = value("ingestion_dlq_total")
        frame = {"channel": "_invalid", "raw": "{not json"}

        route(frame, sink, stats)

        [(topic, key, payload)] = sink.messages
        assert (topic, key) == ("dlq.trades", None)
        assert payload["error"] == "bad message" and payload["raw"] == frame and "ingest_time" in payload
        assert stats.dlq == 1
        assert value("ingestion_dlq_total") == dlq + 1

    def test_coinbase_errors_are_logged_and_kept_in_the_dlq(self, caplog):
        sink, stats = FakeSink(), Stats()
        with caplog.at_level(logging.ERROR, logger="ingestion"):
            route({"type": "error", "message": "failure to subscribe"}, sink, stats)

        assert [m[0] for m in sink.messages] == ["dlq.trades"]
        assert "coinbase error: failure to subscribe" in caplog.text

    @pytest.mark.parametrize("channel", ["subscriptions", "heartbeats", "level2", None])
    def test_other_channels_publish_nothing(self, channel):
        sink, stats = FakeSink(), Stats()
        route({"channel": channel, "events": [{"trades": [trade()]}]}, sink, stats)
        assert sink.messages == []
        assert (stats.trades, stats.tickers, stats.dlq) == (0, 0, 0)


def test_the_stats_line_shows_rates_and_starts_a_new_window(monkeypatch, caplog):
    clock = iter([100.0, 110.0, 110.0])
    monkeypatch.setattr(main.time, "monotonic", lambda: next(clock))
    stats = Stats()
    stats.trades, stats.tickers, stats.dlq = 50, 20, 3
    stream = type("Stream", (), {"reconnects": 1, "sequence_gaps": 2})()
    sink = FakeSink()
    sink.sent, sink.failed = 70, 0

    with caplog.at_level(logging.INFO, logger="ingestion"):
        stats.report(sink, stream)

    assert "trades/s=5.0 tickers/s=2.0 dlq=3 delivered=70 failed=0 reconnects=1 seq_gaps=2" in caplog.text
    assert (stats.trades, stats.tickers, stats.dlq) == (0, 0, 3)  # the DLQ count is a running total


class TestTradeValidation:
    @pytest.mark.parametrize(
        "changes",
        [
            {"price": "0"},
            {"size": "-0.1"},
            {"side": "buy"},
            {"product_id": "btc-usd"},
            {"product_id": ""},
            {"price": "abc"},
            {"time": None},
        ],
    )
    def test_bad_trades_are_kept_raw_for_the_dlq(self, changes):
        bad = trade(**changes)
        result = parse(bad)
        assert result.events == []
        [error] = result.errors
        assert error["raw"] == bad and error["error"]

    def test_one_bad_trade_does_not_drop_the_rest(self):
        result = parse(trade(trade_id="1"), trade(trade_id="2", price="0"), trade(trade_id="3"))
        assert [t.trade_id for t in result.events] == ["1", "3"]
        assert [e["raw"]["trade_id"] for e in result.errors] == ["2"]

    def test_numeric_trade_ids_are_stored_as_text(self):
        assert parse(trade(trade_id=987654321)).events[0].trade_id == "987654321"


@pytest.mark.parametrize(
    ("given", "expected"),
    [
        ("2026-10-29T12:00:00.123456789Z", "2026-10-29T12:00:00.123456Z"),
        ("2026-10-29T12:00:00.123Z", "2026-10-29T12:00:00.123Z"),
        ("2026-10-29T12:00:00Z", "2026-10-29T12:00:00Z"),
        (None, None),
    ],
)
def test_only_digits_past_microseconds_are_trimmed(given, expected):
    assert _to_datetime(given) == expected
