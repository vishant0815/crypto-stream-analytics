"""Unit tests for the WebSocket client helpers, JSON encoding, the console sink and settings parsing."""

import json
import logging
from datetime import datetime, timezone
from decimal import Decimal

from app.client import CHANNELS, CoinbaseStream
from app.config import _list
from app.producer import ConsoleSink, to_json


def stream() -> CoinbaseStream:
    return CoinbaseStream("wss://example.test", ["BTC-USD", "ETH-USD"])


# --- subscribe messages ------------------------------------------------------------------------


def test_one_subscribe_message_per_channel_with_every_pair():
    messages = [json.loads(raw) for raw in stream()._subscribe_messages()]

    assert [m["channel"] for m in messages] == list(CHANNELS)
    for message in messages:
        assert message["type"] == "subscribe"
        assert message["product_ids"] == ["BTC-USD", "ETH-USD"]


# --- sequence gap tracking ---------------------------------------------------------------------


def test_consecutive_sequence_numbers_are_not_a_gap():
    client = stream()
    for seq in (7, 8, 9, 10):
        client._check_sequence({"sequence_num": seq})
    assert client.sequence_gaps == 0


def test_a_skipped_sequence_number_is_counted_and_logged(caplog):
    client = stream()
    with caplog.at_level(logging.WARNING, logger="app.client"):
        for seq in (1, 2, 5, 6):
            client._check_sequence({"sequence_num": seq})

    assert client.sequence_gaps == 1
    assert "expected 3, got 5" in caplog.text


def test_messages_without_an_integer_sequence_are_ignored():
    client = stream()
    client._check_sequence({"sequence_num": 1})
    client._check_sequence({"channel": "heartbeats"})
    client._check_sequence({"sequence_num": "3"})
    client._check_sequence({"sequence_num": 2})
    assert client.sequence_gaps == 0


def test_the_first_message_only_sets_the_starting_point():
    client = stream()
    client._check_sequence({"sequence_num": 500})
    assert client.sequence_gaps == 0


# --- JSON encoding and the console sink --------------------------------------------------------


def test_to_json_is_compact_utf8_and_keeps_decimal_precision():
    when = datetime(2026, 10, 29, 12, 0, tzinfo=timezone.utc)
    encoded = to_json({"price": Decimal("67000.12000000"), "time": when, "pair": "BTC-USD"})

    assert isinstance(encoded, bytes)
    assert b", " not in encoded and b": " not in encoded
    assert json.loads(encoded) == {
        "price": "67000.12000000",
        "time": "2026-10-29 12:00:00+00:00",
        "pair": "BTC-USD",
    }


def test_console_sink_prints_and_counts_each_event(capsys):
    sink = ConsoleSink()
    sink.publish("raw.trades", "BTC-USD", {"price": Decimal("1.5")})
    sink.publish("raw.ticker", None, {"price": Decimal("2")})

    lines = capsys.readouterr().out.splitlines()
    assert lines == ['[raw.trades] BTC-USD: {"price":"1.5"}', '[raw.ticker] None: {"price":"2"}']
    assert (sink.sent, sink.failed) == (2, 0)


# --- settings ----------------------------------------------------------------------------------


def test_pair_lists_are_trimmed_upper_cased_and_skip_blanks(monkeypatch):
    monkeypatch.setenv("PRODUCT_IDS", " btc-usd, ,eth-usd ,,")
    assert _list("PRODUCT_IDS", "SOL-USD") == ["BTC-USD", "ETH-USD"]


def test_pair_lists_fall_back_to_the_default(monkeypatch):
    monkeypatch.delenv("PRODUCT_IDS", raising=False)
    assert _list("PRODUCT_IDS", "BTC-USD,SOL-USD") == ["BTC-USD", "SOL-USD"]
