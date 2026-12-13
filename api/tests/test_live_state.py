"""Unit tests for LiveState: how Kafka messages are merged, filtered and batched for one push.

These need no database, Redis or Kafka; they drive LiveState directly.
"""

from datetime import datetime, timedelta, timezone

from app.config import settings
from app.live import FEATURE_KEYS, TRADES_PER_PUSH, LiveState, _epoch, _num


def iso(seconds_ago: float = 0.0) -> str:
    when = datetime.now(timezone.utc) - timedelta(seconds=seconds_ago)
    return when.strftime("%Y-%m-%dT%H:%M:%S.%fZ")


def candle(minute: str, close: float) -> dict:
    return {"pair": "BTC-USD", "type": "candle", "bucket": f"2026-12-13T21:{minute}:00Z",
            "open": 1.0, "high": 2.0, "low": 0.5, "close": close, "volume": 3.0, "vwap": 1.5, "trade_count": 7}


def test_numbers_are_parsed_and_junk_becomes_none():
    assert _num("67000.12") == 67000.12
    assert _num(3) == 3.0
    assert [_num(v) for v in (None, "", "n/a", [1])] == [None, None, None, None]


def test_exchange_times_become_epoch_seconds():
    assert _epoch("2026-10-31T21:44:00.000000Z") == datetime(2026, 10, 31, 21, 44, tzinfo=timezone.utc).timestamp()
    assert _epoch(None) is None
    assert _epoch("") is None
    assert _epoch("yesterday") is None


def test_messages_without_a_pair_are_ignored():
    state = LiveState()
    state.apply(settings.topic_ticker, {"price": "1"})
    state.apply(settings.topic_ticker, {"pair": None, "price": "1"})

    assert state.last_message_at is None
    assert state.take_update() is None


def test_a_ticker_updates_the_latest_state_and_the_next_push():
    state = LiveState()
    state.apply(settings.topic_ticker, {
        "pair": "ETH-USD", "price": "3500.5", "price_pct_chg_24h": "-1.25", "best_bid": "3500.4",
        "best_ask": "", "exchange_time": "2026-12-13T21:00:00Z",
    })

    ticker = state.snapshot()["ETH-USD"]["ticker"]
    assert ticker["price"] == 3500.5
    assert ticker["change_24h_pct"] == -1.25
    assert ticker["best_ask"] is None
    assert ticker["time"] == _epoch("2026-12-13T21:00:00Z")
    assert state.take_update() == {"ETH-USD": {"ticker": ticker}}
    assert state.take_update() is None  # the queue was cleared


def test_only_live_trades_are_pushed_newest_first():
    state = LiveState()
    trade = {"pair": "BTC-USD", "price": "67000", "size": "0.01", "side": "BUY"}
    state.apply(settings.topic_trades, {**trade, "trade_id": 1, "exchange_time": iso(5)})
    state.apply(settings.topic_trades, {**trade, "trade_id": 2, "exchange_time": iso(1)})
    state.apply(settings.topic_trades, {**trade, "trade_id": 3, "exchange_time": iso(1), "replay": True})
    state.apply(settings.topic_trades, {**trade, "trade_id": 4, "exchange_time": iso(120)})  # too old to be live
    state.apply(settings.topic_trades, {**trade, "trade_id": 5})  # no time

    trades = state.take_update()["BTC-USD"]["trades"]
    assert [t["trade_id"] for t in trades] == [2, 1]
    assert trades[0]["price"] == 67000.0 and trades[0]["size"] == 0.01
    assert state.received["trade"] == 5  # every message is still counted


def test_one_push_keeps_only_the_most_recent_trades():
    state = LiveState()
    for trade_id in range(TRADES_PER_PUSH + 10):
        state.apply(settings.topic_trades, {"pair": "BTC-USD", "trade_id": trade_id, "price": "1", "exchange_time": iso(1)})

    trades = state.take_update()["BTC-USD"]["trades"]
    assert len(trades) == TRADES_PER_PUSH
    assert trades[0]["trade_id"] == TRADES_PER_PUSH + 9


def test_a_late_candle_for_an_earlier_minute_does_not_replace_the_latest():
    state = LiveState()
    state.apply(settings.topic_metrics, candle("45", close=101.0))
    state.apply(settings.topic_metrics, candle("44", close=99.0))

    assert state.snapshot()["BTC-USD"]["candle"]["close"] == 101.0
    pushed = state.take_update()["BTC-USD"]["candles"]
    assert [c["close"] for c in pushed] == [99.0, 101.0]  # oldest first
    assert pushed[1]["trades"] == 7


def test_a_candle_sent_again_for_the_same_minute_is_pushed_once_with_the_newest_values():
    state = LiveState()
    state.apply(settings.topic_metrics, candle("45", close=100.0))
    state.apply(settings.topic_metrics, candle("45", close=100.5))

    pushed = state.take_update()["BTC-USD"]["candles"]
    assert [c["close"] for c in pushed] == [100.5]
    assert state.snapshot()["BTC-USD"]["candle"]["close"] == 100.5


def test_metrics_without_a_bucket_are_ignored():
    state = LiveState()
    state.apply(settings.topic_metrics, {"pair": "BTC-USD", "type": "candle", "close": 1.0})

    assert state.received["candle"] == 0
    assert state.take_update() is None


def test_indicators_are_kept_without_the_routing_fields():
    state = LiveState()
    state.apply(settings.topic_metrics, {"pair": "BTC-USD", "type": "indicators", "bucket": "2026-12-13T21:45:00Z",
                                         "sma_20": 100.0, "rsi_14": 55.0})

    expected = {"sma_20": 100.0, "rsi_14": 55.0, "time": int(_epoch("2026-12-13T21:45:00Z"))}
    assert state.snapshot()["BTC-USD"]["indicators"] == expected
    assert state.take_update() == {"BTC-USD": {"indicators": [expected]}}


def test_alerts_keep_only_the_known_model_features():
    state = LiveState()
    state.apply(settings.topic_alerts, {
        "pair": "SOL-USD", "bucket": "2026-12-13T21:45:00Z", "alert_type": "anomaly", "score": 0.97,
        "model_ver": "v3", "driver": "abs_ret_z", "abs_ret_z": 4.2, "range_z": 3.1, "internal_debug": "x",
    })
    state.apply(settings.topic_alerts, {"pair": "SOL-USD", "alert_type": "anomaly"})  # no bucket

    alerts = state.take_update()["SOL-USD"]["alerts"]
    assert len(alerts) == 1
    assert alerts[0]["features"] == {"abs_ret_z": 4.2, "range_z": 3.1}
    assert set(alerts[0]["features"]) <= set(FEATURE_KEYS)
    assert state.received["alert"] == 1


def test_one_push_groups_every_kind_of_change_by_pair():
    state = LiveState()
    state.apply(settings.topic_ticker, {"pair": "BTC-USD", "price": "1"})
    state.apply(settings.topic_ticker, {"pair": "ETH-USD", "price": "2"})
    state.apply(settings.topic_metrics, {**candle("45", 1.0)})
    state.apply(settings.topic_trades, {"pair": "ETH-USD", "trade_id": 9, "price": "2", "exchange_time": iso(1)})

    update = state.take_update()
    assert set(update) == {"BTC-USD", "ETH-USD"}
    assert set(update["BTC-USD"]) == {"ticker", "candles"}
    assert set(update["ETH-USD"]) == {"ticker", "trades"}


def test_health_before_and_after_the_first_message():
    state = LiveState()
    assert state.health() == {"messages": {}, "messages_per_s": {}, "last_message_age_s": None}

    state.apply(settings.topic_ticker, {"pair": "BTC-USD", "price": "1"})
    health = state.health()
    assert health["messages"] == {"ticker": 1}
    assert 0 <= health["last_message_age_s"] < 5
