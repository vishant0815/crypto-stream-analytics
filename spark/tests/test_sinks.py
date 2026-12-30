"""The database and JDBC side of the streaming sinks, with psycopg and Spark replaced by fakes.

No database, Kafka or Spark session is needed: the functions here only build SQL and rows.
"""

import json
import sys
import time
from types import SimpleNamespace

import pytest

from ml.features import FEATURES
from streaming import sinks


class DeadlockDetected(Exception):
    pass


class SerializationFailure(Exception):
    pass


@pytest.fixture
def db(monkeypatch):
    """A fake psycopg that records every statement and can fail the first few connections."""
    state = SimpleNamespace(connects=0, fail_first=0, failure=DeadlockDetected, executed=[], batches=[], sleeps=[])

    class Cursor:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, sql, params):
            state.executed.append((sql, params))

        def executemany(self, sql, rows):
            state.batches.append((sql, list(rows)))

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def cursor(self):
            return Cursor()

    def connect(url, application_name):
        state.connects += 1
        if state.connects <= state.fail_first:
            raise state.failure("could not serialize access")
        return Connection()

    errors = SimpleNamespace(DeadlockDetected=DeadlockDetected, SerializationFailure=SerializationFailure)
    monkeypatch.setitem(sys.modules, "psycopg", SimpleNamespace(connect=connect, errors=errors))
    monkeypatch.setitem(sys.modules, "psycopg.errors", errors)
    monkeypatch.setattr(time, "sleep", state.sleeps.append)
    return state


def row(pair, bucket, close):
    return {"pair": pair, "bucket": bucket, "close": close}


class TestUpsertPartition:
    def write(self, rows):
        sinks._upsert_partition("UPSERT", ["close"])(rows)

    def test_rows_are_written_in_pair_then_time_order_after_their_pairs(self, db):
        self.write([row("ETH-USD", "10:01", 2), row("BTC-USD", "10:01", 4), row("BTC-USD", "10:00", 3)])

        assert [params for _, params in db.executed] == [("BTC-USD", "BTC", "USD"), ("ETH-USD", "ETH", "USD")]
        [(sql, rows)] = db.batches
        assert sql == "UPSERT"
        assert rows == [("10:00", 3, "BTC-USD"), ("10:01", 4, "BTC-USD"), ("10:01", 2, "ETH-USD")]

    def test_an_empty_partition_opens_no_connection(self, db):
        self.write([])
        assert db.connects == 0

    @pytest.mark.parametrize("failure", [DeadlockDetected, SerializationFailure])
    def test_a_deadlock_or_serialization_failure_is_retried(self, db, failure):
        db.fail_first, db.failure = 2, failure
        self.write([row("BTC-USD", "10:00", 3)])
        assert db.connects == 3
        assert db.sleeps == [pytest.approx(0.1), pytest.approx(0.2)]
        assert len(db.batches) == 1

    def test_it_gives_up_after_five_attempts(self, db):
        db.fail_first = 5
        with pytest.raises(DeadlockDetected):
            self.write([row("BTC-USD", "10:00", 3)])
        assert db.connects == 5 and db.batches == []

    def test_other_errors_are_not_retried(self, db):
        db.fail_first, db.failure = 1, ConnectionError
        with pytest.raises(ConnectionError):
            self.write([row("BTC-USD", "10:00", 3)])
        assert db.connects == 1


def test_the_upsert_sql_matches_its_columns():
    for sql, columns, table in [(sinks.CANDLE_UPSERT, sinks.CANDLE_COLUMNS, "candles_1m"),
                                (sinks.INDICATOR_UPSERT, sinks.INDICATOR_COLUMNS, "candle_indicators")]:
        assert sql.startswith(f"INSERT INTO {table} (bucket, pair_id, {', '.join(columns)}, updated_at)")
        assert sql.count("%s") == len(columns) + 2  # bucket, the columns, and the symbol
        assert "ON CONFLICT (pair_id, bucket) DO UPDATE" in sql
        assert all(f"{c} = EXCLUDED.{c}" in sql for c in columns)


def test_alerts_are_written_in_pair_then_time_order_with_their_evidence(db):
    def alert(pair, minute, score):
        return {"pair": pair, "bucket_iso": f"2026-12-30T10:{minute}:00+00:00", "alert_type": "anomaly",
                "score": score, "driver": "volume", "model_ver": "kmeans-v2", **{f: 1.5 for f in FEATURES}}

    sinks.upsert_alerts([alert("ETH-USD", "02", 3), alert("BTC-USD", "05", 4), alert("BTC-USD", "01", 2)])

    [(sql, rows)] = db.batches
    assert sql == sinks.ALERT_UPSERT
    assert [(r[-1], r[0][14:16]) for r in rows] == [("BTC-USD", "01"), ("BTC-USD", "05"), ("ETH-USD", "02")]
    first = rows[0]
    assert (first[1], first[2], first[4]) == ("anomaly", 2.0, "kmeans-v2")
    assert isinstance(first[2], float)
    assert json.loads(first[3]) == {"driver": "volume", "features": {f: 1.5 for f in FEATURES}}


class FakeSpark:
    def __init__(self):
        self.options, self.empty_schema = {}, None
        self.read = self

    def createDataFrame(self, rows, schema):
        self.empty_schema = schema
        return "empty"

    def format(self, name):
        self.options["format"] = name
        return self

    def option(self, key, value):
        self.options[key] = value
        return self

    def load(self):
        return "history"


class TestReadCandleHistory:
    START, END = "2026-12-30T09:00:00+00:00", "2026-12-30T10:00:00.123456Z"

    def test_only_well_formed_symbols_reach_the_query(self):
        spark = FakeSpark()
        result = sinks.read_candle_history(spark, ["BTC-USD", "eth-usd", "X'; DROP TABLE pairs;--", "SOL-USDT"],
                                           self.START, self.END)
        query = spark.options["query"]
        assert result == "history" and spark.options["format"] == "jdbc"
        assert "IN ('BTC-USD', 'SOL-USDT')" in query
        assert "DROP" not in query and "eth-usd" not in query
        assert f"'{self.START}'::timestamptz AND '{self.END}'::timestamptz" in query

    def test_no_usable_symbols_means_an_empty_frame_and_no_query(self):
        spark = FakeSpark()
        assert sinks.read_candle_history(spark, ["bad", ""], self.START, self.END) == "empty"
        assert spark.empty_schema == sinks.HISTORY_SCHEMA and "query" not in spark.options

    @pytest.mark.parametrize(
        "start", ["2026-12-30 09:00:00", "2026-12-30T09:00:00", "now()", "2026-12-30T09:00:00Z' OR 1=1"]
    )
    def test_a_badly_formed_time_is_refused_before_any_sql(self, start):
        with pytest.raises(ValueError, match="bad time range"):
            sinks.read_candle_history(FakeSpark(), ["BTC-USD"], start, self.END)
