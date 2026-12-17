"""Unit tests for the JDBC settings and the model registry, with no Spark session or database.

The registry is driven through a fake psycopg connection that records the SQL it is given.
"""

import json
from datetime import datetime, timezone

import pytest

from ml import registry
from streaming.config import Settings

# --- Settings.jdbc -----------------------------------------------------------------------------


def jdbc(url):
    return Settings(database_url=url).jdbc


def test_database_url_becomes_spark_jdbc_options():
    assert jdbc("postgresql://crypto:secret@db.internal:6543/analytics") == {
        "url": "jdbc:postgresql://db.internal:6543/analytics",
        "user": "crypto",
        "password": "secret",
        "driver": "org.postgresql.Driver",
    }


def test_the_default_postgres_port_is_filled_in():
    assert jdbc("postgresql://crypto:secret@db/crypto")["url"] == "jdbc:postgresql://db:5432/crypto"


def test_percent_encoded_credentials_are_decoded():
    # A password with @, : or / has to be percent-encoded inside a URL.
    options = jdbc("postgresql://app%2Buser:p%40ss%3Aw%2Frd@db:5432/crypto")
    assert (options["user"], options["password"]) == ("app+user", "p@ss:w/rd")


def test_a_url_without_credentials_gives_empty_user_and_password():
    options = jdbc("postgresql://db:5432/crypto")
    assert (options["user"], options["password"]) == ("", "")


# --- the model registry ------------------------------------------------------------------------


class FakeConnection:
    """Stands in for a psycopg connection: records SQL and returns one canned row."""

    def __init__(self, row=None):
        self.row = row
        self.statements = []
        self.in_transaction = False

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def transaction(self):
        connection = self

        class Transaction:
            def __enter__(self):
                connection.in_transaction = True

            def __exit__(self, *exc):
                return False

        return Transaction()

    def execute(self, sql, params=None):
        self.statements.append((" ".join(sql.split()), params, self.in_transaction))
        return self

    def fetchone(self):
        return self.row


@pytest.fixture()
def connect(monkeypatch):
    """Patch psycopg.connect; call the fixture with the row the next query should return."""
    made = []

    def install(row=None):
        conn = FakeConnection(row)
        made.append(conn)
        monkeypatch.setattr(registry.psycopg, "connect", lambda url: conn)
        return conn

    install.made = made
    return install


def test_no_active_model_gives_none(connect):
    connect(row=None)
    assert registry.active_model("postgresql://x") is None


def test_the_active_model_is_read_from_its_row(connect):
    conn = connect(row=("2026-12-01-a", "/models/a", 2.5, {"normal_clusters": [0, 2], "k": 4}))

    model = registry.active_model("postgresql://x")

    assert model == registry.ActiveModel(version="2026-12-01-a", path="/models/a", threshold=2.5, normal_clusters=[0, 2])
    assert "WHERE is_active" in conn.statements[0][0]


def test_an_active_model_without_normal_clusters_gets_an_empty_list(connect):
    connect(row=("v1", "/models/v1", 1.0, {}))
    assert registry.active_model("postgresql://x").normal_clusters == []


def register(activate):
    registry.register(
        "postgresql://x",
        version="v2",
        path="/models/v2",
        data_from=datetime(2026, 12, 1, tzinfo=timezone.utc),
        data_to=datetime(2026, 12, 8, tzinfo=timezone.utc),
        training_rows=12_000,
        k=4,
        silhouette=0.61,
        threshold=3.2,
        alert_rate=0.01,
        features=["abs_ret_z", "range_z"],
        details={"normal_clusters": [1], "trained_at": datetime(2026, 12, 8, 21, 0, tzinfo=timezone.utc)},
        activate=activate,
    )


def test_activating_a_model_retires_the_old_one_in_the_same_transaction(connect):
    conn = connect()
    register(activate=True)

    (retire_sql, _, retire_in_tx), (insert_sql, params, insert_in_tx) = conn.statements
    assert retire_sql.startswith("UPDATE model_registry SET is_active = false")
    assert insert_sql.startswith("INSERT INTO model_registry")
    assert retire_in_tx and insert_in_tx
    assert params[-1] is True


def test_a_model_registered_without_activating_leaves_the_live_one_alone(connect):
    conn = connect()
    register(activate=False)

    assert len(conn.statements) == 1
    assert conn.statements[0][0].startswith("INSERT INTO model_registry")
    assert conn.statements[0][1][-1] is False


def test_features_and_details_are_stored_as_json_including_dates(connect):
    conn = connect()
    register(activate=False)

    params = conn.statements[0][1]
    features, details = params[9], params[10]
    assert json.loads(features) == ["abs_ret_z", "range_z"]
    assert json.loads(details) == {"normal_clusters": [1], "trained_at": "2026-12-08 21:00:00+00:00"}
    assert params[:4] == ("v2", "/models/v2", datetime(2026, 12, 1, tzinfo=timezone.utc),
                          datetime(2026, 12, 8, tzinfo=timezone.utc))
