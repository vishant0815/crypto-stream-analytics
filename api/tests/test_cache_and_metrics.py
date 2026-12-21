"""The REST cache, pair validation, request metrics and settings parsing, without any services.

Redis is a small in-memory fake and the middleware wraps a bare ASGI app, so these run anywhere:
  pytest --noconftest tests/test_cache_and_metrics.py
"""

import asyncio
import json
from types import SimpleNamespace

import pytest
from fastapi import HTTPException
from prometheus_client import REGISTRY

from app import config, main, metrics


def sample(name: str, **labels) -> float:
    return REGISTRY.get_sample_value(name, labels) or 0.0


class FakeRedis:
    def __init__(self, stored=None, fail_get=False, fail_set=False):
        self.stored = dict(stored or {})
        self.fail_get, self.fail_set = fail_get, fail_set
        self.sets = []

    async def get(self, key):
        if self.fail_get:
            raise ConnectionError("redis is down")
        return self.stored.get(key)

    async def set(self, key, value, px):
        if self.fail_set:
            raise ConnectionError("redis is down")
        self.sets.append((key, value, px))
        self.stored[key] = value


def fetch(redis, key="candles:BTC-USD", value=None):
    """Run cached() once. Returns (result, number of database loads)."""
    loads = []

    async def load():
        loads.append(1)
        return value if value is not None else [{"close": 101.5}]

    request = SimpleNamespace(app=SimpleNamespace(state=SimpleNamespace(redis=redis)))
    return asyncio.run(main.cached(request, key, load)), len(loads)


def test_a_cache_hit_skips_the_database():
    redis = FakeRedis({"candles:BTC-USD": json.dumps([{"close": 99}])})
    hits = sample("api_cache_total", result="hit")

    assert fetch(redis) == ([{"close": 99}], 0)
    assert sample("api_cache_total", result="hit") == hits + 1
    assert redis.sets == []


def test_a_miss_loads_once_and_stores_for_the_ttl():
    redis = FakeRedis()
    misses = sample("api_cache_total", result="miss")

    assert fetch(redis) == ([{"close": 101.5}], 1)
    assert sample("api_cache_total", result="miss") == misses + 1
    [(key, value, px)] = redis.sets
    assert (key, json.loads(value), px) == ("candles:BTC-USD", [{"close": 101.5}], int(config.settings.cache_ttl_s * 1000))


def test_values_json_cannot_encode_are_stored_as_numbers():
    from decimal import Decimal

    redis = FakeRedis()
    fetch(redis, value={"price": Decimal("64000.25")})
    assert json.loads(redis.sets[0][1]) == {"price": 64000.25}


def test_with_redis_down_every_request_still_gets_an_answer():
    errors = sample("api_cache_total", result="error")

    assert fetch(FakeRedis(fail_get=True, fail_set=True)) == ([{"close": 101.5}], 1)
    assert sample("api_cache_total", result="error") == errors + 1


@pytest.mark.parametrize("pair", ["BTC-USD", "ETH-GBP", "SHIB-USDT", "1INCH-EUR"])
def test_pairs_like_btc_usd_are_accepted(pair):
    assert main.check_pair(pair) == pair


@pytest.mark.parametrize("pair", ["btc-usd", "BTCUSD", "BTC-", "B-USD", "BTC-USD;DROP", "BTC-US1", ""])
def test_anything_else_is_rejected_with_422(pair):
    with pytest.raises(HTTPException) as err:
        main.check_pair(pair)
    assert err.value.status_code == 422


def run_middleware(scope, status=200, route="/api/pairs", fail=False):
    async def app(scope, receive, send):
        if route is not None:
            scope["route"] = SimpleNamespace(path=route)
        if fail:
            raise RuntimeError("handler crashed")
        await send({"type": "http.response.start", "status": status, "headers": []})
        await send({"type": "http.response.body", "body": b""})

    async def receive():
        return {"type": "http.request"}

    async def send(message):
        pass

    asyncio.run(metrics.MetricsMiddleware(app)(scope, receive, send))


def test_requests_are_counted_by_route_template_and_status():
    before = sample("api_requests_total", route="/api/candles", status="404")
    run_middleware({"type": "http", "path": "/api/candles"}, status=404, route="/api/candles")
    assert sample("api_requests_total", route="/api/candles", status="404") == before + 1
    assert sample("api_request_seconds_count", route="/api/candles") >= 1


def test_a_crash_counts_as_500_and_an_unknown_path_as_unmatched():
    before = sample("api_requests_total", route="unmatched", status="500")
    with pytest.raises(RuntimeError):
        run_middleware({"type": "http", "path": "/nowhere"}, route=None, fail=True)
    assert sample("api_requests_total", route="unmatched", status="500") == before + 1


def test_metrics_scrapes_and_websockets_are_not_counted():
    run_middleware({"type": "http", "path": "/metrics"}, route="/metrics")
    run_middleware({"type": "websocket", "path": "/ws/live"}, route="/ws/live")
    assert sample("api_requests_total", route="/metrics", status="200") == 0
    assert sample("api_requests_total", route="/ws/live", status="200") == 0
    assert sample("api_request_seconds_count", route="/ws/live") == 0


def test_comma_separated_settings_ignore_spaces_and_blanks(monkeypatch):
    monkeypatch.setenv("CORS_ORIGINS", " https://a.example , ,https://b.example,")
    assert config._list("CORS_ORIGINS", "x") == ["https://a.example", "https://b.example"]
    monkeypatch.delenv("CORS_ORIGINS")
    assert config._list("CORS_ORIGINS", "http://localhost:3000") == ["http://localhost:3000"]
