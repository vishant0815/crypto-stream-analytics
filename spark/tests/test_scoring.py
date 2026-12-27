"""How the live scorer picks up, keeps and drops models. No Spark session or database needed:
the registry, model loading and the scoring functions are replaced with small fakes."""

import logging
from types import SimpleNamespace

import pytest

from ml.model import RULES_VERSION
from ml.registry import ActiveModel
from streaming import scoring

V1 = ActiveModel(version="kmeans-v1", path="hdfs://namenode:8020/models/v1", threshold=2.5, normal_clusters=[0, 2])
V2 = ActiveModel(version="kmeans-v2", path="hdfs://namenode:8020/models/v2", threshold=3.0, normal_clusters=[1])


@pytest.fixture
def world(monkeypatch):
    """A registry answering from a queue, a model loader that records paths, and a hand-wound clock."""
    state = SimpleNamespace(registry=[], loads=[], failing_paths=set(), now=1000.0, registry_reads=0)

    def active_model(_url):
        state.registry_reads += 1
        answer = state.registry.pop(0)
        if isinstance(answer, Exception):
            raise answer
        return answer

    def load(path):
        state.loads.append(path)
        if path in state.failing_paths:
            raise OSError("HDFS unreachable")
        return SimpleNamespace(path=path)

    monkeypatch.setattr(scoring, "active_model", active_model)
    monkeypatch.setattr(scoring, "PipelineModel", SimpleNamespace(load=load))
    monkeypatch.setattr(scoring.time, "monotonic", lambda: state.now)
    monkeypatch.setattr(scoring.log, "disabled", False)
    return state


def test_it_scores_with_the_rules_until_a_model_is_found(world):
    scorer = scoring.LiveScorer(refresh_s=60)
    assert scorer.version == RULES_VERSION

    world.registry.append(None)
    scorer.refresh(force=True)
    assert (scorer.version, world.loads) == (RULES_VERSION, [])


def test_the_active_model_is_loaded_once(world):
    scorer = scoring.LiveScorer(refresh_s=60)
    world.registry += [V1, V1]

    scorer.refresh(force=True)
    scorer.refresh(force=True)

    assert scorer.version == "kmeans-v1"
    assert world.loads == [V1.path]


def test_a_newly_trained_model_replaces_the_old_one(world):
    scorer = scoring.LiveScorer(refresh_s=60)
    world.registry += [V1, V2]
    scorer.refresh(force=True)
    scorer.refresh(force=True)
    assert scorer.version == "kmeans-v2"
    assert world.loads == [V1.path, V2.path]


def test_a_registry_outage_keeps_the_current_model(world, caplog):
    scorer = scoring.LiveScorer(refresh_s=60)
    world.registry += [V1, ConnectionError("database is down")]
    scorer.refresh(force=True)

    with caplog.at_level(logging.WARNING, logger="scoring"):
        scorer.refresh(force=True)

    assert scorer.version == "kmeans-v1"
    assert "could not read the model registry" in caplog.text and "keeping kmeans-v1" in caplog.text


def test_a_model_that_wont_load_keeps_the_current_one(world, caplog):
    scorer = scoring.LiveScorer(refresh_s=60)
    world.failing_paths.add(V2.path)
    world.registry += [V1, V2]
    scorer.refresh(force=True)

    with caplog.at_level(logging.WARNING, logger="scoring"):
        scorer.refresh(force=True)

    assert scorer.version == "kmeans-v1"
    assert "could not load model kmeans-v2" in caplog.text


def test_a_model_that_wont_load_at_start_leaves_the_rules_in_charge(world):
    scorer = scoring.LiveScorer(refresh_s=60)
    world.failing_paths.add(V1.path)
    world.registry.append(V1)
    scorer.refresh(force=True)
    assert scorer.version == RULES_VERSION and scorer.model is None


def test_deactivating_the_model_falls_back_to_the_rules(world):
    scorer = scoring.LiveScorer(refresh_s=60)
    world.registry += [V1, None]
    scorer.refresh(force=True)
    scorer.refresh(force=True)
    assert scorer.version == RULES_VERSION
    assert scorer.active is None and scorer.model is None


def test_the_registry_is_read_at_most_once_per_refresh_interval(world):
    scorer = scoring.LiveScorer(refresh_s=60)
    world.registry += [V1, V1]

    scorer.refresh()                # first call always checks
    world.now += 59
    scorer.refresh()                # too soon: no read
    assert world.registry_reads == 1

    world.now += 1
    scorer.refresh()                # interval passed
    assert world.registry_reads == 2


def test_score_refreshes_then_uses_the_model_or_the_rules(world, monkeypatch):
    calls = []
    monkeypatch.setattr(scoring, "score_with_rules", lambda df: calls.append(("rules", df)) or "rules-scored")
    monkeypatch.setattr(
        scoring, "score_with_model",
        lambda model, threshold, version, df, normal: calls.append(("model", model.path, threshold, version, normal))
        or "model-scored",
    )
    scorer = scoring.LiveScorer(refresh_s=60)

    world.registry.append(None)
    assert scorer.score("features") == "rules-scored"

    world.now += 60
    world.registry.append(V1)
    assert scorer.score("features") == "model-scored"
    assert calls == [("rules", "features"), ("model", V1.path, 2.5, "kmeans-v1", [0, 2])]
