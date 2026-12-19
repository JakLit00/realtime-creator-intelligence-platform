from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch

import pytest

from src.insights.insight_service import (
    InsightService,
    build_insight_identity,
)
from src.insights.llm import (
    DEFAULT_MODEL,
    PROMPT_VERSION,
    InsightGenerationError,
)
from src.insights.schema import (
    ANOMALIES_COLLECTION,
    INSIGHTS_COLLECTION,
)
from src.insights.storage import (
    build_group_identity,
    stable_identifier,
)

NOW = datetime(2026, 12, 16, 12, 30, tzinfo=UTC)


def make_group() -> list[dict]:
    identity = build_group_identity(
        "chat",
        {
            "source": "synthetic",
            "channel_id": "test-channel",
            "window_start": NOW,
            "window_end": NOW + timedelta(minutes=1),
        },
    )

    anomalies = []

    for metric, observed, baseline in (
        ("message_count", 200.0, 100.0),
        ("question_share", 0.4, 0.1),
    ):
        anomalies.append(
            {
                **identity,
                "anomaly_id": stable_identifier(
                    "anomaly",
                    identity["group_id"],
                    metric,
                ),
                "metric": metric,
                "direction": "INCREASE",
                "observed_value": observed,
                "baseline_value": baseline,
            }
        )

    return anomalies


@pytest.fixture
def service_context(monkeypatch):
    monkeypatch.setattr(
        "src.insights.insight_service.load_recent_context",
        MagicMock(return_value={"lookback_minutes": 5}),
    )
    group = make_group()

    database = MagicMock()
    anomaly_collection = MagicMock()
    insight_collection = MagicMock()

    database.__getitem__.side_effect = {
        ANOMALIES_COLLECTION: anomaly_collection,
        INSIGHTS_COLLECTION: insight_collection,
    }.__getitem__

    anomaly_collection.find.return_value.sort.return_value = group
    insight_collection.update_one.return_value.acknowledged = True

    return (
        InsightService(database),
        insight_collection,
        group,
    )


def test_deterministic_insight_identity():
    group = make_group()

    first = build_insight_identity(group)
    second = build_insight_identity(list(reversed(group)))

    assert first == second
    assert len(first["insight_id"]) == 64


def test_insight_model_metadata():
    identity = build_insight_identity(make_group())

    assert identity["model"] == DEFAULT_MODEL
    assert identity["prompt_version"] == PROMPT_VERSION
    assert len(identity["anomaly_ids"]) == 2


def test_empty_anomaly_group_rejected():
    with pytest.raises(ValueError):
        build_insight_identity([])


def test_inconsistent_group_rejected():
    group = make_group()
    group[1]["channel_id"] = "different-channel"

    with pytest.raises(ValueError):
        build_insight_identity(group)


def test_duplicate_metric_rejected():
    group = make_group()

    with pytest.raises(ValueError):
        build_insight_identity([group[0], group[0]])


def test_invalid_anomaly_identity_rejected():
    group = make_group()
    group[0]["anomaly_id"] = "invalid"

    with pytest.raises(ValueError):
        build_insight_identity(group)


def test_existing_insight_skips_generation(service_context):
    service, collection, group = service_context

    existing = {
        **build_insight_identity(group),
        "summary": "Existing summary.",
        "suggested_action": "Review stream metrics.",
        "generated_at": NOW,
    }

    collection.find_one.return_value = existing

    with patch("src.insights.insight_service.generate_insight") as generator:
        result = service.generate_or_load(group[0]["group_id"])

    assert result == existing
    generator.assert_not_called()
    collection.update_one.assert_not_called()


def test_generate_and_persist_insight(service_context):
    service, collection, group = service_context

    identity = build_insight_identity(group)

    stored = {
        **identity,
        "summary": (
            "Message count: 200.0 vs 100.0 baseline (+100.0). "
            "Question share: 40.0% vs 10.0% baseline (+30.0 pp)."
        ),
        "suggested_action": "Review recent stream content.",
        "generated_at": NOW,
    }

    collection.find_one.side_effect = [None, stored]

    with patch(
        "src.insights.insight_service.generate_insight",
        return_value={
            "summary": "Untrusted generated summary.",
            "suggested_action": "Review recent stream content.",
            "model": DEFAULT_MODEL,
        },
    ) as generator:
        result = service.generate_or_load(group[0]["group_id"])

    generator.assert_called_once_with(
        DEFAULT_MODEL,
        group,
        context={"lookback_minutes": 5},
    )

    collection.update_one.assert_called_once()

    args = collection.update_one.call_args.args
    kwargs = collection.update_one.call_args.kwargs

    assert args[0] == {
        "insight_id": identity["insight_id"],
    }

    document = args[1]["$setOnInsert"]

    assert document["summary"] == stored["summary"]
    assert document["suggested_action"] == stored["suggested_action"]
    assert document["anomaly_ids"] == identity["anomaly_ids"]
    assert document["model"] == DEFAULT_MODEL
    assert document["prompt_version"] == PROMPT_VERSION
    assert document["generated_at"].tzinfo is not None

    assert kwargs["upsert"] is True
    assert result == stored


def test_generation_failure_does_not_write(service_context):
    service, collection, group = service_context

    collection.find_one.return_value = None

    with (
        patch(
            "src.insights.insight_service.generate_insight",
            side_effect=InsightGenerationError("Generation failed."),
        ),
        pytest.raises(InsightGenerationError),
    ):
        service.generate_or_load(group[0]["group_id"])

    collection.update_one.assert_not_called()


def test_unacknowledged_write_rejected(service_context):
    service, collection, group = service_context

    collection.find_one.return_value = None
    collection.update_one.return_value.acknowledged = False

    with (
        patch(
            "src.insights.insight_service.generate_insight",
            return_value={
                "suggested_action": "Review stream metrics.",
                "model": DEFAULT_MODEL,
            },
        ),
        pytest.raises(
            RuntimeError,
            match="Unacknowledged",
        ),
    ):
        service.generate_or_load(group[0]["group_id"])
