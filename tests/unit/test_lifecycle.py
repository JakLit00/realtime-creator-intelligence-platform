from dataclasses import replace

import pytest

from src.insights.lifecycle import (
    ChatActivity,
    LifecycleLabel,
    classify_lifecycle,
)

BEFORE = ChatActivity(
    minutes=3,
    message_count=300,
    classified_count=270,
    farewell_count=0,
    farewell_evaluated_count=300,
    question_count=15,
    technical_issue_count=0,
)

OFFLINE = ChatActivity(
    minutes=2,
    message_count=200,
    classified_count=180,
    farewell_count=0,
    farewell_evaluated_count=200,
    question_count=40,
    technical_issue_count=10,
)

PLANNED_BEFORE = replace(
    BEFORE,
    farewell_count=45,
)

PLANNED_OFFLINE = ChatActivity(
    minutes=2,
    message_count=20,
    classified_count=18,
    farewell_count=5,
    farewell_evaluated_count=20,
    question_count=1,
    technical_issue_count=0,
)


def test_likely_planned_end() -> None:
    result = classify_lifecycle(
        PLANNED_BEFORE,
        PLANNED_OFFLINE,
        coverage_sufficient=True,
        reconnected=False,
    )

    assert result.label == LifecycleLabel.LIKELY_PLANNED_END
    assert result.reason == "FAREWELLS_WITH_ACTIVITY_DECLINE"


def test_likely_unexpected_interruption() -> None:
    result = classify_lifecycle(
        BEFORE,
        OFFLINE,
        coverage_sufficient=True,
        reconnected=False,
    )

    assert result.label == LifecycleLabel.LIKELY_UNEXPECTED_INTERRUPTION
    assert result.reason == "SUSTAINED_ACTIVITY_WITH_CONCERN_INCREASE"


def test_interruption_with_reconnect() -> None:
    result = classify_lifecycle(
        BEFORE,
        replace(
            OFFLINE,
            question_count=5,
            technical_issue_count=0,
        ),
        coverage_sufficient=True,
        reconnected=True,
    )

    assert result.label == LifecycleLabel.LIKELY_UNEXPECTED_INTERRUPTION
    assert result.reason == "SUSTAINED_ACTIVITY_WITH_RECONNECT"


def test_reconnect_with_farewells_is_inconclusive() -> None:
    result = classify_lifecycle(
        PLANNED_BEFORE,
        PLANNED_OFFLINE,
        coverage_sufficient=True,
        reconnected=True,
    )

    assert result.label == LifecycleLabel.UNKNOWN


def test_activity_without_other_evidence() -> None:
    result = classify_lifecycle(
        BEFORE,
        replace(
            OFFLINE,
            question_count=5,
            technical_issue_count=0,
        ),
        coverage_sufficient=True,
        reconnected=False,
    )

    assert result.label == LifecycleLabel.UNKNOWN


def test_source_gap_suppresses_classification() -> None:
    result = classify_lifecycle(
        BEFORE,
        OFFLINE,
        coverage_sufficient=False,
        reconnected=True,
    )

    assert result.label == LifecycleLabel.UNKNOWN
    assert result.reason == "INSUFFICIENT_SOURCE_COVERAGE"


@pytest.mark.parametrize(
    ("before", "offline"),
    [
        (replace(BEFORE, minutes=2), OFFLINE),
        (BEFORE, replace(OFFLINE, minutes=1)),
        (BEFORE, replace(OFFLINE, minutes=6)),
        (
            ChatActivity(3, 10, 8, 0, 10, 1, 0),
            OFFLINE,
        ),
        (
            BEFORE,
            ChatActivity(2, 0, 0, 0, 0, 0, 0),
        ),
    ],
)
def test_insufficient_activity(
    before: ChatActivity,
    offline: ChatActivity,
) -> None:
    result = classify_lifecycle(
        before,
        offline,
        coverage_sufficient=True,
        reconnected=False,
    )

    assert result.label == LifecycleLabel.UNKNOWN
    assert result.reason == "INSUFFICIENT_ACTIVITY"


def test_missing_farewell_coverage() -> None:
    result = classify_lifecycle(
        replace(BEFORE, farewell_evaluated_count=0),
        OFFLINE,
        coverage_sufficient=True,
        reconnected=False,
    )

    assert result.label == LifecycleLabel.UNKNOWN
    assert result.reason == "INSUFFICIENT_FAREWELL_COVERAGE"


def test_conflicting_farewell_and_concern_evidence() -> None:
    result = classify_lifecycle(
        PLANNED_BEFORE,
        OFFLINE,
        coverage_sufficient=True,
        reconnected=False,
    )

    assert result.label == LifecycleLabel.UNKNOWN


def test_low_classification_coverage() -> None:
    result = classify_lifecycle(
        BEFORE,
        replace(OFFLINE, classified_count=50),
        coverage_sufficient=True,
        reconnected=False,
    )

    assert result.label == LifecycleLabel.UNKNOWN


@pytest.mark.parametrize(
    "changes",
    [
        {"minutes": 0},
        {"message_count": -1},
        {"classified_count": 301},
        {"farewell_count": 301},
        {"farewell_evaluated_count": 301},
        {"question_count": 271},
        {"technical_issue_count": True},
    ],
)
def test_invalid_activity_counts(
    changes: dict,
) -> None:
    with pytest.raises(ValueError):
        replace(BEFORE, **changes)
