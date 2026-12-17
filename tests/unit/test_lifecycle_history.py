from datetime import UTC, datetime, timedelta
from typing import Any

from src.insights.lifecycle import LifecycleLabel
from src.insights.lifecycle_history import analyze_lifecycle_history

BASE = datetime(2026, 12, 17, 12, tzinfo=UTC)
MINUTE = timedelta(minutes=1)
END = BASE + 12 * MINUTE


def chat_window(
    minute: int,
    *,
    messages: int = 100,
    farewells: int = 0,
    questions: int = 5,
) -> dict[str, Any]:
    start = BASE + minute * MINUTE

    return {
        "window_start": start,
        "window_end": start + MINUTE,
        "message_count": messages,
        "classified_count": messages,
        "farewell_count": farewells,
        "farewell_evaluated_count": messages,
        "question_count": questions,
        "technical_issue_count": 0,
    }


def audience_window(
    minute: int,
    status: str,
    *,
    first_second: int = 0,
    last_second: int = 30,
) -> dict[str, Any]:
    start = BASE + minute * MINUTE

    return {
        "window_start": start,
        "window_end": start + MINUTE,
        "first_observed_at": start + timedelta(seconds=first_second),
        "last_observed_at": start + timedelta(seconds=last_second),
        "status": status,
    }


def make_history(
    *,
    planned: bool = False,
    reconnect: bool = True,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    chat = [
        chat_window(
            minute,
            farewells=20 if planned else 0,
        )
        for minute in range(3)
    ]

    audience = [audience_window(minute, "ONLINE") for minute in range(3)]

    audience.append(
        audience_window(
            3,
            "OFFLINE",
            first_second=30,
        )
    )

    # The transition minute must not enter either activity period.
    chat.append(chat_window(3, messages=10000))

    for minute in range(4, 7 if reconnect else 8):
        audience.append(audience_window(minute, "OFFLINE"))

        chat.append(
            chat_window(
                minute,
                messages=10 if planned else 100,
                farewells=2 if planned else 0,
                questions=1 if planned else 25,
            )
        )

    if reconnect:
        audience.append(audience_window(7, "ONLINE"))

    return chat, audience


def test_planned_end_history() -> None:
    chat, audience = make_history(
        planned=True,
        reconnect=False,
    )

    episodes = analyze_lifecycle_history(
        chat,
        audience,
        [],
        end=END,
    )

    assert len(episodes) == 1

    episode = episodes[0]

    assert episode.assessment.label == LifecycleLabel.LIKELY_PLANNED_END
    assert episode.reconnect_at is None
    assert episode.before is not None
    assert episode.offline is not None
    assert episode.before.message_count == 300
    assert episode.offline.message_count == 40


def test_interruption_with_reconnect() -> None:
    chat, audience = make_history()

    episode = analyze_lifecycle_history(
        chat,
        audience,
        [],
        end=END,
    )[0]

    assert episode.assessment.label == LifecycleLabel.LIKELY_UNEXPECTED_INTERRUPTION
    assert episode.reconnect_at == BASE + 7 * MINUTE

    assert episode.offline is not None
    assert episode.offline.minutes == 3


def test_interruption_without_reconnect() -> None:
    chat, audience = make_history(reconnect=False)

    episode = analyze_lifecycle_history(
        chat,
        audience,
        [],
        end=END,
    )[0]

    assert episode.assessment.label == LifecycleLabel.LIKELY_UNEXPECTED_INTERRUPTION
    assert episode.reconnect_at is None


def test_initial_offline_is_not_a_transition() -> None:
    audience = [
        audience_window(0, "OFFLINE"),
        audience_window(1, "OFFLINE"),
    ]

    assert (
        analyze_lifecycle_history(
            [],
            audience,
            [],
            end=END,
        )
        == []
    )


def test_missing_audience_window() -> None:
    chat, audience = make_history()

    audience = [row for row in audience if row["window_start"] != BASE + 5 * MINUTE]

    episode = analyze_lifecycle_history(
        chat,
        audience,
        [],
        end=END,
    )[0]

    assert episode.assessment.label == LifecycleLabel.UNKNOWN
    assert episode.assessment.reason == "INSUFFICIENT_SOURCE_COVERAGE"


def test_missing_chat_window_is_not_zero_activity() -> None:
    chat, audience = make_history()

    chat = [row for row in chat if row["window_start"] != BASE + 5 * MINUTE]

    episode = analyze_lifecycle_history(
        chat,
        audience,
        [],
        end=END,
    )[0]

    assert episode.assessment.label == LifecycleLabel.UNKNOWN
    assert episode.assessment.reason == "MISSING_CHAT_WINDOWS"


def test_source_gap_suppression() -> None:
    chat, audience = make_history()

    gaps = [
        {
            "transport": "EVENTSUB",
            "gap_start": BASE + MINUTE,
            "gap_end": BASE + 2 * MINUTE,
        }
    ]

    episode = analyze_lifecycle_history(
        chat,
        audience,
        gaps,
        end=END,
    )[0]

    assert episode.assessment.label == LifecycleLabel.UNKNOWN
    assert episode.assessment.reason == "INSUFFICIENT_SOURCE_COVERAGE"


def test_incomplete_grace_period() -> None:
    chat, audience = make_history(
        planned=True,
        reconnect=False,
    )

    episode = analyze_lifecycle_history(
        chat,
        audience,
        [],
        end=BASE + 7 * MINUTE,
    )[0]

    assert episode.assessment.label == LifecycleLabel.UNKNOWN
    assert episode.assessment.reason == "GRACE_PERIOD_INCOMPLETE"


def test_legacy_chat_windows() -> None:
    chat, audience = make_history()

    for row in chat:
        del row["farewell_count"]
        del row["farewell_evaluated_count"]

    episode = analyze_lifecycle_history(
        chat,
        audience,
        [],
        end=END,
    )[0]

    assert episode.assessment.label == LifecycleLabel.UNKNOWN
    assert episode.assessment.reason == "INSUFFICIENT_FAREWELL_COVERAGE"


def test_mixed_transition_window() -> None:
    chat, audience = make_history()

    audience.append(
        audience_window(
            3,
            "ONLINE",
            first_second=0,
            last_second=15,
        )
    )

    episode = analyze_lifecycle_history(
        chat,
        audience,
        [],
        end=END,
    )[0]

    assert episode.assessment.label == LifecycleLabel.LIKELY_UNEXPECTED_INTERRUPTION


def test_ambiguous_transition_window() -> None:
    chat, audience = make_history()

    audience.append(
        audience_window(
            3,
            "ONLINE",
            first_second=0,
            last_second=45,
        )
    )

    episode = analyze_lifecycle_history(
        chat,
        audience,
        [],
        end=END,
    )[0]

    assert episode.assessment.label == LifecycleLabel.UNKNOWN
    assert episode.assessment.reason == "AMBIGUOUS_TRANSITION_WINDOW"


def test_short_reconnect_has_insufficient_evidence() -> None:
    chat, audience = make_history()

    audience = audience[:4]

    audience.append(
        audience_window(
            3,
            "ONLINE",
            first_second=45,
            last_second=45,
        )
    )

    episode = analyze_lifecycle_history(
        chat,
        audience,
        [],
        end=END,
    )[0]

    assert episode.reconnect_at == BASE + 3 * MINUTE + timedelta(seconds=45)
    assert episode.assessment.label == LifecycleLabel.UNKNOWN
