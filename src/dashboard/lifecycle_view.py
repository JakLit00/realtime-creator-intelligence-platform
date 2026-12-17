from datetime import UTC, datetime

import streamlit as st

from src.dashboard.repository import DashboardData, DashboardScope
from src.dashboard.views import (
    format_number,
    format_percentage,
    metric_cards,
)
from src.insights.lifecycle import ChatActivity, LifecycleLabel
from src.insights.lifecycle_history import (
    LifecycleEpisode,
    analyze_lifecycle_history,
)

LABELS = {
    LifecycleLabel.LIKELY_PLANNED_END: "Likely planned end",
    LifecycleLabel.LIKELY_UNEXPECTED_INTERRUPTION: "Likely unexpected interruption",
    LifecycleLabel.UNKNOWN: "Unknown",
}

REASONS = {
    "FAREWELLS_WITH_ACTIVITY_DECLINE": ("Increased farewells and declining chat activity."),
    "SUSTAINED_ACTIVITY_WITH_RECONNECT": (
        "Sustained chat activity followed by an observed reconnect."
    ),
    "SUSTAINED_ACTIVITY_WITH_CONCERN_INCREASE": (
        "Sustained chat activity with increased questions or technical reports."
    ),
    "INSUFFICIENT_SOURCE_COVERAGE": ("Insufficient source observations or recorded source gaps."),
    "INSUFFICIENT_ACTIVITY": ("Insufficient chat activity for reliable classification."),
    "INSUFFICIENT_FAREWELL_COVERAGE": ("Insufficient farewell detection coverage."),
    "GRACE_PERIOD_INCOMPLETE": ("The reconnect observation period is not complete."),
    "MISSING_CHAT_WINDOWS": ("Required finalized chat windows are missing."),
    "INSUFFICIENT_OFFLINE_WINDOWS": ("Insufficient complete offline observation windows."),
    "AMBIGUOUS_TRANSITION_WINDOW": ("Overlapping online and offline observations."),
    "INCONCLUSIVE_EVIDENCE": ("Available signals do not support a reliable classification."),
}


def format_observation(value: datetime | None) -> str:
    if value is None:
        return "Not observed"

    return value.astimezone(UTC).strftime(
        "%Y-%m-%d %H:%M:%S",
    )


def format_reconnect_delay(episode: LifecycleEpisode) -> str:
    if episode.reconnect_at is None:
        return "Not observed"

    seconds = int((episode.reconnect_at - episode.offline_at).total_seconds())

    minutes, remainder = divmod(seconds, 60)

    return f"{minutes}m {remainder}s"


def describe_activity(
    label: str,
    activity: ChatActivity | None,
) -> dict[str, str]:
    if activity is None:
        return {
            "Period": label,
            "Observed minutes": "—",
            "Messages": "—",
            "Messages/min": "—",
            "Farewells": "—",
            "Farewell share": "—",
            "Farewell coverage": "—",
            "Questions": "—",
            "Technical reports": "—",
        }

    farewell_share = (
        activity.farewell_count / activity.farewell_evaluated_count
        if activity.farewell_evaluated_count
        else None
    )

    return {
        "Period": label,
        "Observed minutes": format_number(activity.minutes),
        "Messages": format_number(activity.message_count),
        "Messages/min": format_number(
            activity.messages_per_minute,
            decimals=1,
        ),
        "Farewells": format_number(
            activity.farewell_count if activity.farewell_evaluated_count else None,
        ),
        "Farewell share": format_percentage(farewell_share),
        "Farewell coverage": format_percentage(
            activity.farewell_coverage,
        ),
        "Questions": format_number(activity.question_count),
        "Technical reports": format_number(
            activity.technical_issue_count,
        ),
    }


def render_lifecycle(
    data: DashboardData,
    scope: DashboardScope,
) -> None:
    try:
        episodes = analyze_lifecycle_history(
            data.chat,
            data.audience,
            data.gaps,
            end=scope.end,
        )

    except ValueError:
        st.error("Lifecycle evidence contains inconsistent aggregates.")
        return

    episodes.sort(
        key=lambda item: item.offline_at,
        reverse=True,
    )

    counts = {
        label: sum(episode.assessment.label == label for episode in episodes)
        for label in LifecycleLabel
    }

    metric_cards(
        [
            (
                "Observed offline transitions",
                format_number(len(episodes)),
            ),
            (
                "Likely planned ends",
                format_number(
                    counts[LifecycleLabel.LIKELY_PLANNED_END],
                ),
            ),
            (
                "Likely unexpected interruptions",
                format_number(
                    counts[LifecycleLabel.LIKELY_UNEXPECTED_INTERRUPTION],
                ),
            ),
            (
                "Unknown",
                format_number(
                    counts[LifecycleLabel.UNKNOWN],
                ),
            ),
        ]
    )

    st.caption(
        "Classifications are evidence-based estimates, not verified causes of stream termination."
    )

    if not episodes:
        st.info("No eligible offline transitions in the selected period.")
        return

    st.subheader("Observed transitions")

    st.dataframe(
        [
            {
                "Offline observed (UTC)": format_observation(
                    episode.offline_at,
                ),
                "Reconnect observed (UTC)": format_observation(
                    episode.reconnect_at,
                ),
                "Observed reconnect delay": format_reconnect_delay(
                    episode,
                ),
                "Assessment": LABELS[episode.assessment.label],
            }
            for episode in episodes
        ],
        width="stretch",
        hide_index=True,
    )

    indexed = {episode.offline_at: episode for episode in episodes}

    selected = st.selectbox(
        "Select a transition",
        options=list(indexed),
        format_func=format_observation,
        key="lifecycle-transition-selection",
    )

    episode = indexed[selected]

    with st.container(border=True):
        st.subheader(LABELS[episode.assessment.label])

        st.write(
            REASONS.get(
                episode.assessment.reason,
                episode.assessment.reason,
            )
        )

        st.write(
            "Observed reconnect delay:",
            format_reconnect_delay(episode),
        )

    st.subheader("Supporting chat evidence")

    st.dataframe(
        [
            describe_activity("Before", episode.before),
            describe_activity("Offline", episode.offline),
        ],
        width="stretch",
        hide_index=True,
    )

    st.caption(
        "Only complete observed minutes are compared. "
        "Missing observations are not treated as zero activity. "
        "Farewell shares use evaluated messages as the denominator."
    )
