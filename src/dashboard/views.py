from datetime import UTC, datetime
from typing import Any

import plotly.graph_objects as go
import streamlit as st

from src.dashboard.analytics import (
    calculate_audience_kpis,
    calculate_chat_kpis,
    calculate_intelligence_kpis,
    calculate_quality_kpis,
)
from src.dashboard.charts import (
    COLORS,
    INTENT_COLORS,
    INTENT_LABELS,
    TECHNICAL_COLORS,
    TECHNICAL_LABELS,
    build_audience_frame,
    build_chat_frame,
    distribution_chart,
    time_series_chart,
)
from src.dashboard.recommendations import RecommendationHistory, action_priority
from src.dashboard.repository import (
    DashboardData,
    DashboardScope,
)
from src.insights.llm import NO_ACTION, PROMPT_VERSION

COVERAGE_METRICS = frozenset(
    {
        "unclassified_share",
        "technical_topic_unclassified_share",
    }
)


def creator_insight_groups(
    groups: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    return [
        group
        for group in groups
        if any(anomaly["metric"] not in COVERAGE_METRICS for anomaly in group["anomalies"])
    ]


def format_number(
    value: int | float | None,
    *,
    decimals: int = 0,
) -> str:
    if value is None:
        return "—"

    return f"{value:,.{decimals}f}"


def format_percentage(
    value: float | None,
) -> str:
    if value is None:
        return "—"

    return f"{value:.1%}"


def format_timestamp(
    value: datetime | None,
) -> str:
    if value is None:
        return "No observation"

    return value.astimezone(UTC).strftime(
        "%Y-%m-%d %H:%M UTC",
    )


def metric_cards(
    items: list[tuple[str, str]],
) -> None:
    columns = st.columns(len(items))

    for column, (label, value) in zip(
        columns,
        items,
        strict=True,
    ):
        column.metric(
            label,
            value,
            border=True,
        )


def show_chart(
    figure: go.Figure,
    *,
    key: str,
) -> None:
    st.plotly_chart(
        figure,
        width="stretch",
        theme=None,
        key=key,
        config={
            "displaylogo": False,
            "scrollZoom": False,
        },
    )


def render_chat_activity(
    data: DashboardData,
    scope: DashboardScope,
    *,
    key: str,
) -> None:
    st.subheader("Chat activity")

    if not data.chat:
        st.info("No finalized chat windows in this period.")
        return

    frame = build_chat_frame(
        data.chat,
        scope,
    )

    show_chart(
        time_series_chart(
            frame,
            [
                (
                    "message_count",
                    "Messages",
                    COLORS["teal"],
                ),
            ],
            y_title="Messages per minute",
        ),
        key=key,
    )


def render_audience_activity(
    data: DashboardData,
    scope: DashboardScope,
    *,
    key: str,
) -> None:
    st.subheader("Audience trend")

    audience = calculate_audience_kpis(
        data.audience,
    )

    if audience.viewer_sample_count == 0:
        st.info("No online audience observations in this period.")
        return

    frame = build_audience_frame(
        data.audience,
        scope,
    )

    show_chart(
        time_series_chart(
            frame,
            [
                (
                    "average_viewers",
                    "Average viewers",
                    COLORS["cyan"],
                ),
                (
                    "peak_viewers",
                    "Peak viewers",
                    COLORS["purple"],
                ),
            ],
            y_title="Viewers",
        ),
        key=key,
    )


def render_overview(
    data: DashboardData,
    scope: DashboardScope,
) -> None:
    chat = calculate_chat_kpis(data.chat)
    audience = calculate_audience_kpis(data.audience)
    intelligence = calculate_intelligence_kpis(
        creator_insight_groups(data.intelligence),
    )

    metric_cards(
        [
            ("Total messages", format_number(chat.message_count)),
            ("Average viewers", format_number(audience.average_viewers)),
            ("Peak viewers", format_number(audience.peak_viewers)),
            (
                "Classification coverage",
                format_percentage(
                    chat.classification_coverage,
                ),
            ),
        ]
    )

    metric_cards(
        [
            (
                "Anomalous windows",
                format_number(intelligence.anomaly_groups),
            ),
            (
                "Detected anomalies",
                format_number(intelligence.anomalies),
            ),
            (
                "Completed AI insights",
                format_number(intelligence.completed_insights),
            ),
        ]
    )

    left, right = st.columns(2)

    with left:
        render_chat_activity(
            data,
            scope,
            key="overview-chat",
        )

    with right:
        render_audience_activity(
            data,
            scope,
            key="overview-audience",
        )

    if chat.message_count is not None:
        left, right = st.columns(2)

        with left:
            st.subheader("Chat intent distribution")

            show_chart(
                distribution_chart(
                    chat.intent_counts,
                    chat.intent_shares,
                    INTENT_LABELS,
                    INTENT_COLORS,
                ),
                key="overview-intents",
            )

        with right:
            st.subheader("Technical reports")

            if chat.intent_counts["technical_issue_count"] == 0:
                st.info("No classified technical reports in this period.")

            else:
                show_chart(
                    distribution_chart(
                        chat.technical_counts,
                        chat.technical_shares,
                        TECHNICAL_LABELS,
                        TECHNICAL_COLORS,
                    ),
                    key="overview-technical",
                )

    st.caption("Latest finalized chat window: " + format_timestamp(chat.latest_window_end))

    st.caption("Latest audience observation: " + format_timestamp(audience.latest_observed_at))


def render_audience(
    data: DashboardData,
    scope: DashboardScope,
) -> None:
    audience = calculate_audience_kpis(data.audience)

    metric_cards(
        [
            (
                "Average viewers",
                format_number(audience.average_viewers),
            ),
            (
                "Peak viewers",
                format_number(audience.peak_viewers),
            ),
            (
                "Latest observed viewers",
                format_number(audience.latest_viewers),
            ),
            (
                "Last observed status",
                audience.latest_status or "—",
            ),
        ]
    )

    st.caption("Latest observation: " + format_timestamp(audience.latest_observed_at))

    render_audience_activity(
        data,
        scope,
        key="audience-main",
    )

    metric_cards(
        [
            (
                "Audience snapshots",
                format_number(audience.snapshot_count),
            ),
            (
                "Online viewer samples",
                format_number(audience.viewer_sample_count),
            ),
            (
                "Online aggregates",
                format_number(audience.online_windows),
            ),
            (
                "Offline aggregates",
                format_number(audience.offline_windows),
            ),
        ]
    )

    st.caption(
        "Average viewer count is weighted by online "
        "viewer samples. Offline periods are not treated "
        "as zero-viewer observations."
    )


def render_chat(
    data: DashboardData,
    scope: DashboardScope,
) -> None:
    chat = calculate_chat_kpis(data.chat)

    metric_cards(
        [
            ("Messages", format_number(chat.message_count)),
            (
                "Classified messages",
                format_number(chat.classified_count),
            ),
            (
                "Classification coverage",
                format_percentage(
                    chat.classification_coverage,
                ),
            ),
            (
                "Messages per observed minute",
                format_number(
                    chat.messages_per_observed_minute,
                    decimals=1,
                ),
            ),
        ]
    )

    if not data.chat:
        st.info("No finalized chat windows in this period.")
        return

    frame = build_chat_frame(
        data.chat,
        scope,
    )

    left, right = st.columns(2)

    with left:
        st.subheader("Chat intent distribution")

        show_chart(
            distribution_chart(
                chat.intent_counts,
                chat.intent_shares,
                INTENT_LABELS,
                INTENT_COLORS,
            ),
            key="chat-intents",
        )

    with right:
        st.subheader("Technical report distribution")

        if chat.intent_counts["technical_issue_count"] == 0:
            st.info("No classified technical reports in this period.")

        else:
            show_chart(
                distribution_chart(
                    chat.technical_counts,
                    chat.technical_shares,
                    TECHNICAL_LABELS,
                    TECHNICAL_COLORS,
                ),
                key="chat-technical",
            )

    render_chat_activity(
        data,
        scope,
        key="chat-activity",
    )

    left, right = st.columns(2)

    with left:
        st.subheader("Questions and content requests")

        show_chart(
            time_series_chart(
                frame,
                [
                    (
                        "question_count",
                        "Questions",
                        COLORS["cyan"],
                    ),
                    (
                        "content_request_count",
                        "Content requests",
                        COLORS["purple"],
                    ),
                ],
                y_title="Messages per minute",
            ),
            key="chat-requests",
        )

    with right:
        st.subheader("Positive and negative feedback")

        show_chart(
            time_series_chart(
                frame,
                [
                    (
                        "positive_feedback_count",
                        "Positive feedback",
                        COLORS["green"],
                    ),
                    (
                        "negative_feedback_count",
                        "Negative feedback",
                        COLORS["red"],
                    ),
                ],
                y_title="Messages per minute",
            ),
            key="chat-feedback",
        )

    st.subheader("Classification coverage over time")

    show_chart(
        time_series_chart(
            frame,
            [
                (
                    "classification_coverage",
                    "Coverage",
                    COLORS["teal"],
                ),
            ],
            y_title="Classification coverage",
            percentage=True,
        ),
        key="chat-coverage",
    )

    st.caption(
        "Intent shares use all observed messages. "
        "Technical topic shares use classified "
        "technical reports as the denominator."
    )


def insight_status(group: dict[str, Any]) -> str:
    status = group["status"]
    insight = group.get("insight")

    if status == "SUPPRESSED":
        return "Episode continuation"

    if status != "COMPLETED" or insight is None:
        return status.title()

    if insight["prompt_version"] != PROMPT_VERSION:
        return "Historical insight"

    if insight["suggested_action"] == NO_ACTION:
        return "Monitor only"

    return "Action recommended"


def format_anomaly_value(
    metric: str,
    value: float | int,
) -> str:
    if metric.endswith("_share"):
        return format_percentage(value)

    return format_number(value, decimals=1)


def anomaly_table(
    groups: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    records = []

    for group in groups:
        for anomaly in group["anomalies"]:
            metric = anomaly["metric"]

            records.append(
                {
                    "Window (UTC)": format_timestamp(
                        group["window_start"],
                    ),
                    "Source": group["window_kind"].title(),
                    "Metric": metric.replace("_", " ").title(),
                    "Direction": anomaly["direction"].title(),
                    "Observed": format_anomaly_value(
                        metric,
                        anomaly["observed_value"],
                    ),
                    "Baseline": format_anomaly_value(
                        metric,
                        anomaly["baseline_value"],
                    ),
                    "Change": (
                        f"{(anomaly['observed_value'] - anomaly['baseline_value']) * 100:+.1f} pp"
                        if metric.endswith("_share")
                        else f"{anomaly['observed_value'] - anomaly['baseline_value']:+,.1f}"
                    ),
                    "Detection score": round(anomaly["score"], 2),
                    "Sample size": anomaly.get("sample_size"),
                    "Status": insight_status(group),
                }
            )

    return records


def render_ai_insights(
    data: DashboardData,
) -> None:
    creator_groups = creator_insight_groups(data.intelligence)
    metrics = calculate_intelligence_kpis(creator_groups)
    history = RecommendationHistory(data)

    groups = sorted(
        creator_groups,
        key=lambda group: group["window_start"],
        reverse=True,
    )
    actionable = [group for group in groups if insight_status(group) == "Action recommended"]
    monitoring = [group for group in groups if insight_status(group) == "Monitor only"]
    historical = [group for group in groups if insight_status(group) == "Historical insight"]
    episodes = history.group_actions(actionable)
    highlights = history.highlights(groups)
    continuations = sum(insight_status(group) == "Episode continuation" for group in groups)

    metric_cards(
        [
            ("Anomalous windows", format_number(metrics.anomaly_groups)),
            ("Action episodes", format_number(len(episodes))),
            ("Highlight candidates", format_number(len(highlights))),
            ("Monitor only", format_number(len(monitoring))),
        ]
    )
    metric_cards(
        [
            ("Episode continuations", format_number(continuations)),
            ("Historical insights", format_number(len(historical))),
            ("Pending insights", format_number(metrics.pending_insights)),
        ]
    )

    if metrics.failed_insights:
        st.warning(f"{metrics.failed_insights} insight generation jobs failed.")
    if metrics.missing_completed_insights:
        st.error("Some completed jobs do not have a persisted insight.")
    if not groups:
        st.info("No creator-facing anomalies in the selected period.")
        return

    st.subheader("Top Highlight Moments")
    if highlights:
        st.dataframe(
            [
                {
                    "Segment start": format_timestamp(row["start"]),
                    "Segment end": format_timestamp(row["end"]),
                    "Peak minute": format_timestamp(row["peak_start"]),
                    "Activity vs baseline": f"{row['ratio']:.1f}x",
                    "Peak messages": format_number(row["peak_messages"]),
                    "Reaction share": format_percentage(row["reaction_share"]),
                    "Reaction baseline": format_percentage(row["reaction_baseline"]),
                    "Matching windows": row["windows"],
                }
                for row in highlights[:10]
            ],
            width="stretch",
            hide_index=True,
        )
        st.caption(
            "Review these segments in the recording for potential highlight editing. "
            "Reaction spikes do not establish positive sentiment or clip quality."
        )
    else:
        st.info("No highlight candidates in the selected period.")

    completed = [
        group
        for group in groups
        if group["status"] == "COMPLETED" and group.get("insight") is not None
    ]
    insight_filters = {
        "Action recommendations": episodes,
        "Monitor only": [[group] for group in monitoring],
        "Historical insights": [[group] for group in historical],
        "All completed": [[group] for group in completed],
    }

    st.subheader("Creator recommendations")
    selected_filter = st.radio(
        "Insight type",
        options=list(insight_filters),
        horizontal=True,
        key="ai-insight-filter",
    )
    filtered = insight_filters[selected_filter]

    if not filtered:
        st.info("No insights matching the selected type.")
    else:
        selected = st.selectbox(
            "Select an insight",
            options=list(range(len(filtered))),
            format_func=lambda index: (
                format_timestamp(filtered[index][-1]["window_start"])
                + " | "
                + action_priority(filtered[index][-1]["insight"]["suggested_action"])
                + f" | {len(filtered[index])} recommendation windows"
            ),
            key="ai-insight-selection",
        )
        episode = filtered[selected]
        group = episode[-1]
        insight = group["insight"]
        status = insight_status(group)

        with st.container(border=True):
            if status == "Historical insight":
                st.info("Historical insight - previous recommendation policy")
            elif action_priority(insight["suggested_action"]) == "Check now":
                st.warning("Check now")
            else:
                st.info(action_priority(insight["suggested_action"]))

            if len(episode) > 1:
                st.caption(
                    f"{len(episode)} related recommendations from "
                    f"{format_timestamp(episode[0]['window_start'])} to "
                    f"{format_timestamp(group['window_end'])}. Latest recommendation shown."
                )
            st.markdown("**Observed change**")
            st.write(insight["summary"])
            st.markdown("**Suggested action**")
            st.write(insight["suggested_action"])

            model = insight["model"]
            decision = {
                "rules": "Deterministic rules",
                "rules-fallback": "Validated rule fallback",
            }.get(model, model)
            st.caption(
                f"Decision source: {decision} | "
                f"Policy: {insight['prompt_version']} | "
                f"Generated: {format_timestamp(insight['generated_at'])}"
            )

        follow_up = history.follow_up(group)
        if follow_up is not None:
            st.subheader("Follow-up observation")
            st.write(follow_up["status"])
            st.caption(
                f"{format_timestamp(follow_up['start'])} - {format_timestamp(follow_up['end'])}"
            )
            if "observed" in follow_up:
                metric = follow_up["metric"]
                st.caption(f"Signal: {metric.replace('_', ' ').title()}")
                metric_cards(
                    [
                        ("Original", format_anomaly_value(metric, follow_up["initial"])),
                        ("Baseline", format_anomaly_value(metric, follow_up["baseline"])),
                        ("Subsequent", format_anomaly_value(metric, follow_up["observed"])),
                    ]
                )
                st.caption(
                    "Observed change after generation, not evidence that the creator "
                    "followed the recommendation."
                )

        st.subheader("Supporting anomaly evidence")
        st.dataframe(anomaly_table(episode)[:500], width="stretch", hide_index=True)
        st.caption(
            "Detection score is deviation relative to the anomaly threshold, "
            "not statistical significance."
        )

    st.subheader("Recent anomaly events")
    records = anomaly_table(groups)
    st.caption(f"Showing {min(len(records), 500):,} of {len(records):,} anomaly records.")
    st.dataframe(records[:500], width="stretch", hide_index=True)


def render_data_quality(
    data: DashboardData,
    scope: DashboardScope,
) -> None:
    chat = calculate_chat_kpis(data.chat)
    audience = calculate_audience_kpis(data.audience)

    quality = calculate_quality_kpis(
        data.gaps,
        scope,
    )

    metric_cards(
        [
            (
                "Classification coverage",
                format_percentage(
                    chat.classification_coverage,
                ),
            ),
            (
                "Finalized chat windows",
                format_number(chat.observed_windows),
            ),
            (
                "Audience samples",
                format_number(audience.viewer_sample_count),
            ),
            (
                "Recorded source gaps",
                format_number(quality.recorded_gaps),
            ),
        ]
    )

    metric_cards(
        [
            (
                "Open recorded gaps",
                format_number(quality.open_gaps),
            ),
            (
                "Affected minutes",
                format_number(
                    quality.affected_seconds / 60,
                    decimals=1,
                ),
            ),
        ]
    )

    planned = calculate_quality_kpis(
        [gap for gap in data.gaps if gap["reason"] == "PLANNED_SHUTDOWN"],
        scope,
    )
    unexpected = calculate_quality_kpis(
        [gap for gap in data.gaps if gap["reason"] != "PLANNED_SHUTDOWN"],
        scope,
    )
    failures = [group for group in data.intelligence if group["status"] == "FAILED"]

    metric_cards(
        [
            ("Planned downtime (min)", format_number(planned.affected_seconds / 60, decimals=1)),
            (
                "Unexpected disruption (min)",
                format_number(unexpected.affected_seconds / 60, decimals=1),
            ),
            ("Insight generation failures", format_number(len(failures))),
        ]
    )
    st.caption("Planned downtime is intentional and is not a pipeline failure.")

    if failures:
        reasons = {}
        for group in failures:
            reason = group.get("last_error") or "UNKNOWN"
            reasons[reason] = reasons.get(reason, 0) + 1
        st.subheader("Insight generation failure reasons")
        st.dataframe(
            [{"Reason": reason, "Jobs": count} for reason, count in sorted(reasons.items())],
            width="stretch",
            hide_index=True,
        )

    st.subheader("Data freshness")

    st.write(
        "Latest finalized chat window:",
        format_timestamp(chat.latest_window_end),
    )

    st.write(
        "Latest audience observation:",
        format_timestamp(audience.latest_observed_at),
    )

    st.subheader("Recorded source gaps")

    if not data.gaps:
        st.info("No source gaps recorded in this period.")

    else:
        gap_rows = [
            {
                "Transport": gap["transport"],
                "Reason": gap["reason"].replace("_", " ").title(),
                "Status": gap["status"].replace("_", " ").title(),
                "Start (UTC)": format_timestamp(gap["gap_start"]),
                "End (UTC)": (
                    format_timestamp(gap["gap_end"]) if gap["gap_end"] is not None else "Open"
                ),
            }
            for gap in data.gaps
        ]

        st.dataframe(
            gap_rows,
            width="stretch",
            hide_index=True,
        )

    st.caption(
        "Affected duration uses the union of overlapping "
        "gap intervals. Missing recorded gaps do not prove "
        "complete data coverage."
    )

    if data.chat:
        frame = build_chat_frame(
            data.chat,
            scope,
        )

        st.subheader("Classification coverage")

        show_chart(
            time_series_chart(
                frame,
                [
                    (
                        "classification_coverage",
                        "Coverage",
                        COLORS["teal"],
                    ),
                ],
                y_title="Classification coverage",
                percentage=True,
            ),
            key="quality-coverage",
        )

    quality_groups = []

    for group in data.intelligence:
        anomalies = [
            anomaly for anomaly in group["anomalies"] if anomaly["metric"] in COVERAGE_METRICS
        ]

        if anomalies:
            quality_groups.append(
                {
                    **group,
                    "anomalies": anomalies,
                }
            )

    st.subheader("Classification coverage anomalies")

    if quality_groups:
        records = anomaly_table(
            sorted(
                quality_groups,
                key=lambda group: group["window_start"],
                reverse=True,
            )
        )

        st.dataframe(
            records[:500],
            width="stretch",
            hide_index=True,
        )
    else:
        st.info("No classification coverage anomalies in this period.")

    st.caption(
        "Coverage changes describe classification outcomes, "
        "not classification accuracy or a confirmed system defect."
    )
