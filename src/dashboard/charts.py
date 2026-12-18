from typing import Any

import pandas as pd
import plotly.graph_objects as go

from src.dashboard.repository import DashboardScope
from src.serving.schema import (
    INTENT_COUNT_FIELDS,
    TECHNICAL_COUNT_FIELDS,
)

COLORS = {
    "teal": "#14B8A6",
    "cyan": "#38BDF8",
    "purple": "#A78BFA",
    "green": "#22C55E",
    "red": "#F87171",
    "orange": "#F59E0B",
    "blue": "#60A5FA",
    "gray": "#94A3B8",
}

INTENT_LABELS = {
    "question_count": "Questions",
    "content_request_count": "Content requests",
    "technical_issue_count": "Technical reports",
    "positive_feedback_count": "Positive feedback",
    "negative_feedback_count": "Negative feedback",
    "reaction_count": "Reactions",
    "other_count": "Other",
    "unclassified_count": "Unclassified",
}

INTENT_COLORS = {
    "question_count": COLORS["cyan"],
    "content_request_count": COLORS["purple"],
    "technical_issue_count": COLORS["orange"],
    "positive_feedback_count": COLORS["green"],
    "negative_feedback_count": COLORS["red"],
    "reaction_count": COLORS["teal"],
    "other_count": COLORS["blue"],
    "unclassified_count": COLORS["gray"],
}

TECHNICAL_LABELS = {
    "technical_audio_count": "Audio",
    "technical_video_count": "Video",
    "technical_connection_count": "Connection",
    "technical_other_count": "Other",
    "technical_topic_unclassified_count": "Unclassified",
}

TECHNICAL_COLORS = {
    "technical_audio_count": COLORS["cyan"],
    "technical_video_count": COLORS["purple"],
    "technical_connection_count": COLORS["orange"],
    "technical_other_count": COLORS["blue"],
    "technical_topic_unclassified_count": COLORS["gray"],
}

CHAT_METRIC_FIELDS = (
    "message_count",
    "classified_count",
    *INTENT_COUNT_FIELDS,
    *TECHNICAL_COUNT_FIELDS,
)

AUDIENCE_METRIC_FIELDS = (
    "average_viewers",
    "peak_viewers",
    "viewer_samples",
)


def minute_index(
    scope: DashboardScope,
) -> pd.DatetimeIndex:
    return pd.date_range(
        start=scope.start,
        end=scope.end,
        freq="min",
        inclusive="left",
        name="window_start",
    )


def build_chat_frame(
    rows: list[dict[str, Any]],
    scope: DashboardScope,
) -> pd.DataFrame:
    index = minute_index(scope)

    if not rows:
        frame = pd.DataFrame(
            index=index,
            columns=CHAT_METRIC_FIELDS,
            dtype=float,
        )

    else:
        frame = pd.DataFrame.from_records(rows)

        frame["window_start"] = pd.to_datetime(
            frame["window_start"],
            utc=True,
        )

        frame = (
            frame.groupby("window_start")[list(CHAT_METRIC_FIELDS)].sum(min_count=1).reindex(index)
        )

    denominator = frame["message_count"].where(
        frame["message_count"] > 0,
    )

    frame["classification_coverage"] = frame["classified_count"] / denominator

    return frame


def build_audience_frame(
    rows: list[dict[str, Any]],
    scope: DashboardScope,
) -> pd.DataFrame:
    index = minute_index(scope)

    if not rows:
        return pd.DataFrame(
            index=index,
            columns=AUDIENCE_METRIC_FIELDS,
            dtype=float,
        )

    frame = pd.DataFrame.from_records(rows)

    frame["window_start"] = pd.to_datetime(
        frame["window_start"],
        utc=True,
    )

    valid = frame.loc[
        (frame["status"] == "ONLINE")
        & (frame["viewer_sample_count"] > 0)
        & frame["viewer_avg"].notna()
    ].copy()

    if valid.empty:
        return pd.DataFrame(
            index=index,
            columns=AUDIENCE_METRIC_FIELDS,
            dtype=float,
        )

    valid["weighted_viewers"] = valid["viewer_avg"] * valid["viewer_sample_count"]

    grouped = valid.groupby("window_start").agg(
        weighted_viewers=("weighted_viewers", "sum"),
        viewer_samples=("viewer_sample_count", "sum"),
        peak_viewers=("viewer_max", "max"),
    )

    grouped["average_viewers"] = grouped["weighted_viewers"] / grouped["viewer_samples"]

    return grouped[list(AUDIENCE_METRIC_FIELDS)].reindex(index)


def apply_chart_style(
    figure: go.Figure,
    *,
    height: int = 340,
) -> go.Figure:
    figure.update_layout(
        template="plotly_dark",
        height=height,
        autosize=True,
        paper_bgcolor="rgba(0,0,0,0)",
        plot_bgcolor="rgba(0,0,0,0)",
        font={
            "color": "#CBD5E1",
            "size": 12,
        },
        margin={
            "l": 8,
            "r": 30,
            "t": 12,
            "b": 12,
        },
        legend={
            "orientation": "h",
            "yanchor": "bottom",
            "y": 1.02,
            "xanchor": "left",
            "x": 0,
        },
        hovermode="x unified",
        hoverlabel={
            "bgcolor": "#243247",
            "bordercolor": "#52627A",
            "font": {
                "color": "#E8EEF5",
                "size": 12,
            },
        },
    )

    figure.update_xaxes(
        gridcolor="#243247",
        showline=False,
        zeroline=False,
        automargin=True,
    )

    figure.update_yaxes(
        gridcolor="#243247",
        showline=False,
        zeroline=False,
        automargin=True,
    )

    return figure


def time_series_chart(
    frame: pd.DataFrame,
    series: list[tuple[str, str, str]],
    *,
    y_title: str,
    percentage: bool = False,
) -> go.Figure:
    figure = go.Figure()

    hover_format = ".1%" if percentage else ",.1f"

    for field, label, color in series:
        figure.add_trace(
            go.Scattergl(
                x=frame.index.tolist(),
                y=frame[field].astype(float).tolist(),
                name=label,
                mode="lines+markers",
                line={
                    "color": color,
                    "width": 2,
                },
                marker={
                    "size": 3,
                    "color": color,
                },
                connectgaps=False,
                hovertemplate=(f"{label}: %{{y:{hover_format}}}<extra></extra>"),
            )
        )

    apply_chart_style(figure)

    figure.update_xaxes(
        title_text="Time (UTC)",
        type="date",
    )

    figure.update_yaxes(
        title_text=y_title,
        rangemode="tozero",
    )

    if percentage:
        figure.update_yaxes(
            tickformat=".0%",
            range=[0, 1],
        )

    return figure


def distribution_chart(
    counts: dict[str, int],
    shares: dict[str, float | None],
    labels: dict[str, str],
    colors: dict[str, str],
) -> go.Figure:
    fields = list(labels)

    share_text = [
        f"{shares[field]:.1%}" if shares[field] is not None else "N/A" for field in fields
    ]

    figure = go.Figure(
        go.Bar(
            x=[counts[field] for field in fields],
            y=[labels[field] for field in fields],
            orientation="h",
            marker={
                "color": [colors[field] for field in fields],
            },
            text=share_text,
            textposition="outside",
            cliponaxis=False,
            hovertemplate=("%{y}<br>Messages: %{x:,}<br>Share: %{text}<extra></extra>"),
        )
    )

    apply_chart_style(
        figure,
        height=max(300, len(fields) * 44),
    )

    figure.update_layout(
        showlegend=False,
        hovermode="closest",
    )

    figure.update_yaxes(
        autorange="reversed",
        showgrid=False,
    )

    figure.update_xaxes(
        title_text="Messages",
        rangemode="tozero",
    )

    return figure
