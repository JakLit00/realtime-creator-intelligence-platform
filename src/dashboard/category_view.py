from datetime import UTC, datetime

import streamlit as st

from src.common.category_catalog import CategoryCatalog
from src.dashboard.categories import (
    build_category_periods,
    category_distribution,
    category_label,
    latest_category,
)
from src.dashboard.repository import DashboardData


def load_category_names() -> dict[str, str]:
    try:
        return CategoryCatalog().load()

    except (OSError, ValueError, RuntimeError):
        st.warning("Category names are temporarily unavailable.")

        return {}


def format_time(value: datetime) -> str:
    return value.astimezone(UTC).strftime(
        "%Y-%m-%d %H:%M",
    )


def render_latest_category(data: DashboardData) -> None:
    catalog = load_category_names()

    category = latest_category(
        data.audience,
        catalog,
    )

    st.text(f"Last observed category: {category}")


def render_category_history(data: DashboardData) -> None:
    catalog = load_category_names()

    st.subheader("Category history")

    st.text("Last observed category: " + latest_category(data.audience, catalog))

    periods = build_category_periods(data.audience)

    if not periods:
        st.info("No category observations in the selected period.")
        return

    distribution = category_distribution(periods)

    known_minutes = sum(distribution.values())

    mixed_minutes = sum(period.observed_minutes for period in periods if period.kind == "MIXED")

    unavailable_minutes = sum(
        period.observed_minutes for period in periods if period.kind == "UNAVAILABLE"
    )

    st.subheader("Category distribution")

    if distribution:
        st.dataframe(
            [
                {
                    "Category": category_label(
                        "ONLINE",
                        category_id,
                        catalog,
                    ),
                    "Observed minutes": minutes,
                    "Share": f"{minutes / known_minutes:.1%}",
                }
                for category_id, minutes in distribution.items()
            ],
            width="stretch",
            hide_index=True,
        )

    else:
        st.info("No unambiguous category observations.")

    st.caption(
        f"Known category minutes: {known_minutes:,} | "
        f"Mixed minutes: {mixed_minutes:,} | "
        f"Unavailable category minutes: {unavailable_minutes:,}"
    )

    st.subheader("Observed category periods")

    st.dataframe(
        [
            {
                "Window start (UTC)": format_time(period.start),
                "Window end (UTC)": format_time(period.end),
                "Category / status": category_label(
                    period.kind,
                    period.category_id,
                    catalog,
                ),
                "Observed minutes": period.observed_minutes,
            }
            for period in reversed(periods)
        ],
        width="stretch",
        hide_index=True,
    )

    st.caption(
        "Each audience aggregate keeps its last observed category. "
        "Shares use minutes with one known category aggregate. "
        "Minutes with multiple aggregates are marked as mixed. "
        "Missing observations are not filled, and window boundaries are approximate."
    )
