from datetime import UTC, datetime, timedelta

import streamlit as st
from pymongo.errors import PyMongoError

from src.dashboard.category_view import (
    render_category_history,
    render_latest_category,
)
from src.dashboard.config import (
    DashboardConfigurationError,
    load_creators,
)
from src.dashboard.database import create_reader_client
from src.dashboard.lifecycle_view import render_lifecycle
from src.dashboard.repository import (
    DashboardData,
    DashboardQueryError,
    DashboardRepository,
    DashboardScope,
)
from src.dashboard.views import (
    render_ai_insights,
    render_audience,
    render_chat,
    render_data_quality,
    render_overview,
)
from src.serving.schema import DATABASE_NAME

TIME_RANGES = {
    "Last 6 hours": timedelta(hours=6),
    "Last 24 hours": timedelta(hours=24),
    "Last 3 days": timedelta(days=3),
    "Last 7 days": timedelta(days=7),
}

PAGES = (
    "Overview",
    "Audience Analytics",
    "Chat Intelligence",
    "Stream Lifecycle",
    "AI Insights",
    "Data Quality",
)


@st.cache_resource(show_spinner=False)
def get_repository() -> DashboardRepository:
    client = create_reader_client()

    client.admin.command("ping")

    return DashboardRepository(
        client[DATABASE_NAME],
    )


@st.cache_data(
    ttl=30,
    max_entries=8,
    show_spinner=False,
)
def load_dashboard(
    channel_id: str,
    start: datetime,
    end: datetime,
) -> DashboardData:
    scope = DashboardScope(
        channel_id=channel_id,
        start=start,
        end=end,
    )

    return get_repository().load(scope)


def current_minute() -> datetime:
    return datetime.now(UTC).replace(
        second=0,
        microsecond=0,
    )


def main() -> None:
    st.set_page_config(
        page_title="Creator Intelligence",
        layout="wide",
        initial_sidebar_state="expanded",
    )

    try:
        creators = load_creators()

    except DashboardConfigurationError:
        st.error("Creator configuration is unavailable.")
        return

    if not creators:
        st.title("Creator Intelligence")
        st.info("Waiting for the first monitored creator.")

        @st.fragment(run_every=30)
        def wait_for_creators() -> None:
            try:
                available = load_creators()

            except DashboardConfigurationError:
                st.warning("Creator registry is temporarily unavailable.")
                return

            if available:
                st.rerun()

        wait_for_creators()
        return

    creator_mapping = {creator.alias: creator.channel_id for creator in creators}
    creator_aliases = list(creator_mapping)

    st.sidebar.header("Creator Intelligence")

    if st.session_state.get("creator-selection") not in creator_mapping:
        st.session_state["creator-selection"] = creator_aliases[0]

    alias = st.sidebar.selectbox(
        "Creator",
        options=creator_aliases,
        key="creator-selection",
    )

    selected_index = creator_aliases.index(alias)

    def select_creator(target: str) -> None:
        st.session_state["creator-selection"] = target

    previous, following = st.sidebar.columns(2)

    previous.button(
        "Previous",
        key="creator-previous",
        on_click=select_creator,
        args=(creator_aliases[max(0, selected_index - 1)],),
        disabled=selected_index == 0,
        width="stretch",
    )

    following.button(
        "Next",
        key="creator-next",
        on_click=select_creator,
        args=(creator_aliases[min(len(creator_aliases) - 1, selected_index + 1)],),
        disabled=selected_index == len(creator_aliases) - 1,
        width="stretch",
    )

    page = st.sidebar.radio(
        "Navigation",
        options=PAGES,
    )

    st.sidebar.divider()

    time_range = st.sidebar.selectbox(
        "Time range (UTC)",
        options=[
            *TIME_RANGES,
            "Custom range",
        ],
        index=1,
    )

    custom_start = None
    custom_end = None

    if time_range == "Custom range":
        now = current_minute()
        previous = now - timedelta(days=1)

        start_date = st.sidebar.date_input(
            "Start date (UTC)",
            value=previous.date(),
        )

        start_time = st.sidebar.time_input(
            "Start time (UTC)",
            value=previous.time(),
        )

        end_date = st.sidebar.date_input(
            "End date (UTC)",
            value=now.date(),
        )

        end_time = st.sidebar.time_input(
            "End time (UTC)",
            value=now.time(),
        )

        custom_start = datetime.combine(
            start_date,
            start_time,
            tzinfo=UTC,
        )

        custom_end = datetime.combine(
            end_date,
            end_time,
            tzinfo=UTC,
        )

    auto_refresh = st.sidebar.toggle(
        "Auto-refresh every 30 seconds",
        value=True,
    )

    if st.sidebar.button(
        "Refresh data",
        width="stretch",
    ):
        load_dashboard.clear()

    st.sidebar.divider()

    st.sidebar.caption("Source: Twitch | Finalized aggregates | UTC")

    @st.fragment(
        run_every=30 if auto_refresh else None,
    )
    def render_dashboard() -> None:
        try:
            latest_creators = load_creators()

        except DashboardConfigurationError:
            st.warning("Creator registry could not be refreshed.")
            latest_creators = creators

        if latest_creators != creators:
            st.rerun()

        now = current_minute()

        if time_range == "Custom range":
            start = custom_start
            end = custom_end

        else:
            end = now
            start = end - TIME_RANGES[time_range]

        if start is None or end is None:
            st.error("Select a valid time range.")
            return

        if end > now:
            st.warning("The selected end time cannot be in the future.")
            return

        try:
            scope = DashboardScope(
                channel_id=creator_mapping[alias],
                start=start,
                end=end,
            )

        except ValueError as error:
            st.warning(str(error))
            return

        st.title(page)

        st.caption(f"{alias} | {scope.start:%Y-%m-%d %H:%M} UTC – {scope.end:%Y-%m-%d %H:%M} UTC")

        try:
            data = load_dashboard(
                scope.channel_id,
                scope.start,
                scope.end,
            )

        except DashboardQueryError:
            st.warning("The query limit was exceeded. Select a shorter time range.")
            return

        except (PyMongoError, RuntimeError):
            st.error(
                "Dashboard data is currently unavailable. "
                "Verify the MongoDB service and reader configuration."
            )
            return

        if page == "Overview":
            render_latest_category(data)
            render_overview(data, scope)

        elif page == "Audience Analytics":
            render_audience(data, scope)
            render_category_history(data)

        elif page == "Chat Intelligence":
            render_chat(data, scope)

        elif page == "Stream Lifecycle":
            render_lifecycle(data, scope)

        elif page == "AI Insights":
            render_ai_insights(data)

        elif page == "Data Quality":
            render_data_quality(data, scope)

    render_dashboard()


if __name__ == "__main__":
    main()
