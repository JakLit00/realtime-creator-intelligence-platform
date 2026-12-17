import pytest

from src.ingestion.creator_selection import (
    LiveCandidate,
    select_creators,
)


def candidate(
    identifier: int,
    viewers: int = 1000,
    category: str = "Counter-Strike 2",
    language: str = "en",
) -> LiveCandidate:
    return LiveCandidate(
        channel_id=str(identifier),
        user_login=f"creator_{identifier}",
        stream_id=f"stream_{identifier}",
        category_id="100",
        category_name=category,
        viewer_count=viewers,
        language=language,
    )


def test_creator_limit() -> None:
    candidates = [candidate(index) for index in range(1, 21)]

    assert len(select_creators([], candidates)) == 10


def test_viewer_ranking() -> None:
    candidates = [
        candidate(1, 100),
        candidate(2, 5000),
        candidate(3, 1000),
    ]

    selected = select_creators([], candidates, limit=2)

    assert [creator.channel_id for creator in selected] == [
        "2",
        "3",
    ]


def test_preferred_categories() -> None:
    gaming = [candidate(index, 10000) for index in range(1, 11)]

    candidates = [
        *gaming,
        candidate(11, 500, "Just Chatting"),
        candidate(12, 300, "IRL"),
    ]

    selected = select_creators([], candidates)

    assert len(selected) == 10

    categories = {creator.category_name for creator in selected}

    assert "Just Chatting" in categories
    assert "IRL" in categories


def test_irl_alternative() -> None:
    selected = select_creators(
        [],
        [
            candidate(1, 10000),
            candidate(2, 500, "Just Chatting"),
            candidate(3, 300, "Travel & Outdoors"),
        ],
        limit=2,
    )

    assert {creator.channel_id for creator in selected} == {"2", "3"}


def test_no_category_limit() -> None:
    candidates = [candidate(index) for index in range(1, 11)]

    selected = select_creators([], candidates)

    assert len(selected) == 10


def test_active_creator_is_retained() -> None:
    active = candidate(1, 100)

    selected = select_creators(
        [active],
        [candidate(2, 10000)],
        limit=1,
    )

    assert selected == (active,)


def test_replace_finished_creator() -> None:
    active = candidate(1, 100)

    selected = select_creators(
        [active],
        [
            candidate(2, 5000),
            candidate(3, 1000),
        ],
        limit=2,
    )

    assert {creator.channel_id for creator in selected} == {"1", "2"}


def test_existing_category_is_not_required_again() -> None:
    active = candidate(1, 100, "Just Chatting")

    selected = select_creators(
        [active],
        [
            candidate(2, 500, "Just Chatting"),
            candidate(3, 100, "IRL"),
        ],
        limit=2,
    )

    assert {creator.channel_id for creator in selected} == {"1", "3"}


def test_non_english_creators_are_excluded() -> None:
    selected = select_creators(
        [],
        [
            candidate(1, 10000, language="es"),
            candidate(2, 1000),
        ],
    )

    assert len(selected) == 1
    assert selected[0].channel_id == "2"


def test_duplicate_creators_are_excluded() -> None:
    creator = candidate(1)

    selected = select_creators(
        [creator],
        [
            creator,
            candidate(2),
            candidate(2),
        ],
    )

    assert len(selected) == 2


def test_empty_discovery() -> None:
    assert select_creators([], []) == ()


@pytest.mark.parametrize("limit", [0, -1, 11])
def test_invalid_limit(limit: int) -> None:
    with pytest.raises(ValueError):
        select_creators([], [], limit=limit)
