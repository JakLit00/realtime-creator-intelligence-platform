import pytest

from src.dashboard.config import (
    DashboardConfigurationError,
    parse_creators,
)


def test_creator_aliases() -> None:
    data = {
        "creators": [
            {
                "user_id": "222",
                "rank": 2,
                "user_login": "private-alias-two",
            },
            {
                "user_id": "111",
                "rank": 1,
                "user_login": "private-alias-one",
            },
        ]
    }

    creators = parse_creators(data)

    assert len(creators) == 2

    assert creators[0].alias == "Creator 01"
    assert creators[0].channel_id == "111"

    assert creators[1].alias == "Creator 02"
    assert creators[1].channel_id == "222"


def test_creator_identifier_hidden_from_repr() -> None:
    creators = parse_creators(
        {
            "creators": [
                {
                    "user_id": "123456789",
                    "rank": 1,
                }
            ]
        }
    )

    assert "123456789" not in repr(creators[0])


@pytest.mark.parametrize(
    "data",
    [
        None,
        {},
        {"creators": []},
        {"creators": [{"user_id": "invalid", "rank": 1}]},
        {"creators": [{"user_id": "111", "rank": 0}]},
        {
            "creators": [
                {"user_id": "111", "rank": 1},
                {"user_id": "111", "rank": 2},
            ]
        },
        {
            "creators": [
                {"user_id": "111", "rank": 1},
                {"user_id": "222", "rank": 1},
            ]
        },
    ],
)
def test_invalid_creator_configuration(data: object) -> None:
    with pytest.raises(DashboardConfigurationError):
        parse_creators(data)
