from unittest.mock import Mock, patch

import pytest

from src.ingestion.discovery import (
    DiscoveryClient,
    parse_candidates,
)
from src.ingestion.helix import HelixError


def stream_record(
    identifier: int = 1,
    category: str = "Just Chatting",
) -> dict:
    return {
        "user_id": str(identifier),
        "user_login": f"creator_{identifier}",
        "id": f"stream_{identifier}",
        "game_id": "100",
        "game_name": category,
        "viewer_count": 5000,
        "language": "en",
        "type": "live",
    }


def response(*records: dict) -> dict:
    return {
        "data": list(records),
        "pagination": {},
    }


def test_parse_candidates() -> None:
    creators = parse_candidates(
        response(stream_record()),
    )

    assert len(creators) == 1
    assert creators[0].channel_id == "1"
    assert creators[0].viewer_count == 5000
    assert creators[0].category_name == "Just Chatting"


def test_parse_duplicate_records() -> None:
    creators = parse_candidates(
        response(stream_record(), stream_record()),
    )

    assert len(creators) == 1


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("user_id", None),
        ("user_login", ""),
        ("viewer_count", -1),
        ("viewer_count", True),
        ("game_name", None),
        ("type", "offline"),
    ],
)
def test_invalid_discovery_record(
    field: str,
    value: object,
) -> None:
    record = stream_record()
    record[field] = value

    with pytest.raises(HelixError):
        parse_candidates(response(record))


def test_category_resolution() -> None:
    client = DiscoveryClient(Mock())

    with patch.object(
        client,
        "_get",
        return_value={
            "data": [
                {"id": "100", "name": "Just Chatting"},
                {"id": "200", "name": "IRL"},
            ],
        },
    ):
        categories = client.get_preferred_categories()

    assert categories == {
        "just chatting": "100",
        "irl": "200",
    }


def test_targeted_discovery() -> None:
    client = DiscoveryClient(Mock())

    with patch.object(
        client,
        "_get",
        side_effect=[
            response(stream_record(1, "Counter-Strike 2")),
            response(stream_record(2, "Just Chatting")),
            response(stream_record(3, "IRL")),
        ],
    ) as request:
        creators = client.discover(
            {
                "just chatting": "100",
                "irl": "200",
            },
        )

    assert request.call_count == 3

    assert {creator.channel_id for creator in creators} == {"1", "2", "3"}

    for call in request.call_args_list:
        assert ("language", "en") in call.args[1]


def test_active_creator_lookup() -> None:
    client = DiscoveryClient(Mock())

    with patch.object(
        client,
        "_get",
        return_value=response(stream_record(1)),
    ) as request:
        creators = client.get_active_creators(["1", "2"])

    assert len(creators) == 1
    assert creators[0].channel_id == "1"
    assert ("user_id", "1") in request.call_args.args[1]
    assert ("user_id", "2") in request.call_args.args[1]


def test_active_lookup_failure_is_not_offline() -> None:
    client = DiscoveryClient(Mock())

    with (
        patch.object(
            client,
            "_get",
            side_effect=HelixError("API unavailable."),
        ),
        pytest.raises(HelixError),
    ):
        client.get_active_creators(["1"])


def test_empty_active_lookup() -> None:
    client = DiscoveryClient(Mock())

    with patch.object(client, "_get") as request:
        assert client.get_active_creators([]) == ()

    request.assert_not_called()


def test_active_lookup_with_cursor() -> None:
    client = DiscoveryClient(Mock())

    with patch.object(
        client,
        "_get",
        return_value={
            "data": [stream_record(1)],
            "pagination": {"cursor": "valid-cursor"},
        },
    ) as request:
        creators = client.get_active_creators(["1", "2"])

    assert len(creators) == 1
    assert creators[0].channel_id == "1"
    assert request.call_count == 1
