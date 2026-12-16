from unittest.mock import Mock

import pytest

from src.nlp.seventv import (
    SevenTVClient,
    SevenTVEmote,
    SevenTVHTTPError,
    parse_emote_set,
)

EMOTE_SET = {
    "id": "set123",
    "emotes": [
        {
            "id": "emote123",
            "name": "WW",
            "data": {
                "name": "peepoHappy",
                "owner": {
                    "username": "unused-user",
                },
            },
        }
    ],
}


@pytest.fixture
def client(monkeypatch: pytest.MonkeyPatch) -> SevenTVClient:
    client = SevenTVClient()

    monkeypatch.setattr(
        client,
        "_get_json",
        Mock(return_value=EMOTE_SET),
    )

    return client


def test_alias_resolution() -> None:
    result = parse_emote_set(EMOTE_SET)

    assert result["WW"] == SevenTVEmote(
        emote_id="emote123",
        alias="WW",
        canonical_name="peepoHappy",
    )

    assert "unused-user" not in repr(result)


def test_missing_canonical_name() -> None:
    result = parse_emote_set(
        {
            "emotes": [
                {
                    "id": "emote123",
                    "name": "WW",
                }
            ]
        }
    )

    assert result["WW"].canonical_name is None


def test_empty_set() -> None:
    assert parse_emote_set({"emotes": []}) == {}


def test_invalid_records_skipped() -> None:
    result = parse_emote_set(
        {
            "emotes": [
                None,
                {"id": "../invalid", "name": "WW"},
                {"id": "valid", "name": ""},
                {"id": "valid", "name": "invalid alias"},
            ]
        }
    )

    assert result == {}


def test_ambiguous_alias() -> None:
    result = parse_emote_set(
        {
            "emotes": [
                {"id": "emote1", "name": "WW"},
                {"id": "emote2", "name": "WW"},
                {"id": "emote3", "name": "KEKW"},
                {"id": "emote1", "name": "WW"},
            ]
        }
    )

    assert len(result) == 2

    assert result["WW"].emote_id is None
    assert result["KEKW"].emote_id == "emote3"


def test_global_emotes(client: SevenTVClient) -> None:
    result = client.get_global_emotes()

    assert "WW" in result

    client._get_json.assert_called_once_with("emote-sets/global")


def test_embedded_channel_set(client: SevenTVClient) -> None:
    client._get_json.return_value = {
        "emote_set_id": "set123",
        "emote_set": EMOTE_SET,
    }

    assert "WW" in client.get_channel_emotes("1001")

    client._get_json.assert_called_once_with("users/twitch/1001")


def test_fetch_set_by_id(client: SevenTVClient) -> None:
    client._get_json.side_effect = [
        {"emote_set_id": "set123"},
        EMOTE_SET,
    ]

    assert "WW" in client.get_channel_emotes("1001")
    assert client._get_json.call_count == 2

    client._get_json.assert_called_with("emote-sets/set123")


def test_channel_without_seventv(client: SevenTVClient) -> None:
    client._get_json.side_effect = SevenTVHTTPError(404)

    assert client.get_channel_emotes("1001") == {}


def test_rate_limit(client: SevenTVClient) -> None:
    client._get_json.side_effect = SevenTVHTTPError(429)

    with pytest.raises(SevenTVHTTPError) as error:
        client.get_channel_emotes("1001")

    assert error.value.status_code == 429


@pytest.mark.parametrize(
    "channel_id",
    ["", "../invalid", "１２３"],
)
def test_invalid_channel(
    client: SevenTVClient,
    channel_id: str,
) -> None:
    with pytest.raises(ValueError):
        client.get_channel_emotes(channel_id)

    client._get_json.assert_not_called()


def test_no_active_set(client: SevenTVClient) -> None:
    client._get_json.return_value = {
        "emote_set_id": None,
        "emote_set": None,
    }

    assert client.get_channel_emotes("1001") == {}
