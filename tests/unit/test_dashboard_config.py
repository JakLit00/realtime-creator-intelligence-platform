import json
from pathlib import Path

import pytest

from src.common.creator_registry import CreatorRegistry
from src.dashboard.config import (
    DashboardConfigurationError,
    load_creators,
)


def test_empty_registry(tmp_path: Path) -> None:
    path = tmp_path / "creator_registry.json"

    assert load_creators(path) == ()


def test_historical_registry_exceeds_active_limit(
    tmp_path: Path,
) -> None:
    path = tmp_path / "creator_registry.json"

    registry = CreatorRegistry(path)

    registry.register([(str(index), f"creator_{index}") for index in range(1, 26)])

    creators = load_creators(path)

    assert len(creators) == 25
    assert creators[0].alias == "Creator 01"
    assert creators[-1].alias == "Creator 25"


def test_alias_stability_after_rotation(
    tmp_path: Path,
) -> None:
    path = tmp_path / "creator_registry.json"

    registry = CreatorRegistry(path)

    registry.register(
        [
            ("111", "first"),
            ("222", "second"),
        ]
    )

    original = load_creators(path)

    registry.register(
        [
            ("333", "third"),
            ("111", "renamed"),
        ]
    )

    updated = load_creators(path)

    assert updated[:2] == original
    assert updated[2].alias == "Creator 03"
    assert updated[2].channel_id == "333"


def test_private_identity_excluded(
    tmp_path: Path,
) -> None:
    path = tmp_path / "creator_registry.json"

    CreatorRegistry(path).register([("123456789", "private_login")])

    creator = load_creators(path)[0]

    assert creator.alias == "Creator 01"
    assert "123456789" not in repr(creator)
    assert "private_login" not in repr(creator)
    assert not hasattr(creator, "user_login")


@pytest.mark.parametrize(
    "content",
    [
        "{invalid-json",
        "{}",
        '{"version": 2, "creators": []}',
        json.dumps(
            {
                "version": 1,
                "creators": [
                    {
                        "alias": "Creator 02",
                        "channel_id": "111",
                        "user_login": "first",
                    }
                ],
            }
        ),
        json.dumps(
            {
                "version": 1,
                "creators": [
                    {
                        "alias": "Creator 01",
                        "channel_id": "111",
                        "user_login": "first",
                    },
                    {
                        "alias": "Creator 02",
                        "channel_id": "111",
                        "user_login": "second",
                    },
                ],
            }
        ),
        json.dumps(
            {
                "creators": [
                    {
                        "user_id": "111",
                        "rank": 1,
                        "user_login": "first",
                    }
                ],
            }
        ),
    ],
)
def test_invalid_registry(
    tmp_path: Path,
    content: str,
) -> None:
    path = tmp_path / "creator_registry.json"

    path.write_text(
        content,
        encoding="utf-8",
    )

    with pytest.raises(DashboardConfigurationError):
        load_creators(path)
