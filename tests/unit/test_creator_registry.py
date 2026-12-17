import json
from pathlib import Path
from unittest.mock import patch

import pytest

from src.common.creator_registry import (
    CreatorRegistry,
    CreatorRegistryError,
)


@pytest.fixture
def registry(tmp_path: Path) -> CreatorRegistry:
    return CreatorRegistry(
        tmp_path / "creator_registry.json",
    )


def test_empty_registry(
    registry: CreatorRegistry,
) -> None:
    assert registry.load() == ()


def test_sequential_aliases(
    registry: CreatorRegistry,
) -> None:
    creators = registry.register(
        [
            ("100", "first"),
            ("200", "second"),
            ("300", "third"),
        ]
    )

    assert [creator.alias for creator in creators] == [
        "Creator 01",
        "Creator 02",
        "Creator 03",
    ]


def test_persistence(
    registry: CreatorRegistry,
) -> None:
    expected = registry.register([("100", "first")])

    restarted = CreatorRegistry(registry.path)

    assert restarted.load() == expected


def test_stable_alias_after_rotation(
    registry: CreatorRegistry,
) -> None:
    registry.register([("100", "first")])

    registry.register([("200", "second")])

    creators = registry.register([("100", "first")])

    assert len(creators) == 2
    assert creators[0].alias == "Creator 01"
    assert creators[1].alias == "Creator 02"


def test_login_change_preserves_alias(
    registry: CreatorRegistry,
) -> None:
    registry.register([("100", "old_name")])

    creators = registry.register([("100", "new_name")])

    assert len(creators) == 1
    assert creators[0].alias == "Creator 01"
    assert creators[0].user_login == "new_name"


def test_duplicate_registration(
    registry: CreatorRegistry,
) -> None:
    creators = registry.register(
        [
            ("100", "first"),
            ("100", "first"),
        ]
    )

    assert len(creators) == 1


def test_historical_registry_exceeds_active_limit(
    registry: CreatorRegistry,
) -> None:
    creators = registry.register([(str(index), f"creator_{index}") for index in range(1, 26)])

    assert len(creators) == 25
    assert creators[-1].alias == "Creator 25"


def test_unchanged_registry_is_not_rewritten(
    registry: CreatorRegistry,
) -> None:
    registry.register([("100", "first")])

    with patch.object(
        registry,
        "_save",
    ) as save:
        registry.register([("100", "first")])

    save.assert_not_called()


def test_private_identity_repr(
    registry: CreatorRegistry,
) -> None:
    creator = registry.register([("123456789", "private_login")])[0]

    assert "private_login" not in repr(creator)
    assert "123456789" not in repr(creator)


@pytest.mark.parametrize(
    ("channel_id", "login"),
    [
        ("", "valid"),
        ("abc", "valid"),
        ("100", ""),
        ("100", "invalid login"),
        ("100", "../invalid"),
    ],
)
def test_invalid_identity(
    registry: CreatorRegistry,
    channel_id: str,
    login: str,
) -> None:
    with pytest.raises(CreatorRegistryError):
        registry.register([(channel_id, login)])

    assert not registry.path.exists()


def test_corrupt_registry_is_not_overwritten(
    registry: CreatorRegistry,
) -> None:
    registry.path.write_text(
        "{invalid-json",
        encoding="utf-8",
    )

    with pytest.raises(CreatorRegistryError):
        registry.register([("100", "first")])

    assert (
        registry.path.read_text(
            encoding="utf-8",
        )
        == "{invalid-json"
    )


def test_invalid_alias_sequence(
    registry: CreatorRegistry,
) -> None:
    registry.path.write_text(
        json.dumps(
            {
                "version": 1,
                "creators": [
                    {
                        "alias": "Creator 02",
                        "channel_id": "100",
                        "user_login": "first",
                    },
                ],
            }
        ),
        encoding="utf-8",
    )

    with pytest.raises(CreatorRegistryError):
        registry.load()


def test_failed_write_preserves_previous_registry(
    registry: CreatorRegistry,
) -> None:
    original = registry.register([("100", "first")])

    with (
        patch(
            "src.common.creator_registry.os.replace",
            side_effect=OSError("Controlled failure"),
        ),
        pytest.raises(CreatorRegistryError),
    ):
        registry.register([("200", "second")])

    assert registry.load() == original

    assert not list(registry.path.parent.glob(".creator_registry_*.tmp"))
