from pathlib import Path
from unittest.mock import patch

import pytest

from src.common.category_catalog import (
    CategoryCatalog,
    CategoryCatalogError,
)


@pytest.fixture
def catalog(tmp_path: Path) -> CategoryCatalog:
    return CategoryCatalog(
        tmp_path / "categories.json",
    )


def test_empty_catalog(
    catalog: CategoryCatalog,
) -> None:
    assert catalog.load() == {}


def test_persistent_categories(
    catalog: CategoryCatalog,
) -> None:
    catalog.update({"100": "Just Chatting"})

    catalog.update({"200": "IRL"})

    restarted = CategoryCatalog(catalog.path)

    assert restarted.load() == {
        "100": "Just Chatting",
        "200": "IRL",
    }


def test_category_rename(
    catalog: CategoryCatalog,
) -> None:
    catalog.update({"100": "Old name"})

    catalog.update({"100": "New name"})

    assert catalog.load() == {
        "100": "New name",
    }


def test_unchanged_catalog_not_rewritten(
    catalog: CategoryCatalog,
) -> None:
    catalog.update({"100": "Just Chatting"})

    with patch.object(
        catalog,
        "_save",
    ) as save:
        catalog.update({"100": "Just Chatting"})

    save.assert_not_called()


def test_invalid_category(
    catalog: CategoryCatalog,
) -> None:
    with pytest.raises(
        CategoryCatalogError,
    ):
        catalog.update({"invalid": "Category"})

    assert not catalog.path.exists()


def test_corrupt_catalog_not_overwritten(
    catalog: CategoryCatalog,
) -> None:
    catalog.path.write_text(
        "{invalid-json",
        encoding="utf-8",
    )

    with pytest.raises(
        CategoryCatalogError,
    ):
        catalog.update({"100": "IRL"})

    assert catalog.path.read_text(encoding="utf-8") == "{invalid-json"


def test_failed_write_preserves_catalog(
    catalog: CategoryCatalog,
) -> None:
    catalog.update({"100": "IRL"})

    with (
        patch(
            "src.common.category_catalog.os.replace",
            side_effect=OSError("Controlled failure."),
        ),
        pytest.raises(CategoryCatalogError),
    ):
        catalog.update({"200": "Just Chatting"})

    assert catalog.load() == {
        "100": "IRL",
    }

    assert not list(catalog.path.parent.glob(".category_catalog_*.tmp"))
