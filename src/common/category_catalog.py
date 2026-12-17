import json
import os
from collections.abc import Mapping
from pathlib import Path
from tempfile import NamedTemporaryFile

PROJECT_ROOT = Path(__file__).resolve().parents[2]

CATEGORY_CATALOG_FILE = PROJECT_ROOT / "artifacts" / "runtime" / "category_catalog.json"

CATALOG_VERSION = 1


class CategoryCatalogError(RuntimeError):
    pass


def validate_category(
    category_id: str,
    category_name: str,
) -> None:
    if not isinstance(category_id, str) or not category_id.isascii() or not category_id.isdecimal():
        raise CategoryCatalogError("Invalid category identifier.")

    if not isinstance(category_name, str) or not category_name.strip():
        raise CategoryCatalogError("Invalid category name.")


class CategoryCatalog:
    def __init__(
        self,
        path: Path = CATEGORY_CATALOG_FILE,
    ) -> None:
        self.path = path

    def load(self) -> dict[str, str]:
        try:
            content = self.path.read_text(encoding="utf-8")

        except FileNotFoundError:
            return {}

        except OSError:
            raise CategoryCatalogError("Category catalog is unavailable.") from None

        try:
            data = json.loads(content)

        except ValueError:
            raise CategoryCatalogError("Invalid category catalog JSON.") from None

        if (
            not isinstance(data, dict)
            or type(data.get("version")) is not int
            or data["version"] != CATALOG_VERSION
            or not isinstance(
                data.get("categories"),
                dict,
            )
        ):
            raise CategoryCatalogError("Invalid category catalog structure.")

        categories = data["categories"]

        for category_id, name in categories.items():
            validate_category(
                category_id,
                name,
            )

        return categories

    def update(
        self,
        observed: Mapping[str, str],
    ) -> None:
        categories = self.load()

        updated = dict(categories)

        for category_id, name in observed.items():
            validate_category(
                category_id,
                name,
            )

            updated[category_id] = name

        if updated == categories:
            return

        self._save(updated)

    def _save(
        self,
        categories: dict[str, str],
    ) -> None:
        temporary_path: Path | None = None

        try:
            self.path.parent.mkdir(
                parents=True,
                exist_ok=True,
            )

            with NamedTemporaryFile(
                mode="w",
                encoding="utf-8",
                newline="\n",
                dir=self.path.parent,
                prefix=".category_catalog_",
                suffix=".tmp",
                delete=False,
            ) as temporary:
                temporary_path = Path(temporary.name)

                json.dump(
                    {
                        "version": CATALOG_VERSION,
                        "categories": categories,
                    },
                    temporary,
                    indent=2,
                    ensure_ascii=False,
                    sort_keys=True,
                )

                temporary.write("\n")
                temporary.flush()

                os.fsync(temporary.fileno())

            os.replace(
                temporary_path,
                self.path,
            )

        except OSError:
            raise CategoryCatalogError("Category catalog persistence failed.") from None

        finally:
            if temporary_path is not None:
                temporary_path.unlink(
                    missing_ok=True,
                )
