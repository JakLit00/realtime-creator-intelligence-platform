import json
import os
import re
from collections.abc import Iterable
from dataclasses import asdict, dataclass, field
from pathlib import Path
from tempfile import NamedTemporaryFile

PROJECT_ROOT = Path(__file__).resolve().parents[2]

CREATOR_REGISTRY_FILE = PROJECT_ROOT / "artifacts" / "runtime" / "creator_registry.json"

REGISTRY_VERSION = 1


class CreatorRegistryError(RuntimeError):
    pass


@dataclass(frozen=True)
class CreatorIdentity:
    alias: str
    channel_id: str = field(repr=False)
    user_login: str = field(repr=False)


def validate_identity(
    channel_id: str,
    user_login: str,
) -> None:
    if not isinstance(channel_id, str) or not channel_id.isascii() or not channel_id.isdecimal():
        raise CreatorRegistryError("Invalid channel identifier.")

    if not isinstance(user_login, str) or not re.fullmatch(r"[A-Za-z0-9_]+", user_login):
        raise CreatorRegistryError("Invalid creator login.")


class CreatorRegistry:
    def __init__(
        self,
        path: Path = CREATOR_REGISTRY_FILE,
    ) -> None:
        self.path = path

    def load(self) -> tuple[CreatorIdentity, ...]:
        try:
            content = self.path.read_text(
                encoding="utf-8",
            )

        except FileNotFoundError:
            return ()

        except OSError:
            raise CreatorRegistryError("Creator registry is unavailable.") from None

        try:
            data = json.loads(content)

        except ValueError:
            raise CreatorRegistryError("Invalid creator registry JSON.") from None

        if (
            not isinstance(data, dict)
            or type(data.get("version")) is not int
            or data["version"] != REGISTRY_VERSION
            or not isinstance(data.get("creators"), list)
        ):
            raise CreatorRegistryError("Invalid creator registry structure.")

        identities = []
        channel_ids = set()

        for index, record in enumerate(
            data["creators"],
            start=1,
        ):
            if not isinstance(record, dict) or set(record) != {
                "alias",
                "channel_id",
                "user_login",
            }:
                raise CreatorRegistryError("Invalid creator registry record.")

            alias = record["alias"]
            channel_id = record["channel_id"]
            user_login = record["user_login"]

            validate_identity(channel_id, user_login)

            if alias != f"Creator {index:02d}":
                raise CreatorRegistryError("Invalid creator alias sequence.")

            if channel_id in channel_ids:
                raise CreatorRegistryError("Duplicate registered creator.")

            channel_ids.add(channel_id)

            identities.append(
                CreatorIdentity(
                    alias=alias,
                    channel_id=channel_id,
                    user_login=user_login,
                )
            )

        return tuple(identities)

    def register(
        self,
        creators: Iterable[tuple[str, str]],
    ) -> tuple[CreatorIdentity, ...]:
        existing = self.load()

        registry = {creator.channel_id: creator for creator in existing}

        for channel_id, user_login in creators:
            validate_identity(channel_id, user_login)

            previous = registry.get(channel_id)

            alias = previous.alias if previous is not None else f"Creator {len(registry) + 1:02d}"

            registry[channel_id] = CreatorIdentity(
                alias=alias,
                channel_id=channel_id,
                user_login=user_login,
            )

        updated = tuple(registry.values())

        if updated != existing:
            self._save(updated)

        return updated

    def _save(
        self,
        creators: tuple[CreatorIdentity, ...],
    ) -> None:
        data = {
            "version": REGISTRY_VERSION,
            "creators": [asdict(creator) for creator in creators],
        }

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
                prefix=".creator_registry_",
                suffix=".tmp",
                delete=False,
            ) as temporary:
                temporary_path = Path(temporary.name)

                json.dump(
                    data,
                    temporary,
                    indent=2,
                    ensure_ascii=True,
                )

                temporary.write("\n")
                temporary.flush()
                os.fsync(temporary.fileno())

            os.replace(temporary_path, self.path)

        except OSError:
            raise CreatorRegistryError("Creator registry persistence failed.") from None

        finally:
            if temporary_path is not None:
                temporary_path.unlink(
                    missing_ok=True,
                )
