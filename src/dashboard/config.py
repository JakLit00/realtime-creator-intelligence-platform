from dataclasses import dataclass, field
from pathlib import Path

from src.common.creator_registry import (
    CREATOR_REGISTRY_FILE,
    CreatorRegistry,
    CreatorRegistryError,
)


class DashboardConfigurationError(RuntimeError):
    pass


@dataclass(frozen=True)
class Creator:
    alias: str
    channel_id: str = field(repr=False)


def load_creators(
    path: Path = CREATOR_REGISTRY_FILE,
) -> tuple[Creator, ...]:
    try:
        identities = CreatorRegistry(path).load()

    except CreatorRegistryError:
        raise DashboardConfigurationError(
            "Creator registry is unavailable.",
        ) from None

    return tuple(
        Creator(
            alias=identity.alias,
            channel_id=identity.channel_id,
        )
        for identity in identities
    )
