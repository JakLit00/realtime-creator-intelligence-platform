import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from src.ingestion.eventsub_client import MAX_CHANNELS
from src.ingestion.helix import POLL_INTERVAL_SECONDS
from src.ingestion.oauth import SECRETS_DIR
from src.ingestion.producer import BOOTSTRAP_SERVERS

DEFAULT_QUEUE_CAPACITY = 1024
MAX_QUEUE_CAPACITY = 10000

HMAC_KEY_FILE = SECRETS_DIR / "chat_hmac.key"


class ConfigurationError(RuntimeError):
    pass


@dataclass(frozen=True)
class GatewayConfig:
    channel_ids: tuple[str, ...]
    bootstrap_servers: str = BOOTSTRAP_SERVERS
    queue_capacity: int = DEFAULT_QUEUE_CAPACITY
    queue_put_timeout: float = 1.0
    helix_poll_interval: float = POLL_INTERVAL_SECONDS
    kafka_poll_interval: float = 0.1


def load_config(
    environ: Mapping[str, str] | None = None,
    *,
    dynamic: bool = False,
) -> GatewayConfig:
    env = os.environ if environ is None else environ

    channels: tuple[str, ...] = ()

    if not dynamic:
        raw_channels = env.get("INGESTION_CHANNEL_IDS", "")

        channels = tuple(value.strip() for value in raw_channels.split(","))

        if not 1 <= len(channels) <= MAX_CHANNELS:
            raise ConfigurationError("Invalid number of channels.")

        if any(not channel.isascii() or not channel.isdecimal() for channel in channels):
            raise ConfigurationError("Invalid channel identifiers.")

        if len(set(channels)) != len(channels):
            raise ConfigurationError("Duplicate channel identifiers.")

    bootstrap_servers = env.get(
        "KAFKA_BOOTSTRAP_SERVERS",
        BOOTSTRAP_SERVERS,
    ).strip()

    if not bootstrap_servers:
        raise ConfigurationError("Missing Kafka bootstrap servers.")

    try:
        queue_capacity = int(
            env.get(
                "INGESTION_QUEUE_CAPACITY",
                str(DEFAULT_QUEUE_CAPACITY),
            )
        )
    except ValueError:
        raise ConfigurationError("Invalid queue capacity.") from None

    if not 1 <= queue_capacity <= MAX_QUEUE_CAPACITY:
        raise ConfigurationError("Queue capacity out of range.")

    return GatewayConfig(
        channel_ids=channels,
        bootstrap_servers=bootstrap_servers,
        queue_capacity=queue_capacity,
    )


def load_hmac_key(
    path: Path = HMAC_KEY_FILE,
) -> bytes:
    try:
        key = path.read_bytes()
    except OSError:
        raise ConfigurationError("HMAC key file is unavailable.") from None

    if len(key) != 32:
        raise ConfigurationError("Invalid HMAC key length.")

    return key
