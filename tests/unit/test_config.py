from pathlib import Path

import pytest

from src.ingestion.config import (
    ConfigurationError,
    load_config,
    load_hmac_key,
)


def test_default_configuration() -> None:
    config = load_config({"INGESTION_CHANNEL_IDS": "1001,1002"})

    assert config.channel_ids == ("1001", "1002")
    assert config.bootstrap_servers == "kafka:9092"
    assert config.queue_capacity == 1024
    assert config.queue_put_timeout == 1.0
    assert config.helix_poll_interval == 30
    assert config.kafka_poll_interval == 0.1


def test_custom_configuration() -> None:
    config = load_config(
        {
            "INGESTION_CHANNEL_IDS": "1001, 1002",
            "KAFKA_BOOTSTRAP_SERVERS": "test-kafka:9092",
            "INGESTION_QUEUE_CAPACITY": "2048",
        }
    )

    assert config.channel_ids == ("1001", "1002")
    assert config.bootstrap_servers == "test-kafka:9092"
    assert config.queue_capacity == 2048


@pytest.mark.parametrize(
    "channels",
    [
        "",
        "invalid",
        "1001,1001",
        "1001,",
        "1001,,1002",
        "１２３",
        ",".join(str(i) for i in range(16)),
    ],
)
def test_invalid_channels(channels: str) -> None:
    with pytest.raises(ConfigurationError):
        load_config({"INGESTION_CHANNEL_IDS": channels})


def test_missing_channels() -> None:
    with pytest.raises(ConfigurationError):
        load_config({})


def test_missing_bootstrap_servers() -> None:
    with pytest.raises(ConfigurationError):
        load_config(
            {
                "INGESTION_CHANNEL_IDS": "1001",
                "KAFKA_BOOTSTRAP_SERVERS": "",
            }
        )


@pytest.mark.parametrize(
    "capacity",
    ["0", "-1", "10001", "invalid", "1.5"],
)
def test_invalid_queue_capacity(
    capacity: str,
) -> None:
    with pytest.raises(ConfigurationError):
        load_config(
            {
                "INGESTION_CHANNEL_IDS": "1001",
                "INGESTION_QUEUE_CAPACITY": capacity,
            }
        )


@pytest.mark.parametrize("capacity", [1, 10000])
def test_queue_capacity_boundaries(
    capacity: int,
) -> None:
    config = load_config(
        {
            "INGESTION_CHANNEL_IDS": "1001",
            "INGESTION_QUEUE_CAPACITY": str(capacity),
        }
    )

    assert config.queue_capacity == capacity


def test_load_hmac_key(tmp_path: Path) -> None:
    path = tmp_path / "test.key"
    key = b"a" * 32

    path.write_bytes(key)

    assert load_hmac_key(path) == key


def test_missing_hmac_key(tmp_path: Path) -> None:
    with pytest.raises(ConfigurationError):
        load_hmac_key(tmp_path / "missing.key")


@pytest.mark.parametrize("length", [0, 31, 33])
def test_invalid_hmac_key(
    tmp_path: Path,
    length: int,
) -> None:
    path = tmp_path / "test.key"
    path.write_bytes(b"a" * length)

    with pytest.raises(ConfigurationError):
        load_hmac_key(path)


@pytest.mark.parametrize(
    "environ",
    [
        {},
        {"INGESTION_CHANNEL_IDS": "1001,1002"},
        {"INGESTION_CHANNEL_IDS": "invalid"},
    ],
)
def test_dynamic_configuration(environ: dict[str, str]) -> None:
    config = load_config(environ, dynamic=True)

    assert config.channel_ids == ()
    assert config.bootstrap_servers == "kafka:9092"
    assert config.queue_capacity == 1024


def test_dynamic_custom_configuration() -> None:
    config = load_config(
        {
            "KAFKA_BOOTSTRAP_SERVERS": "test-kafka:9092",
            "INGESTION_QUEUE_CAPACITY": "2048",
        },
        dynamic=True,
    )

    assert config.channel_ids == ()
    assert config.bootstrap_servers == "test-kafka:9092"
    assert config.queue_capacity == 2048


@pytest.mark.parametrize(
    "environ",
    [
        {"KAFKA_BOOTSTRAP_SERVERS": ""},
        {"INGESTION_QUEUE_CAPACITY": "0"},
    ],
)
def test_dynamic_invalid_configuration(
    environ: dict[str, str],
) -> None:
    with pytest.raises(ConfigurationError):
        load_config(environ, dynamic=True)
