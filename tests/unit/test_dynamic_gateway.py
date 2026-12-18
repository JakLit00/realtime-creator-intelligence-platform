from threading import Event
from unittest.mock import Mock

import pytest

from src.ingestion import dynamic_gateway
from src.ingestion.config import GatewayConfig
from src.nlp.runtime import NlpRuntime
from src.nlp.semantic_cache import SemanticCache


def test_monitored_channels() -> None:
    monitored = dynamic_gateway.MonitoredChannels()

    assert monitored.get() == ()

    monitored.update(("1", "2"))

    assert monitored.get() == ("1", "2")

    monitored.update(("2", "3"))

    assert monitored.get() == ("2", "3")

    monitored.update(())

    assert monitored.get() == ()


def test_dynamic_gateway_worker_wiring(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    stop = Event()

    config = GatewayConfig(
        channel_ids=("1001",),
    )

    runtime = NlpRuntime(
        classifier=Mock(),
        registry=Mock(),
        cache=SemanticCache({}),
    )

    controller = Mock()

    controller.snapshot.return_value = None

    token_manager = Mock()
    producer = Mock()

    mocks = {
        "TokenManager": Mock(
            return_value=token_manager,
        ),
        "load_hmac_key": Mock(
            return_value=b"x" * 32,
        ),
        "DiscoveryClient": Mock(),
        "HelixClient": Mock(),
        "CreatorController": Mock(
            return_value=controller,
        ),
        "CreatorRegistry": Mock(),
        "load_previous_gaps": Mock(return_value=()),
        "KafkaProducer": Mock(
            return_value=producer,
        ),
        "run_discovery": Mock(),
        "chat_events": Mock(
            return_value=iter(()),
        ),
        "run_dynamic_eventsub": Mock(
            return_value=iter(()),
        ),
        "run_helix": Mock(
            return_value=iter(()),
        ),
        "refresh_registry": Mock(),
        "coordinate_workers": Mock(),
    }

    for name, mock in mocks.items():
        monkeypatch.setattr(
            dynamic_gateway,
            name,
            mock,
        )

    moderation_handler = Mock()

    dynamic_gateway.run_dynamic_gateway(
        config,
        runtime,
        moderation_handler,
        stop,
    )

    sources = mocks["coordinate_workers"].call_args.args[0]

    assert set(sources) == {
        "discovery",
        "eventsub",
        "helix",
        "emotes",
    }

    sources["discovery"]()

    mocks["run_discovery"].assert_called_once_with(
        controller,
        stop,
    )

    sources["eventsub"]()

    args = mocks["chat_events"].call_args.args

    assert args[0] is None
    assert args[1] is runtime.classifier
    assert args[2] is moderation_handler

    factory = mocks["chat_events"].call_args.kwargs["source_factory"]

    factory()

    publish_channels = mocks["run_dynamic_eventsub"].call_args.kwargs["channels_changed"]

    sources["helix"]()

    provider = mocks["run_helix"].call_args.kwargs["channel_provider"]

    assert provider() == ()

    publish_channels(("1", "2"))

    assert provider() == ("1", "2")

    publish_channels(("2", "3"))

    assert provider() == ("2", "3")

    sources["emotes"]()

    mocks["refresh_registry"].assert_called_once()

    assert mocks["refresh_registry"].call_args.args[0] is runtime.registry

    mocks["TokenManager"].assert_called_once()
