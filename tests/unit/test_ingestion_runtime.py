import signal
import sys
from contextlib import nullcontext
from unittest.mock import Mock

import pytest

from src.ingestion import main as ingestion_main
from src.ingestion.config import GatewayConfig
from src.ingestion.source_health import shutdown_gap_reason


@pytest.mark.parametrize(
    ("failure_first", "expected_reason"),
    [(False, "PLANNED_SHUTDOWN"), (True, "UNPLANNED_SHUTDOWN")],
)
def test_dynamic_runtime_shutdown(
    monkeypatch: pytest.MonkeyPatch,
    failure_first: bool,
    expected_reason: str,
) -> None:
    config = GatewayConfig(channel_ids=())
    runtime = Mock()

    config_loader = Mock(return_value=config)
    nlp_initializer = Mock(return_value=runtime)

    def fake_gateway(config, runtime, moderation_handler, stop):
        assert not stop.is_set()

        handler = signal.getsignal(signal.SIGTERM)

        assert callable(handler)

        if failure_first:
            stop.set()

        handler(signal.SIGTERM, None)

        assert stop.is_set()
        assert shutdown_gap_reason(stop) == expected_reason

    gateway = Mock(side_effect=fake_gateway)

    monkeypatch.setattr(sys, "argv", ["ingestion", "--run"])
    monkeypatch.setattr(ingestion_main, "load_config", config_loader)
    monkeypatch.setattr(ingestion_main, "check_kafka", Mock())
    monkeypatch.setattr(ingestion_main, "initialize_nlp", nlp_initializer)
    monkeypatch.setattr(ingestion_main, "run_dynamic_gateway", gateway)
    monkeypatch.setattr(
        ingestion_main,
        "serve_metrics",
        Mock(return_value=nullcontext(8000)),
    )

    assert ingestion_main.main() == 0

    config_loader.assert_called_once_with(dynamic=True)
    nlp_initializer.assert_called_once_with(
        (),
        allow_partial_emotes=True,
    )

    gateway.assert_called_once()
