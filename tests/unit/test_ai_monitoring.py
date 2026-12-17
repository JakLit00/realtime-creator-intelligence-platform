import json
from math import isnan
from unittest.mock import patch

from src.insights.llm import DEFAULT_MODEL
from src.insights.metrics import AI_REGISTRY
from src.insights.monitoring import refresh_ollama_metrics


def metric_value(name: str) -> float:
    value = AI_REGISTRY.get_sample_value(f"creator_ai_{name}")

    assert value is not None

    return value


def test_ollama_model_loaded() -> None:
    payload = {
        "models": [
            {
                "name": DEFAULT_MODEL,
                "model": DEFAULT_MODEL,
                "size_vram": 5_300_000_000,
            }
        ]
    }

    with patch(
        "src.insights.monitoring.build_opener",
    ) as opener:
        response = opener.return_value.open.return_value.__enter__.return_value

        response.read.return_value = json.dumps(payload)

        assert refresh_ollama_metrics()

    assert metric_value("ollama_available") == 1
    assert metric_value("ollama_model_loaded") == 1

    assert (
        metric_value(
            "ollama_model_vram_bytes",
        )
        == 5_300_000_000
    )


def test_ollama_model_unloaded() -> None:
    with patch(
        "src.insights.monitoring.build_opener",
    ) as opener:
        response = opener.return_value.open.return_value.__enter__.return_value

        response.read.return_value = '{"models": []}'

        assert refresh_ollama_metrics()

    assert metric_value("ollama_available") == 1
    assert metric_value("ollama_model_loaded") == 0
    assert metric_value("ollama_model_vram_bytes") == 0


def test_ollama_unavailable() -> None:
    with patch(
        "src.insights.monitoring.build_opener",
    ) as opener:
        opener.return_value.open.side_effect = OSError("Controlled connection failure.")

        assert not refresh_ollama_metrics()

    assert metric_value("ollama_available") == 0
    assert isnan(metric_value("ollama_model_loaded"))
    assert isnan(metric_value("ollama_model_vram_bytes"))
