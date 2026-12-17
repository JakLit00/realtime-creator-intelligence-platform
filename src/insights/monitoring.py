import json
import logging
from math import nan
from threading import Event
from typing import Any
from urllib.request import ProxyHandler, build_opener

from prometheus_client import Gauge
from pymongo.database import Database

from src.insights.llm import DEFAULT_MODEL
from src.insights.metrics import AI_REGISTRY
from src.insights.runtime_metrics import (
    QUEUE_AVAILABLE,
    refresh_gpu_metrics,
    refresh_queue_metrics,
)

LOGGER = logging.getLogger(__name__)

MONITORING_INTERVAL_SECONDS = 15

OLLAMA_AVAILABLE = Gauge(
    "creator_ai_ollama_available",
    "Whether the local Ollama API is available.",
    registry=AI_REGISTRY,
)

OLLAMA_MODEL_LOADED = Gauge(
    "creator_ai_ollama_model_loaded",
    "Whether the configured insight model is loaded.",
    registry=AI_REGISTRY,
)

OLLAMA_MODEL_VRAM = Gauge(
    "creator_ai_ollama_model_vram_bytes",
    "VRAM allocated to the configured Ollama model.",
    registry=AI_REGISTRY,
)

OLLAMA_MODEL_LOADED.set(nan)
OLLAMA_MODEL_VRAM.set(nan)


def refresh_ollama_metrics() -> bool:
    try:
        opener = build_opener(ProxyHandler({}))

        with opener.open(
            "http://127.0.0.1:11434/api/ps",
            timeout=3,
        ) as response:
            payload = json.load(response)

        if not isinstance(payload, dict):
            raise ValueError("Invalid Ollama model list.")

        models = payload.get("models")

        if not isinstance(models, list):
            raise ValueError("Invalid Ollama models.")

        loaded = False
        vram = 0

        for model in models:
            if not isinstance(model, dict):
                raise ValueError("Invalid Ollama model metadata.")

            if DEFAULT_MODEL not in (
                model.get("name"),
                model.get("model"),
            ):
                continue

            size = model.get("size_vram")

            if type(size) is not int or size < 0:
                raise ValueError("Invalid Ollama VRAM allocation.")

            loaded = True
            vram = size
            break

    except (OSError, ValueError, TypeError):
        OLLAMA_AVAILABLE.set(0)
        OLLAMA_MODEL_LOADED.set(nan)
        OLLAMA_MODEL_VRAM.set(nan)

        return False

    OLLAMA_AVAILABLE.set(1)
    OLLAMA_MODEL_LOADED.set(int(loaded))
    OLLAMA_MODEL_VRAM.set(vram)

    return True


def run_monitoring_loop(
    database: Database[dict[str, Any]],
    source: str,
    stop: Event,
) -> None:
    LOGGER.info("Monitoring worker started.")

    while not stop.is_set():
        try:
            if not refresh_queue_metrics(database, source):
                LOGGER.warning("Queue metrics unavailable.")

        except Exception as error:
            QUEUE_AVAILABLE.labels(source=source).set(0)

            LOGGER.warning(
                "Queue monitoring failure: %s",
                type(error).__name__,
            )

        if not refresh_gpu_metrics():
            LOGGER.warning("GPU metrics unavailable.")

        if not refresh_ollama_metrics():
            LOGGER.warning("Ollama metrics unavailable.")

        stop.wait(MONITORING_INTERVAL_SECONDS)

    LOGGER.info("Monitoring worker stopped.")
