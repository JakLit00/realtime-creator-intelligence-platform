from collections.abc import Iterator
from contextlib import contextmanager
from time import perf_counter

from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    GCCollector,
    Histogram,
    PlatformCollector,
)

AI_REGISTRY = CollectorRegistry()

PlatformCollector(registry=AI_REGISTRY)
GCCollector(registry=AI_REGISTRY)

LLM_GENERATION_ATTEMPTS = Counter(
    "creator_ai_llm_generation_attempts",
    "Insight generation attempts by result.",
    ["result"],
    registry=AI_REGISTRY,
)

LLM_GENERATION_DURATION = Histogram(
    "creator_ai_llm_generation_duration_seconds",
    "Insight generation duration including response validation.",
    ["result"],
    buckets=(
        0.25,
        0.5,
        1,
        2,
        3,
        5,
        10,
        20,
        30,
        60,
        120,
    ),
    registry=AI_REGISTRY,
)

LLM_ACTIVE = Gauge(
    "creator_ai_llm_active",
    "Number of active insight generation operations.",
    registry=AI_REGISTRY,
)

DECISION_OUTCOMES = Counter(
    "creator_ai_decisions",
    "Recommendation decisions by execution source.",
    ["source"],
    registry=AI_REGISTRY,
)

LLM_FAILURE_REASONS = Counter(
    "creator_ai_llm_failures",
    "Failed LLM requests by sanitized reason.",
    ["reason"],
    registry=AI_REGISTRY,
)

for source in ("rules", "llm", "fallback"):
    DECISION_OUTCOMES.labels(source=source)

INSIGHT_CACHE_HITS = Counter(
    "creator_ai_insight_cache_hits",
    "Previously persisted insights reused without generation.",
    registry=AI_REGISTRY,
)

for result in ("success", "failure"):
    LLM_GENERATION_ATTEMPTS.labels(result=result)
    LLM_GENERATION_DURATION.labels(result=result)


@contextmanager
def observe_generation() -> Iterator[None]:
    started = perf_counter()
    result = "failure"

    LLM_ACTIVE.inc()

    try:
        yield
        result = "success"

    finally:
        elapsed = perf_counter() - started

        LLM_ACTIVE.dec()

        LLM_GENERATION_ATTEMPTS.labels(
            result=result,
        ).inc()

        LLM_GENERATION_DURATION.labels(
            result=result,
        ).observe(elapsed)
