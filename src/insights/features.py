from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from typing import Any, Literal

from src.insights.detector import (
    DETECTOR_VERSION,
    DETECTOR_VERSIONS,
    TECHNICAL_SIGNAL_METRICS,
    DetectionResult,
    Observation,
    detect_anomaly,
    detect_technical_report_anomaly,
)
from src.serving.schema import (
    INTENT_COUNT_FIELDS,
    TECHNICAL_COUNT_FIELDS,
)

WindowKind = Literal["chat", "audience"]

EvaluationStatus = Literal[
    "EVALUATED",
    "GAP_OVERLAP",
    "OFFLINE",
]

TRANSPORTS = {
    "chat": ("EVENTSUB", "SYNTHETIC"),
    "audience": ("HELIX", "SYNTHETIC"),
}


@dataclass(frozen=True)
class WindowEvaluation:
    status: EvaluationStatus
    results: dict[str, DetectionResult] = field(
        default_factory=dict,
    )


def series_identity(
    kind: WindowKind,
    document: Mapping[str, Any],
) -> tuple:
    identity = (
        document["source"],
        document["channel_id"],
    )

    if kind == "audience":
        return (*identity, document["stream_id"])

    return identity


def chat_features(
    document: Mapping[str, Any],
) -> dict[str, Observation]:
    start = document["window_start"]

    messages = int(document["message_count"])

    if messages <= 0:
        raise ValueError("Invalid chat message count.")

    features = {
        "message_count": Observation(
            window_start=start,
            value=float(messages),
        ),
    }

    for count_field in (
        *INTENT_COUNT_FIELDS,
        *TECHNICAL_COUNT_FIELDS,
    ):
        count = int(document[count_field])

        if not 0 <= count <= messages:
            raise ValueError("Invalid chat feature count.")

        metric = count_field.removesuffix("_count") + "_share"

        features[metric] = Observation(
            window_start=start,
            value=count / messages,
            sample_size=messages,
        )

    return features


def audience_features(
    document: Mapping[str, Any],
) -> dict[str, Observation]:
    if document["status"] == "OFFLINE":
        return {}

    if document["status"] != "ONLINE":
        raise ValueError("Invalid audience status.")

    if document["viewer_avg"] is None:
        raise ValueError("Missing online audience observation.")

    return {
        "viewer_avg": Observation(
            window_start=document["window_start"],
            value=float(document["viewer_avg"]),
            sample_size=int(document["viewer_sample_count"]),
        ),
    }


def overlaps_source_gap(
    kind: WindowKind,
    document: Mapping[str, Any],
    gap: Mapping[str, Any],
) -> bool:
    if document["source"] != gap["source"]:
        return False

    if gap["transport"] not in TRANSPORTS[kind]:
        return False

    if gap["channel_id"] not in (
        None,
        document["channel_id"],
    ):
        return False

    if kind == "audience" and gap["stream_id"] not in (
        None,
        document["stream_id"],
    ):
        return False

    gap_start = gap["gap_start"]
    gap_end = gap["gap_end"]

    if gap_end is not None and gap_end <= gap_start:
        return False

    return gap_start < document["window_end"] and (
        gap_end is None or gap_end > document["window_start"]
    )


def evaluate_window(
    kind: WindowKind,
    current: Mapping[str, Any],
    history: Iterable[Mapping[str, Any]],
    gaps: Iterable[Mapping[str, Any]],
    *,
    detector_version: str = DETECTOR_VERSION,
) -> WindowEvaluation:
    if detector_version not in DETECTOR_VERSIONS:
        raise ValueError("Unsupported detector version.")

    relevant_gaps = tuple(gaps)

    if any(overlaps_source_gap(kind, current, gap) for gap in relevant_gaps):
        return WindowEvaluation(
            status="GAP_OVERLAP",
        )

    extract = chat_features if kind == "chat" else audience_features

    current_features = extract(current)

    if not current_features:
        return WindowEvaluation(
            status="OFFLINE",
        )

    baseline: dict[str, list[Observation]] = {metric: [] for metric in current_features}

    current_identity = series_identity(
        kind,
        current,
    )

    for document in history:
        if series_identity(kind, document) != current_identity:
            continue

        if any(overlaps_source_gap(kind, document, gap) for gap in relevant_gaps):
            continue

        for metric, observation in extract(document).items():
            baseline[metric].append(observation)

    return WindowEvaluation(
        status="EVALUATED",
        results={
            metric: (
                detect_technical_report_anomaly
                if detector_version == DETECTOR_VERSION and metric in TECHNICAL_SIGNAL_METRICS
                else detect_anomaly
            )(
                metric,
                observation,
                baseline[metric],
            )
            for metric, observation in current_features.items()
        },
    )
