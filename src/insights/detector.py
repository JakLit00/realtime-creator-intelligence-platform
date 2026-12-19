from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from math import isfinite
from statistics import median
from typing import Literal

from src.serving.schema import (
    INTENT_COUNT_FIELDS,
    TECHNICAL_COUNT_FIELDS,
)

LEGACY_DETECTOR_VERSION = "robust-mad-v2"
DETECTOR_VERSION = "robust-mad-v3"
DETECTOR_VERSIONS = (LEGACY_DETECTOR_VERSION, DETECTOR_VERSION)

TECHNICAL_SIGNAL_METRICS = {
    "technical_audio_share",
    "technical_video_share",
    "technical_connection_share",
}

LOOKBACK_MINUTES = 30
MIN_HISTORY_SAMPLES = 15

MAD_SCALE = 1.4826
MAD_MULTIPLIER = 3.5

Direction = Literal["INCREASE", "DECREASE"]

DetectionStatus = Literal[
    "NORMAL",
    "ANOMALY",
    "INSUFFICIENT_HISTORY",
    "INSUFFICIENT_SAMPLE",
]


@dataclass(frozen=True)
class MetricPolicy:
    minimum_absolute_change: float
    minimum_relative_change: float
    minimum_sample_size: int = 0
    mad_multiplier: float = MAD_MULTIPLIER


SHARE_POLICY = MetricPolicy(
    minimum_absolute_change=0.05,
    minimum_relative_change=0.10,
    minimum_sample_size=30,
    mad_multiplier=2.0,
)

TECHNICAL_SIGNAL_POLICY = MetricPolicy(
    minimum_absolute_change=0.005,
    minimum_relative_change=0.50,
    minimum_sample_size=30,
    mad_multiplier=2.0,
)


METRIC_POLICIES = {
    "message_count": MetricPolicy(
        minimum_absolute_change=5.0,
        minimum_relative_change=0.20,
        mad_multiplier=2.0,
    ),
    "viewer_avg": MetricPolicy(
        minimum_absolute_change=5.0,
        minimum_relative_change=0.05,
        mad_multiplier=3.0,
    ),
    **{
        field.removesuffix("_count") + "_share": SHARE_POLICY
        for field in (
            *INTENT_COUNT_FIELDS,
            *TECHNICAL_COUNT_FIELDS,
        )
    },
}


class DetectionError(ValueError):
    pass


@dataclass(frozen=True)
class Observation:
    window_start: datetime
    value: float
    sample_size: int | None = None

    def __post_init__(self) -> None:
        if self.window_start.tzinfo is None or self.window_start.utcoffset() is None:
            raise DetectionError("Timezone-aware timestamp required.")

        utc_start = self.window_start.astimezone(UTC)

        if utc_start.second != 0 or utc_start.microsecond != 0:
            raise DetectionError("Misaligned observation window.")

        object.__setattr__(
            self,
            "window_start",
            utc_start,
        )

        if type(self.value) not in (int, float) or not isfinite(self.value) or self.value < 0:
            raise DetectionError("Invalid observation value.")

        if self.sample_size is not None and (
            type(self.sample_size) is not int or self.sample_size < 0
        ):
            raise DetectionError("Invalid sample size.")


@dataclass(frozen=True)
class Anomaly:
    metric: str
    direction: Direction
    window_start: datetime
    observed_value: float
    baseline_value: float
    deviation: float
    threshold: float
    score: float
    baseline_size: int
    sample_size: int | None


@dataclass(frozen=True)
class DetectionResult:
    status: DetectionStatus
    baseline_size: int
    anomaly: Anomaly | None = None


def is_eligible(
    observation: Observation,
    policy: MetricPolicy,
) -> bool:
    if policy.minimum_sample_size == 0:
        return True

    if observation.value > 1:
        raise DetectionError("Share outside accepted range.")

    return (
        observation.sample_size is not None
        and observation.sample_size >= policy.minimum_sample_size
    )


def detect_anomaly(
    metric: str,
    current: Observation,
    history: Iterable[Observation],
    *,
    policy_override: MetricPolicy | None = None,
) -> DetectionResult:
    if metric not in METRIC_POLICIES:
        raise DetectionError("Unsupported anomaly metric.")

    policy = policy_override or METRIC_POLICIES[metric]

    if not is_eligible(current, policy):
        return DetectionResult(
            status="INSUFFICIENT_SAMPLE",
            baseline_size=0,
        )

    cutoff = current.window_start - timedelta(
        minutes=LOOKBACK_MINUTES,
    )

    historical_values: dict[datetime, float] = {}

    seen_windows: set[datetime] = set()

    for observation in history:
        if not (cutoff <= observation.window_start < current.window_start):
            continue

        if observation.window_start in seen_windows:
            raise DetectionError("Duplicate historical observation.")

        seen_windows.add(observation.window_start)

        if not is_eligible(observation, policy):
            continue

        historical_values[observation.window_start] = float(
            observation.value,
        )

    baseline_size = len(historical_values)

    if baseline_size < MIN_HISTORY_SAMPLES:
        return DetectionResult(
            status="INSUFFICIENT_HISTORY",
            baseline_size=baseline_size,
        )

    values = list(historical_values.values())

    baseline = float(median(values))

    mad = float(
        median(abs(value - baseline) for value in values),
    )

    robust_scale = MAD_SCALE * mad

    threshold = max(
        policy.minimum_absolute_change,
        baseline * policy.minimum_relative_change,
        robust_scale * policy.mad_multiplier,
    )

    deviation = float(current.value) - baseline

    if abs(deviation) < threshold:
        return DetectionResult(
            status="NORMAL",
            baseline_size=baseline_size,
        )

    anomaly = Anomaly(
        metric=metric,
        direction=("INCREASE" if deviation > 0 else "DECREASE"),
        window_start=current.window_start,
        observed_value=float(current.value),
        baseline_value=baseline,
        deviation=deviation,
        threshold=threshold,
        score=abs(deviation) / threshold,
        baseline_size=baseline_size,
        sample_size=current.sample_size,
    )

    return DetectionResult(
        status="ANOMALY",
        baseline_size=baseline_size,
        anomaly=anomaly,
    )


def detect_technical_report_anomaly(
    metric: str,
    current: Observation,
    history: Iterable[Observation],
) -> DetectionResult:
    observations = tuple(history)
    standard = detect_anomaly(metric, current, observations)

    if metric not in TECHNICAL_SIGNAL_METRICS or standard.status != "NORMAL":
        return standard

    recent_start = current.window_start - timedelta(minutes=4)
    baseline_start = current.window_start - timedelta(minutes=LOOKBACK_MINUTES)

    recent = {
        row.window_start: row
        for row in observations
        if recent_start <= row.window_start < current.window_start
    }
    recent[current.window_start] = current

    if len(recent) != 5:
        return standard

    def report_count(row: Observation) -> int:
        return round(row.value * (row.sample_size or 0))

    counts = [report_count(row) for row in recent.values()]
    current_count = report_count(current)

    if current_count < 3 or sum(counts) < 5 or sum(count > 0 for count in counts) < 2:
        return standard

    baseline_history = [
        row
        for row in observations
        if baseline_start <= row.window_start < recent_start and is_eligible(row, SHARE_POLICY)
    ]

    if len(baseline_history) < MIN_HISTORY_SAMPLES:
        return standard

    baseline_count = median(report_count(row) for row in baseline_history)

    if current_count < max(3, 2 * baseline_count):
        return standard

    candidate = detect_anomaly(
        metric,
        current,
        baseline_history,
        policy_override=TECHNICAL_SIGNAL_POLICY,
    )

    if candidate.anomaly is not None and candidate.anomaly.direction == "INCREASE":
        return candidate

    return standard
