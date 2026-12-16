import json
import random
from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from math import ceil
from pathlib import Path
from statistics import mean
from time import perf_counter_ns

from src.insights.detector import (
    DETECTOR_VERSION,
    METRIC_POLICIES,
    DetectionResult,
    Observation,
    detect_anomaly,
)

RANDOM_SEED = 42

SCENARIOS_PER_METRIC = 240

CURRENT_TIME = datetime(
    2026,
    12,
    16,
    12,
    30,
    tzinfo=UTC,
)

SCENARIOS = (
    "NORMAL",
    "NORMAL",
    "NORMAL",
    "NORMAL",
    "NORMAL",
    "WEAK",
    "MODERATE",
    "STRONG",
)

RELATIVE_CHANGES = {
    "WEAK": (0.10, 0.25),
    "MODERATE": (0.30, 0.50),
    "STRONG": (0.60, 0.90),
}

SHARE_CHANGES = {
    "WEAK": (0.02, 0.05),
    "MODERATE": (0.06, 0.10),
    "STRONG": (0.15, 0.25),
}


def ratio(
    numerator: int | float,
    denominator: int | float,
) -> float:
    return numerator / denominator if denominator else 0.0


@dataclass
class Metrics:
    tp: int = 0
    fp: int = 0
    tn: int = 0
    fn: int = 0
    abstained: int = 0
    correct_direction: int = 0

    def update(
        self,
        expected_direction: str | None,
        result: DetectionResult,
    ) -> None:
        expected = expected_direction is not None

        predicted = result.status == "ANOMALY"

        if result.status not in {"NORMAL", "ANOMALY"}:
            self.abstained += 1

        if expected and predicted:
            self.tp += 1

            if result.anomaly is not None and result.anomaly.direction == expected_direction:
                self.correct_direction += 1

        elif expected:
            self.fn += 1

        elif predicted:
            self.fp += 1

        else:
            self.tn += 1

    def summary(self) -> dict:
        total = self.tp + self.fp + self.tn + self.fn

        precision = ratio(
            self.tp,
            self.tp + self.fp,
        )

        recall = ratio(
            self.tp,
            self.tp + self.fn,
        )

        return {
            "samples": total,
            "true_positives": self.tp,
            "false_positives": self.fp,
            "true_negatives": self.tn,
            "false_negatives": self.fn,
            "abstained": self.abstained,
            "precision": round(precision, 4),
            "recall": round(recall, 4),
            "f1": round(
                ratio(
                    2 * precision * recall,
                    precision + recall,
                ),
                4,
            ),
            "false_positive_rate": round(
                ratio(self.fp, self.fp + self.tn),
                4,
            ),
            "evaluation_coverage": round(
                ratio(total - self.abstained, total),
                4,
            ),
            "direction_accuracy": round(
                ratio(self.correct_direction, self.tp),
                4,
            ),
        }


def generate_count_case(
    rng: random.Random,
    metric: str,
    scenario: str,
) -> tuple[Observation, list[Observation], str | None]:
    candidates = (
        (25, 80, 300, 1200, 3000) if metric == "message_count" else (50, 250, 1000, 10000, 50000)
    )

    baseline = rng.choice(candidates)

    noise = rng.uniform(0.03, 0.15)

    def simulate(
        level: float,
    ) -> float:
        value = rng.gauss(
            level,
            max(1.0, level * noise),
        )

        return float(max(1, round(value)))

    history = []

    for minute in range(1, 31):
        if rng.random() < 0.10:
            continue

        level = float(baseline)

        if rng.random() < 0.05:
            level *= rng.uniform(1.5, 3.0)

        history.append(
            Observation(
                CURRENT_TIME - timedelta(minutes=minute),
                simulate(level),
            ),
        )

    direction = None

    observed_level = float(baseline)

    if scenario != "NORMAL":
        change = rng.uniform(
            *RELATIVE_CHANGES[scenario],
        )

        sign = rng.choice((-1, 1))

        observed_level *= 1 + sign * change

        direction = "INCREASE" if sign > 0 else "DECREASE"

    current = Observation(
        CURRENT_TIME,
        simulate(observed_level),
    )

    return current, history, direction


def generate_share_case(
    rng: random.Random,
    scenario: str,
) -> tuple[Observation, list[Observation], str | None]:
    baseline_probability = rng.choice(
        (0.02, 0.05, 0.10, 0.20, 0.35, 0.50),
    )

    typical_sample_size = rng.choice(
        (20, 40, 100, 300, 1000),
    )

    def simulate(
        probability: float,
        window_start: datetime,
    ) -> Observation:
        sample_size = max(
            1,
            round(
                typical_sample_size * rng.uniform(0.8, 1.2),
            ),
        )

        noisy_probability = min(
            1.0,
            max(
                0.0,
                rng.gauss(probability, 0.01),
            ),
        )

        count = rng.binomialvariate(
            sample_size,
            noisy_probability,
        )

        return Observation(
            window_start=window_start,
            value=count / sample_size,
            sample_size=sample_size,
        )

    history = []

    for minute in range(1, 31):
        if rng.random() < 0.10:
            continue

        probability = baseline_probability

        if rng.random() < 0.05:
            probability = min(
                1.0,
                probability + rng.uniform(0.10, 0.25),
            )

        history.append(
            simulate(
                probability,
                CURRENT_TIME - timedelta(minutes=minute),
            ),
        )

    direction = None

    observed_probability = baseline_probability

    if scenario != "NORMAL":
        change = rng.uniform(
            *SHARE_CHANGES[scenario],
        )

        sign = rng.choice((-1, 1))

        if observed_probability + sign * change < 0:
            sign = 1

        if observed_probability + sign * change > 1:
            sign = -1

        observed_probability += sign * change

        direction = "INCREASE" if sign > 0 else "DECREASE"

    current = simulate(
        observed_probability,
        CURRENT_TIME,
    )

    return current, history, direction


def main() -> None:
    rng = random.Random(RANDOM_SEED)

    overall = Metrics()

    by_metric = defaultdict(Metrics)

    by_group = defaultdict(Metrics)

    by_strength = defaultdict(Metrics)

    inference_times_ms = []

    for metric in sorted(METRIC_POLICIES):
        group = "SHARES" if metric.endswith("_share") else metric.upper()

        for index in range(SCENARIOS_PER_METRIC):
            scenario = SCENARIOS[index % len(SCENARIOS)]

            if metric.endswith("_share"):
                current, history, direction = generate_share_case(
                    rng,
                    scenario,
                )

            else:
                current, history, direction = generate_count_case(
                    rng,
                    metric,
                    scenario,
                )

            started = perf_counter_ns()

            result = detect_anomaly(
                metric,
                current,
                history,
            )

            inference_times_ms.append(
                (perf_counter_ns() - started) / 1_000_000,
            )

            overall.update(direction, result)
            by_metric[metric].update(direction, result)
            by_group[group].update(direction, result)

            if scenario != "NORMAL":
                by_strength[scenario].update(direction, result)

    sorted_times = sorted(inference_times_ms)

    p95_index = ceil(0.95 * len(sorted_times)) - 1

    results = {
        "detector_version": DETECTOR_VERSION,
        "random_seed": RANDOM_SEED,
        "scenarios_per_metric": SCENARIOS_PER_METRIC,
        "overall": overall.summary(),
        "by_group": {group: metrics.summary() for group, metrics in sorted(by_group.items())},
        "by_metric": {metric: metrics.summary() for metric, metrics in sorted(by_metric.items())},
        "recall_by_strength": {
            strength: {
                "samples": metrics.tp + metrics.fn,
                "recall": metrics.summary()["recall"],
                "abstained": metrics.abstained,
            }
            for strength, metrics in by_strength.items()
        },
        "performance": {
            "mean_inference_ms": round(
                mean(inference_times_ms),
                6,
            ),
            "p95_inference_ms": round(
                sorted_times[p95_index],
                6,
            ),
            "evaluations_per_second": round(
                1000 / mean(inference_times_ms),
                2,
            ),
        },
    }

    output_path = Path(
        "artifacts/ml/anomaly_detector_metrics.json",
    )

    output_path.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    output_path.write_text(
        json.dumps(results, indent=2),
        encoding="utf-8",
    )

    print("\nOVERALL")
    print(json.dumps(results["overall"], indent=2))

    print("\nBY METRIC GROUP")
    print(json.dumps(results["by_group"], indent=2))

    print("\nRECALL BY ANOMALY STRENGTH")
    print(json.dumps(results["recall_by_strength"], indent=2))

    print("\nPERFORMANCE")
    print(json.dumps(results["performance"], indent=2))

    print("\nResults saved:", output_path)
    print("Anomaly detector benchmark: COMPLETED")


if __name__ == "__main__":
    main()
