import json
import random
from collections import defaultdict
from dataclasses import asdict, dataclass
from itertools import product
from pathlib import Path

from infrastructure.insights.benchmark_detector import (
    SCENARIOS,
    SCENARIOS_PER_METRIC,
    Metrics,
    generate_count_case,
    generate_share_case,
)
from src.insights.detector import (
    METRIC_POLICIES,
    MetricPolicy,
    Observation,
    detect_anomaly,
)

CALIBRATION_SEED = 42
HOLDOUT_SEED = 2027

MIN_PRECISION = 0.90
MAX_FALSE_POSITIVE_RATE = 0.03

BASELINE_POLICIES = {
    "MESSAGE_COUNT": MetricPolicy(
        minimum_absolute_change=10.0,
        minimum_relative_change=0.30,
        mad_multiplier=3.5,
    ),
    "VIEWER_AVG": MetricPolicy(
        minimum_absolute_change=10.0,
        minimum_relative_change=0.10,
        mad_multiplier=3.5,
    ),
    "SHARES": MetricPolicy(
        minimum_absolute_change=0.05,
        minimum_relative_change=0.25,
        minimum_sample_size=30,
        mad_multiplier=3.5,
    ),
}

MAD_VALUES = (
    2.0,
    2.5,
    3.0,
    3.5,
)

SEARCH_GRID = {
    "MESSAGE_COUNT": {
        "absolute": (5.0, 10.0, 15.0),
        "relative": (0.10, 0.20, 0.30),
    },
    "VIEWER_AVG": {
        "absolute": (5.0, 10.0, 15.0),
        "relative": (0.05, 0.10, 0.15),
    },
    "SHARES": {
        "absolute": (0.02, 0.03, 0.05),
        "relative": (0.10, 0.20, 0.25),
    },
}


@dataclass(frozen=True)
class CalibrationCase:
    metric: str
    scenario: str
    current: Observation
    history: list[Observation]
    direction: str | None


def generate_cases(
    seed: int,
) -> dict[str, list[CalibrationCase]]:
    rng = random.Random(seed)

    groups = defaultdict(list)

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

            groups[group].append(
                CalibrationCase(
                    metric=metric,
                    scenario=scenario,
                    current=current,
                    history=history,
                    direction=direction,
                ),
            )

    return dict(groups)


def evaluate(
    cases: list[CalibrationCase],
    policy: MetricPolicy,
) -> dict:
    metrics = Metrics()

    by_strength = defaultdict(Metrics)

    for case in cases:
        result = detect_anomaly(
            case.metric,
            case.current,
            case.history,
            policy_override=policy,
        )

        metrics.update(
            case.direction,
            result,
        )

        if case.scenario != "NORMAL":
            by_strength[case.scenario].update(
                case.direction,
                result,
            )

    summary = metrics.summary()

    summary["recall_by_strength"] = {
        strength: values.summary()["recall"] for strength, values in by_strength.items()
    }

    return summary


def satisfies_guardrails(
    result: dict,
) -> bool:
    return (
        result["precision"] >= MIN_PRECISION
        and result["false_positive_rate"] <= MAX_FALSE_POSITIVE_RATE
    )


def candidate_policies(
    group: str,
    baseline_policy: MetricPolicy,
) -> list[MetricPolicy]:
    grid = SEARCH_GRID[group]

    candidates = [
        MetricPolicy(
            minimum_absolute_change=absolute,
            minimum_relative_change=relative,
            minimum_sample_size=(baseline_policy.minimum_sample_size),
            mad_multiplier=mad,
        )
        for absolute, relative, mad in product(
            grid["absolute"],
            grid["relative"],
            MAD_VALUES,
        )
    ]

    return list(
        dict.fromkeys(
            [baseline_policy, *candidates],
        ),
    )


def select_policy(
    group: str,
    cases: list[CalibrationCase],
) -> tuple[MetricPolicy, dict, int]:
    baseline_policy = BASELINE_POLICIES[group]

    candidates = candidate_policies(
        group,
        baseline_policy,
    )

    eligible = []

    for policy in candidates:
        result = evaluate(cases, policy)

        if satisfies_guardrails(result):
            eligible.append(
                (policy, result),
            )

    if not eligible:
        return (
            baseline_policy,
            evaluate(cases, baseline_policy),
            0,
        )

    policy, result = max(
        eligible,
        key=lambda item: (
            item[1]["recall"],
            item[1]["precision"],
            -item[1]["false_positive_rate"],
        ),
    )

    return policy, result, len(eligible)


def evaluate_overall(
    groups: dict[str, list[CalibrationCase]],
    policies: dict[str, MetricPolicy],
) -> dict:
    metrics = Metrics()

    for group, cases in groups.items():
        for case in cases:
            result = detect_anomaly(
                case.metric,
                case.current,
                case.history,
                policy_override=policies[group],
            )

            metrics.update(
                case.direction,
                result,
            )

    return metrics.summary()


def main() -> None:
    calibration = generate_cases(
        CALIBRATION_SEED,
    )

    holdout = generate_cases(
        HOLDOUT_SEED,
    )

    baseline_policies = {}

    selected_policies = {}

    results = {
        "calibration_seed": CALIBRATION_SEED,
        "holdout_seed": HOLDOUT_SEED,
        "minimum_precision": MIN_PRECISION,
        "maximum_false_positive_rate": (MAX_FALSE_POSITIVE_RATE),
        "groups": {},
    }

    for group, cases in sorted(calibration.items()):
        baseline_policy = BASELINE_POLICIES[group]

        selected, calibration_result, eligible_count = select_policy(
            group,
            cases,
        )

        baseline_policies[group] = baseline_policy
        selected_policies[group] = selected

        results["groups"][group] = {
            "baseline_policy": asdict(baseline_policy),
            "selected_policy": asdict(selected),
            "eligible_configurations": eligible_count,
            "calibration": calibration_result,
            "holdout_baseline": evaluate(
                holdout[group],
                baseline_policy,
            ),
            "holdout_selected": evaluate(
                holdout[group],
                selected,
            ),
        }

        print(f"\n{group}")

        print(
            json.dumps(
                results["groups"][group],
                indent=2,
            ),
        )

    results["holdout_overall_baseline"] = evaluate_overall(
        holdout,
        baseline_policies,
    )

    results["holdout_overall_selected"] = evaluate_overall(
        holdout,
        selected_policies,
    )

    print("\nHOLDOUT BASELINE")

    print(
        json.dumps(
            results["holdout_overall_baseline"],
            indent=2,
        ),
    )

    print("\nHOLDOUT SELECTED")

    print(
        json.dumps(
            results["holdout_overall_selected"],
            indent=2,
        ),
    )

    output = Path(
        "artifacts/ml/anomaly_calibration_metrics.json",
    )

    output.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    output.write_text(
        json.dumps(results, indent=2),
        encoding="utf-8",
    )

    print("\nResults saved:", output)

    print("Anomaly detector calibration: COMPLETED")


if __name__ == "__main__":
    main()
