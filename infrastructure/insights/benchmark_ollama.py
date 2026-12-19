import argparse
import json
from pathlib import Path
from statistics import mean

from src.insights.llm import (
    MODELS,
    PROMPT_VERSION,
    generate_insight,
)


def anomaly(
    metric: str,
    baseline: float,
    observed: float,
) -> dict:
    return {
        "metric": metric,
        "baseline_value": baseline,
        "observed_value": observed,
        "direction": ("INCREASE" if observed > baseline else "DECREASE"),
        "score": 2.0,
        "sample_size": 100 if metric.endswith("_share") else None,
    }


CASES = {
    "activity_spike": [
        anomaly("message_count", 500, 1400),
    ],
    "content_requests": [
        anomaly("content_request_share", 0.05, 0.25),
    ],
    "negative_feedback": [
        anomaly("negative_feedback_share", 0.05, 0.20),
        anomaly("positive_feedback_share", 0.35, 0.15),
    ],
    "technical_complaints": [
        anomaly("technical_issue_share", 0.01, 0.18),
        anomaly("technical_audio_share", 0.005, 0.12),
    ],
    "audience_drop": [
        anomaly("viewer_avg", 15000, 10000),
    ],
    "positive_engagement": [
        anomaly("reaction_share", 0.20, 0.55),
        anomaly("positive_feedback_share", 0.10, 0.25),
    ],
    "classification_quality": [
        anomaly("unclassified_share", 0.20, 0.65),
    ],
    "mixed_signals": [
        anomaly("message_count", 400, 900),
        anomaly("question_share", 0.05, 0.20),
        anomaly("negative_feedback_share", 0.05, 0.15),
        anomaly("reaction_share", 0.40, 0.12),
    ],
    "technical_reports_decline": [
        anomaly("technical_audio_share", 0.15, 0.02),
    ],
    "chat_activity_drop": [
        anomaly("message_count", 1200, 400),
    ],
    "questions_and_requests": [
        anomaly("question_share", 0.10, 0.30),
        anomaly("content_request_share", 0.05, 0.25),
    ],
    "classification_coverage_improvement": [
        anomaly("unclassified_share", 0.60, 0.20),
    ],
    "mixed_technical_reports": [
        anomaly("technical_audio_share", 0.01, 0.10),
        anomaly("technical_connection_share", 0.15, 0.05),
    ],
}


def main() -> None:
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--model",
        required=True,
        choices=MODELS,
    )

    arguments = parser.parse_args()

    model = arguments.model

    results = []

    print("Model:", model)

    for name, evidence in CASES.items():
        try:
            result = generate_insight(
                model,
                evidence,
            )

            record = {
                "case": name,
                "valid": True,
                **result,
            }

        except Exception as error:
            record = {
                "case": name,
                "valid": False,
                "error": (f"{type(error).__name__}: {error}"),
            }

        results.append(record)

        print(json.dumps(record))

    valid = [record for record in results if record["valid"]]

    warm = [record["elapsed_seconds"] for record in valid if record["model"] == model]

    metrics = {
        "model": model,
        "prompt_version": PROMPT_VERSION,
        "cases": len(results),
        "valid_responses": len(valid),
        "valid_response_rate": len(valid) / len(results),
        "llm_decisions": sum(record["model"] == model for record in valid),
        "rule_decisions": sum(record["model"] == "rules" for record in valid),
        "fallback_decisions": sum(record["model"] == "rules-fallback" for record in valid),
        "mean_warm_seconds": (round(mean(warm), 3) if warm else None),
        "max_warm_seconds": (round(max(warm), 3) if warm else None),
    }

    filename = model.replace(":", "_")

    output = Path(
        f"artifacts/ml/insight_benchmark_{filename}.json",
    )

    output.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    output.write_text(
        json.dumps(
            {
                "metrics": metrics,
                "results": results,
            },
            indent=2,
        ),
        encoding="utf-8",
    )

    print("\nBENCHMARK RESULTS")
    print(json.dumps(metrics, indent=2))
    print("Results saved:", output)


if __name__ == "__main__":
    main()
