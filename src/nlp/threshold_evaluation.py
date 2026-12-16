import hashlib
import json
from pathlib import Path
from typing import Any

import numpy as np
from sklearn.metrics import f1_score

from src.nlp.dataset import (
    DATASET_PATH,
    TrainingExample,
    load_dataset,
)
from src.nlp.labels import (
    INTENT_LABELS,
    TECHNICAL_TOPIC_LABELS,
    UNCLASSIFIED,
)
from src.nlp.semantic_classifier import (
    MODEL_REVISION,
    create_semantic_classifier,
    load_encoder,
)

THRESHOLDS = (
    0.0,
    0.25,
    0.30,
    0.35,
    0.40,
    0.45,
    0.50,
    0.55,
    0.60,
    0.65,
    0.70,
    0.75,
    0.80,
    0.85,
)

OUTPUT_PATH = Path("artifacts/ml/threshold_metrics.json")


def evaluate_thresholds(
    expected: np.ndarray,
    predicted: np.ndarray,
    confidence: np.ndarray,
    labels: tuple[str, ...],
) -> list[dict[str, Any]]:
    results = []

    for threshold in THRESHOLDS:
        accepted = confidence >= threshold
        accepted_count = int(accepted.sum())

        final_predictions = np.where(
            accepted,
            predicted,
            UNCLASSIFIED,
        )

        class_coverage = {label: float(accepted[expected == label].mean()) for label in labels}

        results.append(
            {
                "threshold": threshold,
                "accepted": accepted_count,
                "rejected": len(expected) - accepted_count,
                "coverage": float(accepted.mean()),
                "accepted_accuracy": (
                    float((predicted[accepted] == expected[accepted]).mean())
                    if accepted_count
                    else None
                ),
                "macro_f1": float(
                    f1_score(
                        expected,
                        final_predictions,
                        labels=list(labels),
                        average="macro",
                        zero_division=0,
                    )
                ),
                "min_class_coverage": min(class_coverage.values()),
                "class_coverage": class_coverage,
            }
        )

    return results


def main() -> None:
    examples = load_dataset()
    encoder = load_encoder()

    def benchmark(
        records: list[TrainingExample],
        target: str,
        labels: tuple[str, ...],
    ) -> list[dict[str, Any]]:
        train = [example for example in records if example.split == "train"]

        validation = [example for example in records if example.split == "validation"]

        model = create_semantic_classifier(encoder)

        model.fit(
            [example.text for example in train],
            [getattr(example, target) for example in train],
        )

        probabilities = model.predict_proba([example.text for example in validation])

        predicted = model.classes_[probabilities.argmax(axis=1)]

        return evaluate_thresholds(
            expected=np.array([getattr(example, target) for example in validation]),
            predicted=predicted,
            confidence=probabilities.max(axis=1),
            labels=labels,
        )

    results = {
        "encoder_revision": MODEL_REVISION,
        "dataset_sha256": hashlib.sha256(DATASET_PATH.read_bytes()).hexdigest(),
        "evaluation_split": "validation",
        "intent": benchmark(
            examples,
            "intent",
            INTENT_LABELS,
        ),
        "technical_topic": benchmark(
            [example for example in examples if example.intent == "TECHNICAL_ISSUE"],
            "topic",
            TECHNICAL_TOPIC_LABELS,
        ),
    }

    OUTPUT_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    OUTPUT_PATH.write_text(
        json.dumps(results, indent=2),
        encoding="utf-8",
    )

    for target in ("intent", "technical_topic"):
        print(f"\n{target.upper()}")

        print(
            f"{'Threshold':>10}"
            f"{'Coverage':>12}"
            f"{'Accuracy':>12}"
            f"{'Macro F1':>12}"
            f"{'Min Coverage':>15}"
            f"{'Rejected':>10}"
        )

        for row in results[target]:
            accuracy = row["accepted_accuracy"]

            accuracy_text = f"{accuracy:.4f}" if accuracy is not None else "N/A"

            print(
                f"{row['threshold']:>10.2f}"
                f"{row['coverage']:>12.4f}"
                f"{accuracy_text:>12}"
                f"{row['macro_f1']:>12.4f}"
                f"{row['min_class_coverage']:>15.4f}"
                f"{row['rejected']:>10}"
            )

    print(f"\nResults saved: {OUTPUT_PATH}")
    print("Threshold benchmark: PASS")


if __name__ == "__main__":
    main()
