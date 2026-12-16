import hashlib
import json
from collections.abc import Callable
from pathlib import Path
from time import perf_counter
from typing import Any

import sklearn
from sklearn.pipeline import Pipeline

from src.nlp.baseline import create_baseline
from src.nlp.dataset import (
    DATASET_PATH,
    TrainingExample,
    load_dataset,
)
from src.nlp.evaluation import evaluate_predictions
from src.nlp.labels import (
    INTENT_LABELS,
    TECHNICAL_TOPIC_LABELS,
)

OUTPUT_PATH = Path("artifacts/ml/baseline_metrics.json")


def train_and_evaluate(
    train: list[TrainingExample],
    validation: list[TrainingExample],
    labels: tuple[str, ...],
    target: str,
    model_factory: Callable[[], Pipeline] = create_baseline,
) -> dict[str, Any]:
    model = model_factory()

    x_train = [example.text for example in train]
    x_validation = [example.text for example in validation]

    y_train = [getattr(example, target) for example in train]

    y_validation = [getattr(example, target) for example in validation]

    started = perf_counter()

    model.fit(x_train, y_train)

    training_seconds = perf_counter() - started

    started = perf_counter()

    predicted = model.predict(x_validation).tolist()

    prediction_seconds = perf_counter() - started

    probabilities = model.predict_proba(x_validation)

    # Warm up before measuring individual inference.
    model.predict_proba([x_validation[0]])

    latencies = []

    for text in x_validation:
        started = perf_counter()

        model.predict_proba([text])

        latencies.append((perf_counter() - started) * 1000)

    latencies.sort()

    metrics = evaluate_predictions(
        y_validation,
        predicted,
        labels,
    )

    metrics.update(
        {
            "training_samples": len(train),
            "training_seconds": training_seconds,
            "batch_prediction_seconds": prediction_seconds,
            "mean_inference_ms": (sum(latencies) / len(latencies)),
            "p95_inference_ms": latencies[int(0.95 * (len(latencies) - 1))],
            "mean_confidence": float(probabilities.max(axis=1).mean()),
        }
    )

    return metrics


def main() -> None:
    examples = load_dataset()

    train = [example for example in examples if example.split == "train"]

    validation = [example for example in examples if example.split == "validation"]

    technical_train = [example for example in train if example.intent == "TECHNICAL_ISSUE"]

    technical_validation = [
        example for example in validation if example.intent == "TECHNICAL_ISSUE"
    ]

    results = {
        "model": "tfidf-logistic-regression-v1",
        "sklearn_version": sklearn.__version__,
        "dataset_sha256": hashlib.sha256(DATASET_PATH.read_bytes()).hexdigest(),
        "evaluation_split": "validation",
        "intent": train_and_evaluate(
            train,
            validation,
            INTENT_LABELS,
            "intent",
        ),
        "technical_topic": train_and_evaluate(
            technical_train,
            technical_validation,
            TECHNICAL_TOPIC_LABELS,
            "topic",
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
        metrics = results[target]

        print(f"\n{target.upper()}")
        print(
            "Training samples:",
            metrics["training_samples"],
        )
        print("Validation samples:", metrics["samples"])
        print("Accuracy:", round(metrics["accuracy"], 4))
        print("Macro F1:", round(metrics["macro_f1"], 4))
        print("Weighted F1:", round(metrics["weighted_f1"], 4))
        print(
            "Training seconds:",
            round(metrics["training_seconds"], 4),
        )
        print(
            "Mean inference ms:",
            round(metrics["mean_inference_ms"], 4),
        )
        print(
            "P95 inference ms:",
            round(metrics["p95_inference_ms"], 4),
        )
        print(
            "Mean confidence:",
            round(metrics["mean_confidence"], 4),
        )

        print("\nPer-class F1:")

        for label in metrics["confusion_matrix"]["labels"]:
            score = metrics["classification_report"][label]["f1-score"]
            print(f"  {label}: {score:.4f}")

    print(f"\nResults saved: {OUTPUT_PATH}")
    print("Baseline benchmark: PASS")


if __name__ == "__main__":
    main()
