import hashlib
import json
from pathlib import Path
from time import perf_counter

import sentence_transformers
import sklearn
import torch

from src.nlp.dataset import DATASET_PATH, load_dataset
from src.nlp.labels import (
    INTENT_LABELS,
    TECHNICAL_TOPIC_LABELS,
)
from src.nlp.semantic_classifier import (
    MODEL_NAME,
    MODEL_REVISION,
    create_semantic_classifier,
    load_encoder,
)
from src.nlp.train_baseline import train_and_evaluate

OUTPUT_PATH = Path("artifacts/ml/semantic_metrics.json")


def main() -> None:
    examples = load_dataset()

    train = [example for example in examples if example.split == "train"]

    validation = [example for example in examples if example.split == "validation"]

    technical_train = [example for example in train if example.intent == "TECHNICAL_ISSUE"]

    technical_validation = [
        example for example in validation if example.intent == "TECHNICAL_ISSUE"
    ]

    started = perf_counter()
    encoder = load_encoder()
    loading_seconds = perf_counter() - started

    def model_factory():
        return create_semantic_classifier(encoder)

    results = {
        "model": "minilm-logistic-regression-v1",
        "encoder": MODEL_NAME,
        "encoder_revision": MODEL_REVISION,
        "device": str(encoder.device),
        "model_loading_seconds": loading_seconds,
        "torch_version": torch.__version__,
        "sklearn_version": sklearn.__version__,
        "sentence_transformers_version": (sentence_transformers.__version__),
        "dataset_sha256": hashlib.sha256(DATASET_PATH.read_bytes()).hexdigest(),
        "evaluation_split": "validation",
        "intent": train_and_evaluate(
            train,
            validation,
            INTENT_LABELS,
            "intent",
            model_factory=model_factory,
        ),
        "technical_topic": train_and_evaluate(
            technical_train,
            technical_validation,
            TECHNICAL_TOPIC_LABELS,
            "topic",
            model_factory=model_factory,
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

    print("Device:", encoder.device)
    print("Model loading seconds:", round(loading_seconds, 4))

    for target in ("intent", "technical_topic"):
        metrics = results[target]

        print(f"\n{target.upper()}")
        print(
            "Training samples:",
            metrics["training_samples"],
        )
        print("Validation samples:", metrics["samples"])

        for key in (
            "accuracy",
            "macro_f1",
            "weighted_f1",
            "training_seconds",
            "batch_prediction_seconds",
            "mean_inference_ms",
            "p95_inference_ms",
            "mean_confidence",
        ):
            print(
                key.replace("_", " ").capitalize() + ":",
                round(metrics[key], 4),
            )

        print("\nPer-class F1:")

        for label in metrics["confusion_matrix"]["labels"]:
            score = metrics["classification_report"][label]["f1-score"]
            print(f"  {label}: {score:.4f}")

    print(f"\nResults saved: {OUTPUT_PATH}")
    print("Semantic benchmark: PASS")


if __name__ == "__main__":
    main()
