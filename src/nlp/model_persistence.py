import hashlib
import json
from pathlib import Path
from typing import Any

import numpy as np
import sklearn
from sentence_transformers import SentenceTransformer
from sklearn.pipeline import Pipeline

from src.nlp.dataset import DATASET_PATH, load_dataset
from src.nlp.hybrid_classifier import (
    INTENT_THRESHOLD,
    TOPIC_THRESHOLD,
    HybridClassifier,
)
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

MODEL_PATH = Path("artifacts/ml/classifier.v1.json")
METRICS_PATH = Path("artifacts/ml/final_metrics.json")

EMBEDDING_DIMENSION = 384
MAX_ARTIFACT_BYTES = 256 * 1024


def serialize_head(model: Pipeline) -> dict[str, Any]:
    classifier = model.named_steps["classifier"]

    return {
        "classes": classifier.classes_.tolist(),
        "coef": classifier.coef_.tolist(),
        "intercept": classifier.intercept_.tolist(),
    }


def restore_head(
    encoder: SentenceTransformer,
    data: dict[str, Any],
    expected_labels: tuple[str, ...],
) -> Pipeline:
    classes = data["classes"]

    if classes != sorted(expected_labels):
        raise ValueError("Invalid classifier labels.")

    coef = np.asarray(data["coef"], dtype=np.float64)
    intercept = np.asarray(
        data["intercept"],
        dtype=np.float64,
    )

    if coef.shape != (
        len(classes),
        EMBEDDING_DIMENSION,
    ):
        raise ValueError("Invalid coefficient shape.")

    if intercept.shape != (len(classes),):
        raise ValueError("Invalid intercept shape.")

    if not np.isfinite(coef).all() or not np.isfinite(intercept).all():
        raise ValueError("Invalid classifier parameters.")

    model = create_semantic_classifier(encoder)

    classifier = model.named_steps["classifier"]

    classifier.classes_ = np.asarray(classes)
    classifier.coef_ = coef
    classifier.intercept_ = intercept
    classifier.n_features_in_ = EMBEDDING_DIMENSION

    return model


def load_classifier(
    encoder: SentenceTransformer,
    path: Path = MODEL_PATH,
) -> HybridClassifier:
    if path.stat().st_size > MAX_ARTIFACT_BYTES:
        raise ValueError("Model artifact too large.")

    artifact = json.loads(path.read_text(encoding="utf-8"))

    if (
        type(artifact["schema_version"]) is not int
        or artifact["schema_version"] != 1
        or artifact["encoder"] != MODEL_NAME
        or artifact["encoder_revision"] != MODEL_REVISION
        or artifact["sklearn_version"] != sklearn.__version__
        or artifact["intent_threshold"] != INTENT_THRESHOLD
        or artifact["topic_threshold"] != TOPIC_THRESHOLD
    ):
        raise ValueError("Incompatible model artifact.")

    return HybridClassifier(
        restore_head(
            encoder,
            artifact["intent"],
            INTENT_LABELS,
        ),
        restore_head(
            encoder,
            artifact["technical_topic"],
            TECHNICAL_TOPIC_LABELS,
        ),
    )


def main() -> None:
    dataset_hash = hashlib.sha256(DATASET_PATH.read_bytes()).hexdigest()

    metrics = json.loads(METRICS_PATH.read_text(encoding="utf-8"))

    if (
        metrics["dataset_sha256"] != dataset_hash
        or metrics["encoder_revision"] != MODEL_REVISION
        or metrics["intent_threshold"] != INTENT_THRESHOLD
        or metrics["topic_threshold"] != TOPIC_THRESHOLD
    ):
        raise ValueError("Training configuration differs from final evaluation.")

    examples = load_dataset()

    train = [e for e in examples if e.split == "train"]
    validation = [e for e in examples if e.split == "validation"]

    technical_train = [e for e in train if e.intent == "TECHNICAL_ISSUE"]

    encoder = load_encoder()

    intent_model = create_semantic_classifier(encoder)
    topic_model = create_semantic_classifier(encoder)

    intent_model.fit(
        [e.text for e in train],
        [e.intent for e in train],
    )

    topic_model.fit(
        [e.text for e in technical_train],
        [e.topic for e in technical_train],
    )

    artifact = {
        "schema_version": 1,
        "model_version": "minilm-hybrid-v1",
        "encoder": MODEL_NAME,
        "encoder_revision": MODEL_REVISION,
        "sklearn_version": sklearn.__version__,
        "dataset_sha256": dataset_hash,
        "intent_threshold": INTENT_THRESHOLD,
        "topic_threshold": TOPIC_THRESHOLD,
        "intent": serialize_head(intent_model),
        "technical_topic": serialize_head(topic_model),
    }

    MODEL_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    temporary_path = MODEL_PATH.with_suffix(".tmp")

    temporary_path.write_text(
        json.dumps(artifact, allow_nan=False),
        encoding="utf-8",
    )

    loaded = json.loads(temporary_path.read_text(encoding="utf-8"))

    restored_intent = restore_head(
        encoder,
        loaded["intent"],
        INTENT_LABELS,
    )

    restored_topic = restore_head(
        encoder,
        loaded["technical_topic"],
        TECHNICAL_TOPIC_LABELS,
    )

    validation_texts = [e.text for e in validation]

    technical_texts = [e.text for e in validation if e.intent == "TECHNICAL_ISSUE"]

    for name, original, restored, texts in (
        (
            "Intent",
            intent_model,
            restored_intent,
            validation_texts,
        ),
        (
            "Technical topic",
            topic_model,
            restored_topic,
            technical_texts,
        ),
    ):
        before = original.predict_proba(texts)
        after = restored.predict_proba(texts)

        np.testing.assert_allclose(
            before,
            after,
            rtol=1e-6,
            atol=1e-8,
        )

        np.testing.assert_array_equal(
            original.predict(texts),
            restored.predict(texts),
        )

        print(f"{name} prediction parity: PASS")

    load_classifier(encoder, temporary_path)

    temporary_path.replace(MODEL_PATH)

    print("Model artifact:", MODEL_PATH)
    print("Artifact bytes:", MODEL_PATH.stat().st_size)
    print("SHA256:", hashlib.sha256(MODEL_PATH.read_bytes()).hexdigest())
    print("Model persistence: PASS")


if __name__ == "__main__":
    main()
