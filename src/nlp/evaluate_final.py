import hashlib
import json
from pathlib import Path
from time import perf_counter

from sklearn.metrics import confusion_matrix

from src.nlp.dataset import DATASET_PATH, load_dataset
from src.nlp.emote_resolver import ResolvedEmote, ResolvedMessage
from src.nlp.emote_semantics import UNKNOWN_SEMANTICS, EmoteSemantics
from src.nlp.evaluation import evaluate_predictions
from src.nlp.hybrid_classifier import (
    INTENT_THRESHOLD,
    TOPIC_THRESHOLD,
    HybridClassifier,
)
from src.nlp.labels import (
    INTENT_LABELS,
    TECHNICAL_TOPIC_LABELS,
    UNCLASSIFIED,
)
from src.nlp.normalization import normalize_message
from src.nlp.semantic_cache import SemanticCache
from src.nlp.semantic_classifier import (
    MODEL_REVISION,
    create_semantic_classifier,
    load_encoder,
)

OUTPUT_PATH = Path("artifacts/ml/final_metrics.json")


def evaluate_hybrid_scenarios(
    classifier: HybridClassifier,
) -> dict:
    known = ResolvedEmote("7TV", "known123", "ExamplePositive")
    unknown = ResolvedEmote("7TV", "unknown123", "ExampleUnknown")
    missing = ResolvedEmote("TWITCH", "25", "Kappa")

    semantics = EmoteSemantics(
        reaction="APPROVAL",
        sentiment="POSITIVE",
        confidence=0.95,
        context_dependent=False,
    )

    cache = SemanticCache(
        {
            known.cache_key: semantics,
            unknown.cache_key: UNKNOWN_SEMANTICS,
        }
    )

    scenarios = [
        ("known_emote", (known,), "REACTION"),
        ("repeated_emotes", (known, known), "REACTION"),
        ("unknown_emote", (unknown,), UNCLASSIFIED),
        ("native_cache_miss", (missing,), UNCLASSIFIED),
        ("mixed_emote_evidence", (known, unknown), UNCLASSIFIED),
        ("empty_message", (), UNCLASSIFIED),
        (
            "technical_with_emote",
            ("Your mic is muted ", known),
            "TECHNICAL_ISSUE",
        ),
        (
            "request_with_emote",
            ("Play Minecraft next ", known),
            "CONTENT_REQUEST",
        ),
        (
            "negative_with_emote",
            ("This stream is boring ", known),
            "NEGATIVE_FEEDBACK",
        ),
        (
            "question_with_emote",
            ("What game is this? ", known),
            "QUESTION",
        ),
    ]

    results = []

    for name, parts, expected in scenarios:
        normalized = normalize_message(
            ResolvedMessage(parts=parts),
            cache,
        )

        prediction = classifier.classify(normalized)

        results.append(
            {
                "scenario": name,
                "expected": expected,
                "predicted": prediction.intent,
                "topic": prediction.topic,
                "correct": prediction.intent == expected,
            }
        )

    return {
        "samples": len(results),
        "correct": sum(row["correct"] for row in results),
        "scenarios": results,
    }


def main() -> None:
    examples = load_dataset()

    train = [e for e in examples if e.split == "train"]
    test = [e for e in examples if e.split == "test"]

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

    classifier = HybridClassifier(
        intent_model,
        topic_model,
    )

    empty_cache = SemanticCache({})

    normalized = [
        normalize_message(
            ResolvedMessage(parts=(e.text,)),
            empty_cache,
        )
        for e in test
    ]

    started = perf_counter()

    predictions = [classifier.classify(message) for message in normalized]

    inference_seconds = perf_counter() - started

    expected = [e.intent for e in test]
    predicted = [p.intent for p in predictions]

    intent_metrics = evaluate_predictions(
        expected,
        predicted,
        INTENT_LABELS,
    )

    matrix_labels = [*INTENT_LABELS, UNCLASSIFIED]

    intent_metrics["confusion_matrix"] = {
        "labels": matrix_labels,
        "matrix": confusion_matrix(
            expected,
            predicted,
            labels=matrix_labels,
        ).tolist(),
    }

    accepted = [(e, p) for e, p in zip(test, predictions, strict=True) if p.intent != UNCLASSIFIED]

    intent_metrics["coverage"] = len(accepted) / len(test)

    intent_metrics["accepted_accuracy"] = (
        sum(e.intent == p.intent for e, p in accepted) / len(accepted) if accepted else None
    )

    intent_metrics["class_coverage"] = {
        label: (sum(e.intent == label for e, _ in accepted) / expected.count(label))
        for label in INTENT_LABELS
    }

    technical_pairs = [
        (e, p) for e, p in zip(test, predictions, strict=True) if e.intent == "TECHNICAL_ISSUE"
    ]

    topic_metrics = evaluate_predictions(
        [e.topic for e, _ in technical_pairs],
        [
            p.topic if p.intent == "TECHNICAL_ISSUE" and p.topic else UNCLASSIFIED
            for _, p in technical_pairs
        ],
        TECHNICAL_TOPIC_LABELS,
    )

    joint_accuracy = sum(
        e.intent == p.intent and e.topic == p.topic for e, p in zip(test, predictions, strict=True)
    ) / len(test)

    results = {
        "model": "minilm-hybrid-v1",
        "encoder_revision": MODEL_REVISION,
        "dataset_sha256": hashlib.sha256(DATASET_PATH.read_bytes()).hexdigest(),
        "evaluation_split": "test",
        "intent_threshold": INTENT_THRESHOLD,
        "topic_threshold": TOPIC_THRESHOLD,
        "intent": intent_metrics,
        "technical_topic_end_to_end": topic_metrics,
        "joint_accuracy": joint_accuracy,
        "inference_seconds": inference_seconds,
        "hybrid_scenarios": evaluate_hybrid_scenarios(classifier),
    }

    OUTPUT_PATH.parent.mkdir(
        parents=True,
        exist_ok=True,
    )

    OUTPUT_PATH.write_text(
        json.dumps(results, indent=2),
        encoding="utf-8",
    )

    for target in ("intent", "technical_topic_end_to_end"):
        metrics = results[target]

        print(f"\n{target.upper()}")

        for key in ("samples", "accuracy", "macro_f1"):
            print(f"{key}: {metrics[key]:.4f}")

        for label in INTENT_LABELS if target == "intent" else TECHNICAL_TOPIC_LABELS:
            score = metrics["classification_report"][label]["f1-score"]
            print(f"  {label}: {score:.4f}")

    print("\nCOVERAGE")
    print("Coverage:", intent_metrics["coverage"])
    print("Accepted accuracy:", intent_metrics["accepted_accuracy"])
    print(
        "Min class coverage:",
        min(intent_metrics["class_coverage"].values()),
    )

    print("\nEND-TO-END")
    print("Joint accuracy:", round(joint_accuracy, 4))
    print("Inference seconds:", round(inference_seconds, 4))
    print(
        "Sequential messages/s:",
        round(len(test) / inference_seconds, 2),
    )

    print("\nHYBRID SCENARIOS")

    for row in results["hybrid_scenarios"]["scenarios"]:
        status = "PASS" if row["correct"] else "FAIL"

        print(f"{status}: {row['scenario']} ({row['predicted']})")

    print(f"\nResults saved: {OUTPUT_PATH}")
    print("Final evaluation completed.")


if __name__ == "__main__":
    main()
