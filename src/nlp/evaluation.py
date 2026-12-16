from typing import Any

from sklearn.metrics import (
    accuracy_score,
    classification_report,
    confusion_matrix,
    f1_score,
)


def evaluate_predictions(
    expected: list[str],
    predicted: list[str],
    labels: tuple[str, ...],
) -> dict[str, Any]:
    return {
        "samples": len(expected),
        "accuracy": float(accuracy_score(expected, predicted)),
        "macro_f1": float(
            f1_score(
                expected,
                predicted,
                labels=list(labels),
                average="macro",
                zero_division=0,
            )
        ),
        "weighted_f1": float(
            f1_score(
                expected,
                predicted,
                labels=list(labels),
                average="weighted",
                zero_division=0,
            )
        ),
        "classification_report": classification_report(
            expected,
            predicted,
            labels=list(labels),
            output_dict=True,
            zero_division=0,
        ),
        "confusion_matrix": {
            "labels": list(labels),
            "matrix": confusion_matrix(
                expected,
                predicted,
                labels=list(labels),
            ).tolist(),
        },
    }
