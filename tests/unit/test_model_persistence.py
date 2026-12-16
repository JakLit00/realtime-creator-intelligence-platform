from copy import deepcopy
from unittest.mock import Mock

import numpy as np
import pytest

from src.nlp.labels import INTENT_LABELS
from src.nlp.model_persistence import (
    EMBEDDING_DIMENSION,
    restore_head,
    serialize_head,
)
from src.nlp.semantic_classifier import create_semantic_classifier


@pytest.fixture
def encoder() -> Mock:
    model = Mock()

    def encode(texts, **kwargs):
        embeddings = np.zeros(
            (len(texts), EMBEDDING_DIMENSION),
            dtype=np.float32,
        )

        for index, text in enumerate(texts):
            embeddings[index, int(text)] = 1.0

        return embeddings

    model.encode.side_effect = encode

    return model


@pytest.fixture
def trained_head(encoder: Mock) -> dict:
    model = create_semantic_classifier(encoder)

    model.fit(
        [str(i) for i in range(len(INTENT_LABELS))],
        list(INTENT_LABELS),
    )

    return serialize_head(model)


def test_restored_prediction_parity(
    encoder: Mock,
) -> None:
    texts = [str(i) for i in range(len(INTENT_LABELS))]

    original = create_semantic_classifier(encoder)
    original.fit(texts, list(INTENT_LABELS))

    restored = restore_head(
        encoder,
        serialize_head(original),
        INTENT_LABELS,
    )

    np.testing.assert_array_equal(
        original.predict(texts),
        restored.predict(texts),
    )

    np.testing.assert_allclose(
        original.predict_proba(texts),
        restored.predict_proba(texts),
        rtol=1e-6,
        atol=1e-8,
    )


@pytest.mark.parametrize(
    "invalid_field",
    [
        "classes",
        "coef_shape",
        "intercept_shape",
        "nan",
        "infinity",
    ],
)
def test_invalid_head_rejected(
    encoder: Mock,
    trained_head: dict,
    invalid_field: str,
) -> None:
    data = deepcopy(trained_head)

    if invalid_field == "classes":
        data["classes"][0] = "INVALID"

    elif invalid_field == "coef_shape":
        data["coef"] = data["coef"][:-1]

    elif invalid_field == "intercept_shape":
        data["intercept"] = data["intercept"][:-1]

    elif invalid_field == "nan":
        data["coef"][0][0] = float("nan")

    elif invalid_field == "infinity":
        data["intercept"][0] = float("inf")

    with pytest.raises(ValueError):
        restore_head(
            encoder,
            data,
            INTENT_LABELS,
        )
