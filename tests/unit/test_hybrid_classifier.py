from unittest.mock import Mock

import numpy as np
import pytest

from src.nlp.emote_semantics import EmoteSemantics
from src.nlp.hybrid_classifier import HybridClassifier
from src.nlp.labels import (
    INTENT_LABELS,
    TECHNICAL_TOPIC_LABELS,
)
from src.nlp.normalization import NormalizedMessage

POSITIVE = EmoteSemantics(
    reaction="APPROVAL",
    sentiment="POSITIVE",
    confidence=0.95,
    context_dependent=False,
)


def mock_model(
    labels: tuple[str, ...],
    label: str,
    confidence: float,
) -> Mock:
    model = Mock()
    model.classes_ = np.array(labels)

    probabilities = np.full(
        len(labels),
        (1 - confidence) / (len(labels) - 1),
    )

    probabilities[labels.index(label)] = confidence

    model.predict_proba.return_value = np.array([probabilities])

    return model


def test_emote_only_reaction() -> None:
    intent_model = Mock()
    classifier = HybridClassifier(
        intent_model,
        Mock(),
    )

    result = classifier.classify(NormalizedMessage("", (POSITIVE,), 1, 0))

    assert result.intent == "REACTION"
    assert result.confidence == 1.0

    intent_model.predict_proba.assert_not_called()


@pytest.mark.parametrize(
    ("message", "expected_intent", "expected_confidence"),
    [
        (NormalizedMessage("", (), 0, 0), "UNCLASSIFIED", None),
        (NormalizedMessage("", (), 1, 1), "REACTION", 1.0),
        (NormalizedMessage("", (POSITIVE,), 2, 1), "REACTION", 1.0),
    ],
)
def test_emote_evidence(
    message: NormalizedMessage,
    expected_intent: str,
    expected_confidence: float | None,
) -> None:
    classifier = HybridClassifier(Mock(), Mock())

    result = classifier.classify(message)

    assert result.intent == expected_intent
    assert result.confidence == expected_confidence


def test_text_priority() -> None:
    intent_model = mock_model(
        INTENT_LABELS,
        "CONTENT_REQUEST",
        0.80,
    )

    classifier = HybridClassifier(
        intent_model,
        Mock(),
    )

    result = classifier.classify(
        NormalizedMessage(
            "Play another game",
            (POSITIVE,),
            1,
            0,
        )
    )

    assert result.intent == "CONTENT_REQUEST"
    assert result.topic is None


def test_low_confidence() -> None:
    classifier = HybridClassifier(
        mock_model(INTENT_LABELS, "OTHER", 0.29),
        Mock(),
    )

    result = classifier.classify(
        NormalizedMessage(
            "Example",
            (),
            0,
            0,
        )
    )

    assert result.intent == "UNCLASSIFIED"
    assert result.confidence == pytest.approx(0.29)


@pytest.mark.parametrize(
    ("confidence", "expected_topic"),
    [
        (0.34, None),
        (0.35, "AUDIO"),
        (0.80, "AUDIO"),
    ],
)
def test_technical_topic_threshold(
    confidence: float,
    expected_topic: str | None,
) -> None:
    classifier = HybridClassifier(
        mock_model(
            INTENT_LABELS,
            "TECHNICAL_ISSUE",
            0.80,
        ),
        mock_model(
            TECHNICAL_TOPIC_LABELS,
            "AUDIO",
            confidence,
        ),
    )

    result = classifier.classify(
        NormalizedMessage(
            "Your mic is muted",
            (),
            0,
            0,
        )
    )

    assert result.intent == "TECHNICAL_ISSUE"
    assert result.topic == expected_topic


def test_intent_threshold_boundary() -> None:
    topic_model = Mock()

    classifier = HybridClassifier(
        mock_model(
            INTENT_LABELS,
            "QUESTION",
            0.30,
        ),
        topic_model,
    )

    result = classifier.classify(
        NormalizedMessage(
            "What game?",
            (),
            0,
            0,
        )
    )

    assert result.intent == "QUESTION"
    topic_model.predict_proba.assert_not_called()


def test_empty_batch() -> None:
    intent_model = Mock()
    topic_model = Mock()

    classifier = HybridClassifier(
        intent_model,
        topic_model,
    )

    assert classifier.classify_batch([]) == []

    intent_model.predict_proba.assert_not_called()
    topic_model.predict_proba.assert_not_called()


def test_emote_only_batch() -> None:
    intent_model = Mock()
    topic_model = Mock()

    classifier = HybridClassifier(
        intent_model,
        topic_model,
    )

    results = classifier.classify_batch(
        [
            NormalizedMessage("", (POSITIVE,), 1, 0),
            NormalizedMessage("", (), 1, 1),
        ]
    )

    assert [r.intent for r in results] == [
        "REACTION",
        "REACTION",
    ]

    intent_model.predict_proba.assert_not_called()
    topic_model.predict_proba.assert_not_called()


def test_mixed_batch_order() -> None:
    intent_model = Mock()
    intent_model.classes_ = np.array(INTENT_LABELS)

    probabilities = np.full(
        (2, len(INTENT_LABELS)),
        0.2 / (len(INTENT_LABELS) - 1),
    )

    probabilities[0, INTENT_LABELS.index("QUESTION")] = 0.8

    probabilities[1, INTENT_LABELS.index("TECHNICAL_ISSUE")] = 0.8

    intent_model.predict_proba.return_value = probabilities

    topic_model = mock_model(
        TECHNICAL_TOPIC_LABELS,
        "AUDIO",
        0.9,
    )

    classifier = HybridClassifier(
        intent_model,
        topic_model,
    )

    results = classifier.classify_batch(
        [
            NormalizedMessage("What game?", (), 0, 0),
            NormalizedMessage("", (POSITIVE,), 1, 0),
            NormalizedMessage("No sound", (), 0, 0),
            NormalizedMessage("", (), 1, 1),
        ]
    )

    assert [r.intent for r in results] == [
        "QUESTION",
        "REACTION",
        "TECHNICAL_ISSUE",
        "REACTION",
    ]

    assert results[2].topic == "AUDIO"

    intent_model.predict_proba.assert_called_once_with(["What game?", "No sound"])

    topic_model.predict_proba.assert_called_once_with(["No sound"])
