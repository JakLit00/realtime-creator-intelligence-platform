from dataclasses import replace

from sklearn.pipeline import Pipeline

from src.ingestion.events import Classification
from src.nlp.labels import UNCLASSIFIED
from src.nlp.normalization import NormalizedMessage

INTENT_THRESHOLD = 0.30
TOPIC_THRESHOLD = 0.35

MODEL_VERSION = "minilm-hybrid-v1"
EMOTE_MODEL_VERSION = "7tv-emote-rule-v1"


class HybridClassifier:
    def __init__(
        self,
        intent_model: Pipeline,
        topic_model: Pipeline,
    ) -> None:
        self._intent_model = intent_model
        self._topic_model = topic_model

    @staticmethod
    def _predict_batch(
        model: Pipeline,
        texts: list[str],
    ) -> list[tuple[str, float]]:
        if not texts:
            return []

        probabilities = model.predict_proba(texts)

        return [
            (
                str(model.classes_[int(row.argmax())]),
                float(row.max()),
            )
            for row in probabilities
        ]

    @staticmethod
    def _classify_emotes(
        message: NormalizedMessage,
    ) -> Classification:
        if (
            message.resolved_emote_count > 0
            and message.ignored_emote_count == 0
            and all(item.usable and item.reaction != "SARCASM" for item in message.emote_semantics)
        ):
            return Classification(
                intent="REACTION",
                topic=None,
                confidence=min(item.confidence for item in message.emote_semantics),
                model_version=EMOTE_MODEL_VERSION,
            )

        return Classification(
            intent=UNCLASSIFIED,
            topic=None,
            confidence=None,
            model_version=None,
        )

    def classify_batch(
        self,
        messages: list[NormalizedMessage],
    ) -> list[Classification]:
        results = [self._classify_emotes(message) for message in messages]

        text_indices = [index for index, message in enumerate(messages) if message.text]

        intent_predictions = self._predict_batch(
            self._intent_model,
            [messages[i].text for i in text_indices],
        )

        technical_indices = []

        for index, (intent, confidence) in zip(
            text_indices,
            intent_predictions,
            strict=True,
        ):
            if confidence < INTENT_THRESHOLD:
                intent = UNCLASSIFIED

            results[index] = Classification(
                intent=intent,
                topic=None,
                confidence=confidence,
                model_version=MODEL_VERSION,
            )

            if intent == "TECHNICAL_ISSUE":
                technical_indices.append(index)

        topic_predictions = self._predict_batch(
            self._topic_model,
            [messages[i].text for i in technical_indices],
        )

        for index, (topic, confidence) in zip(
            technical_indices,
            topic_predictions,
            strict=True,
        ):
            if confidence >= TOPIC_THRESHOLD:
                results[index] = replace(
                    results[index],
                    topic=topic,
                )

        return results

    def classify(
        self,
        message: NormalizedMessage,
    ) -> Classification:
        return self.classify_batch([message])[0]
