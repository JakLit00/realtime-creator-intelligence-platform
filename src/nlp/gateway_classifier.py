from src.ingestion.chat import ChatMessage
from src.ingestion.events import Classification
from src.nlp.emote_resolver import EmoteResolver
from src.nlp.hybrid_classifier import HybridClassifier
from src.nlp.normalization import normalize_message
from src.nlp.semantic_cache import SemanticCache


class GatewayClassifier:
    def __init__(
        self,
        resolver: EmoteResolver,
        cache: SemanticCache,
        classifier: HybridClassifier,
    ) -> None:
        self._resolver = resolver
        self._cache = cache
        self._classifier = classifier

    def __call__(self, messages: list[ChatMessage]) -> list[Classification]:
        normalized = [
            normalize_message(self._resolver.resolve(message), self._cache) for message in messages
        ]
        return self._classifier.classify_batch(normalized)
