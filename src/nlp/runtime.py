import logging
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from threading import Event

from pymongo import MongoClient

from src.nlp.emote_registry import EmoteRegistry
from src.nlp.emote_resolver import EmoteResolver
from src.nlp.gateway_classifier import GatewayClassifier
from src.nlp.model_persistence import load_classifier
from src.nlp.semantic_cache import SemanticCache, load_semantic_cache
from src.nlp.semantic_classifier import load_encoder
from src.nlp.seventv import SevenTVClient

DATABASE = "creator_intelligence"
COLLECTION = "emote_semantics"

MONGO_READER_SECRET = Path("/run/secrets/mongo_reader")

REFRESH_CHECK_INTERVAL = 5.0

logger = logging.getLogger(__name__)


class RuntimeInitializationError(RuntimeError):
    pass


@dataclass(frozen=True)
class NlpRuntime:
    classifier: GatewayClassifier
    registry: EmoteRegistry
    cache: SemanticCache


def load_runtime_cache(
    secret_path: Path = MONGO_READER_SECRET,
) -> SemanticCache:
    try:
        password = secret_path.read_text(encoding="utf-8").strip()

        if not password:
            raise ValueError("Empty database credential.")

        with MongoClient(
            "mongodb://mongodb:27017",
            username="dashboard_reader",
            password=password,
            authSource=DATABASE,
            serverSelectionTimeoutMS=5000,
            connectTimeoutMS=5000,
            timeoutMS=15000,
        ) as client:
            return load_semantic_cache(client[DATABASE][COLLECTION])

    except Exception:
        raise RuntimeInitializationError("Semantic cache initialization failed.") from None


def initialize_nlp(
    channel_ids: tuple[str, ...],
    *,
    allow_partial_emotes: bool = False,
) -> NlpRuntime:
    try:
        cache = load_runtime_cache()

        encoder = load_encoder()
        classifier = load_classifier(encoder)

        registry = EmoteRegistry(
            SevenTVClient(),
            channel_ids,
        )

        refresh = registry.refresh_due()

        if refresh.failed:
            if not allow_partial_emotes:
                raise RuntimeInitializationError("Initial emote registry refresh failed.")

            logger.warning(
                "Initial emote registry refresh failures: %d",
                refresh.failed,
            )

        resolver = EmoteResolver(registry)

        return NlpRuntime(
            classifier=GatewayClassifier(
                resolver,
                cache,
                classifier,
            ),
            registry=registry,
            cache=cache,
        )

    except RuntimeInitializationError:
        raise

    except Exception:
        raise RuntimeInitializationError("NLP runtime initialization failed.") from None


def refresh_registry(
    registry: EmoteRegistry,
    stop: Event,
    *,
    channel_provider: Callable[
        [],
        tuple[str, ...],
    ]
    | None = None,
) -> None:
    try:
        while not stop.wait(REFRESH_CHECK_INTERVAL):
            if channel_provider is not None:
                registry.update_channels(channel_provider())

            result = registry.refresh_due()

            if result.failed:
                logger.warning(
                    "Emote registry refresh failures: %d",
                    result.failed,
                )

    except Exception:
        stop.set()

        raise RuntimeInitializationError("Emote registry worker failed.") from None
