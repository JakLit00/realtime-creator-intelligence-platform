from prometheus_client import (
    CollectorRegistry,
    Counter,
    Gauge,
    GCCollector,
    Histogram,
    PlatformCollector,
    ProcessCollector,
)

from src.common.topics import EVENT_TOPICS
from src.nlp.labels import INTENT_LABELS, UNCLASSIFIED

INGESTION_REGISTRY = CollectorRegistry()

ProcessCollector(registry=INGESTION_REGISTRY)
PlatformCollector(registry=INGESTION_REGISTRY)
GCCollector(registry=INGESTION_REGISTRY)

KAFKA_ENQUEUED = Counter(
    "creator_ingestion_kafka_enqueued_total",
    "Events accepted by the Kafka producer queue.",
    ["event_type"],
    registry=INGESTION_REGISTRY,
)

KAFKA_DELIVERIES = Counter(
    "creator_ingestion_kafka_deliveries_total",
    "Kafka delivery callback outcomes.",
    ["event_type", "result"],
    registry=INGESTION_REGISTRY,
)

BACKPRESSURE = Counter(
    "creator_ingestion_backpressure_total",
    "Number of queue backpressure failures.",
    ["stage"],
    registry=INGESTION_REGISTRY,
)

CHAT_RECEIVED = Counter(
    "creator_ingestion_chat_received_total",
    "Chat messages received from the source.",
    registry=INGESTION_REGISTRY,
)

MODERATION_NOTICES = Counter(
    "creator_ingestion_moderation_notices_total",
    "Moderation notices received by the gateway.",
    ["event_type"],
    registry=INGESTION_REGISTRY,
)

CLASSIFICATIONS = Counter(
    "creator_ingestion_classifications_total",
    "Validated NLP classification outcomes.",
    ["intent"],
    registry=INGESTION_REGISTRY,
)

NLP_BATCHES = Counter(
    "creator_ingestion_nlp_batches_total",
    "NLP batch processing outcomes.",
    ["result"],
    registry=INGESTION_REGISTRY,
)

NLP_BATCH_DURATION = Histogram(
    "creator_ingestion_nlp_batch_duration_seconds",
    "NLP classifier batch execution duration.",
    buckets=(
        0.001,
        0.005,
        0.01,
        0.025,
        0.05,
        0.1,
        0.25,
        0.5,
        1.0,
        2.0,
        5.0,
    ),
    registry=INGESTION_REGISTRY,
)

QUEUE_DEPTH = Gauge(
    "creator_ingestion_queue_depth",
    "Approximate number of queued records.",
    ["stage"],
    registry=INGESTION_REGISTRY,
)

QUEUE_CAPACITY = Gauge(
    "creator_ingestion_queue_capacity",
    "Configured maximum queue capacity.",
    ["stage"],
    registry=INGESTION_REGISTRY,
)

VALIDATED_EVENTS = Counter(
    "creator_ingestion_validated_events_total",
    "Events validated by the ingestion coordinator.",
    ["event_type"],
    registry=INGESTION_REGISTRY,
)

SOURCE_HEALTH_TRANSITIONS = Counter(
    "creator_ingestion_source_health_transitions_total",
    "Validated source gap transitions.",
    ["transport", "status", "reason"],
    registry=INGESTION_REGISTRY,
)

WORKER_FAILURES = Counter(
    "creator_ingestion_worker_failures_total",
    "Worker failures classified by stage and reason.",
    ["stage", "reason"],
    registry=INGESTION_REGISTRY,
)

GATEWAY_RUNNING = Gauge(
    "creator_ingestion_gateway_running",
    "Whether the ingestion gateway is running.",
    registry=INGESTION_REGISTRY,
)

for event_type in EVENT_TOPICS:
    KAFKA_ENQUEUED.labels(
        event_type=event_type,
    )

    VALIDATED_EVENTS.labels(
        event_type=event_type,
    )

    for result in ("success", "failure"):
        KAFKA_DELIVERIES.labels(
            event_type=event_type,
            result=result,
        )

for stage in (
    "chat",
    "gateway",
    "producer",
):
    BACKPRESSURE.labels(
        stage=stage,
    )

for stage in ("chat", "gateway"):
    QUEUE_DEPTH.labels(
        stage=stage,
    ).set(0)

    QUEUE_CAPACITY.labels(
        stage=stage,
    ).set(0)

for intent in (
    *INTENT_LABELS,
    UNCLASSIFIED,
):
    CLASSIFICATIONS.labels(
        intent=intent,
    )

for result in ("success", "failure"):
    NLP_BATCHES.labels(
        result=result,
    )

GATEWAY_RUNNING.set(0)
