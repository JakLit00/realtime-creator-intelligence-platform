import argparse
import signal
from datetime import UTC, datetime
from time import sleep
from types import FrameType

from confluent_kafka.admin import AdminClient

from src.common.metrics_http import serve_metrics
from src.ingestion.chat import ChatMessage
from src.ingestion.config import GatewayConfig, load_config
from src.ingestion.dynamic_gateway import run_dynamic_gateway
from src.ingestion.events import build_chat_signal
from src.ingestion.eventsub_client import ModerationNotice
from src.ingestion.metrics import INGESTION_REGISTRY, MODERATION_NOTICES
from src.ingestion.producer import EVENT_TOPICS
from src.ingestion.source_health import GatewayStop, utc_timestamp
from src.nlp.runtime import initialize_nlp


class StartupError(RuntimeError):
    pass


def check_kafka(config: GatewayConfig) -> None:
    admin = AdminClient(
        {
            "bootstrap.servers": config.bootstrap_servers,
        }
    )

    metadata = admin.list_topics(timeout=10)

    expected_topics = set(EVENT_TOPICS.values())

    for topic_name in expected_topics:
        topic = metadata.topics.get(topic_name)

        if topic is None or topic.error is not None or not topic.partitions:
            raise StartupError("Required Kafka topic unavailable.")

        for partition in topic.partitions.values():
            if partition.error is not None or partition.leader < 0:
                raise StartupError("Kafka partition unavailable.")

    print("Kafka topics:", len(expected_topics))
    print("Kafka readiness: PASS")


def check_runtime(config: GatewayConfig) -> None:
    check_kafka(config)

    runtime = initialize_nlp(
        config.channel_ids,
        allow_partial_emotes=not config.channel_ids,
    )

    print("Configured channels:", len(config.channel_ids))
    print("Cached emotes:", len(runtime.cache))
    print("Usable emotes:", runtime.cache.usable_count)

    now = datetime.now(UTC)

    messages = [
        ChatMessage(
            event_id=f"startup-check-{index}",
            channel_id=config.channel_ids[0] if config.channel_ids else "0",
            event_time=utc_timestamp(now),
            text=text,
        )
        for index, text in enumerate(
            [
                "Your mic is muted",
                "Play Minecraft next",
                "What game is this?",
            ]
        )
    ]

    classifications = runtime.classifier(messages)

    for message, classification in zip(
        messages,
        classifications,
        strict=True,
    ):
        build_chat_signal(
            message,
            classification,
            now,
            source="synthetic",
        )

    print("Validated signals:", len(classifications))
    print("NLP readiness: PASS")
    print("Gateway startup check: PASS")


def record_moderation_notice(notice: ModerationNotice) -> None:
    MODERATION_NOTICES.labels(
        event_type=notice.event_type,
    ).inc()


def run_runtime(config: GatewayConfig) -> None:
    stop = GatewayStop()

    def request_shutdown(
        signum: int,
        frame: FrameType | None,
    ) -> None:
        stop.request_planned_shutdown()

    previous_sigint = signal.signal(
        signal.SIGINT,
        request_shutdown,
    )

    previous_sigterm = signal.signal(
        signal.SIGTERM,
        request_shutdown,
    )

    try:
        check_kafka(config)

        if stop.is_set():
            return

        runtime = initialize_nlp(
            config.channel_ids,
            allow_partial_emotes=True,
        )

        print("Dynamic NLP initialization: PASS")

        if stop.is_set():
            return

        with serve_metrics(INGESTION_REGISTRY) as port:
            print(f"Metrics endpoint listening on port {port}")
            print("Dynamic ingestion gateway started.")

            if not stop.is_set():
                run_dynamic_gateway(
                    config,
                    runtime,
                    record_moderation_notice,
                    stop,
                )

        print("Gateway shutdown: PASS")

    finally:
        stop.set()

        signal.signal(signal.SIGINT, previous_sigint)
        signal.signal(signal.SIGTERM, previous_sigterm)


def main() -> int:
    parser = argparse.ArgumentParser()

    mode = parser.add_mutually_exclusive_group(
        required=True,
    )

    mode.add_argument(
        "--check",
        action="store_true",
        help="Validate runtime without consuming Twitch chat.",
    )

    mode.add_argument(
        "--run",
        action="store_true",
        help="Start the dynamic ingestion gateway.",
    )

    parser.add_argument(
        "--dynamic",
        action="store_true",
        help="Validate runtime without predefined channel identifiers.",
    )

    parser.add_argument(
        "--metrics-hold-seconds",
        type=int,
        default=None,
        help="Expose metrics temporarily after the startup check.",
    )

    args = parser.parse_args()

    if args.run and args.dynamic:
        parser.error("--dynamic is only required with --check.")

    if args.metrics_hold_seconds is not None:
        if not args.check:
            parser.error("--metrics-hold-seconds requires --check.")

        if not 0 <= args.metrics_hold_seconds <= 600:
            parser.error("Metrics hold duration must be between 0 and 600 seconds.")

    try:
        config = load_config(
            dynamic=args.dynamic or args.run,
        )

        if args.run:
            run_runtime(config)

        else:
            check_runtime(config)

            if args.metrics_hold_seconds:
                with serve_metrics(INGESTION_REGISTRY) as port:
                    print(f"Metrics endpoint listening on port {port}")
                    print("Metrics endpoint: PASS")
                    sleep(args.metrics_hold_seconds)

    except Exception as error:
        print(f"Gateway execution failed: {type(error).__name__}")
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
