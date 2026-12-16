from typing import Any

EVENT_TOPICS = {
    "chat.signal": "creator.chat.signals.v1",
    "stream.snapshot": "creator.stream.snapshots.v1",
    "source.health": "creator.source.health.v1",
    "dead.letter": "creator.dlq.v1",
}

INPUT_TOPIC_TYPES = {
    topic: event_type for event_type, topic in EVENT_TOPICS.items() if event_type != "dead.letter"
}


def event_partition_key(event: dict[str, Any]) -> str:
    if event["event_type"] == "source.health":
        return event["payload"]["source_session_id"]

    return event["channel_id"] or event["event_id"]
