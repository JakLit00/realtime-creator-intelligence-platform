from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CHAT_WINDOW_DURATION = "1 minute"

INTENT_COUNT_COLUMNS = {
    "QUESTION": "question_count",
    "CONTENT_REQUEST": "content_request_count",
    "TECHNICAL_ISSUE": "technical_issue_count",
    "POSITIVE_FEEDBACK": "positive_feedback_count",
    "NEGATIVE_FEEDBACK": "negative_feedback_count",
    "REACTION": "reaction_count",
    "OTHER": "other_count",
    "UNCLASSIFIED": "unclassified_count",
}

TECHNICAL_TOPIC_COUNT_COLUMNS = {
    "AUDIO": "technical_audio_count",
    "VIDEO": "technical_video_count",
    "CONNECTION": "technical_connection_count",
    "OTHER": "technical_other_count",
}


def aggregate_chat_windows(events: DataFrame) -> DataFrame:
    chat = events.filter(F.col("event_type") == "chat.signal")

    intent = F.col("payload.intent")
    topic = F.col("payload.topic")
    farewell = F.col("payload.farewell")

    technical = intent == "TECHNICAL_ISSUE"

    intent_counts = [
        F.count_if(intent == label).alias(column) for label, column in INTENT_COUNT_COLUMNS.items()
    ]

    topic_counts = [
        F.count_if(technical & (topic == label)).alias(column)
        for label, column in TECHNICAL_TOPIC_COUNT_COLUMNS.items()
    ]

    aggregated = chat.groupBy(
        "source",
        "channel_id",
        F.window(
            "event_time",
            CHAT_WINDOW_DURATION,
        ).alias("window"),
    ).agg(
        F.count("*").alias("message_count"),
        *intent_counts,
        *topic_counts,
        F.count_if(technical & topic.isNull()).alias("technical_topic_unclassified_count"),
        F.count_if(farewell).alias("farewell_count"),
        F.count(farewell).alias("farewell_evaluated_count"),
    )

    return (
        aggregated.withColumn(
            "classified_count",
            F.col("message_count") - F.col("unclassified_count"),
        )
        .withColumn(
            "classification_coverage",
            F.col("classified_count") / F.col("message_count"),
        )
        .select(
            "source",
            "channel_id",
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "message_count",
            "classified_count",
            "classification_coverage",
            *INTENT_COUNT_COLUMNS.values(),
            *TECHNICAL_TOPIC_COUNT_COLUMNS.values(),
            "technical_topic_unclassified_count",
            "farewell_count",
            "farewell_evaluated_count",
        )
    )
