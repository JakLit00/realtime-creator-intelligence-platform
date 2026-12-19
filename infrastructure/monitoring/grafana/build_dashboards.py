import argparse
import json
from pathlib import Path
from typing import Any
from urllib.parse import urlencode
from urllib.request import ProxyHandler, build_opener

OUTPUT_DIR = Path(__file__).resolve().parent / "dashboards"

DATASOURCE = {
    "type": "prometheus",
    "uid": "creator-prometheus",
}

TOPICS = 'topic=~"creator[.](chat[.]signals|stream[.]snapshots|source[.]health|dlq)[.]v1"'

QUEUE_FILTER = "and on(source) (creator_ai_queue_metrics_available == 1)"


def stat(
    title: str,
    expression: str,
    *,
    unit: str = "short",
    status: bool = False,
    healthy_minimum: int | None = None,
    error_threshold: int | None = None,
    description: str = "",
) -> dict[str, Any]:
    steps = [{"color": "blue", "value": None}]
    mappings = []

    if status:
        steps = [
            {"color": "red", "value": None},
            {"color": "green", "value": 1},
        ]

        mappings = [
            {
                "type": "value",
                "options": {
                    "0": {"text": "OFFLINE", "color": "red"},
                    "1": {"text": "ONLINE", "color": "green"},
                },
            }
        ]

    elif healthy_minimum is not None:
        steps = [
            {"color": "orange", "value": None},
            {"color": "green", "value": healthy_minimum},
        ]

    elif error_threshold is not None:
        steps = [
            {"color": "green", "value": None},
            {"color": "red", "value": error_threshold},
        ]

    return {
        "type": "stat",
        "title": title,
        "description": description,
        "datasource": DATASOURCE,
        "gridPos": {"w": 6, "h": 4},
        "targets": [
            {
                "refId": "A",
                "datasource": DATASOURCE,
                "expr": expression,
                "instant": True,
                "range": False,
            }
        ],
        "fieldConfig": {
            "defaults": {
                "unit": unit,
                "decimals": 0,
                "noValue": "N/A",
                "color": {"mode": "thresholds"},
                "mappings": mappings,
                "thresholds": {
                    "mode": "absolute",
                    "steps": steps,
                },
            },
            "overrides": [],
        },
        "options": {
            "reduceOptions": {
                "calcs": ["lastNotNull"],
                "fields": "",
                "values": False,
            },
            "colorMode": "value",
            "graphMode": "none",
            "textMode": "value",
            "justifyMode": "center",
            "wideLayout": True,
        },
    }


def chart(
    title: str,
    expressions: list[tuple[str, str]],
    *,
    unit: str = "short",
    description: str = "",
    width: int = 12,
) -> dict[str, Any]:
    return {
        "type": "timeseries",
        "title": title,
        "description": description,
        "datasource": DATASOURCE,
        "gridPos": {"w": width, "h": 8},
        "targets": [
            {
                "refId": chr(ord("A") + index),
                "datasource": DATASOURCE,
                "expr": expression,
                "legendFormat": legend,
                "instant": False,
                "range": True,
            }
            for index, (expression, legend) in enumerate(expressions)
        ],
        "fieldConfig": {
            "defaults": {
                "unit": unit,
                "noValue": "N/A",
                "color": {"mode": "palette-classic"},
                "custom": {
                    "drawStyle": "line",
                    "lineWidth": 2,
                    "fillOpacity": 15,
                    "showPoints": "never",
                    "spanNulls": False,
                    "scaleDistribution": {"type": "linear"},
                },
            },
            "overrides": [],
        },
        "options": {
            "legend": {
                "displayMode": "list",
                "placement": "bottom",
                "calcs": [],
                "showLegend": True,
            },
            "tooltip": {
                "mode": "multi",
                "sort": "desc",
            },
        },
    }


def rate(
    metric: str,
    labels: str = "",
    group: str = "",
) -> str:
    selector = f"{{{labels}}}" if labels else ""

    expression = f"sum(rate({metric}{selector}[5m]))"

    if group:
        expression += f" by ({group})"

    return expression


def p95(metric: str) -> str:
    return f"histogram_quantile(0.95, sum by (le) (rate({metric}_bucket[5m])))"


def available_queue(metric: str) -> str:
    return f"{metric} {QUEUE_FILTER}"


def build_dashboard(
    uid: str,
    title: str,
    panels: list[dict[str, Any]],
) -> dict[str, Any]:
    x = 0
    y = 0
    row_height = 0

    for index, panel in enumerate(panels, start=1):
        position = panel["gridPos"]

        width = position["w"]
        height = position["h"]

        if x + width > 24:
            x = 0
            y += row_height
            row_height = 0

        position.update({"x": x, "y": y})
        panel["id"] = index

        x += width
        row_height = max(row_height, height)

    return {
        "id": None,
        "uid": uid,
        "title": title,
        "schemaVersion": 41,
        "version": 1,
        "tags": ["creator-intelligence"],
        "editable": False,
        "timezone": "utc",
        "time": {
            "from": "now-1h",
            "to": "now",
        },
        "refresh": "15s",
        "templating": {"list": []},
        "annotations": {"list": []},
        "links": [
            {
                "title": "Project dashboards",
                "type": "dashboards",
                "tags": ["creator-intelligence"],
                "asDropdown": True,
                "keepTime": True,
                "includeVars": False,
            }
        ],
        "panels": panels,
    }


def build_dashboards() -> list[dict[str, Any]]:
    overview = build_dashboard(
        "creator-overview",
        "01 - System Overview",
        [
            stat("Kafka brokers", "kafka_brokers", healthy_minimum=1),
            stat("MongoDB", "mongodb_up", status=True),
            stat("Prometheus", 'up{job="prometheus"}', status=True),
            stat("Grafana", 'up{job="grafana"}', status=True),
            stat("Ingestion endpoint", 'up{job="ingestion"}', status=True),
            stat("Spark endpoint", 'up{job="streaming"}', status=True),
            stat("AI endpoint", 'up{job="ai-worker"}', status=True),
            stat("Ollama", "creator_ai_ollama_available", status=True),
            stat(
                "Active Spark queries",
                "sum(creator_streaming_query_active)",
                healthy_minimum=4,
            ),
            stat(
                "Active AI workers",
                "sum(creator_ai_worker_running)",
                healthy_minimum=2,
            ),
            stat(
                "Pending insights",
                ("sum(" + available_queue('creator_ai_queue_items{status="PENDING"}') + ")"),
            ),
            stat(
                "GPU memory usage",
                "creator_ai_gpu_memory_used_bytes / creator_ai_gpu_memory_total_bytes",
                unit="percentunit",
            ),
            chart(
                "Service availability",
                [("up", "{{job}}")],
            ),
            chart(
                "Chat and Kafka throughput",
                [
                    (
                        rate("creator_ingestion_chat_received_total"),
                        "Chat received",
                    ),
                    (
                        rate(
                            "creator_ingestion_kafka_deliveries_total",
                            'result="success"',
                        ),
                        "Kafka delivered",
                    ),
                ],
                unit="ops",
            ),
            chart(
                "Spark processing rate by query",
                [
                    (
                        "creator_streaming_processed_rows_per_second",
                        "{{query}}",
                    )
                ],
                unit="ops",
                description="Queries overlap. Rates must not be added together.",
            ),
            chart(
                "GPU utilization",
                [("creator_ai_gpu_utilization_ratio", "GPU")],
                unit="percentunit",
            ),
        ],
    )

    kafka = build_dashboard(
        "creator-kafka",
        "02 - Kafka",
        [
            stat("Brokers", "kafka_brokers", healthy_minimum=1),
            stat("Topics", f"count(kafka_topic_partitions{{{TOPICS}}})"),
            stat("Partitions", f"sum(kafka_topic_partitions{{{TOPICS}}})"),
            stat(
                "Under-replicated partitions",
                f"sum(kafka_topic_partition_under_replicated_partition{{{TOPICS}}})",
                error_threshold=1,
            ),
            chart(
                "Offset growth by topic",
                [
                    (
                        "sum by (topic) (clamp_min(deriv("
                        f"kafka_topic_partition_current_offset{{{TOPICS}}}[5m]"
                        "), 0))",
                        "{{topic}}",
                    )
                ],
                unit="ops",
                description="Estimated offset growth per second, not exact message count.",
            ),
            chart(
                "Retained offset span",
                [
                    (
                        "sum by (topic) ("
                        f"kafka_topic_partition_current_offset{{{TOPICS}}} - "
                        f"kafka_topic_partition_oldest_offset{{{TOPICS}}})",
                        "{{topic}}",
                    )
                ],
                description="Offset span is not an exact retained record count.",
            ),
            chart(
                "Partitions by topic",
                [(f"kafka_topic_partitions{{{TOPICS}}}", "{{topic}}")],
            ),
            chart(
                "Under-replicated partitions by topic",
                [
                    (
                        "sum by (topic) ("
                        f"kafka_topic_partition_under_replicated_partition{{{TOPICS}}})",
                        "{{topic}}",
                    )
                ],
            ),
        ],
    )

    classifications = rate("creator_ingestion_classifications_total")

    classified = rate(
        "creator_ingestion_classifications_total",
        'intent!="UNCLASSIFIED"',
    )

    ingestion = build_dashboard(
        "creator-ingestion",
        "03 - Ingestion and NLP",
        [
            stat("Gateway running", "creator_ingestion_gateway_running", status=True),
            stat("Chat messages", "creator_ingestion_chat_received_total"),
            stat(
                "Kafka delivery failures",
                'sum(creator_ingestion_kafka_deliveries_total{result="failure"})',
                error_threshold=1,
            ),
            stat(
                "NLP classification coverage",
                f"{classified} / ({classifications} > 0)",
                unit="percentunit",
            ),
            chart(
                "Incoming chat messages",
                [(rate("creator_ingestion_chat_received_total"), "Chat")],
                unit="ops",
            ),
            chart(
                "Classifications by intent",
                [
                    (
                        rate("creator_ingestion_classifications_total", group="intent"),
                        "{{intent}}",
                    )
                ],
                unit="ops",
            ),
            chart(
                "Kafka delivery rate",
                [
                    (
                        rate(
                            "creator_ingestion_kafka_deliveries_total",
                            group="result",
                        ),
                        "{{result}}",
                    )
                ],
                unit="ops",
            ),
            chart(
                "Validated events by type",
                [
                    (
                        rate(
                            "creator_ingestion_validated_events_total",
                            group="event_type",
                        ),
                        "{{event_type}}",
                    )
                ],
                unit="ops",
            ),
            chart(
                "Queue utilization",
                [
                    (
                        "creator_ingestion_queue_depth / creator_ingestion_queue_capacity",
                        "{{stage}}",
                    )
                ],
                unit="percentunit",
            ),
            chart(
                "Backpressure events",
                [
                    (
                        "sum by (stage) (increase(creator_ingestion_backpressure_total[5m]))",
                        "{{stage}}",
                    )
                ],
                description="Backpressure events during the previous five minutes.",
            ),
            chart(
                "NLP batch latency p95",
                [(p95("creator_ingestion_nlp_batch_duration_seconds"), "p95")],
                unit="s",
            ),
            chart(
                "Source health transitions",
                [
                    (
                        "sum by (transport, status, reason) ("
                        "increase(creator_ingestion_source_health_transitions_total[5m]))",
                        "{{transport}} - {{status}} - {{reason}}",
                    )
                ],
                description="Planned shutdown is distinct from unexpected source disruption.",
            ),
            chart(
                "NLP batch outcomes",
                [
                    (
                        rate("creator_ingestion_nlp_batches_total", group="result"),
                        "{{result}}",
                    )
                ],
                unit="ops",
            ),
        ],
    )

    streaming = build_dashboard(
        "creator-streaming",
        "04 - Spark Structured Streaming",
        [
            stat("Spark endpoint", 'up{job="streaming"}', status=True),
            stat(
                "Active queries",
                "sum(creator_streaming_query_active)",
                healthy_minimum=4,
            ),
            stat(
                "Queries reporting progress",
                "sum(creator_streaming_progress_available)",
                healthy_minimum=4,
            ),
            stat(
                "Chat offset lag",
                'creator_streaming_kafka_offset_lag{query="chat"}',
            ),
            chart(
                "Processing throughput",
                [("creator_streaming_processed_rows_per_second", "{{query}}")],
                unit="ops",
            ),
            chart(
                "Input throughput",
                [("creator_streaming_input_rows_per_second", "{{query}}")],
                unit="ops",
            ),
            chart(
                "Kafka offset lag",
                [("creator_streaming_kafka_offset_lag", "{{query}}")],
                description="Lag at the last Spark progress report.",
            ),
            chart(
                "Microbatch execution duration",
                [("creator_streaming_trigger_duration_seconds", "{{query}}")],
                unit="s",
            ),
            chart(
                "State rows",
                [("creator_streaming_state_rows", "{{query}}")],
            ),
            chart(
                "Input rows per trigger",
                [("creator_streaming_input_rows", "{{query}}")],
            ),
            chart(
                "Late records per trigger",
                [("creator_streaming_watermark_dropped_rows", "{{query}}")],
            ),
            chart(
                "Removed state rows per trigger",
                [("creator_streaming_state_removed_rows", "{{query}}")],
            ),
            chart(
                "Latest batch identifiers",
                [("creator_streaming_batch_id", "{{query}}")],
            ),
            chart(
                "Progress age",
                [
                    (
                        "time() - creator_streaming_last_progress_timestamp_seconds",
                        "{{query}}",
                    )
                ],
                unit="s",
            ),
        ],
    )

    mongodb = build_dashboard(
        "creator-mongodb",
        "05 - MongoDB",
        [
            stat("MongoDB", "mongodb_up", status=True),
            stat("Connections", 'mongodb_ss_connections{conn_type="current"}'),
            stat(
                "Resident memory",
                "mongodb_ss_mem_resident * 1048576",
                unit="bytes",
            ),
            stat(
                "Database objects",
                "sum(mongodb_dbstats_objects)",
                description="All databases included by the exporter.",
            ),
            chart(
                "Database operations per second",
                [(rate("mongodb_ss_opcounters", group="legacy_op_type"), "{{legacy_op_type}}")],
                unit="ops",
            ),
            chart(
                "Active and current connections",
                [
                    (
                        'mongodb_ss_connections{conn_type=~"active|current"}',
                        "{{conn_type}}",
                    )
                ],
            ),
            chart(
                "MongoDB network throughput",
                [
                    (rate("mongodb_ss_network_bytesIn"), "Inbound"),
                    (rate("mongodb_ss_network_bytesOut"), "Outbound"),
                ],
                unit="Bps",
            ),
            chart(
                "MongoDB resident memory",
                [("mongodb_ss_mem_resident * 1048576", "Resident")],
                unit="bytes",
            ),
            chart(
                "Database storage",
                [
                    ("sum(mongodb_dbstats_dataSize)", "Data"),
                    ("sum(mongodb_dbstats_storageSize)", "Allocated storage"),
                    ("sum(mongodb_dbstats_indexSize)", "Indexes"),
                ],
                unit="bytes",
            ),
            chart(
                "Database objects",
                [("sum(mongodb_dbstats_objects)", "Objects")],
            ),
        ],
    )

    ai = build_dashboard(
        "creator-ai",
        "06 - AI and Ollama",
        [
            stat("AI endpoint", 'up{job="ai-worker"}', status=True),
            stat("Ollama API", "creator_ai_ollama_available", status=True),
            stat(
                "AI workers",
                "sum(creator_ai_worker_running)",
                healthy_minimum=2,
            ),
            stat("Active inference", "creator_ai_llm_active"),
            stat(
                "Detected anomalies",
                f"sum({available_queue('creator_ai_detected_anomalies')})",
            ),
            stat(
                "Pending insights",
                f"sum({available_queue('creator_ai_queue_items{status="PENDING"}')})",
            ),
            stat(
                "Completed insights",
                f"sum({available_queue('creator_ai_queue_items{status="COMPLETED"}')})",
            ),
            stat(
                "Failed work items",
                f"sum({available_queue('creator_ai_queue_items{status="FAILED"}')})",
                error_threshold=1,
            ),
            chart(
                "Persisted work item status",
                [
                    (
                        available_queue("creator_ai_queue_items"),
                        "{{source}} - {{status}}",
                    )
                ],
            ),
            chart(
                "Ready and retrying jobs",
                [
                    (available_queue("creator_ai_queue_ready"), "{{source}} - Ready"),
                    (available_queue("creator_ai_queue_retrying"), "{{source}} - Retrying"),
                ],
            ),
            chart(
                "Oldest pending work item",
                [
                    (
                        available_queue("creator_ai_queue_oldest_pending_seconds"),
                        "{{source}}",
                    )
                ],
                unit="s",
            ),
            chart(
                "Inference duration p95",
                [
                    (
                        p95("creator_ai_llm_generation_duration_seconds"),
                        "p95",
                    )
                ],
                unit="s",
            ),
            chart(
                "LLM inference attempts",
                [
                    (
                        "sum by (result) (increase(creator_ai_llm_generation_attempts_total[5m]))",
                        "{{result}}",
                    )
                ],
            ),
            chart(
                "Recommendation decision routing",
                [
                    (
                        "sum by (source) (increase(creator_ai_decisions_total[5m]))",
                        "{{source}}",
                    )
                ],
                description=(
                    "Rules-only, LLM and fallback decisions over the previous five minutes."
                ),
            ),
            chart(
                "LLM failures by reason",
                [
                    (
                        "sum by (reason) (increase(creator_ai_llm_failures_total[5m]))",
                        "{{reason}}",
                    )
                ],
                description="Failed LLM requests, including those recovered by fallback.",
            ),
            chart(
                "Rules-only decision share",
                [
                    (
                        'sum(increase(creator_ai_decisions_total{source="rules"}[5m])) / '
                        "(sum(increase(creator_ai_decisions_total[5m])) > 0)",
                        "Rules only",
                    )
                ],
                unit="percentunit",
                description="Share of generated recommendations that did not call Ollama.",
            ),
            chart(
                "Reused insights",
                [("increase(creator_ai_insight_cache_hits_total[5m])", "Cache hits")],
            ),
            chart(
                "Work item processing outcomes",
                [
                    (
                        "sum by (status) (increase(creator_ai_generation_outcomes_total[5m]))",
                        "{{status}}",
                    )
                ],
            ),
            chart(
                "Detection batch duration p95",
                [
                    (
                        p95("creator_ai_detection_batch_duration_seconds"),
                        "p95",
                    )
                ],
                unit="s",
            ),
            chart(
                "Detected window outcomes",
                [
                    (
                        rate("creator_ai_detection_windows_total", group="status"),
                        "{{status}}",
                    )
                ],
                unit="ops",
            ),
            chart(
                "Database failures",
                [
                    (
                        "sum by (worker) (increase(creator_ai_database_failures_total[5m]))",
                        "{{worker}}",
                    )
                ],
            ),
            chart(
                "GPU and model VRAM",
                [
                    ("creator_ai_gpu_memory_used_bytes", "Used"),
                    ("creator_ai_gpu_memory_total_bytes", "Capacity"),
                    ("creator_ai_ollama_model_vram_bytes", "Ollama model"),
                ],
                unit="bytes",
            ),
            chart(
                "GPU utilization",
                [("creator_ai_gpu_utilization_ratio", "GPU")],
                unit="percentunit",
            ),
            chart(
                "Worker and model state",
                [
                    ("creator_ai_worker_running", "{{worker}}"),
                    ("creator_ai_ollama_model_loaded", "Model loaded"),
                ],
            ),
            chart(
                "Monitoring availability",
                [
                    ("creator_ai_gpu_metrics_available", "GPU"),
                    ("creator_ai_ollama_available", "Ollama"),
                    ("creator_ai_queue_metrics_available", "{{source}} queue"),
                ],
            ),
        ],
    )

    return [overview, kafka, ingestion, streaming, mongodb, ai]


def validate_promql(
    dashboards: list[dict[str, Any]],
) -> None:
    opener = build_opener(ProxyHandler({}))

    expressions = {
        target["expr"]
        for dashboard in dashboards
        for panel in dashboard["panels"]
        for target in panel["targets"]
    }

    empty = 0

    for expression in sorted(expressions):
        parameters = urlencode({"query": expression})

        with opener.open(
            f"http://127.0.0.1:9090/api/v1/query?{parameters}",
            timeout=10,
        ) as response:
            result = json.load(response)

        if result["status"] != "success":
            raise RuntimeError(f"Invalid PromQL expression: {expression}")

        if not result["data"]["result"]:
            empty += 1

    print("Validated PromQL expressions:", len(expressions))
    print("Expressions without current samples:", empty)
    print("PromQL validation: PASS")


def main() -> None:
    parser = argparse.ArgumentParser()

    parser.add_argument(
        "--validate",
        action="store_true",
    )

    args = parser.parse_args()

    dashboards = build_dashboards()

    if args.validate:
        validate_promql(dashboards)

    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    for dashboard in dashboards:
        path = OUTPUT_DIR / f"{dashboard['uid']}.json"

        path.write_text(
            json.dumps(
                dashboard,
                indent=2,
                ensure_ascii=True,
            )
            + "\n",
            encoding="utf-8",
            newline="\n",
        )

        print(f"{path.name}: {len(dashboard['panels'])} panels")

    print("Dashboards generated:", len(dashboards))
    print("Dashboard generation: PASS")


if __name__ == "__main__":
    main()
