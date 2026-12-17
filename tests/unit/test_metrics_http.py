from urllib.request import ProxyHandler, build_opener

from prometheus_client import CollectorRegistry, Gauge

from src.common.metrics_http import serve_metrics


def test_metrics_http_endpoint() -> None:
    registry = CollectorRegistry()

    metric = Gauge(
        "creator_test_value",
        "Test metric.",
        registry=registry,
    )

    metric.set(42)

    opener = build_opener(ProxyHandler({}))

    with serve_metrics(
        registry,
        port=0,
        address="127.0.0.1",
    ) as port:
        with opener.open(
            f"http://127.0.0.1:{port}/metrics",
            timeout=5,
        ) as response:
            payload = response.read().decode("utf-8")

            assert response.status == 200
            assert "creator_test_value 42.0" in payload
