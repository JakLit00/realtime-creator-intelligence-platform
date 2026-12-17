from collections.abc import Iterator
from contextlib import contextmanager

from prometheus_client import CollectorRegistry, start_http_server


@contextmanager
def serve_metrics(
    registry: CollectorRegistry,
    *,
    port: int = 8000,
    address: str = "0.0.0.0",
) -> Iterator[int]:
    server, thread = start_http_server(
        port=port,
        addr=address,
        registry=registry,
    )

    try:
        yield server.server_port
    finally:
        server.shutdown()
        server.server_close()
        thread.join()
