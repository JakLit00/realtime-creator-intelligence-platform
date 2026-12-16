from pathlib import Path
from threading import Event
from unittest.mock import MagicMock, Mock

import pytest

from src.nlp import runtime
from src.nlp.emote_registry import RefreshResult
from src.nlp.semantic_cache import SemanticCache


def test_cache_loading(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = tmp_path / "reader.txt"
    secret.write_text(
        "synthetic-password",
        encoding="utf-8",
    )

    mongo = MagicMock()
    mongo_factory = Mock(return_value=mongo)

    cache = SemanticCache({})
    cache_loader = Mock(return_value=cache)

    monkeypatch.setattr(
        runtime,
        "MongoClient",
        mongo_factory,
    )

    monkeypatch.setattr(
        runtime,
        "load_semantic_cache",
        cache_loader,
    )

    assert runtime.load_runtime_cache(secret) is cache

    assert mongo_factory.call_args.kwargs["username"] == "dashboard_reader"

    assert mongo_factory.call_args.kwargs["authSource"] == "creator_intelligence"

    cache_loader.assert_called_once()
    mongo.__exit__.assert_called_once()


def test_missing_secret(tmp_path: Path) -> None:
    with pytest.raises(
        runtime.RuntimeInitializationError,
        match="Semantic cache initialization failed",
    ):
        runtime.load_runtime_cache(tmp_path / "missing.txt")


def test_database_error_is_sanitized(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    secret = tmp_path / "reader.txt"
    secret.write_text(
        "synthetic-password",
        encoding="utf-8",
    )

    monkeypatch.setattr(
        runtime,
        "MongoClient",
        Mock(side_effect=RuntimeError("Sensitive synthetic error")),
    )

    with pytest.raises(runtime.RuntimeInitializationError) as error:
        runtime.load_runtime_cache(secret)

    assert "Sensitive" not in str(error.value)
    assert "synthetic-password" not in str(error.value)


@pytest.mark.parametrize("failed", [0, 1])
def test_runtime_initialization(
    failed: int,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cache = SemanticCache({})
    encoder = Mock()
    classifier = Mock()

    registry = Mock()

    registry.refresh_due.return_value = RefreshResult(
        attempted=2,
        succeeded=2 - failed,
        failed=failed,
    )

    monkeypatch.setattr(
        runtime,
        "load_runtime_cache",
        Mock(return_value=cache),
    )

    monkeypatch.setattr(
        runtime,
        "load_encoder",
        Mock(return_value=encoder),
    )

    monkeypatch.setattr(
        runtime,
        "load_classifier",
        Mock(return_value=classifier),
    )

    monkeypatch.setattr(
        runtime,
        "EmoteRegistry",
        Mock(return_value=registry),
    )

    if failed:
        with pytest.raises(
            runtime.RuntimeInitializationError,
            match="Initial emote registry refresh failed",
        ):
            runtime.initialize_nlp(("1001",))

    else:
        result = runtime.initialize_nlp(("1001",))

        assert result.cache is cache
        assert result.registry is registry

    registry.refresh_due.assert_called_once()


def test_refresh_worker() -> None:
    registry = Mock()

    registry.refresh_due.return_value = RefreshResult(
        attempted=0,
        succeeded=0,
        failed=0,
    )

    stop = Mock(spec=Event)
    stop.wait.side_effect = [False, True]

    runtime.refresh_registry(registry, stop)

    registry.refresh_due.assert_called_once()


def test_refresh_worker_failure() -> None:
    registry = Mock()

    registry.refresh_due.side_effect = RuntimeError("Sensitive synthetic error")

    stop = Mock(spec=Event)
    stop.wait.return_value = False

    with pytest.raises(
        runtime.RuntimeInitializationError,
        match="Emote registry worker failed",
    ):
        runtime.refresh_registry(registry, stop)

    stop.set.assert_called_once()
