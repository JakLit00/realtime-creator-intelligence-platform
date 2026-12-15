from unittest.mock import Mock

import pytest

from src.ingestion import retry


@pytest.mark.parametrize(
    ("attempt", "expected_upper"),
    [
        (0, 2.0),
        (1, 4.0),
        (2, 8.0),
        (5, 60.0),
        (10000, 60.0),
    ],
)
def test_backoff_bounds(
    monkeypatch: pytest.MonkeyPatch,
    attempt: int,
    expected_upper: float,
) -> None:
    jitter = Mock(return_value=expected_upper)

    monkeypatch.setattr(
        retry.random,
        "uniform",
        jitter,
    )

    assert retry.retry_delay(attempt) == expected_upper

    jitter.assert_called_once_with(
        expected_upper / 2,
        expected_upper,
    )


@pytest.mark.parametrize("attempt", [0, 10])
def test_random_jitter(attempt: int) -> None:
    upper = min(2.0 * (2**attempt), 60.0)

    for _ in range(100):
        delay = retry.retry_delay(attempt)

        assert upper / 2 <= delay <= upper


def test_negative_attempt() -> None:
    with pytest.raises(ValueError):
        retry.retry_delay(-1)


def test_rate_limit_future_reset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        retry.time,
        "time",
        Mock(return_value=1000.0),
    )

    delay = retry.retry_delay(
        0,
        rate_limited=True,
        rate_limit_reset=1120,
    )

    assert delay == 121.0


def test_rate_limit_expired_reset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        retry.time,
        "time",
        Mock(return_value=1000.0),
    )

    delay = retry.retry_delay(
        0,
        rate_limited=True,
        rate_limit_reset=990,
    )

    assert 1.0 <= delay <= 2.0


def test_rate_limit_missing_reset() -> None:
    delay = retry.retry_delay(
        0,
        rate_limited=True,
    )

    assert delay == 60.0


@pytest.mark.parametrize(
    "status",
    [408, 429, 500, 502, 503, 504],
)
def test_retryable_http_status(status: int) -> None:
    assert retry.is_retryable_http_status(status)


@pytest.mark.parametrize(
    "status",
    [400, 401, 403, 404, 409, 422, 501, 505],
)
def test_non_retryable_http_status(status: int) -> None:
    assert not retry.is_retryable_http_status(status)
