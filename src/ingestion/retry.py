import random
import time

BASE_BACKOFF_SECONDS = 2.0
MAX_BACKOFF_SECONDS = 60.0
MAX_BACKOFF_EXPONENT = 5

RATE_LIMIT_FALLBACK_SECONDS = 60.0
RATE_LIMIT_GRACE_SECONDS = 1.0

RETRYABLE_HTTP_STATUSES = frozenset(
    {
        408,
        429,
        500,
        502,
        503,
        504,
    }
)


def is_retryable_http_status(status_code: int) -> bool:
    return status_code in RETRYABLE_HTTP_STATUSES


def retry_delay(
    attempt: int,
    *,
    rate_limited: bool = False,
    rate_limit_reset: int | None = None,
) -> float:
    if attempt < 0:
        raise ValueError("Retry attempt cannot be negative.")

    exponent = min(attempt, MAX_BACKOFF_EXPONENT)

    upper_bound = min(
        BASE_BACKOFF_SECONDS * (2**exponent),
        MAX_BACKOFF_SECONDS,
    )

    delay = random.uniform(
        upper_bound / 2,
        upper_bound,
    )

    if not rate_limited:
        return delay

    if rate_limit_reset is None:
        return max(delay, RATE_LIMIT_FALLBACK_SECONDS)

    reset_delay = rate_limit_reset - time.time() + RATE_LIMIT_GRACE_SECONDS

    return max(delay, reset_delay)
