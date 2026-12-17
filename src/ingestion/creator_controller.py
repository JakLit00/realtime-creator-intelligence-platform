import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from threading import Event, Lock

from src.ingestion.creator_rotation import (
    RotationPlan,
    reconcile_creators,
)
from src.ingestion.creator_selection import (
    DISCOVERY_INTERVAL_SECONDS,
)
from src.ingestion.discovery import DiscoveryClient
from src.ingestion.helix import HelixError
from src.ingestion.helix_worker import failure_policy
from src.ingestion.oauth import OAuthError
from src.ingestion.retry import retry_delay

LOGGER = logging.getLogger(__name__)

MAX_CONSECUTIVE_FAILURES = 8


def utc_now() -> datetime:
    return datetime.now(UTC)


@dataclass(frozen=True)
class CreatorSnapshot:
    revision: int
    observed_at: datetime
    plan: RotationPlan


class CreatorController:
    def __init__(
        self,
        client: DiscoveryClient,
        *,
        clock: Callable[[], datetime] = utc_now,
    ) -> None:
        self._client = client
        self._clock = clock

        self._categories: dict[str, str] | None = None

        self._snapshot: CreatorSnapshot | None = None

        self._snapshot_lock = Lock()
        self._refresh_lock = Lock()

    def snapshot(self) -> CreatorSnapshot | None:
        with self._snapshot_lock:
            return self._snapshot

    def refresh(self) -> CreatorSnapshot:
        with self._refresh_lock:
            previous = self.snapshot()

            tracked = previous.plan.tracked if previous is not None else ()

            channel_ids = [creator.channel_id for creator in tracked]

            if self._categories is None:
                self._categories = self._client.get_preferred_categories()

            confirmed = self._client.get_active_creators(
                channel_ids,
            )

            candidates = self._client.discover(
                self._categories,
            )

            observed_at = self._clock()

            plan = reconcile_creators(
                tracked,
                confirmed,
                candidates,
                observed_at,
            )

            snapshot = CreatorSnapshot(
                revision=(previous.revision + 1 if previous is not None else 1),
                observed_at=observed_at,
                plan=plan,
            )

            with self._snapshot_lock:
                self._snapshot = snapshot

            return snapshot


def run_discovery(
    controller: CreatorController,
    stop: Event,
    *,
    poll_interval: float = DISCOVERY_INTERVAL_SECONDS,
    max_failures: int = MAX_CONSECUTIVE_FAILURES,
) -> None:
    if poll_interval <= 0 or max_failures < 1:
        raise ValueError("Invalid discovery polling configuration.")

    failures = 0

    consecutive_503 = 0

    while not stop.is_set():
        try:
            snapshot = controller.refresh()

        except (HelixError, OAuthError) as error:
            reason, retryable, reset = failure_policy(
                error,
            )

            failures += 1

            if getattr(error, "status_code", None) == 503:
                consecutive_503 += 1
            else:
                consecutive_503 = 0

            LOGGER.warning(
                "Discovery refresh failed: %s",
                reason,
            )

            if not retryable or failures >= max_failures or consecutive_503 >= 2:
                raise

            delay = retry_delay(
                failures - 1,
                rate_limited=reason == "RATE_LIMITED",
                rate_limit_reset=reset,
            )

            if stop.wait(delay):
                break

            continue

        failures = 0
        consecutive_503 = 0

        LOGGER.info(
            "Discovery revision=%s live=%s grace=%s added=%s removed=%s resumed=%s",
            snapshot.revision,
            snapshot.plan.live_count,
            snapshot.plan.grace_count,
            len(snapshot.plan.added),
            len(snapshot.plan.removed),
            len(snapshot.plan.resumed),
        )

        if stop.wait(poll_interval):
            break
