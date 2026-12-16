from collections.abc import Callable
from dataclasses import dataclass
from threading import Lock
from time import monotonic

from src.nlp.seventv import (
    SevenTVClient,
    SevenTVEmote,
    SevenTVError,
    SevenTVHTTPError,
)

REFRESH_INTERVAL = 300.0
RETRY_INTERVAL = 60.0


@dataclass(frozen=True)
class RefreshResult:
    attempted: int
    succeeded: int
    failed: int


class EmoteRegistry:
    def __init__(
        self,
        client: SevenTVClient,
        channel_ids: tuple[str, ...],
        clock: Callable[[], float] = monotonic,
    ) -> None:
        if not channel_ids or len(set(channel_ids)) != len(channel_ids):
            raise ValueError("Invalid channel configuration.")

        self._client = client
        self._channel_ids = channel_ids
        self._clock = clock

        self._global: dict[str, SevenTVEmote] = {}

        self._channels: dict[str, dict[str, SevenTVEmote]] = {}

        self._next_refresh: dict[str | None, float] = {}
        self._blocked_until = 0.0

        self._cache_lock = Lock()
        self._refresh_lock = Lock()

    def resolve(
        self,
        channel_id: str,
        alias: str,
    ) -> SevenTVEmote | None:
        with self._cache_lock:
            channel_emotes = self._channels.get(channel_id)

            if channel_emotes is None:
                return None

            return channel_emotes.get(
                alias,
                self._global.get(alias),
            )

    def refresh_due(self) -> RefreshResult:
        attempted = 0
        succeeded = 0
        failed = 0

        with self._refresh_lock:
            if self._clock() < self._blocked_until:
                return RefreshResult(0, 0, 0)

            keys = (None, *self._channel_ids)

            for key in keys:
                now = self._clock()

                if now < self._next_refresh.get(key, float("-inf")):
                    continue

                attempted += 1

                try:
                    if key is None:
                        emotes = self._client.get_global_emotes()
                    else:
                        emotes = self._client.get_channel_emotes(key)

                except SevenTVError as error:
                    failed += 1

                    self._next_refresh[key] = self._clock() + RETRY_INTERVAL

                    if isinstance(error, SevenTVHTTPError) and error.status_code == 429:
                        self._blocked_until = self._clock() + RETRY_INTERVAL
                        break

                    continue

                with self._cache_lock:
                    if key is None:
                        self._global = dict(emotes)
                    else:
                        self._channels[key] = dict(emotes)

                self._next_refresh[key] = self._clock() + REFRESH_INTERVAL

                succeeded += 1

        return RefreshResult(
            attempted=attempted,
            succeeded=succeeded,
            failed=failed,
        )
