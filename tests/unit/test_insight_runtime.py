from threading import Event
from unittest.mock import MagicMock, call

from src.insights.main import detect_batch


def test_detection_batch_processes_both_window_types():
    store = MagicMock()

    chat_window = {
        "channel_id": "chat-test",
    }

    audience_window = {
        "channel_id": "audience-test",
    }

    store.find_unprocessed.side_effect = [
        [chat_window],
        [audience_window],
    ]

    store.process_window.side_effect = [
        {"status": "NO_ANOMALY"},
        {"status": "PENDING"},
    ]

    result = detect_batch(
        store,
        "twitch",
        Event(),
        limit=50,
    )

    assert result == {
        "NO_ANOMALY": 1,
        "PENDING": 1,
    }

    assert store.find_unprocessed.call_args_list == [
        call("chat", "twitch", limit=50),
        call("audience", "twitch", limit=50),
    ]

    assert store.process_window.call_args_list == [
        call("chat", chat_window),
        call("audience", audience_window),
    ]


def test_empty_detection_batch():
    store = MagicMock()

    store.find_unprocessed.return_value = []

    result = detect_batch(
        store,
        "twitch",
        Event(),
    )

    assert not result

    store.process_window.assert_not_called()


def test_shutdown_prevents_new_detection():
    store = MagicMock()

    stop = Event()
    stop.set()

    result = detect_batch(
        store,
        "twitch",
        stop,
    )

    assert not result

    store.find_unprocessed.assert_not_called()
    store.process_window.assert_not_called()


def test_shutdown_interrupts_detection_batch():
    store = MagicMock()
    stop = Event()

    store.find_unprocessed.return_value = [
        {"channel_id": "first"},
        {"channel_id": "second"},
    ]

    def process_and_stop(kind, window):
        stop.set()

        return {
            "status": "NO_ANOMALY",
        }

    store.process_window.side_effect = process_and_stop

    result = detect_batch(
        store,
        "twitch",
        stop,
    )

    assert result == {
        "NO_ANOMALY": 1,
    }

    assert store.process_window.call_count == 1
