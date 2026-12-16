import base64
import json
from unittest.mock import Mock

import pytest

from src.nlp import vision_client
from src.nlp.emote_semantics import UNKNOWN_SEMANTICS
from src.nlp.vision_client import (
    VisionClient,
    VisionClientError,
)

VALID_CONTENT = json.dumps(
    {
        "reaction": "APPROVAL",
        "sentiment": "POSITIVE",
        "confidence": 0.95,
        "context_dependent": False,
    }
)


@pytest.fixture
def connection(monkeypatch: pytest.MonkeyPatch) -> Mock:
    connection = Mock()

    response = connection.getresponse.return_value
    response.status = 200

    response.read.return_value = json.dumps(
        {
            "done": True,
            "done_reason": "stop",
            "message": {
                "content": VALID_CONTENT,
            },
        }
    ).encode()

    monkeypatch.setattr(
        vision_client,
        "HTTPConnection",
        Mock(return_value=connection),
    )

    return connection


def test_successful_classification(connection: Mock) -> None:
    result = VisionClient().classify(b"test-image")

    assert result.usable
    assert result.reaction == "APPROVAL"

    connection.close.assert_called_once()


def test_request_payload(connection: Mock) -> None:
    VisionClient().classify(b"test-image")

    args = connection.request.call_args.args
    kwargs = connection.request.call_args.kwargs
    payload = json.loads(kwargs["body"])

    assert args == ("POST", "/api/chat")
    assert payload["model"] == vision_client.MODEL_NAME
    assert payload["stream"] is False
    assert payload["options"]["temperature"] == 0
    assert payload["messages"][0]["images"] == [base64.b64encode(b"test-image").decode("ascii")]


@pytest.mark.parametrize(
    "image",
    [b"", b"a" * (vision_client.MAX_IMAGE_BYTES + 1)],
)
def test_invalid_image(connection: Mock, image: bytes) -> None:
    with pytest.raises(ValueError):
        VisionClient().classify(image)

    connection.request.assert_not_called()


@pytest.mark.parametrize("status", [400, 404, 429, 500, 503])
def test_http_errors(connection: Mock, status: int) -> None:
    connection.getresponse.return_value.status = status

    with pytest.raises(VisionClientError):
        VisionClient().classify(b"test-image")

    connection.close.assert_called_once()


def test_connection_failure(connection: Mock) -> None:
    connection.request.side_effect = TimeoutError()

    with pytest.raises(VisionClientError):
        VisionClient().classify(b"test-image")

    connection.close.assert_called_once()


@pytest.mark.parametrize(
    "raw",
    [
        b"invalid-json",
        b"{}",
        b"[]",
        b'{"done": false}',
        b'{"done": true, "done_reason": "length"}',
        b"a" * (vision_client.MAX_RESPONSE_BYTES + 1),
    ],
)
def test_invalid_response(connection: Mock, raw: bytes) -> None:
    connection.getresponse.return_value.read.return_value = raw

    with pytest.raises(VisionClientError):
        VisionClient().classify(b"test-image")


def test_unknown_semantics(connection: Mock) -> None:
    connection.getresponse.return_value.read.return_value = json.dumps(
        {
            "done": True,
            "done_reason": "stop",
            "message": {
                "content": "{}",
            },
        }
    ).encode()

    result = VisionClient().classify(b"test-image")

    assert result == UNKNOWN_SEMANTICS
