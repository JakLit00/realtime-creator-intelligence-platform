import json
from unittest.mock import MagicMock, patch

import pytest

from src.insights.llm import (
    ACTIONS,
    DEFAULT_MODEL,
    FALLBACK_MODEL,
    NO_ACTION,
    RULES_MODEL,
    InsightGenerationError,
    allowed_actions,
    generate_insight,
    prepare_evidence,
    validate_response,
)


def valid_evidence():
    return prepare_evidence(
        [
            {
                "metric": "question_share",
                "direction": "INCREASE",
                "observed_value": 0.30,
                "baseline_value": 0.10,
                "score": 2.0,
                "sample_size": 100,
            }
        ],
    )


def test_valid_insight_response():
    validate_response({"action_id": "clarify_topic"}, valid_evidence())


@pytest.mark.parametrize(
    "response",
    [
        {},
        {"action_id": 1},
        {"action_id": "clarify_topic", "summary": "Invalid extra field."},
        {"action_id": "invented_action"},
        {"action_id": "check_audio"},
    ],
)
def test_invalid_insight_response(response):
    with pytest.raises(InsightGenerationError):
        validate_response(response, valid_evidence())


def test_invalid_input_share():
    with pytest.raises(InsightGenerationError):
        prepare_evidence([{**valid_evidence()[0], "observed_value": 1.5}])


def test_inconsistent_input_direction():
    with pytest.raises(InsightGenerationError):
        prepare_evidence([{**valid_evidence()[0], "direction": "DECREASE"}])


def test_business_action_eligibility():
    evidence = valid_evidence()
    assert allowed_actions(evidence) == [ACTIONS["clarify_topic"]]
    weak = [{**evidence[0], "score": 1.1}]
    assert allowed_actions(weak) == [NO_ACTION]
    context = {"chat": {"available_windows": 4, "shares": {"question_share": 0.25}}}
    assert allowed_actions(weak, context=context) == [
        ACTIONS["clarify_topic"],
        ACTIONS["recap_topic"],
    ]


def test_single_action_skips_ollama():
    with patch("src.insights.llm.build_opener") as opener:
        result = generate_insight(DEFAULT_MODEL, valid_evidence())
    opener.assert_not_called()
    assert result["model"] == RULES_MODEL
    assert result["suggested_action"] == ACTIONS["clarify_topic"]


@pytest.mark.parametrize(
    "action_id,expected_model,expected_action",
    [
        ("recap_topic", DEFAULT_MODEL, "recap_topic"),
        ("unsupported", FALLBACK_MODEL, "clarify_topic"),
    ],
)
def test_model_selection_and_fallback(action_id, expected_model, expected_action):
    context = {"chat": {"available_windows": 4, "shares": {"question_share": 0.25}}}
    opener = MagicMock()
    opener.open.return_value.__enter__.return_value.read.return_value = json.dumps(
        {
            "done": True,
            "message": {"content": json.dumps({"action_id": action_id})},
        }
    ).encode()
    with patch("src.insights.llm.build_opener", return_value=opener):
        result = generate_insight(DEFAULT_MODEL, valid_evidence(), context=context)
    assert result["model"] == expected_model
    assert result["suggested_action"] == ACTIONS[expected_action]
