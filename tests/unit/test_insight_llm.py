import pytest

from src.insights.llm import (
    NO_ACTION,
    InsightGenerationError,
    allowed_actions,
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
            },
        ],
    )


def valid_response():
    return {
        "evidence": [
            {
                "id": "E1",
                "direction": "INCREASE",
            },
        ],
        "summary": "The share of questions increased.",
        "suggested_action": ("Clarify the current topic and monitor subsequent question share."),
    }


def test_valid_insight_response():
    validate_response(
        valid_response(),
        valid_evidence(),
    )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("summary", ""),
        ("summary", "Questions increased by 500 percent."),
        ("summary", "Questions increased significantly"),
        ("summary", "Questions increased. \u9884\u671f"),
        ("suggested_action", "A" * 241),
    ],
)
def test_invalid_insight_text(field, value):
    response = valid_response()
    response[field] = value

    with pytest.raises(InsightGenerationError):
        validate_response(
            response,
            valid_evidence(),
        )


def test_incorrect_evidence_direction():
    response = valid_response()

    response["evidence"][0]["direction"] = "DECREASE"

    with pytest.raises(
        InsightGenerationError,
        match="Evidence mismatch",
    ):
        validate_response(
            response,
            valid_evidence(),
        )


def test_invented_evidence_identifier():
    response = valid_response()

    response["evidence"][0]["id"] = "E99"

    with pytest.raises(
        InsightGenerationError,
        match="Evidence mismatch",
    ):
        validate_response(
            response,
            valid_evidence(),
        )


def test_duplicate_evidence():
    response = valid_response()

    response["evidence"].append(
        response["evidence"][0],
    )

    with pytest.raises(
        InsightGenerationError,
        match="Evidence mismatch",
    ):
        validate_response(
            response,
            valid_evidence(),
        )


def test_unexpected_response_field():
    response = valid_response()

    response["extra"] = "Unexpected content."

    with pytest.raises(InsightGenerationError):
        validate_response(
            response,
            valid_evidence(),
        )


def test_invalid_input_share():
    with pytest.raises(InsightGenerationError):
        prepare_evidence(
            [
                {
                    "metric": "question_share",
                    "direction": "INCREASE",
                    "observed_value": 1.50,
                    "baseline_value": 0.10,
                    "score": 2.0,
                    "sample_size": 100,
                },
            ],
        )


def test_inconsistent_input_direction():
    with pytest.raises(InsightGenerationError):
        prepare_evidence(
            [
                {
                    "metric": "viewer_avg",
                    "direction": "INCREASE",
                    "observed_value": 500,
                    "baseline_value": 1000,
                },
            ],
        )


def test_question_action_requires_question_increase():
    evidence = prepare_evidence(
        [
            {
                "metric": "reaction_share",
                "direction": "INCREASE",
                "observed_value": 0.30,
                "baseline_value": 0.10,
            },
        ],
    )

    response = valid_response()
    response["summary"] = "Reaction share increased."
    response["suggested_action"] = (
        "Pause for a short Q&A and monitor whether question share decreases."
    )

    with pytest.raises(
        InsightGenerationError,
        match="Action not supported by evidence",
    ):
        validate_response(response, evidence)


def test_business_action_eligibility():
    evidence = valid_evidence()

    clarification = "Clarify the current topic and monitor subsequent question share."

    qa = "Pause for a short Q&A and monitor whether question share decreases."

    assert clarification in allowed_actions(evidence)
    assert qa not in allowed_actions(evidence)

    weak_evidence = [{**evidence[0], "score": 1.1}]

    assert allowed_actions(weak_evidence) == [NO_ACTION]

    context = {
        "chat": {
            "available_windows": 4,
            "shares": {
                "question_share": 0.25,
            },
        },
    }

    assert qa in allowed_actions(
        weak_evidence,
        context=context,
    )
