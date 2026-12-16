import pytest

from src.insights.llm import (
    InsightGenerationError,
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
        "suggested_action": "Consider addressing common questions.",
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
