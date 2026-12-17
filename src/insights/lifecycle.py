from dataclasses import dataclass
from enum import StrEnum


class LifecycleLabel(StrEnum):
    LIKELY_PLANNED_END = "LIKELY_PLANNED_END"
    LIKELY_UNEXPECTED_INTERRUPTION = "LIKELY_UNEXPECTED_INTERRUPTION"
    UNKNOWN = "UNKNOWN"


MIN_BASELINE_MINUTES = 3
MIN_OFFLINE_MINUTES = 2
MAX_OFFLINE_MINUTES = 5

MIN_BASELINE_MESSAGES = 30
MIN_FAREWELL_COVERAGE = 0.80
MIN_CLASSIFICATION_COVERAGE = 0.60

PLANNED_MAX_ACTIVITY_RATIO = 0.35
PLANNED_MIN_FAREWELL_SHARE = 0.10
PLANNED_MIN_FAREWELLS = 5

INTERRUPTION_MIN_ACTIVITY_RATIO = 0.75
INTERRUPTION_MAX_FAREWELL_SHARE = 0.05
INTERRUPTION_MIN_CONCERN_INCREASE = 0.10
INTERRUPTION_MIN_CONCERNS = 5


@dataclass(frozen=True)
class ChatActivity:
    minutes: int
    message_count: int
    classified_count: int
    farewell_count: int
    farewell_evaluated_count: int
    question_count: int
    technical_issue_count: int

    def __post_init__(self) -> None:
        values = (
            self.minutes,
            self.message_count,
            self.classified_count,
            self.farewell_count,
            self.farewell_evaluated_count,
            self.question_count,
            self.technical_issue_count,
        )

        if any(type(value) is not int or value < 0 for value in values):
            raise ValueError("Invalid activity counts.")

        if self.minutes < 1:
            raise ValueError("Activity duration must be positive.")

        if self.classified_count > self.message_count:
            raise ValueError("Invalid classified count.")

        if not (self.farewell_count <= self.farewell_evaluated_count <= self.message_count):
            raise ValueError("Invalid farewell counts.")

        if self.concern_count > self.classified_count:
            raise ValueError("Invalid concern counts.")

    @property
    def messages_per_minute(self) -> float:
        return self.message_count / self.minutes

    @property
    def farewell_coverage(self) -> float:
        if not self.message_count:
            return 0.0

        return self.farewell_evaluated_count / self.message_count

    @property
    def classification_coverage(self) -> float:
        if not self.message_count:
            return 0.0

        return self.classified_count / self.message_count

    @property
    def concern_count(self) -> int:
        return self.question_count + self.technical_issue_count

    @property
    def concern_share(self) -> float:
        if not self.message_count:
            return 0.0

        return self.concern_count / self.message_count


@dataclass(frozen=True)
class LifecycleAssessment:
    label: LifecycleLabel
    reason: str


def classify_lifecycle(
    before: ChatActivity,
    offline: ChatActivity,
    *,
    coverage_sufficient: bool,
    reconnected: bool,
) -> LifecycleAssessment:
    if not coverage_sufficient:
        return LifecycleAssessment(
            LifecycleLabel.UNKNOWN,
            "INSUFFICIENT_SOURCE_COVERAGE",
        )

    if (
        before.minutes < MIN_BASELINE_MINUTES
        or not MIN_OFFLINE_MINUTES <= offline.minutes <= MAX_OFFLINE_MINUTES
        or before.message_count < MIN_BASELINE_MESSAGES
        or offline.message_count == 0
    ):
        return LifecycleAssessment(
            LifecycleLabel.UNKNOWN,
            "INSUFFICIENT_ACTIVITY",
        )

    if (
        before.farewell_coverage < MIN_FAREWELL_COVERAGE
        or offline.farewell_coverage < MIN_FAREWELL_COVERAGE
    ):
        return LifecycleAssessment(
            LifecycleLabel.UNKNOWN,
            "INSUFFICIENT_FAREWELL_COVERAGE",
        )

    activity_ratio = offline.messages_per_minute / before.messages_per_minute

    farewell_count = before.farewell_count + offline.farewell_count

    farewell_evaluated = before.farewell_evaluated_count + offline.farewell_evaluated_count

    farewell_share = farewell_count / farewell_evaluated

    if (
        not reconnected
        and activity_ratio <= PLANNED_MAX_ACTIVITY_RATIO
        and farewell_count >= PLANNED_MIN_FAREWELLS
        and farewell_share >= PLANNED_MIN_FAREWELL_SHARE
    ):
        return LifecycleAssessment(
            LifecycleLabel.LIKELY_PLANNED_END,
            "FAREWELLS_WITH_ACTIVITY_DECLINE",
        )

    if (
        activity_ratio >= INTERRUPTION_MIN_ACTIVITY_RATIO
        and farewell_share <= INTERRUPTION_MAX_FAREWELL_SHARE
    ):
        if reconnected:
            return LifecycleAssessment(
                LifecycleLabel.LIKELY_UNEXPECTED_INTERRUPTION,
                "SUSTAINED_ACTIVITY_WITH_RECONNECT",
            )

        sufficient_classification = (
            before.classification_coverage >= MIN_CLASSIFICATION_COVERAGE
            and offline.classification_coverage >= MIN_CLASSIFICATION_COVERAGE
        )

        concern_increase = offline.concern_share - before.concern_share

        if (
            sufficient_classification
            and offline.concern_count >= INTERRUPTION_MIN_CONCERNS
            and concern_increase >= INTERRUPTION_MIN_CONCERN_INCREASE
        ):
            return LifecycleAssessment(
                LifecycleLabel.LIKELY_UNEXPECTED_INTERRUPTION,
                "SUSTAINED_ACTIVITY_WITH_CONCERN_INCREASE",
            )

    return LifecycleAssessment(
        LifecycleLabel.UNKNOWN,
        "INCONCLUSIVE_EVIDENCE",
    )
