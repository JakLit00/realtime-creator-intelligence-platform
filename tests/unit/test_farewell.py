import pytest

from src.nlp.farewell import is_farewell


@pytest.mark.parametrize(
    "text",
    [
        "bye",
        "bye bye",
        "BYE BYE",
        "Bye!",
        "goodbye!!!",
        "bye, chat",
        "good night",
        "Good Night!",
        "goodnight",
        "gn chat",
        "see you tomorrow",
        "see you next stream",
        "thanks for the stream",
        "thank you for streaming",
        "THX FOR THE STREAM",
        "   bye    bye   ",
        "have a great night.",
        "until next time",
    ],
)
def test_farewell_detected(text: str) -> None:
    assert is_farewell(text) is True


@pytest.mark.parametrize(
    "text",
    [
        "",
        "   ",
        "hello",
        "gg",
        "gn",
        "WW",
        "LL",
        "bye?",
        "are you saying goodbye?",
        "say bye to that enemy",
        "don't say goodbye yet",
        "why are you leaving?",
        "stream crashed",
        "stream is frozen",
        "no audio",
        "is he coming back?",
        "it's a good night for gaming",
        "thanks for the stream yesterday",
    ],
)
def test_farewell_not_detected(text: str) -> None:
    assert is_farewell(text) is False
