from src.nlp.text_cleaning import strip_urls

FAREWELL_PHRASES: frozenset[str] = frozenset(
    {
        "bye",
        "bye bye",
        "goodbye",
        "bye chat",
        "bye, chat",
        "good night",
        "goodnight",
        "good night chat",
        "good night, chat",
        "gn chat",
        "see you",
        "see ya",
        "see you later",
        "see you tomorrow",
        "see you next stream",
        "thanks for the stream",
        "thank you for the stream",
        "thx for the stream",
        "thanks for streaming",
        "thank you for streaming",
        "have a good night",
        "have a great night",
        "take care",
        "until next time",
    }
)


def is_farewell(text: str) -> bool:
    """Detect explicit English farewell expressions."""
    normalized = " ".join(strip_urls(text).casefold().split())
    normalized = normalized.rstrip(".!").rstrip()

    return normalized in FAREWELL_PHRASES
