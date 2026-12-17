import re

URL_PATTERN = re.compile(
    r"(?<![\w@.-])(?:https?://|www\.)[^\s<>]+"
    r"|(?<![\w@.-])(?:[a-z0-9-]+\.)+"
    r"(?:com|org|net|tv|gg|io|co|me|ly|pl|uk|dev|app|info|xyz|link|live|site|click|online)"
    r"(?![\w-]|\.[a-z0-9])"
    r"(?::[0-9]{1,5})?(?:[/?#][^\s<>]*)?",
    flags=re.IGNORECASE,
)


def strip_urls(text: str) -> str:
    return URL_PATTERN.sub(" ", text)
