import base64
import hashlib
import json
import secrets
import tempfile
import time
import webbrowser
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlencode, urlsplit
from urllib.request import Request, urlopen

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SECRETS_DIR = PROJECT_ROOT / "secrets"

CLIENT_ID_FILE = SECRETS_DIR / "twitch_client_id.txt"
TOKEN_FILE = SECRETS_DIR / "twitch_state" / "twitch_tokens.json"

AUTHORIZE_URL = "https://id.twitch.tv/oauth2/authorize"
TOKEN_URL = "https://id.twitch.tv/oauth2/token"
VALIDATE_URL = "https://id.twitch.tv/oauth2/validate"

REDIRECT_URI = "http://localhost:3000"
REQUIRED_SCOPES = frozenset({"user:read:chat"})

HTTP_TIMEOUT = 15
AUTHORIZATION_TIMEOUT = 180


class OAuthError(RuntimeError):
    pass


class OAuthHTTPError(OAuthError):
    def __init__(self, status_code: int) -> None:
        self.status_code = status_code
        super().__init__(f"Twitch OAuth request failed: HTTP {status_code}.")


def load_client_id() -> str:
    client_id = CLIENT_ID_FILE.read_text(encoding="ascii").strip()

    if not client_id:
        raise OAuthError("Missing Twitch Client ID.")

    return client_id


def generate_pkce() -> tuple[str, str]:
    verifier = secrets.token_urlsafe(64)
    digest = hashlib.sha256(verifier.encode("ascii")).digest()
    challenge = base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")

    return verifier, challenge


def build_authorization_url(
    client_id: str,
    challenge: str,
    state: str,
) -> str:
    parameters = {
        "client_id": client_id,
        "redirect_uri": REDIRECT_URI,
        "response_type": "code",
        "scope": " ".join(sorted(REQUIRED_SCOPES)),
        "state": state,
        "code_challenge": challenge,
        "code_challenge_method": "S256",
    }

    return f"{AUTHORIZE_URL}?{urlencode(parameters)}"


def receive_authorization_code(
    authorization_url: str,
    expected_state: str,
) -> str:
    result: dict[str, str] = {}

    class CallbackHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            pass

        def respond(self, status: int, message: str) -> None:
            body = message.encode("utf-8")

            self.send_response(status)
            self.send_header("Content-Type", "text/plain; charset=utf-8")
            self.send_header("Content-Length", str(len(body)))
            self.send_header("Cache-Control", "no-store")
            self.send_header("Referrer-Policy", "no-referrer")
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            parsed = urlsplit(self.path)

            if parsed.path != "/":
                self.respond(404, "Not found.")
                return

            parameters = parse_qs(parsed.query)
            state = parameters.get("state", [""])[0]

            if not secrets.compare_digest(
                state.encode("utf-8"),
                expected_state.encode("utf-8"),
            ):
                self.respond(400, "Invalid authorization state.")
                return

            if "error" in parameters:
                result["error"] = "Authorization denied."
                self.respond(400, "Authorization denied.")
                return

            code = parameters.get("code", [""])[0]

            if not code:
                self.respond(400, "Missing authorization code.")
                return

            result["code"] = code

            self.respond(
                200,
                "Authorization received. You may close this window.",
            )

    with HTTPServer(("127.0.0.1", 3000), CallbackHandler) as server:
        server.timeout = 1

        if not webbrowser.open(authorization_url):
            raise OAuthError("Could not open the authorization browser.")

        deadline = time.monotonic() + AUTHORIZATION_TIMEOUT

        while not result and time.monotonic() < deadline:
            server.handle_request()

    if "error" in result:
        raise OAuthError(result["error"])

    if "code" not in result:
        raise OAuthError("Authorization timed out.")

    return result["code"]


def request_json(request: Request) -> dict[str, Any]:
    try:
        with urlopen(request, timeout=HTTP_TIMEOUT) as response:
            result = json.load(response)
    except HTTPError as error:
        raise OAuthHTTPError(error.code) from None
    except (URLError, TimeoutError, ValueError):
        raise OAuthError("Twitch OAuth request failed.") from None

    if not isinstance(result, dict):
        raise OAuthError("Invalid OAuth response.")

    return result


def exchange_authorization_code(
    client_id: str,
    code: str,
    verifier: str,
) -> dict[str, Any]:
    parameters = {
        "client_id": client_id,
        "code": code,
        "code_verifier": verifier,
        "grant_type": "authorization_code",
        "redirect_uri": REDIRECT_URI,
    }

    request = Request(
        TOKEN_URL,
        data=urlencode(parameters).encode("ascii"),
        headers={
            "Content-Type": "application/x-www-form-urlencoded",
        },
        method="POST",
    )

    return request_json(request)


def validate_access_token(
    client_id: str,
    access_token: str,
) -> dict[str, Any]:
    request = Request(
        VALIDATE_URL,
        headers={
            "Authorization": f"OAuth {access_token}",
        },
        method="GET",
    )

    result = request_json(request)

    if result.get("client_id") != client_id:
        raise OAuthError("Token Client ID mismatch.")

    scopes = result.get("scopes")

    if not isinstance(scopes, list) or set(scopes) != REQUIRED_SCOPES:
        raise OAuthError("Unexpected token scopes.")

    if not result.get("user_id"):
        raise OAuthError("A user access token is required.")

    expires_in = result.get("expires_in")

    if type(expires_in) is not int or expires_in <= 0:
        raise OAuthError("Token has expired.")

    return result


def save_tokens(tokens: dict[str, Any]) -> None:
    access_token = tokens.get("access_token")
    refresh_token = tokens.get("refresh_token")

    if not isinstance(access_token, str) or not access_token:
        raise OAuthError("Missing access token.")

    if not isinstance(refresh_token, str) or not refresh_token:
        raise OAuthError("Missing refresh token.")

    secret_data = {
        "access_token": access_token,
        "refresh_token": refresh_token,
    }

    temporary_path: Path | None = None

    try:
        TOKEN_FILE.parent.mkdir(parents=True, exist_ok=True)

        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=TOKEN_FILE.parent,
            prefix=".twitch_tokens_",
            delete=False,
        ) as temporary_file:
            temporary_path = Path(temporary_file.name)
            json.dump(secret_data, temporary_file)

        temporary_path.replace(TOKEN_FILE)

    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def authorize() -> None:
    client_id = load_client_id()

    verifier, challenge = generate_pkce()
    state = secrets.token_urlsafe(32)

    authorization_url = build_authorization_url(
        client_id,
        challenge,
        state,
    )

    print("Opening Twitch authorization in browser...")

    code = receive_authorization_code(
        authorization_url,
        state,
    )

    print("PASS: Authorization code received")

    tokens = exchange_authorization_code(
        client_id,
        code,
        verifier,
    )

    print("PASS: Token exchange")

    access_token = tokens.get("access_token")

    if not isinstance(access_token, str) or not access_token:
        raise OAuthError("Missing access token.")

    validate_access_token(client_id, access_token)

    print("PASS: Token validation")
    print("PASS: Required OAuth scope")

    save_tokens(tokens)

    print("PASS: Tokens saved locally")


def main() -> None:
    try:
        authorize()
    except OAuthError as error:
        print(f"OAuth failed: {error}")
        raise SystemExit(1) from None
    except OSError:
        print("OAuth failed: Local file or network error.")
        raise SystemExit(1) from None
    except KeyboardInterrupt:
        print("Authorization cancelled.")
        raise SystemExit(1) from None

    print("Twitch OAuth authorization: PASS")


if __name__ == "__main__":
    main()
