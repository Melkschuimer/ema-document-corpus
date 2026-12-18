"""Manage EMA browser clearance cookies and interactive challenge recovery.

EMA fronts its catalog and document endpoints with an antibot challenge. A browser
solves the CAPTCHA and receives an ``ema_sg`` clearance cookie on
``www.ema.europa.eu``; an automated request without a usable cookie receives HTTP
401 or 403. A plain ``urllib`` opener carrying that cookie is sufficient, so the
pipeline borrows the clearance already held by the user's normal browser.

This module is the single owner of that cookie lifecycle. It reads the freshest
browser cookie, builds and reseeds the mutable cookie jar used by callers, and
implements the shared recovery ladder when a request is challenged:

1. silently harvest a different cookie already present in the browser cache;
2. optionally ask the caller to confirm that the gate affects other documents;
3. open the exact blocked URL, let the user solve the challenge, and harvest the
   changed cookie before retrying.

``rookiepy`` is an OPTIONAL dependency (the ``cookies`` extra). Its import remains
isolated inside the browser-reading functions, so importing this module and running
paths that never create a clearance session do not require it.
"""

from __future__ import annotations

import builtins
import http.cookiejar
import webbrowser
from collections.abc import Callable
from dataclasses import dataclass
from enum import Enum

EMA_COOKIE_DOMAIN = "ema.europa.eu"
CLEARANCE_NAME = "ema_sg"

# Used only when a caller cannot supply the exact endpoint that was blocked.
CHALLENGE_URL = "https://www.ema.europa.eu/en/medicines"

# Ordered with Firefox first because its cookie store is broadly readable.
_BROWSER_READERS = (
    "firefox", "chrome", "chromium", "brave", "edge",
    "opera", "opera_gx", "vivaldi", "librewolf", "arc", "safari",
)


class ChallengeRequired(Exception):
    """The EMA antibot gate rejected a request with HTTP 401 or 403.

    ``cookie_value`` is the clearance value attached to the failed request, if any.
    Recovery compares it with the browser cache so an already-refreshed cookie can
    be picked up silently before prompting the user.
    """

    def __init__(self, cookie_value: str | None, status: int = 401):
        super().__init__(
            f"challenge required: HTTP {status} "
            "(clearance cookie missing or expired)"
        )
        self.cookie_value = cookie_value
        self.status = status


class GateVerdict(str, Enum):
    """Result of a caller-supplied check against other gated resources."""

    NOT_GATE = "not_gate"
    GATE = "gate"
    NO_PROBE = "no_probe"
    INCONCLUSIVE = "inconclusive"


class ChallengeAction(str, Enum):
    """Action a caller should take after challenge recovery."""

    RETRY = "retry"
    SKIP = "skip"
    STOP = "stop"


@dataclass(frozen=True)
class ChallengeResult:
    """Recovery decision plus an optional reason suitable for failure logs."""

    action: ChallengeAction
    reason: str | None = None


CookieLoader = Callable[[], tuple[str | None, str | None]]
GateConfirmation = Callable[[], GateVerdict]
Writer = Callable[[str], object]
InputReader = Callable[[str], str]
BrowserOpener = Callable[[str], object]
ProgressClearer = Callable[[], object]


def _require_rookiepy():
    """Import rookiepy or exit with an install hint."""
    try:
        import rookiepy
    except ImportError as e:
        raise SystemExit(
            "ERROR: reading the EMA clearance cookie needs the 'cookies' extra.\n"
            "  Install it with:  pip install '.[cookies]'   "
            "(or: uv sync --extra cookies)\n"
            f"  (underlying import error: {e})"
        ) from e
    return rookiepy


def _expires_seconds(raw) -> float:
    """Normalize a rookiepy expiry value to Unix seconds for comparison."""
    if not raw:
        return 0.0
    return float(raw) / 1000.0 if float(raw) >= 1e12 else float(raw)


def load_clearance() -> tuple[str | None, str | None]:
    """Return the freshest ``ema_sg`` value and its source browser.

    Per-browser read failures are ignored so one locked or unsupported profile
    cannot hide a readable cookie in another browser.
    """
    rookiepy = _require_rookiepy()
    best_value: str | None = None
    best_browser: str | None = None
    best_exp = -1.0
    for name in _BROWSER_READERS:
        reader = getattr(rookiepy, name, None)
        if reader is None:
            continue
        try:
            cookies = reader([EMA_COOKIE_DOMAIN])
        except Exception:  # noqa: BLE001 -- an unreadable browser is skipped
            continue
        for cookie in cookies:
            if cookie.get("name") != CLEARANCE_NAME:
                continue
            expiry = _expires_seconds(cookie.get("expires"))
            if expiry > best_exp:
                best_exp = expiry
                best_value = cookie.get("value")
                best_browser = name
    return best_value, best_browser


def detected_browsers() -> list[str]:
    """Return browser profiles that rookiepy can read on this machine."""
    rookiepy = _require_rookiepy()
    found = []
    for name in _BROWSER_READERS:
        reader = getattr(rookiepy, name, None)
        if reader is None:
            continue
        try:
            reader([EMA_COOKIE_DOMAIN])
        except Exception:  # noqa: BLE001
            continue
        found.append(name)
    return found


def recommend_line() -> str:
    """Return a one-line browser transparency and recommendation message."""
    found = detected_browsers()
    seen = ", ".join(found) if found else "none"
    return (
        "Firefox recommended for solving the EMA challenge; "
        f"detected readable cookie caches for: {seen}"
    )


def build_cookie_jar(value: str | None) -> http.cookiejar.CookieJar:
    """Build a mutable jar carrying only the EMA clearance cookie."""
    jar = http.cookiejar.CookieJar()
    if not value:
        return jar
    jar.set_cookie(
        http.cookiejar.Cookie(
            version=0,
            name=CLEARANCE_NAME,
            value=value,
            port=None,
            port_specified=False,
            domain="www.ema.europa.eu",
            domain_specified=True,
            domain_initial_dot=False,
            path="/",
            path_specified=True,
            secure=True,
            expires=None,
            discard=True,
            comment=None,
            comment_url=None,
            rest={"HttpOnly": None},
            rfc2109=False,
        )
    )
    return jar


def clearance_value(cookie_jar: http.cookiejar.CookieJar) -> str | None:
    """Return the ``ema_sg`` value currently stored in a cookie jar."""
    for cookie in cookie_jar:
        if cookie.name == CLEARANCE_NAME:
            return cookie.value
    return None


def opener_clearance_value(opener) -> str | None:
    """Return the ``ema_sg`` value attached through an opener's cookie handler."""
    for handler in getattr(opener, "handlers", []):
        jar = getattr(handler, "cookiejar", None)
        if jar is not None:
            value = clearance_value(jar)
            if value is not None:
                return value
    return None


def reseed_cookie_jar(
    cookie_jar: http.cookiejar.CookieJar,
    value: str,
) -> None:
    """Replace the jar contents in place so existing openers see the new cookie."""
    cookie_jar.clear()
    for cookie in build_cookie_jar(value):
        cookie_jar.set_cookie(cookie)


@dataclass
class ClearanceSession:
    """Mutable EMA clearance state shared by one long-running caller."""

    cookie_jar: http.cookiejar.CookieJar
    cookie_value: str | None = None
    cookie_browser: str | None = None

    @classmethod
    def from_browser(cls, *, load: CookieLoader | None = None) -> "ClearanceSession":
        """Harvest the freshest browser cookie and seed a long-lived jar."""
        loader = load or load_clearance
        value, browser = loader()
        return cls(build_cookie_jar(value), value, browser)

    def announce(self, *, write: Writer = print) -> None:
        """Report readable browsers and the clearance selected for this session."""
        write(recommend_line())
        if self.cookie_value:
            write(f"Using ema_sg clearance cookie from {self.cookie_browser}.")
        else:
            write(
                "No EMA clearance cookie found — you'll be prompted to solve "
                "the challenge if a request is gated."
            )

    def reseed(self, value: str, browser: str | None = None) -> None:
        """Replace the active cookie while preserving the jar object identity."""
        reseed_cookie_jar(self.cookie_jar, value)
        self.cookie_value = value
        self.cookie_browser = browser

    def recover(
        self,
        challenge: ChallengeRequired,
        *,
        challenge_url: str | None = None,
        confirm_gate: GateConfirmation | None = None,
        load: CookieLoader | None = None,
        open_browser: BrowserOpener | None = None,
        read_input: InputReader | None = None,
        write: Writer = print,
        clear_progress: ProgressClearer | None = None,
    ) -> ChallengeResult:
        """Recover from a challenge and tell the caller whether to retry or stop.

        The caller owns request and pipeline control. This method owns only the
        cookie/challenge state machine and never advances a row or commits output.
        """
        loader = load or load_clearance
        browser_open = open_browser or webbrowser.open
        input_reader = read_input or builtins.input

        # Tier 1: the browser may already hold a newer cookie than the failed one.
        new_value, new_browser = loader()
        if new_value and new_value != challenge.cookie_value:
            self.reseed(new_value, new_browser)
            write(
                f"Antibot HTTP {challenge.status} — picked up a fresher ema_sg "
                "from the browser; retrying without prompting."
            )
            return ChallengeResult(ChallengeAction.RETRY)

        # Tier 2: document callers can establish whether the failure is a real,
        # cookie-scoped gate before interrupting an unattended run.
        if confirm_gate is not None:
            verdict = confirm_gate()
            if verdict is GateVerdict.NOT_GATE:
                reason = (
                    f"HTTP {challenge.status} on this document, but another "
                    "document still downloads successfully; treating it as "
                    "document-specific"
                )
                write(reason)
                return ChallengeResult(ChallengeAction.SKIP, reason)
            if verdict is GateVerdict.NO_PROBE:
                reason = (
                    f"HTTP {challenge.status} on the final pending document; no "
                    "other document was available to confirm a gate, treating it "
                    "as document-specific"
                )
                write(reason)
                return ChallengeResult(ChallengeAction.SKIP, reason)
            # GATE and INCONCLUSIVE both take the safe, interactive path.

        # Tier 3: surface the actual blocked endpoint and wait for a changed value.
        target = challenge_url or CHALLENGE_URL
        if clear_progress is not None:
            try:
                clear_progress()
            except Exception:  # noqa: BLE001 -- presentation must not block recovery
                pass
        write(
            f"EMA returned HTTP {challenge.status} — the antibot clearance "
            "cookie is missing or expired."
        )
        write(f"Opening the blocked EMA URL — solve the challenge there:\n  {target}")
        try:
            browser_open(target)
        except Exception:  # noqa: BLE001 -- headless callers can open the printed URL
            write("Could not open a browser automatically; open the URL above manually.")

        while True:
            answer = input_reader(
                "Solved it? Press Enter to retry (or 'q' to quit and resume later): "
            ).strip().lower()
            if answer == "q":
                return ChallengeResult(ChallengeAction.STOP)

            new_value, new_browser = loader()
            if not new_value:
                write(
                    "Still no clearance cookie found — solve the challenge, let "
                    "the browser settle (or close it), then press Enter again."
                )
                continue
            if new_value == challenge.cookie_value:
                write(
                    "Cookie hasn't changed yet — finish the challenge and let the "
                    "browser settle (or close it), then press Enter again."
                )
                continue

            self.reseed(new_value, new_browser)
            write(
                f"Picked up a fresh ema_sg cookie from {new_browser} — resuming."
            )
            return ChallengeResult(ChallengeAction.RETRY)
