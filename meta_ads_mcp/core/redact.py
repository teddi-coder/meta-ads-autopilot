"""Keep secrets out of tool output and logs.

Meta's Graph API echoes the request's ``access_token`` (and ``appsecret_proof``)
back inside pagination links (``paging.next`` / ``paging.previous``), and
httpx puts the full request URL, token included, into error objects and its
own log lines. Without scrubbing, the token reaches the MCP client in tool
output and lands in server logs (Fly). Uvicorn's access log also prints the
``?key=<AUTH_TOKEN>`` the claude.ai connector puts in the URL.

``redact()`` scrubs any string, dict or list; ``install_log_redaction()``
scrubs every log record before any handler formats it.
"""

from __future__ import annotations

import logging
import re
import threading
from typing import Any, Iterable, Optional

REDACTED = "REDACTED"

# Query-string / form parameters whose values are secrets.
SENSITIVE_PARAMS = (
    "access_token",
    "appsecret_proof",
    "client_secret",
    "fb_exchange_token",
    "input_token",
    "refresh_token",
    "code",
    "key",
)

# Dict / JSON keys whose values are secrets (as they appear in reprs or JSON).
SENSITIVE_KEYS = (
    "access_token",
    "appsecret_proof",
    "client_secret",
    "fb_exchange_token",
    "refresh_token",
    "authorization",
    "x-pipeboard-token",
    "x-meta-access-token",
)

_PARAM_ALT = "|".join(re.escape(p) for p in SENSITIVE_PARAMS)
# ?access_token=..., &access_token=..., and the URL-encoded forms
# (%3Faccess_token%3D..., %26access_token%3D...) found in nested URLs.
_QUERY_RE = re.compile(
    rf"((?:[?&]|%3[Ff]|%26)(?:{_PARAM_ALT})(?:=|%3[Dd]))[^&#%\s\"'<>\\]+",
    re.IGNORECASE,
)
# A bare "access_token=..." at the start of a string or after whitespace
# (e.g. a urlencoded POST body in an error message). Only the unambiguous
# token names, so ordinary words like "key=" in prose are left alone.
_BARE_RE = re.compile(
    r"((?:^|(?<=[\s(,;]))(?:access_token|appsecret_proof|client_secret|fb_exchange_token)=)[^&#%\s\"'<>\\]+",
    re.IGNORECASE,
)
_KEY_ALT = "|".join(re.escape(k) for k in SENSITIVE_KEYS)
# 'access_token': 'EAAB...'  /  "access_token": "EAAB..."
_KV_RE = re.compile(
    rf"""((['"])(?:{_KEY_ALT})\2\s*:\s*(['"]))(?:(?!\3).)+""",
    re.IGNORECASE,
)
_BEARER_RE = re.compile(r"(Bearer\s+)[A-Za-z0-9._~+/=-]{8,}", re.IGNORECASE)

# Exact secret values seen at runtime (tokens, proofs, AUTH_TOKEN), so they are
# scrubbed wherever they appear, even outside a recognisable parameter.
_known_secrets: set[str] = set()
_lock = threading.Lock()
_MIN_SECRET_LEN = 12


def register_secret(value: Optional[str]) -> None:
    """Remember a secret value so redact() replaces it wherever it appears."""
    if value and isinstance(value, str) and len(value) >= _MIN_SECRET_LEN:
        with _lock:
            _known_secrets.add(value)


def _redact_str(text: str, extra: Iterable[str] = ()) -> str:
    if not text:
        return text
    with _lock:
        secrets = set(_known_secrets)
    secrets.update(s for s in extra if s and len(s) >= _MIN_SECRET_LEN)
    # Longest first so a secret containing another is replaced whole.
    for secret in sorted(secrets, key=len, reverse=True):
        if secret in text:
            text = text.replace(secret, REDACTED)
    text = _QUERY_RE.sub(rf"\1{REDACTED}", text)
    text = _BARE_RE.sub(rf"\1{REDACTED}", text)
    text = _KV_RE.sub(rf"\1{REDACTED}", text)
    text = _BEARER_RE.sub(rf"\1{REDACTED}", text)
    return text


def redact(value: Any, extra: Iterable[str] = ()) -> Any:
    """Return a copy of value with secrets scrubbed (str, dict, list, tuple)."""
    extra = tuple(extra)
    if isinstance(value, str):
        return _redact_str(value, extra)
    if isinstance(value, dict):
        out = {}
        for k, v in value.items():
            if isinstance(k, str) and k.lower() in SENSITIVE_KEYS and isinstance(v, str):
                out[k] = REDACTED
            else:
                out[k] = redact(v, extra)
        return out
    if isinstance(value, list):
        return [redact(v, extra) for v in value]
    if isinstance(value, tuple):
        return tuple(redact(v, extra) for v in value)
    return value


_installed = False


def install_log_redaction() -> None:
    """Scrub secrets from every log record, whichever logger or handler.

    Uses the record factory so it covers loggers and handlers created later
    (uvicorn, httpx, mcp). Also quiets httpx/httpcore, whose INFO lines print
    full request URLs.
    """
    global _installed
    if _installed:
        return
    _installed = True

    old_factory = logging.getLogRecordFactory()

    def factory(*args, **kwargs):
        record = old_factory(*args, **kwargs)
        try:
            # Scrub msg and args separately rather than collapsing them:
            # some formatters (uvicorn's access log) read record.args.
            if isinstance(record.msg, str):
                record.msg = _redact_str(record.msg)
            else:
                record.msg = _redact_str(str(record.msg))
            if isinstance(record.args, (tuple, dict)):
                record.args = redact(record.args)
            if record.exc_info and not record.exc_text:
                record.exc_text = _redact_str(
                    logging.Formatter().formatException(record.exc_info)
                )
        except Exception:
            pass
        return record

    logging.setLogRecordFactory(factory)

    for noisy in ("httpx", "httpcore"):
        logging.getLogger(noisy).setLevel(logging.WARNING)
