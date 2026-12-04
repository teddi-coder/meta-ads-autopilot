"""The Meta access token must never reach tool output or logs.

Meta echoes access_token and appsecret_proof back in paging.next /
paging.previous, and httpx puts the full request URL (token included) into
errors and log lines. These tests feed realistic Graph API responses through
the real request layer, with only the HTTP transport faked.
"""

import io
import json
import logging
from unittest.mock import patch

import httpx
import pytest

from meta_ads_mcp.core import api
from meta_ads_mcp.core.redact import (
    REDACTED,
    install_log_redaction,
    redact,
    register_secret,
)

TOKEN = "EAABfakeTokenForTests0123456789abcdef"
PROOF = "f" * 64
GRAPH = "https://graph.facebook.com/v24.0"


def paging_url(after: str, before: str = "") -> str:
    url = (
        f"{GRAPH}/act_123/campaigns?fields=id%2Cname&limit=2"
        f"&access_token={TOKEN}&appsecret_proof={PROOF}&after={after}"
    )
    return url + (f"&before={before}" if before else "")


def campaigns_page():
    return {
        "data": [{"id": "1", "name": "One"}, {"id": "2", "name": "Two"}],
        "paging": {
            "cursors": {"before": "QVFIUmJ", "after": "QVFIUkx"},
            "next": paging_url("QVFIUkx"),
            "previous": paging_url("QVFIUmJ", before="QVFIUmJ"),
        },
    }


# ── redact() ───────────────────────────────────────────────────────────────


class TestRedact:
    def test_paging_urls_lose_token_and_proof_but_keep_cursor(self):
        out = redact(campaigns_page())
        for key in ("next", "previous"):
            url = out["paging"][key]
            assert TOKEN not in url
            assert PROOF not in url
            assert f"access_token={REDACTED}" in url
            assert f"appsecret_proof={REDACTED}" in url
            assert "after=" in url and "limit=2" in url
        assert out["paging"]["cursors"] == {"before": "QVFIUmJ", "after": "QVFIUkx"}
        assert out["data"][0]["name"] == "One"

    def test_does_not_mutate_input(self):
        page = campaigns_page()
        redact(page)
        assert TOKEN in page["paging"]["next"]

    def test_url_encoded_nested_url(self):
        text = f"https://example.com/r?u=https%3A%2F%2Fgraph.facebook.com%2Fme%3Faccess_token%3D{TOKEN}%26x%3D1"
        out = redact(text)
        assert TOKEN not in out
        assert "%26x%3D1" in out

    def test_dict_repr_and_json_forms(self):
        assert TOKEN not in redact(str({"access_token": TOKEN, "expires_in": 5}))
        assert TOKEN not in redact(json.dumps({"access_token": TOKEN}))
        assert redact({"access_token": TOKEN, "id": "7"}) == {"access_token": REDACTED, "id": "7"}

    def test_bearer_header_and_bare_form_body(self):
        assert TOKEN not in redact(f"Authorization: Bearer {TOKEN}")
        assert TOKEN not in redact(f"body was access_token={TOKEN}&name=x")

    def test_known_secret_anywhere(self):
        secret = "zzKnownSecretValue123456"
        register_secret(secret)
        assert secret not in redact(f"Invalid OAuth token {secret} for user")

    def test_extra_secret_argument(self):
        other = "anotherSecretValue98765"
        assert other not in redact(f"weird {other} text", extra=[other])

    def test_ordinary_content_untouched(self):
        page = {
            "data": [{"name": "Spring sale", "image_url": "https://scontent.xx.fbcdn.net/v/t45/abc.jpg?stp=dst&oh=00_AY&oe=6555"}],
            "summary": "the key to growth is reach",
        }
        assert redact(page) == page

    def test_non_string_values_pass_through(self):
        assert redact({"n": 1, "f": 1.5, "b": True, "x": None}) == {"n": 1, "f": 1.5, "b": True, "x": None}


# ── make_api_request() with a faked transport ─────────────────────────────


def _fake_client(handler):
    real = httpx.AsyncClient

    def factory(*args, **kwargs):
        kwargs["transport"] = httpx.MockTransport(handler)
        return real(*args, **kwargs)

    return patch.object(api.httpx, "AsyncClient", side_effect=factory)


@pytest.fixture
def app_secret(monkeypatch):
    monkeypatch.setenv("META_APP_SECRET", "test-app-secret")


class TestMakeApiRequest:
    @pytest.mark.asyncio
    async def test_success_payload_paging_is_scrubbed(self, app_secret):
        seen = {}

        def handler(request):
            seen["url"] = str(request.url)
            body = campaigns_page()
            # Meta echoes the real token and proof from the request.
            proof = request.url.params["appsecret_proof"]
            body["paging"]["next"] = body["paging"]["next"].replace(PROOF, proof)
            return httpx.Response(200, json=body)

        with _fake_client(handler):
            data = await api.make_api_request("act_123/campaigns", TOKEN, {"limit": 2})

        # The token still goes to Meta...
        assert TOKEN in seen["url"]
        # ...but never comes back out.
        dumped = json.dumps(data)
        assert TOKEN not in dumped
        assert "appsecret_proof=" + REDACTED in data["paging"]["next"]
        assert "after=QVFIUkx" in data["paging"]["next"]
        assert data["data"][1]["id"] == "2"

    @pytest.mark.asyncio
    async def test_http_error_object_is_scrubbed(self, app_secret):
        def handler(request):
            return httpx.Response(
                400,
                json={"error": {"message": "Unsupported get request.", "code": 100, "type": "GraphMethodException"}},
            )

        with _fake_client(handler):
            data = await api.make_api_request("act_123/nope", TOKEN, {})

        dumped = json.dumps(data)
        assert TOKEN not in dumped
        assert "access_token=" + REDACTED in data["error"]["full_response"]["request_url"]
        assert data["error"]["details"]["error"]["code"] == 100

    @pytest.mark.asyncio
    async def test_non_json_body_is_scrubbed(self):
        def handler(request):
            return httpx.Response(200, text=f"echo {request.url}")

        with _fake_client(handler):
            data = await api.make_api_request("me", TOKEN, {})

        assert TOKEN not in json.dumps(data)

    @pytest.mark.asyncio
    async def test_transport_exception_is_scrubbed(self):
        def handler(request):
            raise httpx.ConnectError(f"failed {request.url}", request=request)

        with _fake_client(handler):
            data = await api.make_api_request("me", TOKEN, {})

        assert TOKEN not in json.dumps(data)


# ── a real tool, end to end ───────────────────────────────────────────────


class TestToolOutput:
    @pytest.mark.asyncio
    async def test_get_campaigns_output_has_no_token(self):
        from meta_ads_mcp.core.campaigns import get_campaigns

        def handler(request):
            return httpx.Response(200, json=campaigns_page())

        with _fake_client(handler):
            out = await get_campaigns(account_id="act_123", access_token=TOKEN, limit=2)

        assert TOKEN not in out
        assert PROOF not in out
        parsed = json.loads(out)
        assert "after=QVFIUkx" in parsed["paging"]["next"]

    @pytest.mark.asyncio
    async def test_tool_returning_raw_url_text_is_scrubbed(self):
        @api.meta_api_tool
        async def leaky(access_token=None):
            return f"See {paging_url('abc')}"

        out = await leaky(access_token=TOKEN)
        assert TOKEN not in out

    @pytest.mark.asyncio
    async def test_tool_exception_is_scrubbed(self):
        @api.meta_api_tool
        async def boom(access_token=None):
            raise RuntimeError(f"bad url {paging_url('abc')}")

        out = await boom(access_token=TOKEN)
        assert TOKEN not in out


# ── logs ──────────────────────────────────────────────────────────────────


@pytest.fixture
def captured_log():
    install_log_redaction()
    stream = io.StringIO()
    handler = logging.StreamHandler(stream)
    handler.setFormatter(logging.Formatter("%(message)s"))
    log = logging.getLogger("redaction-test")
    log.addHandler(handler)
    log.setLevel(logging.DEBUG)
    log.propagate = False
    yield log, stream
    log.removeHandler(handler)


class TestLogs:
    def test_url_in_message_and_args(self, captured_log):
        log, stream = captured_log
        log.info(f"HTTP Request: GET {paging_url('a')}")
        log.info("HTTP Request: %s %s", "GET", paging_url("b"))
        out = stream.getvalue()
        assert TOKEN not in out and PROOF not in out
        assert out.count("access_token=" + REDACTED) == 2

    def test_exception_traceback(self, captured_log):
        log, stream = captured_log
        try:
            raise ValueError(f"boom {paging_url('c')}")
        except ValueError:
            log.exception("request failed")
        assert TOKEN not in stream.getvalue()

    def test_uvicorn_access_log_key_param(self, captured_log):
        from uvicorn.logging import AccessFormatter

        log, stream = captured_log
        auth_token = "connectorAuthToken-abcdef123456"
        register_secret(auth_token)
        log.handlers[0].setFormatter(AccessFormatter('%(client_addr)s - "%(request_line)s" %(status_code)s', use_colors=False))
        log.info('%s - "%s %s HTTP/%s" %d', "1.2.3.4:5", "POST", f"/mcp?key={auth_token}", "1.1", 200)
        out = stream.getvalue()
        assert auth_token not in out
        assert "/mcp?key=" + REDACTED in out
        assert "200" in out

    def test_httpx_info_logging_is_quiet(self):
        install_log_redaction()
        assert logging.getLogger("httpx").getEffectiveLevel() >= logging.WARNING
