"""Tests for the debug output written by request() and the public methods that use it."""

import base64
import io
import json
import logging
import urllib.error
from socket import timeout
from unittest.mock import MagicMock, patch

import pytest

from mixpanel_utils import MixpanelUtils

_USERNAME = "test.a12345.mp-service-account"
_PASSWORD = "test123TEST123abc1234testing"
_ENCODED = base64.b64encode(f"{_USERNAME}:{_PASSWORD}".encode()).decode()


@pytest.fixture
def client():
    return MixpanelUtils(
        service_account_username=_USERNAME,
        service_account_password=_PASSWORD,
        project_id=1234567,
        token="test-project-token",
        debug=True,
        max_retries=3,
    )


@pytest.fixture
def debug_log(caplog):
    caplog.set_level(logging.DEBUG, logger=MixpanelUtils.LOGGER.name)
    return caplog


def _response(body=b"{}"):
    resp = MagicMock()
    resp.read.return_value = body
    resp.info.return_value.get.return_value = None
    return resp


def _logged_headers(caplog):
    prefix = "Request Headers: "
    found = [
        json.loads(r.getMessage()[len(prefix):])
        for r in caplog.records
        if r.getMessage().startswith(prefix)
    ]
    assert found, "no request headers line was logged"
    return found


def _assert_no_service_account_values(caplog):
    text = caplog.text
    assert _ENCODED not in text
    assert _PASSWORD not in text
    for headers in _logged_headers(caplog):
        assert headers["Authorization"] == "<redacted>"


# ──────────────────────────────────────────────────────────────────────────────
# Header placeholder helper
# ──────────────────────────────────────────────────────────────────────────────

@pytest.mark.parametrize("name", [
    "Authorization",
    "authorization",
    "Proxy-Authorization",
    "Cookie",
    "X-Auth-Token",
    "X-Api-Key",
    "X-Client-Secret",
])
def test_headers_for_log_uses_placeholder(name):
    assert MixpanelUtils._headers_for_log({name: "value"}) == {name: "<redacted>"}


def test_headers_for_log_keeps_other_headers_and_input():
    headers = {"Content-Type": "application/json", "Accept-encoding": "gzip", "Authorization": "x"}
    logged = MixpanelUtils._headers_for_log(headers)
    assert logged == {
        "Content-Type": "application/json",
        "Accept-encoding": "gzip",
        "Authorization": "<redacted>",
    }
    assert headers["Authorization"] == "x"


# ──────────────────────────────────────────────────────────────────────────────
# request()
# ──────────────────────────────────────────────────────────────────────────────

def test_request_sends_real_authorization_header(client, debug_log):
    with patch("urllib.request.urlopen", return_value=_response()) as urlopen:
        client.request(client.formatted_api, ["engage"], {"a": 1}, "GET")

    sent = urlopen.call_args[0][0]
    assert sent.get_header("Authorization") == f"Basic {_ENCODED}"
    _assert_no_service_account_values(debug_log)


def test_request_debug_output_for_caller_supplied_headers(client, debug_log):
    headers = {"Proxy-Authorization": "Basic proxyvalue", "Accept-encoding": "gzip"}
    with patch("urllib.request.urlopen", return_value=_response()):
        client.request(client.raw_api, ["export"], {}, "GET", headers=headers)

    logged = _logged_headers(debug_log)[0]
    assert logged["Proxy-Authorization"] == "<redacted>"
    assert logged["Accept-encoding"] == "gzip"
    assert "proxyvalue" not in debug_log.text


# ──────────────────────────────────────────────────────────────────────────────
# Public methods
# ──────────────────────────────────────────────────────────────────────────────

def test_query_export_debug_output(client, debug_log):
    body = b'{"event": "a", "properties": {}}\n'
    with patch("urllib.request.urlopen", return_value=_response(body)):
        events = client.query_export({"from_date": "2024-01-01", "to_date": "2024-01-01"})

    assert events == [{"event": "a", "properties": {}}]
    _assert_no_service_account_values(debug_log)


def test_query_engage_debug_output(client, debug_log):
    body = json.dumps({"results": [], "session_id": "s1", "page": 0, "page_size": 1000, "total": 0}).encode()
    with patch("urllib.request.urlopen", return_value=_response(body)):
        client.query_engage()

    _assert_no_service_account_values(debug_log)


def test_query_jql_debug_output(client, debug_log):
    with patch("urllib.request.urlopen", return_value=_response(b"[1]")):
        assert client.query_jql("function main() { return [1]; }") == [1]

    _assert_no_service_account_values(debug_log)


def test_import_events_debug_output(client, debug_log):
    events = [{"event": "a", "properties": {"distinct_id": "1", "time": 1700000000}}]
    with patch("urllib.request.urlopen", return_value=_response(b'{"code": 200}')) as urlopen:
        client.import_events(events, timezone_offset=0)

    assert urlopen.called
    _assert_no_service_account_values(debug_log)


# ──────────────────────────────────────────────────────────────────────────────
# Retries and errors
# ──────────────────────────────────────────────────────────────────────────────

def _http_error(code):
    return urllib.error.HTTPError(
        "https://mixpanel.com/api/2.0/jql", code, "Server Error", {}, io.BytesIO(b"error body")
    )


@pytest.mark.parametrize("first_failure", [
    _http_error(503),
    urllib.error.URLError("unreachable"),
    timeout("timed out"),
], ids=["http-5xx", "url-error", "timeout"])
def test_retry_debug_output(client, debug_log, first_failure):
    with patch("urllib.request.urlopen", side_effect=[first_failure, _response(b"[]")]):
        client.query_jql("function main() { return []; }")

    assert len(_logged_headers(debug_log)) == 2
    _assert_no_service_account_values(debug_log)


def test_http_4xx_error_output(client, debug_log):
    with patch("urllib.request.urlopen", side_effect=_http_error(400)):
        client.request(client.formatted_api, ["jql"], {"script": "x"}, "POST")

    assert "HTTP Error Code: 400" in debug_log.text
    _assert_no_service_account_values(debug_log)


def test_max_retries_output(client, debug_log):
    with patch("urllib.request.urlopen", side_effect=urllib.error.URLError("unreachable")):
        with pytest.raises(BaseException):
            client.request(client.formatted_api, ["jql"], {"script": "x"}, "POST")

    assert "Maximum retries reached" in debug_log.text
    _assert_no_service_account_values(debug_log)
