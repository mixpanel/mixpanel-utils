"""Tests for the debug output written by request()."""

import base64
import json
import logging
from unittest.mock import MagicMock, patch

from mixpanel_utils import MixpanelUtils

_USERNAME = "test.a12345.mp-service-account"
_PASSWORD = "test123TEST123abc1234testing"


def _client():
    return MixpanelUtils(
        service_account_username=_USERNAME,
        service_account_password=_PASSWORD,
        project_id=1234567,
    )


def _fake_response():
    resp = MagicMock()
    resp.read.return_value = b"{}"
    return resp


def _logged_headers(caplog):
    prefix = "Request Headers: "
    for record in caplog.records:
        message = record.getMessage()
        if message.startswith(prefix):
            return json.loads(message[len(prefix):])
    raise AssertionError("no request headers line was logged")


def test_request_headers_debug_log_omits_authorization_value(caplog):
    client = _client()
    encoded = base64.b64encode(f"{_USERNAME}:{_PASSWORD}".encode()).decode()

    with patch("urllib.request.urlopen", return_value=_fake_response()) as urlopen, \
            caplog.at_level(logging.DEBUG, logger=MixpanelUtils.LOGGER.name):
        client.request(client.formatted_api, ["engage"], {"a": 1}, "GET")

    log_text = caplog.text
    assert _logged_headers(caplog)["Authorization"] == "<redacted>"
    assert encoded not in log_text
    assert _PASSWORD not in log_text

    # The request itself still carries the real header.
    sent = urlopen.call_args[0][0]
    assert sent.get_header("Authorization") == f"Basic {encoded}"


def test_request_headers_debug_log_keeps_other_headers(caplog):
    client = _client()

    with patch("urllib.request.urlopen", return_value=_fake_response()), \
            caplog.at_level(logging.DEBUG, logger=MixpanelUtils.LOGGER.name):
        client.request(
            client.import_api, ["import"], {"data": b"[]"}, "POST"
        )

    assert _logged_headers(caplog)["Content-Type"] == "application/json"
