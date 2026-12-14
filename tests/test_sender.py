"""
Unit tests for the sender sample application.
"""

import asyncio
from contextlib import redirect_stdout
from http import HTTPStatus

import aiohttp
import pytest

from samples import sender


def test_sender_relay_url(namespace, path):
    assert sender.get_relay_url() == f"https://{namespace}/{path}"


def test_sender_uses_sdk_connection_string_format(monkeypatch):
    monkeypatch.setenv("relay-python", "endpoint=sb://example.servicebus.windows.net/; entitypath=demo")
    assert sender.get_relay_url() == "https://example.servicebus.windows.net/demo"


@pytest.fixture
def http_session(mocker):
    session = mocker.MagicMock()
    session.__aenter__.return_value = session
    mocker.patch("aiohttp.ClientSession", return_value=session)
    return session


@pytest.mark.asyncio
@pytest.mark.parametrize("status, body, error", [
    (200, "<h1>Hello World!</h1>", None),
    (404, "<h1>Hello World!</h1>", "404"),
    (401, "", "anonymous sender access"),
    (200, "<h1>Some other listener</h1>", "Hello World!"),
])
async def test_sender_checks_anonymous_response(http_session, status, body, error, capsys):
    response = http_session.get.return_value.__aenter__.return_value
    response.status = status
    response.reason = HTTPStatus(status).phrase
    response.headers = {"Content-Type": "text/html"}
    response.text.return_value = body

    assert await sender.main() == (1 if error else 0)
    http_session.get.assert_called_once()
    assert http_session.get.call_args.args == (sender.get_relay_url(),)
    assert "ServiceBusAuthorization" not in http_session.get.call_args.kwargs.get("headers", {})
    output = capsys.readouterr()
    if error:
        assert error in output.err
    else:
        assert body in output.out


@pytest.mark.asyncio
async def test_sender_checks_original_body_on_cp1252(http_session, cp1252_stdout):
    response = http_session.get.return_value.__aenter__.return_value
    response.status = 200
    response.reason = "OK"
    response.headers = {"Content-Type": "text/html; charset=utf-8"}
    response.text.return_value = "<h1>Hello World!</h1> \u4e16\u754c"

    with redirect_stdout(cp1252_stdout):
        assert await sender.main() == 0
    assert b"<h1>Hello World!</h1> \\u4e16\\u754c" in cp1252_stdout.buffer.getvalue()


@pytest.mark.asyncio
@pytest.mark.parametrize("error", [aiohttp.ClientConnectionError("offline"), asyncio.TimeoutError()])
async def test_sender_cli_exits_on_transport_failure(http_session, error, capsys, run_sample_cli):
    http_session.get.side_effect = error
    assert await run_sample_cli("sender.py") == 1
    assert capsys.readouterr().err
