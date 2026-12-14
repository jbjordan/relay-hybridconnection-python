"""Tests for the Hello World sample and both listeners' disconnect handling."""

import asyncio
from contextlib import redirect_stdout
from unittest.mock import AsyncMock

import pytest

from hybrid_connection import (
    HybridConnectionListener,
    RelayedHttpListenerContext,
    RelayedHttpListenerRequest,
    RelayError,
    RetryPolicy,
)
from samples import hello_world_listener, websocket_listener


def test_html_response_is_valid_html():
    """Test that the HTML response is valid HTML."""
    html = hello_world_listener.HTML_RESPONSE
    assert '<!DOCTYPE html>' in html
    assert '<html>' in html
    assert '</html>' in html
    assert '<body>' in html
    assert '</body>' in html
    assert '<h1>Hello World!</h1>' in html
    assert 'ralph loop' in html


@pytest.mark.asyncio
async def test_hello_world_serves_unicode_request_on_cp1252(mocker, cp1252_stdout, connection_string):
    context = RelayedHttpListenerContext(RelayedHttpListenerRequest("GET", "/\u4e16\u754c"))
    listener = AsyncMock(last_error=None)

    async def request_then_stop():
        await listener.request_handler(context)
        listener.on_stopped()

    listener.open.side_effect = request_then_stop
    create = mocker.patch.object(
        HybridConnectionListener, "from_connection_string", return_value=listener
    )
    with redirect_stdout(cp1252_stdout):
        await asyncio.wait_for(hello_world_listener.main(), timeout=2)

    create.assert_called_once_with(connection_string)
    listener.close.assert_awaited_once()
    assert context.response.is_closed
    assert context.response.status_code == 200
    assert context.response.headers["Content-Type"] == "text/html; charset=utf-8"
    assert context.response.get_body() == hello_world_listener.HTML_RESPONSE.encode("utf-8")


@pytest.mark.asyncio
@pytest.mark.parametrize("filename", [
    "hello_world_listener.py", "sender.py", "websocket_listener.py", "websocket_sender.py",
])
async def test_sample_cli_reports_missing_configuration(filename, run_sample_cli, monkeypatch):
    monkeypatch.delenv("relay-python")
    message = await run_sample_cli(filename)
    assert "relay-python" in message


@pytest.mark.asyncio
@pytest.mark.parametrize("sample", [hello_world_listener, websocket_listener])
async def test_sample_listener_retries_then_reports_terminal_error(sample, mocker):
    first, second = AsyncMock(), AsyncMock()
    first.recv.side_effect = ConnectionError("temporary disconnect")
    second.recv.side_effect = RelayError("listener stopped", is_transient=False)
    mocker.patch("websockets.connect", new=AsyncMock(side_effect=[first, second]))
    mocker.patch.object(RetryPolicy, "delay", return_value=0)

    with pytest.raises(RelayError, match="listener stopped"):
        await asyncio.wait_for(sample.main(), timeout=2)
    first.close.assert_awaited_once()
    second.close.assert_awaited_once()
