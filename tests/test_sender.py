"""
Unit tests for the sender sample application.
"""

import asyncio
import runpy
import sys
from http import HTTPStatus
from pathlib import Path

import aiohttp
import pytest


# Add samples directory to path
samples_dir = Path(__file__).parent.parent / "samples"
sys.path.insert(0, str(samples_dir))


def test_sender_imports():
    """Test that sender module can be imported."""
    import sender
    assert sender is not None


def test_sender_relay_url():
    """Test that RELAY_URL is correctly configured."""
    import sender
    assert sender.RELAY_URL.startswith("https://")
    assert ".servicebus.windows.net/" in sender.RELAY_URL


def test_sender_main_function_exists():
    """Test that main() function is defined."""
    import sender
    assert hasattr(sender, "main")
    assert callable(sender.main)


def test_sender_uses_sdk_connection_string_format(monkeypatch):
    import sender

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
    import sender

    response = http_session.get.return_value.__aenter__.return_value
    response.status = status
    response.reason = HTTPStatus(status).phrase
    response.headers = {"Content-Type": "text/html"}
    response.text.return_value = body

    assert await sender.main() == (1 if error else 0)
    http_session.get.assert_called_once()
    assert http_session.get.call_args.args == (sender.RELAY_URL,)
    assert "ServiceBusAuthorization" not in http_session.get.call_args.kwargs.get("headers", {})
    output = capsys.readouterr()
    if error:
        assert error in output.err
    else:
        assert body in output.out


@pytest.mark.parametrize("error", [aiohttp.ClientConnectionError("offline"), asyncio.TimeoutError()])
def test_sender_cli_exits_on_transport_failure(http_session, error, capsys, monkeypatch):
    http_session.get.side_effect = error
    monkeypatch.setattr(sys, "path", sys.path.copy())
    with pytest.raises(SystemExit) as exc_info:
        runpy.run_path(str(samples_dir / "sender.py"), run_name="__main__")
    assert exc_info.value.code == 1
    assert capsys.readouterr().err
