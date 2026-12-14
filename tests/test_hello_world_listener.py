"""Tests for the Hello World sample and both listeners' disconnect handling."""

import asyncio
import os
import sys
from importlib import import_module
from unittest.mock import AsyncMock

import pytest

from hybrid_connection import RelayError, RetryPolicy

# Add samples directory to path
sys.path.insert(0, os.path.join(os.path.dirname(__file__), '..', 'samples'))


def test_hello_world_listener_imports():
    """Test that the hello_world_listener module can be imported."""
    try:
        import hello_world_listener
        assert hello_world_listener is not None
    except ImportError as e:
        pytest.fail(f"Failed to import hello_world_listener: {e}")


def test_connection_string_defined():
    """Test that CONNECTION_STRING is defined in the module."""
    import hello_world_listener
    assert hasattr(hello_world_listener, 'CONNECTION_STRING')
    assert hello_world_listener.CONNECTION_STRING.startswith('Endpoint=sb://')


def test_html_response_defined():
    """Test that HTML_RESPONSE is defined and contains expected content."""
    import hello_world_listener
    assert hasattr(hello_world_listener, 'HTML_RESPONSE')
    assert 'Hello World!' in hello_world_listener.HTML_RESPONSE
    assert 'ralph loop' in hello_world_listener.HTML_RESPONSE


def test_html_response_is_valid_html():
    """Test that the HTML response is valid HTML."""
    import hello_world_listener
    html = hello_world_listener.HTML_RESPONSE
    assert '<!DOCTYPE html>' in html
    assert '<html>' in html
    assert '</html>' in html
    assert '<body>' in html
    assert '</body>' in html


def test_main_function_exists():
    """Test that the main() function is defined."""
    import hello_world_listener
    assert hasattr(hello_world_listener, 'main')
    assert callable(hello_world_listener.main)


@pytest.mark.asyncio
async def test_listener_creation():
    """Test that a listener can be created from the connection string."""
    from hybrid_connection import HybridConnectionListener
    import hello_world_listener
    
    # This should not raise an error
    listener = HybridConnectionListener.from_connection_string(
        hello_world_listener.CONNECTION_STRING
    )
    assert listener is not None
    assert not listener.is_online


@pytest.mark.asyncio
@pytest.mark.parametrize("sample_name", ["hello_world_listener", "websocket_listener"])
async def test_sample_listener_retries_then_reports_terminal_error(sample_name, mocker):
    sample = import_module(sample_name)
    first, second = AsyncMock(), AsyncMock()
    first.recv.side_effect = ConnectionError("temporary disconnect")
    second.recv.side_effect = RelayError("listener stopped", is_transient=False)
    mocker.patch("websockets.connect", new=AsyncMock(side_effect=[first, second]))
    mocker.patch.object(RetryPolicy, "delay", return_value=0)

    with pytest.raises(RelayError, match="listener stopped"):
        await asyncio.wait_for(sample.main(), timeout=2)
    first.close.assert_awaited_once()
    second.close.assert_awaited_once()
