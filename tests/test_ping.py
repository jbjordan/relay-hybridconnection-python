"""Unit tests for ping/keepalive functionality in HybridConnectionListener."""

import asyncio
import pytest
from unittest.mock import AsyncMock, patch
from websockets.exceptions import ConnectionClosedError

from hybrid_connection.listener import HybridConnectionListener
from hybrid_connection.token_provider import TokenProvider
from tests import idle_websocket


@pytest.fixture
def listener():
    """Create a listener for testing."""
    token_provider = TokenProvider("test-key", "dGVzdC1rZXk=")
    return HybridConnectionListener("sb://test.servicebus.windows.net/test", token_provider)


@pytest.mark.asyncio
@pytest.mark.timeout(5)
async def test_ping_task_starts_on_open(listener):
    """Test that ping task is started when listener opens."""
    with patch('hybrid_connection.listener.websockets.connect', new_callable=AsyncMock) as mock_connect:
        mock_ws = AsyncMock()
        
        # Return accept message once, then block on recv() forever
        accept_received = [False]
        async def mock_recv():
            if not accept_received[0]:
                accept_received[0] = True
                return '{"type": "accept", "address": "test"}'
            # Block forever (simulating waiting for more messages)
            await asyncio.Event().wait()
        
        mock_ws.recv = mock_recv
        mock_ws.close = AsyncMock()
        
        # Mock ping to return a completed future
        async def mock_ping():
            future = asyncio.Future()
            future.set_result(None)
            return future
        
        mock_ws.ping = mock_ping
        mock_connect.return_value = mock_ws
        
        try:
            await listener.open()
            
            # Give it a brief moment to start tasks
            await asyncio.sleep(0.01)
            
            # Verify ping task was created
            assert listener._ping_task is not None
            assert not listener._ping_task.done()
        finally:
            await listener.close()


@pytest.mark.asyncio
@pytest.mark.timeout(5)
async def test_ping_task_cancelled_on_close(listener):
    """Test that ping task is cancelled when listener closes."""
    with patch('hybrid_connection.listener.websockets.connect', new_callable=AsyncMock) as mock_connect:
        mock_ws = AsyncMock()
        
        # Return accept message once, then block on recv() forever
        accept_received = [False]
        async def mock_recv():
            if not accept_received[0]:
                accept_received[0] = True
                return '{"type": "accept", "address": "test"}'
            await asyncio.Event().wait()
        
        mock_ws.recv = mock_recv
        mock_ws.close = AsyncMock()
        
        # Mock ping to return a completed future
        async def mock_ping():
            future = asyncio.Future()
            future.set_result(None)
            return future
        
        mock_ws.ping = mock_ping
        mock_connect.return_value = mock_ws
        
        try:
            await listener.open()
            
            # Give it a brief moment to start tasks
            await asyncio.sleep(0.01)
            
            ping_task = listener._ping_task
            assert ping_task is not None
        finally:
            await listener.close()
        
        # Verify ping task was cancelled
        assert ping_task.done()


@pytest.mark.asyncio
@pytest.mark.timeout(10)
async def test_ping_sent_periodically(listener):
    """Test that ping messages are sent at regular intervals."""
    # Set a shorter ping interval for testing
    listener._ping_interval = 0.1
    
    ping_calls = []
    
    async def mock_ping():
        ping_calls.append(asyncio.get_event_loop().time())
        future = asyncio.Future()
        future.set_result(None)
        return future
    
    with patch('hybrid_connection.listener.websockets.connect', new_callable=AsyncMock) as mock_connect:
        mock_ws = AsyncMock()
        
        # Return accept message once, then block on recv() forever
        accept_received = [False]
        async def mock_recv():
            if not accept_received[0]:
                accept_received[0] = True
                return '{"type": "accept", "address": "test"}'
            await asyncio.Event().wait()
        
        mock_ws.recv = mock_recv
        mock_ws.close = AsyncMock()
        mock_ws.ping = mock_ping
        mock_connect.return_value = mock_ws
        
        try:
            await listener.open()
            
            # Wait for multiple ping intervals
            await asyncio.sleep(0.35)
        finally:
            await listener.close()
        
        # Verify multiple pings were sent
        assert len(ping_calls) >= 2


@pytest.mark.asyncio
@pytest.mark.timeout(10)
async def test_ping_stops_when_offline(listener):
    """Test that ping loop stops when listener goes offline."""
    listener._ping_interval = 0.01
    websocket = idle_websocket()
    ping_sent = asyncio.Event()
    pong = asyncio.get_running_loop().create_future()

    async def ping():
        ping_sent.set()
        return pong

    websocket.ping.side_effect = ping
    with patch("websockets.connect", new=AsyncMock(return_value=websocket)):
        try:
            await listener.open()
            await asyncio.wait_for(ping_sent.wait(), timeout=1)
            listener._is_online = False
            pong.set_result(None)
            await asyncio.wait_for(listener._ping_task, timeout=1)
            websocket.ping.assert_awaited_once()
        finally:
            await listener.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure", [
    TimeoutError("No pong"), OSError("Socket lost"), ConnectionClosedError(None, None),
])
async def test_failed_ping_retires_connection_and_stops_reader(listener, failure):
    listener._ping_interval = 0.01
    websocket = idle_websocket()
    websocket.ping.side_effect = failure
    offline = asyncio.Event()
    listener.on_offline = offline.set
    retired = asyncio.Event()
    websocket.close.side_effect = retired.set

    with patch(
        "hybrid_connection.listener.websockets.connect",
        new=AsyncMock(return_value=websocket),
    ):
        try:
            await listener.open()
            reader = listener._receive_task
            renewal = listener._token_renewal_task
            await asyncio.wait_for(retired.wait(), timeout=1)
            websocket.ping.assert_awaited_once()
            assert offline.is_set()
            assert not listener.is_online
            assert reader.done()
            assert renewal.done()
            websocket.close.assert_awaited_once()
        finally:
            await listener.close()
