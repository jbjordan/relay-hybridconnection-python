"""Tests for automatic reconnection functionality."""

import pytest
import asyncio
from unittest.mock import AsyncMock, Mock, call, patch
import websockets

from hybrid_connection.listener import HybridConnectionListener
from hybrid_connection.options import RetryPolicy
from hybrid_connection.token_provider import TokenProvider
from tests import idle_websocket


@pytest.fixture
def token_provider():
    """Create a mock token provider."""
    return TokenProvider(
        key_name="test_key",
        shared_access_key="dGVzdF9zZWNyZXRfa2V5X3RoYXRfaXNfbG9uZ19lbm91Z2g="
    )


@pytest.fixture
def listener(token_provider):
    """Create a HybridConnectionListener instance."""
    return HybridConnectionListener(
        address="sb://test.servicebus.windows.net/test",
        token_provider=token_provider
    )


@pytest.mark.asyncio
async def test_reconnect_flag_set_on_open(listener):
    """Test that _should_reconnect is set to True when open() is called."""
    
    async def mock_connect(*args, **kwargs):
        mock_ws = AsyncMock()
        # After accept message, subsequent recv calls should raise CancelledError to simulate close
        mock_ws.recv = AsyncMock(side_effect=['{"type": "accept"}', asyncio.CancelledError()])
        return mock_ws
    
    with patch('websockets.connect', side_effect=mock_connect):
        await listener.open()
        await asyncio.sleep(0.1)  # Let tasks start
        assert listener._should_reconnect is True
        await listener.close()


@pytest.mark.asyncio
async def test_reconnect_flag_cleared_on_close(listener):
    """Test that _should_reconnect is set to False when close() is called."""
    
    async def mock_connect(*args, **kwargs):
        mock_ws = AsyncMock()
        # After accept message, subsequent recv calls should raise CancelledError to simulate close
        mock_ws.recv = AsyncMock(side_effect=['{"type": "accept"}', asyncio.CancelledError()])
        return mock_ws
    
    with patch('websockets.connect', side_effect=mock_connect):
        await listener.open()
        await asyncio.sleep(0.1)  # Let tasks start
        assert listener._should_reconnect is True
        
        await listener.close()
        assert listener._should_reconnect is False


@pytest.mark.asyncio
async def test_reconnect_on_connection_closed(listener):
    """Test that reconnection is triggered when WebSocket connection is closed."""
    # Track connection attempts
    connect_count = 0
    
    async def mock_connect(*args, **kwargs):
        nonlocal connect_count
        connect_count += 1
        
        mock_ws = AsyncMock()
        
        if connect_count == 1:
            # First connection: send accept then simulate disconnect
            mock_ws.recv = AsyncMock(
                side_effect=[
                    '{"type": "accept"}',  # Accept message
                    websockets.exceptions.ConnectionClosed(None, None)  # Then disconnect
                ]
            )
        else:
            # Subsequent connections: just send accept and raise CancelledError on further recv
            mock_ws.recv = AsyncMock(side_effect=['{"type": "accept"}', asyncio.CancelledError()])
        
        return mock_ws
    
    offline_count = 0
    online_count = 0
    
    def on_offline():
        nonlocal offline_count
        offline_count += 1
    
    def on_online():
        nonlocal online_count
        online_count += 1
    
    listener.on_offline = on_offline
    listener.on_online = on_online
    
    with patch('websockets.connect', side_effect=mock_connect):
        await listener.open()
        
        # Wait for initial connection and disconnect
        await asyncio.sleep(0.2)
        
        # Wait for reconnection attempt (1 second backoff)
        await asyncio.sleep(1.5)
        
        # Verify reconnection occurred
        assert connect_count >= 2, f"Expected at least 2 connection attempts, got {connect_count}"
        assert online_count >= 2, f"Expected at least 2 online events, got {online_count}"
        assert offline_count >= 1, f"Expected at least 1 offline event, got {offline_count}"
        
        await listener.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("previous_attempts, expected_delays", [
    (0, [1, 2, 4]),
    (5, [32, 60, 60]),
], ids=["exponential-backoff", "60-second-cap"])
async def test_reconnect_backoff(listener, previous_attempts, expected_delays):
    """Observe each retry delay without waiting for real time or random jitter."""
    listener.retry_policy = RetryPolicy(jitter=0)
    listener._should_reconnect = True
    listener._reconnect_attempt = previous_attempts
    attempts = [ConnectionError(), ConnectionError(), None]
    with (
        patch.object(listener, "_connect", side_effect=attempts) as connect,
        patch("hybrid_connection.listener.asyncio.sleep") as sleep,
    ):
        await listener._reconnect_loop()

    assert connect.await_count == 3
    assert sleep.await_args_list == [call(delay) for delay in expected_delays]


@pytest.mark.asyncio
async def test_reconnect_resets_attempt_counter_on_success(listener):
    """Test that reconnect attempt counter is reset after successful connection."""
    
    async def mock_connect(*args, **kwargs):
        mock_ws = AsyncMock()
        mock_ws.recv = AsyncMock(side_effect=['{"type": "accept"}', asyncio.CancelledError()])
        return mock_ws
    
    with patch('websockets.connect', side_effect=mock_connect):
        # Set a high reconnect attempt to test reset
        listener._reconnect_attempt = 5
        
        await listener.open()
        
        # Verify reconnect attempt counter is reset to 0 after successful connection
        assert listener._reconnect_attempt == 0
        
        await listener.close()


@pytest.mark.asyncio
async def test_no_reconnect_on_explicit_close(listener):
    """Test that no reconnection occurs after explicit close()."""
    connect_count = 0
    
    async def mock_connect(*args, **kwargs):
        nonlocal connect_count
        connect_count += 1
        
        mock_ws = AsyncMock()
        mock_ws.recv = AsyncMock(side_effect=['{"type": "accept"}', asyncio.CancelledError()])
        return mock_ws
    
    with patch('websockets.connect', side_effect=mock_connect):
        await listener.open()
        await asyncio.sleep(0.1)  # Let tasks start
        initial_count = connect_count
        
        await listener.close()
        
        # Wait to see if reconnection happens (it shouldn't)
        await asyncio.sleep(2)
        
        # Verify no additional connection attempts
        assert connect_count == initial_count


@pytest.mark.asyncio
async def test_reconnect_task_cancelled_on_close(listener):
    """Test that reconnect task is properly cancelled on close()."""
    # Create a scenario where reconnection is in progress
    async def mock_connect(*args, **kwargs):
        # Always fail to force reconnection loop
        raise ConnectionError("Connection failed")
    
    with patch('websockets.connect', side_effect=mock_connect):
        try:
            await listener.open()
        except ConnectionError:
            pass
        
        # Trigger a reconnection by simulating disconnect
        listener._should_reconnect = True
        listener._is_online = False
        listener._reconnect_task = asyncio.create_task(listener._reconnect_loop())
        
        # Wait a bit for reconnect task to start
        await asyncio.sleep(0.1)
        
        # Close should cancel the reconnect task
        await listener.close()
        
        # Verify task was cancelled
        assert listener._reconnect_task.cancelled() or listener._reconnect_task.done()


async def _cancel_tasks(tasks):
    for task in tasks:
        if task is not None and not task.done():
            task.cancel()
    await asyncio.gather(
        *(task for task in tasks if task is not None), return_exceptions=True
    )


@pytest.mark.asyncio
async def test_reconnect_retires_previous_control_channel(listener):
    first = idle_websocket()
    second = idle_websocket()
    disconnected = asyncio.get_running_loop().create_future()
    async def receive_until_disconnect():
        return await disconnected

    first.recv.side_effect = receive_until_disconnect
    reconnected = asyncio.Event()
    online_count = 0

    def on_online():
        nonlocal online_count
        online_count += 1
        if online_count == 2:
            reconnected.set()

    listener.on_online = on_online
    old_tasks = []
    with patch("websockets.connect", new=AsyncMock(side_effect=[first, second])):
        try:
            await listener.open()
            old_tasks = [
                listener._receive_task,
                listener._ping_task,
                listener._token_renewal_task,
            ]
            await asyncio.sleep(0)
            disconnected.set_exception(
                websockets.exceptions.ConnectionClosed(None, None)
            )
            await asyncio.wait_for(reconnected.wait(), timeout=3)

            assert all(task.done() for task in old_tasks)
            first.close.assert_awaited_once()
            assert listener._websocket is second
        finally:
            await listener.close()
            await _cancel_tasks(old_tasks)


@pytest.mark.asyncio
async def test_open_is_idempotent(listener):
    websocket = idle_websocket()
    original_tasks = []
    with patch("websockets.connect", new=AsyncMock(return_value=websocket)) as connect:
        try:
            await listener.open()
            original_tasks = [
                listener._receive_task,
                listener._ping_task,
                listener._token_renewal_task,
            ]
            await listener.open()
            connect.assert_awaited_once()
            assert original_tasks == [
                listener._receive_task,
                listener._ping_task,
                listener._token_renewal_task,
            ]
        finally:
            await listener.close()
            await _cancel_tasks(original_tasks)


@pytest.mark.asyncio
async def test_close_during_open_does_not_leave_a_live_connection(listener):
    connecting = asyncio.Event()
    finish_connecting = asyncio.Event()
    websocket = idle_websocket()

    async def connect(_url, **_kwargs):
        connecting.set()
        await finish_connecting.wait()
        return websocket

    with patch("websockets.connect", side_effect=connect):
        opening = asyncio.create_task(listener.open())
        await connecting.wait()
        closing = asyncio.create_task(listener.close())
        try:
            await asyncio.sleep(0)
            finish_connecting.set()
            await asyncio.wait_for(asyncio.gather(opening, closing), timeout=1)
            assert not listener.is_online
            assert listener._websocket is None
            websocket.close.assert_awaited_once()
        finally:
            finish_connecting.set()
            await _cancel_tasks([opening, closing])
            await listener.close()


@pytest.mark.asyncio
async def test_close_releases_all_pending_accepts(listener):
    waiters = [
        asyncio.create_task(listener.accept_connection()) for _ in range(3)
    ]
    try:
        await asyncio.sleep(0)
        await listener.close()
        done, pending = await asyncio.wait(waiters, timeout=0.2)
        assert not pending, "Closing the listener left accept_connection blocked"
        assert all(isinstance(task.exception(), ConnectionError) for task in done)
    finally:
        await _cancel_tasks(waiters)


@pytest.mark.asyncio
async def test_close_ends_connections_iterator(listener):
    iterator = listener.connections()
    waiter = asyncio.create_task(anext(iterator))
    try:
        await asyncio.sleep(0)
        await listener.close()
        done, pending = await asyncio.wait({waiter}, timeout=0.2)
        assert not pending, "Closing the listener left connections() blocked"
        assert isinstance(waiter.exception(), StopAsyncIteration)
    finally:
        await _cancel_tasks([waiter])
        await iterator.aclose()


@pytest.mark.asyncio
async def test_reopen_does_not_revive_previous_accept_waiters(listener):
    waiter = asyncio.create_task(listener.accept_connection())
    with patch("websockets.connect", new=AsyncMock(return_value=idle_websocket())):
        try:
            await asyncio.sleep(0)
            await listener.close()
            await listener.open()
            done, pending = await asyncio.wait({waiter}, timeout=0.2)
            assert not pending
            assert isinstance(waiter.exception(), ConnectionError)
            assert listener._pending_connections.empty()
        finally:
            await _cancel_tasks([waiter])
            await listener.close()


@pytest.mark.asyncio
async def test_callback_failure_during_open_does_not_prevent_retry(listener):
    first = idle_websocket()
    second = idle_websocket()
    listener.on_online = Mock(side_effect=RuntimeError("Online callback failed"))
    listener.on_offline = Mock(side_effect=ValueError("Offline callback failed"))

    with patch("websockets.connect", new=AsyncMock(side_effect=[first, second])) as connect:
        try:
            with pytest.raises(ValueError, match="Offline callback failed"):
                await listener.open()
            assert not listener._should_reconnect
            assert listener._websocket is None
            first.close.assert_awaited_once()

            listener.on_online = None
            listener.on_offline = None
            await listener.open()
            assert listener.is_online
            assert connect.await_count == 2
        finally:
            listener.on_offline = None
            await listener.close()


@pytest.mark.asyncio
async def test_handler_shutdown_does_not_reopen_a_response_socket(listener):
    listener._websocket = idle_websocket()
    handler_finished = asyncio.Event()

    async def handler(_context):
        await listener.close()
        handler_finished.set()

    listener.request_handler = handler
    with patch.object(
        listener, "_upgrade_response_to_rendezvous", new=AsyncMock()
    ) as upgrade:
        listener._spawn_dispatch(
            listener._handle_control_request(
                {
                    "id": "shutdown",
                    "method": "GET",
                    "requestTarget": "/",
                    "address": "wss://dc/p?sb-hc-action=request",
                },
                b"",
            )
        )
        await asyncio.wait_for(
            asyncio.gather(*listener._dispatch_tasks, return_exceptions=True),
            timeout=1,
        )
        assert handler_finished.is_set()
        upgrade.assert_not_awaited()
        assert not listener._open_streams


@pytest.mark.asyncio
async def test_cancelled_listener_close_can_be_retried(listener):
    websocket = idle_websocket()
    closing_started = asyncio.Event()

    async def close():
        if websocket.close.await_count == 1:
            closing_started.set()
            await asyncio.Event().wait()

    websocket.close.side_effect = close
    with patch("websockets.connect", new=AsyncMock(return_value=websocket)):
        await listener.open()
        closing = asyncio.create_task(listener.close())
        try:
            await asyncio.wait_for(closing_started.wait(), timeout=1)
            closing.cancel()
            with pytest.raises(asyncio.CancelledError):
                await closing
            with pytest.raises(RuntimeError, match="shutdown is incomplete"):
                await listener.open()

            await listener.close()
            assert websocket.close.await_count == 2
            assert listener._websocket is None
        finally:
            await _cancel_tasks([closing])
            await listener.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("use_task", [False, True])
async def test_cancelled_handler_can_close_listener_in_finally(listener, use_task):
    listener._websocket = idle_websocket()
    handler_started = asyncio.Event()
    handler_finished = asyncio.Event()

    async def handle(_context):
        try:
            handler_started.set()
            await asyncio.Event().wait()
        finally:
            await listener.close()
            handler_finished.set()

    listener.request_handler = (
        (lambda context: asyncio.create_task(handle(context))) if use_task else handle
    )
    listener._spawn_dispatch(
        listener._handle_control_request(
            {"id": "cancel", "method": "GET", "requestTarget": "/"}, b""
        )
    )
    await asyncio.wait_for(handler_started.wait(), timeout=1)
    await asyncio.wait_for(listener.close(), timeout=1)
    assert handler_finished.is_set()
    assert not listener._dispatch_tasks


@pytest.mark.asyncio
async def test_task_returning_handler_can_initiate_shutdown(listener):
    listener._websocket = idle_websocket()
    handler_finished = asyncio.Event()

    async def shutdown(context):
        await context.response.close()
        await listener.close()
        handler_finished.set()

    listener.request_handler = lambda context: asyncio.create_task(shutdown(context))
    listener._spawn_dispatch(
        listener._handle_control_request(
            {"id": "shutdown", "method": "GET", "requestTarget": "/"}, b""
        )
    )
    await asyncio.wait_for(
        asyncio.gather(*listener._dispatch_tasks), timeout=1
    )
    assert handler_finished.is_set()
    assert listener._websocket is None


@pytest.mark.asyncio
async def test_close_before_dispatch_starts_closes_its_coroutine(listener):
    async def handle():
        await asyncio.Event().wait()

    coroutine = handle()
    listener._spawn_dispatch(coroutine)
    await listener.close()
    assert coroutine.cr_frame is None


@pytest.mark.asyncio
async def test_listener_close_keeps_handed_off_stream_open(listener):
    websocket = idle_websocket()
    with patch("websockets.connect", new=AsyncMock(return_value=websocket)):
        await listener._handle_accept(
            {"address": "wss://dc/p?sb-hc-action=accept", "id": "owned-by-caller"}
        )
    stream = await listener.accept_connection()
    try:
        await listener.close()
        websocket.close.assert_not_awaited()
        assert not stream.is_closed
    finally:
        await stream.close()
