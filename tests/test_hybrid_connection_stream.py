"""Unit tests for HybridConnectionStream."""

import asyncio
from unittest.mock import AsyncMock, MagicMock

import pytest
import websockets
from websockets.exceptions import ConnectionClosed, ConnectionClosedError, ConnectionClosedOK

from hybrid_connection.stream import (
    HybridConnectionStream,
    MESSAGE_TYPE_BINARY,
    MESSAGE_TYPE_TEXT,
)


def _fake_ws() -> MagicMock:
    ws = MagicMock()
    ws.send = AsyncMock()
    ws.recv = AsyncMock()
    ws.close = AsyncMock()
    return ws


class TestStreamMetadata:
    def test_properties_are_exposed(self):
        ws = _fake_ws()
        stream = HybridConnectionStream(
            ws,
            tracking_id="tid-123",
            connect_headers={"Host": "h", "X-Custom": "v"},
            address="wss://ns/$hc/p?sb-hc-action=accept",
        )

        assert stream.websocket is ws
        assert stream.tracking_id == "tid-123"
        assert stream.connect_headers == {"Host": "h", "X-Custom": "v"}
        assert stream.address == "wss://ns/$hc/p?sb-hc-action=accept"
        assert stream.is_closed is False


class TestStreamSend:
    @pytest.mark.asyncio
    async def test_send_failure_marks_stream_closed(self):
        ws = _fake_ws()
        ws.send.side_effect = ConnectionClosedError(None, None)
        stream = HybridConnectionStream(ws)

        with pytest.raises(ConnectionError):
            await stream.send_bytes(b"data")
        assert stream.is_closed

    @pytest.mark.asyncio
    async def test_send_text(self):
        ws = _fake_ws()
        stream = HybridConnectionStream(ws)

        await stream.send_text("hello")

        ws.send.assert_awaited_once_with("hello")

    @pytest.mark.asyncio
    async def test_send_bytes(self):
        ws = _fake_ws()
        stream = HybridConnectionStream(ws)

        await stream.send_bytes(b"\x00\x01\x02")

        ws.send.assert_awaited_once_with(b"\x00\x01\x02")

    @pytest.mark.asyncio
    async def test_send_auto_text(self):
        ws = _fake_ws()
        stream = HybridConnectionStream(ws)

        await stream.send("auto")
        ws.send.assert_awaited_once_with("auto")

    @pytest.mark.asyncio
    async def test_send_auto_bytes(self):
        ws = _fake_ws()
        stream = HybridConnectionStream(ws)

        await stream.send(b"bin")
        ws.send.assert_awaited_once_with(b"bin")

    @pytest.mark.asyncio
    async def test_send_after_close_raises(self):
        ws = _fake_ws()
        stream = HybridConnectionStream(ws)
        await stream.close()

        with pytest.raises(RuntimeError):
            await stream.send_text("x")

    @pytest.mark.asyncio
    async def test_send_text_validates_type(self):
        stream = HybridConnectionStream(_fake_ws())
        with pytest.raises(TypeError):
            await stream.send_text(b"not a str")

    @pytest.mark.asyncio
    async def test_send_bytes_validates_type(self):
        stream = HybridConnectionStream(_fake_ws())
        with pytest.raises(TypeError):
            await stream.send_bytes("not bytes")


class TestStreamReceive:
    @pytest.mark.asyncio
    async def test_receive_text(self):
        ws = _fake_ws()
        ws.recv.return_value = "hello"
        stream = HybridConnectionStream(ws)

        payload, kind = await stream.receive()
        assert payload == "hello"
        assert kind == MESSAGE_TYPE_TEXT

    @pytest.mark.asyncio
    async def test_receive_binary(self):
        ws = _fake_ws()
        ws.recv.return_value = b"\xff\xfe"
        stream = HybridConnectionStream(ws)

        payload, kind = await stream.receive()
        assert payload == b"\xff\xfe"
        assert kind == MESSAGE_TYPE_BINARY

    @pytest.mark.asyncio
    async def test_receive_bytearray_becomes_bytes(self):
        ws = _fake_ws()
        ws.recv.return_value = bytearray(b"abc")
        stream = HybridConnectionStream(ws)

        payload, kind = await stream.receive()
        assert isinstance(payload, bytes)
        assert payload == b"abc"
        assert kind == MESSAGE_TYPE_BINARY

    @pytest.mark.asyncio
    async def test_receive_raises_on_closed_connection(self):
        ws = _fake_ws()
        ws.recv.side_effect = ConnectionClosed(None, None)
        stream = HybridConnectionStream(ws)

        with pytest.raises(ConnectionError):
            await stream.receive()
        assert stream.is_closed is True

    @pytest.mark.asyncio
    async def test_receive_after_close_raises(self):
        ws = _fake_ws()
        stream = HybridConnectionStream(ws)
        await stream.close()

        with pytest.raises(ConnectionError):
            await stream.receive()


class TestStreamClose:
    @pytest.mark.asyncio
    async def test_failed_close_can_be_retried(self):
        ws = _fake_ws()
        ws.close.side_effect = [ValueError("Invalid close code"), None]
        stream = HybridConnectionStream(ws)

        with pytest.raises(ValueError, match="Invalid close code"):
            await stream.close(code=999)
        assert not stream.is_closed
        await stream.close()
        assert stream.is_closed
        assert ws.close.await_count == 2

    @pytest.mark.asyncio
    async def test_cancelled_close_can_be_retried(self):
        ws = _fake_ws()
        ws.close.side_effect = [asyncio.CancelledError(), None]
        stream = HybridConnectionStream(ws)

        with pytest.raises(asyncio.CancelledError):
            await stream.close()
        assert not stream.is_closed
        await stream.close()
        assert stream.is_closed
        assert ws.close.await_count == 2

    @pytest.mark.asyncio
    async def test_close_invokes_websocket_close(self):
        ws = _fake_ws()
        stream = HybridConnectionStream(ws)

        await stream.close(code=1001, reason="bye")
        ws.close.assert_awaited_once_with(code=1001, reason="bye")
        assert stream.is_closed is True

    @pytest.mark.asyncio
    async def test_close_is_idempotent(self):
        ws = _fake_ws()
        stream = HybridConnectionStream(ws)

        await stream.close()
        await stream.close()
        ws.close.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_close_propagates_inner_exceptions(self):
        ws = _fake_ws()
        ws.close.side_effect = RuntimeError("network broke")
        stream = HybridConnectionStream(ws)

        with pytest.raises(RuntimeError, match="network broke"):
            await stream.close()
        assert stream.is_closed is False


class TestStreamAsyncIteration:
    @pytest.mark.asyncio
    async def test_abnormal_close_is_not_silently_treated_as_eof(self):
        ws = _fake_ws()
        ws.recv.side_effect = [b"partial", ConnectionClosedError(None, None)]
        stream = HybridConnectionStream(ws)

        assert await anext(stream) == (b"partial", MESSAGE_TYPE_BINARY)
        with pytest.raises(ConnectionError):
            await anext(stream)

    @pytest.mark.asyncio
    async def test_receive_network_error_is_not_silently_treated_as_eof(self):
        ws = _fake_ws()
        ws.recv.side_effect = ConnectionResetError("Connection reset")
        stream = HybridConnectionStream(ws)

        with pytest.raises(ConnectionError) as caught:
            await anext(stream)
        assert isinstance(caught.value.__cause__, ConnectionResetError)

    @pytest.mark.asyncio
    async def test_async_iteration_yields_messages(self):
        ws = _fake_ws()
        messages = ["one", b"two", "three"]
        ws.recv.side_effect = messages + [
            ConnectionClosedOK(None, None)
        ]
        stream = HybridConnectionStream(ws)

        collected = []
        async for payload, kind in stream:
            collected.append((payload, kind))

        assert collected == [
            ("one", MESSAGE_TYPE_TEXT),
            (b"two", MESSAGE_TYPE_BINARY),
            ("three", MESSAGE_TYPE_TEXT),
        ]

    @pytest.mark.asyncio
    async def test_async_iteration_stops_immediately_when_already_closed(self):
        """Iterating an already-closed HybridConnectionStream yields nothing."""
        ws = _fake_ws()
        stream = HybridConnectionStream(ws)
        await stream.close()

        items = [item async for item in stream]
        assert items == []


class TestStreamByteReadsAndShutdown:
    """Tests for byte-oriented read()/write() guards and half-close shutdown behavior."""

    @pytest.mark.asyncio
    async def test_read_validates_size_and_handles_zero_and_closed_eof(self):
        """read(-1) raises ValueError, read(0) returns b'', and closed streams return EOF."""
        ws = _fake_ws()
        stream = HybridConnectionStream(ws)

        with pytest.raises(ValueError, match="bounded positive read size"):
            await stream.read(-1)

        assert await stream.read(0) == b""
        await stream.write(b"outbound")
        ws.send.assert_awaited_once_with(b"outbound")

        await stream.close()
        assert await stream.read(64) == b""

    @pytest.mark.asyncio
    async def test_interleaving_receive_with_buffered_byte_reads_raises(self):
        """Calling receive() while unread bytes remain in the read() buffer raises RuntimeError."""
        async def fragments(decode=False):
            yield b"abcdef"

        ws = _fake_ws()
        ws.recv_streaming = fragments
        stream = HybridConnectionStream(ws)

        assert await stream.read(3) == b"abc"
        with pytest.raises(RuntimeError, match="Finish byte-stream reads before switching to receive"):
            await stream.receive()
        assert await stream.read(3) == b"def"

    @pytest.mark.asyncio
    async def test_read_abnormal_close_cancels_shutdown_timer_and_raises_relay_error(self):
        """An abnormal WebSocket close during read() cancels any shutdown timer and raises."""
        from websockets.frames import Close
        from hybrid_connection.options import TransportOptions

        async def broken_fragments(decode=False):
            raise ConnectionClosedError(Close(1011, "peer crashed"), None)
            yield b""  # pragma: no cover

        ws = _fake_ws()
        ws.recv_streaming = broken_fragments
        ws.drain = AsyncMock()
        stream = HybridConnectionStream(ws, transport=TransportOptions(close_timeout=5.0))

        await stream.shutdown()
        # Repeat shutdown is a no-op once write side is closed
        await stream.shutdown()
        ws.protocol.send_close.assert_called_once_with(1000, "Shutdown")

        with pytest.raises(ConnectionError, match="peer crashed"):
            await stream.read(16)
        assert stream.is_closed is True

    @pytest.mark.asyncio
    async def test_shutdown_aborts_transport_on_drain_error_or_unresponsive_peer(self):
        """shutdown() aborts the transport if drain() fails or if the peer ignores the close frame."""
        from hybrid_connection.options import TransportOptions

        # Case 1: drain() fails immediately with OSError
        ws_fail = _fake_ws()
        ws_fail.drain = AsyncMock(side_effect=OSError("broken pipe"))
        stream_fail = HybridConnectionStream(ws_fail)

        with pytest.raises(ConnectionError, match="broken pipe"):
            await stream_fail.shutdown()
        assert stream_fail.is_closed is True
        ws_fail.transport.abort.assert_called_once()

        # Case 2: peer never replies with a close frame before close_timeout expires
        ws_stall = _fake_ws()
        ws_stall.drain = AsyncMock()
        stream_stall = HybridConnectionStream(
            ws_stall, transport=TransportOptions(close_timeout=0.02)
        )
        await stream_stall.shutdown()
        await asyncio.sleep(0.05)
        ws_stall.transport.abort.assert_called_once()

