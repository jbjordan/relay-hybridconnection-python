"""Tests for the WebSocket rendezvous samples."""

from contextlib import redirect_stdout
from unittest.mock import AsyncMock, MagicMock, call
from uuid import UUID

import pytest

from hybrid_connection import HybridConnectionClient, HybridConnectionStream
from samples import websocket_listener, websocket_sender


ECHOES = [
    ("hello 0", "text"),
    ("hello 1", "text"),
    ("hello 2", "text"),
    (b"\x00\x01\x02\x03", "binary"),
]


@pytest.mark.asyncio
async def test_listener_echoes_unicode_and_followup_binary_on_cp1252(cp1252_stdout):
    stream = MagicMock(spec=HybridConnectionStream, tracking_id="test")
    text = "Caf\xe9 \u4e16\u754c"
    stream.__aiter__.return_value = [(text, "text"), (b"\x00\xff", "binary")]

    with redirect_stdout(cp1252_stdout):
        await websocket_listener.echo(stream)

    assert stream.send.await_args_list == [call(text), call(b"\x00\xff")]
    assert b"Caf\xe9 \\u4e16\\u754c" in cp1252_stdout.buffer.getvalue()
    stream.close.assert_awaited_once()


@pytest.mark.asyncio
async def test_websocket_sender_uses_a_fresh_uuid_for_each_connection(monkeypatch):
    streams = [MagicMock(spec=HybridConnectionStream) for _ in range(2)]
    for stream in streams:
        stream.receive.side_effect = ECHOES
    connect = AsyncMock(side_effect=streams)
    monkeypatch.setattr(HybridConnectionClient, "create_connection", connect)

    assert await websocket_sender.main() == 0
    assert await websocket_sender.main() == 0

    tracking_ids = [attempt.kwargs["hc_id"] for attempt in connect.await_args_list]
    assert len(tracking_ids) == 2
    assert all(UUID(tracking_id).version == 4 for tracking_id in tracking_ids)
    assert tracking_ids[0] != tracking_ids[1]
    for stream in streams:
        assert stream.send_text.await_args_list == [call("hello 0"), call("hello 1"), call("hello 2")]
        stream.send_bytes.assert_awaited_once_with(b"\x00\x01\x02\x03")
        stream.close.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("index, reply", [
    (0, ("wrong", "text")),
    (1, ("hello 1", "binary")),
    (3, (b"\x00\x01\x02\xff", "binary")),
    (3, (b"\x00\x01\x02\x03", "text")),
], ids=["wrong-text", "wrong-text-kind", "wrong-binary", "wrong-binary-kind"])
async def test_sender_cli_stops_at_first_wrong_echo(index, reply, monkeypatch, run_sample_cli, capsys):
    stream = MagicMock(spec=HybridConnectionStream)
    replies = ECHOES.copy()
    replies[index] = reply
    stream.receive.side_effect = replies
    monkeypatch.setattr(HybridConnectionClient, "create_connection", AsyncMock(return_value=stream))

    assert await run_sample_cli("websocket_sender.py") == 1
    assert "echo" in capsys.readouterr().err.lower()
    assert stream.receive.await_count == index + 1
    stream.close.assert_awaited_once()


@pytest.mark.asyncio
@pytest.mark.parametrize("failure, diagnostic", [
    (TimeoutError(), "timed out"),
    (ConnectionError("peer disconnected"), "peer disconnected"),
])
async def test_sender_cli_closes_stream_on_receive_failure(failure, diagnostic, monkeypatch, run_sample_cli):
    stream = MagicMock(spec=HybridConnectionStream)
    stream.receive.side_effect = failure
    monkeypatch.setattr(HybridConnectionClient, "create_connection", AsyncMock(return_value=stream))

    message = await run_sample_cli("websocket_sender.py")
    assert diagnostic in message
    stream.close.assert_awaited_once()
