"""
Unit tests for HybridConnectionListener accept handler and rendezvous flow.

These tests are modeled on the .NET ``WebSocketTests.AcceptHandlerTest`` and
``RawWebSocketSenderTest`` from
https://github.com/Azure/azure-relay-dotnet/blob/dev/test/Microsoft.Azure.Relay.UnitTests/WebSocketTests.cs

They use mocked WebSocket connections rather than a live relay; an in-process
``websockets.serve`` based integration smoke test lives in
``test_integration_rendezvous.py``.
"""

import asyncio
import json
import secrets
import string
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import parse_qs, urlsplit

import pytest
import websockets

from hybrid_connection.listener import HybridConnectionListener
from hybrid_connection.token_provider import TokenProvider


def _random_sas_key(length: int = 44) -> str:
    alphabet = string.ascii_letters + string.digits + "+/"
    return "".join(secrets.choice(alphabet) for _ in range(length - 1)) + "="


def _build_listener() -> HybridConnectionListener:
    provider = TokenProvider("RootManageSharedAccessKey", _random_sas_key())
    return HybridConnectionListener(
        "sb://contoso.servicebus.windows.net/hc1", provider
    )


async def _drain_dispatch_tasks(listener: HybridConnectionListener) -> None:
    """Wait until every spawned dispatch task has finished."""
    # Pump the loop a few times so newly created tasks have a chance to start.
    for _ in range(50):
        if not listener._dispatch_tasks:
            return
        await asyncio.sleep(0)
    pending = [t for t in listener._dispatch_tasks if not t.done()]
    if pending:
        await asyncio.gather(*pending, return_exceptions=True)


ACCEPT_MESSAGE = json.dumps({
    "accept": {
        "address": "wss://dc-node.servicebus.windows.net:443/$hc/hc1?sb-hc-action=accept&sb-hc-id=abc",
        "id": "abc",
        "connectHeaders": {
            "Host": "dc-node.servicebus.windows.net",
            "X-MyApp": "test-client",
        },
    }
})


class TestAcceptHandlerDefault:
    @pytest.mark.asyncio
    async def test_rendezvous_accept_does_not_offer_client_compression(self):
        request = asyncio.get_running_loop().create_future()

        async def echo(websocket):
            request.set_result(websocket.request)
            async for message in websocket:
                await websocket.send(message)

        listener = _build_listener()
        async with websockets.serve(
            echo, "127.0.0.1", 0, compression=None
        ) as server:
            port = server.sockets[0].getsockname()[1]
            try:
                await listener._handle_accept(
                    {
                        "address": f"ws://127.0.0.1:{port}/?sb-hc-action=accept",
                        "id": "id-1",
                        "connect_headers": {
                            "Sec-WebSocket-Extensions": (
                                "permessage-deflate; client_max_window_bits"
                            ),
                        },
                    }
                )
                stream = await asyncio.wait_for(listener.accept_connection(), timeout=1)
                try:
                    received_request = await asyncio.wait_for(request, timeout=1)
                    assert "Sec-WebSocket-Extensions" not in received_request.headers
                    await stream.send_text("hello")
                    assert await asyncio.wait_for(stream.receive(), timeout=1) == (
                        "hello", "text"
                    )
                finally:
                    await stream.close()
            finally:
                await listener.close()

    @pytest.mark.asyncio
    async def test_default_accept_handler_accepts_connection(self):
        listener = _build_listener()
        accepted_ws = MagicMock()
        accepted_ws.close = AsyncMock()

        with patch(
            "hybrid_connection.listener.websockets.connect",
            new=AsyncMock(return_value=accepted_ws),
        ) as connect:
            await listener._handle_accept(
                {
                    "address": "wss://dc-node/$hc/hc1?sb-hc-action=accept",
                    "id": "id-1",
                    "connect_headers": {"Host": "h"},
                }
            )

        connect.assert_awaited_once()
        # Default behavior is to accept – the URL we connect to is the
        # rendezvous accept URL (unmodified).
        url = connect.call_args.args[0]
        assert "sb-hc-action=accept" in url
        assert "sb-hc-statusCode" not in url
        assert connect.call_args.kwargs["compression"] is None

        # Stream should be queued for accept_connection().
        assert listener._pending_connections.qsize() == 1


class TestAcceptHandlerCustom:
    @pytest.mark.asyncio
    async def test_handler_accepts_and_inspects_headers(self):
        listener = _build_listener()
        captured_headers = {}

        def handler(context):
            captured_headers.update(context.request.headers)
            assert context.is_websocket_upgrade is True
            assert context.tracking_id == "id-1"
            return True

        listener.accept_handler = handler

        accepted_ws = MagicMock()
        with patch(
            "hybrid_connection.listener.websockets.connect",
            new=AsyncMock(return_value=accepted_ws),
        ):
            await listener._handle_accept(
                {
                    "address": "wss://dc-node/$hc/hc1?sb-hc-action=accept",
                    "id": "id-1",
                    "connect_headers": {"Host": "h", "X-MyApp": "test"},
                }
            )

        assert captured_headers == {"Host": "h", "X-MyApp": "test"}
        assert listener._pending_connections.qsize() == 1

    @pytest.mark.asyncio
    async def test_async_handler_supported(self):
        listener = _build_listener()

        async def handler(_context):
            await asyncio.sleep(0)
            return True

        listener.accept_handler = handler

        with patch(
            "hybrid_connection.listener.websockets.connect",
            new=AsyncMock(return_value=MagicMock()),
        ):
            await listener._handle_accept(
                {
                    "address": "wss://dc-node/$hc/hc1?sb-hc-action=accept",
                    "id": "id-1",
                    "connect_headers": {},
                }
            )

        assert listener._pending_connections.qsize() == 1


class TestAcceptHandlerReject:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("use_task", [False, True])
    async def test_awaitable_rejection_is_not_treated_as_truthy(self, use_task):
        listener = _build_listener()

        async def reject():
            await asyncio.sleep(0)
            return False

        if use_task:
            decision = asyncio.create_task(reject())
        else:
            decision = asyncio.get_running_loop().create_future()
            asyncio.get_running_loop().call_soon(decision.set_result, False)
        listener.accept_handler = lambda _context: decision

        websocket = MagicMock()
        websocket.close = AsyncMock()
        with patch(
            "hybrid_connection.listener.websockets.connect",
            new=AsyncMock(return_value=websocket),
        ) as connect:
            try:
                await listener._handle_accept(
                    {
                        "address": "wss://dc-node/p?sb-hc-action=accept",
                        "id": "id-1",
                        "connect_headers": {},
                    }
                )
                query = parse_qs(urlsplit(connect.call_args.args[0]).query)
                assert query["sb-hc-statusCode"] == ["400"]
                assert listener._pending_connections.empty()
            finally:
                await decision
                await listener.close()

    @pytest.mark.asyncio
    async def test_reject_with_default_status(self):
        listener = _build_listener()
        listener.accept_handler = lambda _ctx: False

        # The reject connect attempt is expected to fail (HTTP 410 is the
        # successful rejection signal); ensure we tolerate it.
        with patch(
            "hybrid_connection.listener.websockets.connect",
            new=AsyncMock(side_effect=Exception("HTTP 410 Gone (expected reject)")),
        ) as connect:
            await listener._handle_accept(
                {
                    "address": "wss://dc-node/$hc/hc1?sb-hc-action=accept",
                    "id": "id-1",
                    "connect_headers": {},
                }
            )

        url = connect.call_args.args[0]
        qs = parse_qs(urlsplit(url).query)
        assert qs.get("sb-hc-statusCode") == ["400"]
        assert qs.get("sb-hc-statusDescription") == ["Rejected by user code"]
        # Nothing should end up in the queue.
        assert listener._pending_connections.empty()

    @pytest.mark.asyncio
    async def test_reject_with_custom_status(self):
        listener = _build_listener()

        def handler(context):
            context.response.status_code = 401
            context.response.status_description = "Unauthorized client"
            return False

        listener.accept_handler = handler

        with patch(
            "hybrid_connection.listener.websockets.connect",
            new=AsyncMock(side_effect=Exception("expected reject")),
        ) as connect:
            await listener._handle_accept(
                {
                    "address": "wss://dc-node/$hc/hc1?sb-hc-action=accept",
                    "id": "id-1",
                    "connect_headers": {},
                }
            )

        url = connect.call_args.args[0]
        qs = parse_qs(urlsplit(url).query)
        assert qs.get("sb-hc-statusCode") == ["401"]
        assert qs.get("sb-hc-statusDescription") == ["Unauthorized client"]

    @pytest.mark.asyncio
    async def test_handler_exception_rejects_with_502(self):
        listener = _build_listener()

        def handler(_ctx):
            raise RuntimeError("boom")

        listener.accept_handler = handler

        with patch(
            "hybrid_connection.listener.websockets.connect",
            new=AsyncMock(side_effect=Exception("expected reject")),
        ) as connect:
            await listener._handle_accept(
                {
                    "address": "wss://dc-node/$hc/hc1?sb-hc-action=accept",
                    "id": "id-1",
                    "connect_headers": {},
                }
            )

        url = connect.call_args.args[0]
        qs = parse_qs(urlsplit(url).query)
        assert qs.get("sb-hc-statusCode") == ["502"]
        assert "AcceptHandler" in qs.get("sb-hc-statusDescription", [""])[0]


class TestAcceptConnectionApi:
    @pytest.mark.asyncio
    async def test_accept_connection_returns_queued_stream(self):
        listener = _build_listener()

        accepted_ws = MagicMock()
        with patch(
            "hybrid_connection.listener.websockets.connect",
            new=AsyncMock(return_value=accepted_ws),
        ):
            await listener._handle_accept(
                {
                    "address": "wss://dc-node/$hc/hc1?sb-hc-action=accept",
                    "id": "id-1",
                    "connect_headers": {"X-A": "B"},
                }
            )

        stream = await asyncio.wait_for(listener.accept_connection(), timeout=1)
        assert stream.websocket is accepted_ws
        assert stream.tracking_id == "id-1"
        assert stream.connect_headers["X-A"] == "B"
        # Once handed off, the listener no longer tracks it.
        assert stream not in listener._open_streams

    @pytest.mark.asyncio
    async def test_async_iter_connections(self):
        listener = _build_listener()

        ws_a = MagicMock()
        ws_b = MagicMock()
        with patch(
            "hybrid_connection.listener.websockets.connect",
            new=AsyncMock(side_effect=[ws_a, ws_b]),
        ):
            await listener._handle_accept(
                {"address": "wss://dc/p?sb-hc-action=accept", "id": "1", "connect_headers": {}}
            )
            await listener._handle_accept(
                {"address": "wss://dc/p?sb-hc-action=accept", "id": "2", "connect_headers": {}}
            )

        collected = []
        async for stream in listener.connections():
            collected.append(stream)
            if len(collected) == 2:
                break

        assert {s.tracking_id for s in collected} == {"1", "2"}


class TestReceiveLoopDispatch:
    """Verify the receive loop dispatches accept messages to background tasks."""

    @pytest.mark.asyncio
    async def test_accept_message_dispatched(self):
        listener = _build_listener()
        listener._is_online = True

        recv_calls = [ACCEPT_MESSAGE]

        async def fake_recv():
            if recv_calls:
                return recv_calls.pop(0)
            # Block forever after the single message
            await asyncio.sleep(60)

        ws = MagicMock()
        ws.recv = fake_recv
        listener._websocket = ws

        accepted_ws = MagicMock()
        with patch(
            "hybrid_connection.listener.websockets.connect",
            new=AsyncMock(return_value=accepted_ws),
        ):
            task = asyncio.create_task(listener._receive_loop())
            # Give the dispatcher a chance to spawn and run handler.
            await asyncio.sleep(0.05)
            await _drain_dispatch_tasks(listener)

            assert listener._pending_connections.qsize() == 1

            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass

    @pytest.mark.asyncio
    async def test_malformed_envelope_does_not_disconnect_listener(self, caplog):
        listener = _build_listener()
        listener._is_online = True
        websocket = MagicMock()
        websocket.recv = AsyncMock(
            side_effect=[
                '{"accept": 42}',
                '{"request": {"id": "valid", "method": "GET", "requestTarget": "/"}}',
                asyncio.CancelledError(),
            ]
        )
        listener._websocket = websocket
        with patch.object(listener, "_handle_control_request", new=AsyncMock()) as handle:
            with pytest.raises(asyncio.CancelledError):
                await listener._receive_loop()
            await _drain_dispatch_tasks(listener)
            handle.assert_awaited_once()
            assert listener.is_online
            assert "malformed control message" in caplog.text


class TestSubprotocolMismatchAndRendezvousRejection:
    """Tests for WebSocket subprotocol negotiation guards and reject handshake edge cases."""

    @pytest.mark.asyncio
    async def test_rejects_when_client_offers_only_unsupported_subprotocols(self):
        """If the client offers subprotocols and none match listener.subprotocols, reject with 400."""
        listener = HybridConnectionListener(
            "sb://contoso.servicebus.windows.net/hc1",
            TokenProvider("RootManageSharedAccessKey", _random_sas_key()),
            subprotocols=["chat.v2"],
        )

        with patch.object(listener, "_reject_rendezvous", new=AsyncMock()) as mock_reject:
            await listener._handle_accept(
                {
                    "address": "wss://dc-node/$hc/hc1?sb-hc-action=accept",
                    "id": "subproto-mismatch-1",
                    "connect_headers": {"Sec-WebSocket-Protocol": "mqtt, graphql-ws"},
                }
            )

        mock_reject.assert_awaited_once_with(
            address="wss://dc-node/$hc/hc1?sb-hc-action=accept",
            status_code=400,
            status_description="No supported WebSocket subprotocol",
        )
        assert listener._pending_connections.empty()

    @pytest.mark.asyncio
    async def test_rejects_when_accept_handler_selects_unoffered_subprotocol(self):
        """A custom accept_handler cannot select a Sec-WebSocket-Protocol the client never offered."""
        listener = _build_listener()

        def pick_unoffered(context):
            context.response.headers["Sec-WebSocket-Protocol"] = "custom-unoffered"
            return True

        listener.accept_handler = pick_unoffered

        with patch.object(listener, "_reject_rendezvous", new=AsyncMock()) as mock_reject:
            await listener._handle_accept(
                {
                    "address": "wss://dc-node/$hc/hc1?sb-hc-action=accept",
                    "id": "subproto-unoffered-1",
                    "connect_headers": {},
                }
            )

        mock_reject.assert_awaited_once_with(
            address="wss://dc-node/$hc/hc1?sb-hc-action=accept",
            status_code=400,
            status_description="Selected subprotocol was not offered",
        )

    @pytest.mark.asyncio
    async def test_accept_handler_returning_none_implicitly_accepts_and_missing_address_is_ignored(self):
        """Returning None from accept_handler accepts the connection; missing address returns safely."""
        listener = _build_listener()
        listener.accept_handler = lambda _ctx: None

        # Missing address logs and exits without attempting a WebSocket dial
        await listener._handle_accept({"id": "no-addr", "connect_headers": {}})
        assert listener._pending_connections.empty()

        # Dial failure during _accept_rendezvous logs and returns without queuing a broken stream
        with patch("hybrid_connection.listener.websockets.connect", new=AsyncMock(side_effect=OSError("dial failed"))):
            await listener._handle_accept(
                {
                    "address": "wss://dc-node/$hc/hc1?sb-hc-action=accept",
                    "id": "dial-fail-1",
                    "connect_headers": {},
                }
            )
        assert listener._pending_connections.empty()

    @pytest.mark.asyncio
    async def test_reject_rendezvous_handles_410_gone_invalid_url_and_close_failure(self, caplog):
        """_reject_rendezvous treats HTTP 410 as expected, ignores bad URLs, and aborts on close failure."""
        import logging
        from unittest.mock import Mock
        from websockets.datastructures import Headers
        from websockets.exceptions import InvalidStatus
        from websockets.http11 import Response

        listener = _build_listener()
        caplog.set_level(logging.DEBUG)

        # 1. Invalid reject URL returns without dialing
        await listener._reject_rendezvous(address="", status_code=400, status_description="Bad")

        # 2. Expected HTTP 410 Gone from Azure Relay logs at DEBUG, not WARNING
        gone_exc = InvalidStatus(Response(410, "Gone", Headers()))
        with patch("hybrid_connection.listener.websockets.connect", new=AsyncMock(side_effect=gone_exc)):
            await listener._reject_rendezvous(
                address="wss://dc-node/$hc/hc1?sb-hc-action=accept",
                status_code=401,
                status_description="Unauthorized",
            )
        assert "HTTP 410" in caplog.text

        # 3. If a test/proxy socket opens and then fails on close(), transport.abort() cleans it up
        rogue_ws = MagicMock()
        rogue_ws.close = AsyncMock(side_effect=OSError("close failed"))
        rogue_ws.transport.abort = Mock()
        with patch("hybrid_connection.listener.websockets.connect", new=AsyncMock(return_value=rogue_ws)):
            await listener._reject_rendezvous(
                address="wss://dc-node/$hc/hc1?sb-hc-action=accept",
                status_code=403,
                status_description="Forbidden",
            )
        rogue_ws.transport.abort.assert_called_once()

