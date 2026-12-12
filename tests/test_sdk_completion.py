"""Regression coverage for protocol parity and operational controls."""

import asyncio
import json
import logging
import time
from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import pytest
import websockets
from websockets.datastructures import Headers
from websockets.exceptions import (
    ConnectionClosedError,
    InvalidMessage,
    InvalidParameterName,
    InvalidProxy,
    InvalidProxyMessage,
    InvalidStatus,
    InvalidURI,
    InvalidUpgrade,
)
from websockets.frames import Close
from websockets.http11 import Response

from hybrid_connection import (
    HybridConnectionClient, HybridConnectionListener, HybridConnectionStream,
    TokenProvider, SasTokenProvider, AzureIdentityTokenProvider,
    TransportOptions, ListenerLimits, RetryPolicy,
    RelayError, AuthorizationError, EndpointNotFoundError, RelayTimeoutError,
)
from hybrid_connection.context import RelayedHttpListenerResponse
from hybrid_connection.errors import relay_error, redact
from hybrid_connection.protocol import ProtocolHandler
from hybrid_connection.runtime import parse_runtime_information
from hybrid_connection.http_stream import RequestBody


def listener(**kwargs):
    return HybridConnectionListener("sb://example/hc", TokenProvider("key", "dummy"), **kwargs)


def request(address="wss://example/request"):
    return {"id": "request-1", "method": "GET", "requestTarget": "/hc/route",
            "requestHeaders": {}, "address": address, "body": False}


@pytest.mark.parametrize("status,kind,transient", [
    (401, AuthorizationError, False), (403, AuthorizationError, False),
    (404, EndpointNotFoundError, False), (503, RelayError, True),
])
def test_handshake_errors_are_structured(status, kind, transient):
    original = InvalidStatus(Response(status, "Failure", Headers()))
    error = relay_error(original, listener=True, tracking_id="probe")
    assert isinstance(error, kind)
    assert error.status_code == status
    assert error.is_transient is transient
    assert error.tracking_id == "probe"


async def test_terminal_reconnect_releases_accept_waiters(caplog):
    receiver = listener(retry_policy=RetryPolicy(jitter=0))
    receiver._should_reconnect = True
    receiver.last_error = relay_error(
        InvalidStatus(Response(404, "Not Found", Headers())), listener=True
    )
    stopped = Mock()
    receiver.on_stopped = stopped
    waiter = asyncio.create_task(receiver.accept_connection())
    with patch.object(receiver, "_connect", new=AsyncMock()) as connect:
        await receiver._reconnect_loop()
        connect.assert_not_called()
    with pytest.raises(ConnectionError):
        await asyncio.wait_for(waiter, 1)
    assert not receiver._should_reconnect
    stopped.assert_called_once()


async def test_retry_budget_and_diagnostics(caplog):
    receiver = listener(retry_policy=RetryPolicy(
        initial_delay=0.001, max_delay=0.001, jitter=0, max_attempts=2
    ))
    receiver._should_reconnect = True
    caplog.set_level(logging.INFO)
    with patch.object(receiver, "_connect", new=AsyncMock(side_effect=ConnectionError("offline"))) as connect:
        await receiver._reconnect_loop()
    assert connect.await_count == 2
    scheduled = [r for r in caplog.records if r.message == "Listener reconnect scheduled"]
    assert [r.attempt for r in scheduled] == [1, 2]
    assert all(r.tracking_id == receiver.tracking_id for r in scheduled)


async def test_closure_reason_is_retained_and_logged(caplog):
    receiver = listener()
    receiver._websocket = AsyncMock()
    receiver._is_online = True
    receiver._websocket.recv.side_effect = ConnectionClosedError(
        Close(1008, "expired TrackingId:service-id"), None
    )
    await receiver._receive_loop()
    assert receiver.last_error.close_code == 1008
    assert receiver.last_error.tracking_id == "service-id"
    assert "expired" in caplog.text


def test_credentials_are_redacted():
    assert "secret" not in redact("url?sb-hc-token=secret&sb-hc-id=id")
    assert "secret" not in redact("Authorization: Bearer secret")
    assert "secret" not in redact("SharedAccessSignature sr=x&sig=secret")


def test_service_handshake_tracking_id_is_preserved():
    original = InvalidStatus(Response(401, "Denied. TrackingId:service-id", Headers()))
    error = relay_error(original, listener=True, tracking_id="local-id")
    assert error.tracking_id == "service-id"
    assert "Denied" in str(error)


async def test_response_failure_is_terminal_and_visible():
    callback = AsyncMock(side_effect=OSError("send failed"))
    response = RelayedHttpListenerResponse(callback)
    for _ in range(2):
        with pytest.raises(OSError, match="send failed"):
            await response.close()
    assert not response.is_closed
    assert response.failure is not None
    callback.assert_awaited_once()


async def test_handler_close_does_not_swallow_transport_error():
    receiver = listener()
    receiver._websocket = AsyncMock()
    receiver._websocket.send.side_effect = OSError("send failed")
    async def handler(context):
        await context.response.close()
    receiver.request_handler = handler
    with pytest.raises(OSError, match="send failed"):
        await receiver._handle_control_request(request(), b"")


@pytest.mark.parametrize("headers,status", [
    ({"Transfer-Encoding": "chunked"}, 200),
    ({"Content-Length": "3"}, 200),
    ({"X-Large": "x" * 32769}, 200),
    ({"X-Test": "bad\r\nInjected: true"}, 200),
    ({}, 502), ({}, 504), ({}, 999), ({}, "200"),
])
def test_invalid_http_responses_fail_before_sending(headers, status):
    with pytest.raises(ValueError):
        ProtocolHandler.build_response_message("id", status, "OK", headers)


async def test_async_credential_and_preissued_sas():
    credential = SimpleNamespace(get_token=AsyncMock(
        return_value=SimpleNamespace(token="dummy-access-token", expires_on=time.time() + 600)
    ))
    client = HybridConnectionClient("sb://example/hc", TokenProvider.from_credential(credential))
    with patch("websockets.connect", new=AsyncMock()) as connect:
        stream = await client.create_connection()
    credential.get_token.assert_awaited_once_with("https://relay.azure.net/.default")
    assert "dummy-access-token" in connect.call_args.args[0]
    assert "dummy-access-token" not in stream.address
    sas = TokenProvider("key", "dummy").get_token("sb://example/hc").token
    client = HybridConnectionClient.from_connection_string(
        f"endpoint=sb://example/;entitypath=hc;sharedaccesssignature={sas}"
    )
    assert client.token_provider.get_token("sb://example/hc").token == sas


@pytest.mark.parametrize("fields", [
    "SharedAccessKeyName=;SharedAccessKey=",
    "SharedAccessKeyName=key",
    "SharedAccessSignature=invalid",
    "Authentication=Managed Identity",
    "Unknown=value",
    "EntityPath=duplicate",
])
def test_invalid_connection_settings_do_not_become_anonymous(fields):
    with pytest.raises(ValueError):
        HybridConnectionClient.from_connection_string("Endpoint=sb://example/;EntityPath=hc;" + fields)


def test_runtime_information_atom_parsing():
    data = b'''<entry xmlns="http://www.w3.org/2005/Atom"><content>
      <HybridConnectionDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
        <CreatedAt>2026-01-01T00:00:00Z</CreatedAt><ListenerCount>3</ListenerCount>
        <RequiresClientAuthorization>false</RequiresClientAuthorization>
        <UserMetadata>example</UserMetadata>
      </HybridConnectionDescription></content></entry>'''
    info = parse_runtime_information(data)
    assert info.listener_count == 3
    assert info.created_at.year == 2026
    assert info.requires_client_authorization is False
    assert info.user_metadata == "example"
    with pytest.raises(EndpointNotFoundError):
        parse_runtime_information(b'<feed xmlns="http://www.w3.org/2005/Atom"/>')


async def test_subprotocol_and_logical_accept_url():
    seen = []
    async def connected(ws):
        seen.append(ws.subprotocol)
        await ws.wait_closed()
    async with websockets.serve(connected, "127.0.0.1", 0, subprotocols=["chat"]) as server:
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/$hc/hc/route?app=value&sb-hc-action=accept"
        receiver = listener(subprotocols=["chat"])
        contexts = []
        receiver.accept_handler = lambda context: contexts.append(context) or True
        await receiver._handle_accept({
            "address": url, "id": "id",
            "connect_headers": {"Host": "example", "Sec-WebSocket-Protocol": "chat"},
        })
        stream = await asyncio.wait_for(receiver.accept_connection(), 1)
        assert stream.websocket.subprotocol == "chat"
        assert contexts[0].request.url == "sb://example/hc/route?app=value"
        await stream.close()
        await receiver.close()
        client = HybridConnectionClient("sb://example/hc")
        client._build_connect_url = lambda **kwargs: url
        stream = await client.create_connection(subprotocols=["chat"])
        assert stream.websocket.subprotocol == "chat"
        await stream.close()


async def test_configurable_message_limit_and_incremental_byte_reads():
    payload = b"x" * (1024 * 1024 + 17)
    async def send(ws):
        await ws.send([payload[:500000], payload[500000:]])
        await ws.close()
    async with websockets.serve(send, "127.0.0.1", 0) as server:
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        client = HybridConnectionClient("sb://example/hc",
                                       transport=TransportOptions(max_message_size=2 * 1024 * 1024))
        client._build_connect_url = lambda **kwargs: url
        stream = await client.create_connection()
        chunks = []
        while chunk := await stream.read(16384):
            assert len(chunk) <= 16384
            chunks.append(chunk)
        assert b"".join(chunks) == payload


async def test_shutdown_sends_close_output_and_rejects_writes():
    closed = asyncio.Event()
    async def peer(ws):
        await ws.wait_closed()
        closed.set()
    async with websockets.serve(peer, "127.0.0.1", 0) as server:
        ws = await websockets.connect(f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}")
        stream = HybridConnectionStream(ws)
        await stream.shutdown()
        with pytest.raises(RuntimeError):
            await stream.send_bytes(b"late")
        await asyncio.wait_for(closed.wait(), 1)
        await stream.close()


async def test_incremental_http_response_arrives_before_handler_finishes():
    first_chunk = asyncio.Event()
    finish_handler = asyncio.Event()
    received = []
    async def relay(ws):
        header = json.loads(await ws.recv())
        assert header["response"]["body"] is True
        async for fragment in ws.recv_streaming():
            received.append(fragment)
            first_chunk.set()
        await ws.close()
    async with websockets.serve(relay, "127.0.0.1", 0) as server:
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        receiver = listener(limits=ListenerLimits(max_response_buffer_size=65536))
        async def handler(context):
            await context.response.output_stream.write_async(b"a" * 65536)
            await finish_handler.wait()
            await context.response.output_stream.write_async(b"tail")
        receiver.request_handler = handler
        task = asyncio.create_task(receiver._handle_control_request(request(url), b""))
        await asyncio.wait_for(first_chunk.wait(), 2)
        assert not task.done()
        finish_handler.set()
        await asyncio.wait_for(task, 2)
        if receiver._dispatch_tasks:
            await asyncio.wait_for(asyncio.gather(*receiver._dispatch_tasks), 2)
        assert b"".join(received) == b"a" * 65536 + b"tail"
        await receiver.close()


async def test_http_request_streaming_starts_before_final_fragment():
    started = asyncio.Event()
    release = asyncio.Event()
    captured = []
    async def relay(ws):
        await ws.send(json.dumps({"request": {**request(), "body": True}}))
        async def fragments():
            yield b"first"
            await release.wait()
            yield b"last"
        await ws.send(fragments())
        await ws.recv()
        await ws.close()
    async with websockets.serve(relay, "127.0.0.1", 0) as server:
        receiver = listener(stream_requests=True)
        async def handler(context):
            captured.append(await context.request.input_stream.read(5))
            started.set()
            captured.append(await context.request.read_body_async())
        receiver.request_handler = handler
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        task = asyncio.create_task(receiver._handle_rendezvous_request(url))
        await asyncio.wait_for(started.wait(), 2)
        assert captured == [b"first"]
        release.set()
        await asyncio.wait_for(task, 2)
        assert captured == [b"first", b"last"]
        await receiver.close()


async def test_slow_http_handler_gets_deadline_response():
    receiver = listener(limits=ListenerLimits(request_timeout=0.01))
    receiver._websocket = AsyncMock()
    async def handler(context):
        await asyncio.Event().wait()
    receiver.request_handler = handler
    with pytest.raises(TimeoutError):
        await receiver._handle_control_request(request(), b"")
    response = json.loads(receiver._websocket.send.call_args.args[0])
    assert response["response"]["statusCode"] == 500


async def test_small_response_flush_timer_and_metadata_freeze():
    first_chunk = asyncio.Event()
    received = []
    async def relay(ws):
        await ws.recv()
        async for fragment in ws.recv_streaming():
            received.append(fragment)
            first_chunk.set()
        await ws.close()
    async with websockets.serve(relay, "127.0.0.1", 0) as server:
        receiver = listener(limits=ListenerLimits(response_flush_interval=0.01))
        async def handler(context):
            context.response.output_stream.write(b"first")
            await asyncio.wait_for(first_chunk.wait(), 1)
            with pytest.raises(RuntimeError):
                context.response.headers["X-Late"] = "not sent"
            context.response.output_stream.write(b"last")
        receiver.request_handler = handler
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        await receiver._handle_control_request(request(url), b"")
        await asyncio.gather(*receiver._dispatch_tasks)
        assert b"".join(received) == b"firstlast"
        await receiver.close()


async def test_cancelled_streaming_response_closes_writer_and_socket():
    first_chunk = asyncio.Event()
    closed = asyncio.Event()
    async def relay(ws):
        await ws.recv()
        try:
            async for _ in ws.recv_streaming():
                first_chunk.set()
        except websockets.exceptions.ConnectionClosed:
            pass
        finally:
            closed.set()
    async with websockets.serve(relay, "127.0.0.1", 0) as server:
        receiver = listener()
        async def handler(context):
            await context.response.output_stream.write_async(b"x" * 65536)
            await asyncio.Event().wait()
        receiver.request_handler = handler
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        receiver._spawn_dispatch(receiver._handle_control_request(request(url), b""))
        await asyncio.wait_for(first_chunk.wait(), 1)
        await asyncio.wait_for(receiver.close(), 2)
        await asyncio.wait_for(closed.wait(), 1)
        assert not receiver._dispatch_tasks
        assert not receiver._open_streams


async def test_overloaded_control_request_receives_503():
    receiver = listener(limits=ListenerLimits(max_concurrent_requests=1))
    busy = asyncio.create_task(asyncio.Event().wait())
    receiver._dispatch_tasks.add(busy)
    receiver._is_online = True
    receiver._websocket = AsyncMock()
    receiver._websocket.recv.side_effect = [
        json.dumps({"request": request()}), asyncio.CancelledError(),
    ]
    try:
        with pytest.raises(asyncio.CancelledError):
            await receiver._receive_loop()
        response = json.loads(receiver._websocket.send.call_args.args[0])
        assert response["response"]["statusCode"] == 503
        assert receiver._dispatch_tasks == {busy}
    finally:
        await receiver.close()


async def test_pending_connection_capacity_closes_excess_stream():
    receiver = listener(limits=ListenerLimits(max_pending_connections=1))
    sockets = [AsyncMock(), AsyncMock()]
    with patch("websockets.connect", new=AsyncMock(side_effect=sockets)):
        await receiver._accept_rendezvous("ws://example/one", "one", {})
        await receiver._accept_rendezvous("ws://example/two", "two", {})
    assert receiver._pending_connections.qsize() == 1
    sockets[1].close.assert_awaited_once_with(code=1013, reason="Listener capacity exceeded")
    await receiver.close()


async def test_streaming_body_and_sync_response_buffer_limits():
    async def fragments():
        yield b"aa"
        yield b"bb"
    body = RequestBody(SimpleNamespace(recv_streaming=fragments), 3, 1)
    assert await body.read(2) == b"aa"
    with pytest.raises(RelayError, match="exceeds configured limit"):
        await body.read(2)
    response = RelayedHttpListenerResponse(buffer_limit=3)
    with pytest.raises(BufferError):
        response.output_stream.write(b"four")
    assert response.get_body() == b""


async def test_runtime_http_request_is_authenticated_and_reads_all_chunks():
    from hybrid_connection.runtime import get_runtime_information
    xml = b'''<entry xmlns="http://www.w3.org/2005/Atom"><content>
    <HybridConnectionDescription xmlns="urn:test"><ListenerCount>2</ListenerCount>
    </HybridConnectionDescription></content></entry>'''
    async def chunks(size):
        for offset in range(0, len(xml), 7):
            yield xml[offset:offset + 7]
    response = AsyncMock()
    response.status = 200
    response.content.iter_chunked = chunks
    response.__aenter__.return_value = response
    session = AsyncMock()
    session.get = Mock(return_value=response)
    session.__aenter__.return_value = session
    with patch("hybrid_connection.runtime.aiohttp.ClientSession", return_value=session):
        result = await get_runtime_information(
            "sb://example/hc", TokenProvider("key", "dummy"), TransportOptions()
        )
    assert result.listener_count == 2
    args, kwargs = session.get.call_args
    assert args[0] == "https://example/hc?api-version=2016-07"
    assert kwargs["headers"]["Authorization"].startswith("SharedAccessSignature ")
    assert kwargs["headers"]["X-PROCESS-AT"] == "ServiceBus"
    assert kwargs["allow_redirects"] is False


async def test_transport_timeout_and_factory_options():
    factory = AsyncMock()
    transport = TransportOptions(
        open_timeout=2, read_timeout=3, write_timeout=4,
        max_message_size=12345, proxy=None, websocket_factory=factory,
    )
    await transport.connect("wss://example/hc", default_factory=Mock())
    assert factory.call_args.kwargs["max_size"] == 12345
    assert factory.call_args.kwargs["proxy"] is None
    async def blocked():
        await asyncio.Event().wait()
    stream = HybridConnectionStream(
        SimpleNamespace(recv=blocked), transport=TransportOptions(read_timeout=0.01)
    )
    with pytest.raises(TimeoutError):
        await stream.receive()


async def test_elapsed_retry_budget_bounds_inflight_connection():
    receiver = listener(retry_policy=RetryPolicy(
        initial_delay=0.001, max_delay=0.001, jitter=0, max_elapsed=0.02
    ))
    receiver._should_reconnect = True
    async def blocked():
        await asyncio.Event().wait()
    with patch.object(receiver, "_connect", new=blocked):
        await asyncio.wait_for(receiver._reconnect_loop(), 0.5)
    assert receiver._terminal_failure
    assert isinstance(receiver.last_error, TimeoutError)
    with pytest.raises(RuntimeError, match="close"):
        await receiver.open()
    await receiver.close()


async def test_accept_handler_deadline_rejects_instead_of_waiting_forever():
    receiver = listener(limits=ListenerLimits(accept_timeout=0.01))
    async def blocked(context):
        await asyncio.Event().wait()
    receiver.accept_handler = blocked
    with patch.object(receiver, "_reject_rendezvous", new=AsyncMock()) as reject:
        await asyncio.wait_for(receiver._handle_accept({
            "address": "wss://example/accept", "id": "id", "connect_headers": {},
        }), 0.5)
    assert reject.await_count == 1
    assert reject.call_args.kwargs["status_code"] == 408


async def test_failed_listener_owned_close_aborts_transport():
    receiver = listener()
    ws = AsyncMock()
    ws.close.side_effect = OSError("close failed")
    ws.transport.abort = Mock()
    stream = HybridConnectionStream(ws)
    receiver._open_streams.add(stream)
    await receiver.close()
    ws.transport.abort.assert_called_once()
    assert stream.is_closed
    assert not receiver._open_streams


async def test_timed_out_write_aborts_ambiguous_stream():
    async def blocked(data):
        await asyncio.Event().wait()
    transport = SimpleNamespace(abort=Mock())
    stream = HybridConnectionStream(
        SimpleNamespace(send=blocked, transport=transport),
        transport=TransportOptions(write_timeout=0.01),
    )
    with pytest.raises(TimeoutError):
        await stream.send_bytes(b"ambiguous")
    assert stream.is_closed
    transport.abort.assert_called_once()
    with pytest.raises(RuntimeError):
        await stream.send_bytes(b"must not replay")


async def test_statusless_handshake_drops_are_transient_and_reconnect():
    dropped = InvalidMessage("did not receive a valid HTTP response")
    dropped.__cause__ = EOFError("connection closed while reading HTTP status line")
    for err in (
        dropped,
        InvalidMessage("did not receive a valid HTTP response"),
        InvalidProxyMessage("did not receive a valid HTTP response"),
        EOFError("unexpected EOF"),
    ):
        mapped = relay_error(err, listener=True)
        assert mapped.is_transient is True

    for err in (
        InvalidURI("bad://uri", "scheme isn't ws or wss"),
        InvalidProxy("bad://proxy", "invalid proxy"),
        InvalidUpgrade("Upgrade", "h2c"),
        InvalidParameterName("foo"),
        ValueError("invalid parameter"),
    ):
        mapped = relay_error(err, listener=True)
        assert mapped.is_transient is False

    receiver = listener(retry_policy=RetryPolicy(initial_delay=0.001, max_delay=0.001, jitter=0))
    receiver._should_reconnect = True
    receiver.last_error = relay_error(dropped, listener=True)

    async def recover():
        receiver._is_online = True
        receiver.last_error = None

    with patch.object(receiver, "_connect", side_effect=[dropped, None]) as connect:
        async def side_effect():
            if connect.await_count == 1:
                receiver.last_error = relay_error(dropped, listener=True)
                raise receiver.last_error
            await recover()

        connect.side_effect = side_effect
        await asyncio.wait_for(receiver._reconnect_loop(), 1)
    assert connect.await_count == 2
    assert receiver.is_online
    assert not receiver._terminal_failure


@pytest.mark.parametrize("bad_frame", [
    "unexpected-text-body",
    b"x" * (65536 + 1),
], ids=["text-frame", "oversized-binary"])
async def test_control_channel_body_frame_error_is_transient(bad_frame):
    receiver = listener(retry_policy=RetryPolicy(initial_delay=0.001, max_delay=0.001, jitter=0))
    ws = AsyncMock()
    ws.recv.side_effect = [
        json.dumps({"request": {**request(), "body": True}}),
        bad_frame,
    ]
    receiver._websocket = ws
    receiver._is_online = True
    receiver._should_reconnect = False
    await receiver._receive_loop()
    assert receiver.last_error is not None
    assert receiver.last_error.is_transient is True
    assert not receiver._terminal_failure


async def test_preissued_sas_renewal_does_not_flood_or_spin(caplog):
    now = 1_700_000_000.0
    raw_sas = f"SharedAccessSignature sr=sb%3A%2F%2Fexample%2Fhc&sig=abc&se={int(now + 20)}&skn=key"
    with patch("hybrid_connection.token_provider.time.time", return_value=now):
        sas_provider = SasTokenProvider(raw_sas)
        initial_token = sas_provider.get_token("sb://example/hc")

    receiver = listener()
    receiver._token_provider = sas_provider
    receiver._current_token = initial_token
    ws = AsyncMock()
    receiver._websocket = ws
    receiver._is_online = True

    sleeps = []

    async def fake_sleep(delay):
        sleeps.append(delay)
        current_time["value"] = now + 25.0

    current_time = {"value": now}
    with (
        patch("hybrid_connection.token_provider.time.time", side_effect=lambda: current_time["value"]),
        patch("hybrid_connection.listener.asyncio.sleep", side_effect=fake_sleep),
    ):
        await receiver._token_renewal_loop()

    ws.send.assert_not_awaited()
    assert sleeps == [20.0]
    assert isinstance(receiver.last_error, AuthorizationError)
    assert receiver.last_error.is_transient is False

    # Non-transient AuthorizationError from a renewable provider also exits cleanly once expired
    bad_cred = SimpleNamespace(
        get_token=AsyncMock(side_effect=AuthorizationError("revoked", is_transient=False))
    )
    revoked_receiver = listener()
    revoked_receiver._token_provider = AzureIdentityTokenProvider(bad_cred)
    revoked_receiver._current_token = SecurityToken_for_test("old-tok", now - 1.0)
    revoked_receiver._websocket = AsyncMock()
    revoked_receiver._is_online = True
    await revoked_receiver._token_renewal_loop()
    assert isinstance(revoked_receiver.last_error, AuthorizationError)
    assert revoked_receiver.last_error.is_transient is False


async def test_cached_identity_token_uses_observed_lifetime_and_recomputes_interval():
    now = 1_700_000_000.0
    current_time = {"value": now}
    token_calls = [
        SimpleNamespace(token="cached-tok", expires_on=now + 40.0),
        SimpleNamespace(token="fresh-tok", expires_on=now + 3600.0),
    ]
    credential = SimpleNamespace(get_token=AsyncMock(side_effect=token_calls))
    id_provider = AzureIdentityTokenProvider(credential)

    receiver = listener()
    receiver._token_provider = id_provider
    ws = AsyncMock()
    receiver._websocket = ws
    receiver._is_online = True

    sleeps = []

    async def fake_sleep(delay):
        sleeps.append(delay)
        if len(sleeps) == 1:
            # 30s remaining out of 40s observed (> 20s 50% threshold) -> no acquire yet;
            # advance into renewal window (5s remaining <= 20s threshold).
            current_time["value"] = now + 35.0
        elif len(sleeps) == 2:
            # Cached token returned unchanged -> no send, >=1s interval; advance slightly.
            current_time["value"] = now + 36.0
        else:
            receiver._is_online = False

    with (
        patch("hybrid_connection.token_provider.time.time", side_effect=lambda: current_time["value"]),
        patch("hybrid_connection.listener.asyncio.sleep", side_effect=fake_sleep),
    ):
        receiver._current_token = SecurityToken_for_test("cached-tok", now + 40.0)
        current_time["value"] = now + 10.0  # 30s remaining out of 40s (> 50% threshold)
        await receiver._token_renewal_loop()

    # Step 1 (30s > 20s): did not call credential yet
    # Step 2 (5s <= 20s): called credential -> returned unchanged "cached-tok" -> no renewToken sent, sleep >= 1.0s
    # Step 3 (4s <= 20s): called credential -> returned "fresh-tok" (+3564s) -> renewToken sent once, sleep recomputed from new expiry!
    assert credential.get_token.await_count == 2
    ws.send.assert_awaited_once()
    sent_payload = json.loads(ws.send.call_args.args[0])
    assert sent_payload["renewToken"]["token"] == "fresh-tok"
    assert sleeps[1] >= 1.0
    assert sleeps[2] > 100.0


def SecurityToken_for_test(token: str, expires_at: float):
    from hybrid_connection.token_provider import SecurityToken
    return SecurityToken(token, expires_at, "https://relay.azure.net/")


async def test_stream_requests_async_input_stream_across_control_and_rendezvous():
    seen = []

    async def handler(context):
        first = await context.request.input_stream.read(5)
        rest = await context.request.read_body_async()
        seen.append((context.request.http_method, context.request.has_entity_body, first, rest))

    receiver = listener(stream_requests=True)
    receiver._websocket = AsyncMock()
    receiver.request_handler = handler

    # 1. Control-channel POST with small body
    await receiver._handle_control_request(
        {**request(), "method": "POST", "body": True}, b"hello world"
    )
    # 2. Control-channel GET with empty body
    await receiver._handle_control_request(
        {**request(), "method": "GET", "body": False}, b""
    )
    # 3. Rendezvous GET with empty body
    async def relay(ws):
        await ws.send(json.dumps({"request": {**request(), "method": "GET", "body": False}}))
        await ws.recv()
        await ws.close()

    async with websockets.serve(relay, "127.0.0.1", 0) as server:
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        await receiver._handle_rendezvous_request(url)

    assert seen == [
        ("POST", True, b"hello", b" world"),
        ("GET", False, b"", b""),
        ("GET", False, b"", b""),
    ]
    await receiver.close()


async def test_max_http_body_size_enforced_across_control_and_rendezvous():
    invoked = []
    receiver = listener(limits=ListenerLimits(max_http_body_size=8))

    async def handler(context):
        invoked.append(context.request.read_body())

    receiver.request_handler = handler
    ws = AsyncMock()
    ws.recv.side_effect = [
        json.dumps({"request": {**request(), "id": "oversized", "method": "POST", "body": True}}),
        b"0123456789abcdef",
        json.dumps({"request": {**request(), "id": "ok", "method": "POST", "body": True}}),
        b"1234",
        asyncio.CancelledError(),
    ]
    receiver._websocket = ws
    receiver._is_online = True

    try:
        with pytest.raises(asyncio.CancelledError):
            await receiver._receive_loop()
        if receiver._dispatch_tasks:
            await asyncio.gather(*receiver._dispatch_tasks)
        sent = [json.loads(call.args[0]) for call in ws.send.call_args_list if isinstance(call.args[0], str)]
        by_id = {msg["response"]["requestId"]: msg["response"]["statusCode"] for msg in sent}
        assert by_id["oversized"] == 413
        assert by_id["ok"] == 200
        assert invoked == [b"1234"]
        assert receiver.is_online
    finally:
        await receiver.close()

    # Streaming rendezvous request exceeding max_http_body_size returns 413 cleanly
    stream_receiver = listener(
        stream_requests=True, limits=ListenerLimits(max_http_body_size=8)
    )

    async def stream_handler(context):
        await context.request.read_body_async()

    stream_receiver.request_handler = stream_handler
    rendezvous_responses = []

    async def relay(rws):
        await rws.send(json.dumps({"request": {**request(), "id": "rv-big", "method": "POST", "body": True}}))
        async def chunks():
            yield b"12345"
            yield b"67890"
        await rws.send(chunks())
        rendezvous_responses.append(json.loads(await rws.recv()))
        await rws.close()

    async with websockets.serve(relay, "127.0.0.1", 0) as server:
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        await stream_receiver._handle_rendezvous_request(url)
    assert rendezvous_responses[0]["response"]["statusCode"] == 413
    await stream_receiver.close()

    # Buffered rendezvous request exceeding max_http_body_size returns 413 cleanly
    buffered_receiver = listener(
        stream_requests=False, limits=ListenerLimits(max_http_body_size=8)
    )
    buffered_receiver.request_handler = handler
    buffered_responses = []

    async def relay_buffered(rws):
        await rws.send(json.dumps({"request": {**request(), "id": "rv-buf", "method": "POST", "body": True}}))
        await rws.send(b"0123456789")
        buffered_responses.append(json.loads(await rws.recv()))
        await rws.close()

    async with websockets.serve(relay_buffered, "127.0.0.1", 0) as server:
        url = f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}"
        await buffered_receiver._handle_rendezvous_request(url)
    assert buffered_responses[0]["response"]["statusCode"] == 413
    assert invoked == [b"1234"]
    await buffered_receiver.close()


async def test_stream_read_failure_aborts_without_masking_original_error():
    async def failing_recv(decode=False):
        raise OSError("socket reset")
        yield b""  # pragma: no cover

    async def broken_close(*args, **kwargs):
        raise TimeoutError("close handshake timed out")

    transport = SimpleNamespace(abort=Mock())
    ws = SimpleNamespace(
        recv_streaming=failing_recv,
        close=broken_close,
        transport=transport,
    )
    stream = HybridConnectionStream(ws, transport=TransportOptions(read_timeout=1.0))
    with pytest.raises(RelayError, match="socket reset") as exc_info:
        await stream.read(16)
    assert not isinstance(exc_info.value, RelayTimeoutError)
    assert isinstance(exc_info.value.__cause__, OSError)
    assert stream.is_closed
    transport.abort.assert_called_once()

    # CancelledError during read() also aborts without awaiting hung close()
    async def hanging_recv(decode=False):
        await asyncio.Event().wait()
        yield b""  # pragma: no cover

    async def hanging_close(*args, **kwargs):
        await asyncio.Event().wait()

    cancel_transport = SimpleNamespace(abort=Mock())
    cancel_stream = HybridConnectionStream(
        SimpleNamespace(recv_streaming=hanging_recv, close=hanging_close, transport=cancel_transport)
    )
    read_task = asyncio.create_task(cancel_stream.read(16))
    await asyncio.sleep(0.01)
    read_task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(read_task, 0.5)
    assert cancel_stream.is_closed
    cancel_transport.abort.assert_called_once()


def test_redact_preserves_diagnostics_and_redacts_keys_and_encoded_sas():
    conn_str = (
        "Endpoint=sb://example.servicebus.windows.net/;"
        "SharedAccessKeyName=RootManageSharedAccessKey;"
        "SharedAccessKey=superSecretKeyValue==;EntityPath=hc"
    )
    redacted_conn = redact(conn_str)
    assert "superSecretKeyValue" not in redacted_conn
    assert "EntityPath=hc" in redacted_conn

    sas_conn = (
        "Endpoint=sb://example/;EntityPath=hc;"
        "SharedAccessSignature=SharedAccessSignature sr=x&sig=mySasSecret;OperationTimeout=00:01:00"
    )
    redacted_sas_conn = redact(sas_conn)
    assert "mySasSecret" not in redacted_sas_conn
    assert "OperationTimeout=00:01:00" in redacted_sas_conn

    encoded = "https://example/?auth=SharedAccessSignature%20sr%3Dx%26sig%3DencodedSecret&TrackingId=trk-9"
    redacted_encoded = redact(encoded)
    assert "encodedSecret" not in redacted_encoded
    assert "TrackingId=trk-9" in redacted_encoded

    plus_encoded = "https://example/?auth=SharedAccessSignature+sr%3Dx%26sig%3DplusSecret"
    assert "plusSecret" not in redact(plus_encoded)

    diag_bearer = ValueError("Authorization: Bearer secret.jwt.value TrackingId:trk-bearer")
    err_bearer = relay_error(diag_bearer)
    assert "secret.jwt.value" not in str(err_bearer)
    assert err_bearer.tracking_id == "trk-bearer"

    diag_sas = ValueError("SharedAccessSignature sr=x&sig=sasSecret&se=1&skn=k TrackingId:trk-sas")
    err_sas = relay_error(diag_sas)
    assert "sasSecret" not in str(err_sas)
    assert err_sas.tracking_id == "trk-sas"


def test_package_hygiene_and_py_typed():
    import sys
    from pathlib import Path
    import hybrid_connection

    pkg_dir = Path(hybrid_connection.__file__).resolve().parent
    assert not (pkg_dir.parent / "__init__.py").exists()
    assert "src.hybrid_connection" not in sys.modules
    assert (pkg_dir / "py.typed").is_file()
