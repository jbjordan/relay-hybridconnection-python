"""
Integration tests for HybridConnectionListener with live Azure Relay.

These tests connect to a real Azure Relay instance to validate
the full request/response cycle. They are skipped when relay-python is unset
or SKIP_INTEGRATION is enabled (1, true, yes, or on).
"""
import asyncio
import hashlib
from urllib.parse import urlsplit

import aiohttp
import pytest

from hybrid_connection import (
    AuthorizationError,
    HybridConnectionClient,
    HybridConnectionListener,
    RelayConnectionStringBuilder,
    TokenProvider,
)

# The shared test fixture gates live tests before any network access.
pytestmark = [
    pytest.mark.integration,
    pytest.mark.timeout(120)  # 2 minute timeout for integration tests
]


def _relay_auth_headers(connection_string: str, relay_url: str) -> dict[str, str]:
    """Build optional ServiceBusAuthorization header so HTTP tests work with or without anonymous access."""
    builder = RelayConnectionStringBuilder(connection_string)
    provider = builder.create_token_provider()
    if provider is None:
        return {}
    return {"ServiceBusAuthorization": provider.get_token(relay_url).token}


def _relay_session(connection_string: str, relay_url: str) -> aiohttp.ClientSession:
    return aiohttp.ClientSession(headers=_relay_auth_headers(connection_string, relay_url))


@pytest.fixture
def relay_url(connection_string):
    """Build the relay URL from connection string."""
    address = RelayConnectionStringBuilder(connection_string).build_uri()
    return urlsplit(address)._replace(scheme="https").geturl()


@pytest.mark.asyncio
async def test_connection_to_relay(connection_string):
    """Test that listener can connect to Azure Relay."""
    listener = HybridConnectionListener.from_connection_string(connection_string)
    
    # Track connection events
    events = []
    listener.on_connecting = lambda: events.append("connecting")
    listener.on_online = lambda: events.append("online")
    listener.on_offline = lambda: events.append("offline")
    
    # Open the listener
    await listener.open()
    
    # Wait a moment for events to fire
    await asyncio.sleep(1)
    
    # Verify we got the expected events and are online
    assert "connecting" in events
    assert "online" in events
    assert listener.is_online
    
    # Close the listener
    await listener.close()
    
    # Wait for close to complete
    await asyncio.sleep(0.5)
    
    # Verify offline event and state
    assert "offline" in events
    assert not listener.is_online


@pytest.mark.asyncio
async def test_simple_get_request_response(connection_string, relay_url):
    """Test sending a GET request and receiving a response."""
    listener = HybridConnectionListener.from_connection_string(connection_string)
    
    # Track received requests
    received_requests = []
    
    async def request_handler(context):
        """Handle incoming requests."""
        received_requests.append({
            "method": context.request.http_method,
            "url": context.request.url,
            "headers": dict(context.request.headers)
        })
        
        # Send a simple response
        context.response.status_code = 200
        context.response.status_description = "OK"
        context.response.headers["Content-Type"] = "text/plain"
        context.response.output_stream.write(b"Hello from integration test!")
        await context.response.close()
    
    listener.request_handler = request_handler
    
    # Open the listener
    await listener.open()
    
    # Wait for listener to be fully online
    await asyncio.sleep(2)
    
    try:
        # Send a request via HTTP
        async with _relay_session(connection_string, relay_url) as session:
            async with session.get(relay_url) as response:
                status = response.status
                body = await response.text()
        
        # Verify the response
        assert status == 200
        assert body == "Hello from integration test!"
        
        # Verify the listener received the request
        assert len(received_requests) == 1
        assert received_requests[0]["method"] == "GET"
    
    finally:
        await listener.close()


@pytest.mark.asyncio
async def test_post_request_with_body(connection_string, relay_url):
    """Test sending a POST request with body and receiving response."""
    listener = HybridConnectionListener.from_connection_string(connection_string)
    
    # Track received requests
    received_requests = []
    
    async def request_handler(context):
        """Handle incoming requests."""
        # Read the request body
        body = context.request.input_stream.read() if context.request.has_entity_body else b""
        
        received_requests.append({
            "method": context.request.http_method,
            "url": context.request.url,
            "body": body.decode("utf-8") if body else "",
            "has_body": context.request.has_entity_body
        })
        
        # Echo the body back in the response
        context.response.status_code = 200
        context.response.status_description = "OK"
        context.response.headers["Content-Type"] = "text/plain"
        context.response.output_stream.write(b"Received: " + body)
        await context.response.close()
    
    listener.request_handler = request_handler
    
    # Open the listener
    await listener.open()
    
    # Wait for listener to be fully online
    await asyncio.sleep(2)
    
    try:
        # Send a POST request with body
        test_body = "Test payload from integration test"
        async with _relay_session(connection_string, relay_url) as session:
            async with session.post(relay_url, data=test_body) as response:
                status = response.status
                body = await response.text()
        
        # Verify the response
        assert status == 200
        assert body == f"Received: {test_body}"
        
        # Verify the listener received the request with body
        assert len(received_requests) == 1
        assert received_requests[0]["method"] == "POST"
        assert received_requests[0]["has_body"] is True
        assert received_requests[0]["body"] == test_body
    
    finally:
        await listener.close()


@pytest.mark.asyncio
async def test_multiple_sequential_requests(connection_string, relay_url):
    """Test handling multiple sequential requests."""
    listener = HybridConnectionListener.from_connection_string(connection_string)
    
    # Track received requests
    request_count = 0
    
    async def request_handler(context):
        """Handle incoming requests."""
        nonlocal request_count
        request_count += 1
        
        # Send a simple response
        context.response.status_code = 200
        context.response.status_description = "OK"
        context.response.headers["Content-Type"] = "text/plain"
        context.response.output_stream.write(f"Response {request_count}".encode())
        await context.response.close()
    
    listener.request_handler = request_handler
    
    # Open the listener
    await listener.open()
    
    # Wait for listener to be fully online
    await asyncio.sleep(2)
    
    try:
        # Send multiple requests
        async with _relay_session(connection_string, relay_url) as session:
            for i in range(3):
                async with session.get(relay_url) as response:
                    status = response.status
                    body = await response.text()
                    
                    # Verify each response
                    assert status == 200
                    assert body == f"Response {i + 1}"
        
        # Verify all requests were received
        assert request_count == 3
    
    finally:
        await listener.close()


@pytest.mark.asyncio
async def test_request_with_custom_headers(connection_string, relay_url):
    """Test that custom headers are passed through correctly."""
    listener = HybridConnectionListener.from_connection_string(connection_string)
    
    # Track received requests
    received_headers = {}
    
    async def request_handler(context):
        """Handle incoming requests."""
        nonlocal received_headers
        received_headers = dict(context.request.headers)
        
        # Send a simple response
        context.response.status_code = 200
        context.response.status_description = "OK"
        context.response.headers["X-Custom-Response"] = "test-value"
        context.response.output_stream.write(b"OK")
        await context.response.close()
    
    listener.request_handler = request_handler
    
    # Open the listener
    await listener.open()
    
    # Wait for listener to be fully online
    await asyncio.sleep(2)
    
    try:
        # Send a request with custom headers
        custom_headers = {
            "X-Custom-Header": "test-header-value",
            "X-Request-ID": "12345"
        }
        
        async with _relay_session(connection_string, relay_url) as session:
            async with session.get(relay_url, headers=custom_headers) as response:
                status = response.status
                response_headers = dict(response.headers)
        
        # Verify the response
        assert status == 200
        
        # Verify custom headers were received by listener
        assert "X-Custom-Header" in received_headers
        assert received_headers["X-Custom-Header"] == "test-header-value"
        assert "X-Request-ID" in received_headers
        assert received_headers["X-Request-ID"] == "12345"
        
        # Verify custom response header was returned
        assert "X-Custom-Response" in response_headers
        assert response_headers["X-Custom-Response"] == "test-value"
    
    finally:
        await listener.close()


@pytest.mark.asyncio
async def test_websocket_duplex_rendezvous_and_shutdown(connection_string):
    """Verify live WebSocket rendezvous text, binary, and graceful write-side shutdown."""
    listener = HybridConnectionListener.from_connection_string(connection_string)
    client = HybridConnectionClient.from_connection_string(connection_string)

    await listener.open()
    try:
        accept_task = asyncio.create_task(listener.accept_connection())
        sender_stream = await client.create_connection(
            request_headers={"X-Integration-Role": "duplex-sender"}
        )
        listener_stream = await asyncio.wait_for(accept_task, timeout=15)

        try:
            assert listener_stream.connect_headers.get("X-Integration-Role") == "duplex-sender"

            # Text frame: sender -> listener
            await sender_stream.send_text("hello over live relay")
            text_payload, text_kind = await listener_stream.receive()
            assert (text_payload, text_kind) == ("hello over live relay", "text")

            # Binary frame: listener -> sender
            binary_data = bytes(range(256)) * 16
            await listener_stream.send_bytes(binary_data)
            bin_payload, bin_kind = await sender_stream.receive()
            assert (bin_payload, bin_kind) == (binary_data, "binary")

            # Byte-stream write + half-close shutdown: sender -> listener reads until EOF
            await sender_stream.write(b"part-one:")
            await sender_stream.write(b"part-two")
            await sender_stream.shutdown()

            received_parts = []
            while chunk := await listener_stream.read(4096):
                received_parts.append(chunk)
            assert b"".join(received_parts) == b"part-one:part-two"
        finally:
            await sender_stream.close()
            await listener_stream.close()
    finally:
        await listener.close()


@pytest.mark.asyncio
async def test_accept_handler_rejection_and_subprotocol_negotiation(connection_string):
    """Verify custom 403 WebSocket rejection and Sec-WebSocket-Protocol negotiation."""
    listener = HybridConnectionListener.from_connection_string(
        connection_string,
        subprotocols=["relay.echo.v1"],
    )

    def verify_client(context):
        if context.request.get_header("X-Client-Token") != "allow-me":
            context.response.status_code = 403
            context.response.status_description = "Forbidden client"
            return False
        return True

    listener.accept_handler = verify_client
    client = HybridConnectionClient.from_connection_string(connection_string)

    await listener.open()
    try:
        # 1. Unauthorized sender receives AuthorizationError (HTTP 403)
        with pytest.raises(AuthorizationError) as exc_info:
            await client.create_connection(request_headers={"X-Client-Token": "deny-me"})
        assert exc_info.value.status_code == 403

        # 2. Authorized sender negotiates the shared subprotocol end-to-end
        accept_task = asyncio.create_task(listener.accept_connection())
        sender_stream = await client.create_connection(
            request_headers={"X-Client-Token": "allow-me"},
            subprotocols=["unsupported.v0", "relay.echo.v1"],
        )
        listener_stream = await asyncio.wait_for(accept_task, timeout=15)

        try:
            assert sender_stream.websocket.subprotocol == "relay.echo.v1"
            assert listener_stream.websocket.subprotocol == "relay.echo.v1"

            await sender_stream.send_text("subprotocol-ok")
            echoed, kind = await listener_stream.receive()
            assert (echoed, kind) == ("subprotocol-ok", "text")
        finally:
            await sender_stream.close()
            await listener_stream.close()
    finally:
        await listener.close()


@pytest.mark.asyncio
async def test_large_http_request_and_response_over_rendezvous(connection_string, relay_url):
    """Verify >64 KiB HTTP request and response bodies traverse Azure Relay rendezvous sockets."""
    listener = HybridConnectionListener.from_connection_string(connection_string)
    large_request_body = (b"request-block-" * 7500)  # ~105 KiB (> 64 KiB control limit)
    large_response_body = (b"response-block-" * 9000)  # ~135 KiB (> 64 KiB control limit)
    expected_request_sha = hashlib.sha256(large_request_body).hexdigest()

    async def handle_large_payloads(context):
        incoming = context.request.read_body()
        context.response.status_code = 200
        context.response.headers["Content-Type"] = "application/octet-stream"
        context.response.headers["X-Request-Sha256"] = hashlib.sha256(incoming).hexdigest()
        context.response.headers["X-Request-Bytes"] = str(len(incoming))
        context.response.output_stream.write(large_response_body)
        await context.response.close()

    listener.request_handler = handle_large_payloads

    await listener.open()
    try:
        async with _relay_session(connection_string, relay_url) as session:
            # 1. Large POST (>64 KiB request pointer) + large (>64 KiB) response
            async with session.post(relay_url, data=large_request_body) as resp:
                body = await resp.read()
                assert resp.status == 200
                assert resp.headers.get("X-Request-Bytes") == str(len(large_request_body))
                assert resp.headers.get("X-Request-Sha256") == expected_request_sha
                assert body == large_response_body

            # 2. Small GET over control channel upgraded to rendezvous for >64 KiB response
            async with session.get(relay_url) as resp:
                upgraded_body = await resp.read()
                assert resp.status == 200
                assert resp.headers.get("X-Request-Bytes") == "0"
                assert upgraded_body == large_response_body
    finally:
        await listener.close()


@pytest.mark.asyncio
async def test_streaming_http_request_and_streaming_response(connection_string, relay_url):
    """Verify incremental HTTP request reading (stream_requests=True) and write_async response streaming."""
    listener = HybridConnectionListener.from_connection_string(
        connection_string,
        stream_requests=True,
    )

    async def stream_echo_handler(context):
        context.response.status_code = 200
        context.response.headers["Content-Type"] = "application/octet-stream"
        total_received = 0
        async for chunk in context.request.iter_body(chunk_size=16384):
            total_received += len(chunk)
            await context.response.output_stream.write_async(chunk)
        await context.response.output_stream.write_async(f"|total={total_received}".encode("ascii"))
        await context.response.close()

    listener.request_handler = stream_echo_handler
    source_chunks = [b"A" * 32768, b"B" * 32768, b"C" * 16384]  # 80 KiB total

    async def upload_chunks():
        for part in source_chunks:
            yield part
            await asyncio.sleep(0.05)

    await listener.open()
    try:
        async with _relay_session(connection_string, relay_url) as session:
            async with session.post(relay_url, data=upload_chunks()) as resp:
                response_bytes = await resp.read()
                assert resp.status == 200
                expected = b"".join(source_chunks) + f"|total={sum(len(c) for c in source_chunks)}".encode("ascii")
                assert response_bytes == expected
    finally:
        await listener.close()


@pytest.mark.asyncio
async def test_live_runtime_information_reports_active_listener(connection_string):
    """Verify get_runtime_information() returns live metadata including listener_count >= 1."""
    listener = HybridConnectionListener.from_connection_string(connection_string)
    client = HybridConnectionClient.from_connection_string(connection_string)

    await listener.open()
    try:
        listener_info = await listener.get_runtime_information()
        client_info = await client.get_runtime_information()

        assert listener_info.listener_count >= 1
        assert client_info.listener_count >= 1
        assert isinstance(listener_info.requires_client_authorization, bool)
    finally:
        await listener.close()


@pytest.mark.asyncio
async def test_live_token_renewal_over_open_control_channel(connection_string, relay_url):
    """Verify traffic before and after the initial SAS expires without a reconnect."""
    builder = RelayConnectionStringBuilder(connection_string)
    if not builder.shared_access_key_name or not builder.shared_access_key:
        pytest.skip("Live token renewal test requires a SharedAccessKey connection string")
    short_lived_provider = TokenProvider(
        builder.shared_access_key_name,
        builder.shared_access_key,
        token_validity_seconds=8,
    )
    listener = HybridConnectionListener(builder.build_uri(), short_lived_provider)

    async def ok_handler(context):
        context.response.status_code = 200
        context.response.output_stream.write(b"still-online-after-renewal")
        await context.response.close()

    async def check_traffic(session):
        async with session.get(relay_url) as resp:
            assert resp.status == 200
            assert await resp.read() == b"still-online-after-renewal"

    listener.request_handler = ok_handler
    await listener.open()
    try:
        initial_token = listener._current_token
        initial_channel = listener._websocket
        assert initial_token is not None and initial_channel is not None

        async with _relay_session(connection_string, relay_url) as session:
            await check_traffic(session)
            async with asyncio.timeout(12):
                while (
                    not initial_token.is_expired
                    or listener._current_token.token == initial_token.token
                ):
                    await asyncio.sleep(0.25)
            assert not listener._current_token.is_expired
            await check_traffic(session)

        assert listener.is_online
        assert listener._websocket is initial_channel
    finally:
        await listener.close()

