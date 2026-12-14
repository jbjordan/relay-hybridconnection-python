"""
In-process integration tests for the rendezvous protocol.

These tests stand up a fake Azure Relay service over loopback using
``websockets.serve`` and validate that the listener and client successfully
complete a rendezvous WebSocket handshake, exchange data both ways, and
clean up.

The fake service implements only the subset of the Hybrid Connections
protocol required by the test scenarios: it waits for a listener decision
before completing the sender handshake, then either rejects the sender or
bridges it to the paired rendezvous WebSocket.
"""

import asyncio
import json
import secrets
import string
from urllib.parse import parse_qsl, urlsplit

import pytest
import websockets
from websockets.asyncio.server import ServerConnection
from websockets.http11 import Request, Response

from hybrid_connection.client import HybridConnectionClient
from hybrid_connection.errors import AuthorizationError
from hybrid_connection.listener import HybridConnectionListener
from hybrid_connection.token_provider import TokenProvider


def _random_sas_key(length: int = 44) -> str:
    alphabet = string.ascii_letters + string.digits + "+/"
    return "".join(secrets.choice(alphabet) for _ in range(length - 1)) + "="


@pytest.fixture
async def fake_relay():
    """Stand up a fake relay on a free loopback port."""
    relay = FakeRelay()
    server = await websockets.serve(
        relay.handle, "127.0.0.1", 0, process_request=relay.process_request, max_size=None
    )
    relay.port = server.sockets[0].getsockname()[1]
    relay.server = server
    try:
        yield relay
    finally:
        server.close()
        await server.wait_closed()


class FakeRelay:
    """A tiny in-process fake of the Azure Relay service.

    Implements just enough of the Hybrid Connections protocol to let our
    listener and client perform a rendezvous WebSocket handshake.
    """

    def __init__(self) -> None:
        self.port: int = 0
        self.server = None
        self._listeners: dict[str, ServerConnection] = {}
        self._pending: dict[str, asyncio.Future[ServerConnection | tuple[int, str]]] = {}
        self._peers: dict[ServerConnection, ServerConnection] = {}

    @property
    def namespace(self) -> str:
        return f"127.0.0.1:{self.port}"

    async def process_request(
        self, websocket: ServerConnection, request: Request
    ) -> Response | None:
        """Relay the listener's decision while the sender can still receive HTTP errors."""
        parsed = urlsplit(request.path)
        params = dict(parse_qsl(parsed.query))
        action = params.get("sb-hc-action")
        if action == "accept" and "sb-hc-statusCode" in params:
            pending = self._pending.get(parsed.path.removeprefix("/$rendezvous/"))
            if pending is not None and not pending.done():
                pending.set_result((
                    int(params["sb-hc-statusCode"]), params.get("sb-hc-statusDescription", "")
                ))
            # Relay acknowledges a rejection with HTTP 410 on the listener side.
            return websocket.respond(410, "Gone")

        if action != "connect" or not parsed.path.startswith("/$hc/"):
            return None
        listener = self._listeners.get(parsed.path)
        if listener is None:
            return websocket.respond(404, "No listener registered")

        rid = params.get("sb-hc-id") or secrets.token_hex(8)
        accept_url = f"ws://{self.namespace}/$rendezvous/{rid}?sb-hc-action=accept&sb-hc-id={rid}"
        accept_msg = json.dumps({
            "accept": {
                "address": accept_url,
                "id": rid,
                "connectHeaders": {"Host": self.namespace},
            }
        })
        decision = asyncio.get_running_loop().create_future()
        self._pending[rid] = decision
        try:
            await listener.send(accept_msg)
            result = await asyncio.wait_for(decision, timeout=5)
        except asyncio.TimeoutError:
            return websocket.respond(504, "Rendezvous timeout")
        finally:
            self._pending.pop(rid, None)

        if isinstance(result, tuple):
            status, description = result
            response = websocket.respond(status, description)
            response.reason_phrase = description
            return response
        self._peers[websocket] = result
        return None

    async def handle(self, websocket: ServerConnection) -> None:
        parsed = urlsplit(websocket.request.path)
        action = dict(parse_qsl(parsed.query)).get("sb-hc-action")
        if parsed.path.startswith("/$hc/") and action == "listen":
            self._listeners[parsed.path] = websocket
            try:
                await websocket.wait_closed()
            finally:
                self._listeners.pop(parsed.path, None)
        elif websocket in self._peers:
            await _bridge(websocket, self._peers.pop(websocket))
        elif parsed.path.startswith("/$rendezvous/") and action == "accept":
            pending = self._pending.get(parsed.path.removeprefix("/$rendezvous/"))
            if pending is None or pending.done():
                await websocket.close(code=1011, reason="unknown rendezvous id")
                return
            pending.set_result(websocket)
            await websocket.wait_closed()
        else:
            await websocket.close(code=1008, reason="unknown route")


async def _bridge(a, b) -> None:
    async def relay(src, dst):
        try:
            async for message in src:
                await dst.send(message)
        finally:
            await dst.close()

    await asyncio.gather(relay(a, b), relay(b, a))


def _make_listener(fake_relay: FakeRelay) -> HybridConnectionListener:
    provider = TokenProvider("RootManageSharedAccessKey", _random_sas_key())
    listener = HybridConnectionListener(
        f"sb://{fake_relay.namespace}/hc1", provider
    )
    # Override the protocol URL builder to use ws:// for the loopback test.
    from hybrid_connection.protocol import ProtocolHandler
    original_build = ProtocolHandler.build_control_channel_url

    def _ws(namespace, path, token):
        return f"ws://{namespace}/$hc/{path}?sb-hc-action=listen&sb-hc-token=token"

    listener._protocol_handler.build_control_channel_url = _ws  # type: ignore[assignment]
    return listener


def _make_client(fake_relay: FakeRelay) -> HybridConnectionClient:
    client = HybridConnectionClient(f"sb://{fake_relay.namespace}/hc1")
    # Patch the protocol URL builder to use ws:// for loopback.
    original = client._build_connect_url

    def _ws(*, hc_id=None, token=None):
        url = original(hc_id=hc_id, token=token)
        return url.replace("wss://", "ws://", 1)

    client._build_connect_url = _ws  # type: ignore[assignment]
    return client


pytestmark = pytest.mark.timeout(15)


@pytest.mark.asyncio
async def test_rendezvous_round_trip(fake_relay):
    """Listener accepts a sender's WebSocket and the two exchange messages."""
    listener = _make_listener(fake_relay)
    await listener.open()
    try:
        assert listener.is_online

        client = _make_client(fake_relay)

        # Sender opens a connection in the background.
        sender_task = asyncio.create_task(client.create_connection())

        # Listener side: get the accepted rendezvous stream.
        listener_stream = await asyncio.wait_for(
            listener.accept_connection(), timeout=5
        )
        sender_stream = await sender_task

        # Round-trip: client -> listener
        await sender_stream.send_text("ping")
        payload, kind = await asyncio.wait_for(listener_stream.receive(), timeout=2)
        assert kind == "text"
        assert payload == "ping"

        # Round-trip: listener -> client
        await listener_stream.send_bytes(b"pong")
        payload, kind = await asyncio.wait_for(sender_stream.receive(), timeout=2)
        assert kind == "binary"
        assert payload == b"pong"

        await listener_stream.close()
        await sender_stream.close()
    finally:
        await listener.close()


@pytest.mark.asyncio
async def test_websocket_samples_round_trip(fake_relay, mocker, run_sample_cli):
    """Run the sender CLI against the sample echo handler over loopback."""
    from samples import websocket_listener

    listener = _make_listener(fake_relay)
    listener.accept_handler = websocket_listener.accept_handler
    mocker.patch.object(
        HybridConnectionClient, "from_connection_string", return_value=_make_client(fake_relay)
    )
    await listener.open()
    try:
        async with asyncio.TaskGroup() as tasks:
            sender = tasks.create_task(run_sample_cli("websocket_sender.py"))
            stream = await asyncio.wait_for(listener.accept_connection(), timeout=5)
            await websocket_listener.echo(stream)
        assert sender.result() == 0
        assert stream.is_closed
    finally:
        await listener.close()


@pytest.mark.asyncio
async def test_accept_handler_can_reject(fake_relay):
    """The sender sees the listener's status and reason instead of an open socket."""
    listener = _make_listener(fake_relay)

    def reject_handler(context):
        context.response.status_code = 401
        context.response.status_description = "Not allowed"
        return False

    listener.accept_handler = reject_handler

    await listener.open()
    try:
        client = _make_client(fake_relay)
        with pytest.raises(AuthorizationError, match="Not allowed") as exc_info:
            await asyncio.wait_for(client.create_connection(), timeout=6)
        assert exc_info.value.status_code == 401
    finally:
        await listener.close()
