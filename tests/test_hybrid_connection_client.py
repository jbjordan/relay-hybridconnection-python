"""Unit tests for HybridConnectionClient (sender side)."""

import secrets
import string
from unittest.mock import AsyncMock, MagicMock, patch
from urllib.parse import parse_qs, urlsplit
from uuid import uuid4

import pytest

from hybrid_connection.client import HybridConnectionClient
from hybrid_connection.token_provider import TokenProvider


def _random_sas_key(length: int = 44) -> str:
    alphabet = string.ascii_letters + string.digits + "+/"
    return "".join(secrets.choice(alphabet) for _ in range(length - 1)) + "="


CONNECTION_STRING = (
    "Endpoint=sb://contoso.servicebus.windows.net/;"
    "SharedAccessKeyName=RootManageSharedAccessKey;"
    f"SharedAccessKey={_random_sas_key()};"
    "EntityPath=hc1"
)


class TestConstruction:
    def test_construct_with_address_only_anonymous(self):
        client = HybridConnectionClient("sb://contoso.servicebus.windows.net/hc1")
        assert client.address == "sb://contoso.servicebus.windows.net/hc1"
        assert client.token_provider is None

    def test_construct_with_token_provider(self):
        provider = TokenProvider("name", "key")
        client = HybridConnectionClient(
            "sb://contoso.servicebus.windows.net/hc1", provider
        )
        assert client.token_provider is provider

    def test_construct_rejects_empty_address(self):
        with pytest.raises(ValueError):
            HybridConnectionClient("")


class TestFromConnectionString:
    def test_authenticated_from_connection_string(self):
        client = HybridConnectionClient.from_connection_string(CONNECTION_STRING)
        assert "contoso.servicebus.windows.net/hc1" in client.address
        assert client.token_provider is not None

    def test_anonymous_from_connection_string(self):
        """Anonymous senders may omit SharedAccessKeyName/SharedAccessKey."""
        conn = "Endpoint=sb://contoso.servicebus.windows.net/;EntityPath=hc1"
        client = HybridConnectionClient.from_connection_string(conn)
        assert client.token_provider is None
        assert "contoso.servicebus.windows.net/hc1" in client.address

    def test_missing_entity_path_raises(self):
        conn = (
            "Endpoint=sb://contoso.servicebus.windows.net/;"
            "SharedAccessKeyName=RootManageSharedAccessKey;"
            f"SharedAccessKey={_random_sas_key()}"
        )
        with pytest.raises(ValueError):
            HybridConnectionClient.from_connection_string(conn)

    def test_empty_connection_string_raises(self):
        with pytest.raises(ValueError):
            HybridConnectionClient.from_connection_string("")


class TestCreateConnection:
    def test_connect_preserves_urls_in_application_query(self):
        client = HybridConnectionClient(
            "sb://contoso.servicebus.windows.net/hc1?redirect=https://example.com/next"
        )

        query = parse_qs(urlsplit(client._build_connect_url()).query)
        assert query["redirect"] == ["https://example.com/next"]
        assert query["sb-hc-action"] == ["connect"]

    @pytest.mark.asyncio
    async def test_create_connection_anonymous_builds_correct_url(self):
        client = HybridConnectionClient("sb://contoso.servicebus.windows.net/hc1")

        fake_ws = MagicMock()
        fake_ws.send = AsyncMock()
        fake_ws.recv = AsyncMock()
        fake_ws.close = AsyncMock()

        with patch(
            "hybrid_connection.client.websockets.connect",
            new=AsyncMock(return_value=fake_ws),
        ) as connect:
            stream = await client.create_connection()

        connect.assert_awaited_once()
        url = connect.call_args.args[0]
        assert url.startswith("wss://contoso.servicebus.windows.net/$hc/hc1?")
        assert "sb-hc-action=connect" in url
        assert "sb-hc-token" not in url

        assert stream.websocket is fake_ws

    @pytest.mark.asyncio
    async def test_create_connection_authenticated_includes_token(self):
        provider = TokenProvider("RootManageSharedAccessKey", _random_sas_key())
        client = HybridConnectionClient(
            "sb://contoso.servicebus.windows.net/hc1", provider
        )

        fake_ws = MagicMock()
        with patch(
            "hybrid_connection.client.websockets.connect",
            new=AsyncMock(return_value=fake_ws),
        ) as connect:
            await client.create_connection()

        url = connect.call_args.args[0]
        assert "sb-hc-action=connect" in url
        assert "sb-hc-token=" in url

    @pytest.mark.asyncio
    async def test_create_connection_passes_additional_headers(self):
        client = HybridConnectionClient("sb://contoso.servicebus.windows.net/hc1")

        with patch(
            "hybrid_connection.client.websockets.connect",
            new=AsyncMock(return_value=MagicMock()),
        ) as connect:
            await client.create_connection(
                request_headers={"X-MyApp": "v1", "Sec-WebSocket-Protocol": "echo"}
            )

        kwargs = connect.call_args.kwargs
        assert kwargs["additional_headers"] == {
            "X-MyApp": "v1",
        }
        assert kwargs["subprotocols"] == ["echo"]

    @pytest.mark.asyncio
    async def test_create_connection_includes_hc_id(self):
        client = HybridConnectionClient("sb://contoso.servicebus.windows.net/hc1")
        tracking_id = str(uuid4())

        with patch(
            "hybrid_connection.client.websockets.connect",
            new=AsyncMock(return_value=MagicMock()),
        ) as connect:
            stream = await client.create_connection(hc_id=tracking_id)

        url = connect.call_args.args[0]
        assert f"sb-hc-id={tracking_id}" in url
        assert stream.tracking_id == tracking_id

    @pytest.mark.asyncio
    async def test_create_connection_rejects_duplicate_subprotocol_specification(self):
        """Passing subprotocols both via request_headers and the subprotocols kwarg raises ValueError."""
        client = HybridConnectionClient("sb://contoso.servicebus.windows.net/hc1")

        with pytest.raises(ValueError, match="Specify subprotocols only once"):
            await client.create_connection(
                request_headers={"Sec-WebSocket-Protocol": "chat"},
                subprotocols=["chat"],
            )

    @pytest.mark.asyncio
    async def test_create_connection_wraps_handshake_and_timeout_failures_as_relay_errors(self):
        """Handshake rejections and open timeouts surface as structured RelayError subclasses."""
        from websockets.datastructures import Headers
        from websockets.exceptions import InvalidStatus
        from websockets.http11 import Response
        from hybrid_connection.errors import AuthorizationError, RelayTimeoutError
        from hybrid_connection.options import TransportOptions

        client = HybridConnectionClient(
            "sb://contoso.servicebus.windows.net/hc1",
            transport=TransportOptions(open_timeout=0.05),
        )

        # 1. HTTP 401 from listener accept_handler / Relay auth -> AuthorizationError
        rejected = InvalidStatus(Response(401, "Unauthorized sender", Headers()))
        with patch(
            "hybrid_connection.client.websockets.connect",
            new=AsyncMock(side_effect=rejected),
        ):
            with pytest.raises(AuthorizationError) as auth_exc:
                await client.create_connection(hc_id="sender-trace-1")
        assert auth_exc.value.status_code == 401
        assert auth_exc.value.tracking_id == "sender-trace-1"
        assert auth_exc.value.is_transient is False

        # 2. Expired preissued SAS raises AuthorizationError directly without double wrapping
        from hybrid_connection.token_provider import SecurityToken
        expired_provider = MagicMock()
        expired_provider.get_token_async = AsyncMock(
            return_value=SecurityToken("SharedAccessSignature expired", 1.0, "sb://contoso/hc1")
        )
        expired_client = HybridConnectionClient("sb://contoso.servicebus.windows.net/hc1", expired_provider)
        with pytest.raises(AuthorizationError, match="expired"):
            await expired_client.create_connection()

        # 3. Stalled handshake -> RelayTimeoutError
        async def stalled_connect(*_args, **_kwargs):
            import asyncio
            await asyncio.Event().wait()

        with patch("hybrid_connection.client.websockets.connect", side_effect=stalled_connect):
            with pytest.raises(RelayTimeoutError) as timeout_exc:
                await client.create_connection(hc_id="sender-trace-2")
        assert timeout_exc.value.tracking_id == "sender-trace-2"

