"""Unit tests for Hybrid Connection runtime metadata retrieval and XML parsing."""

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock, patch

import aiohttp
import pytest

from hybrid_connection import (
    AuthorizationError,
    EndpointNotFoundError,
    HybridConnectionClient,
    HybridConnectionListener,
    ProtocolError,
    RelayError,
    RelayTimeoutError,
    ServerBusyError,
    TokenProvider,
    TransportOptions,
)
from hybrid_connection.runtime import get_runtime_information, parse_runtime_information


def _mock_aiohttp_session(*, status: int = 200, chunks: list[bytes] | None = None, get_error: Exception | None = None):
    """Build a minimal readable aiohttp.ClientSession test double."""
    body_chunks = [b""] if chunks is None else chunks

    async def iter_chunked(_size):
        for chunk in body_chunks:
            yield chunk

    response = AsyncMock()
    response.status = status
    response.content.iter_chunked = iter_chunked
    response.__aenter__.return_value = response

    session = AsyncMock()
    if get_error is not None:
        session.get = Mock(side_effect=get_error)
    else:
        session.get = Mock(return_value=response)
    session.__aenter__.return_value = session
    return session


class TestParseRuntimeInformation:
    """Tests for Atom XML payload validation in parse_runtime_information()."""

    def test_parses_timestamps_listener_count_and_defaults(self):
        """Valid Atom XML with CreatedAt and UpdatedAt produces typed runtime metadata."""
        xml = b"""<entry xmlns="http://www.w3.org/2005/Atom">
          <content>
            <HybridConnectionDescription xmlns="http://schemas.microsoft.com/netservices/2010/10/servicebus/connect">
              <CreatedAt>2026-02-01T12:30:00Z</CreatedAt>
              <UpdatedAt>2026-02-02T15:45:00Z</UpdatedAt>
              <ListenerCount>1</ListenerCount>
            </HybridConnectionDescription>
          </content>
        </entry>"""

        info = parse_runtime_information(xml)

        assert info.created_at is not None and info.created_at.year == 2026
        assert info.updated_at is not None and info.updated_at.day == 2
        assert info.requires_client_authorization is True
        assert info.user_metadata is None
        assert info.listener_count == 1

    @pytest.mark.parametrize(
        "bad_xml",
        [
            b"<not-valid-xml",
            b'<entry xmlns="http://www.w3.org/2005/Atom"><content/></entry>',
            b"""<entry xmlns="http://www.w3.org/2005/Atom"><content>
                <HybridConnectionDescription xmlns="urn:relay">
                  <RequiresClientAuthorization>sometimes</RequiresClientAuthorization>
                </HybridConnectionDescription></content></entry>""",
            b"""<entry xmlns="http://www.w3.org/2005/Atom"><content>
                <HybridConnectionDescription xmlns="urn:relay">
                  <ListenerCount>-1</ListenerCount>
                </HybridConnectionDescription></content></entry>""",
            b"""<entry xmlns="http://www.w3.org/2005/Atom"><content>
                <HybridConnectionDescription xmlns="urn:relay">
                  <ListenerCount>not-an-int</ListenerCount>
                </HybridConnectionDescription></content></entry>""",
        ],
        ids=[
            "malformed-xml",
            "missing-description-element",
            "invalid-client-auth-boolean",
            "negative-listener-count",
            "non-numeric-listener-count",
        ],
    )
    def test_malformed_runtime_xml_raises_protocol_error(self, bad_xml):
        """Corrupt XML or out-of-range management fields raise non-transient ProtocolError."""
        with pytest.raises(ProtocolError, match="Invalid Relay runtime information response") as exc_info:
            parse_runtime_information(bad_xml)

        assert exc_info.value.is_transient is False


class TestGetRuntimeInformation:
    """Tests for HTTP transport, size limits, and error mapping in get_runtime_information()."""

    @pytest.mark.asyncio
    async def test_anonymous_client_cannot_query_runtime_information(self):
        """Querying runtime metadata without a token provider raises ValueError immediately."""
        client = HybridConnectionClient("sb://contoso.servicebus.windows.net/hc1")

        with pytest.raises(ValueError, match="authenticated token provider"):
            await client.get_runtime_information()

    @pytest.mark.asyncio
    async def test_response_exceeding_one_mib_raises_protocol_error(self):
        """Responses larger than 1 MiB are aborted before XML parsing to bound memory usage."""
        oversized_chunks = [b"x" * (512 * 1024), b"y" * (512 * 1024 + 1)]
        session = _mock_aiohttp_session(status=200, chunks=oversized_chunks)

        with patch("hybrid_connection.runtime.aiohttp.ClientSession", return_value=session):
            with pytest.raises(ProtocolError, match="exceeds 1 MiB"):
                await get_runtime_information(
                    "sb://contoso.servicebus.windows.net/hc1",
                    TokenProvider("key", "secret"),
                    TransportOptions(),
                )

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "http_status,expected_exc,expected_transient",
        [
            (401, AuthorizationError, False),
            (404, EndpointNotFoundError, False),
            (503, ServerBusyError, True),
            (502, RelayError, True),
            (400, RelayError, False),
        ],
    )
    async def test_non_200_http_statuses_map_to_relay_errors(
        self, http_status, expected_exc, expected_transient
    ):
        """Management HTTP error codes map to structured RelayError subclasses."""
        session = _mock_aiohttp_session(status=http_status, chunks=[b"error body"])

        with patch("hybrid_connection.runtime.aiohttp.ClientSession", return_value=session):
            with pytest.raises(expected_exc) as exc_info:
                await get_runtime_information(
                    "sb://contoso.servicebus.windows.net/hc1?api-version=old&env=prod",
                    TokenProvider("key", "secret"),
                    TransportOptions(),
                )

        assert exc_info.value.status_code == http_status
        assert exc_info.value.is_transient is expected_transient
        requested_url = session.get.call_args.args[0]
        assert requested_url == "https://contoso.servicebus.windows.net/hc1?env=prod&api-version=2016-07"

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "network_error,expected_exc",
        [
            (aiohttp.ClientConnectionError("TLS handshake dropped"), RelayError),
            (TimeoutError("management endpoint timed out"), RelayTimeoutError),
        ],
    )
    async def test_client_and_timeout_errors_are_wrapped_as_relay_errors(
        self, network_error, expected_exc
    ):
        """Transport-level aiohttp and timeout errors are normalized into RelayError types."""
        session = _mock_aiohttp_session(get_error=network_error)

        with patch("hybrid_connection.runtime.aiohttp.ClientSession", return_value=session):
            with pytest.raises(expected_exc) as exc_info:
                await get_runtime_information(
                    "sb://contoso.servicebus.windows.net/hc1",
                    TokenProvider("key", "secret"),
                    TransportOptions(),
                )

        assert exc_info.value.is_transient is True

    @pytest.mark.asyncio
    async def test_listener_and_client_delegate_get_runtime_information(self):
        """Both HybridConnectionListener and HybridConnectionClient expose get_runtime_information()."""
        xml = b"""<entry xmlns="http://www.w3.org/2005/Atom"><content>
          <HybridConnectionDescription xmlns="urn:relay">
            <ListenerCount>4</ListenerCount>
          </HybridConnectionDescription></content></entry>"""
        provider = TokenProvider("key", "secret")
        listener = HybridConnectionListener("sb://contoso.servicebus.windows.net/hc1", provider)
        client = HybridConnectionClient("sb://contoso.servicebus.windows.net/hc1", provider)

        with patch(
            "hybrid_connection.runtime.aiohttp.ClientSession",
            side_effect=[
                _mock_aiohttp_session(status=200, chunks=[xml]),
                _mock_aiohttp_session(status=200, chunks=[xml]),
            ],
        ):
            listener_info = await listener.get_runtime_information()
            client_info = await client.get_runtime_information()

        assert listener_info.listener_count == 4
        assert client_info.listener_count == 4
