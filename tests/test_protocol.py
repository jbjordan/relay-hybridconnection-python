"""
Unit tests for the protocol module.

Tests the WebSocket protocol handling including:
- URL building for control channel
- Request message parsing
- Response message building
- Binary body frame handling
"""

import pytest
import json
from hybrid_connection.protocol import ProtocolHandler


class TestBuildControlChannelUrl:
    """Tests for building the control channel WebSocket URL."""

    def test_basic_url_construction(self):
        """Test basic URL construction with simple parameters."""
        namespace = "myrelay.servicebus.windows.net"
        path = "test-hc"
        token = "simple_token"

        url = ProtocolHandler.build_control_channel_url(namespace, path, token)

        assert url.startswith("wss://")
        assert namespace in url
        assert f"/$hc/{path}" in url
        assert "sb-hc-action=listen" in url
        assert "sb-hc-token=" in url

    def test_token_url_encoding(self):
        """Test that tokens with special characters are properly URL-encoded."""
        namespace = "myrelay.servicebus.windows.net"
        path = "test-hc"
        token = "token+with/special=chars&more"

        url = ProtocolHandler.build_control_channel_url(namespace, path, token)

        # Token should be URL-encoded (spaces, +, /, =, & should be encoded)
        assert "+" not in url.split("sb-hc-token=")[1]
        assert "token%2B" in url or "token+" not in url

    def test_url_format(self):
        """Test that the URL has the correct format."""
        namespace = "test.servicebus.windows.net"
        path = "my-connection"
        token = "abc123"

        url = ProtocolHandler.build_control_channel_url(namespace, path, token)

        expected_base = f"wss://{namespace}/$hc/{path}?sb-hc-action=listen&sb-hc-token="
        assert url.startswith(expected_base)


class TestParseRequestMessage:
    """Tests for parsing request JSON messages from the control channel."""

    @pytest.mark.parametrize("payload", [None, 42, ["request"], "request"])
    def test_non_object_envelope_raises_value_error(self, payload):
        with pytest.raises(ValueError):
            ProtocolHandler.parse_request_message(json.dumps(payload))

    def test_parse_valid_get_request(self):
        """Test parsing a valid GET request message."""
        message = json.dumps({
            "request": {
                "id": "request-123",
                "method": "GET",
                "requestTarget": "/api/test",
                "requestHeaders": {
                    "Host": "example.com",
                    "User-Agent": "TestClient/1.0"
                }
            }
        })

        result = ProtocolHandler.parse_request_message(message)

        assert result['id'] == 'request-123'
        assert result['method'] == 'GET'
        assert result['requestTarget'] == '/api/test'
        assert 'requestHeaders' in result
        assert result['requestHeaders']['Host'] == 'example.com'

    def test_parse_post_request_with_body(self):
        """Test parsing a POST request with a body flag."""
        message = json.dumps({
            "request": {
                "id": "request-456",
                "method": "POST",
                "requestTarget": "/api/data",
                "requestHeaders": {
                    "Content-Type": "application/json",
                    "Content-Length": "100"
                },
                "body": True
            }
        })

        result = ProtocolHandler.parse_request_message(message)

        assert result['method'] == 'POST'
        assert result['body'] is True
        assert result['requestHeaders']['Content-Type'] == 'application/json'

    def test_parse_request_without_headers(self):
        """Test parsing a request without headers (optional field)."""
        message = json.dumps({
            "request": {
                "id": "request-789",
                "method": "DELETE",
                "requestTarget": "/api/resource/1"
            }
        })

        result = ProtocolHandler.parse_request_message(message)

        assert result['method'] == 'DELETE'
        assert result['id'] == 'request-789'

    def test_parse_invalid_json(self):
        """Test that invalid JSON raises ValueError."""
        message = "not valid json {{"

        with pytest.raises(ValueError, match="Invalid JSON"):
            ProtocolHandler.parse_request_message(message)

    def test_parse_missing_request_field(self):
        """Test that missing request field raises ValueError."""
        message = json.dumps({
            "id": "request-123",
            "method": "GET",
            "requestTarget": "/test"
        })

        with pytest.raises(ValueError, match="missing 'request' field"):
            ProtocolHandler.parse_request_message(message)

    def test_parse_wrong_message_type(self):
        """Test that wrong message structure raises ValueError."""
        message = json.dumps({
            "response": {
                "requestId": "request-123"
            }
        })

        with pytest.raises(ValueError, match="missing 'request' field"):
            ProtocolHandler.parse_request_message(message)

    def test_parse_missing_required_fields(self):
        """Test that missing required fields raise ValueError."""
        # Missing id
        message1 = json.dumps({
            "request": {
                "method": "GET",
                "requestTarget": "/test"
            }
        })

        with pytest.raises(ValueError, match="missing required field"):
            ProtocolHandler.parse_request_message(message1)

        # Missing method
        message2 = json.dumps({
            "request": {
                "id": "request-123",
                "requestTarget": "/test"
            }
        })

        with pytest.raises(ValueError, match="missing required field"):
            ProtocolHandler.parse_request_message(message2)

        # Missing requestTarget
        message3 = json.dumps({
            "request": {
                "id": "request-123",
                "method": "GET"
            }
        })

        with pytest.raises(ValueError, match="missing required field"):
            ProtocolHandler.parse_request_message(message3)


class TestBuildResponseMessage:
    """Tests for building response JSON messages."""

    def test_build_simple_success_response(self):
        """Test building a simple 200 OK response."""
        response_json = ProtocolHandler.build_response_message(
            request_id="request-123",
            status_code=200,
            status_description="OK"
        )

        data = json.loads(response_json)

        assert 'response' in data
        response = data['response']
        assert response['requestId'] == 'request-123'
        assert response['statusCode'] == 200
        assert response['statusDescription'] == 'OK'
        assert 'responseHeaders' not in response
        assert 'body' not in response

    def test_build_response_with_headers(self):
        """Test building a response with headers."""
        headers = {
            "Content-Type": "text/html",
            "X-Custom-Header": "value"
        }

        response_json = ProtocolHandler.build_response_message(
            request_id="request-456",
            status_code=200,
            status_description="OK",
            headers=headers
        )

        data = json.loads(response_json)
        response = data['response']

        assert response['responseHeaders'] == headers
        assert response['responseHeaders']['Content-Type'] == 'text/html'

    def test_build_response_with_body(self):
        """Test building a response with body flag."""
        response_json = ProtocolHandler.build_response_message(
            request_id="request-789",
            status_code=200,
            status_description="OK",
            has_body=True
        )

        data = json.loads(response_json)
        response = data['response']

        assert response['body'] is True

    def test_build_response_with_headers_and_body(self):
        """Test building a response with both headers and body."""
        headers = {"Content-Type": "application/json"}

        response_json = ProtocolHandler.build_response_message(
            request_id="request-999",
            status_code=201,
            status_description="Created",
            headers=headers,
            has_body=True
        )

        data = json.loads(response_json)
        response = data['response']

        assert response['statusCode'] == 201
        assert response['responseHeaders']['Content-Type'] == 'application/json'
        assert response['body'] is True

    def test_build_error_responses(self):
        """Test building various error response codes."""
        # 404 Not Found
        response_json = ProtocolHandler.build_response_message(
            request_id="req-1",
            status_code=404,
            status_description="Not Found"
        )
        data = json.loads(response_json)
        assert data['response']['statusCode'] == 404

        # 500 Internal Server Error
        response_json = ProtocolHandler.build_response_message(
            request_id="req-2",
            status_code=500,
            status_description="Internal Server Error"
        )
        data = json.loads(response_json)
        assert data['response']['statusCode'] == 500

    def test_build_response_is_valid_json(self):
        """Test that the built response is valid JSON."""
        response_json = ProtocolHandler.build_response_message(
            request_id="test-id",
            status_code=200,
            status_description="OK"
        )

        # Should not raise an exception
        parsed = json.loads(response_json)
        assert isinstance(parsed, dict)


class TestBuildRenewTokenMessage:
    """Tests for building renewToken messages."""

    def test_build_renew_token_message(self):
        """Test building a renewToken message uses the correct wire shape.

        The Azure Relay service expects:
            {"renewToken": {"token": "..."}}
        """
        token = "new_token_value"

        message_json = ProtocolHandler.build_renew_token_message(token)

        message = json.loads(message_json)

        assert 'renewToken' in message
        assert message['renewToken']['token'] == token

    def test_renew_token_is_valid_json(self):
        """Test that the renewToken message is valid JSON."""
        message_json = ProtocolHandler.build_renew_token_message("test_token")

        # Should not raise an exception
        parsed = json.loads(message_json)
        assert isinstance(parsed, dict)


class TestParseAcceptMessage:
    """Tests for parsing accept messages."""

    def test_parse_valid_accept_message(self):
        """Test parsing a valid accept message."""
        message = json.dumps({
            "type": "accept"
        })

        result = ProtocolHandler.parse_accept_message(message)

        assert result['type'] == 'accept'

    def test_parse_accept_with_additional_fields(self):
        """Test parsing accept message with additional fields."""
        message = json.dumps({
            "type": "accept",
            "extra": "data"
        })

        result = ProtocolHandler.parse_accept_message(message)

        assert result['type'] == 'accept'
        assert result['extra'] == 'data'

    def test_parse_invalid_accept_json(self):
        """Test that invalid JSON raises ValueError."""
        message = "not json"

        with pytest.raises(ValueError, match="Invalid JSON"):
            ProtocolHandler.parse_accept_message(message)

    def test_parse_wrong_type(self):
        """Test that wrong message type raises ValueError."""
        message = json.dumps({
            "type": "request"
        })

        with pytest.raises(ValueError, match="Expected message type 'accept'"):
            ProtocolHandler.parse_accept_message(message)

    def test_parse_missing_type(self):
        """Test that missing type field raises ValueError."""
        message = json.dumps({
            "data": "value"
        })

        with pytest.raises(ValueError, match="missing 'type' field"):
            ProtocolHandler.parse_accept_message(message)


class TestBinaryBodyHandling:
    """Tests for binary body frame handling."""

    def test_encode_binary_body(self):
        """Test encoding body as binary frame."""
        body = b"Hello, World!"

        result = ProtocolHandler.encode_binary_body(body)

        assert result == body
        assert isinstance(result, bytes)

    def test_decode_binary_body(self):
        """Test decoding binary frame."""
        frame = b"Response body content"

        result = ProtocolHandler.decode_binary_body(frame)

        assert result == frame
        assert isinstance(result, bytes)

    def test_encode_empty_body(self):
        """Test encoding an empty body."""
        body = b""

        result = ProtocolHandler.encode_binary_body(body)

        assert result == b""

    def test_decode_empty_frame(self):
        """Test decoding an empty frame."""
        frame = b""

        result = ProtocolHandler.decode_binary_body(frame)

        assert result == b""

    def test_encode_large_body(self):
        """Test encoding a large body."""
        body = b"X" * 10000

        result = ProtocolHandler.encode_binary_body(body)

        assert result == body
        assert len(result) == 10000


class TestMessageTypeChecking:
    """Tests for message type checking utilities."""

    def test_is_text_message_with_string(self):
        """Test that strings are recognized as text messages."""
        message = "text message"

        assert ProtocolHandler.is_text_message(message) is True

    def test_is_text_message_with_bytes(self):
        """Test that bytes are not recognized as text messages."""
        message = b"binary message"

        assert ProtocolHandler.is_text_message(message) is False

    def test_is_binary_message_with_bytes(self):
        """Test that bytes are recognized as binary messages."""
        message = b"binary message"

        assert ProtocolHandler.is_binary_message(message) is True

    def test_is_binary_message_with_bytearray(self):
        """Test that bytearray is recognized as binary message."""
        message = bytearray(b"binary message")

        assert ProtocolHandler.is_binary_message(message) is True

    def test_is_binary_message_with_string(self):
        """Test that strings are not recognized as binary messages."""
        message = "text message"

        assert ProtocolHandler.is_binary_message(message) is False

    def test_is_text_message_with_other_types(self):
        """Test that other types are not recognized as text messages."""
        assert ProtocolHandler.is_text_message(123) is False
        assert ProtocolHandler.is_text_message(None) is False
        assert ProtocolHandler.is_text_message([]) is False

    def test_is_binary_message_with_other_types(self):
        """Test that other types are not recognized as binary messages."""
        assert ProtocolHandler.is_binary_message(123) is False
        assert ProtocolHandler.is_binary_message(None) is False
        assert ProtocolHandler.is_binary_message("string") is False


class TestProtocolValidationGuardsAndErrorMapping:
    """Tests for header/status/envelope validation guards and HTTP error classification."""

    def test_control_channel_url_preserves_query_and_appends_hc_id(self):
        """build_control_channel_url uses '&' when path has a query and appends sb-hc-id."""
        url = ProtocolHandler.build_control_channel_url(
            "contoso.servicebus.windows.net",
            "hc1?version=2",
            "sas-token",
            hc_id="listener-uuid-1",
        )

        assert url == (
            "wss://contoso.servicebus.windows.net/$hc/hc1?version=2"
            "&sb-hc-action=listen&sb-hc-token=sas-token&sb-hc-id=listener-uuid-1"
        )

    @pytest.mark.parametrize(
        "bad_headers,expected_message",
        [
            ({"Invalid Header Name": "value"}, "Invalid HTTP header name"),
            ({"": "value"}, "Invalid HTTP header name"),
            ({"X-Control": "bad\x7fvalue"}, "Invalid HTTP header value"),
        ],
    )
    def test_validate_headers_rejects_malformed_names_and_control_chars(
        self, bad_headers, expected_message
    ):
        """Header names must be valid HTTP tokens and values cannot contain control characters."""
        from hybrid_connection.protocol import validate_headers

        with pytest.raises(ValueError, match=expected_message):
            validate_headers(bad_headers)

    @pytest.mark.parametrize("bad_description", [None, 200, "Bad\r\nDescription", "NonAscii\x80"])
    def test_validate_status_rejects_invalid_reason_phrases(self, bad_description):
        """HTTP status descriptions must be printable ASCII strings."""
        from hybrid_connection.protocol import validate_status

        with pytest.raises(ValueError, match="Invalid HTTP status description"):
            validate_status(200, bad_description)

    @pytest.mark.parametrize(
        "request_payload,expected_message",
        [
            ({"address": ""}, "Request rendezvous 'address' must be a non-empty string"),
            ({"address": 123}, "Request rendezvous 'address' must be a non-empty string"),
            (
                {"id": "req-1", "method": "CONNECT", "requestTarget": "example.com:443"},
                "Relay does not support HTTP CONNECT",
            ),
        ],
    )
    def test_parse_control_message_rejects_empty_rendezvous_address_and_http_connect(
        self, request_payload, expected_message
    ):
        """Invalid rendezvous addresses and unsupported HTTP CONNECT requests raise ValueError."""
        with pytest.raises(ValueError, match=expected_message):
            ProtocolHandler.parse_control_message(json.dumps({"request": request_payload}))

    def test_parse_control_message_classifies_non_object_json_as_unknown(self):
        """Valid JSON primitives or arrays that are not control objects return kind='unknown'."""
        parsed = ProtocolHandler.parse_control_message(json.dumps(["unexpected", "array"]))

        assert parsed == {"kind": "unknown", "raw": ["unexpected", "array"]}

    def test_build_response_message_validates_request_id_and_serialized_size(self):
        """Empty requestIds and JSON-escaped envelopes exceeding 32 KiB are rejected."""
        with pytest.raises(ValueError, match="Response requestId must be a non-empty string"):
            ProtocolHandler.build_response_message("", 200, "OK")

        # Raw header bytes (~20 KiB) fit under 32 KiB, but JSON quote escaping doubles
        # the serialized wire message past the 32 KiB control-frame limit.
        quote_heavy_headers = {"X-Quotes": '"' * 20000}
        with pytest.raises(ValueError, match="Encoded response metadata exceeds 32 KiB"):
            ProtocolHandler.build_response_message("req-1", 200, "OK", headers=quote_heavy_headers)

    @pytest.mark.parametrize(
        "status_code,expected_transient",
        [
            (500, True),
            (502, True),
            (400, False),
            (405, False),
        ],
    )
    def test_relay_error_classifies_generic_5xx_as_transient_and_4xx_as_permanent(
        self, status_code, expected_transient
    ):
        """Generic 5xx HTTP failures are retryable whereas generic 4xx responses are permanent."""
        from hybrid_connection.errors import RelayError, RelayTimeoutError, relay_error

        err = relay_error(RuntimeError("HTTP failure"), status_code=status_code)
        assert isinstance(err, RelayError)
        assert err.status_code == status_code
        assert err.is_transient is expected_transient

        timeout_err = relay_error(RuntimeError("Gateway timeout"), status_code=504)
        assert isinstance(timeout_err, RelayTimeoutError)
        assert timeout_err.is_transient is True

