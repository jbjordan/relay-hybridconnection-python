"""Unit tests for connection string parser.

Based on Azure Relay .NET SDK tests:
https://github.com/Azure/azure-relay-dotnet/blob/dev/test/Microsoft.Azure.Relay.UnitTests/ConnectionStringBuilderTests.cs
"""

import secrets
import string

import pytest
from hybrid_connection.connection_string import RelayConnectionStringBuilder


def generate_random_sas_key(length: int = 44) -> str:
    """Generate a random SAS key similar to Azure's base64-encoded keys."""
    alphabet = string.ascii_letters + string.digits + "+/"
    key = "".join(secrets.choice(alphabet) for _ in range(length - 1))
    return key + "="


class TestConnectionStringBuilder:
    """Tests for RelayConnectionStringBuilder class.
    
    Test fixture setup mirrors the C# test class pattern with instance variables
    for endpoint, sasKeyName, entityPath, and sasKeyValue.
    """

    @pytest.fixture(autouse=True)
    def setup(self):
        """Set up test fixtures similar to C# constructor initialization."""
        self.endpoint = "sb://contoso.servicebus.windows.net/"
        self.sas_key_name = "RootManageSharedAccessKey"
        self.entity_path = "hc1"
        self.sas_key_value = generate_random_sas_key()

    def test_connection_string_builder_operation_validation(self):
        """Test creating connection string using RelayConnectionStringBuilder properties."""
        # Create a new connection string using RelayConnectionStringBuilder properties
        builder = RelayConnectionStringBuilder()
        builder.endpoint = self.endpoint
        builder.entity_path = self.entity_path
        builder.shared_access_key_name = self.sas_key_name
        builder.shared_access_key = self.sas_key_value

        connection_string = str(builder)

        # Endpoint is expected to appear first in the connection string
        assert connection_string.startswith("Endpoint=")
        assert f"Endpoint={self.endpoint}" in connection_string
        assert f"EntityPath={self.entity_path}" in connection_string
        assert f"SharedAccessKeyName={self.sas_key_name}" in connection_string
        assert f"SharedAccessKey={self.sas_key_value}" in connection_string

    def test_create_connection_string_builder_from_connection_string(self):
        """Test parsing a connection string with the constructor."""
        # Build a connection string first
        original_builder = RelayConnectionStringBuilder()
        original_builder.endpoint = self.endpoint
        original_builder.entity_path = self.entity_path
        original_builder.shared_access_key_name = self.sas_key_name
        original_builder.shared_access_key = self.sas_key_value

        connection_string = str(original_builder)

        # Use constructor to parse the created connection string
        parsed_builder = RelayConnectionStringBuilder(connection_string)

        assert parsed_builder.endpoint == self.endpoint
        assert parsed_builder.entity_path == self.entity_path
        assert parsed_builder.shared_access_key_name == self.sas_key_name
        assert parsed_builder.shared_access_key == self.sas_key_value

    def test_to_string_with_sas_key_name_but_no_key_value_raises(self):
        """Test that ToString with SAS KeyName but no KeyValue raises exception."""
        builder = RelayConnectionStringBuilder()
        builder.endpoint = self.endpoint
        builder.shared_access_key_name = self.sas_key_name
        builder.shared_access_key = None

        with pytest.raises((ValueError, ArgumentError)):
            str(builder)

    def test_to_string_with_sas_key_value_but_no_key_name_raises(self):
        """Test that ToString with SAS KeyValue but no KeyName raises exception."""
        builder = RelayConnectionStringBuilder()
        builder.endpoint = self.endpoint
        builder.shared_access_key_name = None
        builder.shared_access_key = self.sas_key_value

        with pytest.raises((ValueError, ArgumentError)):
            str(builder)

    def test_to_string_with_no_properties_raises(self):
        """Test that ToString with no properties set raises exception."""
        builder = RelayConnectionStringBuilder()

        with pytest.raises((ValueError, ArgumentError)):
            str(builder)

    def test_to_string_with_only_endpoint(self):
        """Test that ToString with only Endpoint set works."""
        builder = RelayConnectionStringBuilder()
        builder.endpoint = self.endpoint

        connection_string = str(builder)

        assert f"Endpoint={self.endpoint}" in connection_string

    def test_host_name_property(self):
        """Test that host_name extracts the hostname from endpoint."""
        builder = RelayConnectionStringBuilder()
        builder.endpoint = self.endpoint
        builder.entity_path = self.entity_path
        builder.shared_access_key_name = self.sas_key_name
        builder.shared_access_key = self.sas_key_value

        assert builder.host_name == "contoso.servicebus.windows.net"

    def test_build_uri(self):
        """Test building the full hybrid connection URI."""
        builder = RelayConnectionStringBuilder()
        builder.endpoint = self.endpoint
        builder.entity_path = self.entity_path
        builder.shared_access_key_name = self.sas_key_name
        builder.shared_access_key = self.sas_key_value

        uri = builder.build_uri()

        assert uri == "sb://contoso.servicebus.windows.net/hc1"

    def test_build_uri_without_endpoint_raises(self):
        """Test that build_uri without endpoint raises ValueError."""
        builder = RelayConnectionStringBuilder()
        builder.entity_path = self.entity_path

        with pytest.raises(ValueError) as exc_info:
            builder.build_uri()

        assert "Endpoint" in str(exc_info.value)

    def test_build_uri_without_entity_path_raises(self):
        """Test that build_uri without entity_path raises ValueError."""
        builder = RelayConnectionStringBuilder()
        builder.endpoint = self.endpoint

        with pytest.raises(ValueError) as exc_info:
            builder.build_uri()

        assert "EntityPath" in str(exc_info.value)


class TestConnectionStringBuilderParsing:
    """Tests for connection string parsing edge cases."""

    @pytest.fixture(autouse=True)
    def setup(self):
        """Set up test fixtures."""
        self.endpoint = "sb://contoso.servicebus.windows.net/"
        self.sas_key_name = "RootManageSharedAccessKey"
        self.entity_path = "hc1"
        self.sas_key_value = generate_random_sas_key()

    def test_parse_connection_string_without_entity_path(self):
        """Test parsing a connection string without EntityPath (optional)."""
        conn_str = (
            f"Endpoint={self.endpoint};"
            f"SharedAccessKeyName={self.sas_key_name};"
            f"SharedAccessKey={self.sas_key_value}"
        )

        builder = RelayConnectionStringBuilder(conn_str)

        assert builder.endpoint == self.endpoint
        assert builder.shared_access_key_name == self.sas_key_name
        assert builder.shared_access_key == self.sas_key_value
        assert builder.entity_path is None

    def test_parse_connection_string_missing_endpoint_raises(self):
        """Test that missing Endpoint raises ValueError."""
        conn_str = (
            f"SharedAccessKeyName={self.sas_key_name};"
            f"SharedAccessKey={self.sas_key_value}"
        )

        with pytest.raises(ValueError) as exc_info:
            RelayConnectionStringBuilder(conn_str)

        assert "Endpoint" in str(exc_info.value)

    def test_parse_connection_string_missing_shared_access_key_name_raises(self):
        """Test that missing SharedAccessKeyName raises ValueError."""
        conn_str = (
            f"Endpoint={self.endpoint};"
            f"SharedAccessKey={self.sas_key_value}"
        )

        with pytest.raises(ValueError) as exc_info:
            RelayConnectionStringBuilder(conn_str)

        assert "SharedAccessKeyName" in str(exc_info.value)

    def test_parse_connection_string_missing_shared_access_key_raises(self):
        """Test that missing SharedAccessKey raises ValueError."""
        conn_str = (
            f"Endpoint={self.endpoint};"
            f"SharedAccessKeyName={self.sas_key_name}"
        )

        with pytest.raises(ValueError) as exc_info:
            RelayConnectionStringBuilder(conn_str)

        assert "SharedAccessKey" in str(exc_info.value)

    def test_parse_empty_connection_string_raises(self):
        """Test that empty connection string raises ValueError."""
        with pytest.raises(ValueError) as exc_info:
            RelayConnectionStringBuilder("")

        assert "empty" in str(exc_info.value).lower() or "missing" in str(exc_info.value).lower()

    def test_parse_invalid_endpoint_url_raises(self):
        """Test that invalid endpoint URL raises ValueError."""
        conn_str = (
            f"Endpoint=not-a-valid-url;"
            f"SharedAccessKeyName={self.sas_key_name};"
            f"SharedAccessKey={self.sas_key_value}"
        )

        with pytest.raises(ValueError) as exc_info:
            RelayConnectionStringBuilder(conn_str)

        assert "Invalid endpoint" in str(exc_info.value)

    def test_parse_connection_string_with_special_characters_in_key(self):
        """Test parsing connection string with base64 special characters in key."""
        # Generate a key with guaranteed base64 special characters (+, /, =)
        special_key = generate_random_sas_key()[:20] + "+/=" + generate_random_sas_key()[:20] + "="
        conn_str = (
            f"Endpoint={self.endpoint};"
            f"SharedAccessKeyName={self.sas_key_name};"
            f"SharedAccessKey={special_key};"
            f"EntityPath={self.entity_path}"
        )

        builder = RelayConnectionStringBuilder(conn_str)

        assert builder.shared_access_key == special_key

    def test_parse_connection_string_with_extra_semicolons(self):
        """Test parsing connection string with extra semicolons."""
        conn_str = (
            f"Endpoint={self.endpoint};;"
            f"SharedAccessKeyName={self.sas_key_name};"
            f"SharedAccessKey={self.sas_key_value};"
        )

        builder = RelayConnectionStringBuilder(conn_str)

        assert builder.endpoint == self.endpoint
        assert builder.shared_access_key_name == self.sas_key_name
        assert builder.shared_access_key == self.sas_key_value


class TestConnectionStringAuthenticationAndTimeouts:
    """Tests for OperationTimeout, Managed Identity, SAS tokens, and conflicting auth modes."""

    @pytest.fixture(autouse=True)
    def setup(self):
        self.endpoint = "sb://contoso.servicebus.windows.net/"
        self.entity_path = "hc1"
        self.sas_key_name = "RootManageSharedAccessKey"
        self.sas_key_value = generate_random_sas_key()

    @pytest.mark.parametrize(
        "raw_timeout,expected_seconds",
        [
            ("45", 45.0),
            ("12.5", 12.5),
            ("00:01:30", 90.0),
            ("01:02:03.5", 3723.5),
        ],
    )
    def test_operation_timeout_parses_seconds_and_hh_mm_ss(self, raw_timeout, expected_seconds):
        """OperationTimeout supports both numeric seconds and .NET HH:MM:SS TimeSpan strings."""
        conn_str = (
            f"Endpoint={self.endpoint};EntityPath={self.entity_path};"
            f"OperationTimeout={raw_timeout}"
        )

        builder = RelayConnectionStringBuilder(conn_str)

        assert builder.operation_timeout == pytest.approx(expected_seconds)

    @pytest.mark.parametrize(
        "bad_timeout",
        [
            "0",
            "-5",
            "nan",
            "inf",
            "01:30",
            "01:02:03:04",
            "00:60:00",
            "00:00:60",
            "-01:00:00",
            "not-a-duration",
        ],
    )
    def test_invalid_operation_timeout_raises_value_error(self, bad_timeout):
        """Zero, negative, non-finite, or malformed OperationTimeout values are rejected."""
        conn_str = f"Endpoint={self.endpoint};OperationTimeout={bad_timeout}"

        with pytest.raises(ValueError, match="OperationTimeout must be positive seconds or HH:MM:SS"):
            RelayConnectionStringBuilder(conn_str)

    def test_operation_timeout_applies_to_client_and_listener_transport_defaults(self):
        """When TransportOptions is not passed explicitly, OperationTimeout configures open/write timeouts."""
        from hybrid_connection import HybridConnectionClient, HybridConnectionListener

        conn_str = (
            f"Endpoint={self.endpoint};EntityPath={self.entity_path};"
            f"SharedAccessKeyName={self.sas_key_name};SharedAccessKey={self.sas_key_value};"
            "OperationTimeout=00:00:15"
        )

        client = HybridConnectionClient.from_connection_string(conn_str)
        listener = HybridConnectionListener.from_connection_string(conn_str)

        assert client.transport.open_timeout == 15.0
        assert client.transport.write_timeout == 15.0
        assert listener.transport.open_timeout == 15.0
        assert listener.transport.write_timeout == 15.0

    def test_conflicting_auth_modes_in_connection_string_are_rejected(self):
        """Combining SharedAccessKey with SharedAccessSignature or Managed Identity raises ValueError."""
        sas = "SharedAccessSignature sr=sb%3A%2F%2Fcontoso.servicebus.windows.net%2Fhc1&sig=abc&se=9999999999&skn=k"

        with pytest.raises(ValueError, match="Specify only one authentication method"):
            RelayConnectionStringBuilder(
                f"Endpoint={self.endpoint};"
                f"SharedAccessKeyName={self.sas_key_name};SharedAccessKey={self.sas_key_value};"
                f"SharedAccessSignature={sas}"
            )

        with pytest.raises(ValueError, match="Specify only one authentication method"):
            RelayConnectionStringBuilder(
                f"Endpoint={self.endpoint};"
                f"SharedAccessKeyName={self.sas_key_name};SharedAccessKey={self.sas_key_value};"
                "Authentication=Managed Identity"
            )

        # Also enforced when mutating builder properties before str() serialization
        builder = RelayConnectionStringBuilder()
        builder.endpoint = self.endpoint
        builder.shared_access_key_name = self.sas_key_name
        builder.shared_access_key = self.sas_key_value
        builder.authentication = "Managed Identity"
        with pytest.raises(ValueError, match="Specify only one authentication method"):
            str(builder)

    def test_unsupported_authentication_mode_raises(self):
        """Only 'Managed Identity' is accepted for the Authentication connection string key."""
        with pytest.raises(ValueError, match="Authentication must be Managed Identity"):
            RelayConnectionStringBuilder(f"Endpoint={self.endpoint};Authentication=SharedKey")

    def test_managed_identity_requires_explicit_async_credential_and_rejects_sas_mix(self):
        """Managed Identity connection strings require passing an async credential object."""
        from types import SimpleNamespace
        from hybrid_connection.token_provider import AzureIdentityTokenProvider

        builder = RelayConnectionStringBuilder(
            f"Endpoint={self.endpoint};EntityPath={self.entity_path};"
            "Authentication=Managed Identity;OperationTimeout=25"
        )
        serialized = str(builder)
        assert "Authentication=Managed Identity" in serialized
        assert "OperationTimeout=25.0" in serialized

        with pytest.raises(ValueError, match="Managed Identity requires an explicitly supplied async credential"):
            builder.create_token_provider()

        fake_credential = SimpleNamespace(get_token=lambda scope: None)
        provider = builder.create_token_provider(credential=fake_credential)
        assert isinstance(provider, AzureIdentityTokenProvider)
        assert provider.credential is fake_credential

        # Passing an Azure credential alongside SAS settings in the connection string is rejected
        sas_builder = RelayConnectionStringBuilder(
            f"Endpoint={self.endpoint};SharedAccessKeyName={self.sas_key_name};"
            f"SharedAccessKey={self.sas_key_value}"
        )
        with pytest.raises(ValueError, match="Do not combine an Azure credential with SAS"):
            sas_builder.create_token_provider(credential=fake_credential)

    def test_preissued_sas_round_trips_through_builder_str(self):
        """A builder configured with SharedAccessSignature serializes it cleanly."""
        sas = "SharedAccessSignature sr=sb%3A%2F%2Fcontoso.servicebus.windows.net%2Fhc1&sig=abc&se=9999999999&skn=k"
        builder = RelayConnectionStringBuilder(f"Endpoint={self.endpoint};SharedAccessSignature={sas}")

        assert f"SharedAccessSignature={sas}" in str(builder)

    @pytest.mark.parametrize(
        "bad_conn_str,expected_message",
        [
            ("Endpoint=sb://contoso.servicebus.windows.net/;MalformedSegment", "missing '='"),
            ("Endpoint=ftp://contoso.servicebus.windows.net/", "Invalid Relay endpoint"),
            ("Endpoint=sb://user:pass@contoso.servicebus.windows.net/", "Invalid Relay endpoint"),
            ("Endpoint=sb://contoso.servicebus.windows.net/?query=1", "Invalid Relay endpoint"),
            ("Endpoint=sb://contoso.servicebus.windows.net/#frag", "Invalid Relay endpoint"),
        ],
    )
    def test_component_and_endpoint_validation_errors(self, bad_conn_str, expected_message):
        """Malformed key/value segments and unsupported endpoint URL components raise ValueError."""
        with pytest.raises(ValueError, match=expected_message):
            RelayConnectionStringBuilder(bad_conn_str)

    def test_host_name_when_unset_and_endpoint_setter_validation(self):
        """host_name is None before endpoint is set, and endpoint setter validates URLs."""
        builder = RelayConnectionStringBuilder()
        assert builder.host_name is None

        with pytest.raises(ValueError, match="Invalid Relay endpoint"):
            builder.endpoint = "ftp://invalid.example.com/"


# Allow ArgumentError as an alias for tests (not used in current implementation)
ArgumentError = Exception
