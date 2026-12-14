"""Unit tests for TransportOptions, RetryPolicy, and ListenerLimits."""

import math
import ssl
from unittest.mock import AsyncMock

import pytest

from hybrid_connection.options import ListenerLimits, RetryPolicy, TransportOptions


class TestTransportOptions:
    """Validation and connection option forwarding for TransportOptions."""

    @pytest.mark.parametrize(
        "field_name,bad_value",
        [
            ("open_timeout", 0),
            ("open_timeout", -1.0),
            ("close_timeout", math.inf),
            ("read_timeout", -0.5),
            ("write_timeout", math.nan),
            ("ping_interval", 0),
            ("ping_timeout", -10),
        ],
    )
    def test_rejects_non_positive_or_non_finite_timeouts(self, field_name, bad_value):
        """Timeouts must be finite positive numbers (or None where optional)."""
        with pytest.raises(ValueError, match=f"{field_name} must be positive"):
            TransportOptions(**{field_name: bad_value})

    def test_allows_disabling_optional_read_and_ping_timeouts(self):
        """read_timeout and ping_interval can be set to None to disable them."""
        options = TransportOptions(read_timeout=None, ping_interval=None, max_message_size=None)

        assert options.read_timeout is None
        assert options.ping_interval is None
        assert options.max_message_size is None

    @pytest.mark.parametrize("bad_size", [0, -1024, True, 1.5, "1024"])
    def test_rejects_invalid_max_message_size(self, bad_size):
        """max_message_size must be a positive int (not bool) or None."""
        with pytest.raises(ValueError, match="max_message_size must be positive or None"):
            TransportOptions(max_message_size=bad_size)

    @pytest.mark.parametrize("bad_queue", [0, -1, True, False, 2.5, "16"])
    def test_rejects_invalid_max_queue(self, bad_queue):
        """max_queue must be a positive integer and never a boolean."""
        with pytest.raises(ValueError, match="max_queue must be positive"):
            TransportOptions(max_queue=bad_queue)

    @pytest.mark.parametrize("bad_proxy", [False, 8080, ["http://proxy:8080"]])
    def test_rejects_invalid_proxy_setting(self, bad_proxy):
        """proxy only accepts True (environment discovery), None, or a proxy URL string."""
        with pytest.raises(ValueError, match="proxy must be True, None, or a proxy URL"):
            TransportOptions(proxy=bad_proxy)

    @pytest.mark.asyncio
    async def test_connect_forwards_ssl_only_for_secure_wss_urls(self):
        """Custom SSL contexts apply to wss:// endpoints and are omitted for plain ws://."""
        tls_context = ssl.create_default_context()
        factory = AsyncMock(return_value="connected")
        options = TransportOptions(proxy="http://proxy.local:8080", ssl=tls_context)

        await options.connect("wss://relay.example.com/$hc/app", default_factory=factory)
        wss_kwargs = factory.call_args.kwargs
        assert wss_kwargs["ssl"] is tls_context
        assert wss_kwargs["proxy"] == "http://proxy.local:8080"

        factory.reset_mock()
        await options.connect("ws://127.0.0.1:8080/$hc/app", default_factory=factory)
        ws_kwargs = factory.call_args.kwargs
        assert "ssl" not in ws_kwargs
        assert ws_kwargs["proxy"] == "http://proxy.local:8080"


class TestRetryPolicy:
    """Validation and backoff delay calculation for RetryPolicy."""

    @pytest.mark.parametrize(
        "kwargs,expected_message",
        [
            ({"initial_delay": math.inf}, "Retry values must be finite"),
            ({"max_delay": math.nan}, "Retry values must be finite"),
            ({"multiplier": math.inf}, "Retry values must be finite"),
            ({"jitter": math.nan}, "Retry values must be finite"),
            ({"initial_delay": 0}, "Invalid retry delay range"),
            ({"initial_delay": -1}, "Invalid retry delay range"),
            ({"initial_delay": 10, "max_delay": 5}, "Invalid retry delay range"),
            ({"multiplier": 0.5}, "Invalid retry multiplier or jitter"),
            ({"jitter": -0.1}, "Invalid retry multiplier or jitter"),
            ({"jitter": 1.1}, "Invalid retry multiplier or jitter"),
            ({"max_attempts": -1}, "max_attempts must be nonnegative or None"),
            ({"max_attempts": True}, "max_attempts must be nonnegative or None"),
            ({"max_attempts": 1.5}, "max_attempts must be nonnegative or None"),
            ({"max_elapsed": 0}, "max_elapsed must be positive or None"),
            ({"max_elapsed": -5}, "max_elapsed must be positive or None"),
            ({"max_elapsed": math.inf}, "max_elapsed must be positive or None"),
        ],
    )
    def test_rejects_invalid_retry_parameters(self, kwargs, expected_message):
        """Out-of-range retry policy parameters fail fast at construction time."""
        with pytest.raises(ValueError, match=expected_message):
            RetryPolicy(**kwargs)

    def test_delay_grows_exponentially_and_caps_at_max_delay(self):
        """Deterministic (jitter=0) backoff doubles each attempt up to max_delay."""
        policy = RetryPolicy(initial_delay=0.5, max_delay=3.0, multiplier=2.0, jitter=0.0)

        assert policy.delay(1) == 0.5
        assert policy.delay(2) == 1.0
        assert policy.delay(3) == 2.0
        assert policy.delay(4) == 3.0
        assert policy.delay(50) == 3.0

    def test_delay_stays_within_jitter_envelope_and_never_exceeds_max_delay(self):
        """With jitter enabled, delays stay bounded by the jitter factor and max_delay."""
        policy = RetryPolicy(initial_delay=2.0, max_delay=4.0, multiplier=2.0, jitter=0.25)

        for _ in range(25):
            first = policy.delay(1)
            capped = policy.delay(5)
            assert 1.5 <= first <= 2.5
            assert 3.0 <= capped <= 4.0


class TestListenerLimits:
    """Validation for ListenerLimits resource and timeout bounds."""

    @pytest.mark.parametrize(
        "field_name,bad_value",
        [
            ("max_concurrent_requests", 0),
            ("max_pending_connections", -1),
            ("max_http_body_size", 0),
            ("max_response_buffer_size", -100),
            ("request_timeout", 0),
            ("body_timeout", math.nan),
            ("accept_timeout", math.inf),
            ("response_flush_interval", -0.1),
        ],
    )
    def test_rejects_non_positive_or_non_finite_limits(self, field_name, bad_value):
        """All listener capacity and timeout settings must be finite positive numbers."""
        with pytest.raises(ValueError, match=f"{field_name} must be positive"):
            ListenerLimits(**{field_name: bad_value})

    @pytest.mark.parametrize(
        "field_name,bad_value",
        [
            ("max_concurrent_requests", 10.5),
            ("max_concurrent_requests", True),
            ("max_pending_connections", 2.0),
            ("max_http_body_size", True),
            ("max_response_buffer_size", 1024.5),
        ],
    )
    def test_rejects_non_integer_capacity_limits(self, field_name, bad_value):
        """Count and byte-size limits prefixed with max_ must be integers (not floats or bools)."""
        with pytest.raises(ValueError, match=f"{field_name} must be an integer"):
            ListenerLimits(**{field_name: bad_value})
