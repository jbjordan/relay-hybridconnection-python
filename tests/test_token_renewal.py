"""Tests for token renewal functionality."""

import asyncio
import json
from unittest.mock import AsyncMock, patch

import pytest

from hybrid_connection.listener import HybridConnectionListener
from hybrid_connection.options import RetryPolicy
from hybrid_connection.token_provider import TokenProvider, SecurityToken
from tests import idle_websocket


@pytest.mark.asyncio
@pytest.mark.parametrize("elapsed, should_renew", [(49, False), (50, True), (51, True)])
async def test_sas_renewal_at_half_lifetime(elapsed, should_renew):
    """The running listener must send and adopt a fresh SAS only once it is due."""
    address = "sb://test.servicebus.windows.net/mypath"
    provider = TokenProvider("key", "dGVzdGtleQ==", token_validity_seconds=100)
    listener = HybridConnectionListener(address, provider)
    websocket = idle_websocket()
    with (
        patch("websockets.connect", new=AsyncMock(return_value=websocket)),
        patch("hybrid_connection.token_provider.time") as clock,
    ):
        clock.time.return_value = 1_700_000_000
        await listener.open()
        try:
            initial = listener._current_token
            renewal = listener._token_renewal_task
            assert initial.audience == address
            # Advance the token clock before the new background tasks first run.
            clock.time.return_value += elapsed
            await asyncio.sleep(0)

            assert listener.is_online
            assert not renewal.done()
            if should_renew:
                websocket.send.assert_awaited_once()
                current = listener._current_token
                assert current.token != initial.token
                assert current.audience == address
                assert current.expires_at_utc == initial.expires_at_utc + elapsed
                assert json.loads(websocket.send.await_args.args[0]) == {
                    "renewToken": {"token": current.token}
                }
            else:
                websocket.send.assert_not_awaited()
                assert listener._current_token is initial
        finally:
            await listener.close()
        assert renewal.cancelled()


@pytest.mark.asyncio
async def test_token_renewal_control_channel_loss_triggers_reconnection():
    """If sending renewToken fails because the control socket dropped, the listener reconnects."""
    provider = TokenProvider("key", "dGVzdGtleQ==", token_validity_seconds=40)
    listener = HybridConnectionListener(
        "sb://test.servicebus.windows.net/mypath", provider,
        retry_policy=RetryPolicy(initial_delay=0.001, max_attempts=1, jitter=0),
    )
    first, second = idle_websocket(), idle_websocket()
    first.send.side_effect = OSError("control socket reset during renewToken")
    failures = []
    listener.on_offline = lambda: failures.append(listener.last_error)
    reconnected = asyncio.Event()

    with (
        patch("websockets.connect", new=AsyncMock(side_effect=[first, second])),
        patch("hybrid_connection.token_provider.time") as clock,
    ):
        clock.time.return_value = 1_700_000_000
        await listener.open()
        try:
            listener.on_online = reconnected.set
            clock.time.return_value += 25
            await asyncio.wait_for(reconnected.wait(), timeout=1)

            first.send.assert_awaited_once()
            first.close.assert_awaited_once()
            assert len(failures) == 1
            assert "control socket reset" in str(failures[0])
            assert listener.is_online and listener.last_error is None
            assert listener._websocket is second
        finally:
            await listener.close()


@pytest.mark.asyncio
async def test_non_transient_pre_expiry_renewal_failure_backs_off_until_token_expires():
    """A permanent credential failure before token expiry waits out remaining validity before disconnecting."""
    from types import SimpleNamespace
    from hybrid_connection.errors import AuthorizationError
    from hybrid_connection.token_provider import AzureIdentityTokenProvider

    now = 1_700_000_000.0
    current_time = {"value": now + 25.0}  # 15s remaining out of 40s validity

    revoked_credential = SimpleNamespace(
        get_token=AsyncMock(side_effect=AuthorizationError("RBAC role removed", is_transient=False))
    )
    listener = HybridConnectionListener(
        "sb://test.servicebus.windows.net/mypath",
        AzureIdentityTokenProvider(revoked_credential),
    )
    listener._current_token = SecurityToken("initial-jwt", now + 40.0, "https://relay.azure.net/")
    listener._token_lifetime = 40.0
    listener._websocket = AsyncMock()
    listener._is_online = True
    listener._should_reconnect = False

    recorded_sleeps = []

    async def advance_to_expiry(delay):
        recorded_sleeps.append(delay)
        # Once the backoff sleep finishes, the initial token has now expired
        current_time["value"] = now + 41.0

    with (
        patch("hybrid_connection.token_provider.time.time", side_effect=lambda: current_time["value"]),
        patch("hybrid_connection.listener.asyncio.sleep", side_effect=advance_to_expiry),
    ):
        await listener._token_renewal_loop()

    # First attempt failed pre-expiry -> backed off for the 15s remaining token validity;
    # second attempt ran after expiry -> disconnected cleanly with AuthorizationError.
    assert recorded_sleeps == [pytest.approx(15.0)]
    assert listener.is_online is False
    assert isinstance(listener.last_error, AuthorizationError)
    assert listener.last_error.is_transient is False


@pytest.mark.asyncio
async def test_transient_token_acquisition_failure_retries_with_backoff_and_recovers():
    """A temporary network error fetching a new token retries with RetryPolicy backoff and renews."""
    from types import SimpleNamespace
    from hybrid_connection.token_provider import AzureIdentityTokenProvider

    now = 1_700_000_000.0
    current_time = {"value": now + 25.0}

    flaky_credential = SimpleNamespace(
        get_token=AsyncMock(
            side_effect=[
                OSError("temporary IMDS timeout"),
                SimpleNamespace(token="recovered-jwt", expires_on=now + 3600.0),
            ]
        )
    )
    listener = HybridConnectionListener(
        "sb://test.servicebus.windows.net/mypath",
        AzureIdentityTokenProvider(flaky_credential),
        retry_policy=RetryPolicy(initial_delay=2.0, max_delay=10.0, jitter=0.0),
    )
    listener._current_token = SecurityToken("initial-jwt", now + 40.0, "https://relay.azure.net/")
    listener._token_lifetime = 40.0
    ws = AsyncMock()
    listener._websocket = ws
    listener._is_online = True

    sleeps = []

    async def fake_sleep(delay):
        sleeps.append(delay)
        if len(sleeps) >= 2:
            listener._is_online = False

    with (
        patch("hybrid_connection.token_provider.time.time", side_effect=lambda: current_time["value"]),
        patch("hybrid_connection.listener.asyncio.sleep", side_effect=fake_sleep),
    ):
        await listener._token_renewal_loop()

    assert sleeps[0] == pytest.approx(2.0)
    ws.send.assert_awaited_once()
    renewed_payload = json.loads(ws.send.call_args.args[0])
    assert renewed_payload["renewToken"]["token"] == "recovered-jwt"

