"""Tests for Azure Relay Hybrid Connection."""

import asyncio
from unittest.mock import AsyncMock


def idle_websocket():
    """A connected control socket whose receive waits until cancelled."""
    websocket = AsyncMock()
    websocket.recv.side_effect = asyncio.Event().wait
    return websocket
