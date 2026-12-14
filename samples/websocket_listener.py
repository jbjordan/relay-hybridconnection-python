#!/usr/bin/env python3
"""
WebSocket rendezvous listener sample.

This sample shows how to use ``HybridConnectionListener.accept_connection``
to accept full-duplex WebSocket connections from a sender via the Azure
Relay Hybrid Connections rendezvous protocol. The listener echoes every
message it receives back to the sender.

Pair it with ``websocket_sender.py`` (in this directory) to see a complete
end-to-end exchange.
"""

import asyncio
import sys
from pathlib import Path

# Support both direct and module execution from a source checkout.
root = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(root / "src"), str(root)]

from hybrid_connection import HybridConnectionListener  # noqa: E402
from samples import get_relay_connection_string, print_message


def accept_handler(context) -> bool:
    """Optional accept handler. Inspect headers; reject unwanted senders."""
    host = context.request.get_header("Host", "?")
    print_message(f"Incoming WebSocket from {host} (id={context.tracking_id})")
    # Example: reject senders that don't supply a custom token header.
    # if context.request.get_header("X-MyApp-Token") != "expected":
    #     context.response.status_code = 401
    #     context.response.status_description = "Missing X-MyApp-Token"
    #     return False
    return True


async def echo(stream) -> None:
    """Echo every message the sender sends back to it, until they close."""
    print_message(f"Connection {stream.tracking_id} established")
    try:
        async for payload, kind in stream:
            print_message(f"<- ({kind}) {payload[:60]!r}")
            await stream.send(payload)
    except (ConnectionError, TimeoutError) as exc:
        print(f"Connection {stream.tracking_id} error: {exc}", file=sys.stderr)
    finally:
        await stream.close()
        print_message(f"Connection {stream.tracking_id} closed")


async def main() -> None:
    listener = HybridConnectionListener.from_connection_string(
        get_relay_connection_string()
    )
    listener.on_connecting = lambda: print("Connecting to Azure Relay...")
    listener.on_online = lambda: print("Listener online; awaiting WebSocket senders")
    listener.on_offline = lambda: print("Listener offline")
    listener.accept_handler = accept_handler

    await listener.open()
    try:
        async for stream in listener.connections():
            # Run each session in its own task so we can accept new ones.
            asyncio.create_task(echo(stream))
        if listener.last_error is not None:
            raise listener.last_error
    finally:
        await listener.close()
        print("Listener closed.")


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except (ConnectionError, ValueError) as exc:
        sys.exit(f"Listener stopped: {exc}")
    except KeyboardInterrupt:
        sys.exit(0)
