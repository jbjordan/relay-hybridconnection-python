#!/usr/bin/env python3
"""
WebSocket rendezvous sender sample.

This sample opens a full-duplex WebSocket against an Azure Relay Hybrid
Connection using ``HybridConnectionClient``. It checks the type and payload
of each echo and exits nonzero if an exchange fails.

Pair it with ``websocket_listener.py`` for an end-to-end demo.
"""

import asyncio
import sys
from pathlib import Path
from uuid import uuid4

# Support both direct and module execution from a source checkout.
root = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(root / "src"), str(root)]

from hybrid_connection import HybridConnectionClient  # noqa: E402
from samples import get_relay_connection_string, print_message


async def main() -> int:
    client = HybridConnectionClient.from_connection_string(
        get_relay_connection_string()
    )
    print_message(f"Connecting to {client.address} ...")

    stream = await client.create_connection(
        request_headers={"X-MyApp": "websocket-sender-sample"},
        hc_id=str(uuid4()),
    )
    try:
        print_message(f"Connected (id={stream.tracking_id})")
        for message in ("hello 0", "hello 1", "hello 2", b"\x00\x01\x02\x03"):
            if isinstance(message, str):
                expected_kind = "text"
                await stream.send_text(message)
            else:
                expected_kind = "binary"
                await stream.send_bytes(message)

            payload, kind = await asyncio.wait_for(stream.receive(), timeout=10)
            if (kind, payload) != (expected_kind, message):
                print(
                    f"Unexpected echo: expected ({expected_kind}) {message!r}, "
                    f"got ({kind}) {payload!a}",
                    file=sys.stderr,
                )
                return 1
            print(f"-> {message!r}    <- ({kind}) {payload!r}")
        return 0
    finally:
        await stream.close()
        print("Sender closed.")


if __name__ == "__main__":
    try:
        sys.exit(asyncio.run(main()))
    except TimeoutError:
        sys.exit("WebSocket operation timed out.")
    except (ConnectionError, ValueError) as exc:
        sys.exit(f"Sender failed: {exc}")
    except KeyboardInterrupt:
        sys.exit(130)
