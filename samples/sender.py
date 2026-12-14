"""
Sample sender application that sends HTTP requests to the Azure Relay Hybrid Connection.

This sender uses the anonymous sender mode (no authentication required) to send
HTTP GET requests to the listener through the Azure Relay.
"""

import asyncio
import os
import sys
from pathlib import Path
from urllib.parse import urlsplit

import aiohttp

sys.path.insert(0, str(Path(__file__).parent.parent / "src"))

from hybrid_connection import RelayConnectionStringBuilder


def get_relay_url() -> str:
    """Build the relay URL from the connection string environment variable.
    
    Returns:
        The HTTPS URL for the Azure Relay hybrid connection.
    
    Raises:
        ValueError: If the environment variable is not set or missing required parts.
    """
    conn_str = os.environ.get("relay-python")
    if not conn_str:
        raise ValueError(
            "Environment variable 'relay-python' is not set. "
            "Please set it to your Azure Relay connection string."
        )
    
    address = RelayConnectionStringBuilder(conn_str).build_uri()
    return urlsplit(address)._replace(scheme="https").geturl()


RELAY_URL = get_relay_url()


async def main() -> int:
    """Send an anonymous GET and verify the Hello World listener's response."""
    print(f"Sending request to: {RELAY_URL}")
    print("-" * 60)
    
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                RELAY_URL, timeout=aiohttp.ClientTimeout(total=30), allow_redirects=False
            ) as response:
                if response.status != 200:
                    print(f"Expected HTTP 200, got {response.status} {response.reason}", file=sys.stderr)
                    if response.status in (401, 403):
                        print("This sample requires anonymous sender access.", file=sys.stderr)
                    return 1
                print(f"Status: {response.status} {response.reason}")
                print("\nResponse Headers:")
                for header, value in response.headers.items():
                    print(f"  {header}: {value}")
                
                print("\n" + "=" * 60)
                print("Response Body:")
                print("=" * 60)
                body = await response.text()
                print(body)
                if "<h1>Hello World!</h1>" not in body:
                    print("Missing the expected Hello World! heading.", file=sys.stderr)
                    return 1
                return 0
    except asyncio.TimeoutError:
        print("Request timed out. Is the listener running?", file=sys.stderr)
    except aiohttp.ClientError as e:
        print(f"Error sending request: {e}", file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
