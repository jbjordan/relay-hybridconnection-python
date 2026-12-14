"""
Sample sender application that sends HTTP requests to the Azure Relay Hybrid Connection.

This sender uses the anonymous sender mode (no authentication required) to send
HTTP GET requests to the listener through the Azure Relay.
"""

import asyncio
import sys
from pathlib import Path
from urllib.parse import urlsplit

import aiohttp

# Support both direct and module execution from a source checkout.
root = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(root / "src"), str(root)]

from hybrid_connection import RelayConnectionStringBuilder
from samples import get_relay_connection_string, print_message


def get_relay_url() -> str:
    """Build the relay URL from the connection string environment variable.
    
    Returns:
        The HTTPS URL for the Azure Relay hybrid connection.
    
    Raises:
        ValueError: If the environment variable is not set or missing required parts.
    """
    address = RelayConnectionStringBuilder(get_relay_connection_string()).build_uri()
    return urlsplit(address)._replace(scheme="https").geturl()


async def main() -> int:
    """Send an anonymous GET and verify the Hello World listener's response."""
    relay_url = get_relay_url()
    print_message(f"Sending request to: {relay_url}")
    print("-" * 60)
    
    try:
        async with aiohttp.ClientSession() as session:
            async with session.get(
                relay_url, timeout=aiohttp.ClientTimeout(total=30), allow_redirects=False
            ) as response:
                if response.status != 200:
                    print(f"Expected HTTP 200, got {response.status} {response.reason}", file=sys.stderr)
                    if response.status in (401, 403):
                        print("This sample requires anonymous sender access.", file=sys.stderr)
                    return 1
                print_message(f"Status: {response.status} {response.reason}")
                print("\nResponse Headers:")
                for header, value in response.headers.items():
                    print_message(f"  {header}: {value}")
                
                print("\n" + "=" * 60)
                print("Response Body:")
                print("=" * 60)
                body = await response.text()
                print_message(body)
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
    try:
        sys.exit(asyncio.run(main()))
    except ValueError as exc:
        sys.exit(f"Sender failed: {exc}")
