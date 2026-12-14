"""Shared configuration and console output for the Azure Relay samples."""

import os
import sys


def get_relay_connection_string() -> str:
    conn_str = os.environ.get("relay-python")
    if not conn_str:
        raise ValueError(
            "Environment variable 'relay-python' is not set. "
            "Please set it to your Azure Relay connection string."
        )
    return conn_str


def print_message(message: str) -> None:
    """Escape unprintable characters without changing the data sent over Relay."""
    try:
        print(message)
    except UnicodeEncodeError:
        encoding = sys.stdout.encoding or "ascii"
        print(message.encode(encoding, errors="backslashreplace").decode(encoding))
