"""Length-prefixed JSON framing and message helpers for TCP telemetry sync."""

from __future__ import annotations

import asyncio
import json
import struct
from typing import Any

HEADER_STRUCT = struct.Struct("!I")
MAX_FRAME_BYTES = 1_048_576  # 1 MiB safety cap


class ProtocolError(Exception):
    """Raised when an incoming TCP frame is invalid or oversized."""


def encode_message(message: dict[str, Any]) -> bytes:
    payload = json.dumps(message, separators=(",", ":"), ensure_ascii=True).encode("utf-8")
    if len(payload) > MAX_FRAME_BYTES:
        raise ProtocolError(f"Frame payload ({len(payload)} bytes) exceeds max ({MAX_FRAME_BYTES})")
    return HEADER_STRUCT.pack(len(payload)) + payload


def decode_frame(frame_bytes: bytes) -> dict[str, Any]:
    try:
        decoded = json.loads(frame_bytes.decode("utf-8"))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise ProtocolError("Malformed UTF-8 or JSON payload") from exc
    if not isinstance(decoded, dict) or not isinstance(decoded.get("type"), str):
        raise ProtocolError("Message must be a JSON object with a string 'type' field")
    return decoded


async def read_message(reader: asyncio.StreamReader) -> dict[str, Any] | None:
    try:
        header = await reader.readexactly(HEADER_STRUCT.size)
    except asyncio.IncompleteReadError as exc:
        if len(exc.partial) == 0:
            return None
        raise ProtocolError("Incomplete frame header before EOF") from exc

    (length,) = HEADER_STRUCT.unpack(header)
    if length == 0:
        raise ProtocolError("Empty zero-length frame is not allowed")
    if length > MAX_FRAME_BYTES:
        raise ProtocolError(f"Frame length ({length}) exceeds maximum ({MAX_FRAME_BYTES})")

    try:
        payload = await reader.readexactly(length)
    except asyncio.IncompleteReadError as exc:
        raise ProtocolError("Incomplete frame payload before EOF") from exc

    return decode_frame(payload)


async def write_message(writer: asyncio.StreamWriter, message: dict[str, Any]) -> None:
    data = encode_message(message)
    writer.write(data)
    await writer.drain()