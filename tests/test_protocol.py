import asyncio
import pytest

from server.protocol import (
    HEADER_STRUCT,
    ProtocolError,
    decode_frame,
    encode_message,
    read_message,
)


def test_encode_and_decode_roundtrip():
    msg = {"type": "publish", "device_id": "dev-1", "metric": "cpu", "value": 42.5}
    wire = encode_message(msg)
    assert len(wire) > HEADER_STRUCT.size
    (length,) = HEADER_STRUCT.unpack(wire[: HEADER_STRUCT.size])
    assert length == len(wire) - HEADER_STRUCT.size
    assert decode_frame(wire[HEADER_STRUCT.size :]) == msg


def test_read_message_handles_split_chunks():
    async def _run() -> None:
        reader = asyncio.StreamReader()
        wire = encode_message({"type": "ping"})

        for i in range(len(wire)):
            reader.feed_data(wire[i : i + 1])
        reader.feed_eof()

        parsed = await read_message(reader)
        assert parsed == {"type": "ping"}
        assert await read_message(reader) is None

    asyncio.run(_run())


def test_read_message_rejects_zero_length_frame():
    async def _run() -> None:
        reader = asyncio.StreamReader()
        reader.feed_data(HEADER_STRUCT.pack(0))
        reader.feed_eof()

        with pytest.raises(ProtocolError, match="zero-length"):
            await read_message(reader)

    asyncio.run(_run())


def test_decode_frame_rejects_invalid_json_or_missing_type():
    with pytest.raises(ProtocolError):
        decode_frame(b"{not valid json")
    with pytest.raises(ProtocolError):
        decode_frame(b'{"payload": 123}')