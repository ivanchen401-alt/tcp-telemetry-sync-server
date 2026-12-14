"""Connected client session registry, broadcast fan-out, and resync dispatch."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any

from server.protocol import write_message
from server.state import TelemetryStateStore


@dataclass
class ClientSession:
    client_id: str
    writer: asyncio.StreamWriter
    last_ack_seq: int = 0
    subscriptions: set[str] | None = None  # None means all devices
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    def accepts_device(self, device_id: str) -> bool:
        return self.subscriptions is None or device_id in self.subscriptions

    async def send(self, message: dict[str, Any]) -> bool:
        if self.writer.is_closing():
            return False
        async with self.send_lock:
            if self.writer.is_closing():
                return False
            try:
                await write_message(self.writer, message)
                return True
            except OSError:
                return False


class TelemetryBroker:
    def __init__(self, state_store: TelemetryStateStore) -> None:
        self.state_store = state_store
        self._clients: dict[str, ClientSession] = {}
        self._lock = asyncio.Lock()

    async def register(self, session: ClientSession) -> None:
        async with self._lock:
            self._clients[session.client_id] = session

    async def unregister(self, client_id: str) -> None:
        async with self._lock:
            self._clients.pop(client_id, None)

    async def client_count(self) -> int:
        async with self._lock:
            return len(self._clients)

    async def publish_telemetry(
        self,
        *,
        device_id: str,
        metric: str,
        value: float | int | str | bool,
        timestamp: float | None = None,
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        record = self.state_store.append(
            device_id=device_id,
            metric=metric,
            value=value,
            timestamp=timestamp,
            meta=meta,
        )
        payload = record.to_dict()
        event_msg = {"type": "telemetry", "data": payload}

        async with self._lock:
            targets = [s for s in self._clients.values() if s.accepts_device(record.device_id)]

        if targets:
            await asyncio.gather(*(s.send(event_msg) for s in targets), return_exceptions=True)

        return payload

    async def send_sync(self, session: ClientSession, since_seq: int) -> None:
        if since_seq <= 0:
            snapshot = self.state_store.get_snapshot()
            await session.send({"type": "snapshot", **snapshot})
            return

        delta = self.state_store.get_updates_since(since_seq)
        if delta.get("resync_mode") == "snapshot_fallback":
            await session.send({"type": "snapshot", **delta})
        else:
            await session.send({"type": "resync", **delta})