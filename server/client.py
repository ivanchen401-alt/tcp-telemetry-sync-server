"""Asyncio TCP telemetry client and CLI utility."""

from __future__ import annotations

import argparse
import asyncio
import json
import random
from typing import Any

from server.protocol import read_message, write_message


class TelemetryClient:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 9000,
        client_id: str = "node-client",
        subscriptions: list[str] | None = None,
    ) -> None:
        self.host = host
        self.port = port
        self.client_id = client_id
        self.subscriptions = subscriptions
        self._reader: asyncio.StreamReader | None = None
        self._writer: asyncio.StreamWriter | None = None
        self.last_seq: int = 0

    async def connect(self, since_seq: int = 0, sync: bool = True) -> dict[str, Any]:
        self._reader, self._writer = await asyncio.open_connection(self.host, self.port)
        await write_message(
            self._writer,
            {
                "type": "hello",
                "client_id": self.client_id,
                "subscriptions": self.subscriptions,
                "since_seq": since_seq,
                "sync": sync,
            },
        )
        welcome = await self.recv()
        if welcome and isinstance(welcome.get("latest_seq"), int):
            self.last_seq = max(self.last_seq, welcome["latest_seq"])
        return welcome or {}

    async def send(self, message: dict[str, Any]) -> None:
        if self._writer is None:
            raise RuntimeError("Client is not connected")
        await write_message(self._writer, message)

    async def recv(self, timeout: float | None = None) -> dict[str, Any] | None:
        if self._reader is None:
            raise RuntimeError("Client is not connected")
        if timeout is None:
            msg = await read_message(self._reader)
        else:
            msg = await asyncio.wait_for(read_message(self._reader), timeout=timeout)
        if msg and msg.get("type") == "telemetry":
            data = msg.get("data", {})
            if isinstance(data.get("seq"), int):
                self.last_seq = max(self.last_seq, data["seq"])
        return msg

    async def publish(
        self,
        device_id: str,
        metric: str,
        value: float | int | str | bool,
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any] | None:
        await self.send(
            {
                "type": "publish",
                "device_id": device_id,
                "metric": metric,
                "value": value,
                "meta": meta or {},
            }
        )
        while True:
            msg = await self.recv(timeout=5.0)
            if msg is None:
                return None
            if msg.get("type") in ("ack", "error"):
                return msg

    async def request_sync(self, since_seq: int | None = None) -> dict[str, Any] | None:
        target_seq = self.last_seq if since_seq is None else since_seq
        await self.send({"type": "sync_request", "since_seq": target_seq})
        return await self.recv(timeout=5.0)

    async def close(self) -> None:
        if self._writer is not None and not self._writer.is_closing():
            self._writer.close()
            try:
                await self._writer.wait_closed()
            except OSError:
                pass
        self._reader = None
        self._writer = None


async def _cli_main(args: argparse.Namespace) -> None:
    client = TelemetryClient(host=args.host, port=args.port, client_id=args.client_id)
    try:
        welcome = await client.connect(since_seq=args.since_seq, sync=True)
        print("CONNECTED:", json.dumps(welcome))

        if args.mode == "watch":
            while True:
                msg = await client.recv()
                if msg is None:
                    print("DISCONNECTED")
                    break
                print("EVENT:", json.dumps(msg))
        elif args.mode == "sim":
            for i in range(args.count):
                temp = round(38.0 + random.uniform(-2.0, 6.0), 2)
                ack = await client.publish(args.device_id, "temp_c", temp, {"sample": i})
                print("ACK:", json.dumps(ack))
                await asyncio.sleep(args.interval)
    finally:
        await client.close()


def main() -> None:
    parser = argparse.ArgumentParser(description="TCP Telemetry Client CLI")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=9000)
    parser.add_argument("--client-id", default="cli-client")
    parser.add_argument("--since-seq", type=int, default=0)
    parser.add_argument("--mode", choices=["watch", "sim"], default="watch")
    parser.add_argument("--device-id", default="sensor-01")
    parser.add_argument("--count", type=int, default=5)
    parser.add_argument("--interval", type=float, default=0.2)
    args = parser.parse_args()
    asyncio.run(_cli_main(args))


if __name__ == "__main__":
    main()