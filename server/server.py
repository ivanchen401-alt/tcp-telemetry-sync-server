"""Asyncio TCP server for multi-client telemetry ingestion and state sync."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal
import uuid
from typing import Any

from server.broker import ClientSession, TelemetryBroker
from server.protocol import ProtocolError, read_message
from server.state import TelemetryStateStore

logger = logging.getLogger("telemetry_sync_server")


class TelemetrySyncServer:
    def __init__(
        self,
        host: str = "127.0.0.1",
        port: int = 9000,
        max_history: int = 10_000,
    ) -> None:
        self.host = host
        self.port = port
        self.state_store = TelemetryStateStore(max_history=max_history)
        self.broker = TelemetryBroker(self.state_store)
        self._server: asyncio.AbstractServer | None = None

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle_client, host=self.host, port=self.port
        )
        logger.info("Listening on %s:%s", self.host, self.port)

    async def serve_forever(self) -> None:
        await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def close(self) -> None:
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()
            self._server = None

    async def _handle_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        session_id = f"client-{uuid.uuid4().hex[:8]}"
        session = ClientSession(client_id=session_id, writer=writer)
        await self.broker.register(session)

        try:
            while True:
                msg = await read_message(reader)
                if msg is None:
                    break
                await self._dispatch_message(session, msg)
        except ProtocolError as exc:
            await session.send({"type": "error", "code": "protocol_error", "message": str(exc)})
        except (ConnectionResetError, BrokenPipeError, asyncio.IncompleteReadError):
            pass
        finally:
            await self.broker.unregister(session.client_id)
            if not writer.is_closing():
                writer.close()
                try:
                    await writer.wait_closed()
                except OSError:
                    pass

    async def _dispatch_message(self, session: ClientSession, msg: dict[str, Any]) -> None:
        msg_type = msg.get("type")

        if msg_type == "ping":
            await session.send({"type": "pong", "latest_seq": self.state_store.latest_seq})
            return

        if msg_type == "hello":
            client_name = msg.get("client_id")
            if isinstance(client_name, str) and client_name.strip():
                await self.broker.unregister(session.client_id)
                session.client_id = client_name.strip()
                await self.broker.register(session)

            subs = msg.get("subscriptions")
            if isinstance(subs, list) and all(isinstance(x, str) and x.strip() for x in subs):
                session.subscriptions = {x.strip() for x in subs}
            elif subs is None:
                session.subscriptions = None

            since_seq = msg.get("since_seq", 0)
            if not isinstance(since_seq, int) or isinstance(since_seq, bool) or since_seq < 0:
                await session.send(
                    {"type": "error", "code": "invalid_field", "message": "since_seq must be >= 0"}
                )
                return

            await session.send(
                {
                    "type": "welcome",
                    "client_id": session.client_id,
                    "latest_seq": self.state_store.latest_seq,
                }
            )
            if msg.get("sync", True):
                await self.broker.send_sync(session, since_seq=since_seq)
            return

        if msg_type == "sync_request":
            since_seq = msg.get("since_seq", 0)
            if not isinstance(since_seq, int) or isinstance(since_seq, bool) or since_seq < 0:
                await session.send(
                    {"type": "error", "code": "invalid_field", "message": "since_seq must be >= 0"}
                )
                return
            await self.broker.send_sync(session, since_seq=since_seq)
            return

        if msg_type == "ack":
            seq = msg.get("seq")
            if isinstance(seq, int) and not isinstance(seq, bool) and seq >= 0:
                session.last_ack_seq = max(session.last_ack_seq, seq)
            return

        if msg_type == "publish":
            device_id = msg.get("device_id")
            metric = msg.get("metric")
            value = msg.get("value")
            timestamp = msg.get("timestamp")
            meta = msg.get("meta")

            if timestamp is not None and (
                isinstance(timestamp, bool) or not isinstance(timestamp, (int, float))
            ):
                await session.send(
                    {
                        "type": "error",
                        "code": "invalid_field",
                        "message": "timestamp must be numeric if provided",
                    }
                )
                return

            try:
                record = await self.broker.publish_telemetry(
                    device_id=device_id,  # type: ignore[arg-type]
                    metric=metric,  # type: ignore[arg-type]
                    value=value,  # type: ignore[arg-type]
                    timestamp=timestamp,
                    meta=meta if isinstance(meta, dict) else None,
                )
            except ValueError as exc:
                await session.send(
                    {"type": "error", "code": "validation_error", "message": str(exc)}
                )
                return

            await session.send({"type": "ack", "seq": record["seq"]})
            return

        await session.send(
            {"type": "error", "code": "unknown_type", "message": f"Unsupported message type: {msg_type}"}
        )


async def _run_cli(args: argparse.Namespace) -> None:
    srv = TelemetrySyncServer(host=args.host, port=args.port, max_history=args.max_history)
    loop = asyncio.get_running_loop()
    stop_event = asyncio.Event()

    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    await srv.start()
    try:
        await stop_event.wait()
    finally:
        await srv.close()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    )
    parser = argparse.ArgumentParser(description="Async TCP Telemetry & State Sync Server")
    parser.add_argument("--host", default="127.0.0.1", help="Bind host")
    parser.add_argument("--port", type=int, default=9000, help="Bind port")
    parser.add_argument("--max-history", type=int, default=10_000, help="History buffer size")
    args = parser.parse_args()
    asyncio.run(_run_cli(args))


if __name__ == "__main__":
    main()