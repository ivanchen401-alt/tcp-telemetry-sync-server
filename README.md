# Multi-Client TCP Telemetry & Sync Server

Asynchronous Python TCP telemetry ingestion and state synchronization server built on `asyncio` TCP streams with length-prefixed JSON framing, monotonic sequence numbers (`seq`), multi-client broadcast fan-out, and reconnect resync.

## Protocol & Architecture

- **Framing (`server/protocol.py`):** 4-byte big-endian unsigned integer length header (`!I`) followed by a UTF-8 JSON object (`MAX_FRAME_BYTES = 1 MiB`), preventing TCP stream fragmentation/coalescing bugs.
- **Synchronized State (`server/state.py`):** Assigns a strictly increasing `seq` to each accepted telemetry sample, maintains the latest reading per `(device_id, metric)`, and keeps a bounded history buffer for delta resync (falling back to a full snapshot if a client fell further behind than retained history).
- **Broker & Server (`server/broker.py`, `server/server.py`):** Manages concurrent client sessions, optional device subscriptions, broadcast fan-out, `ack` tracking, and clean socket teardown.

## Run Server, Client & Tests

```bash
pip install -e ".[dev]"
python3 -m pytest -