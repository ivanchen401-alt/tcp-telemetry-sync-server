import asyncio

from server.client import TelemetryClient
from server.server import TelemetrySyncServer


async def _reserve_port() -> int:
    srv = await asyncio.start_server(lambda _r, _w: None, host="127.0.0.1", port=0)
    addr = srv.sockets[0].getsockname()
    port = int(addr[1])
    srv.close()
    await srv.wait_closed()
    return port


def test_multi_client_broadcast_and_state_order():
    async def _run() -> None:
        port = await _reserve_port()
        srv = TelemetrySyncServer(host="127.0.0.1", port=port)
        await srv.start()

        pub = TelemetryClient(port=port, client_id="publisher")
        sub_a = TelemetryClient(port=port, client_id="sub-a")
        sub_b = TelemetryClient(port=port, client_id="sub-b")

        try:
            await pub.connect(sync=False)
            await sub_a.connect(sync=False)
            await sub_b.connect(sync=False)

            ack1 = await pub.publish("dev-a", "temp_c", 21.5)
            ack2 = await pub.publish("dev-b", "rpm", 1450)
            assert ack1 == {"type": "ack", "seq": 1}
            assert ack2 == {"type": "ack", "seq": 2}

            ev_a1 = await sub_a.recv(timeout=2.0)
            ev_a2 = await sub_a.recv(timeout=2.0)
            ev_b1 = await sub_b.recv(timeout=2.0)
            ev_b2 = await sub_b.recv(timeout=2.0)

            assert ev_a1 is not None and ev_a1["data"]["seq"] == 1
            assert ev_a2 is not None and ev_a2["data"]["seq"] == 2
            assert ev_b1 is not None and ev_b1["data"]["device_id"] == "dev-a"
            assert ev_b2 is not None and ev_b2["data"]["value"] == 1450
        finally:
            await pub.close()
            await sub_a.close()
            await sub_b.close()
            await srv.close()

    asyncio.run(_run())


def test_reconnect_delta_resync_and_snapshot():
    async def _run() -> None:
        port = await _reserve_port()
        srv = TelemetrySyncServer(host="127.0.0.1", port=port)
        await srv.start()

        pub = TelemetryClient(port=port, client_id="publisher")
        late_client = TelemetryClient(port=port, client_id="reconnecting-client")

        try:
            await pub.connect(sync=False)
            await pub.publish("dev-1", "voltage", 3.3)
            await pub.publish("dev-1", "voltage", 3.4)
            await pub.publish("dev-1", "voltage", 3.5)

            await late_client.connect(since_seq=1, sync=False)
            delta_msg = await late_client.request_sync(since_seq=1)
            assert delta_msg is not None
            assert delta_msg["type"] == "resync"
            assert delta_msg["resync_mode"] == "delta"
            assert [u["seq"] for u in delta_msg["updates"]] == [2, 3]
            assert delta_msg["updates"][-1]["value"] == 3.5

            snap_msg = await late_client.request_sync(since_seq=0)
            assert snap_msg is not None
            assert snap_msg["type"] == "snapshot"
            assert snap_msg["latest_seq"] == 3
            assert len(snap_msg["items"]) == 1
            assert snap_msg["items"][0]["value"] == 3.5
        finally:
            await pub.close()
            await late_client.close()
            await srv.close()

    asyncio.run(_run())


def test_invalid_publish_returns_error_frame():
    async def _run() -> None:
        port = await _reserve_port()
        srv = TelemetrySyncServer(host="127.0.0.1", port=port)
        await srv.start()

        client = TelemetryClient(port=port, client_id="bad-sender")
        try:
            await client.connect(sync=False)
            await client.send({"type": "publish", "device_id": "", "metric": "cpu", "value": 10})
            resp = await client.recv(timeout=2.0)
            assert resp is not None
            assert resp["type"] == "error"
            assert resp["code"] == "validation_error"
        finally:
            await client.close()
            await srv.close()

    asyncio.run(_run())