"""Synchronized telemetry state store with monotonic sequence numbers and history."""

from __future__ import annotations

import time
from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class TelemetryRecord:
    seq: int
    device_id: str
    metric: str
    value: float | int | str | bool
    timestamp: float
    meta: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "seq": self.seq,
            "device_id": self.device_id,
            "metric": self.metric,
            "value": self.value,
            "timestamp": self.timestamp,
            "meta": self.meta,
        }


class TelemetryStateStore:
    """Tracks latest state per (device_id, metric) and ordered history for resync."""

    def __init__(self, max_history: int = 10_000) -> None:
        if max_history < 1:
            raise ValueError("max_history must be at least 1")
        self._max_history = max_history
        self._seq = 0
        self._latest: dict[tuple[str, str], TelemetryRecord] = {}
        self._history: list[TelemetryRecord] = []

    @property
    def latest_seq(self) -> int:
        return self._seq

    @property
    def oldest_available_seq(self) -> int:
        if not self._history:
            return self._seq
        return self._history[0].seq

    def append(
        self,
        *,
        device_id: str,
        metric: str,
        value: float | int | str | bool,
        timestamp: float | None = None,
        meta: dict[str, Any] | None = None,
    ) -> TelemetryRecord:
        if not device_id or not isinstance(device_id, str):
            raise ValueError("device_id must be a non-empty string")
        if not metric or not isinstance(metric, str):
            raise ValueError("metric must be a non-empty string")
        if isinstance(value, bool) or not isinstance(value, (int, float, str)):
            raise ValueError("value must be a number or string")
        if isinstance(value, float) and (value != value or value in (float("inf"), float("-inf"))):
            raise ValueError("value must be finite")

        ts = float(timestamp) if timestamp is not None else time.time()
        clean_meta = dict(meta) if isinstance(meta, dict) else {}

        self._seq += 1
        record = TelemetryRecord(
            seq=self._seq,
            device_id=device_id.strip(),
            metric=metric.strip(),
            value=value,
            timestamp=ts,
            meta=clean_meta,
        )
        self._latest[(record.device_id, record.metric)] = record
        self._history.append(record)
        if len(self._history) > self._max_history:
            overflow = len(self._history) - self._max_history
            del self._history[:overflow]
        return record

    def get_snapshot(self) -> dict[str, Any]:
        items = [rec.to_dict() for rec in sorted(self._latest.values(), key=lambda r: r.seq)]
        return {
            "latest_seq": self._seq,
            "items": items,
        }

    def get_updates_since(self, since_seq: int) -> dict[str, Any]:
        if since_seq < 0:
            raise ValueError("since_seq must be >= 0")

        # If client is behind retained history, fall back to full latest snapshot + note
        if since_seq > 0 and self._history and since_seq < self._history[0].seq - 1:
            snap = self.get_snapshot()
            snap["resync_mode"] = "snapshot_fallback"
            snap["missed_before_seq"] = self._history[0].seq
            return snap

        missed = [rec.to_dict() for rec in self._history if rec.seq > since_seq]
        return {
            "latest_seq": self._seq,
            "resync_mode": "delta",
            "updates": missed,
        }