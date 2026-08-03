from __future__ import annotations

import json
import sys
from pathlib import Path
from typing import Any, TextIO


TELEMETRY_TOPIC = "sensor.telemetry"
EDGE_DRIFT_TOPIC = "drift.edge.v2"
GROUND_TRUTH_TOPIC = "experiment.ground_truth"


class JsonLinesPublisher:
    """Publish topic envelopes as JSON Lines to stdout or a local inspection file."""

    def __init__(self, output_path: str | None = None) -> None:
        self._owns_stream = output_path is not None
        self._stream: TextIO = (
            Path(output_path).open("w", encoding="utf-8")
            if output_path
            else sys.stdout
        )

    def publish(self, topic: str, key: str, value: dict[str, Any]) -> None:
        envelope = {"topic": topic, "key": key, "value": value}
        self._stream.write(json.dumps(envelope, separators=(",", ":")) + "\n")
        self._stream.flush()

    def close(self) -> None:
        if self._owns_stream:
            self._stream.close()


class MemoryPublisher:
    """In-memory publisher used by focused service tests."""

    def __init__(self) -> None:
        self.records: list[dict[str, Any]] = []

    def publish(self, topic: str, key: str, value: dict[str, Any]) -> None:
        self.records.append({"topic": topic, "key": key, "value": value})

    def close(self) -> None:
        return None
