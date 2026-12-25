"""Where the outcomes of ingestion go. The PostgreSQL sink is in `ingestion.postgres`."""

from __future__ import annotations

import json
from datetime import datetime
from pathlib import Path
from typing import Protocol

from sentineltrade.common.events import serialize_event
from sentineltrade.ingestion.pipeline import Accepted, Duplicate, Rejected


class TransientError(Exception):
    """A failure that may succeed on retry, such as a dropped connection."""


class Sink(Protocol):
    def accept(self, accepted: Accepted) -> None: ...

    def reject(self, rejected: Rejected, failed_at: datetime) -> None: ...

    def duplicate(self, duplicate: Duplicate) -> None: ...

    def flush(self) -> None:
        """Make everything accepted so far durable. Offsets are committed only afterwards."""


class NullSink:
    """Validate and count only. Other sinks build on it and override what they store."""

    def accept(self, accepted: Accepted) -> None:
        pass

    def reject(self, rejected: Rejected, failed_at: datetime) -> None:
        pass

    def duplicate(self, duplicate: Duplicate) -> None:
        pass

    def flush(self) -> None:
        pass


class JsonlSink(NullSink):
    """Append accepted events to a file, with their ingestion lineage."""

    def __init__(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        self._handle = path.open("a", encoding="utf-8")

    def accept(self, accepted: Accepted) -> None:
        record = accepted.record
        line = {
            "ingested_at": accepted.ingested_at.isoformat(),
            "topic": record.topic,
            "partition": record.partition,
            "offset": record.offset,
            "is_late": accepted.is_late,
            "event": json.loads(serialize_event(accepted.event)),
        }
        self._handle.write(json.dumps(line, separators=(",", ":")) + "\n")

    def flush(self) -> None:
        self._handle.flush()

    def close(self) -> None:
        self._handle.close()
