"""Singer message processing."""

from __future__ import annotations

import json
import logging
import tempfile
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any, TextIO

from target_ducklake.sql import TableRef, columns_from_schema, table_ref
from target_ducklake.warehouse import SEQUENCE

if TYPE_CHECKING:
    from collections.abc import Iterable

    from target_ducklake.config import Config
    from target_ducklake.warehouse import Warehouse

logger = logging.getLogger(__name__)

_METADATA_COLUMNS = {
    "_sdc_extracted_at": "TIMESTAMPTZ",
    "_sdc_received_at": "TIMESTAMPTZ",
    "_sdc_batched_at": "TIMESTAMPTZ",
}


class TargetError(RuntimeError):
    """The input could not be loaded."""


@dataclass(slots=True)
class _Stream:
    name: str
    table: TableRef
    columns: dict[str, str]
    keys: list[str]
    path: Path
    file: TextIO | None = None
    count: int = 0


class Target:
    """Read Singer messages and load them into DuckLake.

    Records are written to one temporary file per stream as they arrive, and all
    files are loaded in a single transaction once ``batch_size_rows`` records are
    waiting, and again at the end of the input.
    State is only emitted after the records that precede it were committed.
    """

    def __init__(
        self,
        config: Config,
        warehouse: Warehouse,
        output: TextIO,
    ) -> None:
        """Create a target writing state messages to ``output``."""
        self._config = config
        self._warehouse = warehouse
        self._output = output
        self._streams: dict[str, _Stream] = {}
        self._directory: Path | None = None
        self._buffered = 0
        self._pending_state: dict[str, Any] | None = None
        self._emitted_state: dict[str, Any] | None = None

    def run(self, lines: Iterable[str]) -> None:
        """Process every message, then flush and run maintenance."""
        with tempfile.TemporaryDirectory(prefix="target-ducklake-") as directory:
            self._directory = Path(directory)
            try:
                self._process(lines)
            finally:
                for stream in self._streams.values():
                    if stream.file is not None:
                        stream.file.close()

        if self._config.run_maintenance:
            self._warehouse.maintain()

    def _process(self, lines: Iterable[str]) -> None:
        for number, line in enumerate(lines, start=1):
            if not line.strip():
                continue
            try:
                message = json.loads(line)
                kind = message["type"]
            except (json.JSONDecodeError, KeyError, TypeError) as exc:
                msg = f"Line {number} is not a valid Singer message"
                raise TargetError(msg) from exc
            self._handle(kind, message)

        self.flush()

    def _handle(self, kind: str, message: dict[str, Any]) -> None:
        if kind == "RECORD":
            self._record(message)
        elif kind == "SCHEMA":
            self._schema(message)
        elif kind == "STATE":
            self._pending_state = message["value"]
        elif kind == "ACTIVATE_VERSION":
            logger.warning("Ignoring ACTIVATE_VERSION for %r", message.get("stream"))
        else:
            logger.warning("Ignoring unsupported message type %r", kind)

    def _schema(self, message: dict[str, Any]) -> None:
        name = message["stream"]
        columns = columns_from_schema(message["schema"])
        if self._config.add_record_metadata:
            columns |= _METADATA_COLUMNS

        keys = list(message.get("key_properties") or [])
        if missing := [key for key in keys if key not in columns]:
            msg = f"Key properties {missing} of stream {name!r} are not in its schema"
            raise TargetError(msg)

        # Buffered rows were written for the previous schema.
        self.flush()
        table = table_ref(name, self._config.default_target_schema)
        with self._warehouse.transaction():
            self._warehouse.ensure_table(table, columns)
        assert self._directory is not None  # noqa: S101
        path = self._directory / f"{len(self._streams)}.jsonl"
        if name in self._streams:
            path = self._streams[name].path
        self._streams[name] = _Stream(name, table, columns, keys, path)

    def _record(self, message: dict[str, Any]) -> None:
        name = message["stream"]
        stream = self._streams.get(name)
        if stream is None:
            msg = f"Received a record for stream {name!r} before its schema"
            raise TargetError(msg)

        row = message["record"]
        if stream.keys:
            if any(row.get(key) is None for key in stream.keys):
                msg = f"Record in stream {name!r} has a null key: {row}"
                raise TargetError(msg)
            row[SEQUENCE] = stream.count
        if self._config.add_record_metadata:
            row["_sdc_extracted_at"] = message.get("time_extracted")
            row["_sdc_received_at"] = datetime.now(UTC).isoformat()
        if stream.file is None:
            stream.file = stream.path.open("w", encoding="utf-8")
        stream.file.write(json.dumps(row) + "\n")
        stream.count += 1
        self._buffered += 1
        if self._buffered >= self._config.batch_size_rows:
            self.flush()

    def flush(self) -> None:
        """Commit all buffered records, then emit the latest state."""
        if self._buffered:
            batched_at = datetime.now(UTC).isoformat()
            with self._warehouse.transaction():
                for stream in self._streams.values():
                    self._flush_stream(stream, batched_at)
            self._buffered = 0

        if (
            self._pending_state is not None
            and self._pending_state != self._emitted_state
        ):
            self._output.write(json.dumps(self._pending_state) + "\n")
            self._output.flush()
            self._emitted_state = self._pending_state

    def _flush_stream(self, stream: _Stream, batched_at: str) -> None:
        if stream.file is None:
            return

        stream.file.close()
        stream.file = None
        constants = (
            {"_sdc_batched_at": batched_at} if self._config.add_record_metadata else {}
        )
        loaded = self._warehouse.load(
            stream.table, stream.columns, stream.keys, stream.path, constants
        )
        logger.info(
            "Loaded %d rows from %d records into %s", loaded, stream.count, stream.table
        )
        stream.path.unlink()
        stream.count = 0
