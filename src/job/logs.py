"""JSON logs, one object per line, in the shape the platform's alert rules read.

An exception goes under error.stack_trace, so the platform's `exceptions` rule counts it once.
Fields a caller adds with `extra={"fields": {...}}` are merged into the line.
"""

from __future__ import annotations

import json
import logging
import sys
from datetime import UTC, datetime
from typing import Any


def failure_fields(exc: BaseException) -> dict[str, str]:
    """Retain frame locations without exception text, absolute paths, locals or source."""
    frames = []
    tb = exc.__traceback__
    while tb is not None:
        frames.append(f"{tb.tb_frame.f_code.co_name}:{tb.tb_lineno}")
        tb = tb.tb_next
    return {"error.type": type(exc).__name__, "error.stack_trace": "\n".join(frames)}


class JsonFormatter(logging.Formatter):
    def __init__(self, service: str) -> None:
        super().__init__()
        self.service = service

    def format(self, record: logging.LogRecord) -> str:
        out: dict[str, Any] = {
            "@timestamp": datetime.fromtimestamp(record.created, UTC).isoformat(),
            "log.level": record.levelname,
            "log.logger": record.name,
            "message": "exception" if record.exc_info else record.getMessage(),
            "service.name": self.service,
        }
        from valxel.telemetry import trace_ids

        trace_id, span_id = trace_ids()
        if trace_id:
            out["trace.id"], out["span.id"] = trace_id, span_id
        fields = getattr(record, "fields", None)
        if isinstance(fields, dict):
            out.update({k: v for k, v in fields.items() if k not in out})
        if record.exc_info and record.exc_info[1]:
            out.update(failure_fields(record.exc_info[1]))
        return json.dumps(out, default=str)


def setup(service: str, level: str = "INFO") -> None:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(JsonFormatter(service))
    root = logging.getLogger()
    root.handlers[:] = [handler]
    root.setLevel(level.upper())
