"""O5. The outbox is authoritative. OTLP is a bounded diagnostic only."""

from __future__ import annotations

import logging
import os
import re
from datetime import datetime
from threading import Thread
from typing import Any

from .component import COMPONENT
from .settings import Settings

log = logging.getLogger("job")


def finished_event(
    settings: Settings,
    workload: str,
    start: datetime,
    end: datetime,
    run_id: int,
    outcome: str,
    manual: bool,
    watermark: datetime | None,
) -> dict[str, Any]:
    # Each invocation has its own durable run id, including retries of the same scheduled window.
    return {
        "type": "run.finished.v1",
        "workspace": settings.workspace,
        "product": settings.product,
        "environment": settings.environment,
        "component": COMPONENT,
        "workload": workload,
        "window_start": start.isoformat(),
        "window_end": end.isoformat(),
        "run_id": run_id,
        "attempt": 1,
        "manual": manual,
        "outcome": outcome,
        "covered_through": end.isoformat() if outcome == "succeeded" else None,
        "watermark": (
            watermark.isoformat()
            if outcome == "succeeded" and watermark is not None and watermark.tzinfo is not None and watermark <= end
            else None
        ),
    }


def metric_name(component: str) -> str:
    prefix = component.lower().replace("-", "_").replace(".", "_")
    if not re.fullmatch("[a-z][a-z0-9_]{0,39}", prefix) or (prefix + "_").startswith(
        ("valxel_", "http_", "spring_", "jvm_", "process_", "kafka_", "otel_")
    ):
        raise ValueError("Invalid component metric prefix")
    return prefix + "_run_seconds"


def _export(workload: str, outcome: str, seconds: float) -> None:
    from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter
    from opentelemetry.sdk.metrics import MeterProvider
    from opentelemetry.sdk.metrics.export import InMemoryMetricReader, MetricExportResult
    from opentelemetry.sdk.resources import Resource

    reader = InMemoryMetricReader()
    provider = MeterProvider(
        resource=Resource.create({"service.name": COMPONENT}), metric_readers=[reader], shutdown_on_exit=False
    )
    try:
        meter = provider.get_meter("job")
        meter.create_histogram(metric_name(COMPONENT), unit="s").record(
            seconds, {"workload": workload, "outcome": outcome}
        )
        data = reader.get_metrics_data()
        if data is not None:
            exporter = OTLPMetricExporter(timeout=4)
            try:
                if exporter.export(data, timeout_millis=4000) != MetricExportResult.SUCCESS:
                    log.warning("Run duration export failed")
            finally:
                exporter.shutdown()
    finally:
        provider.shutdown()


def report_duration(workload: str, outcome: str, seconds: float) -> None:
    if not (os.getenv("OTEL_EXPORTER_OTLP_ENDPOINT") or os.getenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT")):
        return

    def send() -> None:
        try:
            _export(workload, outcome, seconds)
        except Exception:  # noqa: BLE001 - optional diagnostics cannot change the terminal result
            log.warning("Run duration export failed")

    try:
        thread = Thread(target=send, daemon=True)
        thread.start()
        thread.join(timeout=5)
        if thread.is_alive():
            log.warning("Run duration export timed out")
    except Exception:  # noqa: BLE001 - thread allocation can fail too
        log.warning("Run duration export unavailable")
