from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import pytest
from opentelemetry.exporter.otlp.proto.http.metric_exporter import OTLPMetricExporter

from job import main, results
from job.config import parse
from job.context import Stopped
from job.runs import MemoryRunLog, PostgresRunLog
from job.settings import Settings

CFG = parse('name: reminders\nschedule: "0 6 * * *"\ntimezone: UTC\n')
END = datetime(2026, 11, 16, 6, tzinfo=UTC)
SETTINGS = Settings(workspace="clinic", product="scheduler")


def test_retry_then_backfill_and_dry_run(monkeypatch):
    log = MemoryRunLog()
    monkeypatch.setattr(main, "now", lambda: END)

    def fail(run):
        raise RuntimeError("PRIVATE_DETAIL")

    monkeypatch.setattr(main.work, "run", fail)
    assert main.execute(CFG, SETTINGS, log) == 1

    def publish(run):
        run.watermark = run.window_end - timedelta(minutes=5)
        return 1

    monkeypatch.setattr(main.work, "run", publish)
    assert main.execute(CFG, SETTINGS, log) == 0
    assert main.execute(CFG, SETTINGS, log, window=(END - timedelta(days=3), END - timedelta(days=2))) == 0
    assert main.execute(CFG, SETTINGS, log, dry_run=True) == 0
    log.finish(2, "failed", event={"outcome": "failed"})
    failed, ok, old, dry = log.outbox.values()
    assert failed["outcome"] == "failed" and failed["watermark"] is None
    assert "PRIVATE_DETAIL" not in str(failed)
    assert ok["outcome"] == "succeeded" and ok["window_end"] == failed["window_end"] == END.isoformat()
    assert ok["run_id"] != failed["run_id"] and ok["attempt"] == 1
    assert ok["workspace"] == "clinic" and ok["product"] == "scheduler"
    assert ok["watermark"] == (END - timedelta(minutes=5)).isoformat()
    assert old["manual"] and old["watermark"] < ok["watermark"]
    assert dry["outcome"] == "dry_run" and dry["watermark"] is None and dry["covered_through"] is None
    assert log.last_success("reminders").window_end == END


def test_stop_and_broken_summary(monkeypatch):
    def stop(*args):
        raise Stopped("limit")

    log = MemoryRunLog()
    monkeypatch.setattr(main.work, "run", stop)
    monkeypatch.setattr(main.events, "report", stop)
    assert main.execute(CFG, SETTINGS, log) == 0
    assert log.outbox[1]["outcome"] == "stopped" and log.outbox[1]["watermark"] is None


def test_requires_identity_and_history_in_production(monkeypatch):
    monkeypatch.setenv("JOB_ENVIRONMENT", "production")
    monkeypatch.setenv("JOB_WORKSPACE", "")
    assert main.main([]) == 2


@pytest.mark.parametrize("component", ["orders-worker", "billing.nightly"])
def test_exported_histogram_matches_query_and_never_changes_status(monkeypatch, component):
    monkeypatch.setattr(results, "COMPONENT", component)
    monkeypatch.setattr(
        results, "METRIC_PREFIX", {"orders-worker": "orders_worker", "billing.nightly": "billing_nightly"}[component]
    )
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_METRICS_ENDPOINT", "https://collector.invalid/v1/metrics")
    exported = []

    def reject(self, data, **kw):
        exported.append(data.resource_metrics[0].scope_metrics[0].metrics[0])
        raise RuntimeError("offline")

    monkeypatch.setattr(OTLPMetricExporter, "export", reject)
    results.report_duration("nightly", "succeeded", 3.0)
    (metric,) = exported
    expected = {"orders-worker": "orders_worker_run_seconds", "billing.nightly": "billing_nightly_run_seconds"}
    assert metric.name == expected[component]
    (point,) = metric.data.data_points
    assert point.count == 1 and point.sum == 3
    assert point.attributes == {"workload": "nightly", "outcome": "succeeded"}


def test_generated_prefix_is_a_literal_in_the_identity_manifest():
    import re
    from pathlib import Path

    assert "src/job/component.py" in Path(".valxel/identity").read_text().splitlines()
    assert re.fullmatch("[a-z][a-z0-9_]{0,39}", results.METRIC_PREFIX)
    assert results.COMPONENT.lower().replace("-", "_").replace(".", "_") == results.METRIC_PREFIX
    assert not (results.METRIC_PREFIX + "_").startswith(
        ("valxel_", "http_", "spring_", "jvm_", "process_", "kafka_", "otel_")
    )


def test_timeout_bound(monkeypatch):
    monkeypatch.setenv("OTEL_EXPORTER_OTLP_ENDPOINT", "https://collector.invalid")
    thread = MagicMock()
    monkeypatch.setattr(results, "Thread", thread)
    results.report_duration("daily", "failed", 1)
    thread.return_value.join.assert_called_once_with(timeout=5)


def test_postgres_rollback_and_duplicate_delivery(db):
    import psycopg

    log = PostgresRunLog(db)
    ident = log.start("daily", END - timedelta(days=1), END, manual=False)
    with psycopg.connect(db, autocommit=True) as conn:
        conn.execute("insert into run_finished_outbox(run_id,payload) values (%s,'{}')", (ident,))
        with pytest.raises(psycopg.errors.UniqueViolation):
            log.finish(ident, "succeeded", event={"outcome": "succeeded"})
        assert conn.execute("select status from job_runs where id=%s", (ident,)).fetchone() == ("running",)
        conn.execute("delete from run_finished_outbox")
        log.finish(ident, "succeeded", event={"outcome": "succeeded"})
        log.finish(ident, "failed", event={"outcome": "failed"})
        log.purge("daily", datetime.now(UTC) + timedelta(days=1))
        assert conn.execute("select payload from run_finished_outbox").fetchall() == [({"outcome": "succeeded"},)]


@pytest.mark.real_work
@pytest.mark.parametrize("published", [True, False])
def test_transform_watermark_requires_publication(monkeypatch, published):
    from transform import run

    def build(*args, **kwargs):
        return {"published": published, "rows": {"example": 12}}

    monkeypatch.setattr(run, "transform", build)
    monkeypatch.setattr(main, "now", lambda: END)
    log = MemoryRunLog()
    assert main.execute(CFG, SETTINGS, log) == 0
    assert log.outbox[1]["watermark"] == (END.isoformat() if published else None)


def test_uncommitted_output_never_claims_freshness(monkeypatch):
    log = MemoryRunLog()
    monkeypatch.setattr(main.work, "run", lambda run: 0)
    assert main.execute(CFG, SETTINGS, log) == 0
    assert log.outbox[1]["watermark"] is None
    event = results.finished_event(SETTINGS, "daily", END, END, 1, "succeeded", False, END + timedelta(days=1))
    assert event["watermark"] is None
