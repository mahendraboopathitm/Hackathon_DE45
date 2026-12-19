"""Run/status/alert logging, failure classification and safe retries."""
from __future__ import annotations

import json
import time
import traceback
import uuid
from datetime import datetime, timezone

from common import fq, sql_str

TRANSIENT = "TRANSIENT_TECHNICAL"
SOURCE = "SOURCE_DATA"
DOWNSTREAM = "DOWNSTREAM_DEPENDENCY"
UNCLASSIFIED = "UNCLASSIFIED"


class ContractBreachError(Exception):
    """Source data violated the contract badly enough to stop the pipeline."""


class DependencyError(Exception):
    """A downstream/upstream dependency (AI endpoint, table, service) is unavailable."""


class TransientError(Exception):
    """Retryable technical fault (throttling, timeout, concurrent write)."""


_TRANSIENT_HINTS = ("timeout", "timed out", "throttl", "429", "503", "temporarily", "concurrent",
                    "connection reset", "connection refused", "unavailable")


def classify_exception(e: BaseException) -> str:
    """Distinguish a transient technical issue from a source-data problem from a
    downstream dependency - the core triage question of the problem statement."""
    if isinstance(e, ContractBreachError):
        return SOURCE
    if isinstance(e, DependencyError):
        return DOWNSTREAM
    if isinstance(e, (TransientError, TimeoutError, ConnectionError)):
        return TRANSIENT
    msg = f"{type(e).__name__} {e}".lower()
    if any(h in msg for h in _TRANSIENT_HINTS):
        return TRANSIENT
    return UNCLASSIFIED


def retry(fn, attempts: int = 3, base_delay: float = 1.0, on_retry=None):
    """Run fn(); retry ONLY transient failures with exponential backoff.
    Non-transient errors are raised immediately (retrying them would be unsafe/noisy)."""
    last = None
    for i in range(1, attempts + 1):
        try:
            return fn()
        except Exception as e:  # noqa: BLE001
            last = e
            if classify_exception(e) != TRANSIENT or i == attempts:
                raise
            if on_retry:
                on_retry(i, e)
            time.sleep(base_delay * (2 ** (i - 1)))
    raise last  # pragma: no cover


def new_run_id(job_run_id: str | None = None) -> str:
    return str(job_run_id) if job_run_id else "adhoc-" + uuid.uuid4().hex[:12]


def raise_alert(spark, run_id, severity, alert_type, message, feed=None, batch_id=None, failure_class=None):
    spark.sql(f"""INSERT INTO {fq('de45_alerts')} VALUES (
        {sql_str(uuid.uuid4().hex)}, {sql_str(run_id)}, current_timestamp(), {sql_str(severity)},
        {sql_str(alert_type)}, {sql_str(failure_class)}, {sql_str(feed)}, {sql_str(batch_id)},
        {sql_str(message)}, false)""")


class PipelineRun:
    """Context manager: writes RUNNING, then SUCCESS/FAILED (+failure_class, error) to
    de45_pipeline_runs. Re-raises, so a failed task stops the Workflow chain."""

    def __init__(self, spark, run_id: str, task: str, job_run_id: str | None = None):
        self.spark, self.run_id, self.task, self.job_run_id = spark, run_id, task, job_run_id
        self.rows_in = self.rows_pass = self.rows_quarantined = 0
        self.details: dict = {}
        self.started = None

    def _merge(self, status, failure_class=None, error=None, finished=False):
        dur = (datetime.now(timezone.utc) - self.started).total_seconds() if finished else None
        self.spark.sql(f"""
        MERGE INTO {fq('de45_pipeline_runs')} t USING (SELECT
          {sql_str(self.run_id)} run_id, {sql_str(self.job_run_id)} job_run_id, {sql_str(self.task)} task,
          {sql_str(status)} status, {sql_str(failure_class)} failure_class,
          CAST({self.rows_in} AS BIGINT) rows_in, CAST({self.rows_pass} AS BIGINT) rows_pass,
          CAST({self.rows_quarantined} AS BIGINT) rows_quarantined,
          TIMESTAMP'{self.started.strftime('%Y-%m-%d %H:%M:%S.%f')}' started_at,
          {"current_timestamp()" if finished else "CAST(NULL AS TIMESTAMP)"} finished_at,
          CAST({dur if dur is not None else 'NULL'} AS DOUBLE) duration_s,
          {sql_str((error or '')[:4000] or None)} error_msg,
          {sql_str(json.dumps(self.details, default=str)[:4000])} details) s
        ON t.run_id = s.run_id AND t.task = s.task
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *""")

    def set_counts(self, rows_in=0, rows_pass=0, rows_quarantined=0, **details):
        self.rows_in, self.rows_pass, self.rows_quarantined = int(rows_in), int(rows_pass), int(rows_quarantined)
        self.details.update(details)

    def __enter__(self):
        self.started = datetime.now(timezone.utc)
        self._merge("RUNNING")
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc is None:
            self._merge("SUCCESS", finished=True)
            return False
        fc = classify_exception(exc)
        err = f"{type(exc).__name__}: {exc}"
        self.details["traceback_tail"] = "".join(traceback.format_exception(exc_type, exc, tb))[-1200:]
        self._merge("FAILED", failure_class=fc, error=err, finished=True)
        try:
            raise_alert(self.spark, self.run_id, "CRITICAL", "TASK_FAILED", f"{self.task} failed: {err}"[:1000],
                        failure_class=fc)
        except Exception:  # noqa: BLE001  (never mask the original error)
            pass
        return False


def maybe_force_fail(task: str, force_fail_task: str | None):
    """Test hook for the 'failed task stops the chain' proof (T9)."""
    if force_fail_task and force_fail_task.strip() == task:
        raise DependencyError(f"FORCED FAILURE in {task} (chain-stop test)")
