"""
Orchestration (Prefect 3)
=========================
DAG of one run (every 15 minutes by default, SCHEDULE_CRON):

    ensure_schema
         |
    ingest[clinic] ---> transform[clinic] ---> quality_checks[clinic]
    ingest[kaggle] ---> transform[kaggle] ---> quality_checks[kaggle]

* Task dependencies: a transform only starts after its ingest succeeded.
* Retries with back-off on network-facing tasks (TASK_RETRIES / RETRY_DELAYS).
* Every run is tracked twice: in the Prefect UI (http://localhost:4200) and in
  the ops.* tables (job, task, dataset/column lineage, data quality).

Usage
-----
    python -m pipeline.flow serve   # long-running, scheduled (used in Docker)
    python -m pipeline.flow once    # run one pipeline cycle now (demo / debugging)
"""

from __future__ import annotations

import logging
import sys
import uuid

from prefect import flow, task
from prefect.logging import get_run_logger

from . import tracking
from .config import settings
from .db import connect, run_sql_file
from .ingest import ingest_channel
from .transform import history_checks, transform_channel

logging.basicConfig(level=logging.INFO, format="%(asctime)s [pipeline] %(levelname)s %(message)s")


@task(name="ensure_schema", retries=settings.task_retries, retry_delay_seconds=list(settings.retry_delays))
def ensure_schema() -> None:
    with connect() as conn:
        run_sql_file(conn, "00_schema.sql")
        run_sql_file(conn, "20_marts.sql")


@task(name="ingest", retries=settings.task_retries, retry_delay_seconds=list(settings.retry_delays),
      task_run_name="ingest[{channel}]")
def ingest(channel: str, run_id: uuid.UUID) -> dict:
    with tracking.track_task(run_id, f"ingest_{channel}") as rec:
        res = ingest_channel(channel, run_id)
        rec.rows_in, rec.rows_out = res["received"], res["inserted"]
    with connect() as conn:
        tracking.record_lineage(conn, run_id, f"ingest_{channel}", f"ws://producer/{channel}", "raw.events",
                                {"payload": "event (nested JSON, patient.name removed)",
                                 "stream_offset": "message.offset"},
                                "websocket pull + idempotent insert", res["inserted"])
    return res


# No automatic retry: each chunk is atomic, and retrying after a DataQualityError
# would hide the alert (the bad rows are already quarantined).
@task(name="transform", retries=0, task_run_name="transform[{channel}]")
def transform(channel: str, run_id: uuid.UUID, ingest_result: dict) -> dict:
    with tracking.track_task(run_id, f"transform_{channel}") as rec:
        res = transform_channel(channel, run_id)
        rec.rows_in, rec.rows_out = res["read"], res["valid"]
    return res


@task(name="quality_checks", task_run_name="quality_checks[{channel}]")
def quality_checks(channel: str, run_id: uuid.UUID, transform_result: dict) -> dict:
    with tracking.track_task(run_id, f"quality_checks_{channel}"):
        return history_checks(channel, run_id)


@flow(name="hospital-appointments-pipeline", log_prints=True)
def hospital_pipeline() -> dict:
    logger = get_run_logger()
    ensure_schema()
    run_id = tracking.start_run("hospital-appointments-pipeline")
    summary: dict = {}
    status = "success"
    try:
        for channel in settings.channels:
            ing = ingest.submit(channel, run_id)
            trf = transform.submit(channel, run_id, ing)          # depends on ingest
            dq = quality_checks.submit(channel, run_id, trf)      # depends on transform
            summary[channel] = {"ingest": ing, "transform": trf, "quality": dq}
        summary = {c: {k: f.result() for k, f in parts.items()} for c, parts in summary.items()}
        logger.info("run summary: %s", summary)
        return summary
    except Exception as exc:
        status = "failed"
        summary = {"error": f"{type(exc).__name__}: {exc}"}
        raise
    finally:
        tracking.finish_run(run_id, status, summary)


if __name__ == "__main__":
    mode = sys.argv[1] if len(sys.argv) > 1 else "once"
    if mode == "serve":
        hospital_pipeline.serve(name="every-15-minutes", cron=settings.schedule_cron)
    else:
        hospital_pipeline()
