"""Job, task, lineage and data-quality tracking stored in the ``ops`` schema.

Prefect already tracks flow/task runs in its own UI; these tables keep the same
information next to the data so it can be queried with SQL and shown on the
dashboard (dataset- and column-level lineage is not available in Prefect OSS).
"""

from __future__ import annotations

import json
import uuid
from contextlib import contextmanager
from typing import Iterator

from .db import connect


def start_run(flow_name: str) -> uuid.UUID:
    run_id = uuid.uuid4()
    with connect() as conn:
        conn.execute("INSERT INTO ops.pipeline_runs (run_id, flow_name) VALUES (%s, %s)", (run_id, flow_name))
    return run_id


def finish_run(run_id: uuid.UUID, status: str, details: dict | None = None) -> None:
    with connect() as conn:
        conn.execute(
            "UPDATE ops.pipeline_runs SET finished_at = now(), status = %s, details = %s WHERE run_id = %s",
            (status, json.dumps(details or {}, default=str), run_id))


class TaskRecorder:
    def __init__(self) -> None:
        self.rows_in = 0
        self.rows_out = 0


@contextmanager
def track_task(run_id: uuid.UUID, task_name: str) -> Iterator[TaskRecorder]:
    rec = TaskRecorder()
    with connect() as conn:
        task_run_id = conn.execute(
            "INSERT INTO ops.task_runs (run_id, task_name) VALUES (%s, %s) RETURNING task_run_id",
            (run_id, task_name)).fetchone()[0]
    try:
        yield rec
    except Exception as exc:
        with connect() as conn:
            conn.execute(
                "UPDATE ops.task_runs SET finished_at = now(), status = 'failed', rows_in = %s, "
                "rows_out = %s, error = %s WHERE task_run_id = %s",
                (rec.rows_in, rec.rows_out, f"{type(exc).__name__}: {exc}"[:2000], task_run_id))
        raise
    with connect() as conn:
        conn.execute(
            "UPDATE ops.task_runs SET finished_at = now(), status = 'success', rows_in = %s, rows_out = %s "
            "WHERE task_run_id = %s", (rec.rows_in, rec.rows_out, task_run_id))


def record_lineage(conn, run_id, task_name: str, input_dataset: str, output_dataset: str,
                   column_mapping: dict[str, str], transformation: str, rows_written: int) -> None:
    conn.execute(
        "INSERT INTO ops.lineage (run_id, task_name, input_dataset, output_dataset, column_mapping, "
        "transformation, rows_written) VALUES (%s, %s, %s, %s, %s, %s, %s)",
        (run_id, task_name, input_dataset, output_dataset, json.dumps(column_mapping), transformation,
         rows_written))


def record_dq(conn, run_id, channel: str, check_name: str, column: str | None, severity: str,
              failed_rows: int, checked_rows: int, sample: list | None = None) -> None:
    conn.execute(
        "INSERT INTO ops.dq_results (run_id, channel, check_name, column_name, severity, failed_rows, "
        "checked_rows, sample) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
        (run_id, channel, check_name, column, severity, failed_rows, checked_rows,
         json.dumps(sample or [], default=str)))
