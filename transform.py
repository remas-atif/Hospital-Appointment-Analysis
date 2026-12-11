"""
Stage 3 - Transformation, Validation & Historical State Update
==============================================================
For every channel, unprocessed rows of ``raw.events`` are:

1. **Flattened**   nested JSON -> flat columns with ``pandas.json_normalize``
2. **Cleaned**     types cast, codes harmonised (Female -> F, "did not attend" ->
                   no_show, Kaggle's inverted "No-show = Yes" -> no_show ...),
                   derived columns computed (lead_days)
3. **Validated**   with Pandera (schemas.py).  Failing rows -> ops.quarantine,
                   soft-check counts -> ops.dq_results
4. **Merged**      COPY into a temp staging table, then the SQL upserts in
                   sql/1x_upsert_*.sql update dimensions (FK normalisation) and the
                   appointment fact *idempotently* (newest event wins)
5. **Aggregated**  mart.daily_kpis is refreshed only for the affected date range
                   (rolling 7-day window, sql/21_refresh_daily_kpis.sql)

Steps 3-5 of one chunk run in a single database transaction, so a failure
leaves no partial state and the chunk is simply re-processed on the next run.
"""

from __future__ import annotations

import json
import logging
import uuid

import pandas as pd
import pandera.pandas as pa

from .config import settings
from .db import connect, copy_to_temp_table, run_sql_file
from .schemas import SCHEMAS, SOFT_CHECKS
from .tracking import record_dq, record_lineage

log = logging.getLogger(__name__)

SOURCE_IDS = {"clinic": 1, "kaggle": 2}


class DataQualityError(RuntimeError):
    """Raised when the share of invalid rows exceeds MAX_INVALID_RATIO."""


# --------------------------------------------------------------------------- #
# 1 + 2: flatten and clean
# --------------------------------------------------------------------------- #
def _int(s: pd.Series) -> pd.Series:
    return pd.to_numeric(s, errors="coerce").astype("Int64")


def _date(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s, errors="coerce", format="%Y-%m-%d").astype("datetime64[us]")


def _ts(s: pd.Series) -> pd.Series:
    return pd.to_datetime(s, errors="coerce", utc=True, format="ISO8601").astype("datetime64[us, UTC]")


def _text(s: pd.Series) -> pd.Series:
    return s.astype("str").where(s.notna(), None).astype("str")


def flatten(payloads: list[dict]) -> pd.DataFrame:
    flat = pd.json_normalize(payloads, sep=".")
    return flat


def prepare_clinic(flat: pd.DataFrame) -> pd.DataFrame:
    col = lambda name: flat[name] if name in flat.columns else pd.Series([None] * len(flat), index=flat.index)
    sex_map = {"Female": "F", "Male": "M"}
    status_map = {"attended": "attended", "did not attend": "no_show", "cancelled": "cancelled",
                  "unknown": "unknown", "scheduled": "scheduled"}
    df = pd.DataFrame({
        "event_id": _text(col("event_id")),
        "event_type": _text(col("event_type")),
        "event_time": _ts(col("event_time")),
        "source_appointment_id": _text(col("appointment.appointment_id")),
        "source_patient_id": _text(col("appointment.patient.patient_id")),
        "source_slot_id": _text(col("appointment.slot.slot_id")),
        "scheduled_at": _date(col("appointment.scheduling_date")),
        "appointment_date": _date(col("appointment.slot.appointment_date")),
        "appointment_time": _text(col("appointment.slot.appointment_time")),
        "scheduling_interval": _int(col("appointment.scheduling_interval")),
        "status": _text(col("appointment.status").map(status_map)),
        "sex": _text(col("appointment.patient.sex").map(sex_map)),
        "birth_date": _date(col("appointment.patient.dob")),
        "age": _int(col("appointment.patient.age")),
        "insurance": _text(col("appointment.patient.insurance").str.strip()),
        "is_available": col("appointment.slot.is_available").map({"True": True, "False": False}).astype("boolean"),
        "check_in_time": _text(col("appointment.visit.check_in_time")),
        "start_time": _text(col("appointment.visit.start_time")),
        "end_time": _text(col("appointment.visit.end_time")),
        "duration_min": pd.to_numeric(col("appointment.visit.appointment_duration"), errors="coerce").astype(float),
        "wait_min": pd.to_numeric(col("appointment.visit.waiting_time"), errors="coerce").astype(float),
    })
    df["lead_days"] = (df["appointment_date"] - df["scheduled_at"]).dt.days.astype("Int64")
    return df


def prepare_kaggle(flat: pd.DataFrame) -> pd.DataFrame:
    col = lambda name: flat[name] if name in flat.columns else pd.Series([None] * len(flat), index=flat.index)
    appt_day_raw = col("appointment.appointment_day").astype("str")
    outcome = col("outcome.no_show")
    # Kaggle semantics are inverted: "No-show = Yes" means the patient did NOT come.
    status = pd.Series("scheduled", index=flat.index, dtype="str")
    status[outcome == "Yes"] = "no_show"
    status[outcome == "No"] = "attended"
    status[(col("event_type") == "appointment_outcome") & outcome.isna()] = None
    scheduled_at = _ts(col("appointment.scheduled_day"))
    appointment_date = pd.to_datetime(appt_day_raw.str[:10], errors="coerce", format="%Y-%m-%d").astype("datetime64[us]")
    df = pd.DataFrame({
        "event_id": _text(col("event_id")),
        "event_type": _text(col("event_type")),
        "event_time": _ts(col("event_time")),
        "source_appointment_id": _text(col("appointment.appointment_id")),
        "source_patient_id": _text(col("patient.patient_id")),
        "scheduled_at": scheduled_at,
        "appointment_date": appointment_date,
        "status": status,
        "sex": _text(col("patient.gender").str.upper().str.strip()),
        "age": _int(col("patient.age")),
        "scholarship": _int(col("patient.scholarship")),
        "hypertension": _int(col("patient.conditions.hipertension")),
        "diabetes": _int(col("patient.conditions.diabetes")),
        "alcoholism": _int(col("patient.conditions.alcoholism")),
        "sms_received": _int(col("appointment.sms_received")),
        "handicap_level": _int(col("patient.conditions.handcap")),
        "neighbourhood": _text(col("location.neighbourhood").str.strip().str.upper()),
    })
    # Lead time in whole days between the booking date and the appointment date
    df["lead_days"] = (df["appointment_date"] - df["scheduled_at"].dt.tz_localize(None).dt.normalize()).dt.days.astype("Int64")
    # Helper used by a soft check only (dropped before validation)
    df["_time_missing"] = appt_day_raw.str.endswith("T00:00:00Z")
    return df


PREPARERS = {"clinic": prepare_clinic, "kaggle": prepare_kaggle}

LINEAGE = {
    "clinic": {
        "core.appointments": {
            "appointment_id": "'C-' || appointment.appointment_id",
            "scheduled_at": "appointment.scheduling_date",
            "appointment_date": "appointment.slot.appointment_date",
            "appointment_time": "appointment.slot.appointment_time",
            "lead_days": "appointment_date - scheduling_date",
            "status": "map(appointment.status: 'did not attend' -> 'no_show')",
            "wait_min": "appointment.visit.waiting_time",
            "duration_min": "appointment.visit.appointment_duration",
            "age_at_appointment": "appointment.patient.age",
        },
        "core.patients": {
            "patient_id": "'C-' || appointment.patient.patient_id",
            "sex": "map(appointment.patient.sex: Female->F, Male->M)",
            "birth_date": "appointment.patient.dob",
            "insurer_id": "lookup(core.insurers, appointment.patient.insurance)",
            "(dropped)": "appointment.patient.name  -- PII removed at ingestion",
        },
        "core.slots": {
            "slot_id": "'C-' || appointment.slot.slot_id",
            "slot_date": "appointment.slot.appointment_date",
            "slot_time": "appointment.slot.appointment_time",
            "is_available": "appointment.slot.is_available",
        },
    },
    "kaggle": {
        "core.appointments": {
            "appointment_id": "'K-' || appointment.appointment_id",
            "scheduled_at": "appointment.scheduled_day",
            "appointment_date": "date(appointment.appointment_day)",
            "lead_days": "date(appointment_day) - date(scheduled_day)",
            "status": "outcome.no_show: Yes->'no_show', No->'attended', none->'scheduled'",
            "sms_received": "appointment.sms_received",
            "age_at_appointment": "patient.age",
            "neighbourhood_id": "lookup(core.neighbourhoods, location.neighbourhood)",
        },
        "core.patients": {
            "patient_id": "'K-' || patient.patient_id",
            "sex": "patient.gender",
            "hypertension": "patient.conditions.hipertension",
            "handicap_level": "patient.conditions.handcap",
        },
    },
}


# --------------------------------------------------------------------------- #
# 3: validate
# --------------------------------------------------------------------------- #
def validate(channel: str, df: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, list[str]], pd.DataFrame]:
    """Returns (valid_rows, {event_id: [failed checks]}, failure_cases)."""
    schema = SCHEMAS[channel]
    data = df.drop(columns=[c for c in df.columns if c.startswith("_")])
    try:
        return schema.validate(data, lazy=True), {}, pd.DataFrame()
    except pa.errors.SchemaErrors as err:
        fc = err.failure_cases
        row_level = fc[fc["index"].notna()]
        if len(row_level) < len(fc):
            # A structural problem (missing column, wrong dtype ...) cannot be
            # quarantined row by row: fail loudly.
            raise
        reasons: dict[str, list[str]] = {}
        for idx, grp in row_level.groupby("index"):
            event_id = data.at[int(idx), "event_id"]
            reasons[event_id] = sorted({f"{c or 'dataframe'}: {chk}" for c, chk in zip(grp["column"], grp["check"])})
        bad_idx = row_level["index"].astype(int).unique()
        valid = data.drop(index=bad_idx)
        schema.validate(valid, lazy=True)          # the remaining rows must now pass
        return valid, reasons, row_level


# --------------------------------------------------------------------------- #
# 4 + 5: merge one chunk
# --------------------------------------------------------------------------- #
def _to_copy_frame(df: pd.DataFrame) -> pd.DataFrame:
    out = df.copy()
    for c in out.columns:
        if str(out[c].dtype).startswith("datetime64[us, UTC]"):
            out[c] = out[c].dt.strftime("%Y-%m-%dT%H:%M:%SZ")
        elif str(out[c].dtype).startswith("datetime64"):
            out[c] = out[c].dt.strftime("%Y-%m-%d")
    return out


def transform_chunk(channel: str, run_id: uuid.UUID) -> dict | None:
    with connect() as conn:
        # transaction-level lock: released automatically at commit/rollback
        conn.execute("SELECT pg_advisory_xact_lock(hashtext(%s))", (f"transform:{channel}",))
        rows = conn.execute(
            "SELECT event_id, payload FROM raw.events WHERE channel = %s AND processed_at IS NULL "
            "ORDER BY stream_offset LIMIT %s", (channel, settings.transform_chunk)).fetchall()
        if not rows:
            return None
        payloads = [r[1] for r in rows]
        df = PREPARERS[channel](flatten(payloads))
        valid, reasons, failures = validate(channel, df)

        # soft checks -> warnings
        for name, (column, fn) in SOFT_CHECKS[channel].items():
            mask = fn(df).fillna(False).astype(bool)
            if mask.any():
                record_dq(conn, run_id, channel, name, column, "warning", int(mask.sum()), len(df),
                          df.loc[mask, "event_id"].head(5).tolist())
        # hard checks -> errors (grouped by check)
        if len(failures):
            for (column, check), grp in failures.groupby(["column", "check"], dropna=False):
                ids = [df.at[int(i), "event_id"] for i in grp["index"].unique()[:5]]
                record_dq(conn, run_id, channel, str(check), None if pd.isna(column) else str(column), "error",
                          int(grp["index"].nunique()), len(df), ids)
            with conn.cursor() as cur:
                cur.executemany(
                    "INSERT INTO ops.quarantine (event_id, channel, run_id, reasons) VALUES (%s, %s, %s, %s) "
                    "ON CONFLICT (event_id) DO UPDATE SET reasons = EXCLUDED.reasons, run_id = EXCLUDED.run_id",
                    [(eid, channel, run_id, json.dumps(r)) for eid, r in reasons.items()])

        stg = f"stg_{channel}"
        copy_to_temp_table(conn, stg, _to_copy_frame(valid))
        run_sql_file(conn, f"{10 + list(SOURCE_IDS).index(channel)}_upsert_{channel}.sql")

        # incremental rolling-window aggregate for the affected days only
        if len(valid):
            run_sql_file(conn, "21_refresh_daily_kpis.sql", {
                "source_id": SOURCE_IDS[channel],
                "from_day": valid["appointment_date"].min().date(),
                "to_day": valid["appointment_date"].max().date(),
            })

        conn.execute("UPDATE raw.events SET processed_at = now() WHERE event_id = ANY(%s)",
                     ([r[0] for r in rows],))
        for output, mapping in LINEAGE[channel].items():
            record_lineage(conn, run_id, f"transform_{channel}", f"raw.events[channel={channel}]", output,
                           mapping, "json_normalize -> clean -> pandera -> upsert", len(valid))
        record_lineage(conn, run_id, f"transform_{channel}", "core.appointments", "mart.daily_kpis",
                       {"no_show_rate": "no_show / (attended + no_show)",
                        "rolling_7d_no_show_rate": "7-day RANGE window over daily counts"},
                       "incremental window aggregation", len(valid))

    result = {"channel": channel, "read": len(rows), "valid": len(valid), "quarantined": len(reasons)}
    log.info("transformed %s", result)
    return result


def transform_channel(channel: str, run_id: uuid.UUID) -> dict:
    totals = {"channel": channel, "read": 0, "valid": 0, "quarantined": 0, "chunks": 0}
    while (res := transform_chunk(channel, run_id)) is not None:
        for k in ("read", "valid", "quarantined"):
            totals[k] += res[k]
        totals["chunks"] += 1
    if totals["read"] and totals["quarantined"] / totals["read"] > settings.max_invalid_ratio:
        raise DataQualityError(
            f"{channel}: {totals['quarantined']}/{totals['read']} rows invalid "
            f"(> MAX_INVALID_RATIO={settings.max_invalid_ratio}); see ops.quarantine")
    return totals


# --------------------------------------------------------------------------- #
# Cross-batch quality checks that need the whole history (run in SQL)
# --------------------------------------------------------------------------- #
HISTORY_CHECKS = {
    "clinic": {
        "slot_double_booked": ("slot_id", """
            SELECT slot_id FROM core.appointments
            WHERE source_id = 1 AND status IN ('attended', 'no_show', 'unknown')
            GROUP BY slot_id HAVING COUNT(*) > 1"""),
    },
    "kaggle": {
        "possible_duplicate_booking": ("appointment_id", """
            SELECT MIN(a.appointment_id) FROM core.appointments a
            WHERE a.source_id = 2
            GROUP BY a.patient_id, a.scheduled_at, a.appointment_date
            HAVING COUNT(*) > 1"""),
    },
}


def history_checks(channel: str, run_id: uuid.UUID) -> dict:
    out = {}
    with connect() as conn:
        total = conn.execute("SELECT COUNT(*) FROM core.appointments WHERE source_id = %s",
                             (SOURCE_IDS[channel],)).fetchone()[0]
        for name, (column, sql) in HISTORY_CHECKS[channel].items():
            ids = [r[0] for r in conn.execute(sql).fetchall()]
            out[name] = len(ids)
            if ids:
                record_dq(conn, run_id, channel, name, column, "warning", len(ids), total, ids[:5])
    return out
