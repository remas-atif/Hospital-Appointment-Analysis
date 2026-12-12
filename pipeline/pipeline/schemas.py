"""
Pandera validation schemas (data contracts) for the two event channels.

* HARD checks are enforced by Pandera.  Rows that fail are moved to
  ``ops.quarantine`` with the list of failed checks and never reach the
  core tables or the dashboard.
* SOFT checks (``SOFT_CHECKS``) describe suspicious but possible values.  They
  are counted and logged in ``ops.dq_results`` as warnings; the rows are kept.
"""

from __future__ import annotations

import pandas as pd
import pandera.pandas as pa
from pandera.pandas import Check, Column, DataFrameSchema

TS_UTC = "datetime64[us, UTC]"
DATE = "datetime64[us]"
TIME_RE = r"^\d{2}:\d{2}:\d{2}$"
STATUSES = ["scheduled", "attended", "no_show", "cancelled", "unknown"]
EVENT_TYPES = ["appointment_booked", "appointment_outcome"]


def _ok_when(condition: pd.Series) -> pd.Series:
    return condition.fillna(False).astype(bool)


# --------------------------------------------------------------------------- #
# Clinic channel
# --------------------------------------------------------------------------- #
clinic_schema = DataFrameSchema(
    name="clinic_event",
    columns={
        "event_id": Column(str, Check.str_matches(r"^clinic-\d{7}-(booked|outcome)$"), unique=True),
        "event_type": Column(str, Check.isin(EVENT_TYPES)),
        "event_time": Column(TS_UTC),
        "source_appointment_id": Column(str, Check.str_matches(r"^\d{7}$")),
        "source_patient_id": Column(str, Check.str_matches(r"^\d{5}$")),
        "source_slot_id": Column(str, Check.str_matches(r"^\d{7}$")),
        "scheduled_at": Column(DATE),
        "appointment_date": Column(DATE),
        "appointment_time": Column(str, Check.str_matches(TIME_RE)),
        "scheduling_interval": Column("Int64", Check.ge(0)),
        "lead_days": Column("Int64", Check.ge(0)),
        "status": Column(str, Check.isin(STATUSES)),
        "sex": Column(str, Check.isin(["F", "M"])),
        "birth_date": Column(DATE),
        "age": Column("Int64", Check.in_range(0, 110)),
        "insurance": Column(str, nullable=True),
        "is_available": Column("boolean", nullable=True),
        "check_in_time": Column(str, Check.str_matches(TIME_RE), nullable=True),
        "start_time": Column(str, Check.str_matches(TIME_RE), nullable=True),
        "end_time": Column(str, Check.str_matches(TIME_RE), nullable=True),
        "duration_min": Column(float, Check.in_range(0, 240), nullable=True),
        "wait_min": Column(float, Check.ge(0), nullable=True),
    },
    checks=[
        Check(lambda df: _ok_when(df["status"] != "attended") | df["check_in_time"].notna(),
              name="attended_must_have_check_in", element_wise=False),
        Check(lambda df: _ok_when(df["status"] == "attended") | df["check_in_time"].isna(),
              name="only_attended_has_visit_times", element_wise=False),
        Check(lambda df: df["lead_days"] == df["scheduling_interval"],
              name="lead_days_matches_scheduling_interval"),
        Check(lambda df: df["birth_date"] <= df["appointment_date"], name="born_before_appointment"),
        Check(lambda df: ((df["appointment_date"] - df["birth_date"]).dt.days // 365.25 - df["age"]).abs() <= 1,
              name="age_consistent_with_birth_date"),
    ],
    strict=True,
    coerce=False,
)

# --------------------------------------------------------------------------- #
# Kaggle channel
# --------------------------------------------------------------------------- #
_flag = Column("Int64", Check.isin([0, 1]))

kaggle_schema = DataFrameSchema(
    name="kaggle_event",
    columns={
        "event_id": Column(str, Check.str_matches(r"^kaggle-\d+-(booked|outcome)$"), unique=True),
        "event_type": Column(str, Check.isin(EVENT_TYPES)),
        "event_time": Column(TS_UTC),
        "source_appointment_id": Column(str, Check.str_matches(r"^\d+$")),
        "source_patient_id": Column(str, Check.str_matches(r"^\d+$")),
        "scheduled_at": Column(TS_UTC),
        "appointment_date": Column(DATE),
        "lead_days": Column("Int64", Check.ge(0)),
        "status": Column(str, Check.isin(STATUSES)),
        "sex": Column(str, Check.isin(["F", "M"])),
        "age": Column("Int64", Check.in_range(0, 110)),
        "scholarship": _flag,
        "hypertension": _flag,
        "diabetes": _flag,
        "alcoholism": _flag,
        "sms_received": _flag,
        "handicap_level": Column("Int64", Check.in_range(0, 4)),
        "neighbourhood": Column(str, Check.str_length(min_value=1)),
    },
    checks=[
        Check(lambda df: (df["event_type"] == "appointment_booked") | (df["status"] != "scheduled"),
              name="outcome_event_has_final_status"),
    ],
    strict=True,
    coerce=False,
)

# --------------------------------------------------------------------------- #
# Soft checks: name -> (column, function returning a boolean "suspicious" mask)
# --------------------------------------------------------------------------- #
SOFT_CHECKS = {
    "clinic": {
        "waiting_time_over_3_hours": ("wait_min", lambda df: df["wait_min"] > 180),
        "status_unknown": ("status", lambda df: df["status"] == "unknown"),
        "insurance_missing": ("insurance", lambda df: df["insurance"].isna()),
    },
    "kaggle": {
        "age_over_100": ("age", lambda df: df["age"].between(101, 110)),
        "handicap_not_binary": ("handicap_level", lambda df: df["handicap_level"] > 1),
        "appointment_time_not_recorded": ("appointment_date", lambda df: df["_time_missing"]),
        "appointment_on_weekend": ("appointment_date", lambda df: df["appointment_date"].dt.dayofweek >= 5),
    },
}

SCHEMAS = {"clinic": clinic_schema, "kaggle": kaggle_schema}
