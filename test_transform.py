"""Unit tests for flattening, cleaning and Pandera validation (no database needed).

Run:  pip install pytest pandas pandera  &&  pytest -q tests/
"""

import copy
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "pipeline"))

from pipeline.transform import flatten, prepare_clinic, prepare_kaggle, validate  # noqa: E402

KAGGLE_OK = {
    "event_id": "kaggle-5642903-outcome", "event_type": "appointment_outcome",
    "event_time": "2016-04-29T23:59:59Z", "source": "kaggle",
    "appointment": {"appointment_id": "5642903", "scheduled_day": "2016-04-29T18:38:08Z",
                    "appointment_day": "2016-04-29T00:00:00Z", "sms_received": "0"},
    "patient": {"patient_id": "29872499824296", "gender": "F", "age": "62", "scholarship": "0",
                "conditions": {"hipertension": "1", "diabetes": "0", "alcoholism": "0", "handcap": "0"}},
    "location": {"neighbourhood": "JARDIM DA PENHA"},
    "outcome": {"no_show": "No"},
}

CLINIC_OK = {
    "event_id": "clinic-0000021-outcome", "event_type": "appointment_outcome",
    "event_time": "2015-01-01T13:45:00Z", "source": "clinic",
    "appointment": {
        "appointment_id": "0000021", "scheduling_date": "2014-12-17", "scheduling_interval": "15",
        "slot": {"slot_id": "0000024", "appointment_date": "2015-01-01", "appointment_time": "13:45:00",
                 "is_available": "False"},
        "patient": {"patient_id": "06472", "sex": "Male", "dob": "1937-06-01", "insurance": "CurativeWhale",
                    "age": "77", "age_group": "75-79"},
        "status": "attended",
        "visit": {"check_in_time": "13:36:45", "start_time": "13:37:57", "end_time": "13:43:09",
                  "appointment_duration": "5.2", "waiting_time": "1.2"},
    },
}


def _kaggle(**patch):
    ev = copy.deepcopy(KAGGLE_OK)
    for path, value in patch.items():
        node = ev
        keys = path.split("__")
        for k in keys[:-1]:
            node = node[k]
        node[keys[-1]] = value
    return ev


def run(channel, events):
    prep = prepare_kaggle if channel == "kaggle" else prepare_clinic
    return validate(channel, prep(flatten(events)))


def test_flatten_nested_json():
    flat = flatten([KAGGLE_OK])
    assert "patient.conditions.hipertension" in flat.columns
    assert "location.neighbourhood" in flat.columns


def test_valid_rows_pass():
    valid, reasons, _ = run("kaggle", [KAGGLE_OK])
    assert len(valid) == 1 and reasons == {}
    valid, reasons, _ = run("clinic", [CLINIC_OK])
    assert len(valid) == 1 and reasons == {}


def test_kaggle_inverted_no_show_semantics():
    df = prepare_kaggle(flatten([_kaggle(outcome__no_show="Yes"), KAGGLE_OK]))
    assert df["status"].tolist() == ["no_show", "attended"]


def test_negative_age_is_quarantined():
    bad = _kaggle(event_id="kaggle-1-outcome", patient__age="-1")
    valid, reasons, _ = run("kaggle", [KAGGLE_OK, bad])
    assert len(valid) == 1
    assert any("age" in r for r in reasons["kaggle-1-outcome"])


def test_scientific_notation_patient_id_is_quarantined():
    bad = _kaggle(event_id="kaggle-2-outcome", patient__patient_id="14172416655E-5")
    valid, reasons, _ = run("kaggle", [KAGGLE_OK, bad])
    assert "kaggle-2-outcome" in reasons and len(valid) == 1


def test_appointment_before_booking_is_quarantined():
    bad = _kaggle(event_id="kaggle-3-outcome", appointment__appointment_day="2016-04-28T00:00:00Z")
    valid, reasons, _ = run("kaggle", [KAGGLE_OK, bad])
    assert any("lead_days" in r for r in reasons["kaggle-3-outcome"])


def test_clinic_attended_without_check_in_is_quarantined():
    bad = copy.deepcopy(CLINIC_OK)
    bad["event_id"] = "clinic-0000022-outcome"
    bad["appointment"]["visit"]["check_in_time"] = None
    valid, reasons, _ = run("clinic", [CLINIC_OK, bad])
    assert any("attended_must_have_check_in" in r for r in reasons["clinic-0000022-outcome"])


def test_clinic_codes_are_harmonised():
    ev = copy.deepcopy(CLINIC_OK)
    ev["appointment"]["status"] = "did not attend"
    ev["appointment"]["visit"] = None
    df = prepare_clinic(flatten([ev]))
    assert df.loc[0, "status"] == "no_show" and df.loc[0, "sex"] == "M"
