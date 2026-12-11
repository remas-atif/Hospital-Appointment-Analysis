"""
Stage 1 - Data Generation & Source Containerization
====================================================
WebSocket producer that replays two static appointment datasets as a
real-time event stream.

Data generation mechanics
-------------------------
* Every appointment in the source CSVs becomes up to TWO events:
    1. ``appointment_booked``   - emitted at the time the booking was made
                                  (status = "scheduled").
    2. ``appointment_outcome``  - emitted at the time of the visit, carrying the
                                  final status (attended / no-show / cancelled ...).
* Events of each channel are sorted by event_time, so the stream replays the
  history of the clinic in chronological order and every event has a stable,
  deterministic ``offset`` (its position in the stream).
* A replay clock makes data "appear" over time: when the producer starts,
  INITIAL_BACKLOG events are available, and EMIT_RATE_PER_SEC new events become
  available every second.  The clock start time is persisted in STATE_DIR so a
  container restart does not rewind the stream.

Protocol (pull with resume)
---------------------------
    ws://<host>:8765/<channel>?from=<offset>&limit=<n>

The server sends every available event with offset >= ``from`` (at most
``limit`` events, capped at MAX_BATCH) as JSON messages:

    {"type": "event", "channel": "...", "offset": 42, "event": {...nested JSON...}}

and finishes with

    {"type": "end", "channel": "...", "next_offset": 1042, "available": 5000, "total": 220000}

Fair-use / rate limits (configurable through environment variables)
-------------------------------------------------------------------
* MAX_BATCH            - maximum events per request (larger requests are rejected
                         with an ``error`` message and close code 1008).
* SEND_RATE_PER_SEC    - throttle on messages per second per connection.
* MAX_CONNECTIONS      - maximum concurrent connections.
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import os
import time
from http import HTTPStatus
from pathlib import Path
from urllib.parse import parse_qs, urlparse

import pandas as pd
from websockets.asyncio.server import ServerConnection, serve
from websockets.http11 import Request, Response

logging.basicConfig(level=logging.INFO, format="%(asctime)s [producer] %(levelname)s %(message)s")
log = logging.getLogger("producer")

DATA_DIR = Path(os.getenv("DATA_DIR", "/data"))
STATE_DIR = Path(os.getenv("STATE_DIR", "/state"))
HOST = os.getenv("PRODUCER_HOST", "0.0.0.0")
PORT = int(os.getenv("PRODUCER_PORT", "8765"))
INITIAL_BACKLOG = int(os.getenv("INITIAL_BACKLOG", "2000"))
EMIT_RATE_PER_SEC = float(os.getenv("EMIT_RATE_PER_SEC", "2"))
MAX_BATCH = int(os.getenv("MAX_BATCH", "5000"))
SEND_RATE_PER_SEC = float(os.getenv("SEND_RATE_PER_SEC", "2000"))
MAX_CONNECTIONS = int(os.getenv("MAX_CONNECTIONS", "10"))


def _clean(value):
    """Convert pandas missing values to JSON null and keep everything else as text,
    exactly like the raw CSV (type casting is the job of the ETL stage)."""
    if value is None or (isinstance(value, float) and math.isnan(value)):
        return None
    return value


# --------------------------------------------------------------------------- #
# Channel 1: synthetic outpatient clinic (appointments + slots + patients)
# --------------------------------------------------------------------------- #
def build_clinic_events(folder: Path) -> list[dict]:
    appts = pd.read_csv(folder / "appointments.csv", dtype=str, keep_default_na=False, na_values=[""])
    slots = pd.read_csv(folder / "slots.csv", dtype=str, keep_default_na=False, na_values=[""])
    patients = pd.read_csv(folder / "patients.csv", dtype=str, keep_default_na=False, na_values=[""])

    df = appts.merge(
        slots.rename(columns={"appointment_date": "slot_date", "appointment_time": "slot_time"}),
        on="slot_id", how="left",
    ).merge(
        patients.rename(columns={"sex": "patient_sex"}), on="patient_id", how="left",
    )

    events: list[dict] = []
    for r in df.to_dict("records"):
        r = {k: _clean(v) for k, v in r.items()}
        snapshot = {
            "appointment_id": r["appointment_id"],
            "scheduling_date": r["scheduling_date"],
            "scheduling_interval": r["scheduling_interval"],
            "slot": {
                "slot_id": r["slot_id"],
                "appointment_date": r["appointment_date"],
                "appointment_time": r["appointment_time"],
                "is_available": r["is_available"],
            },
            "patient": {
                "patient_id": r["patient_id"],
                "name": r["name"],              # PII - removed by the ingestion layer
                "sex": r["sex"],
                "dob": r["dob"],
                "insurance": r["insurance"],
                "age": r["age"],
                "age_group": r["age_group"],
            },
        }
        events.append({
            "event_id": f"clinic-{r['appointment_id']}-booked",
            "event_type": "appointment_booked",
            "event_time": f"{r['scheduling_date']}T00:00:00Z",
            "source": "clinic",
            "appointment": {**snapshot, "status": "scheduled", "visit": None},
        })
        if r["status"] != "scheduled":
            events.append({
                "event_id": f"clinic-{r['appointment_id']}-outcome",
                "event_type": "appointment_outcome",
                "event_time": f"{r['appointment_date']}T{r['appointment_time']}Z",
                "source": "clinic",
                "appointment": {
                    **snapshot,
                    "status": r["status"],
                    "visit": {
                        "check_in_time": r["check_in_time"],
                        "start_time": r["start_time"],
                        "end_time": r["end_time"],
                        "appointment_duration": r["appointment_duration"],
                        "waiting_time": r["waiting_time"],
                    },
                },
            })
    return events


# --------------------------------------------------------------------------- #
# Channel 2: Kaggle "Medical Appointment No Shows" (Vitoria, Brazil, 2016)
# --------------------------------------------------------------------------- #
def build_kaggle_events(csv_path: Path) -> list[dict]:
    df = pd.read_csv(csv_path, dtype=str, keep_default_na=False, na_values=[""])
    events: list[dict] = []
    for r in df.to_dict("records"):
        r = {k: _clean(v) for k, v in r.items()}
        base = {
            "appointment": {
                "appointment_id": r["AppointmentID"],
                "scheduled_day": r["ScheduledDay"],
                "appointment_day": r["AppointmentDay"],
                "sms_received": r["SMS_received"],
            },
            "patient": {
                "patient_id": r["PatientId"],
                "gender": r["Gender"],
                "age": r["Age"],
                "scholarship": r["Scholarship"],
                "conditions": {
                    "hipertension": r["Hipertension"],
                    "diabetes": r["Diabetes"],
                    "alcoholism": r["Alcoholism"],
                    "handcap": r["Handcap"],
                },
            },
            "location": {"neighbourhood": r["Neighbourhood"]},
        }
        events.append({
            "event_id": f"kaggle-{r['AppointmentID']}-booked",
            "event_type": "appointment_booked",
            "event_time": r["ScheduledDay"],
            "source": "kaggle",
            **base,
            "outcome": None,
        })
        # The visit outcome is only known at the end of the appointment day.
        events.append({
            "event_id": f"kaggle-{r['AppointmentID']}-outcome",
            "event_type": "appointment_outcome",
            "event_time": r["AppointmentDay"].replace("T00:00:00Z", "T23:59:59Z"),
            "source": "kaggle",
            **base,
            "outcome": {"no_show": r["No-show"]},
        })
    return events


def sort_events(events: list[dict]) -> list[dict]:
    # Deterministic order: by time, booked before outcome, then by id.
    events.sort(key=lambda e: (e["event_time"], e["event_type"] != "appointment_booked", e["event_id"]))
    return events


# --------------------------------------------------------------------------- #
# Replay clock (persisted, so restarts do not rewind the stream)
# --------------------------------------------------------------------------- #
def load_clock_start() -> float:
    STATE_DIR.mkdir(parents=True, exist_ok=True)
    f = STATE_DIR / "clock.json"
    if f.exists():
        return json.loads(f.read_text())["started_at"]
    started = time.time()
    f.write_text(json.dumps({"started_at": started}))
    return started


CHANNELS: dict[str, list[dict]] = {}
CLOCK_START = 0.0
ACTIVE = 0


def available(channel: str) -> int:
    grown = int((time.time() - CLOCK_START) * EMIT_RATE_PER_SEC)
    return min(len(CHANNELS[channel]), INITIAL_BACKLOG + grown)


def health(connection: ServerConnection, request: Request) -> Response | None:
    """Plain HTTP endpoints used by Docker health checks and for monitoring."""
    path = urlparse(request.path).path
    if path == "/health":
        return connection.respond(HTTPStatus.OK, "ok\n")
    if path == "/stats":
        body = {c: {"total": len(e), "available": available(c)} for c, e in CHANNELS.items()}
        return connection.respond(HTTPStatus.OK, json.dumps(body) + "\n")
    return None


async def handler(ws: ServerConnection) -> None:
    global ACTIVE
    url = urlparse(ws.request.path)
    channel = url.path.strip("/")
    params = parse_qs(url.query)

    async def fail(code: str, message: str) -> None:
        await ws.send(json.dumps({"type": "error", "code": code, "message": message}))
        await ws.close(code=1008, reason=code)

    if channel not in CHANNELS:
        return await fail("UNKNOWN_CHANNEL", f"channel must be one of {sorted(CHANNELS)}")
    try:
        start = int(params.get("from", ["0"])[0])
        limit = int(params.get("limit", [str(MAX_BATCH)])[0])
    except ValueError:
        return await fail("BAD_REQUEST", "'from' and 'limit' must be integers")
    if start < 0 or limit <= 0:
        return await fail("BAD_REQUEST", "'from' must be >= 0 and 'limit' > 0")
    if limit > MAX_BATCH:
        return await fail("RATE_LIMIT", f"limit {limit} exceeds MAX_BATCH={MAX_BATCH}")
    if ACTIVE >= MAX_CONNECTIONS:
        return await fail("RATE_LIMIT", "too many concurrent connections")

    ACTIVE += 1
    try:
        events = CHANNELS[channel]
        end = min(available(channel), start + limit)
        sent = 0
        delay = 1.0 / SEND_RATE_PER_SEC if SEND_RATE_PER_SEC > 0 else 0
        for offset in range(start, end):
            await ws.send(json.dumps({"type": "event", "channel": channel, "offset": offset,
                                      "event": events[offset]}))
            sent += 1
            if delay:
                await asyncio.sleep(delay)
        await ws.send(json.dumps({"type": "end", "channel": channel, "next_offset": max(start, end),
                                  "available": available(channel), "total": len(events)}))
        log.info("channel=%s from=%s sent=%s", channel, start, sent)
    finally:
        ACTIVE -= 1


async def main() -> None:
    global CLOCK_START
    t0 = time.time()
    CHANNELS["clinic"] = sort_events(build_clinic_events(DATA_DIR / "clinic"))
    CHANNELS["kaggle"] = sort_events(build_kaggle_events(DATA_DIR / "kaggle" / "KaggleV2-May-2016.csv"))
    CLOCK_START = load_clock_start()
    log.info("loaded %s in %.1fs; listening on ws://%s:%s",
             {c: len(e) for c, e in CHANNELS.items()}, time.time() - t0, HOST, PORT)
    async with serve(handler, HOST, PORT, process_request=health, max_size=2**20,
                     ping_interval=20, ping_timeout=20) as server:
        await server.serve_forever()


if __name__ == "__main__":
    asyncio.run(main())
