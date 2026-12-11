"""
Stage 2 - Automated Data Ingestion
==================================
Reads the next batch of events of one channel from the WebSocket producer and
lands them unchanged (except PII removal) in ``raw.events``.

Reliability features
--------------------
* Resume from a persisted offset (``ops.ingestion_state``): the stream position
  survives crashes and restarts.
* Progressive checkpoints: every FLUSH_EVERY events the received rows *and* the
  new offset are committed in ONE transaction, so a network failure in the
  middle of a batch never loses or duplicates data.
* Idempotent landing: ``event_id`` is the primary key and the insert uses
  ``ON CONFLICT DO NOTHING``.
* Timeouts on connect and on every receive; retries with back-off are handled
  by the Prefect task wrapper (see flow.py).
* Fair use: the request ``limit`` never exceeds BATCH_LIMIT, which must be
  <= the producer's MAX_BATCH.
"""

from __future__ import annotations

import asyncio
import json
import logging
import uuid

from websockets.asyncio.client import connect as ws_connect

from .config import settings
from .db import connect

log = logging.getLogger(__name__)

PII_FIELDS = {("appointment", "patient", "name")}   # removed before landing (data minimisation)

INSERT_RAW = """
INSERT INTO raw.events (event_id, channel, stream_offset, event_type, event_time, payload, run_id)
VALUES (%s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING
"""


class ProducerError(RuntimeError):
    """The producer answered with an error message (e.g. RATE_LIMIT)."""


def strip_pii(event: dict) -> dict:
    for path in PII_FIELDS:
        node = event
        for key in path[:-1]:
            node = node.get(key) or {}
        node.pop(path[-1], None)
    return event


def get_offset(conn, channel: str) -> int:
    conn.execute("INSERT INTO ops.ingestion_state (channel) VALUES (%s) ON CONFLICT DO NOTHING", (channel,))
    return conn.execute("SELECT next_offset FROM ops.ingestion_state WHERE channel = %s",
                        (channel,)).fetchone()[0]


def flush(conn, channel: str, rows: list[tuple], next_offset: int) -> int:
    """Write a chunk of events and advance the checkpoint atomically."""
    inserted = 0
    with conn.transaction():
        if rows:
            with conn.cursor() as cur:
                cur.executemany(INSERT_RAW, rows)
                inserted = max(cur.rowcount, 0)
        conn.execute("UPDATE ops.ingestion_state SET next_offset = %s, updated_at = now() WHERE channel = %s",
                     (next_offset, channel))
    return inserted


async def _ingest(channel: str, run_id: uuid.UUID) -> dict:
    with connect() as conn:
        conn.autocommit = True
        # Only one ingestion per channel at a time (a late, retrying run and the
        # next scheduled run must not read the same stream range concurrently).
        if not conn.execute("SELECT pg_try_advisory_lock(hashtext(%s))", (f"ingest:{channel}",)).fetchone()[0]:
            log.warning("ingest[%s] skipped: another run holds the lock", channel)
            return {"channel": channel, "skipped": True, "received": 0, "inserted": 0}
        start = get_offset(conn, channel)
        url = f"{settings.producer_url}/{channel}?from={start}&limit={settings.batch_limit}"
        received, inserted, next_offset = 0, 0, start
        buffer: list[tuple] = []
        end_msg: dict = {}

        async with ws_connect(url, open_timeout=settings.ws_open_timeout,
                              close_timeout=5, max_size=2**20) as ws:
            while True:
                msg = json.loads(await asyncio.wait_for(ws.recv(), timeout=settings.ws_recv_timeout))
                if msg["type"] == "error":
                    raise ProducerError(f"{msg['code']}: {msg['message']}")
                if msg["type"] == "end":
                    end_msg = msg
                    break
                ev = strip_pii(msg["event"])
                buffer.append((ev["event_id"], channel, msg["offset"], ev["event_type"], ev["event_time"],
                               json.dumps(ev), run_id))
                received += 1
                next_offset = msg["offset"] + 1
                if len(buffer) >= settings.flush_every:
                    inserted += flush(conn, channel, buffer, next_offset)
                    buffer.clear()

        if buffer or end_msg:
            inserted += flush(conn, channel, buffer, end_msg.get("next_offset", next_offset))

    result = {"channel": channel, "from_offset": start, "received": received, "inserted": inserted,
              "next_offset": end_msg.get("next_offset", next_offset),
              "available": end_msg.get("available"), "total": end_msg.get("total")}
    log.info("ingested %s", result)
    return result


def ingest_channel(channel: str, run_id: uuid.UUID) -> dict:
    return asyncio.run(_ingest(channel, run_id))
