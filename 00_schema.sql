-- =====================================================================
-- Stage: Storage architecture (PostgreSQL)
-- Layers:  raw  -> core (3NF relational model) -> mart (serving)
--          ops  (pipeline state, run tracking, lineage, data quality)
-- The script is idempotent: it can be executed on every pipeline run.
-- =====================================================================

CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS core;
CREATE SCHEMA IF NOT EXISTS mart;
CREATE SCHEMA IF NOT EXISTS ops;

-- ---------------------------------------------------------------------
-- RAW layer: every event exactly as received (nested JSON in JSONB)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS raw.events (
    event_id       TEXT PRIMARY KEY,                 -- deterministic id => idempotent landing
    channel        TEXT        NOT NULL,
    stream_offset  BIGINT      NOT NULL,
    event_type     TEXT        NOT NULL,
    event_time     TIMESTAMPTZ NOT NULL,
    payload        JSONB       NOT NULL,
    run_id         UUID,
    ingested_at    TIMESTAMPTZ NOT NULL DEFAULT now(),
    processed_at   TIMESTAMPTZ,                      -- NULL = not yet transformed
    UNIQUE (channel, stream_offset)
);
CREATE INDEX IF NOT EXISTS ix_raw_events_unprocessed
    ON raw.events (channel, stream_offset) WHERE processed_at IS NULL;

-- ---------------------------------------------------------------------
-- CORE layer: normalised relational model (see docs/er_diagram.md)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS core.data_sources (
    source_id     SMALLINT PRIMARY KEY,
    code          TEXT UNIQUE NOT NULL,
    name          TEXT NOT NULL,
    url           TEXT,
    license       TEXT,
    country       TEXT,
    period        TEXT,
    is_synthetic  BOOLEAN NOT NULL
);

INSERT INTO core.data_sources VALUES
  (1, 'clinic', 'Outpatient clinic appointments (synthetic, 3 related files)',
      'TODO: add the download URL of archive_5', 'TODO: check the dataset licence', 'Not specified',
      '2015-01-01 .. 2024-12-24', TRUE),
  (2, 'kaggle', 'Medical Appointment No Shows (Kaggle, KaggleV2-May-2016)',
      'https://www.kaggle.com/datasets/joniarroba/noshowappointments', 'TODO: check the dataset licence on Kaggle',
      'Brazil (Vitoria, ES)', '2016-04-29 .. 2016-06-08', FALSE)
ON CONFLICT (source_id) DO NOTHING;

CREATE TABLE IF NOT EXISTS core.insurers (
    insurer_id  SERIAL PRIMARY KEY,
    name        TEXT UNIQUE NOT NULL
);

CREATE TABLE IF NOT EXISTS core.neighbourhoods (
    neighbourhood_id  SERIAL PRIMARY KEY,
    name              TEXT UNIQUE NOT NULL,
    city              TEXT NOT NULL DEFAULT 'Vitoria'
);

CREATE TABLE IF NOT EXISTS core.patients (
    patient_id         TEXT PRIMARY KEY,            -- 'C-08285' / 'K-29872499824296'
    source_id          SMALLINT NOT NULL REFERENCES core.data_sources(source_id),
    source_patient_id  TEXT NOT NULL,
    sex                CHAR(1) NOT NULL CHECK (sex IN ('F','M')),
    birth_date         DATE,
    insurer_id         INT REFERENCES core.insurers(insurer_id),
    scholarship        BOOLEAN,
    hypertension       BOOLEAN,
    diabetes           BOOLEAN,
    alcoholism         BOOLEAN,
    handicap_level     SMALLINT CHECK (handicap_level BETWEEN 0 AND 4),
    created_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at         TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source_id, source_patient_id)
);

CREATE TABLE IF NOT EXISTS core.slots (
    slot_id         TEXT PRIMARY KEY,               -- 'C-0000001'
    source_id       SMALLINT NOT NULL REFERENCES core.data_sources(source_id),
    source_slot_id  TEXT NOT NULL,
    slot_date       DATE NOT NULL,
    slot_time       TIME NOT NULL,
    is_available    BOOLEAN,
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS core.appointments (
    appointment_id         TEXT PRIMARY KEY,        -- 'C-0000138' / 'K-5642903'
    source_id              SMALLINT NOT NULL REFERENCES core.data_sources(source_id),
    source_appointment_id  TEXT NOT NULL,
    patient_id             TEXT NOT NULL REFERENCES core.patients(patient_id),
    slot_id                TEXT REFERENCES core.slots(slot_id),
    neighbourhood_id       INT  REFERENCES core.neighbourhoods(neighbourhood_id),
    scheduled_at           TIMESTAMPTZ NOT NULL,
    appointment_date       DATE NOT NULL,
    appointment_time       TIME,                    -- NULL for Kaggle (time not recorded)
    lead_days              INT NOT NULL CHECK (lead_days >= 0),
    age_at_appointment     SMALLINT CHECK (age_at_appointment BETWEEN 0 AND 110),
    sms_received           BOOLEAN,
    status                 TEXT NOT NULL CHECK (status IN ('scheduled','attended','no_show','cancelled','unknown')),
    check_in_time          TIME,
    start_time             TIME,
    end_time               TIME,
    duration_min           NUMERIC(6,1),
    wait_min               NUMERIC(6,1),
    last_event_id          TEXT NOT NULL,
    last_event_at          TIMESTAMPTZ NOT NULL,
    created_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (source_id, source_appointment_id)
);
CREATE INDEX IF NOT EXISTS ix_appt_date    ON core.appointments (source_id, appointment_date);
CREATE INDEX IF NOT EXISTS ix_appt_patient ON core.appointments (patient_id);
CREATE INDEX IF NOT EXISTS ix_appt_slot    ON core.appointments (slot_id);

CREATE TABLE IF NOT EXISTS core.appointment_status_history (
    event_id        TEXT PRIMARY KEY,
    appointment_id  TEXT NOT NULL REFERENCES core.appointments(appointment_id),
    status          TEXT NOT NULL,
    event_time      TIMESTAMPTZ NOT NULL,
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_hist_appt ON core.appointment_status_history (appointment_id, event_time);

-- ---------------------------------------------------------------------
-- MART layer: incremental aggregate table (refreshed by the pipeline)
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS mart.daily_kpis (
    source_id                SMALLINT NOT NULL REFERENCES core.data_sources(source_id),
    day                      DATE NOT NULL,
    total_appointments       INT NOT NULL,
    attended                 INT NOT NULL,
    no_show                  INT NOT NULL,
    cancelled                INT NOT NULL,
    other_status             INT NOT NULL,
    no_show_rate             NUMERIC(6,4),
    rolling_7d_no_show_rate  NUMERIC(6,4),
    rolling_7d_appointments  INT,
    refreshed_at             TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (source_id, day)
);

-- ---------------------------------------------------------------------
-- OPS layer: stream state, job tracking, lineage, data quality
-- ---------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ops.ingestion_state (
    channel      TEXT PRIMARY KEY,
    next_offset  BIGINT NOT NULL DEFAULT 0,
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.pipeline_runs (
    run_id       UUID PRIMARY KEY,
    flow_name    TEXT NOT NULL,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ,
    status       TEXT NOT NULL DEFAULT 'running',
    details      JSONB
);

CREATE TABLE IF NOT EXISTS ops.task_runs (
    task_run_id  BIGSERIAL PRIMARY KEY,
    run_id       UUID NOT NULL REFERENCES ops.pipeline_runs(run_id),
    task_name    TEXT NOT NULL,
    started_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at  TIMESTAMPTZ,
    status       TEXT NOT NULL DEFAULT 'running',
    rows_in      BIGINT,
    rows_out     BIGINT,
    error        TEXT
);

CREATE TABLE IF NOT EXISTS ops.lineage (
    lineage_id      BIGSERIAL PRIMARY KEY,
    run_id          UUID NOT NULL REFERENCES ops.pipeline_runs(run_id),
    task_name       TEXT NOT NULL,
    input_dataset   TEXT NOT NULL,
    output_dataset  TEXT NOT NULL,
    column_mapping  JSONB,            -- {"output_column": "input expression"}
    transformation  TEXT,
    rows_written    BIGINT,
    recorded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.dq_results (
    dq_id         BIGSERIAL PRIMARY KEY,
    run_id        UUID REFERENCES ops.pipeline_runs(run_id),
    channel       TEXT NOT NULL,
    check_name    TEXT NOT NULL,
    column_name   TEXT,
    severity      TEXT NOT NULL CHECK (severity IN ('error','warning')),
    failed_rows   INT NOT NULL,
    checked_rows  INT NOT NULL,
    sample        JSONB,
    checked_at    TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS ops.quarantine (
    event_id        TEXT PRIMARY KEY REFERENCES raw.events(event_id),
    channel         TEXT NOT NULL,
    run_id          UUID,
    reasons         JSONB NOT NULL,
    quarantined_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
