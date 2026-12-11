-- =====================================================================
-- Stage 3: idempotent merge of a validated CLINIC batch into the core model.
-- Input : temp table stg_clinic (one row per validated event, already typed
--         as text by Python).  Running the same batch twice changes nothing.
-- =====================================================================

-- 1) Dimension: insurers (foreign-key normalisation of a free-text column)
INSERT INTO core.insurers (name)
SELECT DISTINCT insurance FROM stg_clinic WHERE insurance IS NOT NULL
ON CONFLICT (name) DO NOTHING;

-- 2) Dimension: patients (latest snapshot per patient wins)
INSERT INTO core.patients AS p (patient_id, source_id, source_patient_id, sex, birth_date, insurer_id)
SELECT DISTINCT ON (s.source_patient_id)
       'C-' || s.source_patient_id, 1, s.source_patient_id, s.sex, s.birth_date::date, i.insurer_id
FROM   stg_clinic s
LEFT JOIN core.insurers i ON i.name = s.insurance
ORDER BY s.source_patient_id, s.event_time::timestamptz DESC
ON CONFLICT (patient_id) DO UPDATE
   SET sex = EXCLUDED.sex, birth_date = EXCLUDED.birth_date, insurer_id = EXCLUDED.insurer_id,
       updated_at = now()
 WHERE (p.sex, p.birth_date, p.insurer_id)
       IS DISTINCT FROM (EXCLUDED.sex, EXCLUDED.birth_date, EXCLUDED.insurer_id);

-- 3) Dimension: slots
INSERT INTO core.slots AS sl (slot_id, source_id, source_slot_id, slot_date, slot_time, is_available)
SELECT DISTINCT ON (s.source_slot_id)
       'C-' || s.source_slot_id, 1, s.source_slot_id, s.appointment_date::date,
       s.appointment_time::time, s.is_available::boolean
FROM   stg_clinic s
ORDER BY s.source_slot_id, s.event_time::timestamptz DESC
ON CONFLICT (slot_id) DO UPDATE
   SET is_available = EXCLUDED.is_available, updated_at = now()
 WHERE sl.is_available IS DISTINCT FROM EXCLUDED.is_available;

-- 4) Fact: appointments - newest event per appointment, and only if it is
--    newer than what is already stored (protects against late / replayed events)
INSERT INTO core.appointments AS a (
       appointment_id, source_id, source_appointment_id, patient_id, slot_id,
       scheduled_at, appointment_date, appointment_time, lead_days, age_at_appointment,
       status, check_in_time, start_time, end_time, duration_min, wait_min,
       last_event_id, last_event_at)
SELECT DISTINCT ON (s.source_appointment_id)
       'C-' || s.source_appointment_id, 1, s.source_appointment_id,
       'C-' || s.source_patient_id, 'C-' || s.source_slot_id,
       s.scheduled_at::timestamptz, s.appointment_date::date, s.appointment_time::time,
       s.lead_days::int, s.age::smallint,
       s.status, s.check_in_time::time, s.start_time::time, s.end_time::time,
       s.duration_min::numeric, s.wait_min::numeric,
       s.event_id, s.event_time::timestamptz
FROM   stg_clinic s
ORDER BY s.source_appointment_id, s.event_time::timestamptz DESC,
         (s.event_type = 'appointment_outcome') DESC
ON CONFLICT (appointment_id) DO UPDATE
   SET status = EXCLUDED.status, check_in_time = EXCLUDED.check_in_time,
       start_time = EXCLUDED.start_time, end_time = EXCLUDED.end_time,
       duration_min = EXCLUDED.duration_min, wait_min = EXCLUDED.wait_min,
       slot_id = EXCLUDED.slot_id, appointment_date = EXCLUDED.appointment_date,
       appointment_time = EXCLUDED.appointment_time,
       last_event_id = EXCLUDED.last_event_id, last_event_at = EXCLUDED.last_event_at,
       updated_at = now()
 WHERE EXCLUDED.last_event_at >= a.last_event_at
   AND EXCLUDED.last_event_id <> a.last_event_id;

-- 5) Status history (append-only, idempotent on event_id)
INSERT INTO core.appointment_status_history (event_id, appointment_id, status, event_time)
SELECT s.event_id, 'C-' || s.source_appointment_id, s.status, s.event_time::timestamptz
FROM   stg_clinic s
ON CONFLICT (event_id) DO NOTHING;
