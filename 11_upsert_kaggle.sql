-- =====================================================================
-- Stage 3: idempotent merge of a validated KAGGLE batch into the core model.
-- Input : temp table stg_kaggle (one row per validated event).
-- =====================================================================

-- 1) Dimension: neighbourhoods (free text -> surrogate key)
INSERT INTO core.neighbourhoods (name)
SELECT DISTINCT neighbourhood FROM stg_kaggle
ON CONFLICT (name) DO NOTHING;

-- 2) Dimension: patients (latest snapshot of conditions wins)
INSERT INTO core.patients AS p (patient_id, source_id, source_patient_id, sex, scholarship,
                                hypertension, diabetes, alcoholism, handicap_level)
SELECT DISTINCT ON (s.source_patient_id)
       'K-' || s.source_patient_id, 2, s.source_patient_id, s.sex, s.scholarship::boolean,
       s.hypertension::boolean, s.diabetes::boolean, s.alcoholism::boolean, s.handicap_level::smallint
FROM   stg_kaggle s
ORDER BY s.source_patient_id, s.event_time::timestamptz DESC
ON CONFLICT (patient_id) DO UPDATE
   SET sex = EXCLUDED.sex, scholarship = EXCLUDED.scholarship,
       hypertension = EXCLUDED.hypertension, diabetes = EXCLUDED.diabetes,
       alcoholism = EXCLUDED.alcoholism, handicap_level = EXCLUDED.handicap_level,
       updated_at = now()
 WHERE (p.sex, p.scholarship, p.hypertension, p.diabetes, p.alcoholism, p.handicap_level)
       IS DISTINCT FROM
       (EXCLUDED.sex, EXCLUDED.scholarship, EXCLUDED.hypertension, EXCLUDED.diabetes,
        EXCLUDED.alcoholism, EXCLUDED.handicap_level);

-- 3) Fact: appointments (newest event wins, never overwritten by an older one)
INSERT INTO core.appointments AS a (
       appointment_id, source_id, source_appointment_id, patient_id, neighbourhood_id,
       scheduled_at, appointment_date, lead_days, age_at_appointment, sms_received,
       status, last_event_id, last_event_at)
SELECT DISTINCT ON (s.source_appointment_id)
       'K-' || s.source_appointment_id, 2, s.source_appointment_id,
       'K-' || s.source_patient_id, n.neighbourhood_id,
       s.scheduled_at::timestamptz, s.appointment_date::date, s.lead_days::int,
       s.age::smallint, s.sms_received::boolean,
       s.status, s.event_id, s.event_time::timestamptz
FROM   stg_kaggle s
JOIN   core.neighbourhoods n ON n.name = s.neighbourhood
ORDER BY s.source_appointment_id, s.event_time::timestamptz DESC,
         (s.event_type = 'appointment_outcome') DESC
ON CONFLICT (appointment_id) DO UPDATE
   SET status = EXCLUDED.status, sms_received = EXCLUDED.sms_received,
       neighbourhood_id = EXCLUDED.neighbourhood_id,
       last_event_id = EXCLUDED.last_event_id, last_event_at = EXCLUDED.last_event_at,
       updated_at = now()
 WHERE EXCLUDED.last_event_at >= a.last_event_at
   AND EXCLUDED.last_event_id <> a.last_event_id;

-- 4) Status history
INSERT INTO core.appointment_status_history (event_id, appointment_id, status, event_time)
SELECT s.event_id, 'K-' || s.source_appointment_id, s.status, s.event_time::timestamptz
FROM   stg_kaggle s
ON CONFLICT (event_id) DO NOTHING;
