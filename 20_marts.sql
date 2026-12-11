-- =====================================================================
-- Stage 4 (serving): analytical views used by the dashboard.
-- Views are always up to date because they read the core tables directly.
-- =====================================================================

-- One enriched, harmonised row per appointment (joins every dimension)
CREATE OR REPLACE VIEW mart.v_appointments AS
SELECT a.appointment_id,
       ds.code                              AS source,
       ds.is_synthetic,
       a.appointment_date,
       EXTRACT(ISODOW FROM a.appointment_date)::int AS weekday_num,
       TRIM(TO_CHAR(a.appointment_date, 'Day'))      AS weekday,
       DATE_TRUNC('month', a.appointment_date)::date AS month,
       EXTRACT(HOUR FROM a.appointment_time)::int    AS appointment_hour,
       a.scheduled_at,
       a.lead_days,
       CASE WHEN a.lead_days = 0  THEN '0 (same day)'
            WHEN a.lead_days <= 7  THEN '1-7'
            WHEN a.lead_days <= 14 THEN '8-14'
            WHEN a.lead_days <= 30 THEN '15-30'
            ELSE '31+' END                  AS lead_bucket,
       p.sex,
       a.age_at_appointment                 AS age,
       CASE WHEN a.age_at_appointment < 18 THEN '0-17'
            WHEN a.age_at_appointment < 35 THEN '18-34'
            WHEN a.age_at_appointment < 50 THEN '35-49'
            WHEN a.age_at_appointment < 65 THEN '50-64'
            ELSE '65+' END                  AS age_group,
       a.status,
       (a.status = 'no_show')               AS is_no_show,
       (a.status = 'cancelled')             AS is_cancelled,
       (a.status IN ('attended','no_show')) AS is_decided,
       a.sms_received,
       a.wait_min,
       a.duration_min,
       n.name                               AS neighbourhood,
       i.name                               AS insurer,
       p.hypertension, p.diabetes, p.alcoholism, p.scholarship
FROM   core.appointments a
JOIN   core.data_sources ds ON ds.source_id = a.source_id
JOIN   core.patients p      ON p.patient_id = a.patient_id
LEFT JOIN core.neighbourhoods n ON n.neighbourhood_id = a.neighbourhood_id
LEFT JOIN core.insurers i       ON i.insurer_id = p.insurer_id;

-- Patients with a history of no-shows (window function over each patient's timeline)
CREATE OR REPLACE VIEW mart.v_patient_history AS
SELECT appointment_id, patient_id, appointment_date, status,
       COUNT(*) FILTER (WHERE status = 'no_show')
            OVER w_prev                    AS previous_no_shows,
       COUNT(*) OVER w_prev                AS previous_appointments,
       ROW_NUMBER() OVER (PARTITION BY patient_id ORDER BY appointment_date, appointment_id)
                                           AS visit_number
FROM   core.appointments
WINDOW w_prev AS (PARTITION BY patient_id ORDER BY appointment_date, appointment_id
                  ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING);
