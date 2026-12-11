-- =====================================================================
-- Stage 3/4: incremental rolling-window refresh of mart.daily_kpis.
-- Only the days touched by the current batch are recomputed:
--   * the affected days themselves (their counts changed), and
--   * the 6 following days (their 7-day rolling window contains an affected day).
-- Parameters: %(source_id)s, %(from_day)s, %(to_day)s
-- =====================================================================
WITH daily AS (
    SELECT source_id,
           appointment_date AS day,
           COUNT(*)                                      AS total_appointments,
           COUNT(*) FILTER (WHERE status = 'attended')   AS attended,
           COUNT(*) FILTER (WHERE status = 'no_show')    AS no_show,
           COUNT(*) FILTER (WHERE status = 'cancelled')  AS cancelled,
           COUNT(*) FILTER (WHERE status IN ('scheduled','unknown')) AS other_status
    FROM   core.appointments
    WHERE  source_id = %(source_id)s
      AND  appointment_date BETWEEN %(from_day)s::date - 6 AND %(to_day)s::date + 6
    GROUP  BY source_id, appointment_date
),
windowed AS (
    SELECT d.*,
           ROUND(no_show::numeric / NULLIF(attended + no_show, 0), 4) AS no_show_rate,
           ROUND(SUM(no_show) OVER w::numeric
                 / NULLIF(SUM(attended + no_show) OVER w, 0), 4)      AS rolling_7d_no_show_rate,
           SUM(total_appointments) OVER w                             AS rolling_7d_appointments
    FROM   daily d
    WINDOW w AS (PARTITION BY source_id ORDER BY day
                 RANGE BETWEEN INTERVAL '6 days' PRECEDING AND CURRENT ROW)
)
INSERT INTO mart.daily_kpis AS k (source_id, day, total_appointments, attended, no_show, cancelled,
                                  other_status, no_show_rate, rolling_7d_no_show_rate,
                                  rolling_7d_appointments, refreshed_at)
SELECT source_id, day, total_appointments, attended, no_show, cancelled, other_status,
       no_show_rate, rolling_7d_no_show_rate, rolling_7d_appointments, now()
FROM   windowed
WHERE  day BETWEEN %(from_day)s::date AND %(to_day)s::date + 6
ON CONFLICT (source_id, day) DO UPDATE
   SET total_appointments = EXCLUDED.total_appointments, attended = EXCLUDED.attended,
       no_show = EXCLUDED.no_show, cancelled = EXCLUDED.cancelled,
       other_status = EXCLUDED.other_status, no_show_rate = EXCLUDED.no_show_rate,
       rolling_7d_no_show_rate = EXCLUDED.rolling_7d_no_show_rate,
       rolling_7d_appointments = EXCLUDED.rolling_7d_appointments,
       refreshed_at = now();
