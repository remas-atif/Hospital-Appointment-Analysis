"""
Stage 4 - Data Serving: interactive live dashboard (Streamlit + Plotly)
=======================================================================
Reads the serving views of PostgreSQL (mart.*, core.*, ops.*) and refreshes
itself automatically every REFRESH_SECONDS, so new data ingested by the
pipeline appears without reloading the page.

Interactive filters: data source, appointment date range, sex, age group,
weekday and appointment status.
"""

from __future__ import annotations

import os
from datetime import date

import pandas as pd
import plotly.express as px
import psycopg
import streamlit as st

REFRESH_SECONDS = int(os.getenv("REFRESH_SECONDS", "30"))
DSN = (f"host={os.getenv('POSTGRES_HOST', 'localhost')} port={os.getenv('POSTGRES_PORT', '5432')} "
       f"dbname={os.getenv('POSTGRES_DB', 'hospital')} user={os.getenv('POSTGRES_USER', 'hospital')} "
       f"password={os.getenv('POSTGRES_PASSWORD', 'hospital')}")

STATUS_COLORS = {"attended": "#2a9d8f", "no_show": "#e76f51", "cancelled": "#8d99ae",
                 "scheduled": "#e9c46a", "unknown": "#6c757d"}
WEEKDAYS = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"]
AGE_GROUPS = ["0-17", "18-34", "35-49", "50-64", "65+"]
STATUSES = list(STATUS_COLORS)
LEAD_ORDER = ["0 (same day)", "1-7", "8-14", "15-30", "31+"]

st.set_page_config(page_title="Hospital Appointments - Live", page_icon="🏥", layout="wide")


def query(sql: str, params: dict | None = None) -> pd.DataFrame:
    with psycopg.connect(DSN, connect_timeout=5) as conn:
        cur = conn.execute(sql, params or {})
        cols = [c.name for c in cur.description]
        return pd.DataFrame(cur.fetchall(), columns=cols)


def build_where(f: dict) -> tuple[str, dict]:
    clauses = ["source = ANY(%(sources)s)", "appointment_date BETWEEN %(d_from)s AND %(d_to)s",
               "sex = ANY(%(sexes)s)", "age_group = ANY(%(ages)s)", "weekday = ANY(%(days)s)",
               "status = ANY(%(statuses)s)"]
    return " AND ".join(clauses), f


# ----------------------------------------------------------------------------- sidebar filters
st.sidebar.title("🔎 Filters")
try:
    bounds = query("SELECT source, MIN(appointment_date) lo, MAX(appointment_date) hi "
                   "FROM mart.v_appointments GROUP BY source ORDER BY source")
except Exception as exc:          # database not ready yet
    st.warning(f"Waiting for the database / first pipeline run ... ({exc})")
    st.stop()

if bounds.empty:
    st.info("No data yet - the pipeline has not ingested any appointment. The page refreshes automatically.")
    st.stop()

sources = st.sidebar.multiselect(
    "Data source", bounds["source"].tolist(), default=bounds["source"].tolist(),
    help="clinic = synthetic outpatient clinic (2015-2024); kaggle = real appointments, Vitoria/Brazil (2016)")
sel = bounds[bounds["source"].isin(sources)] if sources else bounds
lo, hi = sel["lo"].min(), sel["hi"].max()
date_range = st.sidebar.date_input("Appointment date range", value=(lo, hi), min_value=lo, max_value=hi)
d_from, d_to = (date_range if isinstance(date_range, (list, tuple)) and len(date_range) == 2 else (lo, hi))
sexes = st.sidebar.multiselect("Sex", ["F", "M"], default=["F", "M"])
ages = st.sidebar.multiselect("Age group", AGE_GROUPS, default=AGE_GROUPS)
days = st.sidebar.multiselect("Weekday", WEEKDAYS, default=WEEKDAYS)
statuses = st.sidebar.multiselect("Status", STATUSES, default=STATUSES)
st.sidebar.caption(f"Auto-refresh every {REFRESH_SECONDS}s")

filters = {"sources": sources or bounds["source"].tolist(), "d_from": d_from, "d_to": d_to,
           "sexes": sexes or ["F", "M"], "ages": ages or AGE_GROUPS, "days": days or WEEKDAYS,
           "statuses": statuses or STATUSES}
WHERE, P = build_where(filters)


def no_show_rate(df: pd.DataFrame) -> pd.Series:
    decided = (df["attended"] + df["no_show"]).astype(float)
    return (df["no_show"].astype(float) / decided.where(decided > 0) * 100).round(1)


AGG = """COUNT(*) AS appointments,
         COUNT(*) FILTER (WHERE status = 'attended')  AS attended,
         COUNT(*) FILTER (WHERE status = 'no_show')   AS no_show,
         COUNT(*) FILTER (WHERE status = 'cancelled') AS cancelled"""


@st.fragment(run_every=REFRESH_SECONDS)
def live_dashboard() -> None:
    st.title("🏥 Hospital Appointment Analysis — Live")

    tab_overview, tab_patterns, tab_pipeline = st.tabs(["Overview", "Patterns", "Pipeline & data quality"])

    with tab_overview:
        k = query(f"SELECT {AGG}, ROUND(AVG(lead_days), 1) AS avg_lead, ROUND(AVG(wait_min), 1) AS avg_wait "
                  f"FROM mart.v_appointments WHERE {WHERE}", P).iloc[0]
        decided = (k.attended or 0) + (k.no_show or 0)
        c = st.columns(6)
        c[0].metric("Appointments", f"{k.appointments:,}")
        c[1].metric("Attended", f"{k.attended:,}")
        c[2].metric("No-shows", f"{k.no_show:,}")
        c[3].metric("Cancelled", f"{k.cancelled:,}")
        c[4].metric("No-show rate", f"{(k.no_show / decided * 100):.1f}%" if decided else "–")
        c[5].metric("Avg. waiting in clinic", f"{k.avg_wait} min" if pd.notna(k.avg_wait) else "–")

        left, right = st.columns([2, 1])
        with left:
            trend = query(f"SELECT month, source, {AGG} FROM mart.v_appointments WHERE {WHERE} "
                          f"GROUP BY month, source ORDER BY month", P)
            if not trend.empty:
                trend["no_show_rate_%"] = no_show_rate(trend)
                fig = px.bar(trend, x="month", y="appointments", color="source", facet_row="source",
                             title="Appointments per month (one panel per source)")
                fig.update_xaxes(matches=None, showticklabels=True)
                fig.update_yaxes(matches=None)
                fig.update_layout(height=520)
                st.plotly_chart(fig, use_container_width=True)
        with right:
            pie = query(f"SELECT status, COUNT(*) n FROM mart.v_appointments WHERE {WHERE} GROUP BY status", P)
            fig = px.pie(pie, names="status", values="n", hole=0.45, title="Appointment status",
                         color="status", color_discrete_map=STATUS_COLORS)
            st.plotly_chart(fig, use_container_width=True)

        roll = query("""SELECT k.day, d.code AS source, k.total_appointments, k.no_show_rate * 100 AS no_show_rate,
                               k.rolling_7d_no_show_rate * 100 AS rolling_7d
                        FROM mart.daily_kpis k JOIN core.data_sources d USING (source_id)
                        WHERE d.code = ANY(%(sources)s) AND k.day BETWEEN %(d_from)s AND %(d_to)s
                        ORDER BY k.day""", P)
        if not roll.empty:
            fig = px.line(roll, x="day", y="rolling_7d", color="source",
                          title="Rolling 7-day no-show rate (%) — incremental mart.daily_kpis",
                          labels={"rolling_7d": "no-show rate %"}, facet_row="source")
            fig.update_xaxes(matches=None, showticklabels=True)
            fig.update_layout(height=560)
            st.plotly_chart(fig, use_container_width=True)
            st.caption("This chart uses the pre-aggregated mart table, so only the source and date filters apply.")

    with tab_patterns:
        a, b = st.columns(2)
        with a:
            wd = query(f"SELECT weekday, weekday_num, {AGG} FROM mart.v_appointments WHERE {WHERE} "
                       f"GROUP BY weekday, weekday_num ORDER BY weekday_num", P)
            if not wd.empty:
                wd["no_show_rate_%"] = no_show_rate(wd)
                fig = px.bar(wd, x="weekday", y="appointments", color="no_show_rate_%",
                             color_continuous_scale="OrRd", title="Busiest days (colour = no-show rate %)")
                st.plotly_chart(fig, use_container_width=True)
        with b:
            hr = query(f"SELECT appointment_hour, {AGG} FROM mart.v_appointments WHERE {WHERE} "
                       f"AND appointment_hour IS NOT NULL GROUP BY appointment_hour ORDER BY 1", P)
            if not hr.empty:
                hr["no_show_rate_%"] = no_show_rate(hr)
                fig = px.bar(hr, x="appointment_hour", y="appointments", color="no_show_rate_%",
                             color_continuous_scale="OrRd",
                             title="Busiest hours (clinic source only — Kaggle has no time)")
                st.plotly_chart(fig, use_container_width=True)

        a, b = st.columns(2)
        with a:
            ld = query(f"SELECT lead_bucket, {AGG} FROM mart.v_appointments WHERE {WHERE} GROUP BY lead_bucket", P)
            if not ld.empty:
                ld["no_show_rate_%"] = no_show_rate(ld)
                ld["lead_bucket"] = pd.Categorical(ld["lead_bucket"], LEAD_ORDER, ordered=True)
                fig = px.bar(ld.sort_values("lead_bucket"), x="lead_bucket", y="no_show_rate_%",
                             title="No-show rate by waiting time before the appointment (days)",
                             labels={"lead_bucket": "days between booking and appointment"})
                st.plotly_chart(fig, use_container_width=True)
        with b:
            ag = query(f"SELECT age_group, sex, {AGG} FROM mart.v_appointments WHERE {WHERE} "
                       f"GROUP BY age_group, sex", P)
            if not ag.empty:
                ag["no_show_rate_%"] = no_show_rate(ag)
                fig = px.bar(ag, x="age_group", y="no_show_rate_%", color="sex", barmode="group",
                             category_orders={"age_group": AGE_GROUPS}, title="No-show rate by age group and sex")
                st.plotly_chart(fig, use_container_width=True)

        a, b = st.columns(2)
        with a:
            sms = query(f"SELECT CASE WHEN sms_received THEN 'SMS received' ELSE 'No SMS' END AS sms, {AGG} "
                        f"FROM mart.v_appointments WHERE {WHERE} AND sms_received IS NOT NULL GROUP BY 1", P)
            if not sms.empty:
                sms["no_show_rate_%"] = no_show_rate(sms)
                fig = px.bar(sms, x="sms", y="no_show_rate_%", title="SMS reminder vs. no-show rate (Kaggle)")
                st.plotly_chart(fig, use_container_width=True)
                st.caption("Note: SMS was mostly sent for appointments booked far in advance, which also have "
                           "higher no-show rates — correlation, not causation.")
        with b:
            nb = query(f"SELECT neighbourhood, {AGG} FROM mart.v_appointments WHERE {WHERE} "
                       f"AND neighbourhood IS NOT NULL GROUP BY neighbourhood HAVING COUNT(*) >= 200", P)
            if not nb.empty:
                nb["no_show_rate_%"] = no_show_rate(nb)
                fig = px.bar(nb.nlargest(10, "no_show_rate_%"), x="no_show_rate_%", y="neighbourhood",
                             orientation="h", title="Top-10 neighbourhoods by no-show rate (≥200 appts, Kaggle)")
                fig.update_yaxes(autorange="reversed")
                st.plotly_chart(fig, use_container_width=True)

    with tab_pipeline:
        st.subheader("Stream progress")
        st.dataframe(query("SELECT channel, next_offset, updated_at FROM ops.ingestion_state ORDER BY channel"),
                     hide_index=True, use_container_width=True)
        st.subheader("Latest pipeline runs")
        st.dataframe(query("""SELECT r.started_at, r.status, ROUND(EXTRACT(EPOCH FROM r.finished_at - r.started_at)::numeric, 1) AS seconds,
                                     t.task_name, t.status AS task_status, t.rows_in, t.rows_out, t.error
                              FROM ops.pipeline_runs r JOIN ops.task_runs t USING (run_id)
                              ORDER BY r.started_at DESC, t.task_run_id LIMIT 30"""),
                     hide_index=True, use_container_width=True)
        a, b = st.columns(2)
        with a:
            st.subheader("Data-quality checks (all runs)")
            st.dataframe(query("""SELECT channel, check_name, column_name, severity, SUM(failed_rows) AS failed_rows
                                  FROM ops.dq_results GROUP BY 1, 2, 3, 4 ORDER BY severity, failed_rows DESC"""),
                         hide_index=True, use_container_width=True)
        with b:
            st.subheader("Quarantined events")
            st.dataframe(query("SELECT event_id, reasons, quarantined_at FROM ops.quarantine ORDER BY quarantined_at DESC LIMIT 50"),
                         hide_index=True, use_container_width=True)
        st.subheader("Column-level lineage (latest run)")
        st.dataframe(query("""SELECT task_name, input_dataset, output_dataset, column_mapping, rows_written
                              FROM ops.lineage WHERE run_id = (SELECT run_id FROM ops.pipeline_runs
                                                               ORDER BY started_at DESC LIMIT 1)"""),
                     hide_index=True, use_container_width=True)

    st.caption(f"Last refreshed: {pd.Timestamp.now(tz='UTC'):%Y-%m-%d %H:%M:%S} UTC")


live_dashboard()
