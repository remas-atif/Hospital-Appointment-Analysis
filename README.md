# Hospital Appointment Analysis — End-to-End Data Pipeline

A containerized data engineering pipeline that generates, streams, ingests, validates, transforms, and analyzes hospital appointment data. The system uses Python, PostgreSQL, Prefect, Docker, and Streamlit to build an end-to-end data pipeline with an interactive dashboard.

## Architecture

| Lifecycle Stage | Implementation | Code |
|---|---|---|
| 1. Data Generation | Generates appointment events and replays them as a real-time WebSocket stream. | `producer/server.py` |
| 2. Data Ingestion | Collects incoming events, manages checkpoints, handles retries, and stores data in PostgreSQL. | `pipeline/pipeline/ingest.py`, `flow.py` |
| 3. Data Transformation | Cleans, normalizes, validates, and transforms appointment records. | `pipeline/pipeline/transform.py`, `schemas.py`, `sql/` |
| 4. Data Serving | Provides an interactive dashboard with KPIs, charts, and filters. | `dashboard/app.py` |

## Technology Stack

- Python
- PostgreSQL
- Prefect
- Docker
- Streamlit
- Plotly
- Pandera
- WebSocket

## Project Structure

```text
Hospital-Appointment-Analysis/
│
├── producer/
│   ├── server.py
│   └── Dockerfile
│
├── pipeline/
│   └── pipeline/
│       ├── config.py
│       ├── db.py
│       ├── flow.py
│       ├── ingest.py
│       ├── schemas.py
│       ├── tracking.py
│       └── transform.py
│
├── dashboard/
│   ├── app.py
│   └── Dockerfile
│
├── sql/
│   ├── 00_schema.sql
│   ├── 10_upsert_clinic.sql
│   ├── 11_upsert_kaggle.sql
│   ├── 20_marts.sql
│   └── 21_refresh_daily_kpis.sql
│
└── tests/
```

## Data Privacy

Personal and sensitive patient information is excluded from the public repository to protect data privacy.

## Project Objective

The main objective is to build a reliable and automated data engineering pipeline that transforms raw hospital appointment records into structured, validated, and useful analytical data for monitoring and decision-making.
