# Hospital Appointment Intelligence — Event-Driven Data Engineering & Analytics

An end-to-end data engineering project designed to transform heterogeneous hospital appointment records into reliable, structured, and analytics-ready information. The system combines event-based data streaming, automated orchestration, source-aware transformation, strict data validation, relational storage, and interactive business intelligence.

Rather than treating appointment datasets as static tables, this project simulates a continuously evolving data environment in which booking events and appointment outcomes are delivered, processed, validated, and reflected in analytical outputs through a controlled pipeline.

---

# 1. Project Vision

Hospital appointment data contains valuable operational information, but different sources often use inconsistent structures, identifiers, timestamps, and status definitions.

This project addresses these challenges through a modular data engineering architecture that:

- Converts static appointment datasets into chronological event streams.
- Supports incremental ingestion with persistent checkpoints.
- Preserves source identity throughout the entire processing lifecycle.
- Applies source-specific transformation and validation rules.
- Separates invalid records from accepted analytical data.
- Maintains a normalized relational database.
- Calculates daily and rolling performance indicators incrementally.
- Provides interactive visual analytics and operational monitoring.

The main objective is to demonstrate how a reliable data pipeline can move from raw heterogeneous records to trustworthy analytical information.

# 2. System Architecture

The architecture is organized into four interconnected processing stages, supported by PostgreSQL storage and Prefect orchestration.

![System Architecture](docs/architecture.png)

| Component | Main Responsibility | Implementation |
|---|---|---|
| Event Producer | Generates and distributes chronological appointment events. | `producer/server.py` |
| Ingestion Engine | Retrieves events, manages offsets, checkpoints, and database landing. | `pipeline/pipeline/ingest.py` |
| Transformation Engine | Normalizes records, validates data, handles quarantine, and updates historical state. | `pipeline/pipeline/transform.py` |
| Analytical Storage | Maintains raw events, relational entities, operational metadata, and analytical aggregates. | PostgreSQL + `sql/` |
| Orchestration | Coordinates execution, dependencies, retries, and scheduled processing. | `pipeline/pipeline/flow.py` |
| BI Layer | Presents operational KPIs, analytical patterns, and pipeline monitoring. | `dashboard/app.py` |

## 2.1 Architectural Principles

The system follows several important engineering principles:

**Source Isolation:** Different datasets retain their individual identities and are processed using source-specific transformation rules.

**Incremental Processing:** New events are processed from saved stream positions instead of repeatedly loading the complete datasets.

**Idempotency:** Reprocessing previously received events does not create duplicate database records.

**Data Quality Enforcement:** Invalid records are quarantined, while suspicious but potentially valid records are retained with quality warnings.

**Operational Traceability:** Pipeline execution, task results, data lineage, and quality checks are recorded for monitoring.

**Separation of Concerns:** Event generation, ingestion, transformation, storage, and visualization are implemented as independent components.

---

# 3. Data Sources and Provenance

The project uses two appointment datasets with different characteristics to evaluate the pipeline's ability to handle heterogeneous data.

## 3.1 Source Comparison

| Attribute | Clinic Dataset | Kaggle Dataset |
|---|---|---|
| Source Identifier | `clinic` | `kaggle` |
| Dataset Type | Synthetic outpatient clinic | Real, anonymized appointments |
| Appointments | 111,488 | 110,527 |
| Patients | 36,697 | 62,299 |
| Additional Records | 104,360 appointment slots | 81 neighbourhoods |
| Appointment Period | 2015–2024 | April–June 2016 |
| Main Purpose | Operational and engineering analysis | Appointment attendance analysis |

**Clinic Dataset**

The clinic source consists of three related CSV files:

- `appointments.csv`
- `patients.csv`
- `slots.csv`

It provides appointment scheduling information, patient attributes, slot availability, appointment outcomes, waiting times, and visit durations.

**Kaggle Dataset**

The second source is the Medical Appointment No Shows dataset from Vitória, Brazil.

Source: [Medical Appointment No Shows — Kaggle](https://www.kaggle.com/datasets/joniarroba/noshowappointments)

It contains appointment scheduling information, patient characteristics, SMS reminder information, neighbourhoods, and attendance outcomes.

## 3.2 Data Provenance and Analytical Separation

The two datasets are not treated as one interchangeable population.

They differ in origin, time period, data characteristics, and analytical reliability.

To preserve their identity:

- Each record retains its original source identifier.
- Patient and appointment identifiers are prefixed using `C-` and `K-`.
- Source-specific transformations are applied independently.
- Dashboard filters allow users to analyze each source separately.

The synthetic clinic dataset is primarily useful for testing operational workflows, appointment scheduling, cancellations, and waiting-time metrics.

The real anonymized Kaggle dataset provides a more appropriate basis for exploring attendance-related patterns.

**Dataset licensing:** Original dataset redistribution terms must be verified from their respective source pages before publishing or redistributing the raw files.

---

# 4. Stage 1 — Event Generation and Streaming Infrastructure

**Main implementation:** `producer/server.py`

The first stage transforms static appointment records into a simulated real-time event stream using WebSocket communication.

## 4.1 Event Generation Model

An appointment can generate up to two separate events:

| Event Type | Description |
|---|---|
| `appointment_booked` | Represents the original booking action and initially carries a scheduled status. |
| `appointment_outcome` | Represents the appointment outcome, such as attended, no-show, or cancelled. |

The producer constructs nested JSON event payloads containing appointment, patient, scheduling, and visit information.

## 4.2 Chronological Event Ordering

Events are sorted using:

1. Event timestamp.
2. Event type, prioritizing booking events.
3. Event identifier.

This produces a deterministic sequence and assigns each event a stable stream offset.

The offset represents the event's position within its channel and enables consumers to resume processing from a previously recorded position.

## 4.3 Simulated Real-Time Replay

A persistent replay clock controls when events become available.

The producer uses:

- `INITIAL_BACKLOG`: Number of events available at startup.
- `EMIT_RATE_PER_SEC`: Number of additional events made available per second.
- `STATE_DIR`: Persistent storage for the replay clock state.

Default behavior:

| Setting | Default |
|---|---:|
| Initial backlog | 2,000 events |
| Event availability rate | 2 events/second |
| Maximum batch | 5,000 events |
| Maximum connections | 10 |

The replay clock is persisted so restarting the producer does not reset the stream to its beginning.

## 4.4 WebSocket Communication Protocol

The producer exposes a pull-based WebSocket interface:

`ws://<host>:8765/<channel>?from=<offset>&limit=<n>`

The consumer requests a specific channel, starting offset, and maximum batch size.

The producer responds with structured JSON messages:

- `event`: Contains the event payload and its offset.
- `end`: Indicates the next available offset and stream statistics.
- `error`: Reports invalid requests or request-limit violations.

## 4.5 Stream Protection

The producer applies configurable fair-use controls:

- Maximum batch size.
- Per-connection sending rate.
- Maximum concurrent connections.
- Request validation and error responses.

These controls help prevent excessive requests and protect the streaming service.

---

# 5. Stage 2 — Automated Ingestion and Orchestration

**Main implementation:**
- `pipeline/pipeline/ingest.py`
- `pipeline/pipeline/flow.py`
- `pipeline/pipeline/config.py`
- `pipeline/pipeline/tracking.py`

This stage continuously retrieves events from the producer and stores them in PostgreSQL while maintaining processing continuity.

## 5.1 Prefect Workflow

Prefect 3 manages the pipeline execution through a scheduled workflow.

The default schedule is every 15 minutes.

The workflow follows this dependency structure:

```text
ensure_schema
     |
     ├── clinic ingestion
     |       |
     |       └── clinic transformation
     |                  |
     |                  └── clinic quality checks
     |
     └── kaggle ingestion
             |
             └── kaggle transformation
                        |
                        └── kaggle quality checks
```

Each transformation task depends on successful completion of its corresponding ingestion task.

## 5.2 Incremental Ingestion

The ingestion engine reads the last successfully recorded offset from:

`ops.ingestion_state`

Instead of restarting from the first event, the consumer requests only the next available batch.

This approach reduces unnecessary data retrieval and supports recovery after interruptions.

## 5.3 Transactional Checkpointing

A key reliability mechanism is the atomic checkpoint process.

Every 500 events by default:

1. The received events are inserted into `raw.events`.
2. The next stream offset is updated.
3. Both operations are committed within the same database transaction.

This prevents the checkpoint from advancing independently of the corresponding event insertion.

## 5.4 Duplicate Prevention

The raw event table uses `event_id` as its primary key.

Insertion uses:

`ON CONFLICT (event_id) DO NOTHING`

This ensures repeated event delivery does not create duplicate landing records.

## 5.5 Network Recovery and Retry Strategy

The ingestion process includes:

- WebSocket connection timeouts.
- Message reception timeouts.
- Persistent stream offsets.
- Progressive database checkpoints.
- PostgreSQL advisory locks to prevent concurrent ingestion of the same channel.
- Automated retry handling through Prefect.

The default retry configuration uses three retries with increasing delays:

`10 seconds → 30 seconds → 60 seconds`

## 5.6 Privacy Protection

The clinic source includes a patient name field in its original event payload.

The ingestion layer explicitly removes:

`appointment.patient.name`

before inserting the event into PostgreSQL.

This provides an additional data-minimization step before records enter the raw storage layer.

---

# 6. Stage 3 — Data Transformation, Validation and Historical State Management

**Main implementation:**
- `pipeline/pipeline/transform.py`
- `pipeline/pipeline/schemas.py`
- `pipeline/pipeline/db.py`
- `sql/10_upsert_clinic.sql`
- `sql/11_upsert_kaggle.sql`
- `sql/21_refresh_daily_kpis.sql`

This stage converts nested event payloads into structured relational records and applies data-quality rules before analytical loading.

## 6.1 JSON Flattening

Incoming events contain nested structures.

The transformation process uses `pandas.json_normalize` to flatten these structures into tabular records.

This makes it possible to apply consistent type conversion, cleaning, and validation operations.

## 6.2 Source-Specific Normalization

The two sources have different column names, data types, and status representations.

Separate preparation functions handle each source:

- `prepare_clinic()`
- `prepare_kaggle()`

The transformation process standardizes:

- Appointment identifiers.
- Patient identifiers.
- Appointment dates and timestamps.
- Patient attributes.
- Appointment statuses.
- Scheduling intervals.
- Lead-time calculations.
- Source-specific fields.

For example, the Kaggle field `No-show` is mapped as follows:

| Original Value | Standardized Status |
|---|---|
| `Yes` | `no_show` |
| `No` | `attended` |

Misspelled source columns such as `Hipertension` and `Handcap` are also mapped into standardized field names.

## 6.3 Derived Attributes

The transformation process calculates additional analytical attributes.

One important example is:

`lead_days = appointment_date - scheduled_at`

This measures the number of days between appointment booking and the appointment date.

The resulting attribute supports analysis of the relationship between booking lead time and attendance outcomes.

## 6.4 Pandera Data Contracts

Pandera provides source-specific DataFrame validation schemas.

Validation includes:

- Expected column types.
- Allowed categorical values.
- Identifier format checks.
- Valid age ranges.
- Non-negative lead times.
- Appointment and booking date consistency.
- Cross-column logical relationships.

Examples include:

- An attended appointment must have a check-in time.
- Non-attended appointments must not contain visit-time information.
- Patient age must be consistent with the date of birth.
- Clinic lead days must match the scheduling interval.
- Patients must have been born before the appointment date.

## 6.5 Quarantine and Data Quality Monitoring

Invalid records are not silently discarded.

Instead, they are stored in:

`ops.quarantine`

The system records the event identifier and the specific validation failures.

Suspicious but potentially valid records are handled separately through warning-level data-quality results in:

`ops.dq_results`

If the invalid-record ratio exceeds the configured threshold of 5%, the transformation process raises a `DataQualityError`.

This prevents a significantly corrupted batch from being treated as a successful processing result.

## 6.6 Database Loading and Historical Updates

Valid records are bulk-loaded into temporary staging tables using PostgreSQL `COPY`.

Source-specific SQL scripts then update the normalized relational model.

The implementation supports:

- Dimension loading.
- Patient and slot updates.
- Appointment fact updates.
- Status history insertion.
- Duplicate prevention.
- Protection against older events overwriting newer appointment states.

The latest event timestamp is used to determine whether an appointment record should be updated.

## 6.7 Incremental KPI Aggregation

The system maintains daily analytical indicators in:

`mart.daily_kpis`

Instead of recalculating the entire historical dataset, only the affected date range and the following six days are refreshed.

The additional six days are necessary because the rolling seven-day calculation depends on the preceding six days.

This improves processing efficiency while maintaining correct historical aggregates.

---

# 7. PostgreSQL Storage Architecture

The database is organized into four logical schemas.

| Schema | Purpose |
|---|---|
| `raw` | Stores received event payloads in JSONB format. |
| `core` | Contains the normalized relational model. |
| `mart` | Provides analytical views and precomputed KPIs. |
| `ops` | Maintains ingestion state, execution history, lineage, and data-quality information. |

## 7.1 Relational Model

The core database contains seven main relational tables:

- `data_sources`
- `insurers`
- `neighbourhoods`
- `patients`
- `slots`
- `appointments`
- `appointment_status_history`

The design uses primary keys, foreign keys, unique constraints, and validation checks to maintain data integrity.

![Entity Relationship Diagram](docs/er_diagram.png)

## 7.2 Operational Metadata

The operational schema provides visibility into pipeline behavior through:

- `ops.ingestion_state`
- `ops.pipeline_runs`
- `ops.task_runs`
- `ops.lineage`
- `ops.dq_results`
- `ops.quarantine`

These tables support execution monitoring, recovery, auditing, and troubleshooting.

---

# 8. Stage 4 — Interactive Analytics and Data Serving

**Main implementation:** `dashboard/app.py`

The final stage presents processed appointment information through an interactive Streamlit dashboard powered by Plotly.

The dashboard reads the analytical and operational database layers and refreshes automatically every 30 seconds by default.

## 8.1 Key Performance Indicators

The overview section presents six primary metrics:

1. Total appointments.
2. Attended appointments.
3. No-show appointments.
4. Cancelled appointments.
5. No-show rate.
6. Average waiting time in the clinic.

The no-show rate is calculated using decided appointments:

`No-show Rate = No-shows / (Attended + No-shows) × 100`

## 8.2 Interactive Filtering

Users can explore appointment information using six filters:

- Data source.
- Appointment date range.
- Sex.
- Age group.
- Weekday.
- Appointment status.

The selected filters are applied to analytical queries to support focused comparisons.

## 8.3 Analytical Visualizations

The dashboard includes several analytical views:

| Visualization | Analytical Purpose |
|---|---|
| Monthly Appointment Distribution | Examines appointment volume over time. |
| Appointment Status Distribution | Compares attended, no-show, cancelled, and other statuses. |
| Rolling Seven-Day No-Show Rate | Tracks short-term changes in attendance behavior. |
| Weekday Analysis | Identifies busy weekdays and their no-show rates. |
| Appointment Hour Analysis | Examines clinic appointment scheduling patterns. |
| Lead-Time Analysis | Evaluates attendance patterns according to booking lead time. |
| Age and Sex Analysis | Explores differences across demographic groups. |
| SMS Reminder Analysis | Examines attendance patterns according to reminder status. |
| Neighbourhood Analysis | Compares appointment activity across locations. |

The Kaggle source does not contain meaningful appointment-time information, so hourly analysis is based on the clinic source.

## 8.4 Pipeline Monitoring

A separate monitoring section provides visibility into:

- Current ingestion offsets.
- Recent pipeline executions.
- Task execution status.
- Data-quality results.
- Quarantined events.
- Column-level data lineage.

This connects the analytical dashboard with the operational performance of the data pipeline.

---

# 9. Data Quality Findings and Analytical Insights

The following results are documented from the completed pipeline execution, which processed 443,889 events.

## 9.1 Data Quality Challenges

The pipeline identified several source-data issues.

| Data Issue | Detection and Handling |
|---|---|
| Patient identifiers converted into scientific notation | Pandera validation and quarantine. |
| Impossible patient ages | Range validation and quarantine. |
| Appointment dates preceding booking dates | Lead-time validation and quarantine. |
| Missing appointment times | Retained as NULL with a quality warning. |
| Non-binary handicap values | Retained as levels 0–4 with a warning. |
| Inconsistent column spelling | Standardized during transformation. |
| Possible duplicate bookings | Detected and flagged through historical SQL checks. |
| Unusual waiting times | Retained and flagged for investigation. |

## 9.2 Attendance Patterns

The completed analysis identified several patterns in the real Kaggle dataset.

| Analytical Dimension | Observed Result |
|---|---|
| Overall No-Show Rate | 20.2% |
| Same-Day Booking | 4.6% no-show rate |
| 1–7 Days Lead Time | 24.1% no-show rate |
| 8–14 Days Lead Time | 30.5% no-show rate |
| 31+ Days Lead Time | 33.0% no-show rate |
| Highest Age-Group No-Show Rate | 18–34 years: 24.0% |
| Lowest Age-Group No-Show Rate | 65+ years: 15.5% |

The results suggest that appointment lead time is an important factor associated with missed appointments in this dataset.

## 9.3 Important Analytical Limitation

The SMS analysis showed a 27.6% no-show rate among appointments with SMS reminders, compared with 16.7% among appointments without reminders.

However, SMS reminders were more frequently associated with appointments booked further in advance.

Therefore, these results indicate an association rather than proof that SMS reminders increase no-shows.

Similarly, the synthetic clinic dataset should not be used as the primary basis for conclusions about real patient attendance behavior.

These distinctions are important to avoid misleading analytical interpretations.

---

# 10. Testing and Verification

The project includes unit testing and operational verification.

The main unit-test file is:

`tests/test_transform.py`

Testing covers:

- Nested JSON flattening.
- Valid clinic and Kaggle event processing.
- Correct mapping of no-show labels.
- Detection of negative ages.
- Detection of malformed patient identifiers.
- Detection of appointments scheduled before booking dates.
- Quarantine behavior for invalid records.

Additional verification is supported through:

- Producer health and stream statistics.
- Offset continuity checks.
- Database uniqueness constraints.
- Pipeline execution tracking.
- Historical data-quality checks.
- Reprocessing and idempotency verification.

---

# 11. Technology Stack

| Technology | Role |
|---|---|
| Python 3.12 | Core application and processing logic |
| Pandas | Data manipulation and transformation |
| WebSockets | Event streaming communication |
| Prefect 3 | Workflow orchestration and scheduling |
| PostgreSQL 16 | Relational storage and analytical queries |
| Psycopg 3 | PostgreSQL connectivity |
| Pandera | Data validation and contracts |
| Streamlit | Interactive dashboard |
| Plotly | Data visualization |
| Docker | Service containerization |
| Pytest | Automated unit testing |
| SQL | Database modeling, upserts, and KPI aggregation |

---

# 12. Repository Structure

```text
Hospital-Appointment-Analysis/
│
├── producer/
│   ├── server.py
│   ├── Dockerfile
│   └── requirements.txt
│
├── pipeline/
│   ├── Dockerfile
│   ├── requirements.txt
│   └── pipeline/
│       ├── __init__.py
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
│   ├── Dockerfile
│   └── requirements.txt
│
├── sql/
│   ├── 00_schema.sql
│   ├── 10_upsert_clinic.sql
│   ├── 11_upsert_kaggle.sql
│   ├── 20_marts.sql
│   └── 21_refresh_daily_kpis.sql
│
├── tests/
│   └── test_transform.py
│
└── docs/
    ├── architecture.png
    ├── architecture.mmd
    ├── er_diagram.png
    ├── er_diagram.mmd
    ├── data_quality_and_provenance.md
    ├── DEMO_SCRIPT.md
    ├── screenshots/
    └── team/
```

Raw patient-level datasets and sensitive source files should be supplied locally rather than committed to the public repository.

---

# 13. Engineering Challenges and Design Decisions

Several design decisions were made to improve the reliability and analytical consistency of the system.

**1. Event-Based Processing Instead of Direct CSV Loading**

The producer converts static records into chronological events, allowing the ingestion system to simulate a continuous data source.

**2. Independent Source Processing**

Separate transformation logic prevents differences between the clinic and Kaggle datasets from being hidden by premature standardization.

**3. Transactional Checkpoints**

Event insertion and offset advancement occur in the same transaction, improving recovery after network interruptions.

**4. Quarantine Instead of Silent Data Loss**

Invalid records remain available for investigation, while valid records continue through the pipeline.

**5. Incremental Historical Aggregation**

Only affected KPI dates and their dependent rolling-window dates are recalculated.

**6. Operational Observability**

Pipeline metadata and column-level lineage provide information beyond the final dashboard metrics.

---

# 14. Future Improvements

Potential extensions include:

- Adding automated notifications for critical data-quality failures.
- Introducing more advanced anomaly detection.
- Expanding historical trend analysis.
- Implementing more detailed data lineage visualization.
- Adding automated integration testing across all services.
- Improving deployment configuration and environment management.
- Introducing additional appointment datasets for broader validation.

---

# 15. Conclusion

The Hospital Appointment Intelligence project demonstrates an integrated approach to building a data engineering solution that goes beyond basic data loading and visualization.

By combining controlled event replay, resilient ingestion, source-aware transformation, data-quality enforcement, relational modeling, incremental aggregation, and interactive monitoring, the project establishes a structured foundation for transforming appointment records into useful operational and analytical information.

The solution emphasizes not only the production of analytical results, but also the reliability, traceability, and quality of the data used to generate them.
