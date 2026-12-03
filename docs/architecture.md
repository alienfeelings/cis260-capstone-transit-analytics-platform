# MBTA Transit Analytics Platform — Technical Architecture

> **Audience:** Data engineers, backend developers, and project maintainers.  
> **Scope:** The verified Docker-based capstone architecture as of December 2026.  
> **Related documentation:** [Project README](../README.md) · [Docker operations](docker_operations.md)

## 1. Purpose and system boundaries

The MBTA Transit Analytics Platform combines two independently operated data paths:

1. **Real-time observations:** MBTA V3 API responses are collected as timestamped JSON snapshots, published to Kafka, transformed by a consumer, persisted in PostgreSQL, and queried by Streamlit.
2. **Static reference data:** An Airflow DAG downloads and validates the MBTA GTFS archive, stages it, and can replace the static PostgreSQL GTFS tables only when explicit refresh safeguards allow it.

The system is developed on **Windows 11**, with application PostgreSQL (`mbta_pipeline`) running on Windows. **Docker Compose** manages Kafka, the consumer, Streamlit, and Airflow 3.4.0 (including a **separate** PostgreSQL database for Airflow metadata). The real-time collector is a manually profiled Docker service. In the tested workflow, the Kafka producer is launched separately from the Windows Python environment.

### Logical component diagram

```mermaid
flowchart TD
    API[MBTA V3 API<br/>vehicles / predictions / alerts] --> COL[Python collectors<br/>manual Docker profile]
    COL --> RAW[(Timestamped JSON snapshots<br/>data/raw/*)]
    RAW --> PROD[Python Kafka producer<br/>separate execution step]
    PROD --> K[(Kafka broker<br/>three MBTA topics)]
    K --> CON[Python consumer<br/>transform + deduplicate]
    CON --> OBS[(Windows PostgreSQL<br/>real-time observation tables)]
    CON --> TRACK[(Windows PostgreSQL<br/>kafka_processed_messages)]
    OBS --> DASH[Streamlit analytics dashboard]

    GTFS[MBTA GTFS ZIP] --> DAG[Airflow GTFS DAG<br/>scheduled validation]
    DAG --> STAGE[(Run-specific GTFS staging<br/>data/gtfs_staging)]
    STAGE --> STATIC[(Windows PostgreSQL<br/>routes / stops / trips / stop_times)]
    STATIC --> DASH
    AIRDB[(Airflow metadata PostgreSQL<br/>Docker named volume)] -.stores runs and task state.-> DAG
    DAG --> STATE[(Windows PostgreSQL<br/>mbta_gtfs_feed_state)]
```

**Important:** The collector's snapshot creation and the host-side producer's Kafka publication are separate operations in the integration tests. Do not document them as one automatically scheduled transaction unless the source code and deployment are changed to make that true.

## 2. Runtime components and responsibilities

| Component | Implementation / entry point | Responsibility |
|---|---|---|
| Real-time collectors | `ingestion/realtime/vehicles.py`, `predictions.py`, `alerts.py` | Request MBTA API data and write timestamped JSON snapshots. |
| Collector orchestration | Docker Compose `collector` service (manual profile) | Runs the collection workflow as configured by its image/command. |
| Kafka producer | `streaming/producer.py` | Publishes observation messages to the three Kafka topics. |
| Kafka broker | Docker Compose `kafka` service | Stores ordered topic partitions and consumer-group offsets. |
| Kafka consumer | `streaming/consumer.py` | Subscribes, transforms, loads observations, tracks processed Kafka positions, and commits offsets. |
| Transformation/load modules | `transformations/{vehicles,predictions,alerts}_transform.py` | Normalize records and load them into PostgreSQL using `COPY`. |
| Application database | Windows PostgreSQL `mbta_pipeline` | Stores GTFS reference data, real-time observations, feed state, and Kafka message tracking. |
| Dashboard | `dashboard/app.py`, Docker Compose `dashboard` | Queries PostgreSQL and renders transit analytics. |
| GTFS orchestration | `airflow/dags/mbta_gtfs_refresh.py` | Downloads, validates, stages, conditionally refreshes, verifies, and prunes GTFS snapshots. |
| Airflow services | `airflow-api-server`, `airflow-dag-processor`, `airflow-scheduler`, `airflow-db` | Expose UI/API, parse DAGs, schedule work, and store Airflow operational metadata. |

Two additional DAG files are tracked: `airflow/dags/mbta_snapshot_validation.py` and `airflow/dags/mbta_static_validation.py`. Their exact schedules and current behavior should be checked in source before describing them as active production workflows. The main eight-task DAG verified in the Docker migration is `mbta_gtfs_refresh`.

## 3. Real-time data flow

### 3.1 Acquisition and raw snapshot layer

The collection modules retrieve the MBTA V3 `/vehicles`, `/predictions`, and `/alerts` resources (the project's real-time collection is primarily Red Line-focused). Raw responses are saved under:

```text
data/raw/vehicles/
data/raw/predictions/
data/raw/alerts/
```

These files provide a local record of source responses and a boundary between API collection and message publication. They are bind-mounted from the host so they survive collector-container recreation.

### 3.2 Kafka publication and consumption

The producer publishes to:

| Kafka topic | Observation type | Destination table |
|---|---|---|
| `mbta-vehicles` | Vehicle position | `vehicle_positions` |
| `mbta-predictions` | Prediction | `predictions` |
| `mbta-alerts` | Service alert | `alerts` |

The consumer subscribes using consumer group `mbta-realtime-consumer` and **disables automatic offset commits**. The pipeline runs with a single-broker Kafka installation; the verified MBTA topics have one partition each. The consumer's position is held by Kafka, not by the Streamlit application.

**Networking:** Docker clients use `kafka:29092`; the Windows-hosted producer uses `localhost:9092`. This dual-listener design permits both host and container clients to reach the same broker.

### 3.3 Transformation and persistence

On receipt of a valid message, `consumer.py` selects the corresponding transformation/load function. The transformation layer normalizes fields, and the loader uses PostgreSQL's `COPY` mechanism to insert observations efficiently.

The application database runs outside Docker on Windows. From containers, the database is accessed through `host.docker.internal:5432`; host-side Python uses the configured Windows PostgreSQL address. Connection credentials come from environment configuration, not hard-coded source values.

## 4. Delivery guarantees and idempotency

### 4.1 Transaction boundary

The consumer follows this order for a valid, transformed Kafka message:

```text
Receive message (topic, partition, offset)
  ↓
Begin PostgreSQL transaction
  ↓
INSERT position into kafka_processed_messages
  ON CONFLICT DO NOTHING RETURNING message_offset
  ↓
If position is new: COPY observation into target table
If position exists: skip observation COPY
  ↓
COMMIT PostgreSQL transaction
  ↓
COMMIT Kafka offset synchronously
```

`kafka_processed_messages` has primary key **`(topic, partition_id, message_offset)`**. The tracking insert and observation `COPY` execute in **one PostgreSQL transaction**. If the load fails, the transaction rolls back and the consumer does not commit the Kafka offset for that message. This avoids recording a message as processed without also persisting its observation.

### 4.2 Crash and retry behavior

| Failure point | Expected recovery behavior |
|---|---|
| Before PostgreSQL commit | PostgreSQL rolls back uncommitted work; Kafka message remains eligible for retry. |
| After PostgreSQL commit, before Kafka offset commit | Kafka may redeliver the same message; the tracking primary key causes observation loading to be skipped. |
| After Kafka offset commit | The group resumes after the committed message. |

**Guarantee boundary:** The mechanism provides replay protection for a **specific Kafka topic/partition/offset** processed under the new logic. It does **not** remove identical business observations published as *new* Kafka messages with different offsets, and it does not retroactively register messages processed before the tracking table was introduced. It is not a claim of end-to-end exactly-once delivery.

Invalid messages may follow separate handling/offset-commit branches in the consumer; see `streaming/consumer.py` for the current classification and error policy.

### 4.3 Verified replay test

A controlled test reset the `mbta-alerts` partition 0 consumer-group position from 21 to 20. After restart, the consumer reported:

```text
Skipped previously processed Kafka message:
topic=mbta-alerts partition=0 offset=20
```

The committed group offset returned to 21 with zero lag. The alert-table row count remained **47**, and the tracking key remained present exactly once. This demonstrates replay protection in the tested scenario.

## 5. Application data model

### 5.1 Observation tables

| Table | Surrogate primary key | MBTA source ID | Collection timestamp |
|---|---|---|---|
| `vehicle_positions` | `vehicle_position_id` | `vehicle_id` | `collected_at` |
| `predictions` | `prediction_observation_id` | `prediction_id` | `collected_at` |
| `alerts` | `alert_observation_id` | `alert_id` | `collected_at` |

Surrogate primary keys distinguish stored rows, while MBTA identifiers can recur in different observations across time. The observation tables have no additional `UNIQUE` constraints in the verified schema. The processing-position table enforces uniqueness for Kafka replay; it is not an observation-content uniqueness constraint.

### 5.2 Static GTFS reference tables

Static tables: `routes`, `stops`, `trips`, and `stop_times`. Verified foreign keys:

```text
trips.route_id           → routes.route_id
stop_times.trip_id       → trips.trip_id
stop_times.stop_id       → stops.stop_id
```

The real-time observation tables do **not** enforce foreign keys to the static tables. This is intentional to preserve observations when the real-time feed refers to trips absent from the current static GTFS snapshot.

### 5.3 Known reference-data exception

The December 2 integration audit found that all populated **route** and **stop** references matched current GTFS tables, but some **trip** IDs did not. Recent unmatched IDs included `ADDED-...` and `NONREV-...` prefixes (e.g., `ADDED-1585124776`, `NONREV-1580846464`). These may represent operationally added or non-revenue trips, so a missing static join is not by itself evidence of data corruption. Use explicit feed metadata when available rather than treating ID prefixes as authoritative classifications.

## 6. Static GTFS orchestration with Airflow

The verified main DAG is `mbta_gtfs_refresh`, configured for **14:00 UTC daily**, with `catchup=False` and `max_active_runs=1`. Its eight tasks run in sequence:

1. **`download_and_stage_gtfs`** — Download official GTFS ZIP, validate archive contents, and publish a run-specific snapshot with hashes and a manifest.
2. **`validate_sources`** — Verify required CSV files, required columns, row counts, and manifest fingerprints.
3. **`check_feed_freshness`** — Compare GTFS file fingerprints with `public.mbta_gtfs_feed_state` to classify the feed as new, already validated, or already committed.
4. **`check_refresh_safety`** — Compare incoming row counts to current tables and record significant decreases requiring explicit approval.
5. **`test_staging_load`** — When needed, `COPY` into temporary tables, validate row counts and relationships, roll back the test load, and commit validation metadata separately.
6. **`refresh_gtfs`** — Normally skip live replacement (`RUN_REFRESH=False`); when deliberately approved, replace static GTFS data within a PostgreSQL transaction and update committed-feed state atomically.
7. **`verify_database`** — Verify the expected database state based on the run's refresh status.
8. **`cleanup_gtfs_staging`** — Prune eligible old run-specific staging directories only after database verification; respect cleanup dry-run mode.

### Controls and guardrails

The Docker-tested development configuration uses:

```python
RUN_REFRESH = False
APPROVE_LARGE_DECREASE = False
APPROVED_ARCHIVE_SHA256 = None
STAGING_CLEANUP_DRY_RUN = True
```

A **validation-only** run can still download files, perform a temporary staging test, and update feed-validation metadata; it does not mean that *nothing* is written anywhere. A live refresh requires deliberate configuration and verification of the current DAG's approval logic. Always inspect the actual source before authorizing a live run.

GTFS staging is located under `data/gtfs_staging/airflow_runs/` using per-run directories. Its persistent state and cleanup policies are distinct from Airflow's **metadata database**, which records DAG and task execution state.

## 7. Deployment, state ownership, and recovery

The default `docker compose up -d` starts seven services: `kafka`, `consumer`, `dashboard`, `airflow-db`, `airflow-api-server`, `airflow-dag-processor`, and `airflow-scheduler`. The `collector` uses a manual profile; `airflow-init` uses a setup-only profile. For operational commands, see [Docker operations](docker_operations.md).

| State | Owner / location | Persistence |
|---|---|---|
| Kafka broker data and committed offsets | `mbta-kafka-data` at `/tmp/kraft-combined-logs` | Named volume |
| Airflow metadata / task history | `mbta-airflow-db-data` at `/var/lib/postgresql/data` | Named volume |
| Airflow auth and logs | Compose-managed Airflow volumes | Named volumes |
| Raw MBTA responses | `data/raw/` | Host bind mount |
| Run-specific GTFS source snapshots | `data/gtfs_staging/` | Host bind mount |
| Real-time and static application data | Windows PostgreSQL `mbta_pipeline` | Windows-managed database storage |

**Recovery evidence:** The consumer restarted and rejoined its group with unchanged offsets and counts. Kafka broker restart preserved topics and offsets. A full Compose shutdown/recreation preserved persistent data and Airflow DAG history. Those tests are evidence for the verified local deployment, not proof that a disk failure or lost host volume can be recovered without separate backups.

## 8. Security and environment assumptions

- Environment secrets (`.env`, `.env.airflow`) must remain outside Git. The Windows environment config selects both Compose files for normal startup.
- The application database on Windows and Airflow's metadata PostgreSQL container are **different databases with different purposes**.
- Airflow's Simple Auth Manager is suitable for this local capstone setup, **not production-grade authentication**. The generated credentials must be protected.
- Exposed development ports include Streamlit `8501`, Airflow `8081`, and Kafka host listener `9092` (subject to actual Compose port binds).
- PostgreSQL persistence, local volumes, and successful restarts do **not** replace a formal backup/restore strategy.

## 9. Test evidence and limitations

| Test | Verified observation |
|---|---|
| Real-time end-to-end ingestion | PostgreSQL count increased by **6 vehicle**, **176 prediction**, and **2 alert** observations; Kafka topic offset increases matched. |
| Consumer lag | All three topics reached zero lag after ingestion. |
| Database quality | No missing source IDs/collection times or invalid vehicle coordinates/speeds/bearings in the checked sample. |
| Static GTFS reference data | After approved refresh: **402 routes**, **10,332 stops**, **89,594 trips**, **2,335,272 stop times**. |
| Streamlit integration | Latest displayed observation timestamps matched PostgreSQL. |
| Airflow integration | All eight main DAG tasks succeeded in a Docker scheduler-driven run. |
| Restart/recovery | Consumer, Kafka broker, and full Compose restart tests passed. |
| Kafka message replay | A known alert message at offset 20 was skipped on replay; no extra alert row was inserted. |

**Boundaries to revisit before production use:** Host-managed application PostgreSQL; local development authentication; single Kafka broker; separate/manual producer invocation; absence of content-level deduplication across different Kafka offsets; special-service trip IDs absent from static GTFS; and backup/restore, alerting, and automated failure-injection coverage.

## 10. Source of truth and maintenance

- **Code and Compose files are authoritative** for service commands, environment variables, and runtime behavior. This document describes the verified state at the time of writing.
- Core sources: `compose.yaml`, `compose.airflow.yaml`, `streaming/consumer.py`, `streaming/producer.py`, `dashboard/app.py`, `database/schema.sql`, `transformations/`, and `airflow/dags/mbta_gtfs_refresh.py`.
- Before editing architecture claims, reconcile this document with Git-tracked source, and run `git diff -- docs/architecture.md` to review changes.
- Operational command references belong in [Docker operations](docker_operations.md), not duplicated in detail here.
