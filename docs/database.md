# MBTA Transit Analytics Platform — Database Design and Integrity

> **Audience:** Data engineers, backend developers, and project maintainers  
> **Application database:** PostgreSQL 18 on Windows, `mbta_pipeline`  
> **Scope:** Schema and behavior verified in the December 2026 integration tests. This is a design and operations reference, **not** a substitute for the authoritative `database/schema.sql` and deployed PostgreSQL catalog.  
> **Related:** [README](../README.md) · [Architecture](architecture.md) · [Docker operations](docker_operations.md)

## 1. Database boundaries and ownership

The platform uses **two distinct PostgreSQL databases**:

| Database | Where it runs | What it stores |
|---|---|---|
| `mbta_pipeline` | Windows host (PostgreSQL 18) | MBTA real-time observations, static GTFS reference tables, Kafka processed-message tracking, and GTFS feed fingerprints |
| Airflow metadata database | Docker service `airflow-db` (separate PostgreSQL container) | DAG runs, task states, scheduler and other Airflow metadata |

Applications running in Docker reach `mbta_pipeline` through `host.docker.internal:5432` and their configured credentials. Python commands running directly on Windows use the PostgreSQL address set for the Windows host. **The `airflow-db` container is not the MBTA application database.**

## 2. Logical data model

```mermaid
flowchart LR
    subgraph GTFS[Static GTFS reference tables]
        ROUTES[routes]
        STOPS[stops]
        TRIPS[trips]
        ST[stop_times]
        TRIPS -->|route_id FK| ROUTES
        ST -->|trip_id FK| TRIPS
        ST -->|stop_id FK| STOPS
    end

    subgraph RT[Real-time observation tables]
        VEH[vehicle_positions]
        PRED[predictions]
        ALERT[alerts]
    end

    K[(Kafka topics)] --> CON[Consumer / transformations]
    CON --> VEH
    CON --> PRED
    CON --> ALERT
    CON --> TRACK[kafka_processed_messages]
    AF[Airflow GTFS refresh] --> GTFS
    AF --> FEED[mbta_gtfs_feed_state]
```

The real-time tables contain route, stop, or trip *reference values*, but **do not have foreign-key constraints to the GTFS tables** in the verified schema. The diagram deliberately does not draw foreign-key lines from real-time observations to static GTFS.

## 3. Static GTFS reference tables

| Table | Purpose | Verified key/reference columns |
|---|---|---|
| `routes` | Routes and route metadata | `route_id` (`text`) |
| `stops` | Stops/stations | `stop_id` (`text`) |
| `trips` | Scheduled service trips | `trip_id` (`text`), `route_id` (`text`) |
| `stop_times` | Stops associated with trips and their sequence | `trip_id` (`text`), `stop_id` (`text`), `stop_sequence` (`integer`) |

**Verified foreign keys** (from the deployed PostgreSQL catalog):

| Child table | Child column | Parent table | Parent column | Constraint name |
|---|---|---|---|---|
| `trips` | `route_id` | `routes` | `route_id` | `fk_trips_route` |
| `stop_times` | `stop_id` | `stops` | `stop_id` | `fk_stop_times_stop` |
| `stop_times` | `trip_id` | `trips` | `trip_id` | `fk_stop_times_trip` |

The December 2026 live-refresh verification returned **402 routes, 10,332 stops, 89,594 trips, and 2,335,272 stop times**. Those are a historical checkpoint, not immutable target counts: the official feed can change.

**Schema completeness note:** The full definitions of columns, indexes, nullability, and primary keys for these four GTFS tables were not supplied in the audit output. Consult `database/schema.sql` or PostgreSQL's catalog for an authoritative DDL listing; do not infer a complete schema from the columns above.

## 4. Real-time observation tables

Observations represent events captured **over time**. A repeated `vehicle_id`, `prediction_id`, or `alert_id` at a *different* `collected_at` can be legitimate. Each table uses a generated or application-assigned surrogate row identifier as its primary key; its exact generation mechanism should be verified in `database/schema.sql`.

### 4.1 `public.vehicle_positions`

**Primary key:** `vehicle_position_id` (`bigint`, `NOT NULL`). **MBTA identifier:** `vehicle_id` (`text`, `NOT NULL`). **Collection time:** `collected_at` (`timestamptz`, `NOT NULL`).

| Column | PostgreSQL type | Nullable |
|---|---|---|
| `vehicle_position_id` | `bigint` | No |
| `vehicle_id` | `text` | No |
| `route_id` | `text` | Yes |
| `trip_id` | `text` | Yes |
| `stop_id` | `text` | Yes |
| `latitude` | `double precision` | Yes |
| `longitude` | `double precision` | Yes |
| `bearing` | `double precision` | Yes |
| `speed` | `double precision` | Yes |
| `direction_id` | `integer` | Yes |
| `current_status` | `text` | Yes |
| `current_stop_sequence` | `integer` | Yes |
| `occupancy_status` | `text` | Yes |
| `vehicle_updated_at` | `timestamptz` | Yes |
| `collected_at` | `timestamptz` | No |

### 4.2 `public.predictions`

**Primary key:** `prediction_observation_id` (`bigint`, `NOT NULL`). **MBTA identifier:** `prediction_id` (`text`, `NOT NULL`). **Collection time:** `collected_at` (`timestamptz`, `NOT NULL`).

| Column | PostgreSQL type | Nullable |
|---|---|---|
| `prediction_observation_id` | `bigint` | No |
| `prediction_id` | `text` | No |
| `route_id` | `text` | Yes |
| `trip_id` | `text` | Yes |
| `stop_id` | `text` | Yes |
| `vehicle_id` | `text` | Yes |
| `arrival_time` | `timestamptz` | Yes |
| `departure_time` | `timestamptz` | Yes |
| `arrival_uncertainty` | `integer` | Yes |
| `departure_uncertainty` | `integer` | Yes |
| `direction_id` | `integer` | Yes |
| `stop_sequence` | `integer` | Yes |
| `status` | `text` | Yes |
| `schedule_relationship` | `text` | Yes |
| `collected_at` | `timestamptz` | No |

### 4.3 `public.alerts`

**Primary key:** `alert_observation_id` (`bigint`, `NOT NULL`). **MBTA identifier:** `alert_id` (`text`, `NOT NULL`). **Collection time:** `collected_at` (`timestamptz`, `NOT NULL`).

| Column | PostgreSQL type | Nullable |
|---|---|---|
| `alert_observation_id` | `bigint` | No |
| `alert_id` | `text` | No |
| `route_id` | `text` | Yes |
| `cause` | `text` | Yes |
| `effect` | `text` | Yes |
| `severity` | `integer` | Yes |
| `header` | `text` | Yes |
| `description` | `text` | Yes |
| `lifecycle` | `text` | Yes |
| `created_at` | `timestamptz` | Yes |
| `updated_at` | `timestamptz` | Yes |
| `collected_at` | `timestamptz` | No |
| `raw_json` | `jsonb` | Yes |

**Constraint finding:** The deployed observation tables have primary keys on their respective surrogate IDs. No additional `UNIQUE` constraints were reported by the December schema audit. In particular, the source ID alone is **not** a unique observation key.

## 5. Kafka replay protection: `public.kafka_processed_messages`

This table was introduced after the initial ingestion tests to protect against processing the **same Kafka message** again if PostgreSQL commits but the Kafka offset acknowledgement does not.

### 5.1 Table definition used during implementation

```sql
CREATE TABLE IF NOT EXISTS public.kafka_processed_messages (
    topic TEXT NOT NULL,
    partition_id INTEGER NOT NULL,
    message_offset BIGINT NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (topic, partition_id, message_offset)
);
```

The compound key identifies a Kafka record at one specific topic/partition/offset. The `processed_at` field records when PostgreSQL registered the message. This is not the MBTA collection timestamp.

### 5.2 Consumer transaction protocol

The current `streaming/consumer.py` implementation uses this order for a successfully transformed message:

1. Begin a PostgreSQL transaction (via the connection/cursor).
2. Attempt to insert `(topic, partition_id, message_offset)` with `ON CONFLICT DO NOTHING RETURNING message_offset`.
3. If the key is **new**, invoke the existing `COPY` loader for the corresponding observation table.
4. If the key **already exists**, skip the observation `COPY`.
5. Commit the **tracking row and any observation insert in one PostgreSQL transaction**.
6. Commit the Kafka message offset synchronously **after** the PostgreSQL commit.

Conceptual SQL for the tracking step:

```sql
INSERT INTO public.kafka_processed_messages
    (topic, partition_id, message_offset)
VALUES ($1, $2, $3)
ON CONFLICT (topic, partition_id, message_offset)
DO NOTHING
RETURNING message_offset;
```

This is a *conceptual* statement: the actual Python code uses `psycopg` `%s` parameters rather than `$1` placeholders.

**Failure behavior:** If `COPY` fails, rollback removes the tracking insert along with any attempted observation insert, so that message can be retried. If PostgreSQL commits but Kafka fails to commit the offset, the same message can be replayed; the tracking row prevents a second observation insert.

### 5.3 What this safeguard does *not* guarantee

- It prevents processing the **same Kafka record** twice, **not** two separately published records with identical MBTA content but different offsets.
- It does not retroactively track the historical messages processed before this table and consumer change.
- It is not a blanket claim of exactly-once delivery across the whole pipeline.
- The table must be retained with the data it protects. Deleting or truncating it can invalidate the replay safeguard for old Kafka offsets.
- An unrelated Kafka cluster/log reset that reuses topic/partition/offset identities would require an explicit recovery/migration plan.

### 5.4 Verified replay test

A controlled test rewound the consumer group `mbta-realtime-consumer` on `mbta-alerts`, partition `0`, from committed position **21** to message offset **20**. The consumer logged:

```text
Skipped previously processed Kafka message:
topic=mbta-alerts partition=0 offset=20
```

The consumer advanced back to committed position **21** with **zero lag**. The `alerts` table remained at **47 rows**, and the tracking key appeared **exactly once** after replay. This confirms the safeguard for the exercised scenario.

## 6. Persisted GTFS feed state: `public.mbta_gtfs_feed_state`

Airflow's main `mbta_gtfs_refresh` DAG uses this **application-database** table to distinguish feeds already validated from those already committed. The creation SQL was supplied in `step28F_feed_state.sql` during implementation.

| Column | Type | Purpose |
|---|---|---|
| `singleton_id` | `smallint` | Primary key, constrained to value `1` |
| `last_validated_hashes` | `jsonb` | Hashes of last successfully validated GTFS source files |
| `last_validated_at` | `timestamptz` | Timestamp of validation state |
| `last_validated_feed_version` | `text` | Feed version label associated with validation |
| `last_committed_hashes` | `jsonb` | Hashes of last committed GTFS feed |
| `last_committed_at` | `timestamptz` | Time of committed GTFS replacement |
| `last_committed_feed_version` | `text` | Feed version label associated with committed data |

`last_validated_hashes` and `last_committed_hashes` can differ: a feed may be validated without replacing production GTFS tables. The refresh DAG compares individual GTFS source-file fingerprints, not only the feed-version label.

An approved live refresh updates the static GTFS tables **and the committed fingerprint in one PostgreSQL transaction**. A dry-run staging load rolls back its temporary test inserts but can commit updated validation metadata separately.

## 7. Relationships, integrity, and exceptions

### 7.1 Verified audit results

| Audit | Observed result |
|---|---|
| Duplicate `(source_id, collected_at)` combinations | **0** groups in each real-time table at audit time |
| Missing/blank real-time source identifiers | **0** in all three tables at audit time |
| Missing/future collection timestamps | **0** in all three tables at audit time |
| Vehicle coordinate, speed, bearing validations | **0** exceptions in fields checked |
| Populated route references unmatched to `routes` | **0** across vehicles, predictions, and alerts |
| Populated stop references unmatched to `stops` | **0** for vehicles and predictions |
| Trip references unmatched to `trips` | **85 / 308** vehicle observations and **1,059 / 7,388** predictions in historical audit |

For the fresh December 2 collection batch, **6/6 vehicle trip references** and **176/176 prediction trip references** were unmatched. Observed examples were `ADDED-1585124776` and `NONREV-1580846464`. These could be operationally added or non-revenue service identifiers, but their prefixes alone are not definitive classification. They were retained rather than deleted or constrained away.

**Interpretation:** An unmatched `trip_id` in an observation is a **missing join to the current static snapshot**, not by itself a violation of an enforced foreign key. It may represent a special-service trip or a timing difference between live and static feeds. Evaluate using the relevant feed and collection timestamps before classifying it as bad data.

### 7.2 Useful read-only integrity queries

**Counts and latest collection times:**

```sql
SELECT 'vehicle_positions' AS table_name, COUNT(*) AS records,
       MAX(collected_at) AS latest_collection
FROM public.vehicle_positions
UNION ALL
SELECT 'predictions', COUNT(*), MAX(collected_at)
FROM public.predictions
UNION ALL
SELECT 'alerts', COUNT(*), MAX(collected_at)
FROM public.alerts;
```

**Potential repeated observations within a table:**

```sql
SELECT vehicle_id, collected_at, COUNT(*) AS copies
FROM public.vehicle_positions
GROUP BY vehicle_id, collected_at
HAVING COUNT(*) > 1
ORDER BY copies DESC;
```

Repeat with `(prediction_id, collected_at)` for `predictions` and `(alert_id, collected_at)` for `alerts`. A duplicate combination is a signal to investigate; content and source behavior still matter.

**Unmatched trip references in predictions:**

```sql
SELECT COUNT(*) AS unmatched_observations,
       COUNT(DISTINCT p.trip_id) AS distinct_trip_ids
FROM public.predictions AS p
LEFT JOIN public.trips AS t ON t.trip_id = p.trip_id
WHERE NULLIF(TRIM(p.trip_id), '') IS NOT NULL
  AND t.trip_id IS NULL;
```

**Kafka tracking coverage:**

```sql
SELECT topic, partition_id,
       COUNT(*) AS tracked_messages,
       MIN(message_offset) AS first_tracked_offset,
       MAX(message_offset) AS last_tracked_offset
FROM public.kafka_processed_messages
GROUP BY topic, partition_id
ORDER BY topic, partition_id;
```

**GTFS static table counts:**

```sql
SELECT 'routes' AS table_name, COUNT(*) AS records FROM public.routes
UNION ALL SELECT 'stops', COUNT(*) FROM public.stops
UNION ALL SELECT 'trips', COUNT(*) FROM public.trips
UNION ALL SELECT 'stop_times', COUNT(*) FROM public.stop_times;
```

## 8. Loading paths and operational guidance

| Data path | Loader/orchestrator | Database behavior |
|---|---|---|
| Raw `/vehicles` observations | `streaming/consumer.py` → `transformations/vehicles_transform.py` | PostgreSQL `COPY` into `vehicle_positions` |
| Raw `/predictions` observations | Consumer → `predictions_transform.py` | PostgreSQL `COPY` into `predictions` |
| Raw `/alerts` observations | Consumer → `alerts_transform.py` | PostgreSQL `COPY` into `alerts` |
| Static GTFS archive | `airflow/dags/mbta_gtfs_refresh.py` → `ingestion/static/load_gtfs.py` | Temporary staging validation, then optional explicit transaction-controlled refresh of static tables |

The consumer uses **manual Kafka commits**, with PostgreSQL committed first. Do not change the commit ordering casually. Invalid/unsupported messages have separate code paths; inspect `streaming/consumer.py` to understand those policies before changing them.

### Initial provisioning and migrations

The repository's established database entry points are:

```powershell
python database/test_pg_connection.py
python database/create_schema.py
```

**Reproducibility caveat:** `kafka_processed_messages` and `mbta_gtfs_feed_state` were added during later implementation steps using separate SQL. Their presence in a working database does **not** prove a fresh run of `database/create_schema.py` creates them. Before describing first-time setup as fully automated, reconcile `database/schema.sql` with both auxiliary tables and, preferably, add versioned SQL migrations or a documented one-time initialization step. Avoid re-running destructive setup scripts against populated tables.

## 9. Backup, recovery, and performance considerations

- **Backups:** A named Docker volume is not a backup. The application PostgreSQL database resides on Windows and needs its own verified `pg_dump` / `pg_restore` procedure. Airflow's metadata database and Kafka volumes require separate protection if their history must be recoverable after host failure.
- **Restore consistency:** Kafka logs/offsets and PostgreSQL's processed-message tracking table represent related processing state. A restore that rewinds only one side requires deliberate offset reconciliation before resuming consumption.
- **Indexes:** Primary-key indexes exist for verified primary keys. Review `EXPLAIN (ANALYZE, BUFFERS)` on actual workload before recommending additional indexes, such as `(route_id, collected_at)` or `collected_at`, because indexes also add write overhead.
- **Retention:** The real-time observation tables are historical data; the current audit did not establish a retention/partitioning policy. Do not assume old observations are automatically pruned. Airflow GTFS staging-file retention is a separate mechanism, not PostgreSQL row retention.
- **Secrets:** Credentials should remain in `.env` and `.env.airflow` excluded from Git. This guide intentionally contains no passwords.

## 10. Source of truth and follow-up checks

**Verified through:** PostgreSQL `information_schema` column audit, `pg_constraint` foreign-key/primary-key audit, read-only data-quality queries, Kafka replay exercise, and the GTFS feed-state SQL used during implementation. The complete deployed GTFS DDL was not provided for this documentation pass.

**Consult before changing schema or ingestion logic:**

- `database/schema.sql` — authoritative repository schema definition, which must be reconciled with any post-creation SQL changes.
- `database/create_schema.py` and `database/test_pg_connection.py` — provisioning and connectivity entry points.
- `transformations/{vehicles,predictions,alerts}_transform.py` — actual `COPY` column order and transformations.
- `streaming/consumer.py` — transaction sequencing and replay protection.
- `airflow/dags/mbta_gtfs_refresh.py` — GTFS staging, safety, and refresh behavior.
- `docs/architecture.md` and `docs/docker_operations.md` — broader system and operational context.

Before committing this documentation, review it in PyCharm and compare it against the current repository state:

```powershell
git diff -- docs/database.md
```

Note: Git may show no diff for a newly created, untracked file. Use `git status --short` to confirm it is present, then `git add docs/database.md` if you intend to stage it.
