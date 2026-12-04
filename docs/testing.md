# MBTA Transit Analytics Platform — Testing and Reliability Verification

> **Audience:** Data engineers, backend developers, and project maintainers  
> **Environment:** Windows 11 development host; Docker Compose services; Windows PostgreSQL 18 (`mbta_pipeline`); Airflow 3.4.0   
> **Related documentation:** [README](../README.md) · [Architecture](architecture.md) · [Database](database.md) · [Docker operations](docker_operations.md)

## 1. Purpose and scope

This guide provides repeatable checks for development changes. It distinguishes:

- **Read-only checks:** inspection of existing configuration, broker state, database data, DAG imports, and dashboards.
- **Operational checks:** intentional collection, message publishing, and service restarts that can alter runtime state and create new observations.
- **Controlled failure/replay tests:** deliberate offset changes or shutdowns; do not run against important data without understanding the consequences.

A successful test on this development installation is **not** a guarantee of availability, security, recovery point objectives, or end-to-end exactly-once delivery in a production environment.

### Components under test

```text
MBTA V3 API
    -> Python collectors -> timestamped JSON snapshots (data/raw/)
    -> Python producer -> Kafka topics
    -> Python consumer -> transformations / COPY -> Windows PostgreSQL
    -> Streamlit dashboard

MBTA GTFS ZIP -> Airflow GTFS DAG -> validation / staged loading
              -> optional approved static GTFS replacement in PostgreSQL
```

The tested **collector and producer are separate execution steps**. Kafka/consumer/Streamlit/Airflow run under Compose; application PostgreSQL runs on Windows. Airflow's metadata PostgreSQL is a *different* database in Docker.

## 2. Test prerequisites and guardrails

Work from the repository root in the configured Windows PowerShell and Python `.venv`:

```powershell
python --version
python -m pytest --version
docker compose version
docker compose config --quiet
```

The development `.env` uses `COMPOSE_FILE=compose.yaml;compose.airflow.yaml`, so the commands below assume **both** Compose files are loaded automatically. If they are not, confirm the active Compose configuration before continuing.

**Before state-changing tests:**

1. Confirm Docker Desktop and Windows PostgreSQL are running, with required environment variables configured. Do **not** paste `.env`, `.env.airflow`, expanded Compose configuration, or passwords into issue reports.
2. Avoid multiple collectors (including an old Windows Task Scheduler instance); duplicate publication can create new Kafka offsets for identical payloads.
3. Take an appropriate backup before experiments that modify database contents or Kafka consumer offsets.
4. Do not delete Kafka/Airflow named volumes, truncate `kafka_processed_messages`, or drop tables while testing.
5. Keep GTFS production refresh gated (`RUN_REFRESH=False`) unless a deliberate, backed-up refresh is authorized.

## 3. Test records (verified results)

| ID | Area | Verified outcome |
|---|---|---|
| A | Compose/service health | Standard Docker services started; Streamlit and Airflow accessible |
| B | Kafka connectivity | Three MBTA topics, stable consumer group, zero lag after processing |
| C | End-to-end ingestion | New snapshots were published and delivered to PostgreSQL; record-count changes matched tested messages |
| D | Data quality and relationships | No observed duplicate `(source_id, collected_at)` combinations, missing IDs/timestamps, or tested vehicle coordinate/speed/bearing errors; GTFS FK checks passed |
| E | Streamlit consistency | Latest displayed observations matched PostgreSQL collection timestamps |
| F | Airflow | Scheduler, DAG components, task execution, and persistence validated; the main GTFS DAG completed an eight-task run |
| G.1 | Consumer restart | Consumer recovered without unexpected database inserts; offsets remained usable |
| G.2 | Kafka restart | Broker restarted; KRaft data and offsets persisted |
| G.3 | Full Compose restart | Services recovered; Kafka and Airflow database state persisted |
| G.4 | Reprocessing protection | Kafka `mbta-alerts` partition `0`, offset `20` was replayed; consumer skipped an already processed message; PostgreSQL counts unchanged |

**Historical snapshots, not permanent expected values:**

- In the C ingestion checkpoint, `vehicle_positions` grew **302 -> 308**, `predictions` **7,212 -> 7,388**, and `alerts` **43 -> 45**. A later replay-test baseline had **47** alert rows.
- Static GTFS counts after the verified refresh: **402** routes, **10,332** stops, **89,594** trips, and **2,335,272** stop times.
- At the final replay checkpoint: consumer committed positions **21** (`mbta-alerts`), **1,964** (`mbta-predictions`), and **106** (`mbta-vehicles`); all had **lag 0**.

Counts and offsets naturally change as the platform ingests more data. Use **changes relative to a baseline** and reconciliation between systems, not these historic numbers, for future tests.

## 4. Read-only service and configuration checks

### 4.1 Compose status and applications

```powershell
docker compose config --quiet
docker compose config --services
docker compose ps
```

The seven normal services verified during the audit were:

```text
airflow-db
airflow-scheduler
consumer
dashboard
kafka
airflow-api-server
airflow-dag-processor
```

The `collector` is in the `manual` profile; `airflow-init` is a setup-only service. Normal `docker compose up -d` does not start either profile-only service.

Check browser interfaces:

- **Streamlit:** http://localhost:8501
- **Airflow:** http://localhost:8081

Confirm the containers are running/healthy as applicable; “running” does not by itself prove that the data path works.

### 4.2 Relevant logs

```powershell
docker compose logs --tail=60 kafka
docker compose logs --tail=60 consumer
docker compose logs --tail=60 dashboard
docker compose logs --tail=60 airflow-scheduler
docker compose logs --tail=60 airflow-dag-processor
```

A transient Kafka connection refusal while a broker starts can be recoverable. Evaluate whether the consumer eventually reconnects, resumes commits, and reaches zero lag rather than judging only an early startup warning. Repeated errors or increasing lag require investigation.

### 4.3 Kafka topics and consumer group

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list

docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group mbta-realtime-consumer
```

Expected topic names: `mbta-vehicles`, `mbta-predictions`, `mbta-alerts`.

Interpret `CURRENT-OFFSET` as the **next position to consume**. `LAG = LOG-END-OFFSET - CURRENT-OFFSET`; zero lag means the group is caught up with the broker's current log end, **not** proof of database correctness. A consumer can report a committed message offset of `20` while the group position is `21`.

### 4.4 Database record counts and freshness

In **pgAdmin -> `mbta_pipeline` -> Query Tool**, run:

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

Check both the row-count *change* and the latest `collected_at` after intentionally collecting/publishing new data. A stale maximum timestamp may indicate the collection or transport stage isn't progressing. Compare database timestamps and Streamlit using the same timezone or instant.

Static reference-data check:

```sql
SELECT 'routes' AS table_name, COUNT(*) AS records FROM public.routes
UNION ALL SELECT 'stops', COUNT(*) FROM public.stops
UNION ALL SELECT 'trips', COUNT(*) FROM public.trips
UNION ALL SELECT 'stop_times', COUNT(*) FROM public.stop_times;
```

### 4.5 Kafka processed-message tracking

```sql
SELECT topic, partition_id,
       COUNT(*) AS tracked_messages,
       MIN(message_offset) AS first_tracked_offset,
       MAX(message_offset) AS last_tracked_offset
FROM public.kafka_processed_messages
GROUP BY topic, partition_id
ORDER BY topic, partition_id;
```

The table stores **processed Kafka record identities**, using primary key `(topic, partition_id, message_offset)`. It was introduced after earlier historical messages had already been consumed; do not assume older offsets are represented. Its counts will not necessarily equal the observation-table row counts or total topic offsets.

## 5. Python test suite

Six tracked pytest modules were identified:

```text
tests/test_alerts.py
tests/test_predictions.py
tests/test_routes.py
tests/test_schedules.py
tests/test_stops.py
tests/test_vehicles.py
```

From the project root, using the configured `.venv`:

```powershell
python -m pytest -q tests
```

**Pass criterion:** pytest reports no failures. If tests require a network connection or MBTA API credentials, distinguish external availability failures from local application defects. The repository's exact fixtures/mocks and assertions were not independently audited during this documentation pass; these tests should not be described as full Kafka/Compose integration tests without inspecting their contents.

For a Python syntax check on the Kafka consumer (no broker or database needed):

```powershell
python -m py_compile streaming/consumer.py
```

**Pass criterion:** exit code 0, no syntax error output. This does **not** validate runtime imports, Kafka connectivity, or database behavior.

## 6. End-to-end ingestion test (state-changing)

Use this test after changes to collectors, producer, transformations, consumer, database connectivity, or Kafka configuration.

### 6.1 Establish baseline

1. Run the SQL in **4.4** and record all three counts and latest timestamps.
2. Run the Kafka consumer-group command in **4.3** and record each topic's committed and log-end offsets.
3. Confirm the consumer is running and no duplicate collector is active.

### 6.2 Collect and publish

Run one deliberate collection period:

```powershell
docker compose --profile manual up -d collector
docker compose logs --tail=40 collector
```

After a successful snapshot collection, stop the collector:

```powershell
docker compose stop collector
```

From the **Windows Python virtual environment**, publish snapshots:

```powershell
python -m streaming.producer
```

**Caution:** Inspect `streaming/producer.py` to confirm which local snapshots it selects before running this against a populated topic. A separate publication of the same payload gets a **new Kafka offset** and is **not** removed by the consumer's `(topic, partition, offset)` protection.

### 6.3 Reconcile each stage

Run:

```powershell
docker compose logs --tail=80 consumer

docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group mbta-realtime-consumer
```

Then rerun the SQL from **4.4** and review Streamlit.

**Expected:** new Kafka records are visible, the consumer loads valid observations, PostgreSQL records increase by the eligible ingested records, latest timestamps advance, and consumer lag returns to zero. Some records may be filtered or rejected by explicit validation paths; don't assume every API object produces a database row without checking the logs and transformations.

## 7. Data-integrity tests (read-only)

### 7.1 Repeated source identifiers at identical collection times

```sql
SELECT vehicle_id, collected_at, COUNT(*) AS copies
FROM public.vehicle_positions
GROUP BY vehicle_id, collected_at
HAVING COUNT(*) > 1;

SELECT prediction_id, collected_at, COUNT(*) AS copies
FROM public.predictions
GROUP BY prediction_id, collected_at
HAVING COUNT(*) > 1;

SELECT alert_id, collected_at, COUNT(*) AS copies
FROM public.alerts
GROUP BY alert_id, collected_at
HAVING COUNT(*) > 1;
```

**Expected in the December 2026 audit:** no rows returned. This is a useful signal, not a declared uniqueness constraint: historical observations at different collection times can be legitimate.

### 7.2 Static GTFS foreign-key consistency

```sql
SELECT COUNT(*) AS trips_without_route
FROM public.trips AS t
LEFT JOIN public.routes AS r ON r.route_id = t.route_id
WHERE t.route_id IS NOT NULL AND r.route_id IS NULL;

SELECT COUNT(*) AS stop_times_without_trip
FROM public.stop_times AS st
LEFT JOIN public.trips AS t ON t.trip_id = st.trip_id
WHERE st.trip_id IS NOT NULL AND t.trip_id IS NULL;

SELECT COUNT(*) AS stop_times_without_stop
FROM public.stop_times AS st
LEFT JOIN public.stops AS s ON s.stop_id = st.stop_id
WHERE st.stop_id IS NOT NULL AND s.stop_id IS NULL;
```

**Expected:** three zero counts, consistent with verified GTFS foreign keys.

### 7.3 Known real-time trip-reference exception

```sql
SELECT COUNT(*) AS unmatched_predictions,
       COUNT(DISTINCT p.trip_id) AS distinct_unmatched_trip_ids
FROM public.predictions AS p
LEFT JOIN public.trips AS t ON t.trip_id = p.trip_id
WHERE NULLIF(TRIM(p.trip_id), '') IS NOT NULL
  AND t.trip_id IS NULL;
```

This is **not expected to be zero** in the existing dataset. The earlier audit found unmatched vehicle and prediction trip IDs, including values beginning with `ADDED-` and `NONREV-`. Unlike static GTFS child tables, the real-time tables have **no declared foreign keys to static GTFS** in the verified schema. Investigate join gaps in context; do not silently drop those observations.

See [Database documentation](database.md) for schema details and additional integrity queries.

## 8. Airflow tests and safe refresh behavior

Check service state and DAG imports:

```powershell
docker compose ps airflow-db airflow-api-server airflow-scheduler airflow-dag-processor

docker compose exec airflow-dag-processor airflow dags list-import-errors

docker compose logs --tail=60 airflow-scheduler
```

Use the UI at http://localhost:8081 to inspect `mbta_gtfs_refresh` runs and the status of each task. The main DAG's verified **eight-task** flow is:

```text
download_and_stage_gtfs
  -> validate_sources
  -> check_feed_freshness
  -> check_refresh_safety
  -> test_staging_load
  -> refresh_gtfs
  -> verify_database
  -> cleanup_gtfs_staging
```

The DAG was configured to run daily at **14:00 UTC** in the verified configuration. Its code includes feed hashes/manifests, archive checks, staged loading, row-count checks, and explicit refresh approvals. The other tracked DAG files (`mbta_snapshot_validation.py` and `mbta_static_validation.py`) were **not individually audited for their current enablement/schedules** in this phase.

**Important distinctions:**

- `RUN_REFRESH=False`: the refresh task deliberately skips replacing live GTFS tables. A successful run in this mode still performs validation work and may update **validation metadata**.
- `RUN_REFRESH=True`: requires a deliberate operational decision, verified backup, and review of the current feed, staging and approval controls; do not toggle as part of a routine health check.
- `APPROVE_LARGE_DECREASE=False`: a detected large table-count reduction must not be silently approved.
- `STAGING_CLEANUP_DRY_RUN=True`: qualifying staging directories are reported rather than deleted.
- Verify the deployed code for any additional checksum approval setting before live refresh.

An old WSL `airflow standalone` process should **not** run concurrently with the Docker Airflow deployment. Airflow's metadata database is the `airflow-db` Compose service, not the MBTA application database.

## 9. Reliability/restart checks (state-changing)

These operations change the runtime state; schedule them when interruption is acceptable.

### 9.1 Consumer restart

```powershell
docker compose restart consumer
docker compose logs --tail=40 consumer
```

**Expected:** consumer reconnects to Kafka and the Windows database, resumes consumption, and returns to stable/zero lag. With no new published data, database counts should not unexpectedly increase.

### 9.2 Kafka broker restart

```powershell
docker compose restart kafka
docker compose logs --tail=60 kafka
```

**Expected:** broker comes back, topics/offsets remain, and consumer recovers after any temporary connection interruption. Persistent KRaft logs are stored in the named volume `mbta-kafka-data`, mounted at `/tmp/kraft-combined-logs` in the verified environment.

### 9.3 Full Compose shutdown and recovery

Stop manually profiled collection before a shutdown. When a previously started manual-profile collector exists, include its profile:

```powershell
docker compose --profile manual down
docker compose up -d
docker compose ps
```

**Expected:** standard services restart, Kafka retains messages and committed positions, Airflow metadata persists, and the dashboard works after reconnection. The metadata Postgres named volume is `mbta-airflow-db-data` at `/var/lib/postgresql/data`. The Windows `mbta_pipeline` database is not removed by Compose.

**Never use** `docker compose down -v` in a routine recovery test: it can delete named volumes and their persistent data. Named volumes are **not backups**.

If a collector started outside the active profile later encounters `network ... not found`, check its state. One previously verified repair was:

```powershell
docker compose --profile manual up -d --no-deps --force-recreate collector
```

Only use forced recreation when necessary; it is not needed at every startup.

## 10. Controlled Kafka replay/idempotency test (state-changing)

> **Advanced test.** This changes a consumer group's committed offset and can cause **reprocessing**. Do not rerun casually. Use a development environment, verified backups and a quiet producer/collector. Never reset a group to a historical offset that is not fully covered by processed-message tracking.

### 10.1 Mechanism under test

For each successful transformed message, `streaming/consumer.py` inserts a unique Kafka identity into `public.kafka_processed_messages`, invokes the observation loader **only if the identity is new**, and commits PostgreSQL. The consumer then acknowledges the Kafka message offset. The PostgreSQL tracking insert and observation insert occur in **one transaction**. A crash after the database commit but before the Kafka acknowledgement can replay that record; the tracking key prevents a second observation insertion.

The safeguard **does not** deduplicate identical data published at *different offsets*, and does not cover historical offsets never entered into the tracking table.

### 10.2 Evidence from the completed test

The controlled replay used:

| Parameter | Verified value |
|---|---|
| Consumer group | `mbta-realtime-consumer` |
| Topic | `mbta-alerts` |
| Partition | `0` |
| Tracked message offset | `20` |
| Group position before reset | `21` |
| Group position after recovery | `21` |
| Alert row count before/after | `47` / `47` |
| Tracked key count before/after | `1` / `1` |
| Final lag | `0` |

Relevant consumer output:

```text
Received alert 1032947 from Kafka topic mbta-alerts.
Skipped previously processed Kafka message: topic=mbta-alerts partition=0 offset=20
Committed Kafka offset 20 for topic mbta-alerts partition 0.
```

### 10.3 Reproduction procedure — only with a safe, tracked target

1. **Choose the latest processed offset** from a selected topic-partition using SQL below, and verify it is the immediately preceding record before the current group position. If not, don't reset: intervening untracked messages may load again.
2. Record observation counts and group position. Confirm there are no active producers, and **stop the consumer** so the group is inactive. Use the broker's consumer-group description to confirm state before proceeding.
3. Preview an offset reset for **only that partition**; inspect that the preview identifies the intended topic, partition and exact offset.
4. Only then execute the reset, restart the consumer, and verify a `Skipped previously processed Kafka message` line, unchanged database counts, and restored lag 0.

Identify a tracked target:

```sql
SELECT topic, partition_id, MAX(message_offset) AS last_tracked_offset
FROM public.kafka_processed_messages
GROUP BY topic, partition_id
ORDER BY topic, partition_id;
```

The following commands show **the already completed December test**; do **not** copy offset `20` into a new test without confirming it is still a safe replay target:

```powershell
# Stop collector (if running), then consumer
docker compose --profile manual stop collector
docker compose stop consumer

# Read-only preview; ONLY if offset 20 remains an intentionally safe test target
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group mbta-realtime-consumer --topic mbta-alerts:0 --reset-offsets --to-offset 20 --dry-run

# Deliberately mutates the consumer-group offset; only after checking preview
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --group mbta-realtime-consumer --topic mbta-alerts:0 --reset-offsets --to-offset 20 --execute

docker compose start consumer
docker compose logs --tail=50 consumer
```

For a newly chosen target, replace `mbta-alerts:0` and `20` with values established by the **current** tracking and group state; ensure the expected record is retained in Kafka. Do not run `--reset-offsets` while the consumer group is active.

Check the specific tracking key with:

```sql
SELECT COUNT(*) AS tracked_message_count
FROM public.kafka_processed_messages
WHERE topic = 'mbta-alerts'
  AND partition_id = 0
  AND message_offset = 20;
```

On the completed exercise, this returned `1`; the `alerts` count remained `47`. The single-message replay verified *this failure path*, not a general exactly-once delivery guarantee for all possible outages.

## 11. Troubleshooting decision table

| Symptom | First evidence to inspect | Likely next action |
|---|---|---|
| Compose services missing | `docker compose config --services`, `docker compose ps` | Confirm active Compose files and profiles; consult Docker guide |
| Kafka connection refused just after startup | Kafka and consumer logs | Confirm broker readiness; look for successful consumer recovery |
| Kafka lag stays above zero | Consumer logs, `kafka-consumer-groups --describe` | Check transformation, database, network, and offset commit errors |
| Kafka lag zero but DB appears stale | Database `MAX(collected_at)`, producer logs | Check whether new snapshots were actually published and eligible for loading |
| PostgreSQL authentication failure | Consumer logs and host PostgreSQL service | Verify host-container address and private credentials; don't paste secrets |
| Dashboard shows old observations | SQL `MAX(collected_at)` vs Streamlit | Distinguish ingestion delay from dashboard refresh/query behavior |
| Airflow DAG import fails | `airflow dags list-import-errors`, DAG processor logs | Inspect imports, volumes, dependencies, configuration |
| Airflow validation succeeds but GTFS counts unchanged | `RUN_REFRESH` and DAG task logs | Expected in dry-run mode; don't infer a production refresh occurred |
| Collector reports missing network | `docker compose ps`, collector logs | Recreate the profiled collector only if its network is stale |
| Duplicate observations appear | Source ID/time SQL and tracking coverage | Check republishing at new Kafka offsets versus replay of the same offset |
| `trips` join misses on live data | GTFS feed date, live `trip_id` values | Review special/nonrevenue service and snapshot timing; don't force an FK |

For command-level recovery instructions, consult [Docker operations](docker_operations.md).

## 12. What these tests do **not** establish

- Exactly-once *end-to-end* ingestion across new Kafka offsets, multiple processes, and every failure scenario.
- Automated prevention of semantic duplicates when the producer republishes identical payloads at new offsets.
- Continuous high availability or multi-broker replication (the capstone uses a single Kafka broker).
- Production-grade secrets management or user authentication.
- Verified off-host disaster recovery for PostgreSQL, Kafka, and Airflow.
- A complete automated regression/CI pipeline (the six pytest modules and manually performed integration tests have different scopes).
- That all current real-time `trip_id` references exist in the current static GTFS snapshot.

## 13. Maintenance and verification after code changes

After changing the platform, use the smallest relevant verification set, then expand as needed:

- **Python transformation/API code:** `python -m pytest -q tests`; then inspect a fresh controlled collection if behavior changed.
- **Consumer/producer changes:** syntax check, restart/rebuild the changed service as necessary, check offsets, PostgreSQL counts, and tracking coverage.
- **Compose/network changes:** `docker compose config --quiet`, `docker compose ps`, logs, and connection verification.
- **Airflow/GTFS changes:** DAG import check, a guarded validation run, and the `mbta_gtfs_feed_state`/GTFS counts; approve a live refresh separately.
- **Schema changes:** compare deployed PostgreSQL catalog with `database/schema.sql`; separately verify post-creation tables such as `kafka_processed_messages` and `mbta_gtfs_feed_state` are included in new-install procedures.

Review documentation changes from the project root:

```powershell
git status --short
git diff -- docs/testing.md
```

For a newly added, untracked file, `git diff` may not show its contents until it is staged; `git status --short` should show `?? docs/testing.md`.
