# MBTA Real-Time Transit Data Pipeline & Analytics Platform

An end-to-end Python data engineering capstone for collecting, transporting, storing, validating, and analyzing Massachusetts Bay Transportation Authority (MBTA) data. The platform ingests MBTA real-time vehicle positions, arrival/departure predictions, and service alerts; retains timestamped JSON snapshots; uses Apache Kafka to transport observations; stores structured data in PostgreSQL; and visualizes results with Streamlit. Apache Airflow orchestrates validation and controlled refreshes of static GTFS reference data.

The current development deployment uses **Docker Compose** for Kafka, the Kafka consumer, Streamlit, and Airflow. The application database **`mbta_pipeline` runs on PostgreSQL 18 on Windows**, while Airflow has a separate PostgreSQL metadata database inside Docker.

## 1. Architecture

### Real-time ingestion

```text
MBTA V3 API (/vehicles, /predictions, /alerts)
                  |
                  v
Python collectors (ingestion/realtime/)
                  |
                  v
Timestamped JSON snapshots (data/raw/)
                  |
                  v
Kafka producer (streaming/producer.py)
                  |
                  v
Apache Kafka (mbta-vehicles, mbta-predictions, mbta-alerts)
                  |
                  v
Kafka consumer (streaming/consumer.py)
                  |
                  +--> Transformations and PostgreSQL COPY loaders
                  +--> Processed-message tracking (same DB transaction)
                  |
                  v
PostgreSQL on Windows (mbta_pipeline)
                  |
                  v
Streamlit dashboard (dashboard/app.py)
```

The **collector and Kafka producer are separate execution steps** in the tested development workflow. The collector normally runs on demand via the `manual` Docker Compose profile, and the producer is invoked from the configured Windows Python virtual environment. The Kafka consumer runs continuously under Compose.

### Static GTFS reference-data workflow

```text
MBTA GTFS ZIP archive
        |
        v
Apache Airflow 3.4.0 (Docker)
        |
        +--> Download and stage GTFS files
        +--> Validate format, row counts, feed freshness, and safety
        +--> Test staging load
        +--> Optionally perform an approved atomic refresh
        +--> Verify database and manage staging files
        |
        v
PostgreSQL on Windows: routes, stops, trips, stop_times
```

The main DAG is `airflow/dags/mbta_gtfs_refresh.py`. Its live-refresh behavior is explicitly guarded: a **successful scheduled validation run does not imply that production GTFS tables were replaced**. Two other DAG files are tracked—`mbta_snapshot_validation.py` and `mbta_static_validation.py`—but their current operational status should be checked independently before relying on them.

For detailed component boundaries and design rationale, see the forthcoming `docs/architecture.md`.

## 2. Technology stack

| Technology | Role |
|---|---|
| Python 3.12 | API collection, Kafka applications, transformations, validation and tests |
| `requests`, `python-dotenv` | API requests and local configuration |
| Apache Kafka (KRaft) | Real-time message transport and consumer offsets |
| `confluent-kafka` | Python Kafka producer and consumer |
| PostgreSQL 18 + `psycopg` | Static GTFS tables, observation history, and deduplication tracking |
| Apache Airflow 3.4.0 | Scheduled GTFS validation and controlled refresh |
| Streamlit | Interactive transit analytics dashboard |
| Docker Desktop + Docker Compose | Containerized service management |
| pytest | Python source/API tests |

## 3. Repository structure

```text
.
├── airflow/
│   └── dags/
│       ├── mbta_gtfs_refresh.py
│       ├── mbta_snapshot_validation.py
│       └── mbta_static_validation.py
├── dashboard/
│   └── app.py
├── database/
│   ├── schema.sql
│   ├── create_schema.py
│   └── test_pg_connection.py
├── ingestion/
│   ├── realtime/
│   │   ├── vehicles.py
│   │   ├── predictions.py
│   │   └── alerts.py
│   └── static/
│       ├── load_gtfs.py
│       ├── stage_gtfs.py
│       └── check_gtfs_update.py
├── streaming/
│   ├── producer.py
│   └── consumer.py
├── transformations/
│   ├── vehicles_transform.py
│   ├── predictions_transform.py
│   └── alerts_transform.py
├── tests/                      # Source/API tests
├── data/                       # Local datasets and snapshots; large data not shown
│   ├── raw/
│   │   ├── vehicles/
│   │   ├── predictions/
│   │   └── alerts/
│   └── gtfs_staging/
├── docs/
│   └── docker_operations.md
├── compose.yaml                # Kafka, consumer, dashboard, manual collector
├── compose.airflow.yaml        # Airflow and its metadata database
├── Dockerfile.airflow
└── README.md
```

This tree highlights the runtime components; supporting configuration, Dockerfiles, analytics files, and historical utilities may also be present. The GTFS data and JSON snapshots are stored locally and should not be treated as source-code files.

## 4. Data sources

### MBTA V3 API

Base URL: **https://api-v3.mbta.com**

| Endpoint | Purpose |
|---|---|
| `GET /vehicles` | Current vehicle positions and status |
| `GET /predictions` | Predicted arrivals and departures |
| `GET /alerts` | Service alerts and disruptions |
| `GET /routes` | Route reference data (supporting API use) |
| `GET /stops` | Stop/station reference data (supporting API use) |
| `GET /schedules` | Schedule information (supporting API use) |

The main real-time collection currently focuses on the **Red Line**, using route filtering such as `filter[route]=Red`. MBTA requests use the API key from `MBTA_API_KEY`, sent with the `x-api-key` request header.

### Static GTFS feed

Static routes, stops, trips, and stop times come from the MBTA GTFS archive, handled by the Airflow-controlled static-data workflow. This is distinct from the real-time V3 API endpoints.

## 5. Prerequisites and environment configuration

1. Windows 11, Python 3.12, and a working Python virtual environment for host-side commands.
2. Docker Desktop running Linux containers and Docker Compose.
3. Running Windows PostgreSQL with a database named `mbta_pipeline`.
4. An MBTA V3 API key.
5. Project-level `.env` and `.env.airflow` files configured privately; both must be excluded from Git.

Example project-level configuration **with placeholders only**:

```dotenv
MBTA_API_KEY=REPLACE_WITH_YOUR_MBTA_API_KEY
POSTGRES_HOST=localhost
POSTGRES_PORT=5432
POSTGRES_DB=mbta_pipeline
POSTGRES_USER=REPLACE_WITH_DB_USER
POSTGRES_PASSWORD=REPLACE_WITH_DB_PASSWORD

# On Windows, load the two project Compose files with short commands.
COMPOSE_FILE=compose.yaml;compose.airflow.yaml

# Keep the existing Airflow database password and cryptographic secrets
# configured for Compose; do not regenerate them on ordinary restarts.
AIRFLOW_DB_PASSWORD=REPLACE_WITH_EXISTING_VALUE
AIRFLOW_JWT_SECRET=REPLACE_WITH_EXISTING_VALUE
AIRFLOW_FERNET_KEY=REPLACE_WITH_EXISTING_VALUE
```

Airflow's private `.env.airflow` also supplies its `mbta_postgres` connection (via `AIRFLOW_CONN_MBTA_POSTGRES`) to the Windows database. Docker containers use **`host.docker.internal:5432`**, not `localhost:5432`, to reach Windows PostgreSQL. Host-side Python uses its locally configured database host.

**Never commit passwords, tokens, generated Airflow administrator credentials, or `.env` files.** Airflow's Simple Auth Manager is suitable only for this local capstone deployment, not as production-grade authentication.

## 6. Initial database setup (first-time only)

This section applies when setting up a new installation, **not** each time the platform starts.

Create the `mbta_pipeline` database using pgAdmin or PostgreSQL administration tools, configure `.env`, and verify the Python connection:

```powershell
python database/test_pg_connection.py
```

Create the schema:

```powershell
python database/create_schema.py
```

The schema is defined in `database/schema.sql`. Core tables include `routes`, `stops`, `trips`, `stop_times`, `vehicle_positions`, `predictions`, and `alerts`. The Kafka consumer's replay protection also uses `public.kafka_processed_messages` (see the data model section).

For an existing populated database, **do not recreate or refresh tables without first checking the script's behavior and verifying a backup**. Static GTFS loading is primarily controlled by the Airflow DAG in the current deployment; the implementation is in `ingestion/static/load_gtfs.py`.

If installing host-side dependencies from the repository's requirements file, use the project's configured virtual environment and check the installed dependencies before execution.

## 7. Quick start — existing configured environment

From the repository root in **PowerShell**:

```powershell
docker compose config --quiet
docker compose up -d
docker compose ps
```

The seven default services are `kafka`, `consumer`, `dashboard`, `airflow-db`, `airflow-api-server`, `airflow-scheduler`, and `airflow-dag-processor`. The collector (`manual` profile) and Airflow initialization (`setup` profile) are excluded from routine startup.

| Interface | Local URL |
|---|---|
| Streamlit analytics dashboard | http://localhost:8501 |
| Airflow DAG dashboard | http://localhost:8081 |

### Collect and publish one real-time batch

```powershell
# Start the manually profiled collector.
docker compose --profile manual up -d collector

# Inspect collection activity and new snapshots.
docker compose logs --tail=40 collector

# Stop after a successful collection cycle.
docker compose stop collector

# From the host-side Python virtual environment, publish to Kafka.
python -m streaming.producer

# Inspect consumer processing.
docker compose logs --tail=40 consumer
```

Raw JSON snapshots reside in `data/raw/{vehicles,predictions,alerts}/`. For a controlled batch, inspect the producer's selection behavior to avoid accidentally republishing existing snapshots. Publishing the same payload again creates a new Kafka message offset.

Check Kafka consumer lag:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group mbta-realtime-consumer
```

For startup/shutdown, monitoring, persistent volumes, rebuilding, and recovery, see **[Docker Operations](docs/docker_operations.md)**.

## 8. PostgreSQL data model and processing guarantees

| Area | PostgreSQL tables |
|---|---|
| Static GTFS | `routes`, `stops`, `trips`, `stop_times` |
| Real-time observation history | `vehicle_positions`, `predictions`, `alerts` |
| Consumer replay tracking | `kafka_processed_messages` |
| GTFS refresh tracking | `mbta_gtfs_feed_state` |

The consumer transforms each Kafka observation and loads it through PostgreSQL `COPY`. To defend against reprocessing the **same Kafka message**, it records the message's `(topic, partition_id, message_offset)` in `kafka_processed_messages` **in the same PostgreSQL transaction** as the observation load.

The consumer commits PostgreSQL **before** committing the Kafka offset. On replay, a previously tracked topic/partition/offset is recognized and the observation load is skipped; the offset is still committed. This provides a targeted idempotency guarantee for replay of the same Kafka position, **not** for identical data published as separate messages.

The current database enforces `trips.route_id → routes.route_id` and `stop_times` references to `trips` and `stops`. Real-time observation tables do not enforce foreign keys to changing static GTFS tables.

## 9. Verified testing and known limitations

Step 29 integration and reliability testing verified:

- MBTA snapshot creation for vehicles, predictions, and alerts.
- Kafka transport, a stable consumer group, zero lag after processing, and matching new PostgreSQL records.
- Data quality checks for nonblank source IDs, collection timestamps, vehicle coordinates, speed, and bearing.
- Real-time route and stop reference matches against static GTFS tables.
- Streamlit's latest-observation timestamps matching PostgreSQL.
- Docker Airflow's eight-task GTFS DAG completing successfully.
- Recovery after consumer restart, Kafka broker restart, and a full Compose shutdown/recreation.
- Deliberate Kafka replay of `mbta-alerts`, partition 0, offset 20: the consumer logged **skipped previously processed Kafka message**, and the PostgreSQL alert count did not increase.

**Documented source-alignment exception:** Some real-time trip identifiers, including `ADDED-...` and `NONREV-...`, do not appear in the current static GTFS `trips` table. These are not automatically invalid observations; downstream joins must handle unmatched trip references.

A test of replaying one Kafka message does **not** establish exactly-once processing for distinct Kafka messages with identical payloads, nor does this local single-broker deployment provide production high availability.

Run source/API tests using the configured Python environment:

```powershell
python -m pytest tests
```

## 10. Operations, troubleshooting, and security

See **[docs/docker_operations.md](docs/docker_operations.md)** for commands to inspect services and logs, Kafka listeners (`kafka:29092` internally, `localhost:9092` on Windows), persistent volumes, and common recovery scenarios.

For a full Compose shutdown that includes the manual collector:

```powershell
docker compose --profile manual down
```

Restart standard services with `docker compose up -d`. **Do not use `docker compose down -v` during routine operations**; it can delete Compose-managed volumes and their persistent data. Docker volume persistence does not replace database backups.

The main application database remains outside Docker on Windows. The Airflow metadata PostgreSQL database is separate from `mbta_pipeline` and stored using a named Docker volume.

---

**Project status:** Containerized development platform implemented and tested end to end. This README reflects the verified local architecture as of December 2026, not a production deployment guide.
