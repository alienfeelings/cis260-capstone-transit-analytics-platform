# MBTA Pipeline — Docker Operations

## Overview

The MBTA platform uses **Docker Compose** to manage Kafka, the Kafka consumer, Streamlit, Apache Airflow 3.4.0 and Airflow's separate metadata PostgreSQL database. The MBTA real-time collector is in a **manual** profile; Airflow initialization is a one-time **setup** service.

The application PostgreSQL database, `mbta_pipeline`, runs separately on Windows. Docker containers access that database using `host.docker.internal`.

For the architecture, project setup and data model, see [README.md](../README%5Bmidterm%5D.md).

## Prerequisites

- Docker Desktop running with Linux containers enabled.
- Docker Compose available in PowerShell.
- Windows PostgreSQL running and accessible to the Docker containers.
- Private `.env` and `.env.airflow` files configured; **never commit them**.
- The project's Windows `.env` specifies `COMPOSE_FILE=compose.yaml;compose.airflow.yaml`, so normal commands load both Compose files.

Validate configuration without printing expanded credentials:

```powershell
docker compose config --quiet
```

## Start and inspect services

From the repository root:

```powershell
docker compose up -d
docker compose ps
```

Normal services are: `kafka`, `consumer`, `dashboard`, `airflow-db`, `airflow-api-server`, `airflow-scheduler`, `airflow-dag-processor`.

Interfaces:

- Streamlit: http://localhost:8501
- Airflow: http://localhost:8081

The `collector` (`manual` profile) is not started by the default command. The `airflow-init` (`setup` profile) should not run during routine startup.

## Collect MBTA snapshots and publish to Kafka

Ensure no duplicate collector process is running from Windows Task Scheduler or elsewhere.

```powershell
docker compose --profile manual up -d collector
docker compose logs --tail=40 collector
```

The collector writes snapshots to the bind-mounted directories under `data/raw/{vehicles,predictions,alerts}/`.

Stop it after the intended collection cycle:

```powershell
docker compose stop collector
```

The Kafka producer is a **separate** step in the tested workflow. From a configured host-side virtual environment:

```powershell
python -m streaming.producer
```

The producer connects from Windows using `localhost:9092`; Docker-internal Kafka clients use `kafka:29092`. Check the producer's actual selection behavior before republishing snapshots.

## Logs and monitoring

```powershell
docker compose logs --tail=40 consumer
docker compose logs -f kafka
docker compose logs -f dashboard
docker compose logs --tail=40 airflow-scheduler
docker compose logs --tail=40 airflow-dag-processor
```

Kafka topics:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server localhost:9092 --list
```

Consumer group offsets and lag:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh --bootstrap-server localhost:9092 --describe --group mbta-realtime-consumer
```

Zero lag means that the group has committed through the topic's current log end; check PostgreSQL independently to verify persistence.

## Networking

| Client | Kafka address |
|---|---|
| Other Docker containers | `kafka:29092` |
| Windows Python clients | `localhost:9092` |

For Windows PostgreSQL (`mbta_pipeline`), Docker services should use `host.docker.internal:5432`, with the configured credentials. Host-side Python normally connects using the Windows PostgreSQL address from `.env`.

## Persistent storage

| Resource | Storage |
|---|---|
| Kafka broker's active KRaft directory | Named volume `mbta-kafka-data` mounted at `/tmp/kraft-combined-logs` |
| Airflow metadata PostgreSQL | Named volume `mbta-airflow-db-data` at `/var/lib/postgresql/data` |
| Airflow logs and local auth files | Named Compose volumes |
| Raw MBTA JSON snapshots | Host bind mount under `./data/raw/` |
| GTFS staging files | Host bind mount under `./data/gtfs_staging/` |
| Application PostgreSQL | Windows host, outside Compose |

Do not remove named volumes during ordinary maintenance. A persistent volume is **not** a backup; maintain separate PostgreSQL and Kafka recovery plans.

Inspect a container's mounts from PowerShell:

```powershell
$kafkaId = docker compose ps -q kafka
docker inspect $kafkaId --format '{{range .Mounts}}{{println .Type .Name .Destination}}{{end}}'
```

## Restart, stop and shutdown

```powershell
# Restart one service
docker compose restart consumer

# Stop the collector without removing it
docker compose stop collector

# Stop standard services without removing containers
docker compose stop

# Full shutdown, including manually profiled collector
docker compose --profile manual down

# Restart normal services
docker compose up -d
```

`down` removes service containers and Compose networks but normally preserves named volumes. **Do not run `docker compose down -v`** unless intentionally deleting persistent state.

After recreating Compose networks, a manually profiled collector container can occasionally reference an old network. Recreate only that container if necessary:

```powershell
docker compose --profile manual up -d --no-deps --force-recreate collector
```

`--force-recreate` is not necessary on normal collector startups.

## Rebuild an updated service

After editing source code included in a service image:

```powershell
docker compose build consumer
docker compose up -d --no-deps --force-recreate consumer
```

For an updated Airflow image:

```powershell
docker compose build airflow-scheduler
docker compose up -d --force-recreate airflow-api-server airflow-dag-processor airflow-scheduler
```

Rebuilding and recreating a service is different from restarting an existing container. For code bind-mounted into a container, image rebuild requirements may differ; check the Compose volumes for the service.

## Airflow operations

- Airflow UI: http://localhost:8081
- Main GTFS DAG: `airflow/dags/mbta_gtfs_refresh.py`
- Active development safety controls include `RUN_REFRESH`, `APPROVE_LARGE_DECREASE`, `APPROVED_ARCHIVE_SHA256`, and `STAGING_CLEANUP_DRY_RUN`.
- A validation-only DAG run can still create staging files or write validation metadata. Production GTFS replacement requires the DAG's explicit refresh approvals.
- Airflow Simple Auth Manager is for this local capstone deployment, not production-grade authentication.

Check DAG import errors:

```powershell
docker compose exec airflow-dag-processor airflow dags list-import-errors
```

Do not run the old WSL `airflow standalone` scheduler alongside Docker Airflow.

## Troubleshooting

- **Consumer connects too early:** Kafka may still be starting. Check `docker compose ps` and `docker compose logs --tail=50 kafka consumer`. Confirm the consumer group eventually becomes `Stable` and lag returns to zero.
- **Kafka port 9092 in use:** Check for another broker or process bound to the Windows port. Do not start the old standalone `mbta-kafka` container alongside Compose Kafka.
- **Airflow UI unreachable:** Check `docker compose ps airflow-api-server`, the `127.0.0.1:8081:8080` port mapping, and `docker compose logs airflow-api-server`.
- **Airflow permission error for password file:** Check the permissions of the mounted `/opt/airflow/auth` volume; don't expose admin passwords in shared logs.
- **Collector says network not found:** Recreate only the manually profiled collector as shown above.
- **PostgreSQL connection errors:** Confirm Windows PostgreSQL is running, host-container connectivity to `host.docker.internal:5432`, and the configured credentials. Avoid posting secrets in logs.
- **Message replay:** `kafka_processed_messages` prevents duplicate observation loads for a previously processed `(topic, partition, offset)`, but not for identical observations separately published at new offsets.

## Related files

- [README.md](../README%5Bmidterm%5D.md) — architecture, setup and overview
- `../streaming/consumer.py` — Kafka consumption and PostgreSQL transactions
- `../streaming/producer.py` — Kafka publishing
- `../airflow/dags/mbta_gtfs_refresh.py` — GTFS validation/refresh workflow
