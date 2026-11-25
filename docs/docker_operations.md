
# MBTA Pipeline — Docker Operations

## Overview

The MBTA realtime pipeline uses Docker Compose to manage:

- Kafka broker — message transport
- Kafka consumer — PostgreSQL ingestion
- Streamlit dashboard — analytics visualization
- Realtime collector — MBTA API ingestion (manual profile)

PostgreSQL runs separately on Windows.
Apache Airflow runs separately in WSL Ubuntu.

## Prerequisites

- Docker Desktop with Linux containers enabled
- Docker Compose
- PostgreSQL running on Windows
- A configured `.env` file
- MBTA API credentials

## Starting the Pipeline

From the project root:

```powershell
docker compose up -d
```

This starts Kafka, the consumer, and Streamlit.

The collector is excluded from normal startup through its `manual` profile.

Verify services:

```powershell
docker compose ps
```

Open the Streamlit dashboard:

http://localhost:8501

## Running the Collector

Ensure no other collector is running, including the Windows Task Scheduler instance.

```powershell
docker compose run --rm collector
```

The collector retrieves realtime MBTA information, saves raw JSON snapshots, and publishes messages to Kafka.

Press Ctrl+C to stop collection.

## Viewing Logs

Kafka broker:

```powershell
docker compose logs -f kafka
```

Consumer:

```powershell
docker compose logs -f consumer
```

Dashboard:

```powershell
docker compose logs -f dashboard
```

Recent consumer logs:

```powershell
docker compose logs --tail=30 consumer
```

## Kafka Networking

Internal Docker clients:

`kafka:29092`

Windows clients:

`localhost:9092`

Kafka uses separate internal and external listeners.

## Persistent Storage

Kafka data is stored in the external Docker volume:

`mbta-kafka-data`

Raw JSON snapshots are stored through a bind mount:

`./data/raw:/app/data/raw`

PostgreSQL data remains on Windows.

Do not remove the Kafka volume during routine maintenance.

## Rebuilding Images

After changing Python source code or dependencies:

```powershell
docker compose build
docker compose up -d
```

The manual collector image can also be rebuilt independently:

```powershell
docker compose build collector
```

## Stopping the Pipeline

Stop Compose-managed services:

```powershell
docker compose down
```

This does not remove the external Kafka data volume or stop PostgreSQL on Windows.

## Troubleshooting

Check service status:

```powershell
docker compose ps
```

Inspect recent errors:

```powershell
docker compose logs --tail=100 consumer
docker compose logs --tail=100 kafka
```

If Kafka cannot bind to port 9092, identify the process already using the port.

Do not start the previous standalone `mbta-kafka` container during normal operations.

## Notes

- Docker Compose controls the containerized services.
- Airflow is managed separately in WSL.
- PostgreSQL is managed separately on Windows.
- The collector should not run simultaneously through Docker and Windows Task Scheduler.
- Kafka startup order alone does not guarantee broker readiness.
- Keep `.env` credentials out of Git.
