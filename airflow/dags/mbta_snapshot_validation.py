
import json
import logging
from datetime import datetime, timezone
from pathlib import Path

from airflow.sdk import dag, task


logger = logging.getLogger(__name__)


# Existing MBTA project on Windows, accessed through WSL
PROJECT_ROOT = Path(
    "/mnt/c/Users/kahnm/PycharmProjects/"
    "cis260-capstone-transit-analytics-platform"
)


@dag(
    dag_id="mbta_snapshot_validation",
    description="Validate existing MBTA vehicle snapshots",
    schedule=None,
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["mbta", "validation"]
)
def mbta_snapshot_validation():

    # TASK 1: Verify project directory exists
    @task
    def check_project():

        if not PROJECT_ROOT.is_dir():
            raise FileNotFoundError(
                f"MBTA project not found: {PROJECT_ROOT}"
            )

        # EXACT LOCATION:
        # after confirming the project directory exists
        logger.info(
            "MBTA project directory found: %s",
            PROJECT_ROOT
        )

        return str(PROJECT_ROOT)


    # TASK 2: Find newest vehicle snapshot
    @task
    def find_latest_snapshot(project_root):

        vehicles_folder = (
            Path(project_root) / "data" / "raw" / "vehicles"
        )

        snapshots = list(
            vehicles_folder.glob("vehicles_*.json")
        )

        if not snapshots:
            raise FileNotFoundError(
                "No vehicle snapshots found."
            )

        latest_file = max(
            snapshots,
            key=lambda file: file.stat().st_mtime
        )

        # EXACT LOCATION:
        # after selecting the latest snapshot
        logger.info(
            "Latest vehicle snapshot: %s",
            latest_file
        )

        return str(latest_file)


    # TASK 3: Validate the JSON structure
    @task
    def validate_snapshot(file_path):

        with Path(file_path).open(
            mode="r",
            encoding="utf-8"
        ) as file:
            data = json.load(file)

        if not isinstance(data, dict):
            raise ValueError(
                "Expected a JSON object."
            )

        records = data.get("data")

        if not isinstance(records, list):
            raise ValueError(
                "Vehicle snapshot must contain a data list."
            )

        record_count = len(records)

        # EXACT LOCATION:
        # after JSON structure validation succeeds
        logger.info(
            "Vehicle snapshot validated: %d records.",
            record_count
        )

        return record_count


    # TASK DEPENDENCIES
    project = check_project()

    snapshot = find_latest_snapshot(project)

    validate_snapshot(snapshot)


mbta_snapshot_validation()
