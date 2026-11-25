
import csv
import hashlib
import logging
import sys
from datetime import datetime, timezone
from pathlib import Path

from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


logger = logging.getLogger(__name__)

# ============================================================
# PROJECT PATHS
# ============================================================

PROJECT_ROOT = Path(
    "/mnt/c/Users/kahnm/PycharmProjects/"
    "cis260-capstone-transit-analytics-platform"
)

GTFS_DIR = PROJECT_ROOT / "data" / "gtfs"

CONNECTION_ID = "mbta_postgres"

# IMPORTANT: Keep False until backup verification is complete.
RUN_REFRESH = False

# Fixed table names used in database queries.
SOURCE_FILES = {
    "routes": (
        "routes.txt",
        {"route_id", "route_type"},
    ),
    "stops": (
        "stops.txt",
        {"stop_id", "stop_name"},
    ),
    "trips": (
        "trips.txt",
        {"trip_id", "route_id", "service_id"},
    ),
    "stop_times": (
        "stop_times.txt",
        {
            "trip_id",
            "stop_id",
            "stop_sequence",
            "arrival_time",
            "departure_time",
        },
    ),
}


# ============================================================
# SOURCE FILE FINGERPRINTS
# ============================================================

def compute_gtfs_hashes():
    """Hash the complete contents of each GTFS source file."""

    hashes = {}

    for table_name, (filename, _) in SOURCE_FILES.items():

        file_path = GTFS_DIR / filename
        digest = hashlib.sha256()

        with file_path.open("rb") as file:

            for chunk in iter(
                lambda: file.read(1024 * 1024),
                b""
            ):
                digest.update(chunk)

        hashes[table_name] = digest.hexdigest()

    return hashes


# ============================================================
# AIRFLOW DAG
# ============================================================

@dag(
    dag_id="mbta_gtfs_refresh",
    description="Validate and optionally refresh MBTA GTFS reference tables",
    schedule=None,
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["mbta", "gtfs", "refresh"],
)
def mbta_gtfs_refresh():

    # ========================================================
    # TASK 1: VALIDATE SOURCE FILES
    # ========================================================

    @task
    def validate_sources():

        counts = {}

        for table_name, (filename, required_columns) in SOURCE_FILES.items():

            file_path = GTFS_DIR / filename

            if not file_path.is_file():
                raise FileNotFoundError(
                    f"Missing GTFS source file: {file_path}"
                )

            with file_path.open(
                mode="r",
                encoding="utf-8-sig",
                newline=""
            ) as file:

                reader = csv.DictReader(file)
                actual_columns = set(reader.fieldnames or [])
                missing = required_columns - actual_columns

                if missing:
                    raise ValueError(
                        f"{filename} missing columns: {sorted(missing)}"
                    )

                row_count = sum(1 for _ in reader)

            if row_count == 0:
                raise ValueError(
                    f"{filename} contains no records"
                )

            counts[table_name] = row_count

            # EXACT LOCATION:
            # After the file passes validation,
            # inside the for loop.
            logger.info(
                "Validated %s: %d records.",
                filename,
                row_count
            )

        return counts

    # ========================================================
    # TASK 2: VERIFY REFRESH SAFETY
    # ========================================================

    @task
    def check_refresh_safety(source_counts):

        hook = PostgresHook(
            postgres_conn_id=CONNECTION_ID
        )

        for table_name, source_count in source_counts.items():

            existing_count = hook.get_first(
                f"SELECT COUNT(*) FROM public.{table_name}"
            )[0]

            if (
                existing_count > 0
                and source_count < existing_count * 0.80
            ):
                raise ValueError(
                    f"Suspicious row-count decrease in {table_name}: "
                    f"existing={existing_count}, source={source_count}"
                )

            # EXACT LOCATION:
            # After the current table's safety check,
            # inside the for loop.
            logger.info(
                "%s: existing=%d, source=%d. Safety check passed.",
                table_name,
                existing_count,
                source_count
            )

        fingerprints = compute_gtfs_hashes()

        # EXACT LOCATION:
        # After the comparison loop,
        # immediately before returning the manifest.
        logger.info(
            "Recorded fingerprints for %d GTFS source files.",
            len(fingerprints)
        )

        return {
            "counts": source_counts,
            "fingerprints": fingerprints
        }

    # ========================================================
    # TASK 3: TEST GTFS LOAD IN TEMPORARY TABLES
    # ========================================================

    @task(retries=0)
    def test_staging_load(manifest):

        source_counts = manifest["counts"]
        expected_hashes = manifest["fingerprints"]

        if compute_gtfs_hashes() != expected_hashes:
            raise ValueError(
                "GTFS source files changed before staging."
            )

        if str(PROJECT_ROOT) not in sys.path:
            sys.path.insert(0, str(PROJECT_ROOT))

        from ingestion.static.load_gtfs import (
            load_routes,
            load_stops,
            load_trips,
            load_stop_times
        )

        hook = PostgresHook(
            postgres_conn_id=CONNECTION_ID
        )

        connection = hook.get_conn()

        try:
            with connection.cursor() as cursor:

                if not hasattr(cursor, "copy"):
                    raise RuntimeError(
                        "GTFS loader requires a psycopg 3 cursor."
                    )

                # Create temporary copies of the table schemas.
                # Do not truncate the live GTFS tables.
                for table_name in SOURCE_FILES:

                    cursor.execute(
                        f"CREATE TEMP TABLE {table_name} "
                        f"(LIKE public.{table_name} "
                        f"INCLUDING CONSTRAINTS INCLUDING INDEXES)"
                    )

                    # EXACT LOCATION:
                    # Immediately after creating each temp table.
                    logger.info(
                        "Created temporary table: %s",
                        table_name
                    )

                # Unqualified COPY commands now target temp tables.
                cursor.execute(
                    "SET LOCAL search_path TO pg_temp, public"
                )

                # Reuse existing GTFS loading functions.
                load_routes(cursor)
                load_stops(cursor)
                load_trips(cursor)
                load_stop_times(cursor)

                # Verify staging table counts.
                for table_name, expected in source_counts.items():

                    cursor.execute(
                        f"SELECT COUNT(*) FROM {table_name}"
                    )

                    actual = cursor.fetchone()[0]

                    if actual != expected:
                        raise ValueError(
                            f"{table_name}: expected {expected}, "
                            f"loaded {actual}"
                        )

                    # EXACT LOCATION:
                    # After count matches, inside the loop.
                    logger.info(
                        "Staging count verified: %s = %d",
                        table_name,
                        actual
                    )

                # Verify known foreign-key relationships.
                checks = [
                    (
                        "trips -> routes",
                        """
                        SELECT EXISTS (
                            SELECT 1 FROM trips t
                            WHERE t.route_id IS NOT NULL
                            AND NOT EXISTS (
                                SELECT 1 FROM routes r
                                WHERE r.route_id = t.route_id
                            )
                        )
                        """
                    ),
                    (
                        "stop_times -> stops",
                        """
                        SELECT EXISTS (
                            SELECT 1 FROM stop_times st
                            WHERE st.stop_id IS NOT NULL
                            AND NOT EXISTS (
                                SELECT 1 FROM stops s
                                WHERE s.stop_id = st.stop_id
                            )
                        )
                        """
                    ),
                    (
                        "stop_times -> trips",
                        """
                        SELECT EXISTS (
                            SELECT 1 FROM stop_times st
                            WHERE st.trip_id IS NOT NULL
                            AND NOT EXISTS (
                                SELECT 1 FROM trips t
                                WHERE t.trip_id = st.trip_id
                            )
                        )
                        """
                    ),
                ]

                for label, query in checks:

                    cursor.execute(query)

                    if cursor.fetchone()[0]:
                        raise ValueError(
                            f"Invalid GTFS relationship: {label}"
                        )

                    # EXACT LOCATION:
                    # After relationship check passes,
                    # inside the loop.
                    logger.info(
                        "Staging relationship verified: %s",
                        label
                    )

            # EXACT LOCATION:
            # Outside the cursor block,
            # before the successful rollback.
            if compute_gtfs_hashes() != expected_hashes:
                raise ValueError(
                    "GTFS source files changed during staging."
                )

            connection.rollback()

            # EXACT LOCATION:
            # Immediately after rollback.
            logger.info(
                "GTFS staging load passed. Test changes rolled back."
            )

        except Exception:

            connection.rollback()

            logger.exception(
                "GTFS staging load failed. Changes rolled back."
            )

            raise

        finally:
            connection.close()

        return manifest

    # ========================================================
    # TASK 4: REFRESH GTFS DATA
    # ========================================================

    @task(retries=0)
    def refresh_gtfs(manifest):

        source_counts = manifest["counts"]
        expected_hashes = manifest["fingerprints"]

        # DRY RUN CHECK
        if not RUN_REFRESH:

            # EXACT LOCATION:
            # First action inside the dry-run branch.
            logger.info(
                "DRY RUN: GTFS database refresh skipped."
            )

            return "dry_run"

        # VERIFY SOURCE FILES BEFORE REFRESH
        if compute_gtfs_hashes() != expected_hashes:
            raise ValueError(
                "GTFS source files changed before refresh."
            )

        if str(PROJECT_ROOT) not in sys.path:
            sys.path.insert(0, str(PROJECT_ROOT))

        from ingestion.static.load_gtfs import (
            load_routes,
            load_stops,
            load_trips,
            load_stop_times
        )

        hook = PostgresHook(
            postgres_conn_id=CONNECTION_ID
        )

        connection = hook.get_conn()

        try:

            with connection.cursor() as cursor:

                if not hasattr(cursor, "copy"):
                    raise RuntimeError(
                        "GTFS loader requires a psycopg 3 cursor."
                    )

                # CLEAR EXISTING STATIC TABLES
                cursor.execute("""
                    TRUNCATE TABLE
                        public.stop_times,
                        public.trips,
                        public.stops,
                        public.routes
                    RESTRICT
                """)

                # EXACT LOCATION:
                # Immediately after successful TRUNCATE.
                logger.info(
                    "Existing GTFS tables cleared within transaction."
                )

                # LOAD REPLACEMENT DATA
                load_routes(cursor)
                load_stops(cursor)
                load_trips(cursor)
                load_stop_times(cursor)

                # EXACT LOCATION:
                # After all four COPY operations finish.
                logger.info(
                    "All four GTFS datasets copied into PostgreSQL."
                )

                # VERIFY ROW COUNTS BEFORE COMMIT
                for table_name, expected_count in source_counts.items():

                    cursor.execute(
                        f"SELECT COUNT(*) FROM public.{table_name}"
                    )

                    actual_count = cursor.fetchone()[0]

                    if actual_count != expected_count:
                        raise ValueError(
                            f"{table_name} count mismatch: "
                            f"expected={expected_count}, "
                            f"actual={actual_count}"
                        )

                    # EXACT LOCATION:
                    # After count matches, inside the loop.
                    logger.info(
                        "Verified %s: %d records.",
                        table_name,
                        actual_count
                    )

            # FINAL FINGERPRINT VERIFICATION
            # EXACT LOCATION:
            # After cursor block, before DB commit.
            if compute_gtfs_hashes() != expected_hashes:
                raise ValueError(
                    "GTFS source files changed during refresh."
                )

            connection.commit()

            # EXACT LOCATION:
            # Immediately after successful DB commit.
            logger.info(
                "GTFS refresh committed successfully."
            )

            return "refreshed"

        except Exception:

            connection.rollback()

            logger.exception(
                "GTFS refresh failed. Changes rolled back."
            )

            raise

        finally:
            connection.close()

    # ========================================================
    # TASK 5: VERIFY DATABASE
    # ========================================================

    @task
    def verify_database(manifest, refresh_status):

        source_counts = manifest["counts"]

        hook = PostgresHook(
            postgres_conn_id=CONNECTION_ID
        )

        for table_name, expected_count in source_counts.items():

            actual_count = hook.get_first(
                f"SELECT COUNT(*) FROM public.{table_name}"
            )[0]

            if actual_count == 0:
                raise ValueError(
                    f"{table_name} is empty."
                )

            if (
                refresh_status == "refreshed"
                and actual_count != expected_count
            ):
                raise ValueError(
                    f"{table_name} post-load verification failed: "
                    f"expected={expected_count}, actual={actual_count}"
                )

            # EXACT LOCATION:
            # After verification of current table,
            # inside the loop.
            logger.info(
                "Verified %s: %d database records.",
                table_name,
                actual_count
            )

        # EXACT LOCATION:
        # After the table verification loop.
        logger.info(
            "GTFS workflow completed. Mode: %s",
            refresh_status
        )

    # ========================================================
    # TASK DEPENDENCIES
    # ========================================================

    sources = validate_sources()

    approved = check_refresh_safety(sources)

    staged = test_staging_load(approved)

    status = refresh_gtfs(staged)

    verify_database(staged, status)


# Register DAG with Airflow.
mbta_gtfs_refresh()
