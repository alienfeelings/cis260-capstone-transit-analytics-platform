import os
import csv
import logging
from pathlib import Path

import psycopg
from dotenv import load_dotenv

logger = logging.getLogger(__name__)

# ============================================================
# PROJECT PATHS
# ============================================================

PROJECT_ROOT = Path(__file__).resolve().parents[2]
load_dotenv(PROJECT_ROOT / ".env")
GTFS_DIR = PROJECT_ROOT / "data" / "gtfs"


def resolve_gtfs_dir(gtfs_dir=None):
    """Use the existing source by default, or a specific staged feed."""
    return Path(gtfs_dir) if gtfs_dir is not None else GTFS_DIR


# ============================================================
# DATABASE SETTINGS
# ============================================================

DB_HOST = os.getenv("POSTGRES_HOST")
DB_PORT = os.getenv("POSTGRES_PORT")
DB_NAME = os.getenv("POSTGRES_DB")
DB_USER = os.getenv("POSTGRES_USER")
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD")

# ============================================================
# CLEANING FUNCTIONS
# ============================================================

def clean_text(value):
    if value is None or value == "":
        return None
    return value


def clean_int(value):
    if value is None or value == "":
        return None
    return int(value)


def clean_float(value):
    if value is None or value == "":
        return None
    return float(value)


# ============================================================
# VALIDATE GTFS SOURCE FILES
# ============================================================

def validate_gtfs_files(gtfs_dir=None):
    gtfs_dir = resolve_gtfs_dir(gtfs_dir)

    required_files = {
        "routes.txt": {"route_id", "route_type"},
        "stops.txt": {"stop_id", "stop_name"},
        "trips.txt": {"trip_id", "route_id", "service_id"},
        "stop_times.txt": {
            "trip_id",
            "stop_id",
            "stop_sequence",
            "arrival_time",
            "departure_time"
        }
    }

    for filename, required_columns in required_files.items():
        file_path = gtfs_dir / filename

        if not file_path.is_file():
            raise FileNotFoundError(f"Missing GTFS file: {file_path}")

        with file_path.open(mode="r", encoding="utf-8-sig", newline="") as file:
            reader = csv.DictReader(file)
            actual_columns = set(reader.fieldnames or [])
            missing_columns = required_columns - actual_columns

            if missing_columns:
                raise ValueError(f"{filename} missing columns: {missing_columns}")

            if next(reader, None) is None:
                raise ValueError(f"{filename} contains no data rows.")

        # EXACT LOCATION: after this file passes validation.
        logger.info("Validated GTFS source file: %s", filename)

    # EXACT LOCATION: after the validation loop completes.
    logger.info("All GTFS source files passed preliminary validation.")


# ============================================================
# LOAD ROUTES
# ============================================================

def load_routes(cursor, gtfs_dir=None):
    file_path = resolve_gtfs_dir(gtfs_dir) / "routes.txt"
    logger.info("Loading GTFS routes from %s", file_path)

    with file_path.open(mode="r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)

        with cursor.copy("""
            COPY routes (
                route_id, agency_id, route_short_name, route_long_name,
                route_desc, route_type, route_url, route_color,
                route_text_color, route_sort_order
            ) FROM STDIN
        """) as copy:
            count = 0
            for row in reader:
                copy.write_row([
                    clean_text(row.get("route_id")),
                    clean_text(row.get("agency_id")),
                    clean_text(row.get("route_short_name")),
                    clean_text(row.get("route_long_name")),
                    clean_text(row.get("route_desc")),
                    clean_int(row.get("route_type")),
                    clean_text(row.get("route_url")),
                    clean_text(row.get("route_color")),
                    clean_text(row.get("route_text_color")),
                    clean_int(row.get("route_sort_order"))
                ])
                count += 1

    # EXACT LOCATION: after completing the COPY block.
    logger.info("Copied %d route records.", count)


# ============================================================
# LOAD STOPS
# ============================================================

def load_stops(cursor, gtfs_dir=None):
    file_path = resolve_gtfs_dir(gtfs_dir) / "stops.txt"
    logger.info("Loading GTFS stops from %s", file_path)

    with file_path.open(mode="r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)

        with cursor.copy("""
            COPY stops (
                stop_id, stop_code, stop_name, stop_desc,
                platform_code, platform_name, stop_lat, stop_lon,
                zone_id, stop_address, stop_url, location_type,
                parent_station, wheelchair_boarding
            ) FROM STDIN
        """) as copy:
            count = 0
            for row in reader:
                copy.write_row([
                    clean_text(row.get("stop_id")),
                    clean_text(row.get("stop_code")),
                    clean_text(row.get("stop_name")),
                    clean_text(row.get("stop_desc")),
                    clean_text(row.get("platform_code")),
                    clean_text(row.get("platform_name")),
                    clean_float(row.get("stop_lat")),
                    clean_float(row.get("stop_lon")),
                    clean_text(row.get("zone_id")),
                    clean_text(row.get("stop_address")),
                    clean_text(row.get("stop_url")),
                    clean_int(row.get("location_type")),
                    clean_text(row.get("parent_station")),
                    clean_int(row.get("wheelchair_boarding"))
                ])
                count += 1

    # EXACT LOCATION: after completing the COPY block.
    logger.info("Copied %d stop records.", count)


# ============================================================
# LOAD TRIPS
# ============================================================

def load_trips(cursor, gtfs_dir=None):
    file_path = resolve_gtfs_dir(gtfs_dir) / "trips.txt"
    logger.info("Loading GTFS trips from %s", file_path)

    with file_path.open(mode="r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)

        with cursor.copy("""
            COPY trips (
                trip_id, route_id, service_id, trip_headsign,
                trip_short_name, direction_id, block_id, shape_id,
                wheelchair_accessible
            ) FROM STDIN
        """) as copy:
            count = 0
            for row in reader:
                copy.write_row([
                    clean_text(row.get("trip_id")),
                    clean_text(row.get("route_id")),
                    clean_text(row.get("service_id")),
                    clean_text(row.get("trip_headsign")),
                    clean_text(row.get("trip_short_name")),
                    clean_int(row.get("direction_id")),
                    clean_text(row.get("block_id")),
                    clean_text(row.get("shape_id")),
                    clean_int(row.get("wheelchair_accessible"))
                ])
                count += 1

    # EXACT LOCATION: after completing the COPY block.
    logger.info("Copied %d trip records.", count)


# ============================================================
# LOAD STOP TIMES
# ============================================================

def load_stop_times(cursor, gtfs_dir=None):
    file_path = resolve_gtfs_dir(gtfs_dir) / "stop_times.txt"
    logger.info("Loading GTFS stop times from %s", file_path)

    with file_path.open(mode="r", encoding="utf-8-sig", newline="") as file:
        reader = csv.DictReader(file)

        with cursor.copy("""
            COPY stop_times (
                trip_id, arrival_time, departure_time, stop_id,
                stop_sequence, stop_headsign, pickup_type,
                drop_off_type, timepoint
            ) FROM STDIN
        """) as copy:
            count = 0
            for row in reader:
                copy.write_row([
                    clean_text(row.get("trip_id")),
                    clean_text(row.get("arrival_time")),
                    clean_text(row.get("departure_time")),
                    clean_text(row.get("stop_id")),
                    clean_int(row.get("stop_sequence")),
                    clean_text(row.get("stop_headsign")),
                    clean_int(row.get("pickup_type")),
                    clean_int(row.get("drop_off_type")),
                    clean_int(row.get("timepoint"))
                ])
                count += 1

    # EXACT LOCATION: after completing the COPY block.
    logger.info("Copied %d stop times records.", count)


# ============================================================
# MAIN GTFS LOAD
# ============================================================

def load_gtfs(gtfs_dir=None):
    gtfs_dir = resolve_gtfs_dir(gtfs_dir)
    validate_gtfs_files(gtfs_dir)

    logger.info("Connecting to PostgreSQL.")
    connection = psycopg.connect(
        host=DB_HOST,
        port=DB_PORT,
        dbname=DB_NAME,
        user=DB_USER,
        password=DB_PASSWORD
    )
    logger.info("Connected to PostgreSQL.")

    try:
        with connection.cursor() as cursor:
            logger.info("Clearing existing GTFS data within transaction.")
            cursor.execute("""
                TRUNCATE TABLE
                    stop_times,
                    trips,
                    stops,
                    routes
                RESTRICT;
            """)

            # The foreign-key order matters.
            load_routes(cursor, gtfs_dir)
            load_stops(cursor, gtfs_dir)
            load_trips(cursor, gtfs_dir)
            load_stop_times(cursor, gtfs_dir)

        connection.commit()
        logger.info("GTFS load completed and committed successfully.")

    except Exception:
        connection.rollback()
        logger.exception("GTFS load failed. Transaction rolled back.")
        raise
    finally:
        connection.close()


if __name__ == "__main__":
    load_gtfs()
