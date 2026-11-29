import csv
import hashlib
import logging
import os
import shutil
import sys
import tempfile
import json
import io
from datetime import datetime, timezone, timedelta
from pathlib import Path
from urllib.request import Request, urlopen
from zipfile import ZipFile

from airflow.sdk import dag, get_current_context, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


logger = logging.getLogger(__name__)

# ============================================================
# PROJECT PATHS
# ============================================================
PROJECT_ROOT = Path(
    os.getenv(
        "MBTA_PROJECT_ROOT",
        "/mnt/c/Users/kahnm/PycharmProjects/"
        "cis260-capstone-transit-analytics-platform"
    )
)

# Each DAG run downloads and publishes its own independent GTFS source.
GTFS_URL = "https://cdn.mbta.com/MBTA_GTFS.zip"
GTFS_STAGING_ROOT = PROJECT_ROOT / "data" / "gtfs_staging" / "airflow_runs"
MAX_ARCHIVE_BYTES = 512 * 1024 * 1024  # 512 MiB compressed archive limit
MAX_MEMBER_BYTES = 1024 * 1024 * 1024  # 1 GiB per extracted CSV

# Staging retention: preserve recent snapshots, plus the latest 3.
STAGING_RETENTION_DAYS = 7
STAGING_MIN_SNAPSHOTS = 3
# First test only prints eligible directories. Set False after inspection.
STAGING_CLEANUP_DRY_RUN = False

CONNECTION_ID = "mbta_postgres"
# Run the companion step28F_feed_state.sql in mbta_pipeline before this DAG.
FEED_STATE_TABLE = "public.mbta_gtfs_feed_state"

# IMPORTANT: Keep False until backup verification is complete.
RUN_REFRESH = False
# A large decrease requires explicit approval, even if RUN_REFRESH=True.
APPROVE_LARGE_DECREASE = False

# Only a specifically approved archive may be loaded live.
APPROVED_ARCHIVE_SHA256 = None 
#(
#   "10b653ec53ade63049ec8606451edc4a864c2216a8e3f76fc5c59d907909faf2"
#)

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
# SAFE STAGING RETENTION
# ============================================================

def prune_gtfs_snapshots(current_source_dir, now_utc=None):
    """Prune old completed run snapshots, never the current or latest three.

    Only direct 'run_*' children with valid run-specific manifests qualify.
    The original data/gtfs and manually staged versions are never inspected.
    """
    root = GTFS_STAGING_ROOT
    if not root.exists():
        logger.info("Staging cleanup: no airflow_runs directory yet.")
        return {"eligible": 0, "removed": 0, "dry_run": STAGING_CLEANUP_DRY_RUN}
    if root.is_symlink() or not root.is_dir():
        raise ValueError(f"Refusing to clean unsafe staging root: {root}")

    real_root = root.resolve()
    current = Path(current_source_dir).resolve()
    if current.parent != real_root or not current.is_dir():
        raise ValueError(f"Current source is not a run snapshot in {root}: {current}")

    now = now_utc or datetime.now(timezone.utc)
    cutoff = now - timedelta(days=STAGING_RETENTION_DAYS)
    snapshots = []

    for candidate in root.iterdir():
        if not candidate.name.startswith("run_") or candidate.is_symlink() or not candidate.is_dir():
            continue
        if candidate.resolve().parent != real_root:
            continue
        manifest_path = candidate / "source_manifest.json"
        if manifest_path.is_symlink() or not manifest_path.is_file():
            logger.warning("Preserving directory without a regular manifest: %s", candidate)
            continue
        try:
            with manifest_path.open(encoding="utf-8") as file:
                manifest = json.load(file)
            run_id = manifest["run_id"]
            expected_name = "run_" + hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:16]
            if candidate.name != expected_name:
                raise ValueError("Run ID does not match folder name")
            timestamp = datetime.fromisoformat(manifest["downloaded_at_utc"].replace("Z", "+00:00"))
            if timestamp.tzinfo is None:
                raise ValueError("Timestamp lacks a timezone")
            snapshots.append((timestamp, candidate))
        except (OSError, ValueError, KeyError, TypeError, json.JSONDecodeError) as exc:
            logger.warning("Preserving unrecognized snapshot %s: %s", candidate, exc)

    # Keep three most recent snapshots even if older than retention cutoff.
    snapshots.sort(key=lambda item: item[0], reverse=True)
    protected = {path for _, path in snapshots[:STAGING_MIN_SNAPSHOTS]}
    protected.add(current)
    eligible = [(timestamp, path) for timestamp, path in snapshots
                if timestamp < cutoff and path not in protected]

    removed = 0
    for timestamp, candidate in eligible:
        if STAGING_CLEANUP_DRY_RUN:
            logger.info("CLEANUP DRY RUN: would remove %s (downloaded %s)", candidate, timestamp.isoformat())
            continue
        try:
            # Recheck to avoid acting on a path changed since the scan.
            if candidate.is_symlink() or candidate.resolve().parent != real_root:
                raise ValueError("Unsafe staging path changed during cleanup")
            shutil.rmtree(candidate)
            removed += 1
            logger.info("Removed old GTFS staging snapshot: %s", candidate)
        except (OSError, ValueError) as exc:
            logger.warning("Could not remove old staging snapshot %s: %s", candidate, exc)

    logger.info("Staging cleanup finished: found=%d eligible=%d removed=%d dry_run=%s",
                len(snapshots), len(eligible), removed, STAGING_CLEANUP_DRY_RUN)
    return {"eligible": len(eligible), "removed": removed,
            "dry_run": STAGING_CLEANUP_DRY_RUN}


# ============================================================
# SOURCE FILE FINGERPRINTS
# ============================================================

def compute_gtfs_hashes(source_dir):
    """Hash the complete contents of each GTFS source file."""

    hashes = {}

    for table_name, (filename, _) in SOURCE_FILES.items():

        file_path = Path(source_dir) / filename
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
    schedule="0 14 * * *",  # Daily at 14:00 UTC; edit if desired
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    max_active_runs=1,
    tags=["mbta", "gtfs", "refresh"],
)
def mbta_gtfs_refresh():

    # ========================================================
    # TASK 0: DOWNLOAD + PUBLISH ONE RUN-SPECIFIC GTFS SNAPSHOT
    # ========================================================

    @task(retries=0)
    def download_and_stage_gtfs():
        # Use the Airflow run ID rather than a fixed GTFS version folder.
        # The hashed ID is safe for Windows/WSL file paths.
        run_id = get_current_context()["ti"].run_id
        run_key = hashlib.sha256(run_id.encode("utf-8")).hexdigest()[:16]
        final_dir = GTFS_STAGING_ROOT / f"run_{run_key}"

        required = [filename for filename, _ in SOURCE_FILES.values()]

        # If this specific task is cleared/retried, reuse the same snapshot.
        # Verify it is still complete before handing it to downstream tasks.
        if final_dir.exists():
            if not final_dir.is_dir():
                raise ValueError(f"GTFS staging destination is not a directory: {final_dir}")
            missing = [name for name in required if not (final_dir / name).is_file()]
            if missing or not (final_dir / "source_manifest.json").is_file():
                raise ValueError(f"Incomplete existing GTFS snapshot: {final_dir}; {missing}")
            # Ensure the staged files have not been edited since publication.
            with (final_dir / "source_manifest.json").open(encoding="utf-8") as stream:
                old_manifest = json.load(stream)
            if compute_gtfs_hashes(final_dir) != old_manifest["file_hashes"]:
                raise ValueError(f"Existing GTFS snapshot was modified: {final_dir}")
            logger.info("Reusing verified GTFS snapshot for run %s: %s", run_id, final_dir)
            return str(final_dir)

        GTFS_STAGING_ROOT.mkdir(parents=True, exist_ok=True)

        # TemporaryDirectory cleans up incomplete downloads automatically.
        # Final data are published only after ZIP verification and extraction.
        with tempfile.TemporaryDirectory(prefix="_downloading_", dir=GTFS_STAGING_ROOT) as temp:
            temp_dir = Path(temp)
            archive_path = temp_dir / "MBTA_GTFS.zip"
            snapshot_dir = temp_dir / "snapshot"
            snapshot_dir.mkdir()

            request = Request(
                GTFS_URL,
                headers={"User-Agent": "MBTA-Capstone-GTFS/1.0"},
            )
            bytes_downloaded = 0
            archive_digest = hashlib.sha256()

            logger.info("Downloading official MBTA GTFS feed from %s", GTFS_URL)
            with urlopen(request, timeout=120) as response:
                with archive_path.open("wb") as output:
                    while True:
                        chunk = response.read(1024 * 1024)
                        if not chunk:
                            break
                        bytes_downloaded += len(chunk)
                        if bytes_downloaded > MAX_ARCHIVE_BYTES:
                            raise ValueError("GTFS ZIP exceeds configured download size limit")
                        output.write(chunk)
                        archive_digest.update(chunk)

            logger.info("Downloaded GTFS ZIP: %d bytes, SHA-256=%s", bytes_downloaded, archive_digest.hexdigest())

            with ZipFile(archive_path) as archive:
                names = set(archive.namelist())
                missing = [name for name in required if name not in names]
                if missing:
                    raise ValueError(f"MBTA GTFS ZIP is missing required files: {missing}")

                corrupt_file = archive.testzip()
                if corrupt_file is not None:
                    raise ValueError(f"Corrupted MBTA GTFS ZIP member: {corrupt_file}")
                logger.info("GTFS ZIP integrity passed for %d archive members", len(names))

                selected = required + (["feed_info.txt"] if "feed_info.txt" in names else [])
                for filename in selected:
                    member = archive.getinfo(filename)
                    if member.file_size == 0 or member.file_size > MAX_MEMBER_BYTES:
                        raise ValueError(f"Unexpected uncompressed size for {filename}: {member.file_size}")
                    # Explicit filenames prevent path traversal from ZIP entries.
                    with archive.open(member) as source, (snapshot_dir / filename).open("wb") as target:
                        shutil.copyfileobj(source, target, length=1024 * 1024)
                    # EXACT LOCATION: immediately after each file is staged.
                    logger.info("Staged GTFS file: %s (%d bytes)", filename, member.file_size)

                feed_info = {}
                if "feed_info.txt" in names:
                    with (snapshot_dir / "feed_info.txt").open("r", encoding="utf-8-sig", newline="") as stream:
                        feed_info = next(csv.DictReader(stream), {}) or {}
                    logger.info(
                        "MBTA feed: version=%s; service coverage=%s to %s",
                        feed_info.get("feed_version", "unspecified"),
                        feed_info.get("feed_start_date", "unspecified"),
                        feed_info.get("feed_end_date", "unspecified"),
                    )

            manifest = {
                "run_id": run_id,
                "url": GTFS_URL,
                "downloaded_at_utc": datetime.now(timezone.utc).isoformat(),
                "archive_sha256": archive_digest.hexdigest(),
                "file_hashes": compute_gtfs_hashes(snapshot_dir),
                "feed_version": feed_info.get("feed_version"),
                "feed_start_date": feed_info.get("feed_start_date"),
                "feed_end_date": feed_info.get("feed_end_date"),
            }
            with (snapshot_dir / "source_manifest.json").open("w", encoding="utf-8") as output:
                json.dump(manifest, output, indent=2)

            # Same filesystem: publish a complete snapshot, never partial data.
            os.replace(snapshot_dir, final_dir)

        # EXACT LOCATION: after the snapshot is atomically published.
        logger.info("Published immutable GTFS snapshot for run %s: %s", run_id, final_dir)
        return str(final_dir)

    # ========================================================
    # TASK 1: VALIDATE SOURCE FILES
    # ========================================================

    @task
    def validate_sources(source_dir):

        source_dir = Path(source_dir)
        counts = {}

        for table_name, (filename, required_columns) in SOURCE_FILES.items():

            file_path = source_dir / filename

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

        # Verify this run's files still match the published download manifest.
        # EXACT LOCATION: after the file-validation loop, before returning.
        with (source_dir / "source_manifest.json").open(encoding="utf-8") as stream:
            source_info = json.load(stream)
        fingerprints = compute_gtfs_hashes(source_dir)
        if fingerprints != source_info["file_hashes"]:
            raise ValueError("GTFS files do not match the downloaded snapshot manifest.")
        logger.info("Verified source manifest for feed: %s", source_info.get("feed_version"))

        return {
            "source_dir": str(source_dir),
            "counts": counts,
            "fingerprints": fingerprints,
            "feed_version": source_info.get("feed_version"),
            "archive_sha256": source_info.get("archive_sha256"),
        }

    # ========================================================
    # TASK 2: COMPARE WITH PERSISTED FEED STATE
    # ========================================================

    @task
    def check_feed_freshness(manifest):
        # IMPORTANT: compare four individual CSV hashes, not just feed_version.
        # MBTA may publish different feeds with the same version label.
        hook = PostgresHook(postgres_conn_id=CONNECTION_ID)
        row = hook.get_first(
            f"""SELECT last_validated_hashes, last_committed_hashes
                FROM {FEED_STATE_TABLE} WHERE singleton_id = 1"""
        )
        if row is None:
            raise RuntimeError(
                "GTFS feed state has not been initialized. "
                "Run step28F_feed_state.sql in the mbta_pipeline database."
            )

        def decode_json(value):
            if value is None:
                return None
            return json.loads(value) if isinstance(value, str) else value

        last_validated, last_committed = map(decode_json, row)
        current = manifest["fingerprints"]

        if current == last_committed:
            freshness = "already_committed"
        elif current == last_validated:
            freshness = "already_validated"
        else:
            freshness = "new"

        # EXACT LOCATION: after comparing with both persisted fingerprints.
        logger.info(
            "GTFS freshness=%s; feed_version=%s; matches_last_validated=%s; "
            "matches_last_committed=%s",
            freshness,
            manifest.get("feed_version"),
            current == last_validated,
            current == last_committed,
        )
        return {**manifest, "freshness_status": freshness}

    # ========================================================
    # TASK 3: VERIFY REFRESH SAFETY
    # ========================================================

    @task
    def check_refresh_safety(manifest):

        source_counts = manifest["counts"]
        large_decreases = {}
        hook = PostgresHook(
            postgres_conn_id=CONNECTION_ID
        )

        for table_name, source_count in source_counts.items():

            existing_count = hook.get_first(
                f"SELECT COUNT(*) FROM public.{table_name}"
            )[0]

            if existing_count > 0 and source_count < existing_count * 0.80:
                large_decreases[table_name] = {
                    "existing": existing_count,
                    "incoming": source_count,
                }
                # EXACT LOCATION: immediately after identifying the large decrease.
                logger.warning(
                    "Large GTFS decrease for %s: existing=%d, incoming=%d; "
                    "a live refresh requires explicit approval.",
                    table_name, existing_count, source_count,
                )
            else:
                # EXACT LOCATION: after the row-count check passes.
                logger.info(
                    "%s: existing=%d, incoming=%d. Count check passed.",
                    table_name, existing_count, source_count,
                )

        # Fingerprints originate in validate_sources; recheck before staging.
        if compute_gtfs_hashes(manifest["source_dir"]) != manifest["fingerprints"]:
            raise ValueError("GTFS source files changed during safety checks.")

        # EXACT LOCATION: immediately before returning the approved manifest.
        logger.info(
            "Checked %d GTFS source fingerprints and %d decrease warnings.",
            len(manifest["fingerprints"]), len(large_decreases),
        )
        return {**manifest, "large_decreases": large_decreases}

    # ========================================================
    # TASK 3: TEST GTFS LOAD IN TEMPORARY TABLES
    # ========================================================

    @task(retries=0)
    def test_staging_load(manifest):

        # No need to repeat a multimillion-row COPY when the exact files
        # are already committed to PostgreSQL.
        if manifest["freshness_status"] == "already_committed":
            logger.info("UNCHANGED: GTFS feed is already committed; skipping staging COPY.")
            return manifest

        # In dry-run mode, do not repeatedly test-load an identical feed.
        # In LIVE mode, we always restage until the feed is committed.
        if manifest["freshness_status"] == "already_validated" and not RUN_REFRESH:
            logger.info("UNCHANGED: feed already passed staging validation; skipping staging COPY in dry run.")
            return manifest

        source_counts = manifest["counts"]
        expected_hashes = manifest["fingerprints"]
        gtfs_dir = Path(manifest["source_dir"])

        if compute_gtfs_hashes(gtfs_dir) != expected_hashes:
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
                load_routes(cursor, gtfs_dir)
                load_stops(cursor, gtfs_dir)
                load_trips(cursor, gtfs_dir)
                load_stop_times(cursor, gtfs_dir)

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
            if compute_gtfs_hashes(gtfs_dir) != expected_hashes:
                raise ValueError(
                    "GTFS source files changed during staging."
                )

            connection.rollback()

            # EXACT LOCATION: immediately after the successful staging rollback.
            logger.info("GTFS staging load passed. Test changes rolled back.")

            # Save validation state in a NEW transaction. This is metadata only:
            # no data from the temporary GTFS tables is committed.
            with connection.cursor() as cursor:
                cursor.execute(
                    f"""UPDATE {FEED_STATE_TABLE}
                        SET last_validated_hashes = %s::jsonb,
                            last_validated_at = CURRENT_TIMESTAMP,
                            last_validated_feed_version = %s
                        WHERE singleton_id = 1""",
                    (json.dumps(expected_hashes), manifest.get("feed_version")),
                )
                if cursor.rowcount != 1:
                    raise RuntimeError("GTFS state row missing after staging test.")
            connection.commit()
            # EXACT LOCATION: after the successful metadata-only commit.
            logger.info("Recorded successful GTFS staging validation in PostgreSQL feed state.")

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
        gtfs_dir = Path(manifest["source_dir"])

        # A previously committed identical feed must not be reloaded.
        # EXACT LOCATION: before the dry-run and decrease-approval gates.
        if manifest["freshness_status"] == "already_committed":
            logger.info("UNCHANGED: GTFS feed already committed; live refresh skipped.")
            return "unchanged"

        # DRY RUN CHECK
        if not RUN_REFRESH:

            # EXACT LOCATION:
            # First action inside the dry-run branch.
            logger.info(
                "DRY RUN: GTFS database refresh skipped."
            )

            return "dry_run"

        # Require explicit approval of the exact downloaded archive.
        if not APPROVED_ARCHIVE_SHA256:
            raise ValueError(
                "Live GTFS refresh blocked: no archive approved."
            )

        if manifest["archive_sha256"] != APPROVED_ARCHIVE_SHA256:
            raise ValueError(
                "Live GTFS refresh blocked: downloaded archive "
                "does not match the approved SHA-256."
            )

        logger.info(
            "Approved GTFS archive fingerprint verified."
        )

        # LIVE-REFRESH SAFETY GATE: do not bypass the 80% check silently.
        if manifest["large_decreases"] and not APPROVE_LARGE_DECREASE:
            raise ValueError(
                "Live refresh blocked: large GTFS row-count reductions: "
                f"{manifest['large_decreases']}"
            )

        # VERIFY SOURCE FILES BEFORE REFRESH
        if compute_gtfs_hashes(gtfs_dir) != expected_hashes:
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
                load_routes(cursor, gtfs_dir)
                load_stops(cursor, gtfs_dir)
                load_trips(cursor, gtfs_dir)
                load_stop_times(cursor, gtfs_dir)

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

                # Record the committed fingerprint INSIDE THE SAME
                # transaction as the live GTFS table replacement.
                # If this transaction fails, neither data nor state is committed.
                cursor.execute(
                    f"""UPDATE {FEED_STATE_TABLE}
                        SET last_committed_hashes = %s::jsonb,
                            last_committed_at = CURRENT_TIMESTAMP,
                            last_committed_feed_version = %s,
                            last_validated_hashes = %s::jsonb,
                            last_validated_at = CURRENT_TIMESTAMP,
                            last_validated_feed_version = %s
                        WHERE singleton_id = 1""",
                    (
                        json.dumps(expected_hashes), manifest.get("feed_version"),
                        json.dumps(expected_hashes), manifest.get("feed_version"),
                    ),
                )
                if cursor.rowcount != 1:
                    raise RuntimeError("GTFS feed state row missing during live refresh.")
                logger.info("Prepared atomic GTFS committed-state update.")

            # FINAL FINGERPRINT VERIFICATION
            # EXACT LOCATION:
            # After cursor block, before DB commit.
            if compute_gtfs_hashes(gtfs_dir) != expected_hashes:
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
                refresh_status in ("refreshed", "unchanged")
                and actual_count != expected_count
            ):
                raise ValueError(
                    f"{table_name} post-load verification failed: "
                    f"expected={expected_count}, actual={actual_count}"
                )

            # EXACT LOCATION: after the current table's checks, inside the loop.
            if refresh_status == "dry_run":
                logger.info(
                    "DRY RUN: live %s=%d; incoming validated %s=%d; "
                    "live table was not modified.",
                    table_name, actual_count, table_name, expected_count,
                )
            else:
                logger.info(
                    "Verified %s: %d database records.",
                    table_name, actual_count,
                )

        # EXACT LOCATION:
        # After the table verification loop.
        logger.info(
            "GTFS workflow completed. Mode: %s",
            refresh_status
        )

    # ========================================================
    # TASK 7: CLEAN OLD RUN-SPECIFIC STAGING DIRECTORIES
    # ========================================================

    @task(retries=0)
    def cleanup_gtfs_staging(source_dir):
        # Runs ONLY after verify_database succeeds.
        # Does not touch data/gtfs, gtfs_incoming, or manually staged files.
        return prune_gtfs_snapshots(source_dir)

    # ========================================================
    # TASK DEPENDENCIES
    # ========================================================

    downloaded = download_and_stage_gtfs()
    sources = validate_sources(downloaded)

    classified = check_feed_freshness(sources)

    approved = check_refresh_safety(classified)

    staged = test_staging_load(approved)

    status = refresh_gtfs(staged)

    verified = verify_database(staged, status)

    cleaned = cleanup_gtfs_staging(downloaded)
    verified >> cleaned


# Register DAG with Airflow.
mbta_gtfs_refresh()
