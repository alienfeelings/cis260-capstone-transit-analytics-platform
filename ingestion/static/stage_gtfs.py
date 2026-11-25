
from pathlib import Path
from zipfile import ZipFile
from shutil import copyfileobj

PROJECT_ROOT = Path(__file__).resolve().parents[2]

ARCHIVE_PATH = (
    PROJECT_ROOT / "data" / "gtfs_incoming" / "MBTA_GTFS.zip"
)

STAGING_DIR = (
    PROJECT_ROOT
    / "data"
    / "gtfs_staging"
    / "2026-11-23_version-D"
)

REQUIRED_FILES = [
    "routes.txt",
    "stops.txt",
    "trips.txt",
    "stop_times.txt",
]

OPTIONAL_FILES = [
    "feed_info.txt",
]


def stage_gtfs():

    with ZipFile(ARCHIVE_PATH) as archive:

        bad_file = archive.testzip()

        if bad_file is not None:
            raise ValueError(
                f"Corrupted GTFS file: {bad_file}"
            )

        archive_files = set(archive.namelist())

        for filename in REQUIRED_FILES:
            if filename not in archive_files:
                raise ValueError(
                    f"Missing required file: {filename}"
                )

        # Do not overwrite an existing staged version
        STAGING_DIR.mkdir(
            parents=True,
            exist_ok=False
        )

        for filename in REQUIRED_FILES + OPTIONAL_FILES:

            if filename not in archive_files:
                continue

            destination = STAGING_DIR / filename

            with archive.open(filename) as source:
                with destination.open("wb") as target:
                    copyfileobj(source, target)

            print(f"Staged: {filename}")

    print(f"\nGTFS staging completed: {STAGING_DIR}")


if __name__ == "__main__":
    stage_gtfs()
