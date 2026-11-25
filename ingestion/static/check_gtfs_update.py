
from pathlib import Path
from zipfile import ZipFile
import hashlib
import csv
import io

PROJECT_ROOT = Path(__file__).resolve().parents[2]

OLD_GTFS_DIR = PROJECT_ROOT / "data" / "gtfs"

NEW_GTFS_ZIP = (
    PROJECT_ROOT / "data" / "gtfs_incoming" / "MBTA_GTFS.zip"
)

REQUIRED_FILES = [
    "routes.txt",
    "stops.txt",
    "trips.txt",
    "stop_times.txt",
]


def calculate_hash(file):
    digest = hashlib.sha256()

    for chunk in iter(
        lambda: file.read(1024 * 1024),
        b""
    ):
        digest.update(chunk)

    return digest.hexdigest()


def main():

    if not NEW_GTFS_ZIP.is_file():
        raise FileNotFoundError(NEW_GTFS_ZIP)

    with ZipFile(NEW_GTFS_ZIP) as archive:

        bad_file = archive.testzip()

        if bad_file is not None:
            raise ValueError(
                f"Corrupted archive member: {bad_file}"
            )

        archive_files = set(archive.namelist())

        print("GTFS archive integrity: PASSED")

        # Inspect feed metadata when available
        if "feed_info.txt" in archive_files:

            with archive.open("feed_info.txt") as file:

                reader = csv.DictReader(
                    io.TextIOWrapper(
                        file,
                        encoding="utf-8-sig"
                    )
                )

                feed_info = next(reader, None)

                if feed_info:
                    print("\nFeed information:")

                    for key in [
                        "feed_version",
                        "feed_start_date",
                        "feed_end_date"
                    ]:
                        print(
                            f"{key}: {feed_info.get(key)}"
                        )

        print("\nComparing GTFS files:")

        for filename in REQUIRED_FILES:

            if filename not in archive_files:
                raise ValueError(
                    f"Missing archive member: {filename}"
                )

            old_path = OLD_GTFS_DIR / filename

            with old_path.open("rb") as file:
                old_hash = calculate_hash(file)

            with archive.open(filename) as file:
                new_hash = calculate_hash(file)

            changed = old_hash != new_hash

            print(
                f"{filename}: "
                f"{'CHANGED' if changed else 'UNCHANGED'}"
            )


            # Read the columns from the existing file
            with old_path.open(
                "r",
                encoding="utf-8-sig",
                newline=""
            ) as old_file:

                old_columns = next(
                    csv.reader(old_file),
                    None
                )

            # Inspect the updated file inside the ZIP
            with archive.open(filename) as new_file:
                with io.TextIOWrapper(
                    new_file,
                    encoding="utf-8-sig",
                    newline=""
                ) as text_file:

                    reader = csv.reader(text_file)

                    new_columns = next(reader, None)

                    if not new_columns:
                        raise ValueError(
                            f"Empty GTFS file: {filename}"
                        )

                    new_count = sum(1 for row in reader)

            if new_count == 0:
                raise ValueError(
                    f"No data records in {filename}"
                )

            print(f"  New records: {new_count:,}")

            if old_columns == new_columns:
                print("  Column layout: UNCHANGED")
            else:
                print("  Column layout: CHANGED")
                print(f"  Old columns: {old_columns}")
                print(f"  New columns: {new_columns}")



if __name__ == "__main__":
    main()
