
import logging
from datetime import datetime, timezone

from airflow.sdk import dag, task
from airflow.providers.postgres.hooks.postgres import PostgresHook


logger = logging.getLogger(__name__)

CONNECTION_ID = "mbta_postgres"

STATIC_TABLES = [
    "routes",
    "stops",
    "trips",
    "stop_times"
]


@dag(
    dag_id="mbta_static_validation",
    description="Validate MBTA static GTFS tables in PostgreSQL",
    schedule=None,
    start_date=datetime(2026, 11, 1, tzinfo=timezone.utc),
    catchup=False,
    tags=["mbta", "postgres", "gtfs"]
)
def mbta_static_validation():

    @task
    def check_database_connection():

        hook = PostgresHook(
            postgres_conn_id=CONNECTION_ID
        )

        result = hook.get_first(
            "SELECT current_database()"
        )

        database_name = result[0]

        if database_name != "mbta_pipeline":
            raise ValueError(
                f"Unexpected database: {database_name}"
            )

        # EXACT LOCATION:
        # after database name has been verified
        logger.info(
            "Connected to PostgreSQL database: %s",
            database_name
        )

        return database_name


    @task
    def verify_static_tables(database_name):

        hook = PostgresHook(
            postgres_conn_id=CONNECTION_ID
        )

        for table_name in STATIC_TABLES:

            result = hook.get_first(
                "SELECT to_regclass(%s)",
                parameters=(f"public.{table_name}",)
            )

            if result[0] is None:
                raise ValueError(
                    f"Missing GTFS table: {table_name}"
                )

            # EXACT LOCATION:
            # after verifying the current table exists
            logger.info(
                "Verified static table: %s",
                table_name
            )

        return STATIC_TABLES


    @task
    def validate_row_counts(table_names):

        hook = PostgresHook(
            postgres_conn_id=CONNECTION_ID
        )

        counts = {}

        for table_name in table_names:

            # Table names come from the fixed STATIC_TABLES
            # list above, not from user input.
            result = hook.get_first(
                f"SELECT COUNT(*) FROM public.{table_name}"
            )

            row_count = result[0]

            if row_count == 0:
                raise ValueError(
                    f"Table {table_name} contains no records."
                )

            counts[table_name] = row_count

            # EXACT LOCATION:
            # after count has been checked
            # inside the for loop
            logger.info(
                "Table %s contains %d records.",
                table_name,
                row_count
            )

        return counts


    database = check_database_connection()

    tables = verify_static_tables(database)

    validate_row_counts(tables)


mbta_static_validation()
