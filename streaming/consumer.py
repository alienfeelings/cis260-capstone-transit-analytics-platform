import json
import logging
import os
from datetime import datetime
from pathlib import Path

import psycopg
from dotenv import load_dotenv
from confluent_kafka import Consumer, KafkaException

from logging_config import setup_logging

from transformations.vehicles_transform import (
    transform_vehicle,
    load_vehicle_records
)

from transformations.predictions_transform import (
    transform_prediction,
    load_prediction_records
)

from transformations.alerts_transform import (
    transform_alert,
    load_alert_records
)

logger = logging.getLogger(__name__)

# ---------------------------------------------------------
# PROJECT / DATABASE CONFIGURATION
# ---------------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[1]

load_dotenv(
    PROJECT_ROOT / ".env"
)


DB_HOST = os.getenv("POSTGRES_HOST")
DB_PORT = os.getenv("POSTGRES_PORT")
DB_NAME = os.getenv("POSTGRES_DB")
DB_USER = os.getenv("POSTGRES_USER")
DB_PASSWORD = os.getenv("POSTGRES_PASSWORD")


# ---------------------------------------------------------
# KAFKA CONFIGURATION
# ---------------------------------------------------------

KAFKA_CONFIG = {
    "bootstrap.servers": os.getenv(
        "KAFKA_BOOTSTRAP_SERVERS",
        "127.0.0.1:9092"
    ),
    "group.id": "mbta-realtime-consumer",
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False
}


TOPICS = [
    "mbta-vehicles",
    "mbta-predictions",
    "mbta-alerts"
]


# ---------------------------------------------------------
# STREAM CONFIGURATION
# ---------------------------------------------------------

STREAM_CONFIG = {

    "mbta-vehicles": {
        "record_type": "vehicle",
        "payload_key": "vehicle",
        "transform": transform_vehicle,
        "load": load_vehicle_records
    },

    "mbta-predictions": {
        "record_type": "prediction",
        "payload_key": "prediction",
        "transform": transform_prediction,
        "load": load_prediction_records
    },

    "mbta-alerts": {
        "record_type": "alert",
        "payload_key": "alert",
        "transform": transform_alert,
        "load": load_alert_records
    }
}


# ---------------------------------------------------------
# CONSUMER
# ---------------------------------------------------------

def consume_realtime():

    consumer = None
    connection = None

    try:

        consumer = Consumer(
            KAFKA_CONFIG
        )

        consumer.subscribe(
            TOPICS
        )

        logger.info(
            "Subscribed to Kafka topics: %s",
            ", ".join(TOPICS)
        )


        connection = psycopg.connect(
            host=DB_HOST,
            port=DB_PORT,
            dbname=DB_NAME,
            user=DB_USER,
            password=DB_PASSWORD
        )

        logger.info(
            "Connected to PostgreSQL for Kafka ingestion."
        )


        while True:

            message = consumer.poll(
                timeout=1.0
            )


            if message is None:
                continue


            if message.error():
                raise KafkaException(
                    message.error()
                )


            topic = message.topic()

            stream = STREAM_CONFIG.get(
                topic
            )


            # This should not normally happen because
            # we only subscribe to known topics.
            if stream is None:

                logger.warning(
                    "Received message from unknown topic: %s",
                    topic
                )

                consumer.commit(
                    message=message,
                    asynchronous=False
                )

                continue


            # -------------------------------------------------
            # DECODE KAFKA MESSAGE
            # -------------------------------------------------

            try:

                payload = json.loads(
                    message.value().decode("utf-8")
                )

                collected_at = datetime.fromisoformat(
                    payload["collected_at"]
                )

                record = payload[
                    stream["payload_key"]
                ]

            except (
                json.JSONDecodeError,
                UnicodeDecodeError,
                KeyError,
                TypeError,
                ValueError
            ) as error:

                logger.error(
                    "Malformed message from topic %s: %s",
                    topic,
                    error
                )

                # The message itself is invalid.
                # Retrying it would not fix anything.
                consumer.commit(
                    message=message,
                    asynchronous=False
                )

                continue


            record_type = stream[
                "record_type"
            ]

            record_id = record.get(
                "id",
                "unknown"
            )

            logger.info(
                "Received %s %s from Kafka topic %s.",
                record_type,
                record_id,
                topic
            )


            # -------------------------------------------------
            # TRANSFORM
            # -------------------------------------------------

            transformed_record = stream[
                "transform"
            ](
                record,
                collected_at
            )


            if transformed_record is None:

                logger.warning(
                    "%s %s could not be transformed.",
                    record_type.capitalize(),
                    record_id
                )

                # Invalid transformation input will not
                # improve if we retry the same message.
                consumer.commit(
                    message=message,
                    asynchronous=False
                )

                continue



            # -------------------------------------------------
            # POSTGRESQL LOAD WITH KAFKA DEDUPLICATION
            # -------------------------------------------------

            try:
                with connection.cursor() as cursor:

                    # Register this Kafka message's unique position.
                    cursor.execute(
                        """
                        INSERT INTO public.kafka_processed_messages (
                            topic,
                            partition_id,
                            message_offset
                        )
                        VALUES (%s, %s, %s)
                        ON CONFLICT (
                            topic,
                            partition_id,
                            message_offset
                        )
                        DO NOTHING
                        RETURNING message_offset;
                        """,
                        (
                            message.topic(),
                            message.partition(),
                            message.offset()
                        )
                    )

                    is_new_message = cursor.fetchone() is not None

                    # Only load observations from new Kafka messages.
                    if is_new_message:

                        stream["load"](
                            cursor,
                            [transformed_record]
                        )

                # Commit the tracking record and observation together.
                connection.commit()

                if is_new_message:

                    logger.info(
                        "Loaded %s %s into PostgreSQL.",
                        record_type,
                        record_id
                    )

                else:

                    logger.info(
                        "Skipped previously processed Kafka message: "
                        "topic=%s partition=%s offset=%s",
                        message.topic(),
                        message.partition(),
                        message.offset()
                    )

            except Exception:

                connection.rollback()

                logger.exception(
                    "Failed to load %s %s into PostgreSQL.",
                    record_type,
                    record_id
                )

                raise

            # -------------------------------------------------
            # KAFKA OFFSET COMMIT
            # -------------------------------------------------

            consumer.commit(
                message=message,
                asynchronous=False
            )

            logger.info(
                "Committed Kafka offset %d for topic %s partition %d.",
                message.offset(),
                topic,
                message.partition()
            )


    except KeyboardInterrupt:

        # EXACT LOCATION:
        # inside KeyboardInterrupt handler
        logger.info(
            "Kafka consumer stopped by user."
        )


    except KafkaException:

        logger.exception(
            "Kafka consumer encountered an error."
        )


    except Exception:

        logger.exception(
            "Realtime ingestion consumer stopped because of an unexpected error."
        )


    finally:

        if consumer is not None:
            logger.info(
                "Closing Kafka consumer."
            )

            consumer.close()


        if connection is not None:
            logger.info(
                "Closing PostgreSQL connection."
            )

            connection.close()


if __name__ == "__main__":

    setup_logging()

    consume_realtime()