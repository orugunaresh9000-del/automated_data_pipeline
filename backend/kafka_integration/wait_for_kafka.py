import logging
import os
import signal
import sys
import time

from kafka import KafkaConsumer

from backend.kafka_integration.config import (
    ERROR_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_REQUEST_TIMEOUT_MS,
    PRODUCT_TOPIC,
    SIMULATED_TOPIC,
)


logger = logging.getLogger(__name__)
REQUIRED_TOPICS = {PRODUCT_TOPIC, SIMULATED_TOPIC, ERROR_TOPIC}


def wait_for_kafka():
    retry_seconds = float(os.getenv("KAFKA_STARTUP_RETRY_SECONDS", "3"))

    while True:
        consumer = None
        try:
            consumer = KafkaConsumer(
                bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
                request_timeout_ms=KAFKA_REQUEST_TIMEOUT_MS,
                enable_auto_commit=False,
            )
            available_topics = consumer.topics()
            missing_topics = REQUIRED_TOPICS - available_topics
            if missing_topics:
                raise RuntimeError(
                    "Kafka is reachable, but required topics are missing: "
                    + ", ".join(sorted(missing_topics))
                )

            logger.info(
                "Kafka is ready at %s with topics %s",
                KAFKA_BOOTSTRAP_SERVERS,
                ", ".join(sorted(REQUIRED_TOPICS)),
            )
            return
        except KeyboardInterrupt:
            raise
        except Exception as error:
            logger.warning(
                "Kafka is not ready at %s: %s; retrying in %s seconds",
                KAFKA_BOOTSTRAP_SERVERS,
                error,
                retry_seconds,
            )
        finally:
            if consumer is not None:
                consumer.close()

        time.sleep(retry_seconds)


def main():
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    signal.signal(signal.SIGTERM, signal.default_int_handler)

    if len(sys.argv) < 2:
        raise ValueError("Pass the service command after the wait script")

    try:
        wait_for_kafka()
    except KeyboardInterrupt:
        logger.info("Shutdown requested while waiting for Kafka")
        return 130

    os.execvp(sys.argv[1], sys.argv[1:])


if __name__ == "__main__":
    raise SystemExit(main())
