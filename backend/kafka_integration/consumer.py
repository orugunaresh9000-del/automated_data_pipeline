import json
import logging
import signal
import time
from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer
from kafka.structs import OffsetAndMetadata, TopicPartition

from backend.database.db_connection import get_connection
from backend.kafka_integration.config import (
    CONSUMER_GROUP,
    DB_RETRY_ATTEMPTS,
    DB_RETRY_DELAY_SECONDS,
    ERROR_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS,
    PRODUCT_TOPIC,
    SIMULATED_TOPIC,
)


logger = logging.getLogger(__name__)


class DatabaseRetryError(Exception):
    def __init__(self, message, retry_count):
        super().__init__(message)
        self.retry_count = retry_count


def validate_product(product):
    errors = []

    if not isinstance(product, dict):
        return False, ["Product payload must be a JSON object"]

    required_fields = ["id", "title", "category", "price", "stock"]

    for field in required_fields:
        if field not in product or product[field] is None:
            errors.append(f"Missing {field}")

    if "id" in product:
        if not isinstance(product["id"], int) or product["id"] <= 0:
            errors.append("Invalid product ID")

    if "title" in product:
        if not isinstance(product["title"], str) or not product["title"].strip():
            errors.append("Invalid product title")

    if "price" in product:
        if (
            not isinstance(product["price"], (int, float))
            or product["price"] < 0
        ):
            errors.append("Invalid product price")

    if "stock" in product:
        if not isinstance(product["stock"], int) or product["stock"] < 0:
            errors.append("Invalid stock")

    return len(errors) == 0, errors


def _run_with_db_retry(operation, *args):
    attempts = max(1, DB_RETRY_ATTEMPTS)

    for attempt in range(1, attempts + 1):
        try:
            return operation(*args), attempt - 1
        except Exception as error:
            if attempt == attempts:
                logger.exception(
                    "MySQL operation failed after %s attempts",
                    attempts,
                )
                raise DatabaseRetryError(str(error), attempt - 1) from error

            logger.warning(
                "MySQL operation failed (attempt %s/%s); retrying in %s "
                "seconds: %s",
                attempt,
                attempts,
                DB_RETRY_DELAY_SECONDS,
                error,
            )
            time.sleep(DB_RETRY_DELAY_SECONDS)


def _save_product_once(product):
    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor()
        cursor.execute(
            """
            INSERT INTO cleaned_products
            (id, title, category, brand, price, stock)
            VALUES (%s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                title = VALUES(title),
                category = VALUES(category),
                brand = VALUES(brand),
                price = VALUES(price),
                stock = VALUES(stock)
            """,
            (
                product["id"],
                product["title"],
                product["category"],
                product.get("brand"),
                product["price"],
                product["stock"],
            ),
        )
        connection.commit()
    except Exception:
        if connection:
            connection.rollback()
        raise
    finally:
        if cursor:
            cursor.close()
        if connection and connection.is_connected():
            connection.close()


def save_product(product):
    _, retry_count = _run_with_db_retry(_save_product_once, product)
    logger.info("Product %s stored in MySQL", product["id"])
    return retry_count


def _write_error_once(error_record, message):
    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor()
        cursor.execute(
            """
            INSERT INTO kafka_errors
            (
                source_topic, source_partition, source_offset, product_id,
                error_category, error_message, occurred_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                product_id = VALUES(product_id),
                error_message = VALUES(error_message),
                occurred_at = VALUES(occurred_at)
            """,
            (
                error_record["source_topic"],
                message.partition,
                message.offset,
                error_record["product_id"],
                error_record["error_category"],
                error_record["error_message"],
                error_record["timestamp"].replace("T", " ").replace("+00:00", ""),
            ),
        )
        connection.commit()
    except Exception:
        if connection:
            connection.rollback()
        raise
    finally:
        if cursor:
            cursor.close()
        if connection and connection.is_connected():
            connection.close()


def record_error(error_record, message):
    _, retry_count = _run_with_db_retry(
        _write_error_once,
        error_record,
        message,
    )
    return retry_count


def _write_metric_once(metric):
    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor()
        cursor.execute(
            """
            INSERT INTO kafka_processing_metrics
            (
                topic, partition_id, offset_id, product_id, status,
                processing_latency_ms, db_retries, processed_at
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
            ON DUPLICATE KEY UPDATE
                product_id = VALUES(product_id),
                status = VALUES(status),
                processing_latency_ms = VALUES(processing_latency_ms),
                db_retries = GREATEST(db_retries, VALUES(db_retries)),
                processed_at = VALUES(processed_at)
            """,
            (
                metric["source_topic"],
                metric["source_partition"],
                metric["source_offset"],
                metric["product_id"],
                metric["processing_status"],
                metric["processing_latency_ms"],
                metric["db_retries"],
                metric["processed_at"].replace("T", " ").replace("+00:00", ""),
            ),
        )
        connection.commit()
    except Exception:
        if connection:
            connection.rollback()
        raise
    finally:
        if cursor:
            cursor.close()
        if connection and connection.is_connected():
            connection.close()


def record_metric(metric):
    _, retry_count = _run_with_db_retry(_write_metric_once, metric)
    return retry_count


def publish_error(error_record, producer):
    future = producer.send(ERROR_TOPIC, value=error_record)
    future.get(timeout=10)


def commit_message(message, active_consumer):
    partition = TopicPartition(message.topic, message.partition)
    offset = OffsetAndMetadata(message.offset + 1, "")
    active_consumer.commit({partition: offset})


def _decode_product(value):
    if isinstance(value, dict):
        return value
    if isinstance(value, bytes):
        value = value.decode("utf-8")
    return json.loads(value)


def process_message(
    message,
    *,
    save=None,
    publish=None,
    persist_error=None,
    persist_metric=None,
    commit=None,
):
    save = save or save_product
    persist_error = persist_error or record_error
    persist_metric = persist_metric or record_metric
    started_at = time.perf_counter()
    product = None
    error_category = None
    error_message = None

    try:
        product = _decode_product(message.value)
        is_valid, validation_errors = validate_product(product)
        if not is_valid:
            error_category = "validation"
            error_message = "; ".join(validation_errors)
    except (UnicodeDecodeError, json.JSONDecodeError, TypeError, ValueError) as error:
        error_category = "validation"
        error_message = f"Invalid JSON message: {error}"

    timestamp = datetime.now(timezone.utc).isoformat()
    product_id = product.get("id") if isinstance(product, dict) else None
    db_retries = 0

    if error_category is None:
        try:
            db_retries += int(save(product) or 0)
        except Exception as error:
            error_category = "database"
            db_retries += int(getattr(error, "retry_count", 0))
            error_message = f"MySQL processing failed: {error}"

    if error_category is not None:
        error_record = {
            "source_topic": message.topic,
            "product_id": product_id,
            "error_category": error_category,
            "error_message": error_message,
            "timestamp": timestamp,
            "source_partition": message.partition,
            "source_offset": message.offset,
            "product": product,
        }
        if publish is None:
            raise RuntimeError("An error-topic publisher is required")
        publish(error_record)
        db_retries += int(persist_error(error_record, message) or 0)

    processing_status = (
        "invalid" if error_category == "validation"
        else "failed" if error_category == "database"
        else "success"
    )
    metric = {
        "source_topic": message.topic,
        "source_partition": message.partition,
        "source_offset": message.offset,
        "product_id": product_id,
        "processing_status": processing_status,
        "processing_latency_ms": round(
            (time.perf_counter() - started_at) * 1000,
            3,
        ),
        "db_retries": db_retries,
        "processed_at": datetime.now(timezone.utc).isoformat(),
    }
    db_retries += int(persist_metric(metric) or 0)
    metric["db_retries"] = db_retries

    if error_category != "database" and commit is not None:
        commit(message)

    return {
        "processing_status": processing_status,
        "db_retries": db_retries,
        "committed": error_category != "database" and commit is not None,
    }


def run_consumer():
    active_consumer = None
    error_producer = None
    try:
        active_consumer = KafkaConsumer(
            PRODUCT_TOPIC,
            SIMULATED_TOPIC,
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            group_id=CONSUMER_GROUP,
            auto_offset_reset="earliest",
            enable_auto_commit=False,
        )
        error_producer = KafkaProducer(
            bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
            value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        )

        logger.info(
            "Waiting for messages from %s and %s",
            PRODUCT_TOPIC,
            SIMULATED_TOPIC,
        )

        for message in active_consumer:
            try:
                outcome = process_message(
                    message,
                    publish=lambda error_record: publish_error(
                        error_record,
                        error_producer,
                    ),
                    commit=lambda current: commit_message(
                        current,
                        active_consumer,
                    ),
                )
            except Exception:
                logger.exception(
                    "Message processing failed; leaving its offset uncommitted"
                )
                raise

            logger.info(
                "Processed %s[%s] offset %s: %s",
                message.topic,
                message.partition,
                message.offset,
                outcome["processing_status"],
            )
            if not outcome["committed"]:
                logger.error(
                    "Stopping consumer to avoid committing past an "
                    "unprocessed message"
                )
                raise RuntimeError(
                    "Consumer stopped with an uncommitted message"
                )
    except KeyboardInterrupt:
        logger.info("Consumer stopped")
    finally:
        if active_consumer is not None:
            active_consumer.close()
        if error_producer is not None:
            error_producer.close()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    logging.basicConfig(level=logging.INFO)
    run_consumer()
