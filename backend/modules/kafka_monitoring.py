import logging
import math
from datetime import datetime, timezone

from fastapi import APIRouter, HTTPException, Query

from backend.database.db_connection import get_connection
from backend.kafka_integration.config import (
    CONSUMER_GROUP,
    ERROR_TOPIC,
    KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_ERROR_LIMIT,
    KAFKA_REQUEST_TIMEOUT_MS,
    PRODUCT_TOPIC,
    SIMULATED_TOPIC,
)
from backend.kafka_integration.daily_generation import DailyGenerationTracker


logger = logging.getLogger(__name__)
router = APIRouter(prefix="/kafka", tags=["Kafka monitoring"])
MONITORED_TOPICS = (PRODUCT_TOPIC, SIMULATED_TOPIC, ERROR_TOPIC)


def _create_monitor_consumer():
    from kafka import KafkaConsumer

    return KafkaConsumer(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        request_timeout_ms=KAFKA_REQUEST_TIMEOUT_MS,
        enable_auto_commit=False,
    )


def _create_admin_client():
    from kafka import KafkaAdminClient

    return KafkaAdminClient(
        bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
        request_timeout_ms=KAFKA_REQUEST_TIMEOUT_MS,
    )


def _consumer_group_offsets(admin):
    if hasattr(admin, "list_consumer_group_offsets"):
        return admin.list_consumer_group_offsets(CONSUMER_GROUP)
    return admin.list_group_offsets({CONSUMER_GROUP: None}).get(
        CONSUMER_GROUP,
        {},
    )


def _consumer_group_description(admin):
    if hasattr(admin, "describe_consumer_groups"):
        result = admin.describe_consumer_groups([CONSUMER_GROUP])
        description = result[CONSUMER_GROUP].result(
            timeout=KAFKA_REQUEST_TIMEOUT_MS / 1000
        )
        return {
            "state": getattr(description, "state", "unknown"),
            "members": getattr(description, "members", []),
        }
    description = admin.describe_groups([CONSUMER_GROUP])[CONSUMER_GROUP]
    if "state" not in description and "group_state" in description:
        description["state"] = description["group_state"]
    return description


def _utc_datetime(value):
    if isinstance(value, datetime):
        return value.replace(tzinfo=timezone.utc) if value.tzinfo is None else value
    return value


def get_kafka_lag():
    from kafka.structs import TopicPartition

    monitor_consumer = None
    admin = None

    try:
        monitor_consumer = _create_monitor_consumer()
        admin = _create_admin_client()
        committed_offsets = _consumer_group_offsets(admin)
        topics = []

        for topic in MONITORED_TOPICS:
            partitions = monitor_consumer.partitions_for_topic(topic)
            if not partitions:
                topics.append({
                    "topic": topic,
                    "status": "missing",
                    "partitions": [],
                })
                continue

            partition_ids = sorted(partitions)
            kafka_partitions = [
                TopicPartition(topic, pid)
                for pid in partition_ids
            ]
            end_offsets = monitor_consumer.end_offsets(kafka_partitions)
            beginning_offsets = monitor_consumer.beginning_offsets(
                kafka_partitions
            )
            partition_details = []
            consumer_group_subscribed = topic in (
                PRODUCT_TOPIC,
                SIMULATED_TOPIC,
            )

            for partition in kafka_partitions:
                committed = committed_offsets.get(partition)
                current_offset = (
                    committed.offset
                    if committed
                    else beginning_offsets[partition]
                    if consumer_group_subscribed
                    else None
                )
                log_end_offset = end_offsets[partition]
                partition_details.append({
                    "partition": partition.partition,
                    "current_offset": current_offset,
                    "log_end_offset": log_end_offset,
                    "lag": (
                        max(0, log_end_offset - current_offset)
                        if consumer_group_subscribed
                        else None
                    ),
                })

            topics.append({
                "topic": topic,
                "status": "available",
                "consumer_group_subscribed": consumer_group_subscribed,
                "partitions": partition_details,
                "total_lag": (
                    sum(item["lag"] for item in partition_details)
                    if consumer_group_subscribed
                    else None
                ),
            })

        return {
            "broker_status": "available",
            "consumer_group": CONSUMER_GROUP,
            "topics": topics,
            "checked_at": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as error:
        logger.warning("Kafka lag check failed: %s", error)
        return {
            "broker_status": "unavailable",
            "consumer_group": CONSUMER_GROUP,
            "topics": [],
            "error": str(error),
            "checked_at": datetime.now(timezone.utc).isoformat(),
        }
    finally:
        if monitor_consumer:
            monitor_consumer.close()
        if admin:
            admin.close()


def get_kafka_health():
    monitor_consumer = None
    admin = None
    broker_status = "unavailable"
    consumer_status = "unknown"
    consumer_state = None
    member_count = 0
    errors = []

    try:
        monitor_consumer = _create_monitor_consumer()
        monitor_consumer.topics()
        broker_status = "available"
    except Exception as error:
        errors.append(f"Broker unavailable: {error}")
    finally:
        if monitor_consumer:
            monitor_consumer.close()

    if broker_status == "available":
        try:
            admin = _create_admin_client()
            description = _consumer_group_description(admin)
            consumer_state = str(description.get("state", "unknown"))
            member_count = len(description.get("members", []))
            consumer_status = (
                "running" if member_count > 0 else "stopped"
            )
        except Exception as error:
            consumer_status = "stopped"
            errors.append(f"Consumer group status unavailable: {error}")
        finally:
            if admin:
                admin.close()

    database_status = "unavailable"
    connection = None
    cursor = None
    try:
        connection = get_connection()
        cursor = connection.cursor()
        cursor.execute("SELECT 1")
        cursor.fetchone()
        database_status = "available"
    except Exception as error:
        errors.append(f"MySQL unavailable: {error}")
    finally:
        if cursor:
            cursor.close()
        if connection and connection.is_connected():
            connection.close()

    return {
        "broker_status": broker_status,
        "consumer_status": consumer_status,
        "consumer_group": CONSUMER_GROUP,
        "consumer_group_state": consumer_state,
        "consumer_members": member_count,
        "database_status": database_status,
        "errors": errors,
        "checked_at": datetime.now(timezone.utc).isoformat(),
    }


def get_kafka_metrics():
    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor(dictionary=True)
        cursor.execute(
            """
            SELECT
                COUNT(*) AS total_messages_processed,
                SUM(status = 'success') AS successful_messages,
                SUM(status = 'failed') AS failed_messages,
                SUM(status = 'invalid') AS invalid_messages,
                COALESCE(SUM(db_retries), 0) AS database_retries,
                AVG(processing_latency_ms) AS average_latency_ms,
                SUM(
                    processed_at >= UTC_TIMESTAMP() - INTERVAL 60 SECOND
                ) AS recent_messages,
                MAX(processed_at) AS last_processed_at
            FROM kafka_processing_metrics
            """
        )
        row = cursor.fetchone() or {}
        cursor.execute(
            """
            SELECT processing_latency_ms
            FROM kafka_processing_metrics
            ORDER BY processed_at DESC
            LIMIT 10000
            """
        )
        latency_rows = cursor.fetchall()
        latencies = sorted(
            float(item["processing_latency_ms"])
            for item in latency_rows
            if item.get("processing_latency_ms") is not None
        )
        p95 = (
            latencies[max(0, math.ceil(len(latencies) * 0.95) - 1)]
            if latencies else 0
        )
        last_processed = _utc_datetime(row.get("last_processed_at"))

        return {
            "total_messages_processed": int(
                row.get("total_messages_processed") or 0
            ),
            "successful_messages": int(row.get("successful_messages") or 0),
            "failed_messages": int(row.get("failed_messages") or 0),
            "invalid_messages": int(row.get("invalid_messages") or 0),
            "database_retries": int(row.get("database_retries") or 0),
            "messages_per_second": round(
                float(row.get("recent_messages") or 0) / 60,
                3,
            ),
            "average_latency_ms": round(
                float(row.get("average_latency_ms") or 0),
                3,
            ),
            "p95_latency_ms": round(p95, 3),
            "last_processed_at": (
                last_processed.isoformat() if last_processed else None
            ),
            "measured_at": datetime.now(timezone.utc).isoformat(),
        }
    except Exception as error:
        logger.exception("Could not read Kafka processing metrics")
        raise HTTPException(
            status_code=503,
            detail=f"Kafka metrics unavailable: {error}",
        ) from error
    finally:
        if cursor:
            cursor.close()
        if connection and connection.is_connected():
            connection.close()


def get_recent_errors(limit):
    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor(dictionary=True)
        cursor.execute(
            """
            SELECT
                source_topic, source_partition, source_offset, product_id,
                error_category, error_message, occurred_at
            FROM kafka_errors
            ORDER BY occurred_at DESC
            LIMIT %s
            """,
            (limit,),
        )
        errors = cursor.fetchall()
        for error in errors:
            occurred_at = _utc_datetime(error.get("occurred_at"))
            if occurred_at:
                error["occurred_at"] = occurred_at.isoformat()
        return {"total_errors": len(errors), "errors": errors}
    except Exception as error:
        logger.exception("Could not read Kafka errors")
        raise HTTPException(
            status_code=503,
            detail=f"Kafka errors unavailable: {error}",
        ) from error
    finally:
        if cursor:
            cursor.close()
        if connection and connection.is_connected():
            connection.close()


def get_daily_generation_stats():
    return DailyGenerationTracker().statistics()


@router.get("/metrics")
def kafka_metrics():
    return get_kafka_metrics()


@router.get("/generation")
def kafka_generation():
    return get_daily_generation_stats()


@router.get("/lag")
def kafka_lag():
    return get_kafka_lag()


@router.get("/errors")
def kafka_errors(limit: int = Query(default=KAFKA_ERROR_LIMIT, ge=1, le=200)):
    return get_recent_errors(limit)


@router.get("/health")
def kafka_health():
    return get_kafka_health()


@router.get("/monitoring")
def kafka_monitoring():
    return {
        "health": get_kafka_health(),
        "metrics": get_kafka_metrics(),
        "lag": get_kafka_lag(),
        "recent_errors": get_recent_errors(KAFKA_ERROR_LIMIT),
        "daily_generation": get_daily_generation_stats(),
    }
