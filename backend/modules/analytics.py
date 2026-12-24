import logging
from datetime import datetime, time, timedelta, timezone

from fastapi import APIRouter, HTTPException, Query

from backend.database.db_connection import get_connection
from backend.kafka_integration.config import SIMULATED_TOPIC


logger = logging.getLogger(__name__)
router = APIRouter(prefix="/analytics", tags=["Analytics"])


def _utc_naive(value):
    if value.tzinfo is None:
        return value
    return value.astimezone(timezone.utc).replace(tzinfo=None)


def _bucket_layout(start, end):
    hourly = end - start <= timedelta(days=2)
    if hourly:
        first = start.replace(minute=0, second=0, microsecond=0)
        step = timedelta(hours=1)
        date_format = "%Y-%m-%d %H:00:00"
    else:
        first = datetime.combine(start.date(), time.min)
        step = timedelta(days=1)
        date_format = "%Y-%m-%d"

    buckets = []
    current = first
    while current < end:
        buckets.append(
            current.strftime("%Y-%m-%d %H:00:00")
            if hourly else current.strftime("%Y-%m-%d")
        )
        current += step
    return buckets, date_format, "hour" if hourly else "day"


def _row_map(rows):
    return {str(row["bucket"]): row for row in rows}


def get_analytics(start, end):
    start = _utc_naive(start)
    end = _utc_naive(end)
    buckets, date_format, granularity = _bucket_layout(start, end)
    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor(dictionary=True)

        cursor.execute(
            """
            SELECT
                DATE_FORMAT(start_time, %s) AS bucket,
                COUNT(*) AS total_runs,
                SUM(LOWER(status) = 'success') AS successful_runs,
                SUM(LOWER(status) = 'failed') AS failed_runs,
                SUM(LOWER(status) NOT IN ('success', 'failed')) AS other_runs,
                AVG(
                    CASE WHEN end_time IS NOT NULL
                    THEN TIMESTAMPDIFF(MICROSECOND, start_time, end_time) / 1000
                    END
                ) AS average_duration_ms
            FROM pipeline_runs
            WHERE start_time >= %s AND start_time < %s
            GROUP BY bucket
            ORDER BY bucket
            """,
            (date_format, start, end),
        )
        pipeline_rows = _row_map(cursor.fetchall())

        cursor.execute(
            """
            SELECT
                DATE_FORMAT(processed_at, %s) AS bucket,
                COUNT(*) AS total_messages,
                SUM(status = 'success') AS successful_messages,
                SUM(status = 'invalid') AS invalid_messages,
                SUM(status = 'failed') AS failed_messages,
                COALESCE(SUM(db_retries), 0) AS retries,
                AVG(processing_latency_ms) AS average_latency_ms,
                SUM(topic = %s) AS simulated_messages,
                SUM(topic <> %s) AS other_topic_messages
            FROM kafka_processing_metrics
            WHERE processed_at >= %s AND processed_at < %s
            GROUP BY bucket
            ORDER BY bucket
            """,
            (
                date_format,
                SIMULATED_TOPIC,
                SIMULATED_TOPIC,
                start,
                end,
            ),
        )
        streaming_rows = _row_map(cursor.fetchall())

        cursor.execute(
            """
            WITH ranked_latency AS (
                SELECT
                    DATE_FORMAT(processed_at, %s) AS bucket,
                    processing_latency_ms AS latency_ms,
                    ROW_NUMBER() OVER (
                        PARTITION BY DATE_FORMAT(processed_at, %s)
                        ORDER BY processing_latency_ms
                    ) AS latency_rank,
                    COUNT(*) OVER (
                        PARTITION BY DATE_FORMAT(processed_at, %s)
                    ) AS sample_count
                FROM kafka_processing_metrics
                WHERE processed_at >= %s AND processed_at < %s
            )
            SELECT
                bucket,
                MAX(
                    CASE
                        WHEN latency_rank = CEIL(sample_count * 0.95)
                        THEN latency_ms
                    END
                ) AS p95_latency_ms
            FROM ranked_latency
            GROUP BY bucket
            """,
            (date_format, date_format, date_format, start, end),
        )
        latency_rows = _row_map(cursor.fetchall())

        cursor.execute(
            """
            SELECT
                DATE_FORMAT(occurred_at, %s) AS bucket,
                error_category,
                COUNT(*) AS error_count
            FROM kafka_errors
            WHERE occurred_at >= %s AND occurred_at < %s
            GROUP BY bucket, error_category
            ORDER BY bucket, error_category
            """,
            (date_format, start, end),
        )
        error_rows = cursor.fetchall()

        cursor.execute(
            """
            SELECT
                LEFT(error_message, 180) AS issue,
                COUNT(*) AS occurrences
            FROM kafka_errors
            WHERE occurred_at >= %s
              AND occurred_at < %s
              AND error_category = 'validation'
            GROUP BY LEFT(error_message, 180)
            ORDER BY occurrences DESC, issue
            LIMIT 10
            """,
            (start, end),
        )
        top_issues = cursor.fetchall()

        errors_by_bucket = {}
        error_categories = set()
        for row in error_rows:
            bucket = str(row["bucket"])
            category = str(row["error_category"])
            error_categories.add(category)
            errors_by_bucket.setdefault(bucket, {})[category] = int(
                row["error_count"] or 0
            )

        pipeline_series = []
        quality_series = []
        streaming_series = []
        error_series = []

        for bucket in buckets:
            pipeline = pipeline_rows.get(bucket, {})
            pipeline_total = int(pipeline.get("total_runs") or 0)
            successful_runs = int(pipeline.get("successful_runs") or 0)
            failed_runs = int(pipeline.get("failed_runs") or 0)
            other_runs = int(pipeline.get("other_runs") or 0)
            pipeline_series.append({
                "bucket": bucket,
                "total_runs": pipeline_total,
                "successful": successful_runs,
                "failed": failed_runs,
                "other": other_runs,
                "success_rate": (
                    round(successful_runs / pipeline_total * 100, 2)
                    if pipeline_total else None
                ),
                "average_duration_ms": (
                    round(float(pipeline["average_duration_ms"]), 3)
                    if pipeline.get("average_duration_ms") is not None
                    else None
                ),
            })

            stream = streaming_rows.get(bucket, {})
            successful_messages = int(stream.get("successful_messages") or 0)
            invalid_messages = int(stream.get("invalid_messages") or 0)
            failed_messages = int(stream.get("failed_messages") or 0)
            total_messages = int(stream.get("total_messages") or 0)
            retries = int(stream.get("retries") or 0)
            bucket_start = datetime.strptime(
                bucket,
                "%Y-%m-%d %H:%M:%S" if granularity == "hour" else "%Y-%m-%d",
            )
            bucket_end = bucket_start + (
                timedelta(hours=1)
                if granularity == "hour" else timedelta(days=1)
            )
            seconds_in_bucket = max(
                1,
                (
                    min(bucket_end, end) - max(bucket_start, start)
                ).total_seconds(),
            )
            quality_series.append({
                "bucket": bucket,
                "clean_messages": successful_messages,
                "affected_messages": invalid_messages + failed_messages,
                "invalid_messages": invalid_messages,
                "failed_messages": failed_messages,
            })
            streaming_series.append({
                "bucket": bucket,
                "total_messages": total_messages,
                "successful_messages": successful_messages,
                "invalid_messages": invalid_messages,
                "failed_messages": failed_messages,
                "retries": retries,
                "throughput_per_second": round(
                    total_messages / seconds_in_bucket, 4
                ),
                "average_latency_ms": (
                    round(float(stream["average_latency_ms"]), 3)
                    if stream.get("average_latency_ms") is not None
                    else None
                ),
                "p95_latency_ms": (
                    round(
                        float(
                            latency_rows.get(bucket, {}).get(
                                "p95_latency_ms"
                            )
                        ),
                        3,
                    )
                    if latency_rows.get(bucket, {}).get(
                        "p95_latency_ms"
                    ) is not None
                    else None
                ),
                "simulated_messages": int(
                    stream.get("simulated_messages") or 0
                ),
                "other_topic_messages": int(
                    stream.get("other_topic_messages") or 0
                ),
            })
            category_counts = errors_by_bucket.get(bucket, {})
            error_series.append({
                "bucket": bucket,
                "total_errors": sum(category_counts.values()),
                "categories": category_counts,
            })

        totals = {
            "pipeline_runs": sum(
                item["total_runs"] for item in pipeline_series
            ),
            "successful_runs": sum(
                item["successful"] for item in pipeline_series
            ),
            "failed_runs": sum(
                item["failed"] for item in pipeline_series
            ),
            "messages_processed": sum(
                item["total_messages"] for item in streaming_series
            ),
            "successful_messages": sum(
                item["successful_messages"] for item in streaming_series
            ),
            "invalid_messages": sum(
                item["invalid_messages"] for item in streaming_series
            ),
            "failed_messages": sum(
                item["failed_messages"] for item in streaming_series
            ),
            "retries": sum(item["retries"] for item in streaming_series),
            "error_events": sum(item["total_errors"] for item in error_series),
        }
        totals["success_rate"] = (
            round(totals["successful_runs"] / totals["pipeline_runs"] * 100, 2)
            if totals["pipeline_runs"] else None
        )

        return {
            "range": {
                "start": start.replace(tzinfo=timezone.utc).isoformat(),
                "end": end.replace(tzinfo=timezone.utc).isoformat(),
                "end_exclusive": True,
            },
            "granularity": granularity,
            "totals": totals,
            "pipeline": pipeline_series,
            "quality": quality_series,
            "streaming": streaming_series,
            "errors": error_series,
            "error_categories": sorted(error_categories),
            "top_validation_issues": [
                {
                    "issue": str(row["issue"]),
                    "occurrences": int(row["occurrences"]),
                }
                for row in top_issues
            ],
            "limitations": [
                "Historical quality scores and detailed missing/duplicate counts "
                "are not persisted; the quality chart uses stored Kafka outcomes.",
                "MySQL row-growth history is unavailable because cleaned_products "
                "is upserted without a change timestamp.",
                "The batch pipeline does not persist per-run record counts, so its "
                "activity series reports executions rather than rows.",
                "Kafka consumer lag and daily simulated-generation history are "
                "not persisted; existing monitoring exposes only current values.",
            ],
        }
    except Exception as error:
        logger.exception("Could not read historical analytics")
        raise HTTPException(
            status_code=503,
            detail="Historical analytics are unavailable",
        ) from error
    finally:
        if cursor:
            cursor.close()
        if connection and connection.is_connected():
            connection.close()


@router.get("/summary")
def analytics_summary(
    start: datetime | None = Query(default=None),
    end: datetime | None = Query(default=None),
):
    now = datetime.now(timezone.utc)
    end = end or now
    start = start or end - timedelta(days=7)
    if _utc_naive(start) >= _utc_naive(end):
        raise HTTPException(
            status_code=422,
            detail="The start time must be earlier than the end time",
        )
    return get_analytics(start, end)
