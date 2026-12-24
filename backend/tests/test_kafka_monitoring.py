from datetime import datetime

from fastapi.testclient import TestClient
from kafka.structs import OffsetAndMetadata, TopicPartition

from backend.main import app
from backend.modules import kafka_monitoring


client = TestClient(app)


def test_monitoring_api_responses(monkeypatch):
    metrics = {"total_messages_processed": 12}
    lag = {"broker_status": "available", "topics": []}
    errors = {"total_errors": 1, "errors": []}
    health = {"broker_status": "available", "consumer_status": "running"}
    generation = {"daily_target": 500, "records_generated_today": 5}

    monkeypatch.setattr(
        kafka_monitoring, "get_kafka_metrics", lambda: metrics
    )
    monkeypatch.setattr(
        kafka_monitoring, "get_kafka_lag", lambda: lag
    )
    monkeypatch.setattr(
        kafka_monitoring, "get_recent_errors", lambda limit: errors
    )
    monkeypatch.setattr(
        kafka_monitoring, "get_kafka_health", lambda: health
    )
    monkeypatch.setattr(
        kafka_monitoring,
        "get_daily_generation_stats",
        lambda: generation,
    )

    assert client.get("/kafka/metrics").json() == metrics
    assert client.get("/kafka/lag").json() == lag
    assert client.get("/kafka/errors").json() == errors
    assert client.get("/kafka/health").json() == health
    assert client.get("/kafka/generation").json() == generation
    response = client.get("/kafka/monitoring")
    assert response.status_code == 200
    assert response.json() == {
        "health": health,
        "metrics": metrics,
        "lag": lag,
        "recent_errors": errors,
        "daily_generation": generation,
    }


def test_dashboard_contains_kafka_monitoring_and_one_navigation_item():
    page_response = client.get(
        "/dashboard-static/pages/dashboard.html"
    )
    index_response = client.get("/")

    assert page_response.status_code == 200
    assert index_response.status_code == 200

    page = page_response.text
    index = index_response.text
    required_ids = [
        "kafka-broker-status",
        "kafka-consumer-status",
        "kafka-consumer-group-state",
        "kafka-consumer-members",
        "kafka-database-status",
        "kafka-total-processed",
        "kafka-successful",
        "kafka-failed",
        "kafka-invalid",
        "kafka-retries",
        "kafka-throughput",
        "kafka-average-latency",
        "kafka-p95-latency",
        "kafka-partitions-body",
        "kafka-errors-body",
        "daily-generation-target",
        "daily-generation-date",
        "daily-generation-count",
        "daily-generation-remaining",
        "daily-generation-percent",
        "daily-generation-status",
        "daily-generation-last",
    ]

    assert all(f'id="{element_id}"' in page for element_id in required_ids)
    monitoring_page = client.get(
        "/dashboard-static/pages/kafka_monitoring.html"
    )
    assert monitoring_page.status_code == 200
    assert all(
        f'id="{element_id}"' in monitoring_page.text
        for element_id in required_ids
        if element_id.startswith("daily-generation-")
    )
    assert index.count('data-section="kafka-monitoring"') == 1


def test_lag_uses_consumer_offset_and_log_end_offset(monkeypatch):
    expected_partition = TopicPartition(kafka_monitoring.PRODUCT_TOPIC, 0)
    error_partition = TopicPartition(kafka_monitoring.ERROR_TOPIC, 0)

    class MonitorConsumer:
        def partitions_for_topic(self, topic):
            return (
                {0}
                if topic in (
                    kafka_monitoring.PRODUCT_TOPIC,
                    kafka_monitoring.ERROR_TOPIC,
                )
                else None
            )

        def end_offsets(self, partitions):
            return {
                expected_partition: 15,
                error_partition: 4,
            }

        def beginning_offsets(self, partitions):
            return {
                expected_partition: 0,
                error_partition: 0,
            }

        def close(self):
            pass

    class Admin:
        def list_consumer_group_offsets(self, group_id):
            return {
                expected_partition: OffsetAndMetadata(9, "")
            }

        def close(self):
            pass

    monkeypatch.setattr(
        kafka_monitoring, "_create_monitor_consumer", MonitorConsumer
    )
    monkeypatch.setattr(kafka_monitoring, "_create_admin_client", Admin)

    result = kafka_monitoring.get_kafka_lag()
    topic = next(
        item for item in result["topics"]
        if item["topic"] == kafka_monitoring.PRODUCT_TOPIC
    )

    assert topic["status"] == "available"
    assert topic["partitions"] == [{
        "partition": 0,
        "current_offset": 9,
        "log_end_offset": 15,
        "lag": 6,
    }]
    assert topic["total_lag"] == 6
    error_topic = next(
        item for item in result["topics"]
        if item["topic"] == kafka_monitoring.ERROR_TOPIC
    )
    assert error_topic["consumer_group_subscribed"] is False
    assert error_topic["total_lag"] is None
    assert all(
        topic_result["status"] == "missing"
        for topic_result in result["topics"]
        if topic_result["topic"] == kafka_monitoring.SIMULATED_TOPIC
    )


def test_lag_reports_unavailable_broker_gracefully(monkeypatch):
    class UnavailableConsumer:
        def __init__(self):
            raise RuntimeError("broker unavailable")

    monkeypatch.setattr(
        kafka_monitoring, "_create_monitor_consumer", UnavailableConsumer
    )

    result = kafka_monitoring.get_kafka_lag()

    assert result["broker_status"] == "unavailable"
    assert "broker unavailable" in result["error"]


def test_metrics_calculate_counts_throughput_and_p95(monkeypatch):
    class Cursor:
        def __init__(self):
            self.query_count = 0

        def execute(self, query):
            self.query_count += 1

        def fetchone(self):
            return {
                "total_messages_processed": 4,
                "successful_messages": 2,
                "failed_messages": 1,
                "invalid_messages": 1,
                "database_retries": 3,
                "average_latency_ms": 12.5,
                "recent_messages": 5,
                "last_processed_at": datetime(2026, 12, 23, 10, 0),
            }

        def fetchall(self):
            return [
                {"processing_latency_ms": 1},
                {"processing_latency_ms": 10},
                {"processing_latency_ms": 20},
                {"processing_latency_ms": 30},
            ]

        def close(self):
            pass

    class Connection:
        def cursor(self, dictionary=False):
            assert dictionary is True
            return Cursor()

        def is_connected(self):
            return True

        def close(self):
            pass

    monkeypatch.setattr(
        kafka_monitoring, "get_connection", lambda: Connection()
    )

    result = kafka_monitoring.get_kafka_metrics()

    assert result["total_messages_processed"] == 4
    assert result["successful_messages"] == 2
    assert result["failed_messages"] == 1
    assert result["invalid_messages"] == 1
    assert result["database_retries"] == 3
    assert result["messages_per_second"] == 0.083
    assert result["average_latency_ms"] == 12.5
    assert result["p95_latency_ms"] == 30
