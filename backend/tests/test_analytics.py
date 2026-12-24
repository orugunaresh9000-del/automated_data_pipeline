from datetime import datetime

from fastapi.testclient import TestClient

from backend.main import app
from backend.modules import analytics
from backend.kafka_integration.config import SIMULATED_TOPIC


client = TestClient(app)


class AnalyticsCursor:
    def __init__(self, populated):
        self.populated = populated
        self.query = ""
        self.params = ()
        self.rows = []
        self.closed = False
        self.executed = []

    def execute(self, query, params=()):
        self.query = query
        self.params = params
        self.executed.append((query, params))
        if "FROM pipeline_runs" in query:
            self.rows = [{
                "bucket": "2026-12-24 10:00:00",
                "total_runs": 3,
                "successful_runs": 2,
                "failed_runs": 1,
                "other_runs": 0,
                "average_duration_ms": 1250,
            }] if self.populated else []
        elif "WITH ranked_latency" in query:
            self.rows = [{
                "bucket": "2026-12-24 10:00:00",
                "p95_latency_ms": 28.5,
            }] if self.populated else []
        elif "FROM kafka_processing_metrics" in query:
            self.rows = [{
                "bucket": "2026-12-24 10:00:00",
                "total_messages": 4,
                "successful_messages": 2,
                "invalid_messages": 1,
                "failed_messages": 1,
                "retries": 3,
                "average_latency_ms": 12.5,
                "simulated_messages": 2,
                "other_topic_messages": 2,
            }] if self.populated else []
        elif "LEFT(error_message" in query:
            self.rows = [{
                "issue": "Missing product title",
                "occurrences": 2,
            }] if self.populated else []
        elif "FROM kafka_errors" in query:
            self.rows = [{
                "bucket": "2026-12-24 10:00:00",
                "error_category": "validation",
                "error_count": 2,
            }] if self.populated else []

    def fetchall(self):
        return self.rows

    def close(self):
        self.closed = True


class AnalyticsConnection:
    def __init__(self, populated):
        self.active_cursor = AnalyticsCursor(populated)
        self.closed = False

    def cursor(self, dictionary=False):
        assert dictionary is True
        return self.active_cursor

    def is_connected(self):
        return True

    def close(self):
        self.closed = True


def install_connection(monkeypatch, populated):
    connection = AnalyticsConnection(populated)
    monkeypatch.setattr(analytics, "get_connection", lambda: connection)
    return connection


def test_analytics_api_returns_populated_indexed_timeseries(monkeypatch):
    connection = install_connection(monkeypatch, populated=True)
    response = client.get(
        "/analytics/summary",
        params={
            "start": "2026-12-24T10:15:00+00:00",
            "end": "2026-12-24T11:15:00+00:00",
        },
    )

    assert response.status_code == 200
    result = response.json()
    assert result["granularity"] == "hour"
    assert result["totals"]["pipeline_runs"] == 3
    assert result["totals"]["success_rate"] == 66.67
    assert result["totals"]["messages_processed"] == 4
    assert result["totals"]["error_events"] == 2
    assert result["pipeline"][0]["average_duration_ms"] == 1250
    assert result["streaming"][0]["p95_latency_ms"] == 28.5
    assert result["streaming"][0]["simulated_messages"] == 2
    assert result["top_validation_issues"][0]["issue"] == (
        "Missing product title"
    )
    assert "Historical quality scores" in result["limitations"][0]

    metric_query = next(
        (query, params)
        for query, params in connection.active_cursor.executed
        if "FROM kafka_processing_metrics" in query
        and "WITH ranked_latency" not in query
    )
    assert SIMULATED_TOPIC in metric_query[1]
    assert datetime(2026, 12, 24, 10, 15) in metric_query[1]
    assert datetime(2026, 12, 24, 11, 15) in metric_query[1]
    assert "processed_at >= %s AND processed_at < %s" in metric_query[0]
    assert connection.active_cursor.closed is True
    assert connection.closed is True


def test_analytics_api_returns_zero_filled_series_when_empty(monkeypatch):
    install_connection(monkeypatch, populated=False)
    response = client.get(
        "/analytics/summary",
        params={
            "start": "2026-12-24T10:00:00+00:00",
            "end": "2026-12-24T12:00:00+00:00",
        },
    )

    assert response.status_code == 200
    result = response.json()
    assert result["totals"]["pipeline_runs"] == 0
    assert result["totals"]["success_rate"] is None
    assert result["totals"]["messages_processed"] == 0
    assert len(result["pipeline"]) == 2
    assert [point["successful"] for point in result["pipeline"]] == [0, 0]
    assert [point["total_errors"] for point in result["errors"]] == [0, 0]
    assert result["top_validation_issues"] == []


def test_analytics_api_uses_daily_buckets_for_longer_ranges(monkeypatch):
    install_connection(monkeypatch, populated=False)
    response = client.get(
        "/analytics/summary",
        params={
            "start": "2026-12-20T00:00:00+00:00",
            "end": "2026-12-24T00:00:00+00:00",
        },
    )

    assert response.status_code == 200
    result = response.json()
    assert result["granularity"] == "day"
    assert len(result["streaming"]) == 4
    assert result["streaming"][0]["bucket"] == "2026-12-20"


def test_analytics_api_rejects_reversed_date_range():
    response = client.get(
        "/analytics/summary",
        params={
            "start": "2026-12-25T00:00:00+00:00",
            "end": "2026-12-24T00:00:00+00:00",
        },
    )

    assert response.status_code == 422
    assert "start time must be earlier" in response.json()["detail"]


def test_analytics_spa_contains_filters_and_all_chart_mounts():
    response = client.get("/dashboard-static/pages/analytics.html")

    assert response.status_code == 200
    page = response.text
    for element_id in (
        "analytics-range",
        "analytics-start",
        "analytics-end",
        "analytics-apply-button",
        "analytics-refresh-button",
        "execution-chart",
        "quality-chart",
        "analytics-streaming-chart",
        "analytics-volume-chart",
        "analytics-errors-chart",
    ):
        assert f'id="{element_id}"' in page
