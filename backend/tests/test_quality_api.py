from fastapi.testclient import TestClient

from backend.main import app
from backend.modules import dashboard


client = TestClient(app)


class QualityCursor:
    def __init__(self, records):
        self.records = records
        self.query = None
        self.closed = False

    def execute(self, query):
        self.query = query

    def fetchall(self):
        return self.records

    def close(self):
        self.closed = True


class QualityConnection:
    def __init__(self, records):
        self.active_cursor = QualityCursor(records)
        self.closed = False

    def cursor(self, dictionary=False):
        assert dictionary is True
        return self.active_cursor

    def is_connected(self):
        return True

    def close(self):
        self.closed = True


def test_quality_report_includes_current_kafka_inserted_database_rows(monkeypatch):
    records = [
        {
            "id": 1,
            "title": "Existing product",
            "category": "tools",
            "brand": "Acme",
            "price": 12.5,
            "stock": 4,
        },
        {
            "id": 900001,
            "title": "Kafka product",
            "category": "electronics",
            "brand": "StreamBrand",
            "price": 99.5,
            "stock": -1,
        },
    ]
    connection = QualityConnection(records)
    monkeypatch.setattr(dashboard, "get_connection", lambda: connection)

    response = client.get("/quality-report")

    assert response.status_code == 200
    report = response.json()
    assert report["total_records"] == 2
    assert report["affected_records"] == 1
    assert report["clean_records"] == 1
    assert report["data_quality_score"] == 50
    assert any(
        issue["product_id"] == "900001"
        and issue["issue_type"] == "Invalid Stock"
        for issue in report["issue_details"]["quality_issues"]
    )
    assert "FROM cleaned_products" in connection.active_cursor.query
    assert connection.active_cursor.closed is True
    assert connection.closed is True


def test_quality_issues_endpoint_keeps_compatible_response(monkeypatch):
    monkeypatch.setattr(
        dashboard,
        "get_connection",
        lambda: QualityConnection([{
            "id": 2,
            "title": None,
            "category": "tools",
            "brand": "Acme",
            "price": 12.5,
            "stock": 4,
        }]),
    )

    response = client.get("/quality-issues")

    assert response.status_code == 200
    body = response.json()
    assert body["total_issues"] == 1
    assert len(body["issues"]) == 1
    assert body["issues"][0]["issue_type"] == "Missing Value"
    assert body["issue_counts"]["Missing Value"] == 1


def test_quality_report_returns_service_unavailable_on_database_error(
    monkeypatch,
):
    def fail_connection():
        raise ConnectionError("MySQL is unavailable")

    monkeypatch.setattr(dashboard, "get_connection", fail_connection)

    response = client.get("/quality-report")

    assert response.status_code == 503
    assert response.json()["detail"] == "Current data quality is unavailable"
