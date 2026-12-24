
from types import SimpleNamespace

from backend.kafka_integration.consumer import (
    DatabaseRetryError,
    process_message,
)


def test_permanent_database_failure():
    published_errors = []
    recorded_errors = []
    recorded_metrics = []
    committed_messages = []

    # Simulate a database operation that exhausted its retries.
    def save_product(product):
        raise DatabaseRetryError(
            "Simulated database unavailable",
            retry_count=2
        )

    def publish_error(error_record):
        published_errors.append(error_record)

    def persist_error(error_record, message):
        recorded_errors.append(error_record)
        return 0

    def persist_metric(metric):
        recorded_metrics.append(metric)
        return 0

    def commit_message(message):
        committed_messages.append(message)

    # Simulated Kafka message
    message = SimpleNamespace(
        value={
            "id": 999999,
            "title": "Test Laptop",
            "category": "electronics",
            "brand": "TestBrand",
            "price": 50000,
            "stock": 10
        },
        topic="product_data",
        partition=0,
        offset=100
    )

    outcome = process_message(
        message,
        save=save_product,
        publish=publish_error,
        persist_error=persist_error,
        persist_metric=persist_metric,
        commit=commit_message
    )

    print("\nPermanent Database Failure Test")
    print("--------------------------------")
    print("Processing status:", outcome["processing_status"])
    print("Retry count:", outcome["db_retries"])
    print("Error topic messages:", len(published_errors))
    print("Recorded errors:", len(recorded_errors))
    print("Recorded metrics:", len(recorded_metrics))
    print("Committed messages:", len(committed_messages))

    assert outcome["processing_status"] == "failed"
    assert outcome["db_retries"] == 2
    assert len(published_errors) == 1
    assert len(recorded_errors) == 1
    assert len(recorded_metrics) == 1
    assert len(committed_messages) == 0
    assert outcome["committed"] is False

    print("\nTEST PASSED!")


if __name__ == "__main__":
    test_permanent_database_failure()
