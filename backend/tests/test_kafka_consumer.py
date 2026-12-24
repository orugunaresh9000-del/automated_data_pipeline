from types import SimpleNamespace

from backend.kafka_integration import consumer as kafka_consumer


def make_message(value, topic="product_data", partition=0, offset=4):
    return SimpleNamespace(
        value=value,
        topic=topic,
        partition=partition,
        offset=offset,
    )


def valid_product():
    return {
        "id": 8,
        "title": "Widget",
        "category": "tools",
        "price": 12.5,
        "stock": 3,
    }


def test_successful_message_is_recorded_and_committed():
    calls = []
    message = make_message(valid_product())

    outcome = kafka_consumer.process_message(
        message,
        save=lambda product: calls.append(("save", product)) or 0,
        persist_metric=lambda metric: calls.append(("metric", metric)) or 0,
        commit=lambda item: calls.append(("commit", item)),
    )

    assert outcome["processing_status"] == "success"
    assert outcome["committed"] is True
    assert [call[0] for call in calls] == ["save", "metric", "commit"]


def test_invalid_message_is_published_persisted_and_committed():
    calls = []
    message = make_message({
        "id": -1,
        "title": "",
        "category": "tools",
        "price": 12.5,
        "stock": 3,
    })

    outcome = kafka_consumer.process_message(
        message,
        save=lambda product: (_ for _ in ()).throw(
            AssertionError("invalid records must not be stored")
        ),
        publish=lambda error: calls.append(("publish", error)),
        persist_error=lambda error, item: (
            calls.append(("error", error, item)) or 0
        ),
        persist_metric=lambda metric: calls.append(("metric", metric)) or 0,
        commit=lambda item: calls.append(("commit", item)),
    )

    assert outcome["processing_status"] == "invalid"
    assert outcome["committed"] is True
    published = calls[0][1]
    assert published["source_topic"] == "product_data"
    assert published["product_id"] == -1
    assert published["error_category"] == "validation"
    assert published["timestamp"]
    assert "Invalid product ID" in published["error_message"]
    assert [call[0] for call in calls] == [
        "publish",
        "error",
        "metric",
        "commit",
    ]


def test_database_retry_retries_configured_times(monkeypatch):
    attempts = []
    monkeypatch.setattr(kafka_consumer, "DB_RETRY_ATTEMPTS", 3)
    monkeypatch.setattr(kafka_consumer, "DB_RETRY_DELAY_SECONDS", 0)
    monkeypatch.setattr(kafka_consumer.time, "sleep", lambda delay: None)

    def operation():
        attempts.append(True)
        if len(attempts) < 3:
            raise RuntimeError("temporary MySQL failure")
        return "saved"

    result, retry_count = kafka_consumer._run_with_db_retry(operation)

    assert result == "saved"
    assert retry_count == 2
    assert len(attempts) == 3


def test_error_topic_publisher_waits_for_delivery():
    delivery = []

    class Future:
        def get(self, timeout):
            delivery.append(("get", timeout))

    class Producer:
        def send(self, topic, value):
            delivery.append(("send", topic, value))
            return Future()

    error = {"error_category": "validation"}
    kafka_consumer.publish_error(error, Producer())

    assert delivery == [
        ("send", kafka_consumer.ERROR_TOPIC, error),
        ("get", 10),
    ]


def test_failed_database_processing_never_commits_offset():
    calls = []
    message = make_message(valid_product())

    outcome = kafka_consumer.process_message(
        message,
        save=lambda product: (_ for _ in ()).throw(
            RuntimeError("database unavailable")
        ),
        publish=lambda error: calls.append(("publish", error)),
        persist_error=lambda error, item: calls.append(("error", error)) or 0,
        persist_metric=lambda metric: calls.append(("metric", metric)) or 0,
        commit=lambda item: calls.append(("commit", item)),
    )

    assert outcome["processing_status"] == "failed"
    assert outcome["committed"] is False
    assert "commit" not in [call[0] for call in calls]
    assert calls[0][1]["error_category"] == "database"


def test_uncommitted_message_stops_consumer_with_failure(monkeypatch):
    class ActiveConsumer:
        closed = False

        def __iter__(self):
            return iter([make_message(valid_product())])

        def close(self):
            self.closed = True

    class ErrorProducer:
        closed = False

        def close(self):
            self.closed = True

    active_consumer = ActiveConsumer()
    error_producer = ErrorProducer()
    monkeypatch.setattr(
        kafka_consumer,
        "KafkaConsumer",
        lambda *args, **kwargs: active_consumer,
    )
    monkeypatch.setattr(
        kafka_consumer,
        "KafkaProducer",
        lambda *args, **kwargs: error_producer,
    )
    monkeypatch.setattr(
        kafka_consumer,
        "process_message",
        lambda *args, **kwargs: {
            "processing_status": "failed",
            "committed": False,
        },
    )

    try:
        kafka_consumer.run_consumer()
    except RuntimeError as error:
        assert str(error) == "Consumer stopped with an uncommitted message"
    else:
        raise AssertionError("An uncommitted message must fail the service")

    assert active_consumer.closed is True
    assert error_producer.closed is True
