from types import SimpleNamespace

import pytest

from backend.kafka_integration import simulated_data_producer as simulated
from backend.kafka_integration.consumer import validate_product


class Future:
    def __init__(self, result=None, error=None):
        self.result = result
        self.error = error

    def get(self, timeout):
        if self.error:
            raise self.error
        return self.result


class Producer:
    def __init__(self, send_results=None):
        self.send_results = list(send_results or [])
        self.sent = []
        self.flushed = False
        self.closed = False

    def send(self, topic, key, value):
        self.sent.append((topic, key, value))
        return self.send_results.pop(0)

    def flush(self):
        self.flushed = True

    def close(self):
        self.closed = True


def test_generated_event_matches_consumer_schema_and_has_unique_ids():
    events = simulated.generate_event_batch(batch_size=20, invalid_percentage=0)

    assert len({event["event_id"] for event in events}) == 20
    for event in events:
        assert set(event) == {
            "event_id",
            "event_timestamp",
            "id",
            "title",
            "category",
            "brand",
            "price",
            "stock",
        }
        assert event["event_id"]
        assert event["event_timestamp"].endswith("+00:00")
        assert validate_product(event)[0] is True


def test_daily_target_caps_batch_and_shutdown_is_graceful(
    monkeypatch,
    tmp_path,
):
    producer = Producer()
    generated_events = []
    requested_batches = []
    monkeypatch.setattr(simulated, "SIMULATED_INVALID_PERCENTAGE", 0)
    monkeypatch.setattr(simulated, "create_producer", lambda: producer)
    monkeypatch.setattr(
        simulated,
        "generate_event_batch",
        lambda **kwargs: (
            requested_batches.append(kwargs)
            or generated_events.extend([{"id": 1}, {"id": 2}, {"id": 3}])
            or generated_events
        ),
    )
    published_events = []
    monkeypatch.setattr(
        simulated,
        "publish_event",
        lambda _producer, event: published_events.append(event),
    )
    sleeps = []

    def stop_after_one_batch(delay):
        sleeps.append(delay)
        raise KeyboardInterrupt

    monkeypatch.setattr(simulated.time, "sleep", stop_after_one_batch)

    class Tracker:
        state_file = tmp_path / "daily.json"
        target = 3
        batch_size = 5
        timezone = SimpleNamespace(key="Asia/Kolkata")

        def __init__(self):
            self.count = 0
            self.statuses = []

        def statistics(self):
            return {"records_remaining": self.target - self.count}

        def seconds_until_next_batch(self):
            return 0

        def seconds_until_next_midnight(self):
            return 7

        def set_status(self, status):
            self.statuses.append(status)

        def record_success(self):
            self.count += 1

    tracker = Tracker()
    simulated.start_stream(tracker=tracker)

    assert requested_batches == [{
        "batch_size": 3,
        "invalid_percentage": 0,
    }]
    assert len(published_events) == 3
    assert tracker.count == tracker.target
    assert sleeps == [7]
    assert tracker.statuses == [
        "running",
        "daily_limit_reached",
        "stopped",
    ]
    assert producer.flushed is True
    assert producer.closed is True


def test_stream_refuses_a_second_instance():
    assert simulated._stream_lock.acquire(blocking=False)
    try:
        with pytest.raises(
            RuntimeError,
            match="already running",
        ):
            simulated.start_stream()
    finally:
        simulated._stream_lock.release()


def test_persistent_lock_prevents_a_second_producer(tmp_path):
    state_file = tmp_path / "daily.json"
    lock = simulated.acquire_process_lock(state_file)
    try:
        with pytest.raises(simulated.ProducerAlreadyRunningError):
            simulated.acquire_process_lock(state_file)
    finally:
        simulated.release_process_lock(lock)

    next_lock = simulated.acquire_process_lock(state_file)
    simulated.release_process_lock(next_lock)


def test_batch_generates_requested_invalid_test_events():
    events = simulated.generate_event_batch(batch_size=4, invalid_percentage=100)

    assert len(events) == 4
    assert all(not validate_product(event)[0] for event in events)
    assert all(event["stock"] < 0 for event in events)


def test_publish_event_waits_for_kafka_acknowledgment():
    result = SimpleNamespace(partition=2, offset=19)
    producer = Producer([Future(result=result)])
    event = simulated.generate_product_event()

    published = simulated.publish_event(producer, event)

    assert published is result
    assert producer.sent == [
        (simulated.SIMULATED_TOPIC, event["event_id"], event)
    ]


def test_publish_event_retries_temporary_failure(monkeypatch):
    result = SimpleNamespace(partition=0, offset=4)
    producer = Producer([
        Future(error=OSError("temporary Kafka failure")),
        Future(result=result),
    ])
    delays = []
    monkeypatch.setattr(simulated, "SIMULATED_PUBLISH_RETRY_ATTEMPTS", 2)
    monkeypatch.setattr(simulated, "SIMULATED_PUBLISH_RETRY_DELAY_SECONDS", 0.25)
    monkeypatch.setattr(simulated.time, "sleep", delays.append)

    published = simulated.publish_event(
        producer,
        simulated.generate_product_event(),
    )

    assert published is result
    assert len(producer.sent) == 2
    assert delays == [0.25]


def test_publish_event_surfaces_exhausted_failures(monkeypatch):
    producer = Producer([
        Future(error=OSError("Kafka unavailable")),
        Future(error=OSError("Kafka unavailable")),
    ])
    monkeypatch.setattr(simulated, "SIMULATED_PUBLISH_RETRY_ATTEMPTS", 2)
    monkeypatch.setattr(simulated, "SIMULATED_PUBLISH_RETRY_DELAY_SECONDS", 0)

    with pytest.raises(OSError, match="Kafka unavailable"):
        simulated.publish_event(producer, simulated.generate_product_event())

    assert len(producer.sent) == 2
