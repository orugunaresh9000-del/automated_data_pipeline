import importlib
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pytest

from backend.kafka_integration import config
from backend.kafka_integration.daily_generation import DailyGenerationTracker
from backend.kafka_integration import simulated_data_producer as simulated


def test_default_target_is_100_batches_distributed_across_the_day(tmp_path):
    timezone = ZoneInfo("Asia/Kolkata")
    start = datetime(2026, 12, 24, 0, 0, tzinfo=timezone)
    tracker = DailyGenerationTracker(
        state_file=tmp_path / "daily.json",
        target=500,
        batch_size=5,
        timezone_name="Asia/Kolkata",
    )

    assert tracker.statistics(start)["total_batches_per_day"] == 100
    tracker.record_success(start)
    assert tracker.seconds_until_next_batch(
        start + timedelta(seconds=1)
    ) == pytest.approx(863, abs=0.1)


def test_daily_target_prevents_publishing_more_than_500_records(tmp_path):
    tracker = DailyGenerationTracker(
        state_file=tmp_path / "daily.json",
        target=500,
        batch_size=5,
    )
    now = datetime(2026, 12, 24, 9, 0, tzinfo=ZoneInfo("Asia/Kolkata"))

    for _ in range(500):
        tracker.record_success(now)

    stats = tracker.statistics(now)
    assert stats["records_generated_today"] == 500
    assert stats["records_remaining"] == 0
    assert stats["completion_percentage"] == 100
    assert stats["generation_status"] == "daily_limit_reached"
    with pytest.raises(RuntimeError, match="target is already reached"):
        tracker.record_success(now)


def test_partial_batch_counts_only_acknowledged_events(tmp_path, monkeypatch):
    tracker = DailyGenerationTracker(
        state_file=tmp_path / "daily.json",
        target=5,
        batch_size=5,
    )
    attempts = []

    def publish(_producer, event):
        attempts.append(event)
        if event == "failed":
            raise OSError("Kafka publish failed")
        return object()

    monkeypatch.setattr(simulated, "publish_event", publish)
    with pytest.raises(OSError, match="Kafka publish failed"):
        simulated.publish_batch(
            object(),
            ["acknowledged", "failed", "not-attempted"],
            tracker,
        )

    assert attempts == ["acknowledged", "failed"]
    assert tracker.statistics()["records_generated_today"] == 1


def test_producer_restart_resumes_persisted_count(tmp_path):
    state_file = tmp_path / "daily.json"
    now = datetime(2026, 12, 24, 10, 0, tzinfo=ZoneInfo("Asia/Kolkata"))
    first_run = DailyGenerationTracker(state_file, target=20, batch_size=5)
    first_run.record_success(now)
    first_run.record_success(now)

    restarted = DailyGenerationTracker(state_file, target=20, batch_size=5)

    stats = restarted.statistics(now)
    assert stats["records_generated_today"] == 2
    assert stats["records_remaining"] == 18
    assert stats["last_successful_generation_time"] == now.isoformat()


def test_daily_count_resets_at_midnight_in_configured_timezone(tmp_path):
    timezone = ZoneInfo("Asia/Kolkata")
    tracker = DailyGenerationTracker(
        state_file=tmp_path / "daily.json",
        target=10,
        batch_size=5,
        timezone_name="Asia/Kolkata",
    )
    before_midnight = datetime(2026, 12, 24, 23, 59, tzinfo=timezone)
    after_midnight = datetime(2026, 12, 25, 0, 1, tzinfo=timezone)

    tracker.record_success(before_midnight)
    reset_stats = tracker.statistics(after_midnight)
    assert reset_stats["records_generated_today"] == 0
    assert (
        reset_stats["last_successful_generation_time"]
        == before_midnight.isoformat()
    )

    tracker.record_success(after_midnight)
    stats = tracker.statistics(after_midnight)
    assert stats["date"] == "2026-12-25"
    assert stats["records_generated_today"] == 1
    assert stats["timezone"] == "Asia/Kolkata"


def test_daily_target_and_batch_size_are_environment_configurable(
    monkeypatch,
):
    monkeypatch.setenv("DAILY_RECORD_TARGET", "23")
    monkeypatch.setenv("BATCH_SIZE", "4")

    try:
        configured = importlib.reload(config)
        assert configured.DAILY_RECORD_TARGET == 23
        assert configured.BATCH_SIZE == 4
    finally:
        monkeypatch.undo()
        importlib.reload(config)
