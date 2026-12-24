import json
import math
import os
import tempfile
from datetime import date, datetime, time, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from backend.kafka_integration.config import (
    BATCH_SIZE,
    DAILY_RECORD_TARGET,
    DAILY_STATE_FILE,
    DAILY_TIMEZONE,
)


SECONDS_PER_DAY = 24 * 60 * 60
VALID_STATUSES = {
    "starting",
    "running",
    "waiting",
    "daily_limit_reached",
    "error",
    "stopped",
}


class DailyGenerationTracker:
    def __init__(
        self,
        state_file=DAILY_STATE_FILE,
        target=DAILY_RECORD_TARGET,
        batch_size=BATCH_SIZE,
        timezone_name=DAILY_TIMEZONE,
    ):
        if target <= 0:
            raise ValueError("target must be positive")
        if batch_size <= 0:
            raise ValueError("batch_size must be positive")

        self.state_file = Path(state_file)
        self.target = target
        self.batch_size = batch_size
        self.timezone = ZoneInfo(timezone_name)

    def _local_time(self, value=None):
        if value is None:
            return datetime.now(self.timezone)
        if value.tzinfo is None:
            return value.replace(tzinfo=self.timezone)
        return value.astimezone(self.timezone)

    def _empty_state(self, today):
        return {
            "date": today.isoformat(),
            "published_count": 0,
            "last_success_at": None,
            "status": "starting",
        }

    def _read_state(self):
        try:
            with self.state_file.open(encoding="utf-8") as state_file:
                state = json.load(state_file)
        except FileNotFoundError:
            return None
        except json.JSONDecodeError as error:
            raise RuntimeError(
                f"Invalid daily-generation state file: {self.state_file}"
            ) from error

        if not isinstance(state, dict):
            raise RuntimeError(
                f"Invalid daily-generation state file: {self.state_file}"
            )

        try:
            date.fromisoformat(state["date"])
            published_count = state["published_count"]
            status = state["status"]
        except (KeyError, TypeError, ValueError) as error:
            raise RuntimeError(
                f"Invalid daily-generation state file: {self.state_file}"
            ) from error

        if (
            isinstance(published_count, bool)
            or not isinstance(published_count, int)
            or published_count < 0
        ):
            raise RuntimeError(
                f"Invalid published count in state file: {self.state_file}"
            )
        if not isinstance(status, str) or status not in VALID_STATUSES:
            raise RuntimeError(
                f"Invalid generation status in state file: {self.state_file}"
            )

        last_success_at = state.get("last_success_at")
        if last_success_at is not None:
            try:
                datetime.fromisoformat(last_success_at)
            except (TypeError, ValueError) as error:
                raise RuntimeError(
                    f"Invalid last-success time in state file: {self.state_file}"
                ) from error

        return {
            "date": state["date"],
            "published_count": published_count,
            "last_success_at": last_success_at,
            "status": status,
        }

    def _write_state(self, state):
        self.state_file.parent.mkdir(parents=True, exist_ok=True)
        file_descriptor, temp_path = tempfile.mkstemp(
            prefix=f".{self.state_file.name}.",
            suffix=".tmp",
            dir=str(self.state_file.parent),
        )
        try:
            with os.fdopen(file_descriptor, "w", encoding="utf-8") as state_file:
                json.dump(state, state_file)
                state_file.flush()
                os.fsync(state_file.fileno())
            os.replace(temp_path, self.state_file)
        except Exception:
            try:
                os.unlink(temp_path)
            except FileNotFoundError:
                pass
            raise

    def _today_state(self, now, persist_reset=False):
        state = self._read_state()
        today = now.date().isoformat()
        if state is None or state["date"] != today:
            last_success_at = (
                state["last_success_at"] if state is not None else None
            )
            state = self._empty_state(now.date())
            state["last_success_at"] = last_success_at
            if persist_reset:
                self._write_state(state)
        return state

    def set_status(self, status, now=None):
        if status not in VALID_STATUSES:
            raise ValueError(f"Unsupported generation status: {status}")
        local_now = self._local_time(now)
        state = self._today_state(local_now, persist_reset=True)
        state["status"] = status
        self._write_state(state)

    def record_success(self, now=None):
        local_now = self._local_time(now)
        state = self._today_state(local_now, persist_reset=True)
        if state["published_count"] >= self.target:
            raise RuntimeError("The daily simulated event target is already reached")

        state["published_count"] += 1
        state["last_success_at"] = local_now.isoformat()
        state["status"] = "running"
        self._write_state(state)
        return self.statistics(local_now)

    def statistics(self, now=None):
        local_now = self._local_time(now)
        state = self._today_state(local_now)
        count = state["published_count"]
        status = (
            "daily_limit_reached"
            if count >= self.target
            else state["status"]
        )
        return {
            "date": local_now.date().isoformat(),
            "timezone": self.timezone.key,
            "daily_target": self.target,
            "batch_size": self.batch_size,
            "total_batches_per_day": math.ceil(
                self.target / self.batch_size
            ),
            "records_generated_today": count,
            "records_remaining": max(0, self.target - count),
            "completion_percentage": round(
                min(100, count / self.target * 100),
                2,
            ),
            "generation_status": status,
            "last_successful_generation_time": state["last_success_at"],
        }

    def seconds_until_next_midnight(self, now=None):
        local_now = self._local_time(now)
        tomorrow = local_now.date() + timedelta(days=1)
        midnight = datetime.combine(tomorrow, time.min, tzinfo=self.timezone)
        return max(0, (midnight - local_now).total_seconds())

    def seconds_until_next_batch(self, now=None):
        local_now = self._local_time(now)
        stats = self.statistics(local_now)
        remaining = stats["records_remaining"]
        if remaining == 0:
            return self.seconds_until_next_midnight(local_now)

        state = self._today_state(local_now, persist_reset=True)
        if state["status"] == "error" or not state["last_success_at"]:
            return 0

        last_success = self._local_time(
            datetime.fromisoformat(state["last_success_at"])
        )
        remaining_batches = math.ceil(remaining / self.batch_size)
        nominal_interval = (
            SECONDS_PER_DAY / stats["total_batches_per_day"]
        )
        interval_to_finish_today = (
            self.seconds_until_next_midnight(local_now) / remaining_batches
        )
        interval = min(nominal_interval, interval_to_finish_today)
        next_batch_at = last_success + timedelta(seconds=interval)
        return max(0, (next_batch_at - local_now).total_seconds())
