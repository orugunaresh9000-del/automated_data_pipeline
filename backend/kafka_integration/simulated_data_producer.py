
import errno
import logging
import os
import random
import signal
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

from backend.kafka_integration.config import (
    BATCH_SIZE,
    SIMULATED_INVALID_PERCENTAGE,
    SIMULATED_PUBLISH_RETRY_ATTEMPTS,
    SIMULATED_PUBLISH_RETRY_DELAY_SECONDS,
    SIMULATED_TOPIC,
)
from backend.kafka_integration.daily_generation import DailyGenerationTracker
from backend.kafka_integration.producer import create_producer


logger = logging.getLogger(__name__)
_stream_lock = threading.Lock()


class ProducerAlreadyRunningError(RuntimeError):
    pass


def acquire_process_lock(state_file):
    lock_file = Path(state_file).with_name(
        f"{Path(state_file).name}.producer.lock"
    )
    lock_file.parent.mkdir(parents=True, exist_ok=True)
    file_descriptor = os.open(
        str(lock_file),
        os.O_CREAT | os.O_RDWR,
        0o600,
    )
    try:
        if os.name == "nt":
            import msvcrt

            if os.fstat(file_descriptor).st_size == 0:
                os.write(file_descriptor, b"\0")
            os.lseek(file_descriptor, 0, os.SEEK_SET)
            msvcrt.locking(file_descriptor, msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(
                file_descriptor,
                fcntl.LOCK_EX | fcntl.LOCK_NB,
            )
    except OSError as error:
        os.close(file_descriptor)
        if error.errno in (errno.EACCES, errno.EAGAIN, errno.EDEADLK):
            raise ProducerAlreadyRunningError(
                "Another simulated producer already holds the state lock"
            ) from error
        raise
    return file_descriptor


def release_process_lock(file_descriptor):
    if file_descriptor is None:
        return
    try:
        if os.name == "nt":
            import msvcrt

            os.lseek(file_descriptor, 0, os.SEEK_SET)
            msvcrt.locking(file_descriptor, msvcrt.LK_UNLCK, 1)
        else:
            import fcntl

            fcntl.flock(file_descriptor, fcntl.LOCK_UN)
    finally:
        os.close(file_descriptor)


def generate_product_event(*, invalid=False):
    stock = -1 if invalid else random.randint(1, 500)
    return {
        "event_id": str(uuid.uuid4()),
        "event_timestamp": datetime.now(timezone.utc).isoformat(),
        "id": random.randint(1000, 999999),
        "title": random.choice([
            "Laptop",
            "Smartphone",
            "Keyboard",
            "Monitor",
            "Headphones"
        ]),
        "category": random.choice([
            "electronics",
            "accessories",
            "computers"
        ]),
        "brand": "SimulatedBrand",
        "price": round(random.uniform(100, 100000), 2),
        "stock": stock,
    }


def generate_event_batch(batch_size=None, invalid_percentage=None):
    batch_size = BATCH_SIZE if batch_size is None else batch_size
    invalid_percentage = (
        SIMULATED_INVALID_PERCENTAGE
        if invalid_percentage is None else invalid_percentage
    )
    if batch_size <= 0:
        raise ValueError("batch_size must be positive")
    if not 0 <= invalid_percentage <= 100:
        raise ValueError("invalid_percentage must be between 0 and 100")

    return [
        generate_product_event(
            invalid=random.random() * 100 < invalid_percentage
        )
        for _ in range(batch_size)
    ]


def publish_event(producer, event):
    for attempt in range(1, SIMULATED_PUBLISH_RETRY_ATTEMPTS + 1):
        try:
            future = producer.send(
                SIMULATED_TOPIC,
                key=event["event_id"],
                value=event,
            )
            result = future.get(timeout=10)
            logger.info(
                "Published event %s to partition %s offset %s",
                event["event_id"],
                result.partition,
                result.offset,
            )
            return result
        except Exception:
            if attempt == SIMULATED_PUBLISH_RETRY_ATTEMPTS:
                logger.exception(
                    "Could not publish event %s after %s attempts",
                    event["event_id"],
                    attempt,
                )
                raise

            logger.warning(
                "Publishing event %s failed (attempt %s/%s); retrying in "
                "%s seconds",
                event["event_id"],
                attempt,
                SIMULATED_PUBLISH_RETRY_ATTEMPTS,
                SIMULATED_PUBLISH_RETRY_DELAY_SECONDS,
                exc_info=True,
            )
            time.sleep(SIMULATED_PUBLISH_RETRY_DELAY_SECONDS)


def publish_batch(producer, events, tracker):
    published_count = 0
    for event in events:
        publish_event(producer, event)
        tracker.record_success()
        published_count += 1
    return published_count


def start_stream(tracker=None):
    if not _stream_lock.acquire(blocking=False):
        raise ProducerAlreadyRunningError(
            "The simulated event stream is already running"
        )

    producer = None
    process_lock = None
    generation_tracker = tracker
    try:
        if generation_tracker is None:
            generation_tracker = DailyGenerationTracker()
        process_lock = acquire_process_lock(generation_tracker.state_file)
        logger.info(
            "Daily simulated event stream started: topic=%s target=%s "
            "batch_size=%s timezone=%s invalid_percentage=%s",
            SIMULATED_TOPIC,
            generation_tracker.target,
            generation_tracker.batch_size,
            generation_tracker.timezone.key,
            SIMULATED_INVALID_PERCENTAGE,
        )

        while True:
            stats = generation_tracker.statistics()
            if stats["records_remaining"] == 0:
                generation_tracker.set_status("daily_limit_reached")
                delay = generation_tracker.seconds_until_next_midnight()
                logger.info(
                    "Daily event target reached; resuming in %.1f seconds",
                    delay,
                )
                time.sleep(delay)
                continue

            delay = generation_tracker.seconds_until_next_batch()
            if delay > 0:
                generation_tracker.set_status("waiting")
                time.sleep(delay)
                continue

            if producer is None:
                producer = create_producer()

            generation_tracker.set_status("running")
            batch_size = min(
                generation_tracker.batch_size,
                stats["records_remaining"],
            )
            events = generate_event_batch(
                batch_size=batch_size,
                invalid_percentage=SIMULATED_INVALID_PERCENTAGE,
            )
            logger.info("Generated batch of %s events", len(events))

            published_count = publish_batch(
                producer,
                events,
                generation_tracker,
            )
            logger.info("Published batch of %s events", published_count)
    except KeyboardInterrupt:
        logger.info("Shutdown requested; stopping simulated event stream")
        if generation_tracker is not None:
            generation_tracker.set_status("stopped")
    except ProducerAlreadyRunningError:
        logger.exception("A simulated producer instance is already running")
        raise
    except Exception:
        if generation_tracker is not None:
            try:
                generation_tracker.set_status("error")
            except Exception:
                logger.exception("Could not save producer error status")
        logger.exception("Simulated event stream stopped after an error")
        raise
    finally:
        if producer is not None:
            try:
                producer.flush()
            except Exception:
                logger.exception("Failed to flush Kafka producer during shutdown")
            try:
                producer.close()
            except Exception:
                logger.exception("Failed to close Kafka producer during shutdown")

        try:
            release_process_lock(process_lock)
        except Exception:
            logger.exception("Failed to release simulated producer lock")
        logger.info("Simulated event stream stopped")
        _stream_lock.release()


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, signal.default_int_handler)
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    start_stream()

