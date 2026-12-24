
from unittest.mock import patch

from backend.kafka_integration.consumer import _run_with_db_retry


def test_database_retry():
    attempts = 0

    def temporary_database_operation():
        nonlocal attempts
        attempts += 1

        if attempts <= 2:
            raise ConnectionError("Simulated temporary database failure")

        return "Database operation successful"

    with patch(
        "backend.kafka_integration.consumer.time.sleep"
    ) as mock_sleep:

        result, retry_count = _run_with_db_retry(
            temporary_database_operation
        )

    print("\nDatabase Retry Test")
    print("-------------------")
    print("Total attempts:", attempts)
    print("Retry count:", retry_count)
    print("Result:", result)
    print("Retry delays:", mock_sleep.call_count)

    assert attempts == 3
    assert retry_count == 2
    assert result == "Database operation successful"
    assert mock_sleep.call_count == 2

    print("\nTEST PASSED!")
    

if __name__ == "__main__":
    test_database_retry()
