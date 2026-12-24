import pytest

from backend.database import db_connection


def test_connection_uses_environment_configuration(monkeypatch):
    settings = {
        "DB_HOST": "db.example",
        "DB_PORT": "3307",
        "DB_USER": "pipeline-user",
        "DB_PASSWORD": "test-password",
        "DB_NAME": "pipeline_test",
    }
    for key, value in settings.items():
        monkeypatch.setenv(key, value)

    calls = []
    monkeypatch.setattr(
        db_connection.mysql.connector,
        "connect",
        lambda **kwargs: calls.append(kwargs) or "connection",
    )

    result = db_connection.get_connection()

    assert result == "connection"
    assert calls == [{
        "host": "db.example",
        "port": 3307,
        "user": "pipeline-user",
        "password": "test-password",
        "database": "pipeline_test",
    }]


def test_connection_requires_environment_credentials(monkeypatch):
    monkeypatch.delenv("DB_USER", raising=False)
    monkeypatch.delenv("DB_PASSWORD", raising=False)

    with pytest.raises(
        ValueError,
        match="DB_USER and DB_PASSWORD must be configured",
    ):
        db_connection.get_connection()
