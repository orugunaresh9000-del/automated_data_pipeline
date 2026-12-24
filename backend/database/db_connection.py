
import os
import mysql.connector
from dotenv import load_dotenv

from backend.paths import PROJECT_ROOT


load_dotenv(PROJECT_ROOT / ".env")


def get_connection(database=None):
    user = os.getenv("DB_USER")
    password = os.getenv("DB_PASSWORD")
    if not user or password is None:
        raise ValueError("DB_USER and DB_PASSWORD must be configured")

    connection = mysql.connector.connect(
        host=os.getenv("DB_HOST", "localhost"),
        port=int(os.getenv("DB_PORT", "3306")),
        user=user,
        password=password,
        database=database or os.getenv("DB_NAME", "pipeline"),
    )

    return connection
