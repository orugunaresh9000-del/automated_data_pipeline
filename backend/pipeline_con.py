
from backend.database.db_connection import get_connection
import mysql.connector

connection = None
cursor = None

try:
    connection = get_connection()

    if connection.is_connected():
        print("MySQL database is successfully connected")

        cursor = connection.cursor()
        cursor.execute("SELECT VERSION()")

        result = cursor.fetchone()
        print("MySQL version:", result[0])

except mysql.connector.Error as error:
    print("Error:", error)

finally:
    if cursor:
        cursor.close()

    if connection and connection.is_connected():
        connection.close()
