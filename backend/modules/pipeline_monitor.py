
from datetime import datetime

from fastapi import APIRouter, HTTPException

from backend.database.db_connection import get_connection
from backend.pipeline_controller import products_pipeline

router = APIRouter()


# Pipeline Status
@router.get("/pipeline/status")
def pipeline_status():

    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor()

        cursor.execute("SELECT COUNT(*) FROM cleaned_products")

        total_products = cursor.fetchone()[0]

        return {
            "api_status": "running",
            "database_status": "connected",
            "total_products": total_products
        }

    finally:
        if cursor:
            cursor.close()

        if connection and connection.is_connected():
            connection.close()


# Run Pipeline
@router.post("/pipeline/run")
def run_pipeline():

    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor()

        start_time = datetime.now()

        cursor.execute(
            """
            INSERT INTO pipeline_runs (start_time, status)
            VALUES (%s, %s)
            """,
            (start_time, "Running")
        )

        connection.commit()

        run_id = cursor.lastrowid

        try:
            products_pipeline()
            status = "Success"
            error_message = None

        except Exception as e:
            status = "Failed"
            error_message = str(e)

        end_time = datetime.now()

        cursor.execute(
            """
            UPDATE pipeline_runs
            SET end_time = %s,
                status = %s,
                error_message = %s
            WHERE run_id = %s
            """,
            (end_time, status, error_message, run_id)
        )

        connection.commit()

        if status == "Failed":
            raise HTTPException(
                status_code=500,
                detail="Pipeline execution failed"
            )

        return {
            "message": "Pipeline executed successfully",
            "run_id": run_id,
            "status": status
        }

    finally:
        if cursor:
            cursor.close()

        if connection and connection.is_connected():
            connection.close()


# Pipeline Execution History
@router.get("/pipeline/history")
def get_history():

    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor(dictionary=True)

        cursor.execute(
            """
            SELECT *
            FROM pipeline_runs
            ORDER BY run_id DESC
            """
        )

        history = cursor.fetchall()

        return {
            "total_runs": len(history),
            "Execution history": history
        }

    finally:
        if cursor:
            cursor.close()

        if connection and connection.is_connected():
            connection.close()
