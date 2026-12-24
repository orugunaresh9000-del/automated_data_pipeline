
import logging

import pandas as pd
from fastapi import APIRouter, HTTPException
from fastapi.responses import FileResponse, RedirectResponse

from backend.database.db_connection import get_connection
from backend.modules.quality_analyzer import analyze_quality_report
from backend.paths import FRONTEND_STATIC_DIR


logger = logging.getLogger(__name__)
router = APIRouter()

QUALITY_COLUMNS = ("id", "title", "category", "brand", "price", "stock")


@router.get("/", include_in_schema=False)
def home():
    return FileResponse(FRONTEND_STATIC_DIR / "index.html")


@router.get("/dashboard", include_in_schema=False)
def dashboard_home():
    return RedirectResponse(url="/dashboard-static/index.html")


def _get_current_quality_report():
    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor(dictionary=True)
        cursor.execute(
            """
            SELECT id, title, category, brand, price, stock
            FROM cleaned_products
            """
        )
        records = cursor.fetchall()
        products = pd.DataFrame.from_records(
            records,
            columns=QUALITY_COLUMNS,
        )
        return analyze_quality_report(products)
    except Exception as error:
        logger.exception("Could not analyze current product quality")
        raise HTTPException(
            status_code=503,
            detail="Current data quality is unavailable",
        ) from error
    finally:
        if cursor:
            cursor.close()
        if connection and connection.is_connected():
            connection.close()


# Existing endpoint, now computed from the current cleaned_products table.
@router.get("/quality-report")
def get_quality_report():
    return _get_current_quality_report()


# New detailed quality issues endpoint
@router.get("/quality-issues")
def get_quality_issues():
    report = _get_current_quality_report()
    quality_issues = report["issue_details"]["quality_issues"]
    return {
        "total_issues": report["total_issues"],
        "issues": quality_issues,
        "issue_counts": report["issue_counts"],
    }
