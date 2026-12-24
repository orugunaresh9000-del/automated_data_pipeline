import math
from collections import Counter
from datetime import date, datetime
from decimal import Decimal

import pandas as pd


ISSUE_TYPES = (
    "Missing Value",
    "Duplicate Record",
    "Duplicate ID",
    "Invalid Format",
    "Invalid ID",
    "Invalid Price",
    "Invalid Stock",
)


def _is_null(value):
    if value is None:
        return True

    try:
        return bool(pd.isna(value))
    except (TypeError, ValueError):
        return False


def _is_missing(value):
    return _is_null(value) or (
        isinstance(value, str) and not value.strip()
    )


def _serialize_value(value):
    if _is_null(value):
        return None
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (date, datetime)):
        return value.isoformat()
    if hasattr(value, "item"):
        return _serialize_value(value.item())
    if isinstance(value, (str, int, float, bool)):
        return value
    return str(value)


def _display_product_id(row):
    value = row.get("id")
    return "Unknown" if _is_missing(value) else str(_serialize_value(value))


def _duplicate_safe_frame(df):
    safe_df = df.copy()
    for column in safe_df.columns:
        safe_df[column] = safe_df[column].map(_serialize_value)
    return safe_df


def analyze_quality_report(df):
    if df is None or not isinstance(df, pd.DataFrame):
        df = pd.DataFrame()

    issues = []
    affected_positions = set()
    issue_counts = Counter()
    missing_values = {
        str(column): 0
        for column in df.columns
    }
    invalid_formats = {}
    invalid_format_records = {}

    def add_issue(position, row, issue_type, column, original_value, description):
        issues.append({
            "product_id": _display_product_id(row),
            "issue_type": issue_type,
            "column": column,
            "original_value": _serialize_value(original_value),
            "description": description,
        })
        issue_counts[issue_type] += 1
        affected_positions.add(position)

    rows = list(df.iterrows())
    for position, (_, row) in enumerate(rows):
        for column in df.columns:
            original_value = row[column]
            if _is_missing(original_value):
                missing_values[str(column)] += 1
                add_issue(
                    position,
                    row,
                    "Missing Value",
                    str(column),
                    original_value,
                    f"Missing value detected in {column}",
                )

    if len(df.columns):
        duplicate_safe_df = _duplicate_safe_frame(df)
        duplicate_record_mask = duplicate_safe_df.duplicated(keep=False)
        for position, (index, row) in enumerate(rows):
            if duplicate_record_mask.iloc[position]:
                add_issue(
                    position,
                    row,
                    "Duplicate Record",
                    "record",
                    {
                        str(column): _serialize_value(row[column])
                        for column in df.columns
                    },
                    "Duplicate product record detected",
                )

    duplicate_product_ids = []
    duplicate_ids = 0
    if "id" in df.columns:
        id_values = df["id"]
        valid_id_mask = id_values.map(lambda value: not _is_missing(value))
        valid_ids = id_values[valid_id_mask]
        duplicate_id_mask = valid_id_mask & id_values.duplicated(keep=False)
        duplicate_ids = int(valid_ids.duplicated().sum())
        seen_duplicate_ids = set()

        for position, (_, row) in enumerate(rows):
            if not duplicate_id_mask.iloc[position]:
                continue
            product_id = _display_product_id(row)
            if product_id not in seen_duplicate_ids:
                duplicate_product_ids.append(product_id)
                seen_duplicate_ids.add(product_id)
            add_issue(
                position,
                row,
                "Duplicate ID",
                "id",
                row["id"],
                "Duplicate product ID detected",
            )

    invalid_prices = 0
    invalid_stock = 0
    for column in ("id", "price", "stock"):
        if column not in df.columns:
            continue

        invalid_formats[column] = 0
        invalid_format_records[column] = []
        for position, (_, row) in enumerate(rows):
            original_value = row[column]
            if _is_missing(original_value):
                continue

            numeric_value = pd.to_numeric(original_value, errors="coerce")
            try:
                numeric_value = float(numeric_value)
            except (TypeError, ValueError, OverflowError):
                numeric_value = float("nan")

            is_invalid_format = not math.isfinite(numeric_value)
            if column in ("id", "stock") and not is_invalid_format:
                is_invalid_format = not numeric_value.is_integer()

            if is_invalid_format:
                invalid_formats[column] += 1
                invalid_format_records[column].append(
                    _display_product_id(row)
                )
                add_issue(
                    position,
                    row,
                    "Invalid Format",
                    column,
                    original_value,
                    f"Invalid numeric format detected in {column}",
                )
            elif column == "id" and numeric_value <= 0:
                add_issue(
                    position,
                    row,
                    "Invalid ID",
                    column,
                    original_value,
                    "Product ID must be a positive integer",
                )
            elif column == "price" and numeric_value < 0:
                invalid_prices += 1
                add_issue(
                    position,
                    row,
                    "Invalid Price",
                    column,
                    original_value,
                    "Negative price detected",
                )
            elif column == "stock" and numeric_value < 0:
                invalid_stock += 1
                add_issue(
                    position,
                    row,
                    "Invalid Stock",
                    column,
                    original_value,
                    "Negative stock detected",
                )

    total_records = len(df)
    affected_records = len(affected_positions)
    clean_records = total_records - affected_records
    quality_score = (
        round(clean_records / total_records * 100, 2)
        if total_records else 100.0
    )
    duplicate_records = (
        int(_duplicate_safe_frame(df).duplicated().sum())
        if len(df.columns) else 0
    )
    issue_counts = {
        issue_type: int(issue_counts.get(issue_type, 0))
        for issue_type in ISSUE_TYPES
    }

    missing_value_records = {}
    if "id" in df.columns:
        for column in df.columns:
            missing_ids = [
                _display_product_id(row)
                for _, row in rows
                if _is_missing(row[column])
            ]
            if missing_ids:
                missing_value_records[str(column)] = missing_ids

    invalid_price_product_ids = [
        issue["product_id"]
        for issue in issues
        if issue["issue_type"] == "Invalid Price"
    ]
    invalid_stock_product_ids = [
        issue["product_id"]
        for issue in issues
        if issue["issue_type"] == "Invalid Stock"
    ]

    return {
        "total_records": total_records,
        "missing_values": missing_values,
        "total_missing_values": sum(missing_values.values()),
        "duplicate_records": duplicate_records,
        "duplicate_ids": duplicate_ids,
        "invalid_formats": invalid_formats,
        "invalid_prices": invalid_prices,
        "invalid_stock": invalid_stock,
        "affected_records": affected_records,
        "clean_records": clean_records,
        "data_quality_score": quality_score,
        "total_issues": len(issues),
        "issue_counts": issue_counts,
        "issue_details": {
            "missing_value_records": missing_value_records,
            "duplicate_product_ids": duplicate_product_ids,
            "invalid_price_product_ids": invalid_price_product_ids,
            "invalid_stock_product_ids": invalid_stock_product_ids,
            "invalid_format_records": invalid_format_records,
            "quality_issues": issues,
        },
    }


def analyze_quality_issues(df):
    return analyze_quality_report(df)["issue_details"]["quality_issues"]
