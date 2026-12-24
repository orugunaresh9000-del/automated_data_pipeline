import pandas as pd
from backend.modules.quality_analyzer import (
    analyze_quality_issues,
    analyze_quality_report,
)


def test_missing_value_detection():

    df = pd.DataFrame([
        {"id": 1, "price": 100, "stock": 10},
        {"id": 2, "price": None, "stock": 5}
    ])

    issues = analyze_quality_issues(df)

    assert any(
        issue["issue_type"] == "Missing Value"
        and issue["column"] == "price"
        for issue in issues
    )


def test_duplicate_id_detection():

    df = pd.DataFrame([
        {"id": 1, "price": 100, "stock": 10},
        {"id": 1, "price": 200, "stock": 5}
    ])

    issues = analyze_quality_issues(df)

    assert any(
        issue["issue_type"] == "Duplicate ID"
        for issue in issues
    )


def test_negative_price_detection():

    df = pd.DataFrame([
        {"id": 1, "price": -100, "stock": 10}
    ])

    issues = analyze_quality_issues(df)

    assert any(
        issue["issue_type"] == "Invalid Price"
        for issue in issues
    )


def test_missing_optional_columns_do_not_raise():
    df = pd.DataFrame([{"name": "Widget"}])

    issues = analyze_quality_issues(df)

    assert issues == []


def test_duplicate_records_and_ids_are_reported():
    duplicate = {
        "id": 1,
        "title": "Widget",
        "category": "tools",
        "brand": "Acme",
        "price": 10,
        "stock": 2,
    }
    df = pd.DataFrame([
        duplicate,
        duplicate,
        {**duplicate, "title": "Other title"},
        {**duplicate, "id": 2},
    ])

    report = analyze_quality_report(df)

    assert report["duplicate_records"] == 1
    assert report["duplicate_ids"] == 2
    assert report["issue_counts"]["Duplicate Record"] == 2
    assert report["issue_counts"]["Duplicate ID"] == 3
    assert report["affected_records"] == 3
    assert report["clean_records"] == 1


def test_invalid_formats_prices_and_stock_are_reported():
    df = pd.DataFrame([
        {
            "id": 1,
            "price": "not-a-price",
            "stock": "not-stock",
        },
        {
            "id": 2,
            "price": -10,
            "stock": -3,
        },
        {
            "id": 3,
            "price": 10,
            "stock": 1.5,
        },
    ])

    report = analyze_quality_report(df)
    issue_types = [issue["issue_type"] for issue in report["issue_details"]["quality_issues"]]

    assert issue_types.count("Invalid Format") == 3
    assert "Invalid Price" in issue_types
    assert "Invalid Stock" in issue_types
    assert report["invalid_prices"] == 1
    assert report["invalid_stock"] == 1
    assert report["invalid_formats"] == {
        "id": 0,
        "price": 1,
        "stock": 2,
    }


def test_counts_distinct_affected_records_and_computes_score():
    report = analyze_quality_report(pd.DataFrame([
        {"id": 1, "title": "Clean", "price": 10, "stock": 1},
        {"id": 2, "title": "Bad", "price": -1, "stock": -2},
        {"id": 3, "title": None, "price": 10, "stock": 1},
        {"id": 4, "title": "Clean", "price": 10, "stock": 1},
    ]))

    assert report["total_records"] == 4
    assert report["total_issues"] == 3
    assert report["affected_records"] == 2
    assert report["clean_records"] == 2
    assert report["data_quality_score"] == 50


def test_nested_api_values_do_not_break_quality_analysis():
    df = pd.DataFrame([
        {
            "id": 1,
            "title": "Widget",
            "tags": ["tools", "featured"],
            "dimensions": {"width": 10, "height": 20},
            "images": ["one.png", "two.png"],
        },
        {
            "id": 2,
            "title": "Other",
            "tags": ["other"],
            "dimensions": {"width": 5, "height": 6},
            "images": ["three.png"],
        },
    ])

    report = analyze_quality_report(df)

    assert report["total_records"] == 2
    assert report["duplicate_records"] == 0