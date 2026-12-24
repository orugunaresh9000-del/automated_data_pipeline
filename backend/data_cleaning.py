
import pandas as pd
import json

from backend.modules.quality_analyzer import analyze_quality_issues
from backend.paths import data_path


def clean_products(df):

    print("\n========== DATA QUALITY REPORT ==========")

    # Preserve original dataset
    df = df.copy()

    # 1. Total records
    total_records = len(df)

    print("\nTotal records:", total_records)

    # 2. Missing values
    print("\nMissing values by column:")

    missing_values = df.isnull().sum()

    print(missing_values)

    total_missing = int(missing_values.sum())

    print("Total missing values:", total_missing)

    # 3. Duplicate records and IDs
    duplicate_records = int(
        df.astype(str).duplicated().sum()
    )

    if "id" in df.columns:

        duplicate_ids = int(
            df["id"].duplicated().sum()
        )

        duplicate_id_rows = df[
            df["id"].duplicated(keep=False)
        ]

    else:

        duplicate_ids = 0
        duplicate_id_rows = pd.DataFrame()

    print("\nDuplicate records:", duplicate_records)
    print("Duplicate IDs:", duplicate_ids)

    # 4. Validate numeric data types
    numeric_columns = ["id", "price", "stock"]

    print("\nInvalid data formats:")

    invalid_formats = {}
    invalid_format_records = {}

    numeric_data = {}

    for column in numeric_columns:

        if column not in df.columns:
            continue

        original_values = df[column]

        converted_values = pd.to_numeric(
            original_values,
            errors="coerce"
        )

        invalid_mask = (
            original_values.notna()
            & converted_values.isna()
        )

        invalid_formats[column] = int(
            invalid_mask.sum()
        )

        invalid_format_records[column] = [
            str(value)
            for value in df.loc[
                invalid_mask, "id"
            ].dropna()
        ]

        numeric_data[column] = converted_values

        print(
            f"{column}: {invalid_formats[column]}"
        )

    # 5. Check invalid prices and stock
    if "price" in numeric_data:

        invalid_price_mask = (
            numeric_data["price"] < 0
        ).fillna(False)

    else:

        invalid_price_mask = pd.Series(
            False, index=df.index
        )

    if "stock" in numeric_data:

        invalid_stock_mask = (
            numeric_data["stock"] < 0
        ).fillna(False)

    else:

        invalid_stock_mask = pd.Series(
            False, index=df.index
        )

    invalid_price = int(
        invalid_price_mask.sum()
    )

    invalid_stock = int(
        invalid_stock_mask.sum()
    )

    print("\nInvalid prices:", invalid_price)
    print("Invalid stock:", invalid_stock)

    # 6. Detailed issue analysis
    quality_issues = analyze_quality_issues(df)

    print("\nDetailed Quality Issues:")

    print(
        json.dumps(
            quality_issues,
            indent=4
        )
    )

    # 7. Detailed issue reporting
    issue_details = {

        "missing_value_records": {},

        "duplicate_product_ids": (
            [
                str(value)
                for value in duplicate_id_rows["id"].dropna().unique()
            ]
            if "id" in df.columns else []
        ),

        "invalid_price_product_ids": [
            str(value)
            for value in df.loc[
                invalid_price_mask, "id"
            ].dropna()
        ] if "id" in df.columns else [],

        "invalid_stock_product_ids": [
            str(value)
            for value in df.loc[
                invalid_stock_mask, "id"
            ].dropna()
        ] if "id" in df.columns else [],

        "invalid_format_records": invalid_format_records,

        "quality_issues": quality_issues

    }

    # Identify missing values by column
    if "id" in df.columns:

        for column in df.columns:

            missing_ids = df.loc[
                df[column].isnull(), "id"
            ].tolist()

            if missing_ids:

                issue_details[
                    "missing_value_records"
                ][column] = [
                    str(value) for value in missing_ids
                ]

    # 8. Calculate Data Quality Score
    row_issues = df.isnull().any(axis=1)

    if "id" in df.columns:

        row_issues = (
            row_issues
            | df["id"].duplicated(keep=False)
            | df["id"].isna()
        )

    row_issues = (
        row_issues
        | invalid_price_mask
        | invalid_stock_mask
    )

    affected_records = int(
        row_issues.sum()
    )

    clean_records = (
        total_records - affected_records
    )

    if total_records > 0:

        quality_score = (
            clean_records / total_records
        ) * 100

    else:

        quality_score = 100.0

    print("\n========== DATA QUALITY SUMMARY ==========")

    print("Total records:", total_records)
    print("Affected records:", affected_records)
    print("Clean records:", clean_records)

    print(
        "Data Quality Score:",
        round(quality_score, 2),
        "%"
    )

    # 9. Generate JSON Data Quality Report
    quality_report = {

        "total_records": total_records,

        "missing_values": {
            key: int(value)
            for key, value in missing_values.items()
        },

        "total_missing_values": total_missing,

        "duplicate_records": duplicate_records,

        "duplicate_ids": duplicate_ids,

        "invalid_formats": invalid_formats,

        "invalid_prices": invalid_price,

        "invalid_stock": invalid_stock,

        "affected_records": affected_records,

        "clean_records": clean_records,

        "data_quality_score": round(
            quality_score, 2
        ),

        "issue_details": issue_details

    }

    with open(
        data_path("data_quality_report.json"), "w"
    ) as file:

        json.dump(
            quality_report,
            file,
            indent=4
        )

    print("\nData quality report generated successfully")

    # 10. Export without automatic corrections
    df.to_csv(
        data_path("cleaned_csv.csv"),
        index=False
    )

    print("Dataset exported successfully")

    print("==========================================")

    return df


if __name__ == "__main__":

    from backend.extraction import extract_products

    df = extract_products()

    cleaned_df = clean_products(df)

    print("\nDataset Preview:")

    print(cleaned_df.head())
