
import time
import pandas as pd

from backend.data_cleaning import clean_products
from backend.database.db_connection import get_connection
from backend.extraction import extract_products


# RETRY MECHANISM
def run_with_retry(function, attempts, delay, *args):

    for attempt in range(1, attempts + 1):

        try:
            return function(*args)

        except Exception as error:

            print(f"Attempt {attempt} failed: {error}")

            if attempt == attempts:
                raise

            time.sleep(delay)


# TASK 1: EXTRACT
def extract_task():

    df = run_with_retry(
        extract_products,
        3,
        5
    )

    return df


# TASK 2: CLEAN
def cleaning_task(df):

    cleaned_df = clean_products(df)

    return cleaned_df


# TASK 3: LOAD
def load_task(df):

    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor()

        columns = [
            "id", "title", "category",
            "brand", "price", "stock"
        ]

        cleaned_df = df[columns].copy()

        cleaned_df = cleaned_df.astype(object)
        cleaned_df = cleaned_df.where(
            pd.notnull(cleaned_df), None
        )

        values = cleaned_df.values.tolist()

        query = """
        INSERT INTO cleaned_products
        (id, title, category, brand, price, stock)
        VALUES (%s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE
            title = VALUES(title),
            category = VALUES(category),
            brand = VALUES(brand),
            price = VALUES(price),
            stock = VALUES(stock)
        """

        cursor.executemany(query, values)
        connection.commit()

        print("Products loaded into MySQL:", len(values))

    finally:

        if cursor:
            cursor.close()

        if connection and connection.is_connected():
            connection.close()


# MAIN PYTHON PIPELINE
def products_pipeline():

    print("Pipeline started")

    df = extract_task()

    cleaned_df = cleaning_task(df)

    run_with_retry(
        load_task,
        2,
        5,
        cleaned_df
    )

    print("Pipeline completed successfully")


if __name__ == "__main__":
    products_pipeline()
