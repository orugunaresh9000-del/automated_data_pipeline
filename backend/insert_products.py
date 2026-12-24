
import requests
import mysql.connector

from backend.database.db_connection import get_connection

connection = None
cursor = None

try:
    # 1. Extract data from API
    url = "https://dummyjson.com/products"

    response = requests.get(url, timeout=15)
    response.raise_for_status()

    data = response.json()
    products = data["products"]

    # 2. Connect to MySQL using reusable module
    connection = get_connection()
    cursor = connection.cursor()

    # 3. Insert products
    query = """
    INSERT INTO products(id, title, category, price, stock)
    VALUES(%s, %s, %s, %s, %s)
    ON DUPLICATE KEY UPDATE
        title = VALUES(title),
        category = VALUES(category),
        price = VALUES(price),
        stock = VALUES(stock)
    """

    values_list = []

    for product in products:
        values = (
            product["id"],
            product["title"],
            product["category"],
            product["price"],
            product["stock"]
        )

        values_list.append(values)

    cursor.executemany(query, values_list)
    connection.commit()

    print("Products inserted:", len(products))

    # 4. Retrieve all products
    cursor.execute("SELECT * FROM products")
    rows = cursor.fetchall()

    for row in rows:
        print(row)

    # 5. Filter products
    cursor.execute(
        "SELECT title, price FROM products WHERE price > %s",
        (100,)
    )

    result = cursor.fetchall()

    print("------------------")

    for row in result:
        print(row)

    # 6. Update product
    cursor.execute(
        "UPDATE products SET price=%s WHERE id=%s",
        (550, 1)
    )

    connection.commit()
    print("Successfully updated")

    cursor.execute(
        "SELECT price FROM products WHERE id=%s",
        (1,)
    )

    print(cursor.fetchone())

    # 7. Delete product
    cursor.execute(
        "DELETE FROM products WHERE id=%s",
        (2,)
    )

    connection.commit()
    print("Deleted successfully")

    cursor.execute(
        "SELECT * FROM products WHERE id=%s",
        (2,)
    )

    print(cursor.fetchone())

except requests.exceptions.RequestException as e:
    print("API request error:", e)

except (KeyError, ValueError) as e:
    print("Invalid API response:", e)

except mysql.connector.Error as e:
    print("Database error:", e)

finally:
    if cursor:
        cursor.close()

    if connection and connection.is_connected():
        connection.close()
