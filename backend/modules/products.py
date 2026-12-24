
import mysql.connector

from fastapi import APIRouter, HTTPException
from pydantic import BaseModel

from backend.database.db_connection import get_connection


router = APIRouter()


# Product Model
class Product(BaseModel):
    id: int
    title: str
    price: float


# Add Product
@router.post("/products")
def add_products(product: Product):

    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor()

        query = """
        INSERT INTO api_products(id, title, price)
        VALUES (%s, %s, %s)
        """

        values = (
            product.id,
            product.title,
            product.price
        )

        cursor.execute(query, values)
        connection.commit()

        return {
            "message": "Successfully received",
            "product_id": product.id
        }

    except mysql.connector.errors.IntegrityError:
        raise HTTPException(
            status_code=409,
            detail="Product already exists"
        )

    finally:
        if cursor:
            cursor.close()

        if connection and connection.is_connected():
            connection.close()


# Get All Products
@router.get("/products")
def get_products():

    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor(dictionary=True)

        cursor.execute("SELECT * FROM api_products")

        products = cursor.fetchall()

        return {
            "total_products": len(products),
            "products": products
        }

    finally:
        if cursor:
            cursor.close()

        if connection and connection.is_connected():
            connection.close()


# Search Products
@router.get("/products/search")
def search_products(title: str):

    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor(dictionary=True)

        query = """
        SELECT * FROM api_products
        WHERE title LIKE %s
        """

        cursor.execute(query, (f"%{title}%",))

        products = cursor.fetchall()

        return {
            "search": title,
            "products": products
        }

    finally:
        if cursor:
            cursor.close()

        if connection and connection.is_connected():
            connection.close()


# Get Product By ID
@router.get("/products/{product_id}")
def get_product(product_id: int):

    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor(dictionary=True)

        cursor.execute(
            "SELECT * FROM api_products WHERE id = %s",
            (product_id,)
        )

        product = cursor.fetchone()

        if product is None:
            raise HTTPException(
                status_code=404,
                detail="Product not found"
            )

        return product

    finally:
        if cursor:
            cursor.close()

        if connection and connection.is_connected():
            connection.close()


# Delete Product
@router.delete("/products/{products_id}")
def delete_data(products_id: int):

    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor()

        cursor.execute(
            "DELETE FROM api_products WHERE id = %s",
            (products_id,)
        )

        connection.commit()

        if cursor.rowcount == 0:
            raise HTTPException(
                status_code=404,
                detail="Product not found"
            )

        return {
            "message": "Successfully deleted",
            "product_id": products_id
        }

    finally:
        if cursor:
            cursor.close()

        if connection and connection.is_connected():
            connection.close()


# Update Product
@router.put("/products/{products_id}")
def update_data(products_id: int, products: Product):

    connection = None
    cursor = None

    try:
        connection = get_connection()
        cursor = connection.cursor()

        query = """
        UPDATE api_products
        SET title = %s, price = %s
        WHERE id = %s
        """

        values = (
            products.title,
            products.price,
            products_id
        )

        cursor.execute(query, values)
        connection.commit()

        if cursor.rowcount == 0:

            cursor.execute(
                "SELECT id FROM api_products WHERE id = %s",
                (products_id,)
            )

            if cursor.fetchone() is None:
                raise HTTPException(
                    status_code=404,
                    detail="Product not found"
                )

        return {
            "message": "Successfully updated",
            "product_id": products_id
        }

    finally:
        if cursor:
            cursor.close()

        if connection and connection.is_connected():
            connection.close()
