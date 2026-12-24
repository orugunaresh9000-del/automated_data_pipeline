create database pipeline;
use pipeline;
CREATE TABLE products (
    id INT PRIMARY KEY,
    title VARCHAR(200),
    category VARCHAR(100),
    price DECIMAL(10, 2),
    stock INT
);

SHOW TABLES;
DESCRIBE products;