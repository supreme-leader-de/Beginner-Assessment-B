CREATE DATABASE IF NOT EXISTS ecommerce_platform;

USE ecommerce_platform;

CREATE TABLE IF NOT EXISTS orders_raw (
    order_id INT PRIMARY KEY,
    customer_id INT,
    product_id INT,
    quantity INT,
    order_date DATE
);

CREATE TABLE IF NOT EXISTS customers_raw (
    customer_id INT,
    name VARCHAR(100),
    region VARCHAR(50),
    signup_date DATE,
    is_current BOOLEAN,
    effective_from DATE,
    effective_to DATE
);

CREATE TABLE IF NOT EXISTS products_raw (
    product_id INT PRIMARY KEY,
    product_name VARCHAR(100),
    category VARCHAR(100),
    price DECIMAL(10,2)
);