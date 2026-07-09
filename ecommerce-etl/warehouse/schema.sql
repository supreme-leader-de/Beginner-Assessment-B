-- CREATE RAW_ORDER TABLE IN POSTGRE

CREATE TABLE IF NOT EXISTS raw_orders (
    order_id INT PRIMARY KEY,
    customer_id INT NOT NULL,
    product_id INT NOT NULL,
    quantity INT NOT NULL,
    order_date DATE NOT NULL
);