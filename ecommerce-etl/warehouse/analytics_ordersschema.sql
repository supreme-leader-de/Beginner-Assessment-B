-- CREATE ANALYTICS_ORDERS TABLE IN POSTGRE
CREATE TABLE analytics_orders (
    order_year INT,
    order_month INT,
    category VARCHAR(100),

    total_orders INT,
    total_quantity INT,

    total_sales DECIMAL(12,2),
    average_order_value DECIMAL(12,2)
);