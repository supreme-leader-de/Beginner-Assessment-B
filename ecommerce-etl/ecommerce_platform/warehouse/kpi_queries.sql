-- Total Revenue
SELECT
    ROUND(SUM(total_amount),2) AS total_revenue
FROM fact_sales;

-- total orders
SELECT
COUNT(*) AS total_orders
FROM fact_sales;

-- total customers
SELECT
COUNT(DISTINCT customer_id) AS total_customers
FROM fact_sales;

-- revenue by category

SELECT
    p.category,
    ROUND(SUM(f.total_amount),2) AS revenue
FROM fact_sales f
JOIN dim_product p
ON f.product_id = p.product_id
GROUP BY p.category
ORDER BY revenue DESC;


-- Top 10 products most sold
SELECT
    p.product_name,
    SUM(f.quantity) AS quantity_sold
FROM fact_sales f
JOIN dim_product p
ON f.product_id = p.product_id
GROUP BY p.product_name
ORDER BY quantity_sold DESC
LIMIT 10;


-- Revenue by region
SELECT
    c.region,
    ROUND(SUM(f.total_amount),2) AS revenue
FROM fact_sales f
JOIN dim_customer c
ON f.customer_id = c.customer_id
WHERE c.is_current = TRUE
GROUP BY c.region
ORDER BY revenue DESC;


-- Monthly revenue
SELECT
    year,
    month,
    ROUND(SUM(total_amount),2) AS revenue
FROM fact_sales
GROUP BY year, month
ORDER BY year, month;


-- avg order values
SELECT
ROUND(AVG(total_amount),2) AS average_order_value
FROM fact_sales;

-- top customers
SELECT
    c.customer_id,
    c.name,
    ROUND(SUM(f.total_amount),2) AS total_spent
FROM fact_sales f
JOIN dim_customer c
ON f.customer_id = c.customer_id
WHERE c.is_current = TRUE
GROUP BY c.customer_id, c.name
ORDER BY total_spent DESC
LIMIT 10;

-- orders by region
SELECT
    c.region,
    COUNT(*) AS total_orders
FROM fact_sales f
JOIN dim_customer c
ON f.customer_id = c.customer_id
WHERE c.is_current = TRUE
GROUP BY c.region
ORDER BY total_orders DESC;