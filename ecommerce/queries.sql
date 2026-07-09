--Monthly Revenue

SELECT
    DATE_TRUNC('month', o.order_date) AS month,
    SUM(p.price * o.quantity) AS monthly_revenue
FROM orders1 o
JOIN products1 p
    ON o.product_id = p.product_id
GROUP BY DATE_TRUNC('month', o.order_date)
ORDER BY month;

--OUTPUT


--TOP SELLING PRODUCTS
SELECT
	p.product_name  AS PRODUCT_NAME,
	SUM(o.quantity ) AS Top_Selling_Products
FROM orders1 o 
JOIN products1 p 
ON o.product_id  = p.product_id
GROUP BY p.product_name 
ORDER BY top_selling_products DESC;

--OUTPUT

--REVENUE BY REGION
SELECT
    c.region AS REGION,
    SUM(o.quantity * p.price) AS TOTAL_REVENUE
FROM orders1 o
JOIN customers1 c
ON o.customer_id = c.customer_id
JOIN products1 p
ON o.product_id = p.product_id
GROUP BY c.region
ORDER BY TOTAL_REVENUE DESC;

--OUTPUT

--REPEAT CUSTOMERS
SELECT
    c.customer_id,
    c.name,
    COUNT(o.order_id) AS TOTAL_ORDER
FROM orders1 o
JOIN customers1 c
ON o.customer_id = c.customer_id
GROUP BY c.customer_id, c.name
HAVING COUNT(o.order_id) > 1
ORDER BY TOTAL_ORDER DESC;