-- 1. Monthly revenue
select date_format(o.order_date,'%Y-%M') as month, 
sum(o.quantity * p.price) as revenue from orders o join products p on o.product_id = p.product_id 
group by date_format(o.order_date, '%Y-%M') order by month;

-- 2. Top selling products
select product_id,sum(quantity) as total_quantity_sold from orders group by product_id order by total_quantity_sold desc limit 10;

-- 3. Revenue by region
select c.region, sum(o.quantity * p.price) as revenue from customers c
join orders o on c.customer_id = o.customer_id
join products p on o.product_id = p.product_id
group by c.region
order by revenue desc;

-- 4. Repeat customers
select c.customer_id, c.name, count(o.order_id) as total_orders from customers c
join orders o on c.customer_id = o.customer_id
group by c.customer_id, c.name
having count(o.order_id) > 1 order by total_orders desc;
