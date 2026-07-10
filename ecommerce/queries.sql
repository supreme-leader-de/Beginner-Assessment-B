-- Monthly revenue
select DATE_FORMAT(o.order_date, '%Y-%m') as Order_Month,sum(o.quantity * p.price) as Monthly_Revenue from 
   orders o join products p on o.product_id = p.product_id group by DATE_FORMAT(o.order_date, '%Y-%m') order by Order_Month;


-- Top selling products
select p.product_id, p.product_name, sum(o.quantity) as Total_Quantity_Sold  from  
    orders o join products p on o.product_id = p.product_id group by p.product_id , p.product_name order by Total_Quantity_Sold desc limit 10;


-- Revenue by region 
select  c.region ,sum(o.quantity * p.price) as Revenue from 
   orders o join customers c on o.customer_id = c.customer_id join products p on o.product_id = p.product_id group by c.region ;


-- repeat customers
select  c.customer_id , c.name , count(o.order_id ) as Total_Orders  from 
   orders o join customers c on o.customer_id = c.customer_id group by c.customer_id  , c.name having count(o.order_id ) > 1 order by Total_Orders desc ;