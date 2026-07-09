-- CREATE CUSTOMERS TABLE IN POSTGRE
CREATE TABLE customers_order (
    customer_id INT PRIMARY KEY,
    name VARCHAR(100) NOT NULL,
    region VARCHAR(50),
    signup_date DATE NOT NULL,
    is_current BOOLEAN DEFAULT TRUE,
    effective_from DATE NOT NULL,
    effective_to DATE
);