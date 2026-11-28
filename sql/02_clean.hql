USE sales_db;
DROP TABLE IF EXISTS stg_sales;
CREATE TABLE stg_sales STORED AS ORC AS
SELECT order_id, customer_id, product_id,
       TRIM(UPPER(category)) AS category,
       quantity, price,
       quantity * price AS total_amount,
       CAST(order_date AS DATE) AS order_date,
       TRIM(country) AS country
FROM raw_sales
WHERE customer_id IS NOT NULL AND customer_id != ''
  AND quantity > 0 AND price > 0;
