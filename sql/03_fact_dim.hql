USE sales_db;
SET hive.exec.dynamic.partition=true;
SET hive.exec.dynamic.partition.mode=nonstrict;
DROP TABLE IF EXISTS fact_sales;
CREATE TABLE fact_sales (
  order_id STRING, customer_id STRING, product_id STRING,
  quantity INT, total_amount DOUBLE
)
PARTITIONED BY (order_year INT, order_month INT)
STORED AS ORC;
INSERT OVERWRITE TABLE fact_sales PARTITION (order_year, order_month)
SELECT order_id, customer_id, product_id, quantity, total_amount,
       YEAR(order_date), MONTH(order_date)
FROM stg_sales;
DROP TABLE IF EXISTS dim_product;
CREATE TABLE dim_product STORED AS ORC AS
SELECT DISTINCT product_id, category FROM stg_sales;
DROP TABLE IF EXISTS dim_customer;
CREATE TABLE dim_customer STORED AS ORC AS
SELECT DISTINCT customer_id, country FROM stg_sales;
