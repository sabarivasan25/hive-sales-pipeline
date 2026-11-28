CREATE DATABASE IF NOT EXISTS sales_db;
USE sales_db;
CREATE EXTERNAL TABLE IF NOT EXISTS raw_sales (
  order_id STRING, customer_id STRING, product_id STRING,
  category STRING, quantity INT, price DOUBLE,
  order_date STRING, country STRING
)
ROW FORMAT DELIMITED FIELDS TERMINATED BY ','
STORED AS TEXTFILE
LOCATION '/project/sales/raw/'
TBLPROPERTIES ('skip.header.line.count'='1');
