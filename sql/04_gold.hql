USE sales_db;
DROP TABLE IF EXISTS gold_monthly_revenue;
CREATE TABLE gold_monthly_revenue STORED AS ORC AS
SELECT order_year, order_month, SUM(total_amount) AS revenue
FROM fact_sales GROUP BY order_year, order_month;
DROP TABLE IF EXISTS gold_category_revenue;
CREATE TABLE gold_category_revenue STORED AS ORC AS
SELECT p.category, SUM(f.total_amount) AS revenue
FROM fact_sales f JOIN dim_product p ON f.product_id = p.product_id
GROUP BY p.category;
DROP TABLE IF EXISTS gold_top_customers;
CREATE TABLE gold_top_customers STORED AS ORC AS
SELECT * FROM (
  SELECT c.country, f.customer_id, SUM(f.total_amount) AS spend,
         RANK() OVER (PARTITION BY c.country ORDER BY SUM(f.total_amount) DESC) AS rnk
  FROM fact_sales f JOIN dim_customer c ON f.customer_id = c.customer_id
  GROUP BY c.country, f.customer_id
) t WHERE rnk = 1;
