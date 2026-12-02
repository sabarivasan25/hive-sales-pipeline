from pyspark.sql import SparkSession, functions as F

spark = (SparkSession.builder
         .appName("retail-etl")
         .master("local[*]")
         .config("spark.sql.catalogImplementation", "hive")
         .enableHiveSupport()
         .getOrCreate())

spark.sql("CREATE DATABASE IF NOT EXISTS retail_db")
for t in ["bronze_retail", "silver_retail"]:
    spark.sql(f"DROP TABLE IF EXISTS retail_db.{t}")

# Bronze: raw read
raw = (spark.read.csv("hdfs://localhost:9000/project/retail/raw/online_retail_II.csv",
                      header=True, inferSchema=True)
       .withColumnRenamed("Customer ID", "customer_id")
       .withColumnRenamed("Invoice", "invoice")
       .withColumnRenamed("StockCode", "stock_code")
       .withColumnRenamed("Description", "description")
       .withColumnRenamed("Quantity", "quantity")
       .withColumnRenamed("InvoiceDate", "invoice_date")
       .withColumnRenamed("Price", "price")
       .withColumnRenamed("Country", "country"))

raw.write.mode("overwrite").saveAsTable("retail_db.bronze_retail")
raw_cnt = raw.count()

# Silver: cleaning
silver = (raw
    .filter(F.col("customer_id").isNotNull())
    .filter((F.col("quantity") > 0) & (F.col("price") > 0))
    .filter(~F.col("invoice").cast("string").startswith("C"))
    .withColumn("customer_id", F.col("customer_id").cast("int"))
    .withColumn("revenue", F.round(F.col("quantity") * F.col("price"), 2))
    .withColumn("order_year", F.year("invoice_date"))
    .withColumn("order_month", F.month("invoice_date")))

silver.write.mode("overwrite").format("parquet").saveAsTable("retail_db.silver_retail")
silver_cnt = silver.count()

# Gold
spark.sql("DROP TABLE IF EXISTS retail_db.gold_monthly_revenue")
spark.sql("""CREATE TABLE retail_db.gold_monthly_revenue USING parquet AS
  SELECT order_year, order_month, ROUND(SUM(revenue),2) AS revenue
  FROM retail_db.silver_retail GROUP BY order_year, order_month""")

spark.sql("DROP TABLE IF EXISTS retail_db.gold_country_revenue")
spark.sql("""CREATE TABLE retail_db.gold_country_revenue USING parquet AS
  SELECT country, ROUND(SUM(revenue),2) AS revenue
  FROM retail_db.silver_retail GROUP BY country""")

spark.sql("DROP TABLE IF EXISTS retail_db.gold_top_customers")
spark.sql("""CREATE TABLE retail_db.gold_top_customers USING parquet AS
  SELECT country, customer_id, spend, rnk FROM (
    SELECT country, customer_id, ROUND(SUM(revenue),2) AS spend,
           RANK() OVER (PARTITION BY country ORDER BY SUM(revenue) DESC) AS rnk
    FROM retail_db.silver_retail GROUP BY country, customer_id) t
  WHERE rnk <= 3""")

print("RAW ROWS:", raw_cnt, " SILVER ROWS:", silver_cnt, " REJECTED:", raw_cnt - silver_cnt)
spark.sql("SELECT * FROM retail_db.gold_monthly_revenue ORDER BY order_year, order_month").show(30)
spark.sql("SELECT * FROM retail_db.gold_country_revenue ORDER BY revenue DESC").show(10)
spark.stop()
