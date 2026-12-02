# Databricks notebook source
import zipfile

zip_path = "/Volumes/workspace/default/retail/archive (3).zip"
with zipfile.ZipFile(zip_path) as z:
    print(z.namelist())
    z.extractall("/Volumes/workspace/default/retail/")

# COMMAND ----------

from pyspark.sql import functions as F

raw = (spark.read.csv("/Volumes/workspace/default/retail/online_retail_II.csv",
                      header=True, inferSchema=True)
       .withColumnRenamed("Customer ID", "customer_id")
       .withColumnRenamed("Invoice", "invoice")
       .withColumnRenamed("StockCode", "stock_code")
       .withColumnRenamed("Description", "description")
       .withColumnRenamed("Quantity", "quantity")
       .withColumnRenamed("InvoiceDate", "invoice_date")
       .withColumnRenamed("Price", "price")
       .withColumnRenamed("Country", "country"))

raw.write.mode("overwrite").saveAsTable("workspace.default.bronze_retail")

silver = (raw
    .filter(F.col("customer_id").isNotNull())
    .filter((F.col("quantity") > 0) & (F.col("price") > 0))
    .filter(~F.col("invoice").cast("string").startswith("C"))
    .withColumn("revenue", F.round(F.col("quantity") * F.col("price"), 2))
    .withColumn("order_year", F.year("invoice_date"))
    .withColumn("order_month", F.month("invoice_date")))

silver.write.mode("overwrite").saveAsTable("workspace.default.silver_retail")
print("RAW:", raw.count(), "SILVER:", silver.count())

# COMMAND ----------

gold = (silver.groupBy("order_year", "order_month")
        .agg(F.round(F.sum("revenue"), 2).alias("revenue"))
        .orderBy("order_year", "order_month"))
gold.write.mode("overwrite").saveAsTable("workspace.default.gold_monthly_revenue")
display(gold)