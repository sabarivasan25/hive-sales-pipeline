# Hive Sales Analytics Pipeline

A batch data engineering project built on Hadoop and Apache Hive. It turns raw sales CSV data into cleaned, partitioned, analytics-ready tables using a bronze / silver / gold layout.

## Architecture

```
CSV -> HDFS -> raw_sales (external table, bronze)
    -> stg_sales (cleaned, ORC, silver)
    -> fact_sales (partitioned by year, month) + dim_product + dim_customer
    -> gold_monthly_revenue, gold_category_revenue, gold_top_customers (gold)
```

## Tech stack

Hadoop 3.3.6, Hive 3.1.3, HiveQL, ORC storage, dynamic partitioning, window functions, Bash, Ubuntu on WSL2.

## How to run

1. Start Hadoop and HiveServer2.
2. Load the data: hdfs dfs -mkdir -p /project/sales/raw && hdfs dfs -put -f sales.csv /project/sales/raw/
3. Run the pipeline: ./run_pipeline.sh

## Data quality

| Layer | Rows |
|-------|------|
| raw_sales | 500 |
| stg_sales | 452 |
| Rejected | 48 (missing customer_id, zero or negative quantity, negative price) |

## Project structure

- sql/ : the four HiveQL stages
- run_pipeline.sh : runs all stages in order
- sales.csv : sample input data

## Sample results

Hive pipeline on the 500-row sample (452 clean rows):

| Category | Revenue |
|----------|---------|
| ELECTRONICS | 269310.0 |
| CLOTHING | 36450.0 |
| BOOKS | 9062.5 |

Monthly revenue (2025) ranges from 11847.5 (Jul) to 43110.0 (Aug); total 314822.5.

Top customer per country: C14 (Canada, 13932.5), C8 (Germany, 18420.0), C10 (India, 14532.5), C17 (UK, 18132.5), C21 (USA, 15755.0).

## Design decisions

- **External table for raw data:** dropping the table never deletes the source files.
- **ORC storage:** columnar and compressed, so queries read less data than with text files.
- **Partitioning by year and month:** queries that filter on a month read only that partition.
- **Cleaning in a separate silver layer:** raw data is never modified, so the pipeline can be rerun safely.
- **DROP TABLE IF EXISTS in each script:** every stage can be rerun without errors.

## Data quality rules

- customer_id must not be empty
- quantity must be greater than 0
- price must be greater than 0

## Future improvements

- Run on a real dataset (Online Retail, about 540K rows)
- Add an Airflow schedule
- Add a Spark SQL version of the gold layer
```
CSV -> HDFS -> raw_sales (external table, bronze)
    -> stg_sales (cleaned, ORC, silver)
    -> fact_sales (partitioned by year, month) + dim_product + dim_customer
    -> gold_monthly_revenue, gold_category_revenue, gold_top_customers (gold)
```

## PySpark ETL (Kaggle Online Retail II)

- Dataset: Online Retail II UCI (Kaggle), 1,067,371 rows
- Script: pyspark/retail_etl.py (Bronze, Silver, Gold tables in Hive database retail_db)
- Cleaning: null Customer ID, quantity or price <= 0, cancelled invoices (C prefix)
- Result: 1,067,371 raw rows, 805,549 clean rows, 261,822 rejected
- PySpark connects to Hive through a standalone metastore service (thrift port 9083)
- Validated: Spark clean row count matches an independent Python check

## Airflow orchestration

- DAG: airflow/dags/sales_pipeline_dag.py (sales_hive_spark_pipeline)
- Task 1 runs the Hive pipeline, task 2 runs the PySpark ETL on Kaggle Online Retail II
- Test: airflow dags test sales_hive_spark_pipeline

## Python connectivity (PyHive)

- Script: python/hive_query.py
- Connects to HiveServer2 (port 10000) from Python using PyHive and queries the gold tables

## Databricks (Medallion on Unity Catalog)

- Notebook: databricks/retail_medallion_etl.py
- Same Kaggle Online Retail II data in a Unity Catalog volume; bronze, silver and gold tables
- Results match the local runs: 1,067,371 raw rows, 805,549 clean rows

## Airflow + Databricks Integration

The Bronze/Silver/Gold medallion pipeline runs as a Databricks Job, which is triggered from Airflow.

**Flow:** Airflow DAG -> `DatabricksRunNowOperator` -> Databricks Job -> notebook `retail_medallion_etl` (Bronze -> Silver -> Gold)

| Item | Value |
|------|-------|
| DAG id | `databricks_medallion_pipeline` |
| DAG file | `airflow/dags/databricks_job_dag.py` |
| Operator | `DatabricksRunNowOperator` |
| Airflow connection | `databricks_default` (host = workspace URL, password = personal access token) |
| Databricks Job | `bronze_silver_gold` (serverless notebook task) |

### Setup steps
1. Create a Databricks Job with a notebook task pointing to `retail_medallion_etl`, and note the Job ID.
2. Generate a personal access token in Databricks (Settings -> Developer -> Access tokens).
3. Install the provider in the Airflow environment:
   `uv pip install apache-airflow-providers-databricks`
4. Add the Airflow connection (do not commit the token):
   `airflow connections add databricks_default --conn-type databricks --conn-host <workspace-url> --conn-password "<token>"`
5. Put the Job ID in `databricks_job_dag.py` (`job_id=...`), copy the file into the Airflow `dags` folder, then trigger the DAG from the Airflow UI or run:
   `airflow dags test databricks_medallion_pipeline`

### Result
Triggering the DAG creates a new run of the Databricks Job. The Airflow task `run_databricks_job` waits for the run and turns green when the Databricks run succeeds.
