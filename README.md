# Hive Sales Analytics Pipeline

A batch data engineering project built on Hadoop and Apache Hive. It turns raw sales CSV data into cleaned, partitioned, analytics-ready tables using a bronze / silver / gold layout.

## Architecture

CSV -> HDFS -> raw_sales (external table, bronze)
    -> stg_sales (cleaned, ORC, silver)
    -> fact_sales (partitioned by year, month) + dim_product + dim_customer
    -> gold_monthly_revenue, gold_category_revenue, gold_top_customers (gold)

## Tech stack

Hadoop 3.3.6, Hive 3.1.3, HiveQL, ORC storage, dynamic partitioning, window functions, Bash, Ubuntu on WSL2.

## How to run

1. Start Hadoop and HiveServer2.
2. Load the data: hdfs dfs -mkdir -p /project/sales/raw && hdfs dfs -put -f sales.csv /project/sales/raw/
3. Run the pipeline: ./run_pipeline.sh

## Data quality

| Layer | Rows |
|-------|------|
| raw_sales | 10 |
| stg_sales | 8 |
| Rejected | 2 (missing customer_id, negative quantity) |

## Project structure

- sql/ : the four HiveQL stages
- run_pipeline.sh : runs all stages in order
- sales.csv : sample input data

## Sample results

| Month (2025) | Revenue |
|--------------|---------|
| Jan | 540.0 |
| Feb | 682.5 |
| Mar | 1300.0 |

| Category | Revenue |
|----------|---------|
| ELECTRONICS | 2250.0 |
| CLOTHING | 160.0 |
| BOOKS | 112.5 |

Top customer per country: C1 (India, 620.0), C5 (USA, 1000.0), C4 (UK, 62.5).
