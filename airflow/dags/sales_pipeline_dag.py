from datetime import datetime
from airflow import DAG
from airflow.operators.bash import BashOperator

PROJECT = "/home/vasan/hive-sales-pipeline"

with DAG(
    dag_id="sales_hive_spark_pipeline",
    start_date=datetime(2026, 12, 1),
    schedule=None,   # manual trigger; change to "@daily" to schedule
    catchup=False,
    tags=["hive", "pyspark"],
) as dag:

    hive_pipeline = BashOperator(
        task_id="run_hive_pipeline",
        bash_command=f"cd {PROJECT} && ./run_pipeline.sh",
    )

    pyspark_etl = BashOperator(
        task_id="run_pyspark_etl",
        bash_command=(
            f"cd {PROJECT} && "
            "/home/vasan/pyspark-env/bin/spark-submit --driver-memory 2g "
            "pyspark/retail_etl.py 2>&1 | grep -E 'RAW ROWS|Traceback|Error' ; "
            "test ${PIPESTATUS[0]} -eq 0"
        ),
    )

    hive_pipeline >> pyspark_etl
