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
        bash_command=f"cd {PROJECT} && ./run_pipeline.sh ",
    )

    pyspark_etl = BashOperator(
        task_id="run_pyspark_etl",
        bash_command=(
            "env -i HOME=/home/vasan PATH=/usr/bin:/bin "
            "JAVA_HOME=$(dirname $(dirname $(readlink -f /usr/bin/java))) "
            "bash -c 'source /home/vasan/pyspark-env/bin/activate && "
            f"cd {PROJECT} && "
            "spark-submit --driver-memory 2g pyspark/retail_etl.py'"
        ),
    )

    hive_pipeline >> pyspark_etl
