from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="pipeline_transactions",
    start_date=datetime(2025, 1, 1),
    schedule="@daily",
    catchup=False,
    tags=["bigdata", "spark", "postgres"],
) as dag:

    spark_job = BashOperator(
        task_id="spark_job",
        bash_command="""
        docker exec spark \
        /opt/spark/bin/spark-submit \
        /opt/spark/work-dir/app.py
        """
    )

    spark_job