from __future__ import annotations

import sys
from datetime import datetime

from airflow import DAG
from airflow.models import Connection
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.session import create_session

sys.path.insert(0, "/opt/airflow/src")
from evaluate import run_evaluate
from publish import run_publish
from stage_input import run_stage_input
from train_select import run_train_select


def _setup_connections() -> None:
    with create_session() as session:
        existing = session.query(Connection).filter(Connection.conn_id == "spark_default").first()
        if not existing:
            conn = Connection(
                conn_id="spark_default",
                conn_type="spark",
                host="spark://spark-master",
                port=7077,
            )
            session.add(conn)
            session.commit()


with DAG(
    dag_id="online_retail_training",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    start_date=datetime(2024, 1, 1),
) as dag:
    setup_conn = PythonOperator(
        task_id="setup_conn",
        python_callable=_setup_connections,
    )

    stage_input = PythonOperator(
        task_id="stage_input",
        python_callable=run_stage_input,
    )

    build_examples = SparkSubmitOperator(
        task_id="build_examples",
        conn_id="spark_default",
        application="/opt/airflow/src/build_examples.py",
        name="online_retail_training",
        jars="/opt/spark-jars/hadoop-aws-3.3.4.jar,/opt/spark-jars/aws-java-sdk-bundle-1.12.262.jar",
        conf={
            "spark.driver.extraClassPath": "/opt/spark-jars/*",
            "spark.executor.extraClassPath": "/opt/spark-jars/*",
            "spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs": "false",
        },
        env_vars={
            "HW3_EXECUTION_ID": "{{ dag_run.run_id }}",
            "HW3_SUBMISSION_SHA": "{{ ti.xcom_pull(task_ids='stage_input')['submission_sha'] }}",
            "HW3_DATASET_VERSION": "{{ ti.xcom_pull(task_ids='stage_input')['dataset_version'] }}",
            "HW3_INPUT_SHA256": "{{ ti.xcom_pull(task_ids='stage_input')['input_sha256'] }}",
            "MLFLOW_TRACKING_URI": "http://mlflow:5000",
            "MLFLOW_S3_ENDPOINT_URL": "http://seaweedfs:8333",
            "AWS_ACCESS_KEY_ID": "local-hw3",
            "AWS_SECRET_ACCESS_KEY": "local-hw3-only",
        },
    )

    train_select = PythonOperator(
        task_id="train_select",
        python_callable=run_train_select,
    )

    evaluate = PythonOperator(
        task_id="evaluate",
        python_callable=run_evaluate,
    )

    publish = PythonOperator(
        task_id="publish",
        python_callable=run_publish,
    )

    setup_conn >> stage_input >> build_examples >> train_select >> evaluate >> publish
