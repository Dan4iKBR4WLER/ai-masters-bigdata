from __future__ import annotations

from datetime import datetime

from airflow import DAG
from airflow.models import Connection
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.utils.session import create_session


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
    dag_id="hw4_feature_build",
    schedule=None,
    catchup=False,
    max_active_runs=1,
    start_date=datetime(2024, 1, 1),
) as dag:
    setup_conn = PythonOperator(
        task_id="setup_conn",
        python_callable=_setup_connections,
    )

    build_features = SparkSubmitOperator(
        task_id="build_features",
        conn_id="spark_default",
        application="/opt/airflow/src/build_features.py",
        name="hw4_feature_build",
        jars="/opt/spark-jars/hadoop-aws-3.3.4.jar,/opt/spark-jars/aws-java-sdk-bundle-1.12.262.jar",
        conf={
            "spark.driver.extraClassPath": "/opt/spark-jars/*",
            "spark.executor.extraClassPath": "/opt/spark-jars/*",
            "spark.hadoop.mapreduce.fileoutputcommitter.marksuccessfuljobs": "false",
        },
        env_vars={
            "MLFLOW_S3_ENDPOINT_URL": "http://seaweedfs:8333",
            "AWS_ACCESS_KEY_ID": "local-hw4",
            "AWS_SECRET_ACCESS_KEY": "local-hw4-only",
            "HW4_BUCKET": "hw4",
        },
    )

    setup_conn >> build_features
