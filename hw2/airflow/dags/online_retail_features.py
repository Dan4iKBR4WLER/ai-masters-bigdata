from datetime import datetime
import json
from io import BytesIO
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.models import Connection
from airflow.utils.session import create_session
import boto3
import redis
import pyarrow.parquet as pq

S3_OPTS = {
    "endpoint_url": "http://seaweedfs:8333",
    "aws_access_key_id": "hw2-local",
    "aws_secret_access_key": "hw2-local-only",
    "region_name": "us-east-1"
}

def _get_dataset():
    with open("/opt/airflow/data/sample.csv", "rb") as f:
        data = f.read()
    with open("/tmp/sample.csv", "wb") as f:
        f.write(data)

def _put_dataset():
    s3 = boto3.client("s3", **S3_OPTS)
    try:
        s3.create_bucket(Bucket="hw2")
    except Exception:
        pass
    with open("/tmp/sample.csv", "rb") as f:
        s3.put_object(Bucket="hw2", Key="input/sample.csv", Body=f)

def _setup_connections():
    with create_session() as session:
        if not session.query(Connection).filter(Connection.conn_id == "spark_default").first():
            conn = Connection(conn_id="spark_default", conn_type="spark", host="spark://spark-master", port=7077)
            session.add(conn)
            session.commit()

def _load_features():
    s3 = boto3.client("s3", **S3_OPTS)
    r = redis.Redis(host="redis", port=6379, decode_responses=True)
    
    for key in r.scan_iter("hw2:customer:*"):
        r.delete(key)
    
    paginator = s3.get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket="hw2", Prefix="features/"):
        for obj in page.get("Contents", []):
            if obj["Key"].endswith(".parquet"):
                resp = s3.get_object(Bucket="hw2", Key=obj["Key"])
                table = pq.read_table(BytesIO(resp["Body"].read()))
                for row in table.to_pylist():
                    cust_id = str(row["customer_id"])
                    payload = {
                        "order_count": int(row["order_count"]),
                        "total_amount": f"{row['total_amount']:.6f}",
                        "average_order_amount": f"{row['average_order_amount']:.2f}"
                    }
                    r.set(f"hw2:customer:{cust_id}", json.dumps(payload))

with DAG("online_retail_features", schedule=None, catchup=False, start_date=datetime(2023, 1, 1)) as dag:
    setup_conn = PythonOperator(task_id="setup_conn", python_callable=_setup_connections)
    get_data = PythonOperator(task_id="get_dataset", python_callable=_get_dataset)
    put_data = PythonOperator(task_id="put_dataset", python_callable=_put_dataset)
    
    feat_eng = SparkSubmitOperator(
        task_id="features_engineering",
        conn_id="spark_default",
        application="/opt/airflow/spark_jobs/customer_features.py",
        packages="org.apache.hadoop:hadoop-aws:3.3.4,com.amazonaws:aws-java-sdk-bundle:1.12.262",
        name="online_retail_features"
    )
    
    load_feat = PythonOperator(task_id="load_features", python_callable=_load_features)

    setup_conn >> get_data >> put_data >> feat_eng >> load_feat
