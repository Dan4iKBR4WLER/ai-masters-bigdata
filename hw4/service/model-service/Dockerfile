FROM python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3
WORKDIR /app
RUN apt-get update && apt-get install -y --no-install-recommends curl && apt-get clean && rm -rf /var/lib/apt/lists/*
RUN pip install --no-cache-dir --retries 10 --timeout 60 \
    fastapi==0.115.6 uvicorn==0.34.0 mlflow==2.22.0 "sqlalchemy>=2.0.25,<2.1" \
    scikit-learn==1.5.2 numpy==1.26.4 scipy==1.14.1 pandas==2.1.4 joblib==1.4.2 boto3==1.36.3
COPY service/model-service/app.py /app/app.py
EXPOSE 8082
CMD ["uvicorn", "app:app", "--host", "0.0.0.0", "--port", "8082"]
