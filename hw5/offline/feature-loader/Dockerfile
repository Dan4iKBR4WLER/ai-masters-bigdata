FROM python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3
WORKDIR /app
RUN pip install --no-cache-dir --retries 10 --timeout 60 boto3==1.36.3 pyarrow==19.0.0 redis==5.2.1
COPY offline/feature-loader/run.py /app/run.py
CMD ["python", "/app/run.py"]
