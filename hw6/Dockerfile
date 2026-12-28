FROM python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3
WORKDIR /app
ENV PYTHONDONTWRITEBYTECODE=1 PYTHONUNBUFFERED=1 PYTHONPATH=/app
COPY requirements.lock ./
RUN pip install --no-deps --no-cache-dir -r requirements.lock
COPY manifest.json ./
COPY config/ ./config/
COPY forecast6/ ./forecast6/
