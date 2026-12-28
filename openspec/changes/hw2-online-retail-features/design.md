# Design: HW2 Online Retail Features Pipeline

## Architecture & Services (`hw2/compose.yaml`)

Среда состоит из восьми обязательных сервисов в проектной сети `default` (без `network_mode` и внешних томов/сетей):

| Сервис | Образ / сборка | Команда | Порты / Healthcheck | Зависимости |
|---|---|---|---|---|
| `postgres` | `postgres:16.6-bookworm@sha256:557fea37a744d5f4c8faab304b0a90858b53ab119735a88c131fd19dab802f36` | по умолчанию (`POSTGRES_USER/PASSWORD/DB=airflow`) | `pg_isready -U airflow` (10s, 10 retries, timeout 5s) | — |
| `redis` | `redis:7.4.2-alpine@sha256:02419de7eddf55aa5bcf49efb74e88fa8d931b4d77c07eff8a6b2144472b6952` | по умолчанию | `6379:6379`; `redis-cli ping` (10s, 10 retries, timeout 5s) | — |
| `seaweedfs` | `chrislusf/seaweedfs:4.48@sha256:4e61d15fd35994cb1e43e1e553dff106794841fd9a99ade2fc8c8bfce4d7872d` | `server -s3` | `8333:8333`, `9333:9333`; `wget -qO- http://localhost:9333/ \|\| exit 0` (10s, 15 retries, timeout 5s) | — |
| `airflow-init` | `build: ./airflow` (`apache/airflow:2.10.5-python3.12@sha256:6499a680a93463846d3a6be980e85d601dc97b0d81e82eed9ef5e5cb9da31b79` + JRE 17 `eclipse-temurin:17-jre-jammy@sha256:8993f1aed8b25fcea7a7047a7949c1866fa558fc6830d938c22c4f13b26be9d7`) | `bash -c "airflow db migrate && airflow users create --username airflow --password airflow --firstname Admin --lastname Admin --role Admin --email admin@example.com"` | завершается после миграций и создания пользователя | `postgres` (`service_healthy`) |
| `airflow-webserver` | `build: ./airflow` | `webserver` | `127.0.0.1:8080:8080`; `curl -f http://localhost:8080/health` (10s, 20 retries, timeout 10s) | `airflow-init` (`service_completed_successfully`) |
| `airflow-scheduler` | `build: ./airflow` (`LocalExecutor`, запускает Spark driver) | `scheduler` | `curl -f http://localhost:8974/health` (10s, 20 retries, timeout 10s) | `airflow-init` (`service_completed_successfully`) |
| `spark-master` | `build: ./spark` (`python:3.12-slim-bookworm@sha256:54c85f3c47607a77f32adec749d3c81d1348bf25833671f512b26a9b6d778cb3` + JRE 17 `eclipse-temurin:17-jre-jammy@sha256:8993f1aed8b25fcea7a7047a7949c1866fa558fc6830d938c22c4f13b26be9d7`) | `bash -c "spark-class org.apache.spark.deploy.master.Master --host spark-master"` | `7077:7077`; `curl -f http://localhost:8080/` (10s, 10 retries, timeout 5s) | — |
| `spark-worker` | `build: ./spark` | `bash -c "spark-class org.apache.spark.deploy.worker.Worker spark://spark-master:7077"` | `curl -f http://localhost:8081/` (10s, 10 retries, timeout 5s) | `spark-master` (`service_healthy`) |

> Примечание: из-за YAML-слияния `<<: *airflow-common` блок `depends_on` у `airflow-webserver` и `airflow-scheduler` заменяет зависимость от `postgres`, оставляя только `airflow-init` (который сам ждёт здоровый `postgres`). Проверка готовности `seaweedfs` использует `|| exit 0`, то есть не отлавливает недоступность порта `9333`.

### Pinned Python Packages (`hw2/versions.json`)

- `apache-airflow==2.10.5`
- `apache-airflow-providers-apache-spark==4.11.3`
- `pyspark==3.5.4`
- `pyarrow==19.0.0`
- `boto3==1.36.3`
- `redis==5.2.1`

### Airflow Configuration & Mounts

- `AIRFLOW__CORE__EXECUTOR=LocalExecutor`
- `AIRFLOW__DATABASE__SQL_ALCHEMY_CONN=postgresql+psycopg2://airflow:airflow@postgres:5432/airflow`
- `AIRFLOW__CORE__LOAD_EXAMPLES=false`
- `AIRFLOW__SCHEDULER__ENABLE_HEALTH_CHECK=true`
- `AIRFLOW__API__AUTH_BACKENDS=airflow.api.auth.backend.basic_auth`
- Volumes: `./airflow/dags:/opt/airflow/dags`, `./spark/jobs:/opt/airflow/spark_jobs`, `./data:/opt/airflow/data`.

## Data Flow & Idempotency Decisions

1. **Единый источник истины для расчёта признаков**: вычисления выполняет только Spark-приложение `/opt/airflow/spark_jobs/customer_features.py` на кластере `spark://spark-master:7077` (driver в `airflow-scheduler`, executors на `spark-worker`). Задача `load_features` читает готовый Parquet из `s3://hw2/features/` через `boto3` + `pyarrow.parquet` и не пересчитывает CSV повторно.
2. **Точная денежная арифметика**: `unit_price` приводится к `decimal(20,6)`, сумма строки считается как `quantity * unit_price`, агрегат `total_amount` — `decimal(20,6)`, средний чек `average_order_amount` — `bround(total_amount / order_count, 2).cast("decimal(20,2)")` (half-even: `1.005 -> 1.00`, `1.015 -> 1.02`).
3. **Полная замена выходов при повторе**:
   - Spark пишет результат с `mode("overwrite")` в `s3a://hw2/features/`, удаляя устаревшие part-файлы.
   - `load_features` перед записью удаляет все существующие ключи по шаблону `hw2:customer:*` (`scan_iter` + `delete`) и затем записывает актуальные строки из Parquet.
