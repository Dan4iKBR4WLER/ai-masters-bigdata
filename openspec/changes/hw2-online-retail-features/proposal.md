# Change: HW2 Online Retail Features Pipeline

## Why

Пайплайн расчёта клиентских признаков `online_retail_features` в `hw2/` должен воспроизводимо подниматься в проверяющей среде Docker Compose и давать детерминированный, полностью заменяемый результат в S3 (SeaweedFS) и Redis без «хвостов» от прошлых запусков.

## What Changes

- Закрепляется состав и точная конфигурация восьми сервисов Docker Compose (`hw2/compose.yaml`) с привязкой к зафиксированным дайджестам образов и версиям пакетов из `hw2/versions.json`.
- Фиксируется контракт DAG `online_retail_features` (`hw2/airflow/dags/online_retail_features.py`) с задачами `get_dataset`, `put_dataset`, `features_engineering`, `load_features` (и предварительной инициализацией подключения `setup_conn`).
- Формализуются правила фильтрации строк, арифметика `Decimal`, округление `half even` до 2 знаков, схема Parquet в `s3://hw2/features/` и формат JSON-значений в Redis под префиксом `hw2:customer:`.
- Описываются наблюдаемые критерии повторного запуска при наличии устаревшего файла Parquet и лишнего ключа Redis (полная замена обоих наборов, а не точечный `SET` или `append`).

## Out of Scope

- Changing the Airflow DAG ID (`online_retail_features`), required task IDs, S3 bucket/prefixes, or Redis key prefix (`hw2:customer:`).
- Adding external networks, external volumes, `network_mode`, or third-party cloud storage services outside SeaweedFS.
- Modifying `hw2/check.py` or `hw2/checks/observe.py` (course-owned verification logic).

## Impact

- Affected specs: `online-retail-features` (new capability spec).
- Affected code: `hw2/compose.yaml`, `hw2/versions.json`, `hw2/airflow/Dockerfile`, `hw2/airflow/requirements.txt`, `hw2/airflow/dags/online_retail_features.py`, `hw2/spark/Dockerfile`, `hw2/spark/requirements.txt`, `hw2/spark/jobs/customer_features.py`.
