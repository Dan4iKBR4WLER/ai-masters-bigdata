# online-retail-features Specification

## ADDED Requirements

### Requirement: Compose Topology, Pinned Images, Healthchecks, and Network
The HW2 Docker Compose stack (`hw2/compose.yaml`) SHALL define the eight required services (`postgres`, `redis`, `seaweedfs`, `airflow-init`, `airflow-webserver`, `airflow-scheduler`, `spark-master`, `spark-worker`) attached to the project `default` network (without `network_mode` or external networks/volumes), using the exact digest-pinned base images and package versions declared in `hw2/versions.json`.

#### Scenario: Clean startup and service readiness
- **WHEN** the Compose stack in `hw2/compose.yaml` is started
- **THEN** `postgres` (`pg_isready -U airflow`), `redis` (`redis-cli ping`), `seaweedfs` (`server -s3`, ports `8333`/`9333`), `spark-master` (`--host spark-master`, port `7077`), and `spark-worker` (`spark://spark-master:7077`, depending on healthy `spark-master`) reach `healthy` status
- **AND** `airflow-init` completes `airflow db migrate` and admin user creation after `postgres` is healthy
- **AND** `airflow-webserver` (`127.0.0.1:8080:8080`, `LocalExecutor`) and `airflow-scheduler` (`LocalExecutor`) reach `healthy` status after `airflow-init` completes successfully
- **AND** starting the containers does not automatically trigger the `online_retail_features` DAG (`schedule=None`, `catchup=False`).

### Requirement: DAG Task Graph and Storage Paths
The Airflow DAG `online_retail_features` SHALL execute the four required pipeline stages in order: `get_dataset`, `put_dataset`, `features_engineering`, and `load_features` (preceded by `setup_conn` to ensure the `spark_default` connection to `spark://spark-master:7077`).

#### Scenario: DAG graph reachability and Spark cluster execution proof
- **WHEN** `online_retail_features` is unpaused (`PATCH /api/v1/dags/online_retail_features`) and triggered (`POST /api/v1/dags/online_retail_features/dagRuns` with Basic Auth and a `course_check_<hex>` run ID, 600s deadline)
- **THEN** the DAG task list contains unique `task_id` entries covering `get_dataset`, `put_dataset`, `features_engineering`, and `load_features`, with downstream reachability in that exact order
- **AND** `http://spark-master:8080/json/` reports at least one worker with `state == "ALIVE"`
- **AND** within 30 seconds after all four tasks reach `success`, `completedapps` on Spark Master contains a new entry with `name == "online_retail_features"` and `state == "FINISHED"`.

#### Scenario: End-to-end execution across S3, Spark cluster, and Redis
- **WHEN** `online_retail_features` is triggered manually
- **THEN** `get_dataset` reads `/opt/airflow/data/sample.csv` and stages `/tmp/sample.csv`
- **AND** `put_dataset` ensures bucket `hw2` exists in SeaweedFS (`http://seaweedfs:8333`) and uploads the CSV to `s3://hw2/input/sample.csv` byte-for-byte (verified against raw input bytes; mismatch fails with `s3_input_mismatch`, SHA-256 recorded as `input_sha256`)
- **AND** `features_engineering` submits `/opt/airflow/spark_jobs/customer_features.py` via `SparkSubmitOperator` to `spark://spark-master:7077` (driver in `airflow-scheduler`, executors on `spark-worker`) and writes Parquet to `s3a://hw2/features/`
- **AND** `load_features` reads the generated Parquet files from `s3://hw2/features/` (without recalculating from CSV) and writes customer records to Redis under prefix `hw2:customer:`.

### Requirement: Filtering Rules, Decimal Arithmetic, and Parquet Schema
`features_engineering` MUST filter invalid CSV rows and compute exact per-customer aggregates using `Decimal` arithmetic and `half even` rounding (`bround`), writing Parquet files with the exact four-column schema (exact order and PyArrow types: `customer_id: string`, `order_count: int64`, `total_amount: decimal128(20, 6)`, `average_order_amount: decimal128(20, 2)`), with at least one `.parquet` file under `s3://hw2/features/`, no empty or duplicate `customer_id`, no `null` values, and Parquet size `<= 32 MiB` both per file and in total.

#### Scenario: Filtering and customer 15061 aggregation
- **WHEN** `hw2/data/sample.csv` is processed by `customer_features.py`
- **THEN** rows (parsed from `utf-8-sig` CSV with 50-digit `Decimal` precision) having null/empty `customer_id`, `quantity <= 0`, `unit_price <= 0`, or `invoice_id` starting with `c` under `casefold()` are excluded, while rows with an empty description are retained
- **AND** `order_count` equals the number of distinct `invoice_id` values per `customer_id`, `total_amount` equals `sum(quantity * unit_price)` as `decimal(20,6)`, and `average_order_amount` equals `bround(total_amount / order_count, 2)` as `decimal(20,2)` (rounding `1.005` to `1.00` and `1.015` to `1.02`)
- **AND** for customer `15061` (orders `512511` = `30.24` and `512513` = `101.76`), Parquet contains exactly one row with `order_count = 2`, `total_amount = 132.000000`, `average_order_amount = 66.00`, unchanged even if a line item is split into multiple rows under the same `invoice_id` with the same total.

### Requirement: Redis Key and JSON Value Contract
`load_features` MUST store each customer record from Parquet under Redis key `hw2:customer:<customer_id>` as a strict JSON object (UTF-8, `<= 4096` bytes, no duplicate keys, no non-finite numbers such as `NaN`/`Infinity`) with exact field types: `order_count` strictly as `int` (not `bool` or `float`), `total_amount` as a string formatted to 6 decimal places, `average_order_amount` as a string formatted to 2 decimal places, optional `customer_id` matching the key suffix if present, and no extra customer keys beyond the expected set.

#### Scenario: Customer 15061 JSON payload in Redis
- **WHEN** `load_features` finishes loading Parquet from `s3://hw2/features/`
- **THEN** `GET hw2:customer:15061` returns strict JSON `{"order_count": 2, "total_amount": "132.000000", "average_order_amount": "66.00"}` (`<= 4096` bytes, `type(order_count) is int`) matching the corresponding row in `s3://hw2/features/`
- **AND** scanning `hw2:customer:*` yields no keys outside the expected customer set.

### Requirement: Observable Full Replacement on Re-run with Stale Outputs
Re-running `online_retail_features` MUST replace the entire Parquet output under `s3://hw2/features/` and the entire Redis keyset under `hw2:customer:*` rather than appending Parquet parts or only issuing `SET` for current keys.

#### Scenario: Second run after stale Parquet part and extra Redis key are injected
- **GIVEN** a completed first run on the input CSV
- **WHEN** the observer seeds `s3://hw2/features/course-check-stale.parquet` (`customer_id="__course_check_stale__"`, `order_count=1`, `total_amount=Decimal("1.000000")`, `average_order_amount=Decimal("1.00")`) and Redis key `hw2:customer:__course_check_stale__` with `'{"order_count":1,"total_amount":"1.000000","average_order_amount":"1.00"}'` for a customer absent from the input CSV, and `online_retail_features` is executed a second time
- **THEN** `features_engineering` overwrites `s3a://hw2/features/` (`mode("overwrite")`), removing the stale Parquet part
- **AND** `load_features` deletes all pre-existing keys matching `hw2:customer:*` before writing the current Parquet rows, removing `hw2:customer:__course_check_stale__`
- **AND** the second run executes as a distinct Spark application (`runs[0]["spark_application_id"] != runs[1]["spark_application_id"]`; reusing an ID fails with `spark_application_reused`)
- **AND** after the second run succeeds, both S3 Parquet and Redis contain zero stale customers or duplicate parts, and both datasets match the calculation for the current input CSV (`runs[0]` equals `runs[1]` in `observation.json`).
