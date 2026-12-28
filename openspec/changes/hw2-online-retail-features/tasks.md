## 1. Infrastructure & Reproducible Environment

- [x] 1.1 Зафиксировать дайджесты образов (`python`, `airflow`, `java`, `postgres`, `redis`, `seaweedfs`) и версии пакетов в `hw2/versions.json`, `hw2/compose.yaml`, `hw2/airflow/Dockerfile`, `hw2/spark/Dockerfile` и `requirements.txt`.
- [x] 1.2 Настроить 8 обязательных сервисов в `hw2/compose.yaml` в сети `default`, проверки готовности (`healthcheck`), зависимости `depends_on` и публикацию веб-интерфейса Airflow на `127.0.0.1:8080:8080`.

## 2. Airflow DAG & Spark Feature Engineering

- [x] 2.1 Реализовать DAG `online_retail_features` (`schedule=None`, `catchup=False`) с цепочкой `setup_conn >> get_dataset >> put_dataset >> features_engineering >> load_features`.
- [x] 2.2 Реализовать Spark-задачу `hw2/spark/jobs/customer_features.py`: чтение `s3a://hw2/input/sample.csv`, фильтрация невалидных строк, расчёт `order_count`, `total_amount` (`decimal(20,6)`), `average_order_amount` (`decimal(20,2)`, `bround` half-even) и перезапись `s3a://hw2/features/` в режиме `overwrite`.
- [x] 2.3 Реализовать перенос признаков из Parquet (`s3://hw2/features/`) в Redis (`hw2:customer:<customer_id>`) с предварительной очисткой всех ключей `hw2:customer:*` и сериализацией JSON (`order_count` как int, суммы как строки с 6 и 2 знаками).

## 3. Verification

- [x] 3.1 Выполнить `sh check.sh HW2` из корня репозитория и убедиться, что оба запуска DAG завершаются успешно, вычисления выполняются в кластере Spark, а `runs[0]` и `runs[1]` в `hw2/output/.../observation.json` совпадают и не содержат лишних ключей или частей Parquet.
- [x] 3.2 Сверить запись клиента `15061` в `observation.json`: `order_count=2`, `total_amount="132.000000"`, `average_order_amount="66.00"`.
