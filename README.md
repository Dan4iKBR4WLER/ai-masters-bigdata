# HW1 Service

## Сборка и запуск

```bash
docker build --tag hw1 .
docker run --publish 8080:8080 hw1

---

## HW2: Инфраструктура обработки данных

- **Airflow**: Управление DAG `online_retail_features` для оркестрации задач.
- **Spark**: Кластер для вычисления признаков на датасете Online Retail II.
- **SeaweedFS**: S3-совместимое хранилище (входной CSV в `input/`, результаты Parquet в `features/`).
- **Redis**: Хранение профилей по ключам `hw2:customer:<id>`.

Условия: [HW1](hw1/README.md) и [HW2](hw2/README.md)

### Сборка и запуск HW2
```sh
cd hw2
docker compose up --build --wait
cat << 'EOF' >> README.md

---

## HW2: Инфраструктура обработки данных

- **Airflow**: Управление DAG `online_retail_features` для оркестрации задач.
- **Spark**: Кластер для вычисления признаков на датасете Online Retail II.
- **SeaweedFS**: S3-совместимое хранилище (входной CSV в `input/`, результаты Parquet в `features/`).
- **Redis**: Хранение профилей по ключам `hw2:customer:<id>`.

Условия: [HW1](hw1/README.md) и [HW2](hw2/README.md)

### Сборка и запуск HW2
```sh
cd hw2
docker compose up --build --wait

---

## HW2: Инфраструктура обработки данных

- **Airflow**: Управление DAG `online_retail_features` для оркестрации задач.
- **Spark**: Кластер для вычисления признаков на датасете Online Retail II.
- **SeaweedFS**: S3-совместимое хранилище (входной CSV в `input/`, результаты Parquet в `features/`).
- **Redis**: Хранение профилей по ключам `hw2:customer:<id>`.

Условия: [HW1](hw1/README.md) и [HW2](hw2/README.md)

### Сборка и запуск HW2
```sh
cd hw2
docker compose up --build --wait
```
Триггер DAG осуществляется через веб-интерфейс на порту 8080. Остановка среды: `docker compose down`.
