# HW6. Прогноз недельного спроса на такси NYC TLC (`hw6-forecast-v1`)

## Источники данных и календарь

- **Источник данных:** NYC TLC Trip Record Data (yellow taxi, public domain, https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page), агрегированные суточные события по 43 фиксированным срезам из `data/slices.json`.
- **Обучающий корпус:** 104 недели `2015-01-05` — `2017-01-01` (52 недели 2015 года и 52 недели 2016 года, включая переходную неделю `2016-12-26`).
- **Рекомендуемое тестовое окно самопроверки:** 6 недель `2016-09-26` … `2016-10-31` и открытый прокси-сценарий (`data/proxy/`).
- **Проверочный календарь:** 52 понедельника 2017 года (`2017-01-02` … `2017-12-25`), `observed_until = 2018-01-01`. Параметры модели и календаря выбираются исключительно по разрешённому обучающему корпусу 2015–2016 без использования фактов 2017 года.

## Архитектура

- `gateway` (`127.0.0.1:8080:8080`) — единая публичная HTTP-граница контракта.
- `stream-worker` — обработчик Redis Streams (`hw6:events`, `hw6:requests`, группа `hw6-workers`), точки остановки, восстановление и конвейер обучения `python -m hw6_app.train`.
- `model-host` — запуск отдельного адресуемого HTTP-компонента на каждую версию из `models/` (`host:port`, публикуется в `GET /model/components`).
- `monitor` — отчёт `/monitor/report`, пять видов алертов, `/metrics` для Prometheus.
- `postgres`, `redis`, `mlflow`, `prometheus`, `grafana` — хранение, транспорт, трекинг и наблюдаемость.

## Запуск и проверка

Подготовка stage-каталогов и запуск (из `hw6/`):

```sh
sh data/tools/stage_input.sh /tmp/hw6-stage
export HW6_INPUT_DIR=/tmp/hw6-stage/input HW6_VALIDATION_DIR=/tmp/hw6-stage/validation
docker compose up -d --build
```

Обучение начальной модели и активация:

```sh
docker compose run --rm --no-deps -T \
  -e HW6_INPUT_DIR=/input -e HW6_MODEL_OUT=/models -e HW6_WORK_DIR=/models/.work_init \
  --entrypoint sh stream-worker -c "python -m hw6_app.train"

curl -s -X POST [http://127.0.0.1:8080/admin/activate](http://127.0.0.1:8080/admin/activate) \
  -H 'Content-Type: application/json' \
  -d '{"model_name":"demand-ridge","model_version":"1","activation_id":"a-local-1","initial":true}'

curl -s [http://127.0.0.1:8080/health](http://127.0.0.1:8080/health)
```

Статическая проверка и самопроверка runbook (из корня репозитория):

```sh
sh check.sh HW6
python3 hw6/data/runbook/selfcheck.py hw6/runbook.md
```
