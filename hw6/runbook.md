# HW6. Операционный Runbook (`hw6-forecast-v1`)

Назначение документа — условная диагностика и реакция оператора на пять видов алертов (`drift`, `input_quality`, `event_conflict`, `stream_lag`, `quality`) по наблюдаемым полям снимка (`GET /monitor/report`, `GET /model`, `GET /monitor/alerts`, `GET /stream/status`, `GET /stream/rejections`, `GET /model/components`, `GET /forecasts/{request_id}`, `GET /facts`, `GET /metrics`, MLflow и логи). Подтверждение (`POST /monitor/alerts/{id}/ack`) фиксирует реакцию оператора, но не устраняет причину.

## Порядок при нескольких открытых алертах

При одновременном открытии нескольких видов алертов разбор выполняется в строгом приоритете слоёв:

1. **Сначала сервисный слой — `stream_lag`.** Пока обработчик потока или компонент модели застрял, события не применяются, закрытие истории отстаёт, а прогнозы висят в `pending`. Модельные действия (`retrain`, `rollback`) ждут восстановления сервиса, кроме частного случая недоступного компонента при живой `previous_version`.
2. **Затем слой данных — `input_quality` и `event_conflict`.** Пока входы содержат невалидные записи или конфликты, признаки и зрелые метки затронутых дней неполны; `quality` и `drift` ждут очистки входов и догона `closed_until`.
3. **В последнюю очередь модельный слой — `quality` и `drift`.** Переобучение или откат допустимы только после исключения гипотез «сервис» и «данные» и при достаточном числе зрелых меток (`n >= min_matured`).

Этот порядок применяется одинаково во всех разделах ниже.

## Исходы после действия

- **После `retrain` (`POST /admin/retrain`):**
  - при `decision: "admit"` — выполнить `POST /admin/activate` с `model_name`, `candidate_version` и `evaluation_id` из ответа, подтвердить смену версии в `GET /model` (`model_version`, `state_id`), затем контролировать `mae` новой версии в `GET /monitor/report`;
  - при `decision: "reject"` (например `delta_not_met` или `training_failed`) — остаться на действующей версии (`hold`), не запускать повторный цикл переобучения на тех же данных и эскалировать владельцу модели с `run_id` из MLflow и `last_evaluation` из `GET /model`.
- **После `rollback` (`POST /admin/rollback`):** подтвердить в `GET /model` смену `model_version`, появление `last_rollback` (`kind: "manual"`, `reason`) и обновление `previous_version`; новые задания обслуживаются прежней версией, а уже зафиксированные ждут восстановления откатанной версии.
- **После `hold` по данным (`input_quality` / `event_conflict`):** дождаться исправления источника; если после очистки входов и закрытия истории в повторном `GET /monitor/report` показатель `mae > quality_threshold` при `n >= min_matured`, перейти в ветку модели (раздел `quality`).
- **После `ack` (`POST /monitor/alerts/{id}/ack`):** подтверждённый алерт остаётся в статусе `acknowledged` с фиксированным `acked_at`; если условие срабатывания остаётся или снова становится истинным на следующей проверке, система открывает новый алерт того же вида с новым `id` — это ожидаемое поведение, а не повод переключать версию без выполнения условий ветки.

## Сводная таблица

| Вид алерта | Условие (поле, порог) | Что доказывает | Чего не доказывает | Диагноз: данные / модель / сервис | Первая проверка (эндпоинт, поле, ожидание) | Действие | Наблюдаемый результат |
|---|---|---|---|---|---|---|---|
| `drift` | `drift.status == "drift"`: `frozen: true`, `statistic >= 0.20`, оба `n >= 200`, все недели окна закрыты (`critical`) | Расхождение долей фактического спроса за закрытые недели с замороженным эталоном | Не доказывает падение качества модели, вину модели и пользу переобучения | Данные (сдвиг спроса или грязные входы), модель (деградация MAE), сервис (задержки потока) | `GET /monitor/report` (`quality.by_version.<m>.<v>.n`, `mae`, `since_last_advance.invalid_events`, `closed_until`, `stream_health`), `GET /model` (`last_evaluation`, `previous_version`) | `hold` при `n < min_matured` или `mae <= quality_threshold` или грязных входах; `retrain` при `mae > quality_threshold`, чистых входах и отсутствии `previous_version`/`last_evaluation`; `rollback` при деградации после `admit` и исправной `previous_version` | `GET /monitor/alerts` (`status: "acknowledged"`), `GET /model` (`model_version`, `last_evaluation`), повторный `GET /monitor/report` (`n`, `mae`) |
| `input_quality` | При успешном `POST /admin/time`: `since_last_advance.received >= 20` и `invalid_events / received >= 0.05` (`warning`) | Часть событий окна не прошла схему и не вошла в спрос, признаки и метки | Не доказывает ошибку модели; занижает метки затронутых недель | Данные (поломка источника — главная), модель (не оцениваема до чистки), сервис (проверить `stream_health`) | `GET /stream/rejections?kind=event&reason=invalid_event`, `GET /monitor/report` (`since_last_advance`, `conflicts`, `closed_until`, `now`, `labels.immature`) | `hold` (`POST /monitor/alerts/{id}/ack` без переключения версии) и эскалация источника данных | `GET /monitor/report`: `since_last_advance.invalid_events` около нуля, `closed_until` догоняет `now`, `labels.immature` переходит в `matured` |
| `event_conflict` | Рост курсора `conflicts + requests_conflict` относительно последнего алерта (`warning`) | Источник прислал записи, противоречащие принятым; они отклонены | Не доказывает изменение реального спроса или ошибку модели | Данные (дубликаты/конфликты `event_id` или `daily_pair` — главная), модель и сервис (исключаются проверкой) | `GET /stream/rejections?reason=conflict` (`detail`: `event_id` или `daily_pair`), `GET /monitor/report` (`conflicts`, `closed_until`, `now`) | `hold` (`POST /monitor/alerts/{id}/ack` без переключения версии) и эскалация источника по подтипу `detail` | `GET /monitor/report` и `GET /stream/status`: `conflicts` не растёт, `closed_until` догоняет `now` |
| `stream_lag` | `stream_health.oldest_pending_idle_seconds >= 120` (`warning`) | Запись в одном из потоков ждёт обработки не менее 120 с | Не доказывает плохую модель; во время паузы или блокировки компонента алерт корректен | Сервис (застрял обработчик событий или компонент модели — главная), данные (задержка закрытия как следствие), модель (не причина) | `GET /monitor/report` (`stream_health.events_pending`, `requests_pending`, `oldest_pending_idle_seconds`, `closed_until`, `now`), `GET /model` (`failure_streak`), `GET /admin/pause`, `GET /model/components` | Операционное восстановление обработчика (`handler_services`) при росте `events_pending` или компонента модели (`GET /model/components`) при росте `requests_pending`; при доступной `previous_version` допустим `rollback` | `GET /stream/status` (`events_pending == 0`, `requests_pending == 0`, рост `last_event_id`), `GET /monitor/report` (`oldest_pending_idle_seconds < 120`), `GET /forecasts/{request_id}` (`status: "ok"`), затем `ack` |
| `quality` | `quality.by_version.<m>.<v>.n >= min_matured` и `mae > quality_threshold` (`status: "degraded"`, `warning`) | Накопленная ошибка сохранённых прогнозов по зрелым меткам превысила порог | Не доказывает причину (данные, сервис или модель) и пользу переобучения | Данные (грязные входы/неполные метки), сервис (лаги потока), модель (деградация на новом режиме или плохой релиз) | `GET /monitor/report` (`since_last_advance.invalid_events`, `received`, `conflicts`, `closed_until`, `now`, `labels.immature`, `stream_health`, `quality.by_version`), `GET /model` (`model_version`, `previous_version`, `last_evaluation`, `failure_streak`) | `hold` при `n < min_matured` или грязных входах; восстановление при `stream_lag`; при чистых входах `retrain` (нет оценки и прежней версии) или `rollback` (после `admit` при хорошей доступной `previous_version`) или `hold` + эскалация после `reject` | `GET /model` (`model_version`, `last_evaluation`, `last_rollback`), `GET /monitor/report` (`mae` после новых зрелых меток) |

## `drift`

- **Сигнал:** `GET /monitor/report` показывает `drift.status == "drift"`, то есть `drift.reference.frozen == true`, `drift.statistic >= 0.20`, оба `drift.reference.n >= 200` и `drift.current.n >= 200`, все недели текущего окна закрыты; в `GET /monitor/alerts` открыт алерт `drift` (`severity: "critical"`). Значения `not_assessed` и `insufficient_data` в `quality.by_version` означают нехватку зрелых меток для вывода о качестве.
- **Что доказывает и чего не доказывает:** Сигнал доказывает только расхождение долей фактического недельного спроса по срезам за закрытые недели относительно замороженного эталона. Сигнал не доказывает падение качества модели, вину модели или пользу переобучения.
- **Диагноз (данные / модель / сервис):**
  - *данные*: реальный сдвиг режима спроса либо искажённые/неполные входы (`invalid_events`, `conflicts`, отстающий `closed_until`);
  - *модель*: действующая версия могла перестать справляться с новым режимом — гипотеза проверяется исключительно по `mae` при `n >= min_matured`;
  - *сервис*: застрявшая очередь в `stream_health` может маскировать состояние закрытия — проверяется до модельных действий.
- **Первая проверка:**
  1. Проверить данные и сервис в `GET /monitor/report`: `input_quality.since_last_advance.invalid_events` (доля `< 5%`), `input_quality.conflicts`, `closed_until` против `now`, `stream_health.events_pending == 0` и `stream_health.requests_pending == 0`.
  2. Проверить зрелость и качество действующей версии в `GET /monitor/report`: `quality.by_version.<model_name>.<model_version>.n` против `policy.min_matured`, `mae` против `policy.quality_threshold` и `status`.
  3. При доказанном падении качества и чистых входах проверить `GET /model`: `last_evaluation` (`decision`, `evaluation_id`), `previous_version`, `previous_model_name`, а также `quality.by_version` прежней версии.
- **Действие:**
  - Если открыт `stream_lag` или есть проблемы входов (`invalid_events >= 5%`, растущие `conflicts`, отстающий `closed_until`) — действовать по приоритету: сначала раздел `stream_lag` / `input_quality` / `event_conflict`, версию не переключать (`hold`).
  - Если входы чисты, но зрелых меток недостаточно (`n < min_matured`, `status: "not_assessed"` или `"insufficient_data"`) либо `mae <= quality_threshold` — выполнить **hold**: `POST /monitor/alerts/{id}/ack` без переключения версии и продолжить контроль повторным `GET /monitor/report`.
  - Если входы и сервис чисты, `n >= min_matured` и `mae > quality_threshold`:
    - если `last_evaluation == null` и `previous_version == null` — выполнить **retrain** (`POST /admin/retrain`); при `admit` активировать кандидата через `POST /admin/activate` с `evaluation_id`, при `reject` — `hold` и эскалация владельцу модели;
    - если действующая версия недавно допущена (`last_evaluation.decision == "admit"`), `previous_version != null`, её `mae <= quality_threshold` и компонент доступен по `GET /model/components` — выполнить **rollback** (`POST /admin/rollback` с `reason` и `rollback_id`);
    - если свежая оценка кандидата уже завершилась `reject` — `hold` и эскалация владельцу модели.
- **Наблюдаемый результат:**
  - Для `hold`: в `GET /monitor/alerts` алерт `drift` имеет `status: "acknowledged"` и `acked_at`, в `GET /model` `model_version` не изменилась. **Выход из hold:** при повторном `GET /monitor/report`, когда `quality.by_version.<model_name>.<model_version>.n >= min_matured`, принять решение по `mae` (`> quality_threshold` при чистых входах ведёт в ветку модели, `<= quality_threshold` оставляет действующую версию). Повторное открытие нового алерта `drift` после `ack` при истинном условии ожидаемо.
  - Для `retrain`: ответ `POST /admin/retrain` содержит `run_id`, `candidate_version`, `decision` и `evaluation_id`; в MLflow виден run эксперимента `hw6`; после `POST /admin/activate` в `GET /model` обновляется `model_version`, а далее контролируется `mae` новой версии в `GET /monitor/report`.
  - Для `rollback`: в `GET /model` `model_version` переходит на прежнюю, заполнено `last_rollback` (`kind: "manual"`), далее `mae` контролируется в `GET /monitor/report`.

## `input_quality`

- **Сигнал:** При закрытии окна успешным `POST /admin/time` доля `input_quality.since_last_advance.invalid_events / since_last_advance.received >= 0.05` при `since_last_advance.received >= 20`; в `GET /monitor/alerts` открыт алерт `input_quality` (`severity: "warning"`).
- **Что доказывает и чего не доказывает:** Сигнал доказывает, что значимая часть суточных событий окна не прошла схему и не попала в агрегированный спрос (ни в признаки, ни в фактические метки затронутых дней). Сигнал не доказывает ошибку модели или необходимость переобучения/отката; метки недель с пропусками занижены до получения исправленных событий.
- **Диагноз (данные / модель / сервис):**
  - *данные*: основная гипотеза — источник шлёт события с неверной схемой, неизвестным `zone_id` или отрицательным `trip_count`;
  - *модель*: не является первопричиной и не может достоверно оцениваться, пока метки и признаки неполны;
  - *сервис*: проверяется дополнительно по `stream_health`, чтобы убедиться, что обработчик не остановился.
- **Первая проверка:**
  1. `GET /stream/rejections?kind=event&reason=invalid_event&limit=100` — выявить затронутые `event_id`, зоны, даты и причины отказов.
  2. `GET /monitor/report` — проверить `input_quality.since_last_advance.received`, `invalid_events`, `conflicts`, `closed_until` против `now`, `labels.immature` и `stream_health`; если параллельно открыт `quality`, зафиксировать `n` и `mae` действующей версии без переключения.
- **Действие:**
  - Выполнить **hold**: подтвердить алерт `POST /monitor/alerts/{id}/ack`, не запускать `retrain` и не делать `rollback`.
  - Эскалировать владельцу источника данных с примерами `id` записей из `GET /stream/rejections` (исправленные события можно переотправить с тем же `event_id` до закрытия дня `closed_until`).
- **Наблюдаемый результат:** В `GET /monitor/alerts` алерт в статусе `acknowledged`, версия в `GET /model` прежняя. **Выход из hold:** в повторном `GET /monitor/report` `since_last_advance.invalid_events` падает около нуля (`< 5%`), `closed_until` догоняет `now`, `labels.immature` переходит в `matured`; если после очистки входов `mae > quality_threshold` при `n >= min_matured`, перейти в ветку модели (раздел `quality`). В новом окне при повторном нарушении порога откроется новый алерт — это ожидаемо.

## `event_conflict`

- **Сигнал:** Суммарный курсор `conflicts + requests_conflict` вырос относительно значения, сохранённого у предыдущего алерта `event_conflict`; в `GET /monitor/alerts` открыт алерт `event_conflict` (`severity: "warning"`).
- **Что доказывает и чего не доказывает:** Сигнал доказывает, что источник прислал записи, противоречащие ранее принятым (`event_id` с другим содержимым или новую запись на уже зафиксированную пару `(zone_id, date)` с другим `trip_count`, либо конфликт `request_id`), и эти противоречащие записи отклонены без изменения состояния. Сигнал не доказывает изменение реального спроса или деградацию модели.
- **Диагноз (данные / модель / сервис):**
  - *данные*: основная гипотеза — нарушение контракта идемпотентности со стороны поставщика событий или заданий;
  - *модель*: исключается как причина конфликта записей;
  - *сервис*: проверяется через `GET /stream/status` (`events_pending`, `requests_pending`, `closed_until` против `now`), чтобы исключить сопутствующий затор.
- **Первая проверка:**
  1. `GET /stream/rejections?reason=conflict&limit=100` — прочитать поле `detail`: `event_id` (известный ID с другим содержимым), `daily_pair` (новый ID с той же парой `(zone_id, date)` и другим `trip_count`) или `request_id` (конфликт задания).
  2. `GET /monitor/report` и `GET /stream/status` — проверить значения `conflicts`, `requests_conflict`, `closed_until` против `now`.
- **Действие:**
  - Выполнить **hold**: подтвердить алерт `POST /monitor/alerts/{id}/ack`, версию модели не переключать (`retrain` и `rollback` не выполнять).
  - Эскалировать поставщику данных по подтипу из `detail`: для `event_id` подать новое содержимое под новым `event_id`; для `daily_pair` зафиксировать, что изменение уже принятой суточной суммы в текущем прогоне запрещено, и починить генерацию суточных агрегатов на стороне источника.
- **Наблюдаемый результат:** В `GET /monitor/alerts` алерт в статусе `acknowledged`, модель в `GET /model` не менялась. **Выход из hold:** в повторных `GET /monitor/report` и `GET /stream/status` курсор `conflicts` и `requests_conflict` перестаёт расти, а `closed_until` догоняет `now`. Если после `ack` курсор снова вырастет, откроется один новый алерт — это ожидаемо.

## `stream_lag`

- **Сигнал:** В `GET /monitor/report` значение `stream_health.oldest_pending_idle_seconds >= 120` (максимум по обоим потокам); в `GET /monitor/alerts` открыт алерт `stream_lag` (`severity: "warning"`). Во время паузы (`POST /admin/pause`) или блокировки компонента модели срабатывание алерта ожидаемо и ложным не считается.
- **Что доказывает и чего не доказывает:** Сигнал доказывает, что минимум одна запись в `hw6:events` или `hw6:requests` не доведена до терминального исхода более 120 секунд. Сигнал не доказывает падение качества модели или необходимость переобучения.
- **Диагноз (данные / модель / сервис):**
  - *сервис*: основная гипотеза — либо остановился/завис обработчик событий (`stream-worker` из `manifest.handler_services`), либо недоступен/заблокирован компонент активной версии модели (`GET /model/components`), либо активна точка остановки (`GET /admin/pause`);
  - *данные*: задержка закрытия (`closed_until` отстаёт от `now`) является следствием затора обработчика, а не дефектом схемы;
  - *модель*: сама математика модели не причина затора (`retrain` не решает `stream_lag`), хотя недоступность процесса конкретной версии модели блокирует завершение заданий.
- **Первая проверка:**
  1. `GET /monitor/report` и `GET /stream/status` — сравнить `stream_health.events_pending` и `stream_health.requests_pending`, проверить `oldest_pending_idle_seconds`, `last_event_id`, `last_request_id` и отставание `closed_until` от `now`.
  2. `GET /admin/pause` — проверить `armed` и `paused_at` (не осталась ли активная пауза; если да — снять через `POST /admin/resume`).
  3. `GET /model` — проверить `failure_streak`, `previous_version`, `last_rollback`: растущий `failure_streak` указывает на отказы вызова (что ведёт к автоматическому откату), а `failure_streak == 0` при `requests_pending > 0` — на зависание/ожидание ответа компонента.
  4. `GET /model/components` — получить точный адрес `host:port` компонента активной (и прежней) версии и проверить логи контейнера.
- **Действие:**
  - Если растёт `events_pending` (при `requests_pending == 0` или одновременно с ним) — **восстановить обработчик событий** (`stream-worker`, сервис из `manifest.handler_services`, перезапуск на тех же томах вне API, чтобы он забрал `XPENDING` и возобновил чтение `hw6:events`). `retrain` и `rollback` не применять.
  - Если `events_pending == 0`, а `requests_pending > 0` — **восстановить компонент модели** по адресу из `GET /model/components` (проверить статус, сетевую доступность и перезапустить процесс/контейнер компонента на тех же томах, вне API).
  - Если восстановление компонента текущей версии затягивается, при этом в `GET /model` поле `previous_version != null` и компонент прежней версии доступен по `GET /model/components` — допустим ручной **rollback** (`POST /admin/rollback` с `reason` и `rollback_id`), чтобы новые задания обслуживала прежняя версия (уже зафиксированные задания завершатся после восстановления прежней цели). `retrain` не запускать.
  - Подтверждение `POST /monitor/alerts/{id}/ack` выполнять после подтверждения восстановления потока (hold здесь не является целевым действием).
- **Наблюдаемый результат:** В `GET /stream/status` `events_pending -> 0`, `requests_pending -> 0`, `last_event_id` и `last_request_id` растут; в `GET /monitor/report` `oldest_pending_idle_seconds < 120`, после продвижения времени `closed_until` догоняет `now`; в `GET /forecasts/{request_id}` зависшие задания переходят из `pending` в `ok` с сохранённым выбором; затем `POST /monitor/alerts/{id}/ack` переводит `stream_lag` в `acknowledged`.

## `quality`

- **Сигнал:** В `GET /monitor/report` у действующей версии `quality.by_version.<model_name>.<model_version>.n >= policy.min_matured` и `mae > policy.quality_threshold` (`status: "degraded"`); в `GET /monitor/alerts` открыт алерт `quality` (`severity: "warning"`).
- **Что доказывает и чего не доказывает:** Сигнал доказывает, что накопленная средняя абсолютная ошибка сохранённых прогнозов действующей версии на зрелых метках превысила порог. Сигнал не доказывает причину (дефект данных, сбой сервиса или деградация модели) и не гарантирует, что переобучение даст кандидата лучше действующей версии по `delta`.
- **Диагноз (данные / модель / сервис):**
  - *данные*: невалидные события (`invalid_events >= 5%`), конфликты (`conflicts`) или отстающее закрытие (`closed_until < now`, много `labels.immature`) искажают признаки и метки;
  - *сервис*: заторы в `stream_health` или сбои компонента (`failure_streak`);
  - *модель*: истинное падение качества действующей версии на новом режиме спроса либо неудачный недавний выпуск (прошёл validation, но деградировал в онлайне).
- **Первая проверка:**
  1. Сначала исключить данные и сервис по `GET /monitor/report`: проверить `input_quality.since_last_advance.invalid_events`, `since_last_advance.received`, `conflicts`, `closed_until` против `now`, `labels.immature`, `stream_health.events_pending`, `requests_pending`.
  2. Проверить достаточность выборки: `quality.by_version.<model_name>.<model_version>.n` против `policy.min_matured` и `mae` против `policy.quality_threshold`.
  3. Затем проверить `GET /model`: `model_version`, `previous_version`, `previous_model_name`, `last_evaluation` (`decision`, `mae_candidate`, `mae_active`, `delta`), `failure_streak`, а также `quality.by_version` для прежней версии (`n`, `mae`) и доступность её адреса в `GET /model/components`.
- **Действие:**
  - Если `n < min_matured` или `status` равен `not_assessed` / `insufficient_data` — **hold** (`POST /monitor/alerts/{id}/ack`), ждать накопления зрелых меток.
  - Если открыт `stream_lag` или входы грязные (`invalid_events >= 5%`, растут `conflicts`, `closed_until` отстаёт от `now`) — **hold** (или восстановление сервиса по разделу `stream_lag`) и эскалация источника данных; `retrain` и `rollback` не выполнять.
  - Если сервис и входы чисты (`invalid_events` около нуля, `conflicts` не растёт, `closed_until == now`, `pending == 0`) и `n >= min_matured`, `mae > quality_threshold`:
    - если действующая версия была выпущена после `last_evaluation.decision == "admit"`, `previous_version != null`, у прежней версии `mae <= quality_threshold` и её компонент доступен в `GET /model/components` — выполнить **rollback** (`POST /admin/rollback` с `reason` и `rollback_id`);
    - если `last_evaluation == null` и подходящей `previous_version` нет — выполнить **retrain** (`POST /admin/retrain`); при `admit` активировать новую версию через `POST /admin/activate` с `evaluation_id`, при `reject` — `hold` и эскалация владельцу модели без повторного цикла на тех же данных;
    - если свежая попытка уже завершилась `last_evaluation.decision == "reject"` и `previous_version == null` — выполнить **hold** и эскалировать владельцу модели.
- **Наблюдаемый результат:**
  - Для `hold` при грязных входах: в `GET /monitor/alerts` алерты переведены в `acknowledged`, `model_version` в `GET /model` прежняя. **Выход из hold:** после исправления данных в повторном `GET /monitor/report` `since_last_advance.invalid_events` около нуля, `conflicts` не растёт, `closed_until` догоняет `now`, `labels.immature` переходит в `matured`; если при этом `mae` всё ещё `> quality_threshold` при `n >= min_matured`, перейти в ветку модели (`retrain` или `rollback`).
  - Для `rollback`: ответ `POST /admin/rollback` и `GET /model` показывают `model_version == previous_version`, `last_rollback.kind == "manual"` и `reason`; новые задания обслуживаются прежней версией, далее `mae` подтверждается по зрелым меткам в `GET /monitor/report`.
  - Для `retrain`: ответ `POST /admin/retrain` и `GET /model` (`last_evaluation`), run в MLflow; после `admit` и `POST /admin/activate` в `GET /model` новая `model_version`, далее `mae` новой версии в `GET /monitor/report`. Повторное открытие алерта `quality` после `ack` при истинном условии ожидаемо.

## Адреса для операционного восстановления

- **Обработчик потоков (`manifest.json` -> `handler_services`):** сервис `stream-worker`. Для диагностики и восстановления использовать статус и логи контейнера и перезапуск на тех же томах (`docker compose logs stream-worker`, `docker compose restart stream-worker` без `-v`), после чего проверить возврат `XPENDING` и рост `last_event_id` в `GET /stream/status`.
- **Компоненты версий моделей:** актуальные сетевые адреса `host:port` каждой версии публикуются в `GET /model/components` (хост `model-host`, выделенный порт на версию). Перед `POST /admin/rollback` необходимо проверить наличие и работоспособность компонента `previous_version`; при недоступности — восстановить сервис `model-host` (перезапуск на тех же томах без `-v`) и снять сетевую блокировку.
