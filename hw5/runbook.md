# Runbook HW5

## Алерты

| Алерт | Уровень | Условие срабатывания |
|---|---|---|
| `drift` | `critical` | Замороженный эталон (`closed_until >= reference_until`), `n >= 200` в обоих периодах, `half_l1 >= 0.20` по `order_count_90d`. |
| `input_quality` | `warning` | В закрываемом окне между продвижениями времени `received >= 20` и доля `invalid_events >= 5%`. |
| `event_conflict` | `warning` | Рост суммарного числа конфликтов `conflicts + requests_conflict` относительно курсора последнего алерта. |
| `stream_lag` | `warning` | Максимальное время простоя неподтверждённой записи `oldest_pending_idle_seconds >= 120` по `hw5:events` или `hw5:requests`. |

## Реакция

1. **`drift`**:
   - Проверить `GET /monitor/report`: сравнить `drift.reference.bins` и `drift.current.bins`, проверить раздел `quality` и наличие зрелых меток (`labels.matured`).
   - Не делать вывод о падении качества модели до созревания меток (`not_assessed`).
   - Подтвердить алерт через `POST /monitor/alerts/{id}/ack` после фиксации разбора.
2. **`input_quality`**:
   - Проверить `GET /stream/rejections?limit=50` и прочитать проблемные записи из Redis (`XRANGE hw5:events <id> <id>`).
   - Убедиться, что продюсер отправляет валидную схему `hw5-stream-v1`, и подтвердить алерт.
3. **`event_conflict`**:
   - Найти конфликтные записи в `GET /stream/rejections`, сверить `event_id`/`request_id` с уже принятыми записями.
   - Уведомить поставщика данных: для нового содержимого требуется новый `event_id`/`request_id`. Подтвердить алерт.
4. **`stream_lag`**:
   - Проверить `XPENDING hw5:events hw5-workers` и `XPENDING hw5:requests hw5-workers`, состояние `stream-worker` (`GET /admin/pause`, `GET /stream/status`) и доступность `model-service`.
   - Если `stream-worker` на паузе — выполнить `POST /admin/resume`; если недоступен `model-service` — восстановить сервис модели и дождаться дренирования pending. Подтвердить алерт.

## Эскалация

- При повторяющемся `drift` вместе с деградацией метрик на зрелых метках (`log_loss`, `roc_auc`) — эскалация в команду ML для переобучения и выпуска новой версии модели.
- При росте `input_quality` или `event_conflict` более двух окон подряд — эскалация в команду Data Engineering / владельцу источника транзакций.
- При `stream_lag`, не снижающемся после восстановления `model-service` или перезапуска `stream-worker` в течение 15 минут — эскалация дежурному SRE/платформенной команде.
