# Self-hosted Restate: HTTP/2 и HTTP/1.1

Прогон 2026-12-30 на одном `restate-server` 1.8.2 и Python SDK 1.6.0. Cloud в этот разбор не входит.

Две стратегии сервиса:

| | HTTP/2 | HTTP/1.1 |
| --- | --- | --- |
| Сервер приложения | Hypercorn 0.18.0 | Uvicorn 0.34.0 |
| Регистрация | `restate deployments register http://127.0.0.1:9080` | то же плюс `--use-http1.1` |
| Что записал CLI | Transport HTTP/2.0, Protocol style Bidirectional Stream | Transport HTTP/1.1, Protocol style Request/Response |

Перед каждым протоколом сервер поднимался с пустым `RESTATE_BASE_DIR`. Стенд: `research/restate/`. Артефакты: `results/restate/h2/`, `results/restate/h11/`. Первый прогон HTTP/2, ещё без пары h11, лежит в `results/restate/*.json`.

Классы утверждений: **измерено**, **документация**, **не проверено**.

## Что совпало на обоих протоколах

| Сценарий | HTTP/2 | HTTP/1.1 | Файл |
| --- | --- | --- | --- |
| Async ping | `pong:a`, 147.8 мс | `pong:a`, 179.6 мс | `smoke.json` |
| Один `Idempotency-Key` дважды | одна запись handler | одна запись handler | `idempotency.json` |
| Два вызова без ключа | две записи | две записи | `idempotency.json` |
| Падение первой попытки | вторая вернула `ok:2` | то же | `retry.json` |
| Всегда падает, 4 попытки, `kill` | 4 попытки, HTTP 500 | то же | `exhausted.json` |
| `TerminalError` | 1 попытка, HTTP 400 | то же | `terminal.json` |
| `time.sleep(4)` внутри `ctx.run` | одна пара start/end | то же | `block.json` |
| HTTP `delay=2s` | запись через 2.696 с | запись через 2.190 с | `delay.json` |
| Python SDK `send_delay=2s` | HTTP 400, delay без единицы | тот же HTTP 400 | `sdk-delay.json` |
| Два exclusive `add` на один ключ | 1 затем 2, без пересечения | 1 затем 2, без пересечения | `vo.json` |
| SIGKILL после `ctx.run`, во время `ctx.sleep(8)` | `ctx.run` один раз, код после него дважды | то же | `journaled-kill.json` |
| SIGKILL, side effect вне `ctx.run` | side effect дважды | то же | `raw-kill.json` |
| `ctx.run` 8 с при inactivity 3 с и abort 3 с | 4 полных исполнения, `completed` / `failure` | то же | `short-timeout.json` |
| 80 параллельных ping | 53.33/с, p50 808.7 мс | 55.36/с, p50 776.4 мс | `burst.json` |

Таймаут не оборвал `time.sleep` ни на HTTP/2, ни на HTTP/1.1. Каждый attempt дошёл до конца 8-секундного блока, затем Restate запустил тот же `ctx.run` снова. После четырёх попыток invocation завершился ошибкой.

## Где протоколы разошлись

**Cancel.** На HTTP/2 в логе `hold` одна строка `start`, через 0.04 с status `completed` / `failure`. На HTTP/1.1 тот же cancel тоже завершил invocation за 0.04 с, но `start` записался дважды с интервалом 68 мс. Request/Response перед отменой ещё раз вошёл в handler.

**Восстановление после SIGKILL во время sleep.** На HTTP/2 вторая строка `after` появилась через 0.443 с после первой, затем sleep шёл ещё 7.560 с до `done`. На HTTP/1.1 вторая строка `after` и `done` появились вместе через 8.005 с после первой `after`. Тот же рисунок у raw kill: второй side effect на HTTP/2 через 0.212 с после первого, на HTTP/1.1 через 8.005 с, и сразу `done`.

Итог по kill: journal `ctx.run` на обоих протоколах не повторился. Момент повторного входа в handler после смерти процесса разный: HTTP/2 поднимает attempt сразу, HTTP/1.1 ждёт уже запущенный sleep.

## Что это значит для self-hosted

Обе стратегии на этом стенде исполняют handler, держат idempotency key, сериализуют Virtual Object и переживают kill без повторного завершённого `ctx.run`. Для Uvicorn нужен `--use-http1.1`: иначе discovery идёт HTTP/2. Разница, которую стоит закладывать в эксплуатацию: на HTTP/1.1 cancel повторно входит в handler, а после kill процесса invocation с уже начатым sleep ждёт конца этого sleep.

Не проверено: кластер из нескольких нод, TLS, 30-минутный handler, SIGTERM, Kafka.
