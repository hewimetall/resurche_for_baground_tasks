# Restate Cloud: что есть и что измерено

Разбор [Restate Cloud](https://restate.dev/cloud) на 2026-12-30. Аккаунт Cloud в этом прогоне не открывался: тарифы, регионы, туннель и SLA Cloud сняты со страниц Restate. Семантика runtime проверена на локальном `restate-server` 1.8.2 и Python SDK 1.6.0. Документация прямо говорит, что выбор Cloud, BYOC или self-host не меняет код handler.

Классы утверждений: **измерено**, **страница**, **документация**, **не проверено**.

Стенд: `research/restate/`. Артефакты: `results/restate/`.

## Что такое продукт

Restate Cloud — управляемый multi-tenant Restate. Сам runtime Restate не ставит: в Cloud работает кластер Restate, а код handler остаётся у вас — Kubernetes, контейнер, Lambda, Cloud Run, Vercel, Cloudflare. Cloud вызывает этот код сам, push, а не poll.

Рядом два других способа запуска того же runtime:

| | Restate Cloud | Restate BYOC | Self-hosted |
| --- | --- | --- | --- |
| Кто оперирует | Restate | Restate | вы |
| Где крутится runtime | регионы Restate, сейчас в URL фигурируют `us` и `eu` | ваш AWS/GCP аккаунт и VPC; Azure в preview | любая машина, где есть бинарь или контейнер |
| Данные приложения | у Restate, плюс опциональное client-side encryption | не покидают ваш VPC | у вас |
| Вход | self-serve, free tier без карты | по запросу | сами |

Источник сравнения: [Choose how to run Restate](https://docs.restate.dev/hosting/overview). Регионы ingress: [Restate Cloud](https://docs.restate.dev/cloud/getting-started).

Страница Cloud отдельно обещает RBAC, SSO, туннель без публичного endpoint сервиса, OTEL export и native auth для Lambda и Cloud Run.

## Тарифы

Цифры ниже сняты 2026-12-30 из скрипта страницы [restate.dev/pricing](https://restate.dev/pricing), файл `results/restate/pricing-2026-12-30.json`. Текстовый съём страницы таблицу не отдаёт: она рисуется на клиенте. FAQ на той же странице подтверждает free tier 100k actions и отсутствие карты.

Единица счёта — durable action. Вызов функции считается как 2 actions (invocation + completion) плюс промежуточные шаги: `ctx.run`, sleep, RPC/send, promise, awakeable, `get`/`set`. Payload шага, RPC или state добавляет по одному action на каждые начатые 64 KiB. Калькулятор на странице считает `calls × (2 + avg intermediate actions)`.

| План | $/мес | Actions | Сверх пакета | Throughput / burst | VO storage | История | SLA на странице цен |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Free | 0 | 100k | нет | 10 / 100 в сек | 1 GB | 1 день | best effort |
| Starter | 75 | 5M | $25 / млн | 50 / 500 | 5 GB | 3 дня | 99.9% |
| Business | 300 | 20M | $25 / млн | 200 / 1000 | 20 GB | 7 дней | 99.9% |
| Premium | 1000 | 50M | $15 / млн, дальше volume | 500 / 2000 | 50 GB | 30 дней | 99.9%, 99.99% с multi-AZ |
| Enterprise | custom | custom | custom | до 100 000 / сек | custom | custom | 99.99% |

Дополнительно на той же таблице: storage сверх пакета $0.50 / GB / мес; HIPAA BAA +$300 на Business и Premium; multi-AZ +$200 на Business и +$500 на Premium; OTEL export с Business; SAML SSO / SCIM с Premium. Client-side encryption отмечено на всех планах, включая Free.

BYOC на той же странице: platform fee $3000 / мес Production или $5000 Mission Critical за регион, плюс reserved capacity и оценка cloud infra. Это не замер, а калькулятор вендора.

Оговорка по договору: [Terms of Service](https://restate.dev/terms-and-conditions) от 2026-11-05, §2.6, не обещают uptime, response time и service credits, пока это не записано в Order Form. Цифры SLA выше — с маркетинговой таблицы цен, не из договора.

Статус на день разбора: [status.restate.dev](https://status.restate.dev) писал «fully operational»; за окно Oct–Dec 2026 Cloud Environments 99.98%, Cloud UI 100%. Это страница статуса, не наш мониторинг.

## Как Cloud стыкуется с сервисом

1. Поднять handler. Python SDK — ASGI, Hypercorn или Uvicorn. Uvicorn без HTTP/2, тогда deployment регистрируют как HTTP/1.1.
2. Сделать endpoint достижимым для Cloud: публичный URL, Lambda/Cloud Run native auth, или исходящий туннель. Python, Java, Kotlin и Rust в Kubernetes идут через standalone tunnel client оператора. TypeScript и Go умеют in-process tunnel.
3. Вызывать handler через ingress Cloud: `https://<env_id>.env.<region>.restate.cloud:8080`, заголовок `Authorization: Bearer key_...`. Admin API — порт 9070.

Ключи окружения не истекают, роль одна на ключ. Для вызова нужен `Invoke services`, для регистрации deployment — `Manage the environment`. Документация: [API keys](https://docs.restate.dev/cloud/api-keys), [Kubernetes](https://docs.restate.dev/services/deploy/kubernetes).

Проверка подписи запросов — ED25519 request identity. Публичный ключ Cloud кладут в SDK. Client-side journal encryption в документации сервисов сейчас описана для TypeScript; для Python тот же механизм на странице Security не заявлен. В установленном `restate-sdk` 1.6.0 класс `JournalValueCodec` есть, отдельный Cloud-прогон шифрования не делался.

## Лицензии

- Сервер Restate 1.8.2, файл `LICENSE` в архиве релиза: Business Source License 1.1. Production для своих сервисов разрешён. Запрещён Public Restate Platform Service — managed-сервис, через который чужие разработчики регистрируют свои Restate endpoint. Через 4 года после релиза версия переходит на Apache 2.0. Страница цен при этом называет сервер open source под permissive license. Для этого отчёта берётся текст LICENSE.
- Python SDK: документация и репозиторий указывают MIT. PyPI metadata `license` у 1.6.0 пустая.
- Cloud и BYOC регулируются Terms, не BSL сервера.

## Что измерено на локальном сервере

Один процесс `restate-server` 1.8.2, один Hypercorn на `127.0.0.1:9080`, Python 3.12.3. Это не latency Cloud и не multi-tenant лимит плана.

| Сценарий | Результат | Файл |
| --- | --- | --- |
| Async ping | `pong:a`, 135.5 мс на первый вызов | `smoke.json` |
| Idempotency-Key `k1` дважды | handler записал строку один раз, оба ответа `same` | `idempotency.json` |
| Два вызова без ключа | две записи | `idempotency.json` |
| Падение первой попытки | вторая попытка вернула `ok:2`, 84.5 мс | `retry.json` |
| Всегда падает, `max_attempts=4`, `kill` | 4 попытки, клиент получил HTTP 500 | `exhausted.json` |
| `TerminalError` | 1 попытка, HTTP 400 | `terminal.json` |
| `time.sleep(4)` внутри `ctx.run`, таймауты 2 мин | одна пара start/end, 4028.8 мс | `block.json` |
| Delayed send `delay=2s` по HTTP | одна запись через 2.827 с | `delay.json` |
| Тот же delay через Python SDK 1.6.0 | HTTP 400: delay должен быть ISO8601 / friendly duration, SDK отправил миллисекунды `2000` | `sdk-delay.json` |
| Два exclusive `add` на ключ `acct` | результаты 1 и 2, интервалы не пересеклись, 850.3 мс | `vo.json` |
| Cancel sleep на 20 с | Admin API 202, через 0.04 с status `completed` / `failure`, в логе только `start` | `cancel.json` |
| 80 параллельных ping | 1.507 с, 53.07 вызов/с, p50 817.3 мс, p95 1353.3 мс | `burst.json` |
| SIGKILL процесса во время `ctx.sleep(8)` после `ctx.run` | `ctx.run` исполнился один раз; код после него исполнился снова на replay; sleep дошёл до `done` через 8.012 с после kill | `journaled-kill.json` |
| SIGKILL, side effect до sleep вне `ctx.run` | side effect записался дважды | `raw-kill.json` |
| `ctx.run` с `time.sleep(8)`, inactivity 3 с, abort 3 с, 4 попытки | 4 полных 8-секундных исполнения, invocation `completed` / `failure`. Таймаут не оборвал `time.sleep` | `short-timeout.json` |
| Prometheus `:5122/metrics` | 327 имён метрик, есть `restate_ingress*` | `metrics.json` |
| SQL `sys_service` | `Bench`, `ShortTimeout`, `Counter` | `sql.json` |

Повтор после kill процесса сервиса — это повтор invocation на новом процессе, не отдельный счётчик deliveries очереди. Пока процесс жив и `ctx.run` короче inactivity timeout, повторной доставки нет.

## Сверка с требованиями стенда

Требования M1–M14 и S1–S5 писались под Redis-очередь async Python сервиса. Restate закрывает другой слой: durable execution, а не брокер Redis.

| ID | Restate | Основание |
| --- | --- | --- |
| M1 async handler | да, Python handler — `async def` | измерено |
| M2 брокер Redis | нет. Состояние, журнал и таймеры живут в самом Restate | документация и локальный сервер без Redis |
| M3 retries, backoff, delay | retries и backoff есть; delay есть по HTTP. Python SDK 1.6.0 на сервере 1.8.2 delay сломан | измерено |
| M4 дедуп на send | Idempotency-Key. Повтор в окне retention возвращает тот же результат и не исполняет handler снова. Умолчание retention 24 ч, ключ не снимается в момент ack | измерено для повтора; срок — документация |
| M5 хук окончательного провала | отдельного `on_dead` нет. Исчерпание попыток по умолчанию ставит invocation на pause; в стенде стояло `kill`. Poison как счётчик смертей процесса очередь не ведёт: падение процесса — retry того же invocation | документация + exhausted/kill |
| M6 start/stop, middleware, traceparent | replay-aware logger есть. Готовый OTEL hook в документации описан для TypeScript и Java. Сервер прокидывает W3C TraceContext. Отдельной страницы Python tracing в индексе нет | документация |
| M7 гибель процесса | invocation продолжается на новом процессе. Завершённый `ctx.run` не повторяется. Код вне `ctx.run` повторяется | измерено |
| M8 задача до 30 мин не передоставляется | только если inactivity и abort timeout длиннее самого долгого `ctx.run`. Иначе тот же `ctx.run` исполняется снова | измерено на 8 с и таймаутах 3+3 с |
| M9 SIGTERM | не измерялось. Cloud не заменяет graceful drain вашего процесса | не проверено |
| M10 супервизор и RSS | нет. Процесс handler — ваш | документация |
| M11 имя воркера | нет реестра «жив ли воркер X» в смысле очереди | документация |
| M12 интроспекция | UI, CLI, SQL по invocation, journal, state | SQL измерено |
| M13 in-memory drain | нет. Test harness поднимает настоящий Restate в Docker; Docker на этой машине не было | документация |
| M14 Prometheus и TCP | self-host отдаёт Prometheus на 5122. Cloud OTEL export — с Business. Отдельной TCP-пробы очереди нет | метрики измерены локально |
| S1 отмена | cancel через Admin API остановил sleep | измерено |
| S2 свой cron | встроенного cron нет, собирается из Virtual Object и delayed send | документация |
| S3 group/chain/chord | chain и parallel calls есть как durable RPC; семантика Celery chord другая | документация |
| S4 concurrency по ключу | exclusive handler Virtual Object сериализует ключ. Flow control даёт лимит concurrency по scope; rate limit в текущей документации ещё planned | VO измерено |
| S5 результат | результат invocation хранится на время retention | документация |

## Что для текущего сервиса следует из этого

Сервис в `docs/requirements.md` требует Redis как брокер, свой Deployment воркера, RSS-супервизор и дедуп, который снимается на ack. Restate Cloud этот набор не закрывает: Redis из контура уходит, код handler надо переписать на SDK, а долгий блокирующий шаг обязан укладываться в inactivity timeout либо быть разбит на `ctx.run`.

Имеет смысл смотреть Restate Cloud там, где нужна durable цепочка шагов, переживание рестарта без повторного завершённого шага, ключ идемпотентности и отмена. Для текущей Redis-очереди это другой продукт, не замена simple-q один в один.

Не проверено в этом заходе: живой Cloud environment, туннель, multi-AZ, client-side encryption, Kafka ingress, 30-минутный handler, SIGTERM пода, поведение free-tier лимита 10 actions/s.
