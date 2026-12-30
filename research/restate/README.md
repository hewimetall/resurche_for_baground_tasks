# Restate self-hosted stand

Проверка семантики self-hosted Restate. Cloud в этот стенд не входит.

Нужны `restate-server` 1.8.2 и `restate` CLI той же версии, Python 3.12, пакеты `restate-sdk==1.6.0`, `hypercorn` и `uvicorn`.

```bash
export RESTATE_BASE_DIR=/tmp/restate-data
restate-server --log-format compact
# другой терминал, HTTP/2
PYTHONPATH=. python -m research.restate.run
# HTTP/1.1
RESTATE_SERVE=h11 PYTHONPATH=. python -m research.restate.run
```

Сервис слушает `127.0.0.1:9080`. Ingress Restate — `8080`, Admin API — `9070`, метрики — `5122`.
`RESTATE_SERVE=h2` поднимает Hypercorn и регистрирует deployment без `--use-http1.1`.
`RESTATE_SERVE=h11` поднимает Uvicorn и регистрирует с `--use-http1.1`.
Отложенный send стенд делает сырым HTTP с `delay=2s`: Python SDK 1.6.0 шлёт миллисекунды, сервер 1.8.2 отвечает 400.
Артефакты: `results/restate/h2/` и `results/restate/h11/`. Первый прогон HTTP/2 лежит прямо в `results/restate/`.
