# Restate local stand

Локальная проверка семантики Restate. Это не Restate Cloud: аккаунт Cloud в этом прогоне не открывался.

Нужны `restate-server` 1.8.2 и `restate` CLI той же версии, Python 3.12, пакеты `restate-sdk==1.6.0` и `hypercorn`.

```bash
export RESTATE_BASE_DIR=/tmp/restate-data
restate-server --log-format compact
# другой терминал
PYTHONPATH=. python -m research.restate.run
```

Сервис слушает `127.0.0.1:9080`. Ingress Restate — `8080`, Admin API — `9070`, метрики — `5122`.
Отложенный send стенд делает сырым HTTP с `delay=2s`: Python SDK 1.6.0 шлёт миллисекунды, сервер 1.8.2 отвечает 400.
Артефакты: `results/restate/`.
