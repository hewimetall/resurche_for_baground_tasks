# Почему HTTP/2 и HTTP/1.1 на self-hosted Restate ведут себя по-разному

Страница фактов: [Self-hosted Restate](/reference/restate-self-hosted).

## Регистрация выбирает стиль протокола

Hypercorn говорит на HTTP/2, и CLI без флага записывает Bidirectional Stream. Uvicorn HTTP/2 не умеет. Если зарегистрировать его без `--use-http1.1`, discovery не сходится. С флагом CLI записывает Request/Response. Сам Python handler в обоих случаях один и тот же `async def`. Меняется только то, как Restate разговаривает с процессом.

## Replay не зависит от протокола, момент повтора зависит

`ctx.run` пишет результат в journal. После SIGKILL оба протокола взяли этот результат и не вызвали шаг снова. Код после `ctx.run` на replay исполнился ещё раз: journal этого куска не хранит.

На Bidirectional Stream Restate держит поток к процессу. Когда процесс умер, новый процесс снова записал `after` через 0.443 с, и sleep начался заново: от повторного `after` до `done` прошло 7.560 с при sleep 8 с.

На Request/Response attempt — один HTTP-запрос. Второй `after` появился через 8.005 с после первого, и `done` стоял в ту же миллисекунду. Handler снова вошёл уже после окна исходного sleep и сразу дошёл до конца.

## Cancel на Request/Response успевает второй раз открыть handler

На HTTP/2 cancel пришёл в живой поток, handler остановился после одного `start`. На HTTP/1.1 до завершения invocation handler успел записать второй `start`. Для кода вне `ctx.run` это второй side effect. Шаг внутри `ctx.run` journal бы не повторил; сценарий cancel этого не проверял, он писал `start` до `ctx.sleep`.

## Короткий inactivity timeout одинаково дорог на обоих протоколах

Пока `ctx.run` не вернул значение, journal молчит. Timeout 3 с плюс abort 3 с короче блока 8 с. Ни HTTP/2, ни HTTP/1.1 не сняли `time.sleep` посередине. Четыре попытки дали четыре полных блока и `failure`. Протокол сервиса этот механизм не меняет.
