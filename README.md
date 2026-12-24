# Async Billing — резервирование лимитированного ресурса со списанием баланса

Production-ready сервис на Python 3.12 / FastAPI / PostgreSQL 16 / RabbitMQ 4.1: резервирование единицы лимита события, списание баланса, идемпотентность запросов, три стратегии работы с конкурентным остатком и transactional outbox с at-least-once доставкой.

Главный сценарий: **5000 одновременных запросов на 10 единиц лимита события**. Ожидаемый результат: 10 ответов `201`, 4990 ответов `409`, ноль `5xx`; зарезервировано не больше `capacity`, балансы не уходят в минус.

## Стек

- Python 3.12, FastAPI, uvicorn (2 воркера)
- SQLAlchemy 2.0 async + asyncpg, Alembic
- Pydantic v2 + pydantic-settings
- PostgreSQL 16
- RabbitMQ 4.1 + aio-pika
- pytest, pytest-asyncio, httpx
- k6 в Docker, Docker Compose

## Структура

- `app/endpoints/` — HTTP API: `/health`, резервирование, чтение заказа.
- `app/services/` — `BookingService`, стратегии `pessimistic` / `optimistic` / `atomic`, идемпотентность, обработка событий.
- `app/repositories/` — SQL-репозитории и `UnitOfWork`.
- `app/workers/` — топология RabbitMQ, publisher outbox, consumer, exponential backoff.
- `alembic/` — миграции (схема заморожена после фазы 1).
- `scripts/seed.py` — детерминированные данные для нагрузки: событие с лимитом 10 единиц и 5000 пользователей.
- `scripts/verify.py` — проверка результатов k6 и инвариантов в PostgreSQL.
- `load/reserve.js` — сценарий k6: 5000 VU, по одному запросу на VU.
- `tests/` — тесты на реальных PostgreSQL и RabbitMQ.

## Быстрый старт (PowerShell)

```powershell
# 1. Подготовить окружение: скопировать пример и заменить пароли в .env
Copy-Item .env.example .env
notepad .env

# 2. Собрать и запустить сервисы
docker compose up -d --build
docker compose ps

# 3. Применить миграции
docker compose exec -T app alembic upgrade head

# 4. Создать тестовые данные (событие capacity=10, 5000 пользователей)
docker compose exec -T app python -m scripts.seed

# 5. Проверить здоровье
Invoke-RestMethod http://127.0.0.1:8000/health
```

Для локального/dev-окружения можно пересоздать тестовые данные:

```powershell
docker compose exec -T app python -m scripts.seed --reset
```

`--reset` запрещён при `APP_ENV=production`; он очищает бизнес-таблицы и создаёт seed заново.

`/health` проверяет только PostgreSQL. RabbitMQ может быть остановлен: резервирования продолжают работать, а publisher и consumer переподключаются с exponential backoff.

## API

### Резервирование единицы лимита события

```http
POST /api/v1/events/{event_id}/reserve
Idempotency-Key: <ключ>
X-User-Id: <UUID пользователя>
```

Тело запроса не требуется. Пользователь с `X-User-Id` должен существовать в `accounts`; неизвестный пользователь эквивалентен нулевому балансу (`402`).

| Статус | Значение |
| --- | --- |
| `201` | Единица лимита зарезервирована; в ответе `order_id`, `user_id`, `event_id`, `amount_minor` |
| `402` | `insufficient_funds` — недостаточно средств или пользователь не найден |
| `409` | `capacity_exhausted` — лимит `capacity` исчерпан |
| `400` | Нет `Idempotency-Key` или `X-User-Id`, либо они некорректны |
| `422` | Тот же ключ идемпотентности использован с другим запросом |
| `503` | Перегрузка / таймаут пула / исчерпаны попытки optimistic; содержит `Retry-After` |
| `404` | Событие или заказ не найдены |

Терминальные ответы `201`, `402`, `409` сохраняются вместе с ключом идемпотентности. Повтор с тем же ключом и тем же запросом возвращает тот же статус и тело с заголовком `Idempotent-Replayed: true`. `503` не кешируется: транзакция с ключом откатывается, клиент может повторить запрос с тем же ключом. `400` и `422` сохранённый ключ не изменяют и не перезаписывают.

Пример запроса:

```powershell
$headers = @{
  "Idempotency-Key" = "demo-1"
  "X-User-Id"       = "00000000-0000-4000-8000-000000000001"
}
Invoke-WebRequest -Method Post `
  -Uri "http://127.0.0.1:8000/api/v1/events/11111111-1111-4111-8111-111111111111/reserve" `
  -Headers $headers
```

### Чтение заказа

```http
GET /api/v1/orders/{order_id}
```

Возвращает `order_id`, `user_id`, `event_id`, `amount_minor`, `created_at`. Для неизвестного заказа — `404`; при таймауте пула — `503` с `Retry-After`.

### Проверка здоровья

```http
GET /health
```

Ответ: `{"status":"ok","database":"ok"}`. Проверяется только PostgreSQL.

## Поток резервирования

```mermaid
flowchart TD
    A["POST /reserve<br/>Idempotency-Key + X-User-Id"] --> B["Валидация заголовков"]
    B -->|нет/некорректно| E400["400"]
    B --> C["INSERT idempotency_keys<br/>ON CONFLICT DO NOTHING RETURNING"]
    C -->|ключ уже есть| D["Прочитать сохранённый ответ<br/>hash не совпал: 422<br/>иначе replay с Idempotent-Replayed: true"]
    C -->|ключ вставлен| S["SAVEPOINT"]
    S --> F["Проверка события и быстрый отказ<br/>при available = 0"]
    F --> G["InventoryStrategy:<br/>pessimistic / optimistic / atomic"]
    G -->|RESERVED| H["UPDATE accounts и events<br/>INSERT orders и outbox_events<br/>сохранить 201 в ключе"]
    G -->|CAPACITY_EXHAUSTED / INSUFFICIENT_FUNDS| I["ROLLBACK TO SAVEPOINT<br/>сохранить только 409 / 402"]
    H --> J["COMMIT одной транзакции READ COMMITTED"]
    I --> J
    J --> K["Ответ клиенту"]
```

Внутри транзакции резервирования нет сетевых вызовов, кроме PostgreSQL. Списание баланса, уменьшение остатка, заказ, запись в outbox и ответ ключа идемпотентности фиксируются одной транзакцией. Для optimistic-стратегии конфликт версий откатывает всю транзакцию, jitter-пауза выполняется без удержания соединения пула, максимум 15 попыток, затем `503`.

## Стратегии

Выбор через переменную окружения `BOOKING_STRATEGY`:

- `pessimistic` — `SELECT ... FOR UPDATE` сначала по строке `accounts`, затем по `events`; блокировки удерживаются до коммита.
- `optimistic` — чтение версий и условные `UPDATE ... WHERE version = :expected`; при конфликте полный откат транзакции и повтор с jitter.
- `atomic` — условные `UPDATE`: `balance_minor >= amount_minor` и `available > 0` с `RETURNING`; откат `SAVEPOINT` при отказе.

Порядок блокировок во всех стратегиях, где используются блокировки: сначала `accounts`, затем `events`. База дополнительно защищена `CHECK (available >= 0)` и `CHECK (balance_minor >= 0)`.

## Transactional Outbox и RabbitMQ

```mermaid
flowchart LR
    T["COMMIT резервирования"] --> O["outbox_events<br/>published_at IS NULL"]
    O --> P["Publisher<br/>FOR UPDATE SKIP LOCKED, batch"]
    P -->|"publish persistent + confirm + mandatory"| X["Direct exchange<br/>billing.events"]
    X -->|"routing key order.created"| Q["Quorum queue<br/>billing.order-notifications<br/>x-delivery-limit=5"]
    Q --> C["Consumer<br/>manual ack после коммита"]
    C --> PM["processed_messages<br/>UNIQUE message_id"]
    C --> ON["order_notifications<br/>локальный эффект"]
    PM --> TX["Одна транзакция consumer"]
    ON --> TX
    Q -->|"reject(requeue) до исчерпания лимита"| Q
    Q -->|"delivery limit -> DLX"| D["DLQ<br/>billing.order-notifications.dlq"]
```

- `published_at` ставится только после publisher confirm. При unroutable-сообщении (`mandatory=True`, `channel(on_return_raises=True)`) строка не считается опубликованной, увеличиваются `attempts` и сдвигается `next_attempt_at` с exponential backoff.
- Consumer делает ручной `ack` только после успешного коммита. При ошибке — `reject(requeue=True)`. Дубль поглощается через `processed_messages` по `message_id` в одной транзакции с записью в `order_notifications`.
- Гарантия доставки — **at-least-once**, не exactly-once: возможны повторные публикации и повторные доставки, consumer должен быть идемпотентным.
- В RabbitMQ 4.1 на quorum queue с `x-delivery-limit=5` первичная доставка и 5 повторных доставок дают до 6 неудачных обработок; следующий отказ отправляет сообщение в DLQ с `x-death.reason=delivery_limit`.

## Нагрузочное тестирование

Сценарий `load/reserve.js` запускает k6 в Docker-сети Compose, создаёт 5000 VU (`per-vu-iterations`, по одному запросу на VU) и жёстко проверяет:

- всего запросов: `5000`;
- `201`: `10`;
- `409`: `4990`;
- `402`: `0`;
- `5xx`: `0`;
- прочие статусы: `0`.

Перед каждым прогоном база пересоздаётся через `--reset`, затем k6 запускается внутри сети `async-billing_default`:

```powershell
New-Item -ItemType Directory -Force .\load\results | Out-Null
docker compose exec -T app python -m scripts.seed --reset

docker run --rm --network async-billing_default `
  -e BASE_URL=http://app:8000 `
  -e RUN_ID="atomic-1" `
  -v "${PWD}\load:/scripts" `
  -v "${PWD}\load\results:/results" `
  grafana/k6 run --quiet `
  --summary-export=/results/atomic-1.json `
  /scripts/reserve.js
```

Проверка результатов нагрузки и инвариантов в PostgreSQL:

```powershell
docker compose cp .\load\results\atomic-1.json app:/tmp/k6-summary.json
docker compose exec -T app python -m scripts.verify --summary /tmp/k6-summary.json
```

`scripts/verify.py` проверяет:

- счётчики k6: ровно `5000` запросов, `10 × 201`, `4990 × 409`, ноль `402`, `5xx` и прочих;
- событие: `capacity = 10`, `price_minor = 5000`, `available = 0`;
- ровно 10 заказов, 10 уникальных пользователей, сумму списаний `10 × price_minor`;
- 5000 счетов: 10 уменьшенных на цену единицы, 4990 нетронутых, отсутствие отрицательных балансов;
- 5000 ключей идемпотентности: `10 × 201`, `4990 × 409` с телом `capacity_exhausted`, без незавершённых ключей;
- ровно 10 записей outbox с корректным payload и связью с заказами;
- доставку: 10 опубликованных outbox-событий, 10 записей `processed_messages`, 10 записей `order_notifications`;
- при расхождении скрипт завершается с ненулевым кодом.

### Переключение стратегии

Переменная окружения PowerShell действует в текущей сессии и переопределяет `.env` при пересоздании контейнера:

```powershell
$env:BOOKING_STRATEGY = "pessimistic"
docker compose up -d --no-deps --force-recreate app
docker compose exec -T app printenv BOOKING_STRATEGY

# вернуть значение по умолчанию
$env:BOOKING_STRATEGY = "atomic"
docker compose up -d --no-deps --force-recreate app
```

## Реальные замеры

Замеры выполнены 2026-12-23 на Docker Desktop (Windows), полный стек Compose: приложение с 2 uvicorn-воркерами, PostgreSQL 16, RabbitMQ 4.1, publisher и consumer. Для каждой стратегии выполнено по 3 прогона, каждый прогон дополнительно проверен `scripts/verify.py`; все 9 проверок — `status: ok`, `failed_count: 0`.

RPS — общий `http_reqs.rate` k6 за прогон; p95 — `http_req_duration` по всем запросам, включая ожидание в очереди при одновременном всплеске 5000 VU. «Конфликты» — бизнес-отказы `409 capacity_exhausted`.

| Стратегия | RPS (3 прогона) | Средний RPS | p95, мс (3 прогона) | Средний p95, мс | Конфликты 409 (в каждом прогоне) | 5xx |
| --- | --- | ---: | --- | ---: | ---: | ---: |
| `atomic` | 234.82 / 241.92 / 240.38 | 239.04 | 19721.09 / 19178.61 / 19236.22 | 19378.64 | 4990 | 0 |
| `pessimistic` | 241.13 / 253.62 / 249.97 | 248.24 | 19111.98 / 17738.78 / 18242.97 | 18364.57 | 4990 | 0 |
| `optimistic` | 193.49 / 214.61 / 212.91 | 207.00 | 24347.62 / 21939.99 / 21729.81 | 22672.47 | 4990 | 0 |

Во всех девяти прогонах получено ровно `10 × 201`, `4990 × 409`, `0 × 402`, `0 × 5xx`; проверки БД и доставки прошли. Цифры являются фактическими для указанного окружения; при повторном запуске на другой машине они могут отличаться. Ожидаемые счётчики не подменяются под результат.

## Тесты

```powershell
.\.venv\Scripts\python.exe -m compileall -q app scripts tests alembic
.\.venv\Scripts\python.exe -m pytest -q
```

Тесты используют отдельную БД `*_test` из `TEST_DATABASE_URL` и реальный RabbitMQ из `TEST_RABBITMQ_URL`; SQLite, моки БД и подмена брокера не используются. Покрыты схема и ограничения, seed, API и идемпотентность, три стратегии под конкурентной нагрузкой, наивная read-then-write стратегия как доказательство гонки, publisher/consumer/DLQ, падение publisher после confirm, дубли, остановленный RabbitMQ и проверка `scripts/verify.py`.

## Полезные команды

```powershell
docker compose ps
docker compose logs app
docker compose logs publisher
docker compose logs consumer
Invoke-RestMethod http://127.0.0.1:8000/health
docker compose stop
```

`docker compose stop` останавливает контейнеры без удаления данных. Каталог `load/results/` с локальными выгрузками k6 добавлен в `.gitignore`.

## Ограничения и принятые решения

- Аутентификация и авторизация вне объёма: пользователь передаётся заголовком `X-User-Id`.
- Гарантия доставки событий — только **at-least-once**, не exactly-once.
- Схема БД заморожена после фазы 1; изменения требуют предварительного согласования.
- Сервис не зависит от RabbitMQ в горячем пути резервирования; при остановленном брокере резервирования продолжаются, события остаются в outbox до восстановления.
- При перегрузке пула и исчерпании 15 optimistic-попыток возвращается `503` с `Retry-After`; такой ответ не кешируется ключом идемпотентности.
- Секреты хранятся только в локальном `.env`, который игнорируется Git; в репозитории находится безопасный `.env.example`.
