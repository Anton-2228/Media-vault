# subscriptions

Сервис подписок: хранит подписки сервисов-пользователей на изменения в файловом хранилище, получает события об изменениях из Kafka, подбирает сработавшие подписки и формирует уведомления с детерминированными id для сервиса-нотифайера, а также обрабатывает поручения сервиса авторизации об отзыве регистрации. Что он должен делать, определяет спецификация: раздел «МИКРОСЕРВИСЫ», пункт 7, и раздел «ПОДПИСКА НА ИЗМЕНЕНИЯ В ФАЙЛОВОМ ХРАНИЛИЩЕ».

Сейчас реализовано (подшаги 6.1а и 6.1б дорожной карты): каркас сервиса (настройки `SUBSCRIPTIONS_*`, json-логи в stdout, метрики Prometheus на `/metrics`, единая обработка ошибок API без утечки присланных значений, `Dockerfile`, `compose.yaml`), собственный экземпляр PostgreSQL (`subscriptions-db`), миграции Alembic (`subscriptions-migrate`), таблица подписок `subscriptions` с ограничениями инвариантов фильтров, модуль базы данных (`SubscriptionsDatabase` / `PostgresSubscriptionsDatabase`, DTO, ORM-модель, маппер) и отдельный ответ на недоступность PostgreSQL. API управления подписками, подбор подписок по событию, консьюмер событий, продьюсер уведомлений и обработка поручений об отзыве добавляются в подшагах 6.1в и 6.1г.

## Запуск

Все команды выполняются из этой директории.

Собственным compose (поднимает `subscriptions-db`, применяет миграции в `subscriptions-migrate` и запускает `subscriptions`):

```
docker compose up -d
```

Сервис слушает `http://127.0.0.1:8005`, база — `127.0.0.1:5443`. Если порты заняты, их меняют переменные: `SUBSCRIPTIONS_PUBLISHED_PORT=18005 SUBSCRIPTIONS_DB_PUBLISHED_PORT=15443 docker compose up -d`.

Как python-приложение (при запущенном PostgreSQL):

```
SUBSCRIPTIONS_DATABASE_URL=postgresql+psycopg://subscriptions:subscriptions@127.0.0.1:5443/subscriptions \
  uv run alembic upgrade head
SUBSCRIPTIONS_DATABASE_URL=postgresql+psycopg://subscriptions:subscriptions@127.0.0.1:5443/subscriptions \
  uv run python -m subscriptions
```

По умолчанию слушает `http://127.0.0.1:8000`.

В составе всей системы: `docker compose up -d` в корне репозитория.

## Переменные окружения

Сервис читает:

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `SUBSCRIPTIONS_DATABASE_URL` | обязательная | Адрес PostgreSQL (`postgresql+psycopg://...`) |
| `SUBSCRIPTIONS_DATABASE_CONNECT_TIMEOUT` | `5` | Таймаут подключения к PostgreSQL, секунды |
| `SUBSCRIPTIONS_HOST` | `127.0.0.1` | Адрес, на котором слушает сервис. В образе `0.0.0.0` |
| `SUBSCRIPTIONS_PORT` | `8000` | Порт, на котором слушает сервис |
| `SUBSCRIPTIONS_LOG_LEVEL` | `INFO` | Уровень логов |

Подставляются только в `compose.yaml`:

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `SUBSCRIPTIONS_DB_PASSWORD` | `subscriptions` | Пароль пользователя `subscriptions` в PostgreSQL |
| `SUBSCRIPTIONS_PUBLISHED_PORT` | `8005` | Порт сервиса на `127.0.0.1` |
| `SUBSCRIPTIONS_DB_PUBLISHED_PORT` | `5443` | Порт PostgreSQL на `127.0.0.1` |

## Тесты и проверка стиля

Тесты работают с настоящим PostgreSQL через `testcontainers`, поэтому нужен запущенный Docker.

```
uv run pytest
uv run ruff check
uv run ruff format
```

## Устройство

Сервис синхронный: эндпоинты объявлены как `def`, работа с базой данных и клиент Kafka (`confluent-kafka`, подшаг 6.1г) синхронные, потому что один и тот же код базы нужен HTTP-запросам и фоновому потоку консьюмера событий, а потоковых передач файлов и WebSocket у сервиса нет. Фоновых задач Celery у сервиса нет.

- `src/subscriptions/settings.py` — настройки из переменных окружения `SUBSCRIPTIONS_*`.
- `src/subscriptions/logs.py` — json-логи в stdout.
- `src/subscriptions/metrics.py` — middleware подсчета запросов по шаблону маршрута и коду ответа, эндпоинт `/metrics`.
- `src/subscriptions/database/` — модуль базы данных: интерфейс `SubscriptionsDatabase`, реализация `PostgresSubscriptionsDatabase`, DTO (`ChangeType`, `SubscriptionFilters`, `SubscriptionDTO`), ORM-модель `SubscriptionModel`, маппер `SubscriptionMapper`, исключения (`DatabaseUnavailableError`, `SubscriptionNotFoundError`).
- `alembic/` — миграции схемы базы данных сервиса (`0001_subscriptions.py`: таблица `subscriptions`, проверочные ограничения на фильтры и индексы по `subscriber_id`, `change_type`, `filter_client_id`, `filter_client_name`).
- `src/subscriptions/api/errors.py` — `ServiceError` и единые обработчики ошибок API без повторения присланных значений, включая `503 database_unavailable` при недоступности PostgreSQL.
- `src/subscriptions/main.py`, `src/subscriptions/__main__.py` — сборка приложения FastAPI с жизненным циклом пула соединений и точка входа `python -m subscriptions`.

## Контракты

### Метрики

`GET /metrics` — метрики в формате Prometheus:

- `http_request_duration_seconds` (`method`, `endpoint`, `status`) — количество и длительность HTTP-запросов по шаблону маршрута и коду ответа.

### Формат ошибок

- Отказы сервиса (`ServiceError`): json-объект `{"code": "<код>", ...}` с соответствующим HTTP-статусом.
- Подписка не найдена или принадлежит другому сервису-пользователю (`404`): `{"code": "not_found"}`.
- PostgreSQL недоступен (`503`): `{"code": "database_unavailable"}` (в лог пишется `ERROR`).
- Ошибки валидации запроса (`422`): json-объект `{"detail": [{"type": ..., "loc": ..., "msg": ...}]}` без повторения присланных значений.
