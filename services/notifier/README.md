# notifier

Сервис-нотифайер: получает уведомления от сервиса подписок через Kafka, хранит их вместе с расписанием ретраев в собственном экземпляре PostgreSQL, доставляет сервисам-пользователям по WebSocket с подтверждением получения, координирует экземпляры через Redis pub/sub и обрабатывает поручения сервиса авторизации о блокировке и отзыве регистрации. Что он должен делать, определяет спецификация: раздел «МИКРОСЕРВИСЫ», пункт 8, и раздел «ДОСТАВКА УВЕДОМЛЕНИЙ».

Сейчас реализовано (подшаги 6.2а–6.2б дорожной карты): асинхронный каркас сервиса (настройки `NOTIFIER_*`, json-логи в stdout, метрики Prometheus на `/metrics`, единая обработка ошибок API без утечки присланных значений, `Dockerfile`, `compose.yaml`), собственный экземпляр PostgreSQL (`notifier-db`), миграции Alembic (`notifier-migrate`), таблица уведомлений `notifications` с расписанием ретраев и ограничениями инвариантов, синхронный модуль базы данных (`NotifierDatabase` / `PostgresNotifierDatabase`, DTO, ORM-модель, маппер) с отдельным ответом на недоступность PostgreSQL. Консьюмер Kafka и политика ретраев, WebSocket-соединения с сигналами Redis pub/sub, приложение Celery, метрики уведомлений и прием поручений сервиса авторизации добавляются в следующих подшагах шага 6.2.

## Запуск

Все команды выполняются из этой директории.

Собственным compose (поднимает `notifier-db`, применяет миграции в `notifier-migrate` и запускает `notifier`):

```
docker compose up -d
```

Сервис слушает `http://127.0.0.1:8006`, база — `127.0.0.1:5444`. Если порты заняты, их меняют переменные: `NOTIFIER_PUBLISHED_PORT=18006 NOTIFIER_DB_PUBLISHED_PORT=15444 docker compose up -d`.

Как python-приложение (при запущенном PostgreSQL):

```
NOTIFIER_DATABASE_URL=postgresql+psycopg://notifier:notifier@127.0.0.1:5444/notifier \
  uv run alembic upgrade head
NOTIFIER_DATABASE_URL=postgresql+psycopg://notifier:notifier@127.0.0.1:5444/notifier \
  uv run python -m notifier
```

По умолчанию слушает `http://127.0.0.1:8000`.

В составе всей системы: `docker compose up -d` в корне репозитория.

## Переменные окружения

Сервис читает:

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `NOTIFIER_DATABASE_URL` | обязательная | Адрес PostgreSQL (`postgresql+psycopg://...`) |
| `NOTIFIER_DATABASE_CONNECT_TIMEOUT` | `5` | Таймаут подключения к PostgreSQL, секунды |
| `NOTIFIER_HOST` | `127.0.0.1` | Адрес, на котором слушает сервис. В образе `0.0.0.0` |
| `NOTIFIER_PORT` | `8000` | Порт, на котором слушает сервис |
| `NOTIFIER_LOG_LEVEL` | `INFO` | Уровень логов |

Подставляются только в `compose.yaml`:

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `NOTIFIER_DB_PASSWORD` | `notifier` | Пароль пользователя `notifier` в PostgreSQL |
| `NOTIFIER_PUBLISHED_PORT` | `8006` | Порт сервиса на `127.0.0.1` |
| `NOTIFIER_DB_PUBLISHED_PORT` | `5444` | Порт PostgreSQL на `127.0.0.1` |

## Тесты и проверка стиля

Тесты работают с настоящим PostgreSQL через `testcontainers`, поэтому нужен запущенный Docker.

```
uv run pytest
uv run ruff check
uv run ruff format
```

## Устройство

Сервис асинхронный: эндпоинты и обработчики ошибок объявлены как `async def`, потому что сервису предстоят долгоживущие WebSocket-соединения и подписка на каналы Redis pub/sub. Модуль базы данных (`src/notifier/database/`) синхронный на `psycopg`, чтобы задачи Celery и фоновый консьюмер Kafka вызывали его напрямую, а асинхронные обработчики FastAPI и WebSocket выносят обращения к базе в поток (`asyncio.to_thread`), не блокируя цикл событий.

- `src/notifier/settings.py` — настройки из переменных окружения `NOTIFIER_*`.
- `src/notifier/logs.py` — json-логи в stdout.
- `src/notifier/metrics.py` — middleware подсчета HTTP-запросов по шаблону маршрута и коду ответа, эндпоинт `/metrics`.
- `src/notifier/database/` — модуль базы данных: интерфейс `NotifierDatabase`, реализация `PostgresNotifierDatabase`, DTO (`NotificationState`, `NotificationDTO`), ORM-модель `NotificationModel`, маппер `NotificationMapper`, исключения (`DatabaseUnavailableError`, `NotificationNotFoundError`).
- `alembic/` — миграции схемы базы данных сервиса (`0001_notifications.py`: таблица `notifications`, проверочные ограничения на `type`, `payload`, `state`, `retry_interval_seconds` и индексы для взятия в отправку, рассылки сигналов, истечения недельного срока и метрик по состояниям).
- `src/notifier/api/errors.py` — `ServiceError` и единые асинхронные обработчики ошибок API без повторения присланных значений, включая `503 database_unavailable` при недоступности PostgreSQL.
- `src/notifier/main.py`, `src/notifier/__main__.py` — сборка приложения FastAPI с неблокирующим закрытием пула БД в `lifespan` и точка входа `python -m notifier`.

## Контракты

### Метрики

`GET /metrics` — метрики в формате Prometheus:

- `http_request_duration_seconds` (`method`, `endpoint`, `status`) — количество и длительность HTTP-запросов по шаблону маршрута и коду ответа.

### Формат ошибок

- Отказы сервиса (`ServiceError`): json-объект `{"code": "<код>", ...}` с соответствующим HTTP-статусом.
- Уведомление не найдено (`404`): `{"code": "not_found"}`.
- PostgreSQL недоступен (`503`): `{"code": "database_unavailable"}` (в лог пишется `ERROR`).
- Ошибки валидации запроса (`422`): json-объект `{"detail": [{"type": ..., "loc": ..., "msg": ...}]}` без повторения присланных значений.
