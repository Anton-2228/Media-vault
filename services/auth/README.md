# auth

Сервис авторизации: принимает заявки на регистрацию сервисов-пользователей, хранит зарегистрированные сервисы-пользователи и учетные записи администраторов, выдает и проверяет bearer-token-ы, оповещает соседние сервисы об отзыве регистрации и блокировке. Что он должен делать, определяет спецификация: раздел «МИКРОСЕРВИСЫ», пункт 5, и раздел «АВТОРИЗАЦИЯ».

Сейчас реализовано (подшаги 5.1а–5.1б дорожной карты): каркас сервиса (настройки, json-логи в stdout, метрики Prometheus на `/metrics`, единая обработка ошибок), собственный PostgreSQL с миграциями Alembic и модулем базы данных, подача заявки на регистрацию и запрос статуса заявки. Рассмотрение заявок, сервисы-пользователи, администраторы и токены добавляются в подшагах 5.1в–5.1г.

## Запуск

Все команды выполняются из этой директории.

Собственным compose (поднимает `auth-db`, применяет миграции `auth-migrate` и запускает `auth`):

```
docker compose up -d
```

Сервис слушает `http://127.0.0.1:8004`, база — `127.0.0.1:5442`. Если порты заняты, их меняют переменные: `AUTH_PUBLISHED_PORT=18004 AUTH_DB_PUBLISHED_PORT=15442 docker compose up -d`.

Как python-приложение (при запущенном PostgreSQL):

```
AUTH_DATABASE_URL=postgresql+psycopg://auth:auth@127.0.0.1:5442/auth uv run alembic upgrade head
AUTH_DATABASE_URL=postgresql+psycopg://auth:auth@127.0.0.1:5442/auth uv run python -m auth
```

По умолчанию слушает `http://127.0.0.1:8000`.

В составе всей системы: `docker compose up -d` в корне репозитория.

## Переменные окружения

Сервис читает:

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `AUTH_DATABASE_URL` | обязательная | Адрес PostgreSQL (`postgresql+psycopg://...`) |
| `AUTH_DATABASE_CONNECT_TIMEOUT` | `5` | Таймаут подключения к PostgreSQL, секунды |
| `AUTH_HOST` | `127.0.0.1` | Адрес, на котором слушает сервис. В образе `0.0.0.0` |
| `AUTH_PORT` | `8000` | Порт, на котором слушает сервис |
| `AUTH_LOG_LEVEL` | `INFO` | Уровень логов |

Подставляются только в `compose.yaml`:

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `AUTH_DB_PASSWORD` | `auth` | Пароль пользователя `auth` в PostgreSQL |
| `AUTH_PUBLISHED_PORT` | `8004` | Порт сервиса на `127.0.0.1` |
| `AUTH_DB_PUBLISHED_PORT` | `5442` | Порт PostgreSQL на `127.0.0.1` |

## Тесты и проверка стиля

Тесты работают с настоящим PostgreSQL через `testcontainers`, поэтому нужен запущенный Docker.

```
uv run pytest
uv run ruff check
uv run ruff format
```

## Устройство

Сервис синхронный: эндпоинты объявлены как `def`, работа с базой данных и исходящие HTTP-запросы поручений (шаг 5.2) синхронные, потому что тот же код базы и клиента нужен задачам Celery (шаг 5.2), а потоковых передач файлов и WebSocket у сервиса нет. Хеширование секретов и паролей — вычислительно тяжелая блокирующая работа, которую FastAPI в синхронных обработчиках выносит в пул потоков автоматически.

- `src/auth/settings.py` — настройки из переменных окружения `AUTH_*`.
- `src/auth/logs.py` — json-логи в stdout.
- `src/auth/metrics.py` — middleware подсчета запросов по шаблону маршрута и коду ответа, эндпоинт `/metrics`.
- `src/auth/database/` — модуль базы данных с интерфейсом `AuthDatabase`, реализацией `PostgresAuthDatabase`, DTO, ORM-моделями, мапперами и исключениями.
- `alembic/` — миграции схемы базы данных сервиса.
- `src/auth/applications.py` — бизнес-логика заявок на регистрацию (`ApplicationsService`).
- `src/auth/api/applications.py` — HTTP-эндпоинты подачи и проверки статуса заявки.
- `src/auth/api/schemas.py` — Pydantic-схемы запросов и ответов API.
- `src/auth/api/dependencies.py` — зависимости FastAPI для эндпоинтов.
- `src/auth/api/errors.py` — обработчики ошибок API (`ServiceError`, ошибки БД и `RequestValidationError` без вывода присланных значений).
- `src/auth/main.py`, `src/auth/__main__.py` — сборка приложения FastAPI и точка входа `python -m auth`.

## Контракты

### Подача заявки на регистрацию

`POST /applications` (без bearer-token).

Тело запроса:

```json
{
  "name": "telegram-collector",
  "description": "Собирает фото и видео из чатов Telegram"
}
```

`name` и `description` обрезаются по краям и не могут быть пустыми; `name` — не длиннее 128 символов и без управляющих символов; `description` — не длиннее 2000 символов и без нулевого байта.

Ответы:

- `201 Created`:

```json
{
  "application_id": "2c5f9b8c-...",
  "name": "telegram-collector",
  "state": "pending",
  "created_at": "2026-12-28T19:00:00Z"
}
```

- `409 Conflict` `{"code": "name_taken"}` — название уже занято другой ожидающей заявкой (с 5.1в также действующим сервисом-пользователем).
- `422 Unprocessable Content` — невалидные поля запроса.
- `503 Service Unavailable` `{"code": "database_unavailable"}` — PostgreSQL недоступен.

### Статус заявки

`GET /applications/{application_id}` (без bearer-token).

Ответы:

- `200 OK` для состояния `pending`:

```json
{
  "application_id": "2c5f9b8c-...",
  "name": "telegram-collector",
  "state": "pending"
}
```

- `200 OK` для состояния `rejected`:

```json
{
  "application_id": "2c5f9b8c-...",
  "name": "telegram-collector",
  "state": "rejected",
  "rejection_reason": "Не указаны источники файлов"
}
```

- `404 Not Found` `{"code": "not_found"}` — заявка с таким id не найдена.
- `503 Service Unavailable` `{"code": "database_unavailable"}` — PostgreSQL недоступен.

### Метрики

`GET /metrics` — метрики в формате Prometheus:

- `http_request_duration_seconds` (`method`, `endpoint`, `status`) — количество и длительность HTTP-запросов по шаблону маршрута и коду ответа.

### Формат ошибок

- Отказы сервиса (`ServiceError`, `ApplicationNotFoundError`, `ApplicationNameTakenError`, `DatabaseUnavailableError`): json-объект `{"code": "<код>", ...}` с соответствующим HTTP-статусом.
- Недоступность PostgreSQL: `503` `{"code": "database_unavailable"}` — отдельный статус и код, которые нельзя спутать с ошибкой запроса.
- Ошибки валидации запроса (`422`): json-объект `{"detail": [{"type": ..., "loc": ..., "msg": ...}]}` без повторения присланных значений, чтобы секреты и пароли не попадали в ответы и логи.
