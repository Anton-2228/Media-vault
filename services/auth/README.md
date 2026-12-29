# auth

Сервис авторизации: принимает заявки на регистрацию сервисов-пользователей, хранит зарегистрированные сервисы-пользователи и учетные записи администраторов, выдает и проверяет bearer-token-ы, оповещает соседние сервисы об отзыве регистрации и блокировке. Что он должен делать, определяет спецификация: раздел «МИКРОСЕРВИСЫ», пункт 5, и раздел «АВТОРИЗАЦИЯ».

Сейчас реализовано (шаги 5.1 и 5.2 дорожной карты): каркас сервиса, собственный PostgreSQL с миграциями Alembic и модулем базы данных, подача и проверка статуса заявки с однократной выдачей идентификатора и секрета, учетные записи администраторов и вход, внутренний API для администратора (`/admin/*`: заявки, список сервисов-пользователей, блокировка, разблокировка, отзыв регистрации с причиной, перевыпуск секрета), самоотзыв регистрации сервисом-пользователем (`POST /clients/me/revoke`), таблица исходящих поручений и их немедленная фоновая доставка сразу после коммита, приложение Celery (`auth-worker`, `auth-beat`) с экспоненциальными повторами неподтвержденных поручений и удалением давно отклоненных и выданных заявок, служебная команда переотправки поручений с момента T (`python -m auth.resend_outbox`), выдача подписанных HMAC-SHA-256 bearer-token-ов (`POST /tokens`), проверка bearer-token-ов для gateway (`/ext-authz/bearer`), режим восстановления и метрики Prometheus.

## Запуск

Все команды выполняются из этой директории.

Собственным compose (поднимает `auth-db`, применяет миграции и создает первого администратора в `auth-migrate`, запускает `auth`, `auth-worker` и `auth-beat`):

```
docker compose up -d
```

Сервис слушает `http://127.0.0.1:8004`, база — `127.0.0.1:5442`. Если порты заняты, их меняют переменные: `AUTH_PUBLISHED_PORT=18004 AUTH_DB_PUBLISHED_PORT=15442 docker compose up -d`. При отдельном запуске без Redis `auth-worker` и `auth-beat` стартуют и ждут появления брокера.

Как python-приложение (при запущенных PostgreSQL и Redis):

```
AUTH_DATABASE_URL=postgresql+psycopg://auth:auth@127.0.0.1:5442/auth uv run alembic upgrade head
AUTH_DATABASE_URL=postgresql+psycopg://auth:auth@127.0.0.1:5442/auth \
  AUTH_INITIAL_ADMIN_USERNAME=admin AUTH_INITIAL_ADMIN_PASSWORD=admin \
  uv run python -m auth.init_admin
AUTH_DATABASE_URL=postgresql+psycopg://auth:auth@127.0.0.1:5442/auth \
  AUTH_TOKEN_KEY=media-vault-auth-dev-token-signing-key \
  uv run python -m auth
```

Воркер Celery и beat (при запущенных PostgreSQL и Redis):

```
AUTH_DATABASE_URL=postgresql+psycopg://auth:auth@127.0.0.1:5442/auth \
  AUTH_REDIS_URL=redis://127.0.0.1:6379/1 \
  uv run celery -A auth.worker --quiet worker
AUTH_REDIS_URL=redis://127.0.0.1:6379/1 \
  uv run celery -A auth.beat --quiet beat --schedule /tmp/celerybeat-schedule
```

Служебная команда оператора «переотправить поручения с момента T» (переводит все поручения с `created_at >= T`, включая уже доставленные, обратно в ожидание и сразу пытается доставить их; не доставленные сразу остаются в ожидании и повторяются задачей Celery):

```
AUTH_DATABASE_URL=postgresql+psycopg://auth:auth@127.0.0.1:5442/auth \
  uv run python -m auth.resend_outbox --since 2026-12-28T10:00:00Z
```

Необязательный флаг `--target subscriptions` или `--target notifier` ограничивает переотправку одним получателем. Команда завершается с кодом `0`, если все выбранные поручения подтверждены, и с кодом `1`, если часть осталась в ожидании повтора.

По умолчанию HTTP-сервис слушает `http://127.0.0.1:8000`. Повторный запуск `python -m auth.init_admin` идемпотентен: если администратор с таким именем уже есть, он не меняется.

В составе всей системы: `docker compose up -d` в корне репозитория.

## Переменные окружения

Сервис читает:

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `AUTH_DATABASE_URL` | обязательная | Адрес PostgreSQL (`postgresql+psycopg://...`) |
| `AUTH_DATABASE_CONNECT_TIMEOUT` | `5` | Таймаут подключения к PostgreSQL, секунды |
| `AUTH_TOKEN_KEY` | обязательная | Ключ подписи bearer-token-ов (HMAC-SHA-256), не короче 32 байт |
| `AUTH_TOKEN_TTL` | `3600` | Срок жизни bearer-token-а, секунды |
| `AUTH_RECOVERY_MODE` | `false` | Режим восстановления после отката БД: отклоняет выдачу и проверку токенов, оставляя внутренний API администратора рабочим |
| `AUTH_REDIS_URL` | `redis://redis:6379/1` | Брокер Celery. Номер базы Redis у каждого сервиса свой, см. `services/redis/README.md` |
| `AUTH_SUBSCRIPTIONS_URL` | `http://subscriptions:8000` | Базовый URL сервиса подписок для доставки поручений об отзыве |
| `AUTH_NOTIFIER_URL` | `http://notifier:8000` | Базовый URL сервиса-нотифайера для доставки поручений о блокировке и отзыве |
| `AUTH_OUTBOX_REQUEST_TIMEOUT` | `10` | Таймаут HTTP-запроса доставки поручения получателю, секунды |
| `AUTH_OUTBOX_BATCH_SIZE` | `50` | Размер порции поручений на один запуск периодической задачи |
| `AUTH_OUTBOX_CHECK_INTERVAL` | `10` | Интервал задачи доставки исходящих поручений, секунды |
| `AUTH_OUTBOX_RETRY_DELAY` | `30` | Начальный интервал повтора после неудачной попытки доставки, секунды |
| `AUTH_OUTBOX_RETRY_MAX_DELAY` | `600` | Максимальный интервал между попытками доставки поручения, секунды |
| `AUTH_OUTBOX_OVERDUE_THRESHOLD` | `3600` | Срок, после которого недоставленное поручение дает `ERROR` и увеличивает `auth_outbox_overdue_total`, секунды |
| `AUTH_APPLICATIONS_CLEANUP_INTERVAL` | `3600` | Интервал задачи удаления давно отклоненных и выданных заявок, секунды |
| `AUTH_APPLICATIONS_RETENTION_SECONDS` | `2592000` | Срок хранения отклоненных и выданных заявок до удаления (30 суток), секунды |
| `AUTH_HOST` | `127.0.0.1` | Адрес, на котором слушает сервис (и сервер метрик воркера Celery). В образе `0.0.0.0` |
| `AUTH_PORT` | `8000` | Порт, на котором слушает сервис (и сервер метрик воркера Celery) |
| `AUTH_LOG_LEVEL` | `INFO` | Уровень логов |

Команда создания первого администратора (`python -m auth.init_admin`) дополнительно читает:

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `AUTH_INITIAL_ADMIN_USERNAME` | не задана | Имя первого администратора (в `compose.yaml` по умолчанию `admin`) |
| `AUTH_INITIAL_ADMIN_PASSWORD` | не задана | Пароль первого администратора (в `compose.yaml` по умолчанию `admin`) |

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

Сервис синхронный: эндпоинты объявлены как `def`, работа с базой данных и исходящие HTTP-запросы поручений синхронные, потому что тот же код базы и клиента нужен задачам Celery, а потоковых передач файлов и WebSocket у сервиса нет. Хеширование секретов и паролей — вычислительно тяжелая блокирующая работа, которую FastAPI в синхронных обработчиках выносит в пул потоков автоматически.

- `src/auth/settings.py` — настройки из переменных окружения `AUTH_*` (`CelerySettings`, `WorkerSettings`, `Settings`).
- `src/auth/logs.py` — json-логи в stdout.
- `src/auth/metrics.py` — middleware подсчета запросов и метрики Prometheus (`/metrics`).
- `src/auth/database/` — модуль базы данных с интерфейсом `AuthDatabase`, реализацией `PostgresAuthDatabase`, DTO, ORM-моделями, мапперами и исключениями.
- `alembic/` — миграции схемы базы данных сервиса.
- `src/auth/security.py` — генерация случайных секретов (256 бит) и соленое хеширование через `scrypt` (`SecretHasher`, `ScryptSecretHasher`).
- `src/auth/applications.py` — бизнес-логика заявок на регистрацию, рассмотрения и однократной выдачи учетных данных (`ApplicationsService`).
- `src/auth/clients.py` — бизнес-логика зарегистрированных сервисов-пользователей: список, блокировка, разблокировка, отзыв (администратором и самим клиентом), перевыпуск секрета (`ClientsService`).
- `src/auth/outbox.py` — доставка исходящих поручений (`OutboxSender`, `HttpOutboxSender`, `OutboxDelivery`, `OutboxDispatcher`, `BackgroundOutboxDispatcher`): немедленная отправка после коммита в фоновом пуле без задержки ответа, экспоненциальные повторы без предельного срока, переотправка с момента T.
- `src/auth/tasks.py`, `src/auth/worker.py`, `src/auth/beat.py` — приложение Celery (очередь `auth`, `acks_late`, пул потоков), периодические задачи доставки поручений и удаления давно отклоненных/выданных заявок, сервер метрик воркера.
- `src/auth/resend_outbox.py` — CLI-команда `python -m auth.resend_outbox` для переотправки поручений с момента T при восстановлении баз соседних сервисов.
- `src/auth/admins.py` — учетные записи администраторов, идемпотентное создание первого администратора и вход (`AdminsService`).
- `src/auth/init_admin.py` — CLI-точка входа `python -m auth.init_admin` для создания первого администратора при развертывании.
- `src/auth/tokens.py` — подпись и проверка bearer-token-ов (`TokenSigner`, `HmacTokenSigner`) и логика выдачи/проверки с учетом режима восстановления (`TokensService`).
- `src/auth/api/applications.py` — внешние HTTP-эндпоинты подачи и проверки статуса заявки.
- `src/auth/api/clients.py` — внешний HTTP-эндпоинт самоотзыва регистрации (`POST /clients/me/revoke`).
- `src/auth/api/tokens.py` — выдача bearer-token-ов (`POST /tokens`) и проверка для gateway (`/ext-authz/bearer`).
- `src/auth/api/admin.py` — внутренние HTTP-эндпоинты для сервиса администрирования (`/admin/*`).
- `src/auth/api/schemas.py`, `dependencies.py`, `errors.py` — Pydantic-схемы, зависимости и единые обработчики ошибок API без утечки секретов и паролей.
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

- `201 Created`: `{"application_id", "name", "state": "pending", "created_at"}`.
- `409 Conflict` `{"code": "name_taken"}` — название уже занято ожидающей/одобренной заявкой или действующим (не отозванным) сервисом-пользователем.
- `422 Unprocessable Content` — невалидные поля запроса.
- `503 Service Unavailable` `{"code": "database_unavailable"}` — PostgreSQL недоступен.

### Статус заявки

`GET /applications/{application_id}` (без bearer-token).

Ответы:

- `200 OK` для `pending`: `{"application_id", "name", "state": "pending"}`.
- `200 OK` для `rejected`: `{"application_id", "name", "state": "rejected", "rejection_reason": "..."}`.
- `200 OK` при первом запросе после одобрения (одной транзакцией заявка переходит в `issued`, создается сервис-пользователь со случайным UUID, секрет длиной 256 бит возвращается один раз и хранится в БД только как хеш): `{"application_id", "name", "state": "issued", "client_id", "secret"}`.
- `200 OK` при повторном запросе для `issued`: `{"application_id", "name", "state": "issued"}`.
- `404 Not Found` `{"code": "not_found"}` — заявка не найдена.
- `503 Service Unavailable` `{"code": "database_unavailable"}` — PostgreSQL недоступен.

### Выдача bearer-token

`POST /tokens` (без bearer-token). Секрет передается только в теле запроса. Блокировки `client_id` после неудачных попыток нет.

Тело запроса:

```json
{
  "client_id": "9f1a4d7e-...",
  "secret": "<секрет сервиса-пользователя>"
}
```

Ответы:

- `200 OK`:

```json
{
  "access_token": "<подписанный HMAC-SHA-256 токен>",
  "token_type": "bearer",
  "expires_at": "2026-12-28T23:00:00Z"
}
```

- `401 Unauthorized` `{"code": "invalid_credentials"}` — неизвестный `client_id` или неверный секрет (пишется `WARNING` с `client_id` и растет `auth_token_issue_failures_total`).
- `403 Forbidden` `{"code": "client_blocked"}` — сервис-пользователь заблокирован.
- `403 Forbidden` `{"code": "client_revoked"}` или `{"code": "client_revoked", "reason": "..."}` — регистрация сервиса-пользователя отозвана (поле `reason` возвращается, если отзыв выполнен администратором с причиной).
- `503 Service Unavailable` `{"code": "recovery_mode"}` — сервис запущен в режиме восстановления.
- `503 Service Unavailable` `{"code": "database_unavailable"}` — PostgreSQL недоступен.

### Самоотзыв регистрации сервисом-пользователем

`POST /clients/me/revoke` (с заголовком `Authorization: Bearer <access_token>`, тело не требуется; gateway выполняет `ext_authz` для лимитов частоты и сохраняет заголовок `Authorization` при проксировании).

Переводит активный сервис-пользователь в состояние `revoked`, удаляет хеш секрета, увеличивает `token_version`, освобождает название (идентификатор остается в базе навсегда) и в той же транзакции записывает два исходящих поручения (`subscriptions/revoke` и `notifier/revoke`). Ответ доставки поручений не ждет. В лог пишется запись `INFO` с `client_id` и `actor: "client"`.

Ответы:

- `200 OK`: `{"client_id", "name", "state": "revoked"}`.
- `401 Unauthorized` `{"code": "token_invalid"}` — токен отсутствует, невалиден, протух или клиент уже не активен.
- `503 Service Unavailable` `{"code": "recovery_mode"}` — сервис в режиме восстановления.
- `503 Service Unavailable` `{"code": "database_unavailable"}` — PostgreSQL недоступен.

### Проверка bearer-token для gateway (ext_authz)

`ANY /ext-authz/bearer` и `ANY /ext-authz/bearer/{path:path}` (поддерживает все HTTP-методы, чтобы Envoy Gateway мог пересылать исходный метод и путь с `pathPrefix: /ext-authz/bearer`).

Входящий заголовок: `Authorization: Bearer <access_token>`.

Поддельные и протухшие токены отбрасываются по подписи и сроку без обращения к PostgreSQL. Для токена с верной подписью проверяется, что сервис-пользователь в базе активен (`state == active`) и его `token_version` совпадает с версией в токене.

Ответы:

- `200 OK` (пустое тело) с тремя заголовками, которые gateway ставит на запрос к внутреннему сервису (имена согласованы с `services/access/README.md`):
  - `X-Client-Id` — UUID сервиса-пользователя;
  - `X-Client-Name` — текущее название сервиса-пользователя в percent-кодировке UTF-8;
  - `X-Client-Token-Expires-At` — время протухания токена в формате ISO 8601 UTC (`...Z`).
- `401 Unauthorized` `{"code": "token_invalid"}` — токен отсутствует, невалиден, протух, клиент заблокирован/отозван или версия токена устарела.
- `503 Service Unavailable` `{"code": "recovery_mode"}` — сервис в режиме восстановления.
- `503 Service Unavailable` `{"code": "database_unavailable"}` — PostgreSQL недоступен.

### Внутренний API для администратора

Маршруты `/admin/*` внутренние: gateway наружу их не открывает, к ним обращается только backend сервиса администрирования. В режиме восстановления (`AUTH_RECOVERY_MODE=true`) эти маршруты продолжают работать.

- `POST /admin/login`:
  - Тело запроса: `{"username": "admin", "password": "..."}`.
  - `200 OK`: `{"admin_id": "...", "username": "admin"}`.
  - `401 Unauthorized` `{"code": "invalid_credentials"}` — неверное имя пользователя или пароль.
  - `422 Unprocessable Content` — пустые или невалидные поля (пароль в ответ и логи не попадает).
- `GET /admin/applications` (необязательный параметр `?state=pending|approved|rejected|issued`):
  - `200 OK`: `{"applications": [{"application_id", "name", "description", "state", "rejection_reason", "created_at", "updated_at"}, ...]}` — список заявок от новых к старым.
- `POST /admin/applications/{application_id}/approve`:
  - Одобряет заявку в состоянии `pending` одним условным обновлением.
  - `200 OK` / `404 not_found` / `409 invalid_state`.
- `POST /admin/applications/{application_id}/reject`:
  - Тело запроса: `{"reason": "..."}` (обрезается по краям, не пустое, до 2000 символов, без нулевого байта).
  - Отклоняет заявку в состоянии `pending` одним условным обновлением; название сразу освобождается.
  - `200 OK` / `404 not_found` / `409 invalid_state` / `422`.
- `GET /admin/clients` (необязательный параметр `?state=active|blocked|revoked`):
  - `200 OK`: `{"clients": [{"client_id", "name", "description", "state", "revocation_reason", "created_at", "updated_at"}, ...]}` — список зарегистрированных сервисов-пользователей от новых к старым; хеш секрета в ответ не включается.
- `POST /admin/clients/{client_id}/block`:
  - Атомарно переводит активный сервис-пользователь в `blocked`, увеличивает `token_version` (действующие bearer-token-ы перестают проходить проверку сразу) и записывает исходящее поручение (`notifier/block`). Пишет `INFO` с `client_id` и `actor: "admin"`.
  - `200 OK` / `404 not_found` / `409 invalid_state`.
- `POST /admin/clients/{client_id}/unblock`:
  - Переводит заблокированный сервис-пользователь в `active`. Ранее выданные токены остаются недействительными из-за увеличенной `token_version`; сервис-пользователь получает новый токен через `POST /tokens`. Пишет `INFO` с `client_id` и `actor: "admin"`.
  - `200 OK` / `404 not_found` / `409 invalid_state`.
- `POST /admin/clients/{client_id}/revoke`:
  - Тело запроса: `{"reason": "..."}` (обрезается по краям, не пустое, до 2000 символов, без нулевого байта).
  - Атомарно переводит активный или заблокированный сервис-пользователь в `revoked`, удаляет хеш секрета, сохраняет причину, увеличивает `token_version`, освобождает название и записывает два исходящих поручения (`subscriptions/revoke` и `notifier/revoke`). Пишет `INFO` с `client_id`, `actor: "admin"` и `reason`.
  - `200 OK` / `404 not_found` / `409 invalid_state` / `422`.
- `POST /admin/clients/{client_id}/reissue-secret`:
  - Заменяет хеш секрета неотозванного (`active` или `blocked`) сервиса-пользователя на хеш нового 256-битного секрета и увеличивает `token_version`. Новый секрет возвращается ровно один раз в ответе и не попадает в логи. Пишет `INFO` с `client_id` и `actor: "admin"`.
  - `200 OK`: `{"client_id", "name", "state", "secret"}` / `404 not_found` / `409 invalid_state`.

### Исходящие поручения сервисам `subscriptions` и `notifier`

При блокировке (`POST /admin/clients/{id}/block`) записывается одно поручение для `notifier` (`action: "block"`). При отзыве (`POST /admin/clients/{id}/revoke`, `POST /clients/me/revoke`) записываются два поручения: для `subscriptions` (`action: "revoke"`) и для `notifier` (`action: "revoke"`).

Сразу после коммита `auth` отправляет поручение получателю в фоне (ответ запросившему доставки не ждет). Неподтвержденные поручения повторяет задача Celery `auth.deliver_outbox_orders` порциями с экспоненциальным интервалом (`AUTH_OUTBOX_RETRY_DELAY` → 2× → … до `AUTH_OUTBOX_RETRY_MAX_DELAY`) без предельного срока. Доставленные поручения при доставке не удаляются и остаются в таблице `outbox_orders` не меньше глубины восстановления баз данных для переотправки командой `python -m auth.resend_outbox`.

Запрос к получателю (`subscriptions` по `AUTH_SUBSCRIPTIONS_URL`, `notifier` по `AUTH_NOTIFIER_URL`):

`POST /internal/auth-orders`

```json
{
  "order_id": "9f1a4d7e-...",
  "action": "revoke",
  "client_id": "3b2c1a0f-...",
  "client_name": "telegram-collector"
}
```

- `order_id` — UUID исходящего поручения.
- `action` — `"revoke"` (для `subscriptions` и `notifier`) или `"block"` (только для `notifier`).
- `client_id` — неизменяемый UUID сервиса-пользователя.
- `client_name` — название сервиса-пользователя на момент создания поручения.

Ожидаемый ответ получателя: любой статус `2xx` (рекомендуется `204 No Content`) — поручение подтверждено и помечается `delivered`. Любой другой статус, таймаут или сетевая ошибка считаются неподтверждением: поручение остается `pending` и будет отправлено повторно. Обработка на стороне получателя обязана быть идемпотентной и игнорировать незнакомые поля.

### Метрики

`GET /metrics` — метрики в формате Prometheus (продолжает отвечать `200 OK` даже при недоступности БД); `auth-worker` дополнительно отдает метрики задач на своем `AUTH_HOST:AUTH_PORT`:

- `http_request_duration_seconds` (`method`, `endpoint`, `status`) — количество и длительность HTTP-запросов по шаблону маршрута и коду ответа;
- `auth_tokens_issued_total` — количество выданных bearer-token-ов;
- `auth_token_issue_failures_total` (`reason`) — неудачные попытки получить bearer-token;
- `auth_token_verify_failures_total` (`reason`) — неудачные проверки bearer-token-ов;
- `auth_applications` (`state`) — текущее количество заявок в каждом состоянии (`pending`, `approved`, `rejected`, `issued`);
- `auth_outbox_orders` (`state`) — текущее количество исходящих поручений в каждом состоянии (`pending`, `delivered`);
- `auth_outbox_oldest_pending_age_seconds` — возраст самого старого недоставленного поручения в секундах (`0`, если таких нет);
- `auth_outbox_overdue_total` (`target`, `action`) — неудачные попытки доставки поручений, остающихся недоставленными дольше `AUTH_OUTBOX_OVERDUE_THRESHOLD`.

### Формат ошибок

- Отказы сервиса: json-объект `{"code": "<код>", ...}` с соответствующим HTTP-статусом.
- Недоступность PostgreSQL: `503` `{"code": "database_unavailable"}` — отдельный статус и код, которые нельзя спутать с ошибкой запроса.
- Ошибки валидации запроса (`422`): json-объект `{"detail": [{"type": ..., "loc": ..., "msg": ...}]}` без повторения присланных значений, чтобы секреты и пароли не попадали в ответы и логи.
