# admin

Сервис администрирования: веб-интерфейс для администратора системы (рассмотрение заявок на регистрацию сервисов-пользователей, просмотр зарегистрированных сервисов-пользователей, блокировка, разблокировка, отзыв регистрации и перевыпуск секретов). Собственной бизнес-логики и базы данных не содержит — все действия выполняет запросами во внутренний API сервиса `auth`. Что он должен делать, определяет спецификация: раздел «МИКРОСЕРВИСЫ», пункт 12.

Сейчас реализовано (подшаги 5.3а и 5.3б дорожной карты): backend в `backend/` — настройки из переменных окружения `ADMIN_*`, json-логи в stdout, метрики Prometheus на `/metrics`, единая обработка ошибок API без утечки присланных значений, синхронный клиент внутреннего API `auth` с собственными моделями контракта, вход и подписанные HttpOnly-сессии администратора, ограничение попыток входа (не более 5 неудачных за минуту с одного адреса, шестая блокирует адрес на 15 минут) и проксирование всех действий администратора в `auth` без сохранения и логирования перевыпущенного секрета. React-приложение в `frontend/` добавляется в подшагах 5.3в и 5.3г.

## Запуск

Собственным compose (из директории `services/admin/`):

```
docker compose up -d
```

Сервис слушает `http://127.0.0.1:8007`. Если порт занят, его меняет переменная: `ADMIN_PUBLISHED_PORT=18007 docker compose up -d`. При отдельном запуске без `auth` сервис стартует, отдает `/metrics` и отвечает `503 auth_unavailable` на запросы, требующие обращения к `auth`.

Как python-приложение (из директории `services/admin/backend/`):

```
ADMIN_SESSION_KEY=media-vault-admin-dev-session-signing-key \
  ADMIN_AUTH_URL=http://127.0.0.1:8004 \
  uv run python -m admin
```

По умолчанию слушает `http://127.0.0.1:8000`.

В составе всей системы: `docker compose up -d` в корне репозитория.

## Переменные окружения

Backend читает:

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `ADMIN_HOST` | `127.0.0.1` | Адрес, на котором слушает сервис. В образе `0.0.0.0` |
| `ADMIN_PORT` | `8000` | Порт, на котором слушает сервис |
| `ADMIN_LOG_LEVEL` | `INFO` | Уровень логов |
| `ADMIN_AUTH_URL` | `http://auth:8000` | Базовый URL внутреннего API сервиса авторизации `auth` |
| `ADMIN_AUTH_TIMEOUT` | `10` | Таймаут HTTP-запросов к `auth`, секунды |
| `ADMIN_SESSION_KEY` | обязательная | Ключ подписи cookie сессии администратора (HMAC-SHA-256), не короче 32 байт |
| `ADMIN_SESSION_TTL` | `28800` | Срок жизни сессии администратора, секунды (8 часов) |
| `ADMIN_SESSION_COOKIE_NAME` | `admin_session` | Имя HttpOnly cookie сессии |
| `ADMIN_SESSION_COOKIE_SECURE` | `false` | Флаг `Secure` на cookie сессии; включать при работе за TLS (Kubernetes) |
| `ADMIN_LOGIN_MAX_FAILURES` | `5` | Максимум неудачных попыток входа в окне до блокировки адреса |
| `ADMIN_LOGIN_WINDOW_SECONDS` | `60` | Длительность скользящего окна подсчета неудачных попыток входа, секунды |
| `ADMIN_LOGIN_BLOCK_SECONDS` | `900` | Длительность блокировки адреса после превышения лимита (15 минут), секунды |
| `ADMIN_TRUST_PROXY_HEADERS` | `false` | Брать ли адрес клиента из первого элемента `X-Forwarded-For` (только за доверенным прокси) |

Подставляются только в `compose.yaml`:

| Переменная | По умолчанию | Назначение |
|---|---|---|
| `ADMIN_PUBLISHED_PORT` | `8007` | Порт сервиса на `127.0.0.1` |

## Тесты и проверка стиля

Команды выполняются из директории `services/admin/backend/`:

```
uv run pytest
uv run ruff check
uv run ruff format
```

## Устройство

Backend синхронный: эндпоинты объявлены как `def`, потому что потоковых передач файлов и WebSocket у сервиса нет, а обращения во внутренний API `auth` и раздача статики просто и безопасно выполняются в пуле потоков FastAPI.

- `backend/src/admin/settings.py` — настройки из переменных окружения `ADMIN_*`.
- `backend/src/admin/logs.py` — json-логи в stdout.
- `backend/src/admin/metrics.py` — middleware подсчета запросов и метрики Prometheus (`/metrics`).
- `backend/src/admin/auth_client.py` — интерфейс `AuthClient`, собственные модели контракта (`AdminIdentity`, `Application`, `Client`, `ReissuedSecret`) и синхронный `HttpAuthClient` к `/admin/*` сервиса `auth`.
- `backend/src/admin/sessions.py` — интерфейс `SessionManager` и `HmacSessionManager` (подписанные HMAC-SHA-256 HttpOnly cookie и отзыв при выходе).
- `backend/src/admin/rate_limit.py` — интерфейс `LoginRateLimiter` и потокобезопасный `InMemoryLoginRateLimiter` со скользящим окном.
- `backend/src/admin/api/routes.py`, `schemas.py`, `errors.py` — эндпоинты `/api/*`, валидация запросов и единые обработчики ошибок без утечки паролей и секретов.
- `backend/src/admin/main.py`, `backend/src/admin/__main__.py` — сборка приложения FastAPI и точка входа `python -m admin`.

## Контракты

Все API-эндпоинты для веб-интерфейса находятся под префиксом `/api`, чтобы не пересекаться с маршрутами React-приложения. Все эндпоинты, кроме `/api/auth/login`, `/api/auth/logout` и `/metrics`, требуют действующей HttpOnly cookie сессии и без нее отвечают `401 Unauthorized` `{"code": "unauthorized"}`.

### Вход, текущая сессия и выход

- `POST /api/auth/login` — тело `{"username", "password"}`.
  - Проверяет лимит попыток входа по адресу отправителя: допускается не более `ADMIN_LOGIN_MAX_FAILURES` (5) неудачных попыток за `ADMIN_LOGIN_WINDOW_SECONDS` (60 секунд); шестая неудачная попытка блокирует адрес на `ADMIN_LOGIN_BLOCK_SECONDS` (15 минут).
  - `200 OK`: `{"admin_id", "username", "expires_at"}`, устанавливает HttpOnly cookie (`SameSite=Lax`, `Cache-Control: no-store`) и сбрасывает счетчик неудач адреса.
  - `401 Unauthorized` `{"code": "invalid_credentials"}` — неверное имя пользователя или пароль.
  - `429 Too Many Requests` `{"code": "too_many_login_attempts", "retry_after": <секунды>}` с заголовком `Retry-After` — адрес заблокирован.
  - `503 Service Unavailable` `{"code": "auth_unavailable"}` — сервис `auth` недоступен (не считается неудачной попыткой входа).
- `GET /api/auth/me` — `200 OK`: `{"admin_id", "username", "expires_at"}` (`Cache-Control: no-store`).
- `POST /api/auth/logout` — аннулирует текущую сессию, удаляет cookie и отвечает `204 No Content`.

### Заявки на регистрацию (прокси в `auth`)

- `GET /api/applications` (необязательный `?state=pending|approved|rejected|issued`) — `200 OK`: `{"applications": [...]}`.
- `POST /api/applications/{application_id}/approve` — `200 OK` / `404 not_found` / `409 invalid_state`.
- `POST /api/applications/{application_id}/reject` — тело `{"reason": "..."}`; `200 OK` / `404 not_found` / `409 invalid_state` / `422`.

### Сервисы-пользователи (прокси в `auth`)

- `GET /api/clients` (необязательный `?state=active|blocked|revoked`) — `200 OK`: `{"clients": [...]}`.
- `POST /api/clients/{client_id}/block` — `200 OK` / `404 not_found` / `409 invalid_state`.
- `POST /api/clients/{client_id}/unblock` — `200 OK` / `404 not_found` / `409 invalid_state`.
- `POST /api/clients/{client_id}/revoke` — тело `{"reason": "..."}`; `200 OK` / `404 not_found` / `409 invalid_state` / `422`.
- `POST /api/clients/{client_id}/reissue-secret` — `200 OK`: `{"client_id", "name", "state", "secret"}` с заголовком `Cache-Control: no-store` / `404 not_found` / `409 invalid_state`. Backend не сохраняет и не пишет перевыпущенный секрет в логи.

### Метрики

`GET /metrics` — метрики в формате Prometheus:

- `http_request_duration_seconds` (`method`, `endpoint`, `status`) — количество и длительность HTTP-запросов по шаблону маршрута и коду ответа;
- `admin_login_attempts_total` (`result`: `success`, `invalid_credentials`, `blocked`, `auth_unavailable`) — попытки входа администратора по исходу.

### Формат ошибок

- Отказы сервиса: json-объект `{"code": "<код>", ...}` с соответствующим HTTP-статусом (`401 unauthorized` / `invalid_credentials`, `404 not_found`, `409 invalid_state`, `429 too_many_login_attempts`, `503 auth_unavailable`).
- Ошибки валидации запроса (`422`): json-объект `{"detail": [{"type": ..., "loc": ..., "msg": ...}]}` без повторения присланных значений, чтобы пароли и секреты не попадали в ответы и логи.
