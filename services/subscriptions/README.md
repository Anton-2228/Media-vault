# subscriptions

Сервис подписок: хранит подписки сервисов-пользователей на изменения в файловом хранилище, получает события об изменениях из Kafka, подбирает сработавшие подписки и формирует уведомления с детерминированными id для сервиса-нотифайера, а также обрабатывает поручения сервиса авторизации об отзыве регистрации. Что он должен делать, определяет спецификация: раздел «МИКРОСЕРВИСЫ», пункт 7, и раздел «ПОДПИСКА НА ИЗМЕНЕНИЯ В ФАЙЛОВОМ ХРАНИЛИЩЕ».

Сейчас реализовано (подшаги 6.1а–6.1в дорожной карты): каркас сервиса (настройки `SUBSCRIPTIONS_*`, json-логи в stdout, метрики Prometheus на `/metrics`, единая обработка ошибок API без утечки присланных значений, `Dockerfile`, `compose.yaml`), собственный экземпляр PostgreSQL (`subscriptions-db`), миграции Alembic (`subscriptions-migrate`), таблица подписок `subscriptions` с ограничениями инвариантов фильтров, модуль базы данных (`SubscriptionsDatabase` / `PostgresSubscriptionsDatabase`, DTO, ORM-модель, маппер) с отдельным ответом на недоступность PostgreSQL, HTTP API управления подписками сервиса-пользователя (`POST/GET/PUT/DELETE /subscriptions`) с проверкой и NFC-нормализацией фильтров, подбор сработавших подписок по событию об изменении и детерминированный расчет id уведомления. Консьюмер событий из Kafka, продьюсер уведомлений и обработка поручений сервиса авторизации об отзыве добавляются в подшаге 6.1г.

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
- `src/subscriptions/database/` — модуль базы данных: интерфейс `SubscriptionsDatabase`, реализация `PostgresSubscriptionsDatabase` (создание, чтение, список, обновление, удаление подписок владельца и подбор сработавших подписок по событию), DTO (`ChangeType`, `SubscriptionFilters`, `SubscriptionDTO`), ORM-модель `SubscriptionModel`, маппер `SubscriptionMapper`, исключения (`DatabaseUnavailableError`, `SubscriptionNotFoundError`).
- `src/subscriptions/naming.py` — проверка и приведение к Unicode NFC элементов источника (по правилам раздела «ОТПРАВКА ФАЙЛОВ» спецификации), расширения файла и названия сервиса-пользователя в фильтре; построение префиксов источника для подбора с подисточниками.
- `src/subscriptions/service.py` — `Client` и `SubscriptionsService`: бизнес-логика управления подписками с генерацией случайного UUID и логированием `INFO` (`client_id`, `subscription_id`).
- `src/subscriptions/matching.py` — собственная модель события об изменении (`ChangeEvent`), модель уведомления (`FileChangeNotification`), подборщик `EventMatcher` и детерминированный расчет `notification_id` (UUID v5 из `operation_id`, `file_id`, `subscription_id`).
- `alembic/` — миграции схемы базы данных сервиса (`0001_subscriptions.py`: таблица `subscriptions`, проверочные ограничения на фильтры и индексы по `subscriber_id`, `change_type`, `filter_client_id`, `filter_client_name`).
- `src/subscriptions/api/` — HTTP API управления подписками (`routes.py`, `schemas.py`) и единые обработчики ошибок (`errors.py`) без повторения присланных значений, включая `503 database_unavailable` при недоступности PostgreSQL.
- `src/subscriptions/main.py`, `src/subscriptions/__main__.py` — сборка приложения FastAPI с жизненным циклом пула соединений и точка входа `python -m subscriptions`.

## Контракты

Формат тел — json. Незнакомые поля запроса игнорируются.

### Заголовки сервиса-пользователя

Gateway ставит их по ответу сервиса авторизации на проверку bearer-token и удаляет одноименные заголовки из входящего запроса (совпадают с `README.md` сервиса `access`):

| Заголовок | Значение |
|---|---|
| `X-Client-Id` | Идентификатор сервиса-пользователя, UUID |
| `X-Client-Name` | Текущее название сервиса-пользователя в percent-кодировке UTF-8 |
| `X-Client-Token-Expires-At` | Время протухания bearer-token, ISO 8601 с часовым поясом (сервис подписок его не читает) |

Без `X-Client-Id` или `X-Client-Name` любой эндпоинт управления подписками отвечает `422`.

### Управление подписками

Сервис-пользователь видит, изменяет и удаляет только собственные подписки (`subscriber_id == X-Client-Id`). Обращение к чужой или несуществующей подписке отвечает `404 {"code": "not_found"}`.

| Метод и путь | Тело запроса | Ответ |
|---|---|---|
| `POST /subscriptions` | `{"change_type", "filters"}` (`filters` по умолчанию `{}`) | `201`, созданная подписка со случайным `subscription_id` |
| `GET /subscriptions` | — | `200`, `{"subscriptions": [...]}` от новых к старым |
| `GET /subscriptions/{subscription_id}` | — | `200`, подписка владельца |
| `PUT /subscriptions/{subscription_id}` | `{"change_type", "filters"}` (полная замена параметров) | `200`, обновленная подписка |
| `DELETE /subscriptions/{subscription_id}` | — | `204` без тела |

Поля подписки в запросе и ответе:

| Поле | Тип | Смысл |
|---|---|---|
| `change_type` | строка | Вид изменения: `added`, `replaced`, `metadata_changed`, `deleted` |
| `filters.client_id` | UUID или `null` | Фильтр по идентификатору сервиса-пользователя, выполнившего изменение. Нельзя задавать одновременно с `filters.client_name` |
| `filters.client_name` | строка или `null` | Фильтр по названию сервиса-пользователя на момент изменения (до 128 символов, без управляющих символов). Срабатывает и на нового сервиса-пользователя с тем же названием |
| `filters.source` | список строк или `null` | Источник от 1 до 32 элементов. Проверяется и приводится к Unicode NFC по правилам загрузки (`access`): непустые элементы до 255 байт UTF-8, путь до 2048 байт, без `.`, `..`, `/`, `\`, крайних пробелов, управляющих символов и запрещенных эмодзи. Включает подисточники, не срабатывает на источник с общим началом имени элемента |
| `filters.extension` | строка или `null` | Расширение файла без точки (приводится к NFC, без нулевого байта и одиночных суррогатов). Сравнивается без учета регистра; `""` — только файлы без расширения; `null` — любые файлы |

В ответе `SubscriptionResponse` также присутствуют `subscription_id` (UUID), `created_at` и `updated_at` (ISO 8601 с часовым поясом).

### Подбор подписок и id уведомления

`EventMatcher` принимает событие об изменении по контракту сервиса доступа (`format_version`, `change_type`, `file_id`, `operation_id`, `client_id`, `client_name`, `metadata` с `metadata.system.source` и `metadata.system.extension`; незнакомые поля игнорируются, `metadata` передается в уведомление целиком) и формирует по одному `FileChangeNotification` (`type: "file_change"`) на каждую сработавшую подписку.

`notification_id` вычисляется детерминированно как UUID v5 в пространстве `uuid5(NAMESPACE_URL, "media-vault:subscriptions:file-change")` от строки `f"{operation_id}:{file_id}:{subscription_id}"`. Повтор того же события дает те же id уведомлений.

### Метрики

`GET /metrics` — метрики в формате Prometheus:

- `http_request_duration_seconds` (`method`, `endpoint`, `status`) — количество и длительность HTTP-запросов по шаблону маршрута и коду ответа.

### Формат ошибок

- Отказы сервиса (`ServiceError`): json-объект `{"code": "<код>", ...}` с соответствующим HTTP-статусом.
- Подписка не найдена или принадлежит другому сервису-пользователю (`404`): `{"code": "not_found"}`.
- PostgreSQL недоступен (`503`): `{"code": "database_unavailable"}` (в лог пишется `ERROR`).
- Ошибки валидации запроса (`422`): json-объект `{"detail": [{"type": ..., "loc": ..., "msg": ...}]}` без повторения присланных значений.
