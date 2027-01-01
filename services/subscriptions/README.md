# subscriptions

Сервис подписок: хранит подписки сервисов-пользователей на изменения в файловом хранилище, получает события об изменениях из Kafka, подбирает сработавшие подписки и формирует уведомления с детерминированными id для сервиса-нотифайера, а также обрабатывает поручения сервиса авторизации об отзыве регистрации. Что он должен делать, определяет спецификация: раздел «МИКРОСЕРВИСЫ», пункт 7, и раздел «ПОДПИСКА НА ИЗМЕНЕНИЯ В ФАЙЛОВОМ ХРАНИЛИЩЕ».

Сейчас реализовано (шаг 6.1, подшаги 6.1а–6.1г дорожной карты): каркас сервиса (настройки `SUBSCRIPTIONS_*`, json-логи в stdout, метрики Prometheus на `/metrics`, единая обработка ошибок API без утечки присланных значений, `Dockerfile`, `compose.yaml`), собственный экземпляр PostgreSQL (`subscriptions-db`), миграции Alembic (`subscriptions-migrate`), таблица подписок `subscriptions` с ограничениями инвариантов фильтров, модуль базы данных (`SubscriptionsDatabase` / `PostgresSubscriptionsDatabase`, DTO, ORM-модель, маппер) с отдельным ответом на недоступность PostgreSQL, HTTP API управления подписками сервиса-пользователя (`POST/GET/PUT/DELETE /subscriptions`) с проверкой и NFC-нормализацией фильтров, подбор сработавших подписок по событию об изменении, идемпотентный продьюсер уведомлений в Kafka (`notifications`), фоновый консьюмер событий об изменениях из Kafka (`file-events`) с ручным подтверждением оффсета и внутренний эндпоинт приема поручений сервиса авторизации об отзыве регистрации (`POST /internal/auth-orders`).

## Запуск

Все команды выполняются из этой директории.

Собственным compose (поднимает `subscriptions-db`, применяет миграции в `subscriptions-migrate` и запускает `subscriptions`):

```
docker compose up -d
```

Сервис слушает `http://127.0.0.1:8005`, база — `127.0.0.1:5443`. Если порты заняты, их меняют переменные: `SUBSCRIPTIONS_PUBLISHED_PORT=18005 SUBSCRIPTIONS_DB_PUBLISHED_PORT=15443 docker compose up -d`. Кафки в этом файле нет: сервис стартует без нее, HTTP API подписок и `/metrics` работают, а консьюмер и продьюсер пишут в лог ошибки соединения librdkafka и ждут брокера.

Как python-приложение (при запущенных PostgreSQL и Kafka):

```
SUBSCRIPTIONS_DATABASE_URL=postgresql+psycopg://subscriptions:subscriptions@127.0.0.1:5443/subscriptions \
  uv run alembic upgrade head
SUBSCRIPTIONS_DATABASE_URL=postgresql+psycopg://subscriptions:subscriptions@127.0.0.1:5443/subscriptions \
  SUBSCRIPTIONS_KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092 \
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
| `SUBSCRIPTIONS_KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Брокеры Kafka через запятую |
| `SUBSCRIPTIONS_KAFKA_MAX_MESSAGE_BYTES` | `16777216` | Предел размера сообщения Kafka, 16 МБ. Тот же, что у брокера (`KAFKA_MESSAGE_MAX_BYTES`) |
| `SUBSCRIPTIONS_EVENTS_TOPIC` | `file-events` | Топик событий об изменениях от сервиса доступа (`ACCESS_EVENTS_TOPIC`) |
| `SUBSCRIPTIONS_NOTIFICATIONS_TOPIC` | `notifications` | Топик уведомлений для сервиса-нотифайера |
| `SUBSCRIPTIONS_CONSUMER_GROUP` | `subscriptions` | Группа консьюмеров событий: экземпляры сервиса делят партиции между собой |
| `SUBSCRIPTIONS_HOST` | `127.0.0.1` | Адрес, на котором слушает сервис. В образе `0.0.0.0` |
| `SUBSCRIPTIONS_PORT` | `8000` | Порт, на котором слушает сервис |
| `SUBSCRIPTIONS_LOG_LEVEL` | `INFO` | Уровень логов |

Подставляются в `compose.yaml`: `SUBSCRIPTIONS_DB_PASSWORD` (`subscriptions`), `SUBSCRIPTIONS_PUBLISHED_PORT` (`8005`), `SUBSCRIPTIONS_DB_PUBLISHED_PORT` (`5443`), `SUBSCRIPTIONS_KAFKA_BOOTSTRAP_SERVERS` (`kafka:9092`), `SUBSCRIPTIONS_KAFKA_MAX_MESSAGE_BYTES` (`16777216`), `SUBSCRIPTIONS_LOG_LEVEL` (`INFO`).

## Тесты и проверка стиля

Тесты работают с настоящим PostgreSQL и настоящим брокером Apache Kafka (`tests/test_kafka.py`) через `testcontainers`, поэтому нужен запущенный Docker.

```
uv run pytest
uv run ruff check
uv run ruff format
```

## Устройство

Сервис синхронный: эндпоинты объявлены как `def`, работа с базой данных и клиент Kafka (`confluent-kafka`) синхронные, потому что один и тот же код базы нужен HTTP-запросам и фоновому потоку консьюмера событий, а потоковых передач файлов и WebSocket у сервиса нет. Фоновых задач Celery у сервиса нет.

- `src/subscriptions/settings.py` — настройки из переменных окружения `SUBSCRIPTIONS_*`.
- `src/subscriptions/logs.py` — json-логи в stdout; логи librdkafka идут через тот же форматтер с логгером `subscriptions.kafka`.
- `src/subscriptions/metrics.py` — middleware подсчета запросов по шаблону маршрута и коду ответа, эндпоинт `/metrics`.
- `src/subscriptions/database/` — модуль базы данных: интерфейс `SubscriptionsDatabase`, реализация `PostgresSubscriptionsDatabase` (CRUD подписок владельца, подбор сработавших подписок по событию, удаление всех подписок отозванного и поиск подписок других клиентов, ссылающихся на отозванного по id или имени), DTO (`ChangeType`, `SubscriptionFilters`, `SubscriptionDTO`), ORM-модель `SubscriptionModel`, маппер `SubscriptionMapper`, исключения (`DatabaseUnavailableError`, `SubscriptionNotFoundError`).
- `src/subscriptions/naming.py` — проверка и приведение к Unicode NFC элементов источника (по правилам раздела «ОТПРАВКА ФАЙЛОВ» спецификации), расширения файла и названия сервиса-пользователя в фильтре; построение префиксов источника для подбора с подисточниками.
- `src/subscriptions/matching.py` — собственная модель события об изменении (`ChangeEvent`), модели уведомлений (`FileChangeNotification`, `ClientRevokedNotification`, общая сериализация в формат Kafka), подборщик `EventMatcher` и детерминированный расчет id уведомлений.
- `src/subscriptions/kafka.py` — интерфейс `Producer`, исключение `KafkaSendError` и идемпотентный `KafkaProducer` на `confluent-kafka` с фоновым потоком `poll()`.
- `src/subscriptions/events.py` — фоновый консьюмер `EventConsumer`: читает события из `SUBSCRIPTIONS_EVENTS_TOPIC`, игнорирует незнакомые поля и типы событий, публикует уведомления в `SUBSCRIPTIONS_NOTIFICATIONS_TOPIC` и подтверждает оффсет вручную только после записи всех уведомлений.
- `src/subscriptions/service.py` — `Client`, `SubscriptionsService` (управление подписками владельца) и `RevocationService` (обработка поручений сервиса авторизации об отзыве регистрации).
- `alembic/` — миграции схемы базы данных сервиса (`0001_subscriptions.py`: таблица `subscriptions`, проверочные ограничения на фильтры и индексы по `subscriber_id`, `change_type`, `filter_client_id`, `filter_client_name`).
- `src/subscriptions/api/` — HTTP API управления подписками (`/subscriptions`), внутренний маршрут поручений сервиса авторизации (`POST /internal/auth-orders`) и единые обработчики ошибок (`errors.py`) без повторения присланных значений.
- `src/subscriptions/main.py`, `src/subscriptions/__main__.py` — сборка приложения FastAPI с жизненным циклом консьюмера, пула БД и продьюсера Kafka, точка входа `python -m subscriptions`.

## Контракты

Формат тел — json. Незнакомые поля запросов и сообщений игнорируются.

### Заголовки сервиса-пользователя

Gateway ставит их по ответу сервиса авторизации на проверку bearer-token и удаляет одноименные заголовки из входящего запроса (совпадают с `README.md` сервиса `access`):

| Заголовок | Значение |
|---|---|
| `X-Client-Id` | Идентификатор сервиса-пользователя, UUID |
| `X-Client-Name` | Текущее название сервиса-пользователя в percent-кодировке UTF-8 |
| `X-Client-Token-Expires-At` | Время протухания bearer-token, ISO 8601 с часовым поясом (сервис подписок его не читает) |

Без `X-Client-Id` или `X-Client-Name` любой эндпоинт `/subscriptions` отвечает `422`.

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

### События об изменениях в Kafka (входящий контракт)

Консьюмер читает события из топика `SUBSCRIPTIONS_EVENTS_TOPIC` (`file-events`) в группе `SUBSCRIPTIONS_CONSUMER_GROUP` (`subscriptions`) по контракту сервиса доступа (`services/access/README.md`, раздел «События об изменениях»): `format_version`, `change_type`, `file_id`, `operation_id`, `client_id`, `client_name`, `metadata` (с `metadata.system.source` и `metadata.system.extension`).

- Незнакомые поля игнорируются; `metadata` передается в уведомление целиком.
- Событие с незнакомым `change_type` логируется с уровнем `INFO` и подтверждается без отправки уведомлений.
- Неисправное сообщение логируется с уровнем `ERROR` и подтверждается.
- На каждую сработавшую подписку публикуется одно уведомление типа `file_change`. Оффсет подтверждается вручную только после того, как брокер подтвердил запись всех уведомлений по событию.
- Если PostgreSQL или Kafka недоступны, оффсет не подтверждается, в лог пишется `ERROR` (`operation_id`, `client_id`), консьюмер возвращается к этому же сообщению (`seek`) и повторяет обработку после паузы.

### Уведомления в Kafka (контракт для сервиса-нотифайера)

Уведомления публикуются идемпотентным продьюсером в топик `SUBSCRIPTIONS_NOTIFICATIONS_TOPIC` (`notifications`). Предел размера сообщения — `SUBSCRIPTIONS_KAFKA_MAX_MESSAGE_BYTES` (по умолчанию 16 МБ).

- **Ключ партиционирования:** `subscriber_id` в каноническом виде строчными буквами, UTF-8 — все уведомления одного получателя попадают в одну партицию по порядку.
- **Общая оболочка сообщения** (одинакова для уведомлений об изменениях и служебных уведомлений; незнакомые поля получатель игнорирует):

```json
{
  "format_version": 1,
  "notification_id": "…",
  "subscriber_id": "…",
  "type": "file_change | client_revoked",
  "payload": { … }
}
```

| Поле | Тип | Смысл |
|---|---|---|
| `format_version` | целое | Версия формата сообщения (`1`) |
| `notification_id` | UUID | Детерминированный идентификатор уведомления для дедупликации в `notifier` |
| `subscriber_id` | UUID | Получатель уведомления (идентификатор сервиса-пользователя) |
| `type` | строка | Тип уведомления: `file_change` или `client_revoked` |
| `payload` | объект | Содержимое уведомления, зависящее от `type` |

#### Уведомление об изменении файла (`type: "file_change"`)

`notification_id` = `uuid5(uuid5(NAMESPACE_URL, "media-vault:subscriptions:file-change"), f"{operation_id}:{file_id}:{subscription_id}")`. Повтор события дает те же id.

```json
{
  "format_version": 1,
  "notification_id": "…",
  "subscriber_id": "…",
  "type": "file_change",
  "payload": {
    "subscription_id": "…",
    "change_type": "added",
    "operation_id": "…",
    "file_id": "…",
    "client_id": "…",
    "client_name": "Телеграм-сборщик",
    "metadata": {"system": {…}, "custom": {…}}
  }
}
```

#### Служебное уведомление об отзыве регистрации (`type: "client_revoked"`)

`notification_id` = `uuid5(uuid5(NAMESPACE_URL, "media-vault:subscriptions:client-revoked"), f"{revoked_client_id}:{subscriber_id}")`. Повтор поручения об отзыве дает те же id.

```json
{
  "format_version": 1,
  "notification_id": "…",
  "subscriber_id": "…",
  "type": "client_revoked",
  "payload": {
    "revoked_client_id": "…",
    "revoked_client_name": "telegram-collector",
    "subscriptions": [
      {"subscription_id": "…", "matched_by": "client_id"},
      {"subscription_id": "…", "matched_by": "client_name"}
    ]
  }
}
```

`matched_by` принимает значения `client_id` или `client_name` — по какому фильтру подписка ссылалась на отозванный сервис-пользователь.

### Внутренний прием поручений сервиса авторизации

Маршрут `/internal/*` внутренний: gateway наружу его не открывает, заголовки `X-Client-*` не используются. Контракт совпадает с `services/auth/README.md` (раздел «Исходящие поручения сервисам `subscriptions` и `notifier`»).

`POST /internal/auth-orders`

```json
{
  "order_id": "9f1a4d7e-…",
  "action": "revoke",
  "client_id": "3b2c1a0f-…",
  "client_name": "telegram-collector"
}
```

- Для `action == "revoke"`: удаляет все собственные подписки отозванного (`subscriber_id == client_id`); находит подписки других сервисов-пользователей с фильтром на отозванного по `client_id` или `client_name`; формирует по одному уведомлению `client_revoked` на каждого такого подписчика и отправляет их в топик `SUBSCRIPTIONS_NOTIFICATIONS_TOPIC`. Подписки других сервисов-пользователей не изменяются и не удаляются. Повтор поручения идемпотентен и формирует уведомления с теми же детерминированными `notification_id`.
- Ответы: `204 No Content` — поручение обработано и подтверждено; `422` — невалидное тело или неподдерживаемое значение `action`; `503 {"code": "database_unavailable"}` или `503 {"code": "kafka_unavailable"}` — поручение не подтверждено, сервис авторизации повторит доставку.

### Метрики

`GET /metrics` — метрики в формате Prometheus:

- `http_request_duration_seconds` (`method`, `endpoint`, `status`) — количество и длительность HTTP-запросов по шаблону маршрута и коду ответа.

### Формат ошибок

- Отказы сервиса (`ServiceError`): json-объект `{"code": "<код>", ...}` с соответствующим HTTP-статусом.
- Подписка не найдена или принадлежит другому сервису-пользователю (`404`): `{"code": "not_found"}`.
- PostgreSQL недоступен (`503`): `{"code": "database_unavailable"}` (в лог пишется `ERROR`).
- Kafka недоступна при отправке уведомлений по поручению (`503`): `{"code": "kafka_unavailable"}` (в лог пишется `ERROR` с `order_id` и `client_id`).
- Ошибки валидации запроса (`422`): json-объект `{"detail": [{"type": ..., "loc": ..., "msg": ...}]}` без повторения присланных значений.
