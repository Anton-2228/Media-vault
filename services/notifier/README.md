# notifier

Сервис-нотифайер: получает уведомления от сервиса подписок через Kafka, хранит их вместе с расписанием ретраев в собственном экземпляре PostgreSQL, доставляет сервисам-пользователям по WebSocket с подтверждением получения, координирует экземпляры через Redis pub/sub и обрабатывает поручения сервиса авторизации о блокировке и отзыве регистрации. Что он должен делать, определяет спецификация: раздел «МИКРОСЕРВИСЫ», пункт 8, и раздел «ДОСТАВКА УВЕДОМЛЕНИЙ».

Сейчас реализовано (подшаги 6.2а–6.2в дорожной карты): асинхронный каркас сервиса (настройки `NOTIFIER_*`, json-логи в stdout, метрики Prometheus на `/metrics`, единая обработка ошибок API без утечки присланных значений, `Dockerfile`, `compose.yaml`), собственный экземпляр PostgreSQL (`notifier-db`), миграции Alembic (`notifier-migrate`), таблица уведомлений `notifications` с расписанием ретраев и ограничениями инвариантов, синхронный модуль базы данных (`NotifierDatabase` / `PostgresNotifierDatabase`, DTO, ORM-модель, маппер) с отдельным ответом на недоступность PostgreSQL, атомарные операции взятия уведомлений в отправку, подтверждения доставки и сброса расписания ретраев, экспоненциальная политика ретраев (`RetryPolicy`: 1 мин, 2 мин, 4 мин, ...), отправитель сигналов Redis pub/sub (`SignalPublisher` / `RedisSignalPublisher`) и фоновый консьюмер уведомлений из Kafka (`NotificationConsumer`) с идемпотентной вставкой и ручным подтверждением оффсета. WebSocket-соединения с подпиской на сигналы Redis, приложение Celery, метрики уведомлений и прием поручений сервиса авторизации добавляются в подшагах 6.2г и 6.2д.

## Запуск

Все команды выполняются из этой директории.

Собственным compose (поднимает `notifier-db`, применяет миграции в `notifier-migrate` и запускает `notifier`):

```
docker compose up -d
```

Сервис слушает `http://127.0.0.1:8006`, база — `127.0.0.1:5444`. Если порты заняты, их меняют переменные: `NOTIFIER_PUBLISHED_PORT=18006 NOTIFIER_DB_PUBLISHED_PORT=15444 docker compose up -d`. Кафки и Redis в этом файле нет: сервис стартует без них, `/metrics` отвечает, а консьюмер пишет в лог ошибки соединения librdkafka и ждет брокера.

Как python-приложение (при запущенных PostgreSQL, Kafka и Redis):

```
NOTIFIER_DATABASE_URL=postgresql+psycopg://notifier:notifier@127.0.0.1:5444/notifier \
  uv run alembic upgrade head
NOTIFIER_DATABASE_URL=postgresql+psycopg://notifier:notifier@127.0.0.1:5444/notifier \
  NOTIFIER_KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092 \
  NOTIFIER_REDIS_URL=redis://127.0.0.1:6379/2 \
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
| `NOTIFIER_KAFKA_BOOTSTRAP_SERVERS` | `kafka:9092` | Брокеры Kafka через запятую |
| `NOTIFIER_KAFKA_MAX_MESSAGE_BYTES` | `16777216` | Предел размера сообщения Kafka, 16 МБ. Тот же, что у брокера (`KAFKA_MESSAGE_MAX_BYTES`) |
| `NOTIFIER_NOTIFICATIONS_TOPIC` | `notifications` | Топик уведомлений от сервиса подписок (`SUBSCRIPTIONS_NOTIFICATIONS_TOPIC`) |
| `NOTIFIER_CONSUMER_GROUP` | `notifier` | Группа консьюмеров уведомлений: экземпляры сервиса делят партиции между собой |
| `NOTIFIER_REDIS_URL` | `redis://redis:6379/2` | Адрес Redis для сигналов pub/sub (и Celery в 6.2д; база 2) |
| `NOTIFIER_REDIS_TIMEOUT` | `2.0` | Таймаут подключения и публикации сигнала в Redis, секунды |
| `NOTIFIER_RETRY_INITIAL_INTERVAL_SECONDS` | `60` | Начальный интервал ретрая (первый повтор после неудачной попытки), секунды |
| `NOTIFIER_HOST` | `127.0.0.1` | Адрес, на котором слушает сервис. В образе `0.0.0.0` |
| `NOTIFIER_PORT` | `8000` | Порт, на котором слушает сервис |
| `NOTIFIER_LOG_LEVEL` | `INFO` | Уровень логов |

Подставляются в `compose.yaml`: `NOTIFIER_DB_PASSWORD` (`notifier`), `NOTIFIER_PUBLISHED_PORT` (`8006`), `NOTIFIER_DB_PUBLISHED_PORT` (`5444`), `NOTIFIER_KAFKA_BOOTSTRAP_SERVERS` (`kafka:9092`), `NOTIFIER_KAFKA_MAX_MESSAGE_BYTES` (`16777216`), `NOTIFIER_REDIS_URL` (`redis://redis:6379/2`), `NOTIFIER_RETRY_INITIAL_INTERVAL_SECONDS` (`60`), `NOTIFIER_LOG_LEVEL` (`INFO`).

## Тесты и проверка стиля

Тесты работают с настоящими PostgreSQL, Apache Kafka и Redis через `testcontainers`, поэтому нужен запущенный Docker.

```
uv run pytest
uv run ruff check
uv run ruff format
```

## Устройство

Сервис асинхронный: эндпоинты и обработчики ошибок объявлены как `async def`, потому что сервису предстоят долгоживущие WebSocket-соединения и подписка на каналы Redis pub/sub. Модуль базы данных (`src/notifier/database/`) и отправитель сигналов (`src/notifier/signals.py`) синхронные, чтобы задачи Celery и фоновый консьюмер Kafka вызывали их напрямую, а асинхронные обработчики FastAPI и WebSocket выносят их вызовы в поток (`asyncio.to_thread`), не блокируя цикл событий.

- `src/notifier/settings.py` — настройки из переменных окружения `NOTIFIER_*`.
- `src/notifier/logs.py` — json-логи в stdout; логи librdkafka идут через тот же форматтер с логгером `notifier.kafka`.
- `src/notifier/metrics.py` — middleware подсчета HTTP-запросов по шаблону маршрута и коду ответа, эндпоинт `/metrics`.
- `src/notifier/database/` — модуль базы данных: интерфейс `NotifierDatabase`, реализация `PostgresNotifierDatabase` (включая идемпотентную вставку `insert_notification_if_absent`, однозапросное взятие в отправку `claim_due_notifications` с `FOR UPDATE SKIP LOCKED`, условное подтверждение `acknowledge_notification` и однозапросный сброс расписания `reset_retry_schedule`), DTO (`NotificationState`, `NotificationDTO`), ORM-модель `NotificationModel`, маппер `NotificationMapper`, исключения (`DatabaseUnavailableError`, `NotificationNotFoundError`).
- `src/notifier/delivery.py` — экспоненциальная политика ретраев `RetryPolicy`, собственная модель входящего уведомления `IncomingNotification` и сервис доставки `NotificationDeliveryService`.
- `src/notifier/signals.py` — интерфейс `SignalPublisher`, исключение `SignalPublishError`, синхронный `RedisSignalPublisher` и имена каналов Redis pub/sub.
- `src/notifier/consumer.py` — фоновый консьюмер `NotificationConsumer`: читает уведомления из `NOTIFIER_NOTIFICATIONS_TOPIC`, идемпотентно сохраняет их в PostgreSQL, подтверждает оффсет вручную после вставки и публикует сигнал в Redis pub/sub.
- `alembic/` — миграции схемы базы данных сервиса (`0001_notifications.py`: таблица `notifications`, проверочные ограничения на `type`, `payload`, `state`, `retry_interval_seconds` и индексы для взятия в отправку, рассылки сигналов, истечения недельного срока и метрик по состояниям).
- `src/notifier/api/errors.py` — `ServiceError` и единые асинхронные обработчики ошибок API без повторения присланных значений, включая `503 database_unavailable` при недоступности PostgreSQL.
- `src/notifier/main.py`, `src/notifier/__main__.py` — сборка приложения FastAPI с жизненным циклом консьюмера Kafka, пула БД и клиента Redis, точка входа `python -m notifier`.

## Контракты

### Входящие уведомления из Kafka

Консьюмер читает сообщения из топика `NOTIFIER_NOTIFICATIONS_TOPIC` (`notifications`) в группе `NOTIFIER_CONSUMER_GROUP` (`notifier`) по контракту сервиса подписок (`services/subscriptions/README.md`, раздел «Уведомления в Kafka»): `format_version`, `notification_id`, `subscriber_id`, `type`, `payload`.

- Уведомления об изменениях (`file_change`), служебные (`client_revoked`) и любые будущие типы с непустой строкой `type` и json-объектом `payload` обрабатываются одинаково; незнакомые поля игнорируются.
- Вставка идет через `ON CONFLICT (id) DO NOTHING`: повтор сообщения с тем же `notification_id` не создает второго уведомления.
- Оффсет подтверждается вручную сразу после вставки в PostgreSQL, и только затем отправляется сигнал в Redis pub/sub.
- При недоступном PostgreSQL оффсет не подтверждается, пишется `ERROR`, консьюмер возвращается к сообщению (`seek`) и повторяет после паузы.
- При недоступном Redis уведомление остается сохраненным, оффсет уже подтвержден, пишется `WARNING`: сигнал разошлет периодическая задача Celery (подшаг 6.2д).
- Неисправное сообщение логируется с уровнем `ERROR` и подтверждается.

### Сигналы Redis pub/sub между экземплярами

В сообщении каждого канала передается только канонический UUID сервиса-пользователя (`str(subscriber_id)` в нижнем регистре, UTF-8).

| Канал | Назначение |
|---|---|
| `notifier:notifications-ready` | У сервиса-пользователя есть уведомления к отправке |
| `notifier:close-connections` | Закрыть все WebSocket-соединения сервиса-пользователя |

### Политика ретраев

- При сохранении уведомления `next_attempt_at = received_at` (доступно к отправке сразу), `retry_interval_seconds = NOTIFIER_RETRY_INITIAL_INTERVAL_SECONDS` (по умолчанию `60`).
- Пока уведомление никто не берет в отправку, `next_attempt_at` и `retry_interval_seconds` не меняются.
- Однозапросное взятие в отправку (`claim_due_notifications`) выбирает ожидающие уведомления получателя с `next_attempt_at <= now` (`FOR UPDATE SKIP LOCKED`) и тем же `UPDATE` ставит `next_attempt_at = now + retry_interval_seconds` и `retry_interval_seconds = retry_interval_seconds * 2` (1 мин, 2 мин, 4 мин, ...).
- Подтверждение (`acknowledge_notification`) переводит запись в `delivered`, только если она принадлежит получателю и находится в `pending`; для уже `delivered`, `cancelled` или `undelivered` ничего не меняет.
- Сброс расписания (`reset_retry_schedule`) одним запросом ставит всем `pending`-уведомлениям получателя `next_attempt_at = now` и `retry_interval_seconds = NOTIFIER_RETRY_INITIAL_INTERVAL_SECONDS`, не изменяя `received_at`.

### Метрики

`GET /metrics` — метрики в формате Prometheus:

- `http_request_duration_seconds` (`method`, `endpoint`, `status`) — количество и длительность HTTP-запросов по шаблону маршрута и коду ответа.

### Формат ошибок

- Отказы сервиса (`ServiceError`): json-объект `{"code": "<код>", ...}` с соответствующим HTTP-статусом.
- Уведомление не найдено (`404`): `{"code": "not_found"}`.
- PostgreSQL недоступен (`503`): `{"code": "database_unavailable"}` (в лог пишется `ERROR`).
- Ошибки валидации запроса (`422`): json-объект `{"detail": [{"type": ..., "loc": ..., "msg": ...}]}` без повторения присланных значений.
