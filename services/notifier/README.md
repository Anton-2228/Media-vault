# notifier

Сервис-нотифайер: получает уведомления от сервиса подписок через Kafka, хранит их вместе с расписанием ретраев в собственном экземпляре PostgreSQL, доставляет сервисам-пользователям по WebSocket с подтверждением получения, координирует экземпляры через Redis pub/sub, выполняет периодические задачи через Celery и обрабатывает поручения сервиса авторизации о блокировке и отзыве регистрации. Что он должен делать, определяет спецификация: раздел «МИКРОСЕРВИСЫ», пункт 8, и раздел «ДОСТАВКА УВЕДОМЛЕНИЙ».

Сейчас реализовано (шаг 6.2 дорожной карты целиком, подшаги 6.2а–6.2д): асинхронный каркас сервиса (настройки `NOTIFIER_*`, json-логи в stdout, метрики Prometheus на `/metrics`, единая обработка ошибок API без утечки присланных значений, `Dockerfile`, `compose.yaml`), собственный экземпляр PostgreSQL (`notifier-db`), миграции Alembic (`notifier-migrate`), таблица уведомлений `notifications` с расписанием ретраев, счетчиком попыток и ограничениями инвариантов, синхронный модуль базы данных (`NotifierDatabase` / `PostgresNotifierDatabase`, DTO, ORM-модель, маппер) с отдельным ответом на недоступность PostgreSQL, атомарные операции взятия уведомлений в отправку, подтверждения доставки, сброса расписания, отмены и истечения недельного срока, экспоненциальная политика ретраев (`RetryPolicy`: 1 мин, 2 мин, 4 мин, ...), отправитель и асинхронный подписчик сигналов Redis pub/sub (`SignalPublisher` / `RedisSignalPublisher`, `SignalSubscriber` / `RedisSignalSubscriber`), фоновый консьюмер уведомлений из Kafka (`NotificationConsumer`) с идемпотентной вставкой и ручным подтверждением оффсета, реестр WebSocket-соединений экземпляра (`ConnectionHub`) и WebSocket-эндпоинт `/ws/notifications`, внутренний эндпоинт приема поручений сервиса авторизации (`POST /internal/auth-orders`), приложение Celery (`notifier-worker`, `notifier-beat`) для рассылки сигналов порциями и перевода просроченных уведомлений старше недели в `undelivered`, а также метрики уведомлений по состояниям, ретраев, недоставленных уведомлений и открытых соединений.

## Запуск

Все команды выполняются из этой директории.

Собственным compose (поднимает `notifier-db`, применяет миграции в `notifier-migrate` и запускает `notifier`, `notifier-worker` и `notifier-beat`):

```
docker compose up -d
```

Сервис слушает `http://127.0.0.1:8006`, база — `127.0.0.1:5444`. Если порты заняты, их меняют переменные: `NOTIFIER_PUBLISHED_PORT=18006 NOTIFIER_DB_PUBLISHED_PORT=15444 docker compose up -d`. Кафки и Redis в этом файле нет: `notifier`, `notifier-worker` и `notifier-beat` стартуют без них, `/metrics` отвечает, консьюмер ждет Kafka, а подписчик Redis и процессы Celery ждут появления Redis (до установки подписки новые WebSocket-соединения отклоняются с `503`).

Как python-приложение (при запущенных PostgreSQL, Kafka и Redis):

```
NOTIFIER_DATABASE_URL=postgresql+psycopg://notifier:notifier@127.0.0.1:5444/notifier \
  uv run alembic upgrade head
NOTIFIER_DATABASE_URL=postgresql+psycopg://notifier:notifier@127.0.0.1:5444/notifier \
  NOTIFIER_KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092 \
  NOTIFIER_REDIS_URL=redis://127.0.0.1:6379/2 \
  uv run python -m notifier
```

Воркер Celery и beat (при запущенных PostgreSQL и Redis):

```
NOTIFIER_DATABASE_URL=postgresql+psycopg://notifier:notifier@127.0.0.1:5444/notifier \
  NOTIFIER_REDIS_URL=redis://127.0.0.1:6379/2 \
  uv run celery -A notifier.worker --quiet worker
NOTIFIER_REDIS_URL=redis://127.0.0.1:6379/2 \
  uv run celery -A notifier.beat --quiet beat --schedule /tmp/celerybeat-schedule
```

По умолчанию HTTP-сервис (и сервер метрик воркера) слушает `http://127.0.0.1:8000`.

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
| `NOTIFIER_REDIS_URL` | `redis://redis:6379/2` | Адрес Redis для сигналов pub/sub и брокера Celery (база 2, см. `services/redis/README.md`) |
| `NOTIFIER_REDIS_TIMEOUT` | `2.0` | Таймаут подключения, публикации сигнала и ожидания `PONG` в Redis, секунды |
| `NOTIFIER_REDIS_HEALTH_CHECK_INTERVAL` | `5.0` | Интервал активной проверки подписки Redis pub/sub командой `PING`, секунды |
| `NOTIFIER_REDIS_RECONNECT_DELAY` | `1.0` | Пауза перед повторной попыткой подписки на Redis после обрыва, секунды |
| `NOTIFIER_RETRY_INITIAL_INTERVAL_SECONDS` | `60` | Начальный интервал ретрая (первый повтор после неудачной попытки), секунды |
| `NOTIFIER_MAX_DELIVERY_DURATION_SECONDS` | `604800` | Общий срок доставки от получения уведомления до перевода в `undelivered` (7 суток), секунды |
| `NOTIFIER_SIGNAL_CHECK_INTERVAL` | `10` | Интервал периодической задачи рассылки сигналов по получателям с наступившей попыткой, секунды |
| `NOTIFIER_EXPIRE_CHECK_INTERVAL` | `60` | Интервал периодической задачи перевода просроченных уведомлений в `undelivered`, секунды |
| `NOTIFIER_SIGNAL_BATCH_SIZE` | `100` | Размер порции сервисов-пользователей за один запрос в задаче рассылки сигналов |
| `NOTIFIER_EXPIRE_BATCH_SIZE` | `100` | Размер порции уведомлений за один запрос в задаче истечения срока доставки |
| `NOTIFIER_MAX_CONNECTIONS_PER_CLIENT` | `10` | Максимум одновременных WebSocket-соединений одного сервиса-пользователя на экземпляр |
| `NOTIFIER_WS_MAX_MESSAGE_BYTES` | `4096` | Предел размера входящего WebSocket-сообщения от сервиса-пользователя (4 КБ) |
| `NOTIFIER_HOST` | `127.0.0.1` | Адрес, на котором слушает сервис (и сервер метрик воркера Celery). В образе `0.0.0.0` |
| `NOTIFIER_PORT` | `8000` | Порт, на котором слушает сервис (и сервер метрик воркера Celery) |
| `NOTIFIER_LOG_LEVEL` | `INFO` | Уровень логов |

Подставляются в `compose.yaml`: `NOTIFIER_DB_PASSWORD` (`notifier`), `NOTIFIER_PUBLISHED_PORT` (`8006`), `NOTIFIER_DB_PUBLISHED_PORT` (`5444`), `NOTIFIER_KAFKA_BOOTSTRAP_SERVERS` (`kafka:9092`), `NOTIFIER_KAFKA_MAX_MESSAGE_BYTES` (`16777216`), `NOTIFIER_REDIS_URL` (`redis://redis:6379/2`), `NOTIFIER_RETRY_INITIAL_INTERVAL_SECONDS` (`60`), `NOTIFIER_MAX_DELIVERY_DURATION_SECONDS` (`604800`), `NOTIFIER_SIGNAL_CHECK_INTERVAL` (`10`), `NOTIFIER_EXPIRE_CHECK_INTERVAL` (`60`), `NOTIFIER_SIGNAL_BATCH_SIZE` (`100`), `NOTIFIER_EXPIRE_BATCH_SIZE` (`100`), `NOTIFIER_MAX_CONNECTIONS_PER_CLIENT` (`10`), `NOTIFIER_WS_MAX_MESSAGE_BYTES` (`4096`), `NOTIFIER_LOG_LEVEL` (`INFO`).

## Тесты и проверка стиля

Тесты работают с настоящими PostgreSQL, Apache Kafka и Redis через `testcontainers`, поэтому нужен запущенный Docker.

```
uv run pytest
uv run ruff check
uv run ruff format
```

## Устройство

Сервис асинхронный: эндпоинты и обработчики ошибок объявлены как `async def`, потому что сервису предстоят долгоживущие WebSocket-соединения и подписка на каналы Redis pub/sub. Модуль базы данных (`src/notifier/database/`) и отправитель сигналов (`src/notifier/signals.py`) синхронные, чтобы задачи Celery и фоновый консьюмер Kafka вызывали их напрямую, а асинхронные обработчики FastAPI и WebSocket выносят их вызовы в поток (`asyncio.to_thread`), не блокируя цикл событий.

- `src/notifier/settings.py` — настройки из переменных окружения `NOTIFIER_*` (`CelerySettings`, `WorkerSettings`, `Settings`).
- `src/notifier/logs.py` — json-логи в stdout; логи librdkafka идут через тот же форматтер с логгером `notifier.kafka`.
- `src/notifier/metrics.py` — middleware подсчета HTTP-запросов, счетчики/датчики уведомлений и соединений, асинхронный обработчик `/metrics` с обновлением состояний из БД.
- `src/notifier/database/` — модуль базы данных: интерфейс `NotifierDatabase`, реализация `PostgresNotifierDatabase` (`insert_notification_if_absent`, `claim_due_notifications` с `FOR UPDATE SKIP LOCKED`, `acknowledge_notification`, `reset_retry_schedule`, `list_due_subscribers`, `expire_old_notifications`, `cancel_pending_notifications`, `count_notifications_by_state`), DTO (`NotificationState`, `NotificationDTO`), ORM-модель `NotificationModel`, маппер `NotificationMapper`, исключения (`DatabaseUnavailableError`, `NotificationNotFoundError`).
- `src/notifier/delivery.py` — экспоненциальная политика ретраев `RetryPolicy`, собственная модель входящего уведомления `IncomingNotification` и сервис доставки `NotificationDeliveryService`.
- `src/notifier/orders.py` — обработка исходящих поручений сервиса авторизации (`AuthOrderAction`, `AuthOrderService`).
- `src/notifier/signals.py` — интерфейсы `SignalPublisher`, `SignalHandler`, `SignalSubscriber`, синхронный отправитель `RedisSignalPublisher`, асинхронный подписчик `RedisSignalSubscriber` (без скрытых автоповторов, с подтверждением подписки на оба канала и проверкой `PING`/`PONG`) и имена каналов Redis pub/sub.
- `src/notifier/connections.py` — реестр WebSocket-соединений экземпляра (`ClientConnection`, `ConnectionHub`): лимит соединений на клиента, round-robin отправка взятых уведомлений в одно из соединений, подсчет открытых соединений и ретраев, пропуск сигналов для неподключенных клиентов, закрытие соединений клиента по сигналу и закрытие всех соединений при потере подписки на Redis.
- `src/notifier/consumer.py` — фоновый консьюмер `NotificationConsumer`: читает уведомления из `NOTIFIER_NOTIFICATIONS_TOPIC`, идемпотентно сохраняет их в PostgreSQL, подтверждает оффсет вручную после вставки и публикует сигнал в Redis pub/sub.
- `src/notifier/tasks.py`, `src/notifier/worker.py`, `src/notifier/beat.py` — приложение Celery (очередь `notifier`, `acks_late`, пул потоков), периодические задачи `notifier.signal_due_notifications` (рассылка сигналов порциями) и `notifier.expire_old_notifications` (недельный срок доставки → `undelivered`, `ERROR`, метрика), сервер метрик воркера.
- `alembic/` — миграции схемы базы данных сервиса (`0001_notifications.py`, `0002_notification_attempts.py`).
- `src/notifier/api/websocket.py` — WebSocket-эндпоинт `/ws/notifications`: чтение заголовков gateway (`X-Client-Id`, `X-Client-Token-Expires-At`), таймер закрытия по протуханию токена, сброс расписания и немедленная отправка при подключении, прием подтверждений в пределах 4 КБ.
- `src/notifier/api/internal.py` — внутренний эндпоинт `POST /internal/auth-orders` для поручений сервиса авторизации.
- `src/notifier/api/errors.py` — `ServiceError` и единые асинхронные обработчики ошибок API без повторения присланных значений, включая `503 database_unavailable` и `503 signal_channel_unavailable`.
- `src/notifier/main.py`, `src/notifier/__main__.py` — сборка приложения FastAPI с жизненным циклом подписчика Redis, консьюмера Kafka, реестра соединений, пула БД и отправителя Redis, точка входа `python -m notifier` с `ws_max_size`.

## Контракты

### Входящие уведомления из Kafka

Консьюмер читает сообщения из топика `NOTIFIER_NOTIFICATIONS_TOPIC` (`notifications`) в группе `NOTIFIER_CONSUMER_GROUP` (`notifier`) по контракту сервиса подписок (`services/subscriptions/README.md`, раздел «Уведомления в Kafka»): `format_version`, `notification_id`, `subscriber_id`, `type`, `payload`.

- Уведомления об изменениях (`file_change`), служебные (`client_revoked`) и любые будущие типы с непустой строкой `type` и json-объектом `payload` обрабатываются одинаково; незнакомые поля игнорируются.
- Вставка идет через `ON CONFLICT (id) DO NOTHING`: повтор сообщения с тем же `notification_id` не создает второго уведомления.
- Оффсет подтверждается вручную сразу после вставки в PostgreSQL, и только затем отправляется сигнал в Redis pub/sub.
- При недоступном PostgreSQL оффсет не подтверждается, пишется `ERROR`, консьюмер возвращается к сообщению (`seek`) и повторяет после паузы.
- При недоступном Redis уведомление остается сохраненным, оффсет уже подтвержден, пишется `WARNING`: сигнал разошлет периодическая задача Celery `notifier.signal_due_notifications`.
- Неисправное сообщение логируется с уровнем `ERROR` и подтверждается.

### Прием поручений сервиса авторизации

Внутренний эндпоинт: `POST /internal/auth-orders` (контракт из `services/auth/README.md`, раздел «Исходящие поручения сервисам `subscriptions` и `notifier`»).

Тело запроса (незнакомые поля игнорируются):

```json
{
  "order_id": "9f1a4d7e-...",
  "action": "revoke",
  "client_id": "3b2c1a0f-...",
  "client_name": "telegram-collector"
}
```

Поддерживаемые значения `action`:

- `"block"` — отправляет сигнал `notifier:close-connections` всем экземплярам, закрывая открытые WebSocket-соединения заблокированного сервиса-пользователя; его ожидающие уведомления не отменяются.
- `"revoke"` — одним запросом переводит все ожидающие (`pending`) уведомления сервиса-пользователя в состояние `cancelled` (не трогая конечные состояния и других получателей), затем отправляет сигнал `notifier:close-connections` всем экземплярам.

Ответы:

- `204 No Content` — поручение выполнено и сигнал успешно отправлен в Redis. Повтор поручения идемпотентен.
- `422 Unprocessable Content` — невалидные поля или неподдерживаемое `action`.
- `503 Service Unavailable` `{"code": "signal_channel_unavailable"}` — Redis недоступен при отправке сигнала `close-connections`; поручение не подтверждено и будет повторено сервисом авторизации.
- `503 Service Unavailable` `{"code": "database_unavailable"}` — PostgreSQL недоступен при отмене уведомлений; поручение не подтверждено.

### Сигналы Redis pub/sub между экземплярами

В сообщении каждого канала передается только канонический UUID сервиса-пользователя (`str(subscriber_id)` в нижнем регистре, UTF-8).

| Канал | Назначение |
|---|---|
| `notifier:notifications-ready` | У сервиса-пользователя есть уведомления к отправке. Экземпляры без его открытых соединений сигнал пропускают |
| `notifier:close-connections` | Закрыть все WebSocket-соединения сервиса-пользователя на каждом экземпляре (`code=4003`) |

Каждый экземпляр подписывается на оба канала при старте. Если подписка на Redis потеряна (обрыв TCP, `UNSUBSCRIBE` или таймаут `PING`/`PONG`), экземпляр немедленно закрывает все открытые WebSocket-соединения (`code=1013`, `signal_channel_unavailable`) и отклоняет новые (`503 signal_channel_unavailable`) до восстановления подписки на оба канала.

### WebSocket доставки уведомлений

Эндпоинт: `GET /ws/notifications` (WebSocket upgrade, проксируется gateway после проверки bearer-token в `auth`).

Обязательные заголовки от gateway (имена согласованы с `services/auth/README.md`):

| Заголовок | Значение |
|---|---|
| `X-Client-Id` | Идентификатор сервиса-пользователя, UUID |
| `X-Client-Token-Expires-At` | Время протухания bearer-token, ISO 8601 с часовым поясом (например, `2026-12-28T23:00:00Z`) |

Отклонение рукопожатия до `accept()` (HTTP-ответ с телом `{"code": ...}` при поддержке расширения `websocket.http.response`, иначе закрытие WebSocket):

- `422 {"code": "invalid_headers"}` (`1008`) — отсутствует или невалиден `X-Client-Id` / `X-Client-Token-Expires-At` (в том числе дата без часового пояса).
- `401 {"code": "token_expired"}` (`4001`) — токен уже протух к моменту рукопожатия.
- `503 {"code": "signal_channel_unavailable"}` (`1013`) — подписка экземпляра на Redis pub/sub неактивна.
- `429 {"code": "too_many_connections"}` (`4008`) — превышен лимит `NOTIFIER_MAX_CONNECTIONS_PER_CLIENT` (по умолчанию `10`) соединений этого сервиса-пользователя на данном экземпляре.

Коды закрытия открытого соединения:

- `4001` (`token_expired`) — наступило время `X-Client-Token-Expires-At`; сервис-пользователь получает новый токен и переподключается.
- `4003` (`client_closed`) — пришел сигнал `notifier:close-connections` (блокировка или отзыв регистрации).
- `1009` (`message_too_big`) — входящее сообщение сервиса-пользователя превысило `NOTIFIER_WS_MAX_MESSAGE_BYTES` (по умолчанию 4096 байт UTF-8).
- `1003` (`unsupported_data`) — получен бинарный кадр вместо текстового json.
- `1011` (`database_unavailable`) — PostgreSQL недоступен при сбросе расписания на подключении.
- `1013` (`signal_channel_unavailable`) — потеряна подписка экземпляра на каналы Redis pub/sub.
- `1001` (`server_shutdown`) — плановая остановка экземпляра.

Поведение при подключении: после `accept()` экземпляр одним запросом сбрасывает расписание ретраев всех ожидающих уведомлений сервиса-пользователя (`next_attempt_at = now`, `retry_interval_seconds = initial`, `received_at` не меняется) и сразу берет их в отправку. При нескольких соединениях одного клиента уведомление уходит ровно в одно из них (round-robin); при нескольких экземплярах с соединениями одного клиента каждое уведомление берется в отправку и отправляется ровно одним экземпляром.

#### Формат уведомления (сервер → сервис-пользователь)

Текстовый json-кадр:

```json
{
  "notification_id": "550e8400-e29b-41d4-a716-446655440000",
  "type": "file_change",
  "received_at": "2026-12-28T20:00:00Z",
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

Для служебных уведомлений (`type: "client_revoked"`) и будущих типов оболочка та же; сервис-пользователь должен быть готов к повторной доставке и различать повторы по `notification_id`.

#### Формат подтверждения (сервис-пользователь → сервер)

Текстовый json-кадр не больше `NOTIFIER_WS_MAX_MESSAGE_BYTES` (4 КБ). Незнакомые поля игнорируются; битый json в пределах лимита логируется как `WARNING` (без вывода присланного содержимого) и игнорируется:

```json
{
  "notification_id": "550e8400-e29b-41d4-a716-446655440000"
}
```

Подтверждение переводит уведомление в `delivered`, только если оно принадлежит этому сервису-пользователю и все еще находится в `pending`.

### Политика ретраев и срок доставки

- При сохранении уведомления `next_attempt_at = received_at` (доступно к отправке сразу), `retry_interval_seconds = NOTIFIER_RETRY_INITIAL_INTERVAL_SECONDS` (по умолчанию `60`), `attempts = 0`.
- Пока уведомление никто не берет в отправку, `next_attempt_at`, `retry_interval_seconds` и `attempts` не меняются.
- Однозапросное взятие в отправку (`claim_due_notifications`) выбирает ожидающие уведомления получателя с `next_attempt_at <= now` (`FOR UPDATE SKIP LOCKED`) и тем же `UPDATE` ставит `next_attempt_at = now + retry_interval_seconds`, `retry_interval_seconds = retry_interval_seconds * 2` (1 мин, 2 мин, 4 мин, ...) и `attempts = attempts + 1`.
- Подтверждение (`acknowledge_notification`) переводит запись в `delivered`, только если она принадлежит получателю и находится в `pending`; для уже `delivered`, `cancelled` или `undelivered` ничего не меняет.
- Сброс расписания (`reset_retry_schedule`) одним запросом ставит всем `pending`-уведомлениям получателя `next_attempt_at = now` и `retry_interval_seconds = NOTIFIER_RETRY_INITIAL_INTERVAL_SECONDS`, не изменяя `received_at` и `attempts`.
- Общий срок доставки от `received_at` ограничен `NOTIFIER_MAX_DELIVERY_DURATION_SECONDS` (по умолчанию неделя — `604800` с). Задача Celery `notifier.expire_old_notifications` порциями переводит просроченные `pending`-уведомления в `undelivered`, пишет `ERROR` с `client_id` и `notification_id` (и `operation_id`, если есть) и увеличивает `notifier_notifications_undelivered_total`. Запись остается в таблице, в отправку больше не берется.

### Метрики

`GET /metrics` — метрики в формате Prometheus (продолжает отвечать `200 OK` даже при недоступности БД); `notifier-worker` дополнительно отдает метрики задач на своем `NOTIFIER_HOST:NOTIFIER_PORT`:

- `http_request_duration_seconds` (`method`, `endpoint`, `status`) — количество и длительность HTTP-запросов по шаблону маршрута и коду ответа;
- `notifier_notifications` (`state`) — текущее количество уведомлений в каждом состоянии (`pending`, `delivered`, `undelivered`, `cancelled`);
- `notifier_notification_retries_total` — количество повторных отправок уведомлений (вторая и последующие попытки);
- `notifier_notifications_undelivered_total` — количество уведомлений, переведенных в `undelivered` по истечении срока доставки;
- `notifier_open_connections` — количество открытых WebSocket-соединений на этом экземпляре.

### Формат ошибок

- Отказы сервиса (`ServiceError`): json-объект `{"code": "<код>", ...}` с соответствующим HTTP-статусом.
- Уведомление не найдено (`404`): `{"code": "not_found"}`.
- PostgreSQL недоступен (`503`): `{"code": "database_unavailable"}` (в лог пишется `ERROR`).
- Redis недоступен при публикации сигнала поручения (`503`): `{"code": "signal_channel_unavailable"}` (в лог пишется `ERROR`).
- Ошибки валидации запроса (`422`): json-объект `{"detail": [{"type": ..., "loc": ..., "msg": ...}]}` без повторения присланных значений.
