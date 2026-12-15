from pydantic import Field, SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Настройки сервиса из переменных окружения ACCESS_*. Сроки — в секундах."""

    model_config = SettingsConfigDict(env_prefix="ACCESS_")

    # Сервис-обертка над базой знаний: единственный путь к операциям и токенам.
    wrapper_url: str = "http://wrapper:8000"
    # Ключ подписи одноразовых токенов. Есть только у сервиса доступа, одинаков у всех экземпляров.
    token_key: SecretStr = Field(min_length=32)
    # Адрес gateway, по которому сервис-пользователь загружает файл.
    upload_url: str = "https://127.0.0.1:8443/transfers/upload"
    # Срок годности выданного id изменяющей операции.
    issued_id_ttl: int = 600
    # ttl одноразового токена загрузки. Он же крайний срок состояния «создана» у загрузки.
    upload_token_ttl: int = 600
    # Наибольший размер загружаемого файла в байтах, 20 ГБ.
    max_file_size: int = 20 * 1024**3
    # Максимальная длительность передачи файла. Она же крайний срок состояния «загружается».
    max_transfer_duration: int = 6 * 3600
    # Брокеры кафки через запятую.
    kafka_bootstrap_servers: str = "kafka:9092"
    # Предел размера сообщения. Тот же, что у брокера, топиков и консьюмеров, по умолчанию 16 МБ.
    kafka_max_message_bytes: int = 16 * 1024**2
    # Топик заданий сервису обработки файлов.
    jobs_topic: str = "processing-jobs"
    # Топик результатов заданий от сервиса обработки файлов.
    results_topic: str = "processing-results"
    # Группа консьюмеров результатов: экземпляры сервиса делят партиции между собой.
    consumer_group: str = "access"
    # Топик событий об изменениях для сервиса подписок.
    events_topic: str = "file-events"
    # Брокер Celery. Данных системы в Redis нет. У каждого сервиса свой номер базы Redis.
    redis_url: str = "redis://redis:6379/0"
    # Интервал задачи, которая удаляет просроченные неиспользованные id операций.
    expired_ids_cleanup_interval: float = 60
    # Интервал задачи, которая убирает остатки прерванных передач. Возраст недописанного файла
    # для нее — max_transfer_duration: передача дольше этого срока не длится.
    leftovers_cleanup_interval: float = 3600
    # Интервал задач, которые ведут операции: крайние сроки, действия владельца, повтор заданий.
    operations_check_interval: float = 10
    # Сколько операция может ждать действия владельца в «обработана», «ошибка обработки» и
    # «шаги откачены», прежде чем его выполнит периодическая задача.
    owner_action_delay: float = 30
    # Сколько ждать результата задания до первой повторной отправки. Не меньше максимальной
    # длительности задания сервиса обработки (PROCESSING_MAX_JOB_DURATION): более ранний повтор
    # безопасен, но дает ложный ERROR.
    job_result_timeout: float = 3600
    # Интервал до следующей попытки: начальный, удваивается с каждой повторной отправкой до
    # наибольшего.
    resend_delay: float = 30
    resend_max_delay: float = 600
    # Попытки отката, закончившиеся ошибкой шага, после которых операция требует вмешательства.
    max_rollback_attempts: int = Field(5, ge=1)
    host: str = "127.0.0.1"
    port: int = 8000
    log_level: str = "INFO"
