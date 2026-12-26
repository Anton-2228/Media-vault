from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """Настройки сервиса из переменных окружения PROCESSING_*. Сроки — в секундах."""

    model_config = SettingsConfigDict(env_prefix="PROCESSING_")

    # Сервис-обертка над базой знаний: единственный путь к операциям и файловому хранилищу.
    wrapper_url: str = "http://wrapper:8000"
    # Брокеры кафки через запятую.
    kafka_bootstrap_servers: str = "kafka:9092"
    # Предел размера сообщения. Тот же, что у брокера, топиков и продьюсеров, по умолчанию 16 МБ.
    kafka_max_message_bytes: int = 16 * 1024**2
    # Топик заданий от сервиса доступа к файлам.
    jobs_topic: str = "processing-jobs"
    # Топик результатов для сервиса доступа к файлам.
    results_topic: str = "processing-results"
    # Группа консьюмеров: экземпляры сервиса делят партиции заданий между собой.
    consumer_group: str = "processing"
    # Брокер Celery: в общем Redis сервис держит свою очередь.
    redis_url: str = "redis://redis:6379/0"
    # При запуске очистить индекс и построить его заново сканированием `metadata/`.
    rebuild_index_on_startup: bool = False
    # Как часто консьюмер проверяет, идет ли построение индекса, секунды.
    index_check_interval: float = Field(default=5.0, gt=0)
    # Размер пула воркеров. Он же предел одновременно обрабатываемых партиций: в работе не
    # больше одного задания партиции, остальные ждут своей очереди.
    workers: int = Field(default=4, ge=1)
    # Максимальная длительность задания. Превышение — ошибка шага.
    max_job_duration: int = Field(default=3600, ge=1)
    host: str = "127.0.0.1"
    port: int = 8000
    log_level: str = "INFO"
