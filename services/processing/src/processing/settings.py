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
    # Размер пула воркеров. Он же предел одновременно обрабатываемых партиций: у партиции
    # на время задания стоит пауза, поэтому в работе не больше одного ее задания.
    workers: int = Field(default=4, ge=1)
    # Максимальная длительность задания. Превышение — ошибка шага.
    max_job_duration: int = Field(default=3600, ge=1)
    host: str = "127.0.0.1"
    port: int = 8000
    log_level: str = "INFO"
