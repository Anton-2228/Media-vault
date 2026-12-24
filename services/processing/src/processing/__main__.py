from datetime import timedelta

import httpx2 as httpx
import uvicorn

from processing.consumer import JobConsumer
from processing.content_type import require_tools
from processing.jobs import JobRunner
from processing.kafka import KafkaProducer
from processing.logs import configure_logging
from processing.main import create_app
from processing.settings import Settings
from processing.wrapper_client import HttpWrapperClient

settings = Settings()
configure_logging(settings.log_level)
require_tools()
# Хеш большого файла обертка считает чтением всего файла: ответа ждем до конца задания.
timeout = httpx.Timeout(10, read=settings.max_job_duration)
wrapper = HttpWrapperClient(httpx.Client(base_url=settings.wrapper_url, timeout=timeout))
producer = KafkaProducer(settings.kafka_bootstrap_servers, settings.kafka_max_message_bytes)
runner = JobRunner(
    wrapper,
    producer,
    results_topic=settings.results_topic,
    max_duration=timedelta(seconds=settings.max_job_duration),
)
consumer = JobConsumer(
    runner,
    bootstrap_servers=settings.kafka_bootstrap_servers,
    group=settings.consumer_group,
    topic=settings.jobs_topic,
    max_message_bytes=settings.kafka_max_message_bytes,
    workers=settings.workers,
)
# Настройка логов и лог запросов uvicorn отключены: все записи идут через json-форматтер.
uvicorn.run(
    create_app(consumer),
    host=settings.host,
    port=settings.port,
    log_config=None,
    access_log=False,
)
producer.close()
wrapper.close()
