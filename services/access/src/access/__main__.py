import httpx2 as httpx
import uvicorn

from access.kafka import KafkaProducer
from access.logs import configure_logging
from access.main import create_app
from access.policy import AllowAllPolicy
from access.settings import Settings
from access.tokens import TokenSigner
from access.wrapper_client import HttpWrapperClient

settings = Settings()
configure_logging(settings.log_level)
wrapper = HttpWrapperClient(httpx.Client(base_url=settings.wrapper_url, timeout=10))
signer = TokenSigner(settings.token_key.get_secret_value().encode())
producer = KafkaProducer(settings.kafka_bootstrap_servers, settings.kafka_max_message_bytes)
# Настройка логов и лог запросов uvicorn отключены: все записи идут через json-форматтер.
uvicorn.run(
    create_app(wrapper, signer, AllowAllPolicy(), producer, settings, consume_results=True),
    host=settings.host,
    port=settings.port,
    log_config=None,
    access_log=False,
)
