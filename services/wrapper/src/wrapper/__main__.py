import httpx2 as httpx
import uvicorn

from wrapper.access_client import HttpTransferReporter
from wrapper.database.postgres import PostgresDatabase
from wrapper.logs import configure_logging
from wrapper.main import create_app
from wrapper.settings import Settings
from wrapper.storage.local import LocalDiskStorage

settings = Settings()
configure_logging(settings.log_level)
database = PostgresDatabase(settings.database_url, settings.database_connect_timeout)
# Пока WRAPPER_STORAGE_BACKEND допускает только local.
storage = LocalDiskStorage(settings.storage_root)
reporter = HttpTransferReporter(httpx.AsyncClient(base_url=settings.access_url, timeout=5))
# Настройка логов и лог запросов uvicorn отключены: все записи идут через json-форматтер.
uvicorn.run(
    create_app(database, storage, reporter),
    host=settings.host,
    port=settings.port,
    log_config=None,
    access_log=False,
)
