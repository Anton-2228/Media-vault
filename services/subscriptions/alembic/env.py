import logging
import os

from alembic import context
from sqlalchemy import NullPool, create_engine

from subscriptions.database.models import Base
from subscriptions.logs import configure_logging

# При запуске из командной строки логи еще никто не настроил, а в тестах они уже настроены.
if not logging.getLogger().handlers:
    configure_logging("INFO")

# Тесты передают адрес базы через конфигурацию, командная строка берет его из окружения.
url = context.config.get_main_option("sqlalchemy.url") or os.environ["SUBSCRIPTIONS_DATABASE_URL"]

with create_engine(url, poolclass=NullPool).connect() as connection:
    context.configure(connection=connection, target_metadata=Base.metadata)
    with context.begin_transaction():
        context.run_migrations()
