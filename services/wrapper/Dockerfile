FROM python:3.14-slim

COPY --from=ghcr.io/astral-sh/uv:0.12.13 /uv /bin/uv

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PYTHONUNBUFFERED=1

# Сначала зависимости: этот слой пересобирается, только когда меняется uv.lock.
COPY pyproject.toml uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

COPY README.md alembic.ini ./
COPY alembic ./alembic
COPY src ./src
RUN uv sync --frozen --no-dev

# Корень хранилища на локальном диске. Именованный том при первом подключении получает
# владельца этой директории, поэтому сервис под nobody может в него писать.
RUN mkdir /storage && chown nobody:nogroup /storage

ENV PATH="/app/.venv/bin:$PATH" \
    WRAPPER_HOST=0.0.0.0 \
    WRAPPER_STORAGE_ROOT=/storage

USER nobody
EXPOSE 8000
CMD ["python", "-m", "wrapper"]
