# Этап 1: сборка React-приложения в статические файлы.
FROM node:24-slim AS frontend-builder

WORKDIR /frontend
COPY frontend/package.json frontend/package-lock.json ./
RUN npm ci

COPY frontend/index.html frontend/tsconfig.json frontend/vite.config.ts ./
COPY frontend/src ./src
RUN npm run build

# Этап 2: backend на FastAPI с раздачей собранного React-приложения как статики.
FROM python:3.14-slim

COPY --from=ghcr.io/astral-sh/uv:0.12.13 /uv /bin/uv

WORKDIR /app
ENV UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    PYTHONUNBUFFERED=1

# Сначала зависимости: этот слой пересобирается, только когда меняется uv.lock.
COPY backend/pyproject.toml backend/uv.lock ./
RUN uv sync --frozen --no-dev --no-install-project

COPY backend/src ./src
RUN uv sync --frozen --no-dev

COPY --from=frontend-builder /frontend/dist ./static

ENV PATH="/app/.venv/bin:$PATH" \
    ADMIN_HOST=0.0.0.0 \
    ADMIN_STATIC_DIR=/app/static

USER nobody
EXPOSE 8000
CMD ["python", "-m", "admin"]
