FROM ghcr.io/astral-sh/uv:python3.12-bookworm-slim AS base

WORKDIR /app

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_LINK_MODE=copy

COPY pyproject.toml uv.lock* README.md ./
COPY alembic.ini ./
COPY alembic ./alembic
COPY src ./src

FROM base AS runtime

RUN uv sync --no-dev --frozen

EXPOSE 8000

CMD ["uv", "run", "--no-sync", "uvicorn", "webhook_ingestion.api:app", "--host", "0.0.0.0", "--port", "8000"]

FROM base AS test

COPY samples ./samples
COPY tests ./tests

RUN uv sync --dev --frozen

CMD ["uv", "run", "--no-sync", "pytest"]
