FROM python:3.12-slim

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1

WORKDIR /app

COPY pyproject.toml uv.lock ./
RUN pip install "uv>=0.5,<1" \
    && uv export --frozen --no-dev --no-emit-project -o /tmp/requirements.txt \
    && pip install -r /tmp/requirements.txt

COPY pipeline.py genres.json voiceovers.json ./
COPY config ./config
COPY src ./src
ENV PYTHONPATH=/app/src:/app

# data/ — том с kodik.json; unmapped_genres.json пишется в рабочую папку
RUN useradd --create-home --uid 1000 app \
    && mkdir -p /app/data \
    && chown -R app:app /app
USER app

# Пайплайн — batch-задача, не сервис. Контейнер остаётся «живым»,
# а запуск делается через Dokploy Schedules / Terminal (см. README).
CMD ["sleep", "infinity"]
