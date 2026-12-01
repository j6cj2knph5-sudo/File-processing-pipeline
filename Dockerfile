# One image definition, two targets:
#   runtime (default): what runs in production; no test tools.
#   test:              the same environment plus the dev dependencies and the test suite.
# Dependencies come from uv.lock with --frozen, so the image installs exactly what was tested.
FROM python:3.12-slim AS runtime

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    UV_COMPILE_BYTECODE=1 \
    UV_LINK_MODE=copy \
    UV_PROJECT_ENVIRONMENT=/app/.venv

RUN pip install --no-cache-dir uv==0.13.10

WORKDIR /app

COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --frozen --no-dev --no-install-project

COPY alembic.ini ./
COPY migrations ./migrations
COPY src ./src
RUN uv sync --frozen --no-dev

RUN useradd --create-home --uid 10001 app \
    && mkdir -p /data \
    && chown app:app /data

ENV PATH="/app/.venv/bin:$PATH" \
    STORAGE_ROOT=/data

USER app
VOLUME ["/data"]
EXPOSE 8000

CMD ["uvicorn", "pipeline.api.app:create_app", "--factory", "--host", "0.0.0.0", "--port", "8000"]

# --- test target -------------------------------------------------------------------------------
FROM runtime AS test

USER root
RUN uv sync --frozen \
    && chown -R app:app /app
COPY --chown=app:app tests ./tests
COPY --chown=app:app scripts ./scripts
USER app
ENV STORAGE_ROOT=/tmp/pipeline-test-storage

CMD ["pytest"]
