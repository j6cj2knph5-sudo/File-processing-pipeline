"""Application factory. Run with: uvicorn pipeline.api.app:create_app --factory"""

import time
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from uuid import uuid4

from fastapi import FastAPI, Request, Response

from pipeline import __version__
from pipeline.api.errors import install_error_handlers
from pipeline.api.routes import cancel, health, jobs, results, resume, status
from pipeline.config import Settings
from pipeline.config import get_settings as load_settings
from pipeline.db.session import make_engine, make_session_factory
from pipeline.logging import configure_logging, get_logger, job_context
from pipeline.storage.local import LocalStorage

log = get_logger(__name__)
REQUEST_ID_MAX_LENGTH = 128


def create_app(settings: Settings | None = None) -> FastAPI:
    settings = settings or load_settings()
    configure_logging(settings.log_level, service="api")
    engine = make_engine(settings.database_url)

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        yield
        engine.dispose()

    app = FastAPI(title="File Processing Pipeline", version=__version__, lifespan=lifespan)
    app.state.settings = settings
    app.state.session_factory = make_session_factory(engine)
    app.state.storage = LocalStorage(settings.storage_root)

    install_error_handlers(app)
    app.middleware("http")(_request_context)
    app.include_router(health.router)
    app.include_router(jobs.router)
    app.include_router(status.router)
    app.include_router(results.router)
    app.include_router(cancel.router)
    app.include_router(resume.router)
    return app


async def _request_context(
    request: Request, call_next: Callable[[Request], Awaitable[Response]]
) -> Response:
    """Attach a request id to every log line and echo it back in X-Request-Id."""
    request_id = _accepted_request_id(request.headers.get("x-request-id"))
    started = time.perf_counter()
    with job_context(request_id=request_id):
        response = await call_next(request)
        log.info(
            "request.completed",
            method=request.method,
            path=request.url.path,
            status_code=response.status_code,
            duration_ms=round((time.perf_counter() - started) * 1000, 1),
        )
    response.headers["X-Request-Id"] = request_id
    return response


def _accepted_request_id(supplied: str | None) -> str:
    """Keep a client's id only if it is short and plain (no log injection)."""
    if (
        supplied
        and len(supplied) <= REQUEST_ID_MAX_LENGTH
        and supplied.replace("-", "").replace("_", "").replace(".", "").isalnum()
    ):
        return supplied
    return uuid4().hex
