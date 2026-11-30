"""Every error leaves the API in one shape: {"error": {"code", "message", "details"}}.

Stack traces never reach the client; they are logged on the server.
"""

from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from pipeline.domain.errors import ApiError
from pipeline.logging import get_logger

log = get_logger(__name__)


def _body(code: str, message: str, details: dict | None = None) -> dict:
    return {"error": {"code": code, "message": message, "details": details or {}}}


def install_error_handlers(app: FastAPI) -> None:
    @app.exception_handler(ApiError)
    async def handle_api_error(_request: Request, exc: ApiError) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content=_body(exc.code, exc.message, jsonable_encoder(exc.details)),
        )

    @app.exception_handler(RequestValidationError)
    async def handle_validation_error(
        _request: Request, exc: RequestValidationError
    ) -> JSONResponse:
        return JSONResponse(
            status_code=422,
            content=_body(
                "invalid_request",
                "the request is missing a field or a field has the wrong type",
                {"errors": jsonable_encoder(exc.errors())},
            ),
        )

    @app.exception_handler(Exception)
    async def handle_unexpected(_request: Request, exc: Exception) -> JSONResponse:
        log.error("request.unhandled_error", error_type=type(exc).__name__, exc_info=exc)
        return JSONResponse(
            status_code=500,
            content=_body("internal_error", "an unexpected error occurred"),
        )
