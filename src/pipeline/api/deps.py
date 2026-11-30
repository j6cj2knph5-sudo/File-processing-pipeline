"""Request dependencies: settings, storage, a per-request DB session, and the API-key check."""

import hashlib
import hmac
from collections.abc import Iterator
from dataclasses import dataclass
from typing import Annotated

from fastapi import Depends, Header, Request
from sqlalchemy.orm import Session

from pipeline.config import Settings
from pipeline.domain.errors import UnauthorizedError
from pipeline.storage.local import LocalStorage


@dataclass(frozen=True)
class Caller:
    """The authenticated API key. Only its hash is stored or logged, never the key itself."""

    api_key_id: str


def hash_api_key(key: str) -> str:
    return hashlib.sha256(key.encode()).hexdigest()[:32]


def get_settings(request: Request) -> Settings:
    settings: Settings = request.app.state.settings
    return settings


def get_storage(request: Request) -> LocalStorage:
    storage: LocalStorage = request.app.state.storage
    return storage


def get_session(request: Request) -> Iterator[Session]:
    session: Session = request.app.state.session_factory()
    try:
        yield session
    finally:
        session.close()


def get_caller(
    settings: Annotated[Settings, Depends(get_settings)],
    x_api_key: Annotated[str | None, Header()] = None,
) -> Caller:
    if not x_api_key:
        raise UnauthorizedError("missing X-API-Key header")
    presented = x_api_key.encode()
    for valid in settings.api_key_list:
        if hmac.compare_digest(presented, valid.encode()):
            return Caller(api_key_id=hash_api_key(valid))
    raise UnauthorizedError("invalid API key")
