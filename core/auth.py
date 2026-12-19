"""Create and verify dashboard JWTs."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from typing import Any, Awaitable, Callable

import jwt
from fastapi import Request, Response
from fastapi.responses import JSONResponse

from config import config
from core.logger import app_logger

# Paths that can be accessed without a token
PUBLIC_PATHS: frozenset[str] = frozenset({"/", "/api/login", "/favicon.ico"})


def create_token(subject: str = "dashboard") -> str:
    """Create a new JWT with the configured lifetime."""
    issued_at = datetime.now(timezone.utc)
    expires_at = issued_at + timedelta(hours=config.jwt_expire_hours)
    payload: dict[str, Any] = {
        "sub": subject,
        "iat": issued_at,
        "exp": expires_at,
    }
    token = jwt.encode(payload, config.jwt_secret, algorithm=config.jwt_algorithm)
    app_logger.debug("Created token for %s (expires in %sh)", subject, config.jwt_expire_hours)
    return token


def verify_token(token: str) -> dict[str, Any] | None:
    """Decode a token; returns the payload, or None if the token is invalid."""
    try:
        payload: dict[str, Any] = jwt.decode(
            token,
            config.jwt_secret,
            algorithms=[config.jwt_algorithm],
        )
        return payload
    except jwt.PyJWTError as exc:
        app_logger.warning("Invalid token: %s", exc)
        return None


async def auth_middleware(
    request: Request, call_next: Callable[[Request], Awaitable[Response]]
) -> Response:
    """Reject requests without a valid JWT (except public paths)."""
    path = request.url.path
    if request.method == "OPTIONS" or path in PUBLIC_PATHS:
        return await call_next(request)

    header = request.headers.get("Authorization", "")
    if not header.startswith("Bearer "):
        return JSONResponse(status_code=401, content={"error": "Unauthorized"})

    token = header.removeprefix("Bearer ").strip()
    if not token or verify_token(token) is None:
        return JSONResponse(status_code=401, content={"error": "Unauthorized"})

    return await call_next(request)


__all__ = ["PUBLIC_PATHS", "auth_middleware", "create_token", "verify_token"]
