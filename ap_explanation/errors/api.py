"""DataGEMS common error format (datagems-eosc/dg-feature-tracking#9).

Every 4XX/5XX response body is an error object: ``source``, ``code``,
``visibility``, ``message``, and optionally ``context``, ``correlationId``
and ``causes``. ``detail`` is kept for clients written before the format.
The codes are listed in docs/docs/error-codes.md.
"""
import json
from collections.abc import Mapping
from typing import Any, Literal

import structlog
from fastapi import HTTPException
from fastapi.responses import JSONResponse

SOURCE = "ap-explanation"

Visibility = Literal["user", "system"]


class ApiError(HTTPException):
    """An HTTPException carrying the fields of the error object."""

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        visibility: Visibility = "user",
        context: dict | None = None,
        causes: list[dict] | None = None,
    ):
        super().__init__(status_code=status_code, detail=message)
        self.code = code
        self.message = message
        self.visibility: Visibility = visibility
        self.context = context
        self.causes = causes


def error_response(
    status_code: int,
    code: str,
    message: str,
    visibility: Visibility,
    context: dict | None = None,
    causes: list[dict] | None = None,
    headers: Mapping[str, str] | None = None,
    **extra: Any,
) -> JSONResponse:
    """Build an error response. *extra* keeps fields older clients read (``detail``, ...)."""
    body: dict[str, Any] = {
        "source": SOURCE,
        "code": code,
        "visibility": visibility,
        "message": message,
        "correlationId": structlog.contextvars.get_contextvars().get("DGCorrelationId"),
    }
    if context:
        body["context"] = context
    if causes:
        body["causes"] = causes
    body.update({"detail": message} | extra)
    return JSONResponse(status_code=status_code, content=body, headers=dict(headers or {}))


def upstream_causes(status_code: int, body: str, source: str) -> list[dict]:
    """The ``causes`` entries for a failed call to *source*.

    A valid error object is forwarded as is (plus ``statusCode``), followed by
    its own causes. Anything else is replaced by a generic entry: an unknown
    body may hold internal information.
    """
    try:
        error = json.loads(body)
    except ValueError:
        error = None
    if isinstance(error, dict) and all(k in error for k in ("source", "code", "visibility", "message")):
        own_causes = error.pop("causes", None) or []
        return [{"statusCode": status_code, **error}, *own_causes]
    return [{
        "statusCode": status_code,
        "source": source,
        "code": "UPSTREAM_ERROR",
        "visibility": "system",
        "message": f"{source} returned HTTP {status_code} without an error object.",
    }]

