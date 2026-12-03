from uuid import uuid4

import structlog
from fastapi import Request
from starlette.middleware.base import RequestResponseEndpoint
from starlette.responses import Response

from ap_explanation.errors.api import error_response

logger = structlog.get_logger(__name__)


async def correlation_id_passthrough(request: Request, call_next: RequestResponseEndpoint) -> Response:
    """
    This middleware echoes the correlation ID from the request headers in the response.
    If the incoming request doesn't have a correlation ID, a new one is generated.
    """
    correlation_id = request.headers.get(
        "x-tracking-correlation") or str(uuid4())

    # The correlation_id is required for logs, we can set it in the contextvars for this request here.
    structlog.contextvars.clear_contextvars()
    structlog.contextvars.bind_contextvars(DGCorrelationId=correlation_id)

    try:
        response = await call_next(request)
    except Exception:
        # The details stay in the logs: error bodies leave the platform.
        logger.exception("Unhandled exception during request processing")
        response = error_response(
            500, "INTERNAL_ERROR", "An unexpected error occurred.", "system")

    response.headers["x-tracking-correlation"] = correlation_id
    return response
