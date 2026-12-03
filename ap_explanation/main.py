import logging

import uvicorn
from fastapi import FastAPI, Request
from fastapi.encoders import jsonable_encoder
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from ap_explanation.api.middlewares.correlation_id_passthrough import (
    correlation_id_passthrough,
)
from ap_explanation.api.v1.health import APP_VERSION
from ap_explanation.api.v1.routes import router
from ap_explanation.di import container_lifespan
from ap_explanation.errors.api import ApiError, error_response
from ap_explanation.errors.exceptions import DatabaseNotFoundError
from ap_explanation.logger import configure_logging
from ap_explanation.settings import settings

configure_logging()
logger = logging.getLogger(__name__)

_HTTP_CODES = {404: "ROUTE_NOT_FOUND", 405: "METHOD_NOT_ALLOWED"}

app = FastAPI(
    title="AP Explanation API",
    description="API for explaining Analytical Patterns with provenance tracking using ProvSQL",
    version=APP_VERSION,
    lifespan=container_lifespan,
    root_path=settings.root_path,

)


# Every error response uses the DataGEMS error format (ap_explanation/errors/api.py).
# Unhandled exceptions are turned into a 500 by the correlation id middleware.

@app.exception_handler(ApiError)
async def api_error_handler(request: Request, exc: ApiError) -> JSONResponse:
    return error_response(exc.status_code, exc.code, exc.message, exc.visibility,
                          exc.context, exc.causes, headers=exc.headers)


@app.exception_handler(StarletteHTTPException)
async def http_error_handler(request: Request, exc: StarletteHTTPException) -> JSONResponse:
    # Raised by the framework itself: unknown route, wrong method, ...
    code = _HTTP_CODES.get(exc.status_code, f"HTTP_{exc.status_code}")
    return error_response(exc.status_code, code, str(exc.detail), "system",
                          headers=exc.headers)


@app.exception_handler(RequestValidationError)
async def request_validation_handler(request: Request, exc: RequestValidationError) -> JSONResponse:
    errors = [
        {"field": ".".join(str(part) for part in e["loc"]), "message": e["msg"]}
        for e in exc.errors()
    ]
    return error_response(422, "VALIDATION_ERROR", "The request is not valid.", "user",
                          {"errors": errors}, detail=jsonable_encoder(exc.errors()))


@app.exception_handler(DatabaseNotFoundError)
async def database_not_found_handler(request: Request, exc: DatabaseNotFoundError) -> JSONResponse:
    return error_response(404, "DATABASE_NOT_FOUND",
                          f"Database '{exc.db_name}' not found.", "user")


@app.get("/")
def index():
    return {
        "service": "AP Explanation",
        "version": app.version
    }


app.include_router(router)

############
# Middlewares
############
app.middleware("http")(correlation_id_passthrough)

if __name__ == "__main__":
    uvicorn.run(app, host="0.0.0.0", port=5000)
