import logging
import os

import redis.asyncio as aioredis
from fastapi.responses import JSONResponse
from redis.exceptions import RedisError

from ap_explanation.errors.api import error_response
from ap_explanation.settings import settings

logger = logging.getLogger(__name__)

# Set from the git tag when the image is built (Dockerfile, docker-image.yml)
APP_VERSION = os.getenv("APP_VERSION", "dev")


async def _check_redis(uri: str) -> dict[str, str]:
    """Ping the Redis instance."""
    client = aioredis.from_url(uri, socket_connect_timeout=5)  # pyright: ignore[reportUnknownMemberType]
    try:
        await client.ping()  # pyright: ignore[reportUnknownMemberType]
        return {"status": "reachable"}
    except RedisError:
        # The error names the host: it stays in the logs
        logger.exception("Redis unreachable")
        return {"status": "unreachable"}
    finally:
        await client.aclose()


async def health_check():
    """Liveness check — returns service version info."""
    return {"status": "ok", "version": APP_VERSION}


async def readiness_check() -> JSONResponse:
    redis_status = await _check_redis(settings.redis_broker_uri)

    # Put all dependency dicts in a list
    dependencies = [redis_status]

    all_ready = all(s["status"] in ("reachable", "unconfigured")
                    for s in dependencies)

    body = {
        "status": "ready" if all_ready else "not_ready",
        "dependencies": {
            "redis": redis_status,
        },
    }
    if not all_ready:
        return error_response(503, "NOT_READY", "A dependency of the service is unreachable.",
                              "system", {"dependencies": body["dependencies"]}, **body)
    return JSONResponse(content=body)
