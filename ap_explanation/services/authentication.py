import logging
import threading
import time
from typing import Any, cast

import requests
from jose import jwt

logger = logging.getLogger(__name__)


class Authentication:
    """Validates JWTs issued by a Keycloak realm."""

    def __init__(
        self,
        issuer: str,
        ttl: int = 300,
        client_id: str | None = None,
    ) -> None:
        self._issuer = issuer.rstrip("/")
        self._ttl = ttl
        self._client_id = client_id
        self._lock = threading.Lock()
        self._jwks: dict[str, Any] | None = None
        self._fetched_at: float = 0.0

    def _get_jwks(self) -> dict[str, Any]:
        """Return the JWKS, refreshing the cache when stale."""
        now = time.monotonic()
        with self._lock:
            if self._jwks is None or (now - self._fetched_at) > self._ttl:
                url = f"{self._issuer}/protocol/openid-connect/certs"
                logger.info("Refreshing JWKS from %s", url)
                resp = requests.get(url, timeout=10)
                resp.raise_for_status()
                self._jwks = cast(dict[str, Any], resp.json())
                self._fetched_at = now
            return self._jwks

    def validate(self, token: str) -> dict[str, Any]:
        """Decode and validate *token*.

        Verifies signature (RS256), issuer, and audience (when configured).
        Raises ``jose.JWTError`` on any validation failure.
        """
        return jwt.decode(
            token,
            self._get_jwks(),
            algorithms=["RS256"],
            issuer=self._issuer,
            audience=self._client_id,
        )
