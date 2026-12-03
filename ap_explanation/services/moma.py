import logging
import time
from typing import Any

import aiohttp

logger = logging.getLogger(__name__)

_TIMEOUT = aiohttp.ClientTimeout(total=10)


class MomaUnreachableError(Exception):
    """MoMa, or the identity provider its token comes from, could not be reached."""


class MomaFailedError(Exception):
    """MoMa, or the identity provider, answered with an error status."""

    def __init__(self, source: str, status_code: int, text: str):
        self.source = source
        self.status_code = status_code
        self.text = text
        super().__init__(f"{source} {status_code}: {text}")


class MomaClient:
    """Asks moma-management which datasets hold a node.

    Calls MoMa as ap-explanation's own service account (client credentials),
    which sees every dataset: the caller's grants are checked afterwards, at
    the permissions gateway.
    """

    def __init__(self, moma_url: str, issuer: str, client_id: str, client_secret: str) -> None:
        self._moma_url = moma_url.rstrip("/")
        self._token_url = f"{issuer.rstrip('/')}/protocol/openid-connect/token"
        self._client_id = client_id
        self._client_secret = client_secret
        self._token: str | None = None
        self._token_expires = 0.0

    async def _get_json(self, session: aiohttp.ClientSession, source: str,
                        method: str, url: str, **kwargs: Any) -> Any:
        try:
            async with session.request(method, url, timeout=_TIMEOUT, **kwargs) as resp:
                if resp.status >= 400:
                    raise MomaFailedError(source, resp.status, await resp.text())
                return await resp.json()
        except (aiohttp.ClientError, TimeoutError) as exc:
            logger.error("%s unreachable: %s", source, exc)
            raise MomaUnreachableError(source) from exc

    async def _service_token(self, session: aiohttp.ClientSession) -> str:
        """The service account's access token, fetched again shortly before it expires."""
        if self._token is not None and time.monotonic() < self._token_expires:
            return self._token
        body = await self._get_json(
            session, "keycloak", "POST", self._token_url,
            # The datagems scope puts moma-management-api in the token's audience
            data={"grant_type": "client_credentials", "client_id": self._client_id,
                  "client_secret": self._client_secret, "scope": "datagems"})
        token: str = body["access_token"]
        self._token = token
        self._token_expires = time.monotonic() + body.get("expires_in", 60) - 30
        return token

    async def dataset_ids_of(self, node_id: str) -> list[str]:
        """Ids of the stored datasets holding *node_id*; empty if MoMa does not know it."""
        async with aiohttp.ClientSession() as session:
            token = await self._service_token(session)
            # shortcut: one page of 100; a node is held by a few datasets at most
            body = await self._get_json(
                session, "moma-management", "GET", f"{self._moma_url}/api/v1/datasets/",
                params={"nodeIds": node_id, "properties": "id", "pageSize": "100"},
                headers={"Authorization": f"Bearer {token}"})
        return [node["id"] for graph in body.get("datasets", [])
                for node in graph.get("nodes", []) if "sc:Dataset" in node.get("labels", [])]
