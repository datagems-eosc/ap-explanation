import logging
from enum import Enum
from typing import Any

import aiohttp

logger = logging.getLogger(__name__)


class DatasetRole(str, Enum):
    """Context grants a user can hold on one dataset (``dg_ds-*``)."""
    # Browse the dataset metadata
    BROWSE = "dg_ds-browse"
    # Delete the dataset
    DELETE = "dg_ds-delete"
    # Download the dataset
    DOWNLOAD = "dg_ds-download"
    # Edit the dataset metadata
    EDIT = "dg_ds-edit"
    # Content-based search in the dataset
    SEARCH = "dg_ds-search"
    # Manage the dataset and share it with others
    MANAGE = "dg_ds-manage"


class GatewayError(Exception):
    """The permissions gateway could not be reached."""


class UserError(Exception):
    """The permissions gateway answered with an error status."""

    def __init__(self, status_code: int, text: str):
        self.text = text
        self.status_code = status_code
        super().__init__(f"{self.status_code}: {self.text}")


class DatagemsAuthorizationService:
    """Reads the caller's dataset context grants from the DataGEMS gateway.

    Realm roles (admin, curator, ...) are not asked here: they are in the
    caller's token, see ``moma_management.middlewares.auth``.
    """

    def __init__(self, gateway_url: str) -> None:
        self._gateway_url = gateway_url.rstrip("/")

    async def _get(self, token: str, path: str, params: dict | None = None) -> Any:
        """GET a gateway endpoint as the caller. None on 404.

        Raises UserError on any other error status, GatewayError when unreachable.
        """
        try:
            async with aiohttp.ClientSession() as session, session.get(
                f"{self._gateway_url}{path}",
                params=params,
                headers={"Authorization": f"Bearer {token}"},
                timeout=aiohttp.ClientTimeout(total=10),
            ) as resp:
                if resp.status == 404:
                    return None
                if resp.status >= 400:
                    raise UserError(resp.status, await resp.text())
                return await resp.json()
        except (aiohttp.ClientError, TimeoutError) as exc:
            logger.error("Permission gateway unreachable: %s", exc)
            raise GatewayError(exc)

    async def has_dataset_grant(self, token: str, what: DatasetRole, dataset_id: str) -> bool:
        """True if the caller holds the grant *what* on *dataset_id*."""
        # {"<dataset id>": ["dg_ds-browse", ...]}; 404 for an unknown dataset,
        # answered as "no grant" so that dataset ids cannot be enumerated.
        grants = await self._get(token, "/api/principal/me/context-grants/dataset",
                                 {"id": dataset_id}) or {}
        return what.value in grants.get(dataset_id, [])

    async def get_browseable_dataset_ids(self, token: str) -> list[str]:
        """Ids of all the datasets the caller holds ``dg_ds-browse`` on."""
        grants = await self._get(token, "/api/principal/me/context-grants")
        if not isinstance(grants, list):
            return []
        return [g["targetId"] for g in grants
                if g.get("role") == DatasetRole.BROWSE.value and g.get("targetId")]
