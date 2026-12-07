"""Authentication and authorization, as FastAPI dependencies.

The first part is moma-management's ``middlewares/auth.py``, unchanged but
for ``Caller.subject``: keep the two in step.

1. ``get_caller``: who is calling. Checks the bearer token and reads the
   caller's realm roles from it (``realm_access.roles``; the gateway's
   ``GLOBAL_*`` roles are the same list).
2. ``require_grant``: may the caller act on some datasets. Admin, curator
   and system pass; anyone else needs the ``dg_ds-*`` grant from the gateway.

The dependencies at the end wire these steps to this service's endpoints.
Leaving ``OIDC_ISSUER`` unset turns all checks off; leaving
``PERMISSIONS_GATEWAY_URL`` unset turns off everything but the token check.
"""
import logging
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Annotated

import requests
import structlog
from fastapi import Depends
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from jose import JWTError

from ap_explanation.di import (
    get_authentication_service,
    get_cache_provider,
)
from ap_explanation.domains.provenance.provenance_analytical_pattern import (
    ProvenanceAnalyticalPattern,
)
from ap_explanation.errors.api import ApiError, upstream_causes
from ap_explanation.services.authentication import Authentication
from ap_explanation.services.authorization import (
    DatagemsAuthorizationService,
    DatasetRole,
    GatewayError,
    UserError,
)
from ap_explanation.services.moma import (
    MomaClient,
    MomaFailedError,
    MomaUnreachableError,
)
from ap_explanation.settings import settings

logger = logging.getLogger(__name__)

bearer_scheme = HTTPBearer(auto_error=False)

# Realm roles. Privileged callers pass every dataset check.
PRIVILEGED = frozenset({"dg_admin", "dg_dataset-curator", "dg_system"})
CREATORS = frozenset({"dg_admin", "dg_dataset-uploader", "dg_system"})
PLATFORM_ROLES = PRIVILEGED | CREATORS | {"dg_user"}


@dataclass(frozen=True)
class Caller:
    """The authenticated caller. ``token`` is None when authentication is off."""
    token: str | None
    roles: frozenset[str]
    # The token's ``sub``: a user, or the service account of a client
    subject: str | None = None

    @property
    def privileged(self) -> bool:
        return bool(self.roles & PRIVILEGED)


# async: a plain def runs in a worker thread, and the log context it binds
# (UserId, ClientId) would not reach the rest of the request.
async def get_caller(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(bearer_scheme)],
    authentication: Annotated[Authentication | None, Depends(get_authentication_service)],
) -> Caller:
    """Check the bearer token: 401 if missing or invalid, 403 without a DataGEMS role."""
    if authentication is None:
        return Caller(token=None, roles=PLATFORM_ROLES)
    if credentials is None:
        raise ApiError(401, "UNAUTHENTICATED", "Not authenticated")
    try:
        claims = authentication.validate(credentials.credentials)
    except JWTError as exc:
        logger.warning("JWT validation failed: %s", exc)
        raise ApiError(401, "INVALID_TOKEN", "Invalid or expired token")
    except requests.RequestException:
        # The signing keys could not be fetched: not the caller's fault.
        logger.exception("Identity provider unreachable")
        raise ApiError(502, "IDENTITY_PROVIDER_UNAVAILABLE",
                       "The token could not be checked: the identity provider is unreachable.",
                       "system")
    except Exception:
        logger.exception("Unexpected error during token validation")
        raise ApiError(401, "INVALID_TOKEN", "Token validation failed")

    structlog.contextvars.bind_contextvars(
        UserId=claims.get("sub", ""), ClientId=claims.get("azp", ""))
    roles = frozenset((claims.get("realm_access") or {}).get("roles") or [])
    if not roles & PLATFORM_ROLES:
        raise ApiError(403, "NO_PLATFORM_ROLE", "Forbidden: no DataGEMS role")
    return Caller(token=credentials.credentials, roles=roles, subject=claims.get("sub"))


@contextmanager
def _gateway_errors():
    """Turn permissions-gateway failures into HTTP errors."""
    try:
        yield
    except UserError as exc:
        logger.warning("Authorization failed: %s %s", exc.status_code, exc.text)
        raise ApiError(
            424, "PERMISSION_GATEWAY_FAILED",
            "The permission check failed: the platform gateway returned an error.",
            "system", causes=upstream_causes(exc.status_code, exc.text, "dg-app-api"))
    except GatewayError:
        raise ApiError(
            502, "PERMISSION_GATEWAY_UNAVAILABLE",
            "The permission check failed: the platform gateway is unreachable.", "system")


def _checks_off(caller: Caller, authz: DatagemsAuthorizationService | None) -> bool:
    return caller.token is None or authz is None


_FORBIDDEN = "Forbidden: insufficient permissions on the dataset(s) involved."


async def require_grant(
    caller: Caller,
    authz: DatagemsAuthorizationService,
    level: DatasetRole,
    dataset_ids: list[str],
    *,
    every: bool = True,
) -> None:
    """403 unless the caller is privileged or holds *level* on every (or, with
    ``every=False``, any) dataset. No dataset means only privileged callers pass."""
    if caller.privileged or caller.token is None:
        return
    if not dataset_ids:
        raise ApiError(403, "FORBIDDEN", _FORBIDDEN)
    with _gateway_errors():
        grants = [await authz.has_dataset_grant(caller.token, level, ds_id)
                  for ds_id in dataset_ids]
    if not (all if every else any)(grants):
        raise ApiError(403, "FORBIDDEN", _FORBIDDEN)


# ---------------------------------------------------------------------------
# ap-explanation's endpoints
# ---------------------------------------------------------------------------

async def require_explain_access(
    caller: Caller,
    authz: DatagemsAuthorizationService | None,
    moma: MomaClient | None,
    ap: ProvenanceAnalyticalPattern,
) -> None:
    """May the caller explain *ap*. Called by the explain endpoints.

    The explanation returns rows of the dataset the AP reads, so it needs
    ``dg_ds-download`` on the datasets holding the AP's data source node.
    A node MoMa does not know (or no MoMa configured): privileged callers only.
    """
    if caller.token is None or authz is None or caller.privileged:
        return
    dataset_ids: list[str] = []
    if moma is not None:
        try:
            dataset_ids = await moma.dataset_ids_of(str(ap.source_node.id))
        except MomaFailedError as exc:
            logger.warning("Dataset lookup failed: %s", exc)
            raise ApiError(
                424, "DATASET_LOOKUP_FAILED",
                "The permission check failed: the dataset of the AP could not be looked up.",
                "system", causes=upstream_causes(exc.status_code, exc.text, exc.source))
        except MomaUnreachableError:
            raise ApiError(
                502, "DATASET_LOOKUP_UNAVAILABLE",
                "The permission check failed: the dataset catalogue is unreachable.", "system")
    await require_grant(caller, authz, DatasetRole.DOWNLOAD, dataset_ids)


# Longer than a task can wait for its database's lock (2 h, di.locked), run,
# and keep its result for the configured cache TTL after it ends.
TASK_OWNER_TTL = max(24 * 3600, settings.cache_ttl_seconds)


def _owner_key(task_id: str) -> str:
    return f"task_owner:{task_id}"


def remember_task_owner(task_id: str, caller: Caller) -> None:
    """Record who submitted *task_id*: only they may read its result."""
    if caller.subject:
        get_cache_provider().set(_owner_key(task_id), caller.subject, ttl=TASK_OWNER_TTL)


async def task_access(task_id: str, caller: Annotated[Caller, Depends(get_caller)]) -> None:
    """The task's submitter, or a privileged caller. 404 for anyone else, so
    that task ids cannot be probed."""
    if caller.token is None or caller.privileged:
        return
    if get_cache_provider().get(_owner_key(task_id)) != caller.subject:
        raise ApiError(404, "TASK_NOT_FOUND", f"Task '{task_id}' not found.")
