from enum import StrEnum
from logging import getLogger
from typing import TYPE_CHECKING, Annotated

from fastapi import Depends, Query, Response, status
from pydantic import BaseModel

from ap_explanation.api.middlewares.auth import (
    Caller,
    get_caller,
    remember_task_owner,
    require_explain_access,
)
from ap_explanation.di import get_authorization_service, get_moma_client
from ap_explanation.domains.provenance.provenance_analytical_pattern import (
    ProvenanceAnalyticalPattern,
)
from ap_explanation.domains.provenance.semiring import semirings
from ap_explanation.services.authorization import DatagemsAuthorizationService
from ap_explanation.services.moma import MomaClient
from ap_explanation.tasks.explain import explain_task

# Built from the semirings at runtime, so pyright only knows it is a str
if TYPE_CHECKING:
    SemiringName = str
else:
    SemiringName = StrEnum("SemiringName", {s.name: s.name for s in semirings})

logger = getLogger(__name__)


class ManagedProvenanceTaskResponse(BaseModel):
    task_id: str
    status: str = "pending"


ProbabilityFlag = Query(
    False,
    description=(
        "Also compute the probability of each result row. Tuple probabilities are read "
        "from the column named by each Table/CSV node's `probabilityColumn` property; "
        "tables without one are treated as certain."
    ),
)


async def managed_provenance_ap(
    ap: ProvenanceAnalyticalPattern,
    response: Response,
    caller: Annotated[Caller, Depends(get_caller)],
    authz: Annotated[DatagemsAuthorizationService | None, Depends(get_authorization_service)],
    moma: Annotated[MomaClient | None, Depends(get_moma_client)],
    probability: bool = ProbabilityFlag,
) -> ManagedProvenanceTaskResponse:
    """Dispatch an async task for the full explanation lifecycle with all semirings.

    Returns HTTP 202 Accepted. Poll the result at GET /api/v1/aps/explanation/{task_id}.

    **Required permission:** dataset grant `dg_ds-download` on the dataset holding the
    AP's data source node, or realm role `dg_admin` / `dg_dataset-curator` / `dg_system`.
    """
    await require_explain_access(caller, authz, moma, ap)
    ds = ap.data_source
    logger.info(
        f"Dispatching managed provenance task for tables: {ds.table_names} with all semirings")
    task = explain_task.delay(ap.to_wire(), compute_probability=probability)
    remember_task_owner(task.id, caller)
    response.status_code = status.HTTP_202_ACCEPTED
    return ManagedProvenanceTaskResponse(task_id=task.id)


async def managed_provenance_ap_with_semiring(
    semiring_name: SemiringName,
    ap: ProvenanceAnalyticalPattern,
    response: Response,
    caller: Annotated[Caller, Depends(get_caller)],
    authz: Annotated[DatagemsAuthorizationService | None, Depends(get_authorization_service)],
    moma: Annotated[MomaClient | None, Depends(get_moma_client)],
    probability: bool = ProbabilityFlag,
) -> ManagedProvenanceTaskResponse:
    """Dispatch an async task for the full explanation lifecycle with a specific semiring.

    Returns HTTP 202 Accepted. Poll the result at GET /api/v1/aps/explanation/{task_id}.

    **Required permission:** dataset grant `dg_ds-download` on the dataset holding the
    AP's data source node, or realm role `dg_admin` / `dg_dataset-curator` / `dg_system`.
    """
    await require_explain_access(caller, authz, moma, ap)
    ds = ap.data_source
    logger.info(
        f"Dispatching managed provenance task for tables: {ds.table_names} with semiring '{semiring_name}'"
    )
    task = explain_task.delay(ap.to_wire(), semiring_name, compute_probability=probability)
    remember_task_owner(task.id, caller)
    response.status_code = status.HTTP_202_ACCEPTED
    return ManagedProvenanceTaskResponse(task_id=task.id)
