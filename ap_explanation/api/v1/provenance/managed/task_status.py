from typing import Annotated, Any, Literal

from celery.result import AsyncResult
from fastapi import Depends
from pydantic import BaseModel

from ap_explanation.api.middlewares.auth import task_access
from ap_explanation.celery_app import celery_app

TaskStatus = Literal["pending", "started",
                     "success", "failure", "retry", "revoked"]


class TaskStatusResponse(BaseModel):
    task_id: str
    status: TaskStatus
    result: Any | None = None
    error: str | None = None


def get_managed_task_status(
        task_id: str,
        _access: Annotated[None, Depends(task_access)],
) -> TaskStatusResponse:
    """Return the current status and (if completed) the result of a managed explanation task.

    Poll this endpoint after POST /aps/explanation or POST /aps/explanation/{semiring_name}.
    Only the task's submitter may read it, or an admin, curator or system caller.
    """
    async_result: AsyncResult[Any] = celery_app.AsyncResult(task_id)
    celery_status = (async_result.status or "pending").lower()

    if celery_status == "success":
        return TaskStatusResponse(
            task_id=task_id,
            status="success",
            result=async_result.result,
        )

    if celery_status == "failure":
        exc = async_result.result
        return TaskStatusResponse(
            task_id=task_id,
            status="failure",
            error=str(exc) if exc else "Unknown error",
        )

    mapped: TaskStatus = celery_status if celery_status in (
        "pending", "started", "retry", "revoked") else "pending"
    return TaskStatusResponse(task_id=task_id, status=mapped)
