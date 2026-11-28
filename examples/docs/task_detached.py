import time
from typing import Any, Collection, cast

from fastapi import FastAPI

from fluid.scheduler import (
    DetachedBackend,
    JobOutcome,
    JobStatus,
    TaskRun,
    TaskScheduler,
    task,
    task_manager_fastapi,
)
from fluid.utils.http_client import HttpResponseError, HttpxClient

JOB_STATUS = {
    "pending": JobStatus.active,
    "running": JobStatus.active,
    "succeeded": JobStatus.succeeded,
    "failed": JobStatus.failed,
}


class ContainerApiBackend(DetachedBackend):
    """Start detached runs on a platform which runs a container to completion

    The platform exposes `POST /jobs` to start a container from an image and
    `GET /jobs/{id}` to read where it is in its lifecycle.
    """

    name = "containers"

    def __init__(self, api_url: str, image: str) -> None:
        self.http = HttpxClient()
        self.api_url = api_url
        self.image = image

    async def start(
        self, task_run: TaskRun, command: list[str], env: dict[str, str]
    ) -> str:
        data = await self.http.post(
            f"{self.api_url}/jobs",
            json=dict(
                image=self.image,
                command=command,
                env=env,
                timeout=task_run.task.timeout_seconds,
            ),
        )
        return str(cast(dict[str, Any], data)["id"])

    async def outcomes(self, job_ids: Collection[str]) -> dict[str, JobOutcome]:
        outcomes = {}
        for job_id in job_ids:
            try:
                data = await self.http.get(f"{self.api_url}/jobs/{job_id}")
            except HttpResponseError as exc:
                if exc.status_code == 404:
                    # the job no longer exists
                    continue
                raise
            job = cast(dict[str, Any], data)
            outcomes[job_id] = JobOutcome(
                JOB_STATUS[job["state"]], job.get("status_message", "")
            )
        return outcomes


@task(cpu_bound=True, detached="containers", timeout_seconds=3600)
async def train_model(ctx: TaskRun) -> None:
    """Runs on its own container, the consumer does not wait for it"""
    time.sleep(10)


def scheduler_app() -> FastAPI:
    backend = ContainerApiBackend("http://containers.internal", "registry/app:latest")
    scheduler = TaskScheduler()
    scheduler.register_task(train_model)
    scheduler.register_detached_backend(backend)
    scheduler.add_async_context_manager(backend.http)
    return task_manager_fastapi(scheduler)
