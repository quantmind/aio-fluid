from __future__ import annotations

from abc import ABC, abstractmethod
from typing import TYPE_CHECKING, Collection

from typing_extensions import Annotated, Doc

from .common import JobOutcome
from .cpubound import cpu_bound_command, cpu_bound_env, remove_params, store_params

if TYPE_CHECKING:  # pragma: no cover
    from .models import TaskRun


class DetachedBackend(ABC):
    """Start the jobs of detached task runs and report their outcome.

    A cpu bound task declared with `detached="<name>"` runs on a job which the
    backend registered under that name starts, for instance a kubernetes job
    or a container on a server. The consumer does not wait for it: the job
    executes the `command` it is given, which stores the result of the run in
    the broker, and any consumer records the end of the run, asking the
    backend for the outcome of the job only when no result was stored.

    A backend is registered with a consumer via
    [TaskConsumer.register_detached_backend][fluid.scheduler.TaskConsumer.register_detached_backend].
    Every consumer which may record the end of a run should register it,
    since the backend which started a job is the only one able to read it.
    """

    name: str = ""
    """Name the tasks refer to the backend with, for instance `k8s`"""

    async def launch(
        self, task_run: Annotated[TaskRun, Doc("The detached task run")]
    ) -> str:
        """Start the job of a detached task run and return its id.

        The params of the run are stored in the broker for the job to read,
        and removed again when the job could not be started.
        """
        await store_params(task_run)
        try:
            return await self.start(
                task_run,
                cpu_bound_command(task_run, detached=True),
                cpu_bound_env(task_run),
            )
        except BaseException:
            await remove_params(task_run)
            raise

    @abstractmethod
    async def start(
        self,
        task_run: Annotated[TaskRun, Doc("The detached task run")],
        command: Annotated[
            list[str],
            Doc(
                "Command which executes the run to completion. It is the command "
                "line of this consumer with its `serve` command replaced by "
                "`exec`, which fits a job running the same image. A backend "
                "starting from a different entry point can rebuild it from "
                "the `exec` arguments instead."
            ),
        ],
        env: Annotated[
            dict[str, str],
            Doc(
                "Environment variables to add to the ones of the job, "
                "the task `env` included"
            ),
        ],
    ) -> str:
        """Start the job and return its id, without waiting for it.

        The id is stored with the run and handed back to
        [outcomes][fluid.scheduler.DetachedBackend.outcomes], so it must
        identify the job across restarts of the consumer.
        """

    @abstractmethod
    async def outcomes(
        self,
        job_ids: Annotated[
            Collection[str], Doc("Ids of the jobs, as returned by start")
        ],
    ) -> dict[str, JobOutcome]:
        """Return the outcome of the given jobs, by job id.

        A job missing from the result is taken to no longer exist, and its
        run fails unless it stored a result. An exception leaves every run of
        the backend alone until the next check.
        """
