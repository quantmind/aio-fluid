from __future__ import annotations

import logging
import os
from datetime import datetime
from typing import TYPE_CHECKING, Any, Awaitable, Callable, Iterable

from pydantic import BaseModel, Field, ValidationError

from fluid.utils.dates import utcnow

from .common import JobOutcome, JobStatus
from .errors import TaskError, TaskRunError
from .models import Task, TaskRun, TaskState

try:
    from .k8s_job import k8s_job_outcomes, launch_k8s_job
except ImportError:  # pragma: no cover
    k8s_job_outcomes = None  # type: ignore[assignment]
    launch_k8s_job = None  # type: ignore[assignment]

if TYPE_CHECKING:  # pragma: no cover
    from .consumer import TaskConsumer, TaskManager


logger = logging.getLogger(__name__)

JobLauncher = Callable[[TaskRun], Awaitable[tuple[str, str]]]
"""Launch the job of a detached task run, returning its namespace and name"""
JobOutcomes = Callable[[Iterable[str]], Awaitable[dict[tuple[str, str], JobOutcome]]]
"""Return the outcome of the jobs in the given namespaces, by namespace and
name"""

RESULT_STATES = frozenset((TaskState.success, TaskState.failure, TaskState.aborted))


class DetachedRun(BaseModel):
    """A detached task run stored in the broker"""

    run: dict[str, Any] = Field(description="The task run, dumped as JSON")
    namespace: str = Field(description="Namespace of the job")
    job_name: str = Field(description="Name of the job")

    @property
    def name(self) -> str:
        """Name of the task"""
        return str(self.run["task"])


class TaskRunResult(BaseModel):
    """The result of a detached task run, stored by the process executing it"""

    state: TaskState = Field(description="Final state of the task run")
    end: datetime = Field(description="When the task run ended")
    error: str = Field(default="", description="Error or abort reason")


async def store_result(
    task_manager: TaskManager, task_run: TaskRun, error: str
) -> None:
    """Store the result of a task run when it is executed detached.

    Called by the process executing the task run, it does nothing for a task
    run which is not detached or did not finish.
    """
    if not task_run.task.runs_detached or task_run.state not in RESULT_STATES:
        return
    assert task_run.end is not None
    result = TaskRunResult(state=task_run.state, end=task_run.end, error=error)
    await task_manager.broker.set_task_result(
        task_run.id,
        result.model_dump_json(),
        ttl=task_manager.config.detached_result_ttl,
    )


async def no_launcher(task_run: TaskRun) -> tuple[str, str]:  # pragma: no cover
    raise TaskError("detached task runs require the k8s extra")


class DetachedRuns:
    """Launch detached task runs and record their end.

    A cpu bound task declared with `K8sConfig(detached=True)` runs on a
    kubernetes job which the consumer launches and does not wait for. The run
    is stored in the broker, the process executing it stores its result there
    too, and every consumer periodically records the end of the detached runs
    which finished, from the stored result or, when the job died before
    storing one, from the status of the job.

    Nothing about a detached run lives in the memory of the consumer which
    launched it, so the run survives a restart or a redeploy of the consumers.
    """

    def __init__(
        self,
        task_consumer: TaskConsumer,
        *,
        launcher: JobLauncher | None = None,
        job_outcomes: JobOutcomes | None = None,
    ) -> None:
        in_cluster = bool(os.getenv("KUBERNETES_SERVICE_HOST"))
        self.task_consumer = task_consumer
        self.launcher: JobLauncher = launcher or (
            launch_k8s_job if in_cluster and launch_k8s_job is not None else no_launcher
        )
        self.job_outcomes: JobOutcomes | None = job_outcomes or (
            k8s_job_outcomes if in_cluster else None
        )
        self._unknown: set[str] = set()

    async def launch(self, task_run: TaskRun) -> None:
        """Launch the job of a task run and store the run in the broker.

        It returns as soon as the job is created, the consumer worker is then
        free to consume the next task run.
        """
        consumer = self.task_consumer
        broker = consumer.broker
        task_run.set_state(TaskState.running)
        try:
            namespace, job_name = await self.launcher(task_run)
            record = DetachedRun(
                run=task_run.model_dump(mode="json"),
                namespace=namespace,
                job_name=job_name,
            )
            await broker.add_detached_run(task_run.id, record.model_dump_json())
        except Exception as exc:
            task_run.logger.exception("%s - detached job not launched", task_run.id)
            task_run.set_state(TaskState.failure)
            await broker.remove_task_run(task_run)
            if retry_task_run := task_run._maybe_failure_retry(exc):
                await consumer._queue_task_run(retry_task_run)
            await consumer._update_task_run_status(task_run)
            return
        task_run.logger.info("%s - detached on job %s", task_run.id, job_name)

    async def reconcile(self) -> None:
        """Record the end of the detached task runs which finished"""
        broker = self.task_consumer.broker
        entries = await broker.get_detached_runs()
        if not entries:
            return
        runs: dict[str, DetachedRun] = {}
        for run_id, data in entries.items():
            try:
                runs[run_id] = DetachedRun.model_validate_json(data)
            except ValidationError as exc:
                logger.error("dropping malformed detached run %s - %s", run_id, exc)
                await broker.claim_detached_run(run_id)
        # jobs are listed before the results are read: a job which finished
        # stored its result before exiting, so it is never missed
        outcomes = await self._job_outcomes(run.namespace for run in runs.values())
        for run_id, run in runs.items():
            if result := await self._result(run_id, run, outcomes):
                await self._finish(run_id, run, result)

    async def _job_outcomes(
        self, namespaces: Iterable[str]
    ) -> dict[tuple[str, str], JobOutcome] | None:
        if self.job_outcomes is None:
            return None
        try:
            return await self.job_outcomes(set(namespaces))
        except Exception:
            logger.exception("could not read the jobs of detached task runs")
            return None

    async def _result(
        self,
        run_id: str,
        run: DetachedRun,
        outcomes: dict[tuple[str, str], JobOutcome] | None,
    ) -> TaskRunResult | None:
        if data := await self.task_consumer.broker.get_task_result(run_id):
            return TaskRunResult.model_validate_json(data)
        if outcomes is None:
            # the jobs could not be read, wait for the next check
            return None
        outcome = outcomes.get((run.namespace, run.job_name))
        if outcome is None:
            return TaskRunResult(
                state=TaskState.failure,
                end=utcnow(),
                error=f"job {run.job_name} not found and no result stored",
            )
        match outcome.status:
            case JobStatus.active:
                return None
            case JobStatus.failed:
                return TaskRunResult(
                    state=TaskState.failure,
                    end=utcnow(),
                    error=f"job {run.job_name} failed: {outcome.reason or 'unknown'}",
                )
            case _:
                logger.warning(
                    "job %s succeeded without storing a result", run.job_name
                )
                return TaskRunResult(state=TaskState.success, end=utcnow())

    async def _finish(
        self, run_id: str, run: DetachedRun, result: TaskRunResult
    ) -> None:
        consumer = self.task_consumer
        broker = consumer.broker
        task = consumer.registry.get(run.name)
        if task is None:
            # leave it for a consumer which knows the task, for instance one
            # not yet replaced during a rolling deploy
            if run_id not in self._unknown:
                self._unknown.add(run_id)
                logger.error(
                    "detached run %s of unknown task %s left in the broker",
                    run_id,
                    run.name,
                )
            return
        if not await broker.claim_detached_run(run_id):
            # another consumer is recording it
            return
        task_run = self._task_run(task, run)
        task_run.set_state(result.state, result.end)
        await broker.remove_task_run(task_run)
        await broker.pop_task_params(run_id)
        await broker.remove_task_result(run_id)
        if result.state is TaskState.failure:
            task_run.logger.warning(
                "%s - detached - failure - %s", run_id, result.error
            )
            if retry_task_run := task_run._maybe_failure_retry(
                TaskRunError(result.error)
            ):
                await consumer._queue_task_run(retry_task_run)
        elif result.state is TaskState.aborted:
            task_run.logger.info("%s - detached - aborted - %s", run_id, result.error)
        await consumer._update_task_run_status(task_run)

    def _task_run(self, task: Task, run: DetachedRun) -> TaskRun:
        data = dict(run.run)
        params_data = data["params"]
        try:
            params = task.params_model.model_validate(params_data)
        except ValidationError:
            # params are stored with secrets masked, they are only reported
            params = task.params_model.model_construct(**params_data)
        data.update(task=task, params=params, task_manager=self.task_consumer)
        return TaskRun(**data)
