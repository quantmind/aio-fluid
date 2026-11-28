from __future__ import annotations

import logging
from datetime import datetime
from typing import TYPE_CHECKING, Any

from pydantic import BaseModel, Field, ValidationError

from fluid.utils.dates import utcnow

from .backends import DetachedBackend
from .common import JobOutcome, JobStatus
from .errors import TaskError, TaskRunError
from .models import Task, TaskRun, TaskState

if TYPE_CHECKING:  # pragma: no cover
    from .consumer import TaskConsumer, TaskManager


logger = logging.getLogger(__name__)

RESULT_STATES = frozenset((TaskState.success, TaskState.failure, TaskState.aborted))


class DetachedRun(BaseModel):
    """A detached task run stored in the broker"""

    run: dict[str, Any] = Field(description="The task run, dumped as JSON")
    backend: str = Field(description="Name of the backend which started the job")
    job_id: str = Field(description="Id of the job, given by the backend")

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
    """Store the result of a detached task run.

    Called by the process executing the task run, it does nothing for a task
    run which did not finish.
    """
    if task_run.state not in RESULT_STATES:
        return
    assert task_run.end is not None
    result = TaskRunResult(state=task_run.state, end=task_run.end, error=error)
    await task_manager.broker.set_task_result(
        task_run.id,
        result.model_dump_json(),
        ttl=task_manager.config.detached_result_ttl,
    )


class DetachedRuns:
    """Launch detached task runs and record their end.

    A cpu bound task declared with `detached="<name>"` runs on a job which the
    [DetachedBackend][fluid.scheduler.DetachedBackend] of that name starts,
    and the consumer does not wait for it. The run is stored in the broker,
    the process executing it stores its result there too, and every consumer
    periodically records the end of the detached runs which finished, from
    the stored result or, when the job died before storing one, from the
    outcome of the job the backend reports.

    Nothing about a detached run lives in the memory of the consumer which
    launched it, so the run survives a restart or a redeploy of the consumers.
    """

    def __init__(self, task_consumer: TaskConsumer) -> None:
        self.task_consumer = task_consumer
        self.backends: dict[str, DetachedBackend] = {}
        self._logged: set[str] = set()

    def register(self, backend: DetachedBackend) -> None:
        """Register a backend, replacing any other with the same name"""
        if not backend.name:
            raise TaskError("a detached backend requires a name")
        self.backends[backend.name] = backend

    def backend_for(self, task: Task) -> DetachedBackend | None:
        """The backend running the task detached, if this consumer has it.

        A task without one runs attached, in a subprocess or a job the
        consumer waits for, which is how a detached task runs locally.
        """
        if not task.detached:
            return None
        backend = self.backends.get(task.detached)
        if backend is None:
            self._log_once(
                f"task:{task.name}",
                logging.WARNING,
                "task %s is detached on backend %s, which this consumer does "
                "not have - it runs attached",
                task.name,
                task.detached,
            )
        return backend

    async def launch(self, task_run: TaskRun, backend: DetachedBackend) -> None:
        """Launch the job of a task run and store the run in the broker.

        It returns as soon as the job is started, the consumer worker is then
        free to consume the next task run.
        """
        consumer = self.task_consumer
        broker = consumer.broker
        task_run.set_state(TaskState.running)
        try:
            job_id = await backend.launch(task_run)
            record = DetachedRun(
                run=task_run.model_dump(mode="json"),
                backend=backend.name,
                job_id=job_id,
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
        task_run.logger.info(
            "%s - detached on %s job %s", task_run.id, backend.name, job_id
        )

    async def reconcile(self) -> None:
        """Record the end of the detached task runs which finished"""
        broker = self.task_consumer.broker
        entries = await broker.get_detached_runs()
        if not entries:
            return
        by_backend: dict[str, dict[str, DetachedRun]] = {}
        for run_id, data in entries.items():
            try:
                run = DetachedRun.model_validate_json(data)
            except ValidationError as exc:
                logger.error("dropping malformed detached run %s - %s", run_id, exc)
                await broker.claim_detached_run(run_id)
            else:
                by_backend.setdefault(run.backend, {})[run_id] = run
        for name, runs in by_backend.items():
            # jobs are read before the results: a job which finished stored
            # its result before exiting, so it is never missed
            outcomes = await self._job_outcomes(name, runs)
            for run_id, run in runs.items():
                if result := await self._result(run_id, run, outcomes):
                    await self._finish(run_id, run, result)

    async def _job_outcomes(
        self, name: str, runs: dict[str, DetachedRun]
    ) -> dict[str, JobOutcome] | None:
        backend = self.backends.get(name)
        if backend is None:
            # leave the jobs for a consumer which has the backend, a stored
            # result is still recorded
            for run_id in runs:
                self._log_once(
                    f"backend:{run_id}",
                    logging.ERROR,
                    "detached run %s on unknown backend %s left in the broker",
                    run_id,
                    name,
                )
            return None
        try:
            return await backend.outcomes([run.job_id for run in runs.values()])
        except Exception:
            logger.exception("could not read the %s jobs of detached runs", name)
            return None

    async def _result(
        self,
        run_id: str,
        run: DetachedRun,
        outcomes: dict[str, JobOutcome] | None,
    ) -> TaskRunResult | None:
        if data := await self.task_consumer.broker.get_task_result(run_id):
            return TaskRunResult.model_validate_json(data)
        if outcomes is None:
            # the jobs could not be read, wait for the next check
            return None
        outcome = outcomes.get(run.job_id)
        if outcome is None:
            return TaskRunResult(
                state=TaskState.failure,
                end=utcnow(),
                error=f"job {run.job_id} not found and no result stored",
            )
        match outcome.status:
            case JobStatus.active:
                return None
            case JobStatus.failed:
                return TaskRunResult(
                    state=TaskState.failure,
                    end=utcnow(),
                    error=f"job {run.job_id} failed: {outcome.reason or 'unknown'}",
                )
            case _:
                logger.warning("job %s succeeded without storing a result", run.job_id)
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
            self._log_once(
                f"task-run:{run_id}",
                logging.ERROR,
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

    def _log_once(self, key: str, level: int, msg: str, *args: Any) -> None:
        if key not in self._logged:
            self._logged.add(key)
            logger.log(level, msg, *args)
