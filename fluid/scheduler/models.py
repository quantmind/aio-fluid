from __future__ import annotations

import asyncio
import enum
import inspect
import logging
import os
from dataclasses import dataclass, field
from datetime import datetime, timedelta
from typing import (
    TYPE_CHECKING,
    Any,
    Callable,
    Coroutine,
    Generic,
    NamedTuple,
    Self,
    Sequence,
    TypeAliasType,
    cast,
    get_args,
    get_origin,
    overload,
)

from pydantic import BaseModel, Field, field_serializer
from pydantic_core import to_json
from redis.asyncio.lock import Lock
from typing_extensions import Annotated, Doc, TypedDict, TypeVar

from fluid import settings
from fluid.utils.data import compact_dict
from fluid.utils.dates import as_utc, utcnow
from fluid.utils.text import create_uid, trim_docstring

from .common import is_in_cpu_process, params_dump
from .cpubound import run_in_subprocess
from .errors import TaskAbortedError, TaskDecoratorError, TaskRunError
from .scheduler_crontab import Scheduler

try:
    from .k8s_job import run_on_k8s_job
except ImportError:  # pragma: no cover
    run_on_k8s_job = None  # type: ignore[assignment]


if TYPE_CHECKING:
    from .consumer import TaskManager


TaskExecutor = Callable[["TaskRun"], Coroutine[Any, Any, Any]]
RandomizeType = Callable[[], float | int]
TP = TypeVar("TP", bound=BaseModel)
TD = TypeVar("TD", default=Any)
"""Type of the task manager dependencies, defaults to `Any`."""


@dataclass(frozen=True)
class RetryPolicy:
    """Retry policy for task execution failures.

    ```python
    from fluid.scheduler import RetryPolicy, task

    @task(retry=RetryPolicy(max_attempts=3, wait=2.0, backoff=2.0))
    async def my_task(ctx: TaskRun) -> None:
        ...
    ```
    """

    max_attempts: int | None = None
    """Maximum number of retry attempts, not counting the initial attempt.
    If None, there is no limit on the number of attempts."""

    wait: float = 1.0
    """Base wait time in seconds before the first retry."""

    backoff: float = 1.0
    """Multiplier applied to `wait` on each successive attempt.
    Use `1.0` for fixed delay, `2.0` for exponential backoff."""

    max_wait: float = 60.0
    """Upper bound on wait time in seconds regardless of backoff."""

    exceptions: tuple[type[Exception], ...] = ()
    """Exception types that trigger a retry. Empty tuple matches all exceptions."""

    def delay(self, attempt: int) -> float:
        """Compute wait time before the given attempt number (1-based)."""
        return min(self.wait * (self.backoff ** (attempt - 1)), self.max_wait)

    def matches(self, exc: Exception) -> bool:
        """Return True if this exception should trigger a retry."""
        if not self.exceptions:
            return True
        return isinstance(exc, self.exceptions)

    def info(self) -> RetryPolicyInfo:
        """Return a serializable view of the retry policy"""
        return RetryPolicyInfo(
            max_attempts=self.max_attempts,
            wait=self.wait,
            backoff=self.backoff,
            max_wait=self.max_wait,
            exceptions=[exc.__name__ for exc in self.exceptions],
        )


class RetryPolicyInfo(BaseModel):
    max_attempts: int | None = Field(
        default=None, description="Maximum number of retry attempts"
    )
    wait: float = Field(description="Base wait time in seconds before the first retry")
    backoff: float = Field(description="Multiplier applied to wait on each attempt")
    max_wait: float = Field(description="Upper bound on wait time in seconds")
    exceptions: list[str] = Field(
        default_factory=list,
        description="Exception names which trigger a retry, empty means all",
    )


class EmptyParams(BaseModel):
    pass


class TaskPriority(enum.StrEnum):
    """Priority level for task execution ordering."""

    high = enum.auto()
    """Execute before medium and low priority tasks."""
    medium = enum.auto()
    """Default priority level."""
    low = enum.auto()
    """Execute after high and medium priority tasks."""


class TaskState(enum.StrEnum):
    """Lifecycle state of a task run."""

    init = enum.auto()
    """Task has been created but not yet queued."""
    queued = enum.auto()
    """Task is waiting in the queue to be picked up by a worker."""
    running = enum.auto()
    """Task is currently being executed."""
    success = enum.auto()
    """Task completed successfully."""
    failure = enum.auto()
    """Task raised an exception during execution."""
    aborted = enum.auto()
    """Task was cancelled before completion."""
    rate_limited = enum.auto()
    """Task execution was deferred due to rate limiting."""
    interrupted = enum.auto()
    """Task was interrupted by a worker shutdown before it could complete."""

    @property
    def is_failure(self) -> bool:
        """Return True if this state is a failure state"""
        return self is TaskState.failure

    @property
    def is_done(self) -> bool:
        """Return True if this state is a finished state"""
        return self in FINISHED_STATES


FINISHED_STATES = frozenset(
    (
        TaskState.success,
        TaskState.failure,
        TaskState.aborted,
        TaskState.rate_limited,
        TaskState.interrupted,
    )
)


class TaskManagerConfig(BaseModel):
    """Task manager configuration"""

    schedule_tasks: bool = Field(
        default_factory=lambda: not is_in_cpu_process(),
        description="Schedule tasks or sleep",
    )
    consume_tasks: bool = Field(default=True, description="Consume tasks or sleep")
    max_concurrent_tasks: int = Field(
        default_factory=lambda: settings.MAX_CONCURRENT_TASKS,
        description=(
            "The number of coroutine workers consuming tasks. "
            "Each worker consumes one task at a time, therefore, "
            "this number is the maximum number of tasks that can run concurrently."
            "It can be configured via the `FLUID_MAX_CONCURRENT_TASKS` environment "
            "variable, and by default is set to 5."
        ),
    )
    sleep_millis: int = Field(
        default_factory=lambda: settings.SLEEP_MILLIS,
        description=(
            "Milliseconds to async sleep when no tasks available to consume."
            "This value can be configured via the `FLUID_SLEEP_MILLIS` environment "
            "variable, and by default is set to 1000 milliseconds (1 second)."
        ),
    )
    detached_poll_millis: int = Field(
        default_factory=lambda: settings.DETACHED_POLL_MILLIS,
        description=(
            "Milliseconds between two checks of the detached task runs. "
            "It can be configured via the `FLUID_DETACHED_POLL_MILLIS` environment "
            "variable, and by default is set to 10000 milliseconds (10 seconds)."
        ),
    )
    detached_result_ttl: int = Field(
        default_factory=lambda: settings.DETACHED_RESULT_TTL,
        description=(
            "Seconds the result of a detached task run is kept in the broker "
            "until a consumer records it. It can be configured via the "
            "`FLUID_DETACHED_RESULT_TTL` environment variable, and by default "
            "is set to 7 days."
        ),
    )
    broker_url: str = ""

    @property
    def sleep(self) -> float:
        """Sleep time in seconds"""
        return self.sleep_millis / 1000.0

    @property
    def detached_poll(self) -> float:
        """Seconds between two checks of the detached task runs"""
        return self.detached_poll_millis / 1000.0


class TaskInfoBase(BaseModel):
    name: str = Field(description="Task name")
    short_description: str = Field(default="", description="Task short description")
    description: str = Field(description="Task description")
    module: str = Field(description="Task module")
    priority: TaskPriority = Field(description="Task priority")
    cpu_bound: bool = Field(default=False, description="Whether the task is CPU bound")
    max_concurrency: int = Field(
        default=0,
        description="How many task runs can execute concurrently, 0 means no limit",
    )
    schedule: str | None = Field(default=None, description="Task schedule")
    tags: frozenset[str] = Field(default_factory=frozenset, description="Task tags")
    timeout_seconds: int = Field(default=60, description="Task timeout in seconds")
    k8s_config: K8sConfig | None = Field(
        default=None, description="Kubernetes configuration for the task"
    )
    retry: RetryPolicyInfo | None = Field(
        default=None, description="Retry policy for general execution failures"
    )
    rate_limit_retry: RetryPolicyInfo | None = Field(
        default=None, description="Retry policy for rate limit errors"
    )
    env: dict[str, str] = Field(
        default_factory=dict,
        description="Extra environment variables injected into the task process",
    )


class TaskInfoUpdate(BaseModel):
    enabled: bool = Field(default=True, description="Task enabled")
    last_run_end: datetime | None = Field(
        default=None, description="Task last run end as milliseconds since epoch"
    )
    last_run_duration: timedelta | None = Field(
        default=None, description="Task last run duration in milliseconds"
    )
    last_run_state: TaskState | None = Field(
        default=None, description="State of last task run"
    )


class TaskInfo(TaskInfoBase, TaskInfoUpdate):
    pass


class QueuedTask(BaseModel):
    """A task to be queued"""

    run_id: str = Field(description="Task run id")
    task: str = Field(description="Task name")
    params: dict[str, Any] = Field(description="Task parameters")
    priority: TaskPriority | None = Field(default=None, description="Task priority")


class K8sResourceRequirements(TypedDict, total=False):
    """CPU and memory limits/requests for a Kubernetes container."""

    limits: dict[str, str]
    requests: dict[str, str]


class K8sConfig(BaseModel):
    """Kubernetes configuration for tasks run on Kubernetes cluster.
    This configuration is used by the task consumer to run tasks
    on Kubernetes Jobs.

    ```python
    from fluid.scheduler import K8sConfig
    ```

    This is used when the task consumer runs inside a Kubernetes cluster
    and the task is marked as CPU bound.
    """

    namespace: str = Field(
        default_factory=lambda: os.getenv(
            "FLUID_TASK_CONSUMER_K8S_NAMESPACE", "default"
        ),
        description="Kubernetes namespace where the task consumer deployment run",
    )
    deployment: str = Field(
        default_factory=lambda: os.getenv(
            "FLUID_TASK_CONSUMER_K8S_DEPLOYMENT", "fluid-task"
        ),
        description="Kubernetes deployment of the task consumer",
    )
    container: str = Field(
        default_factory=lambda: os.getenv("FLUID_TASK_CONSUMER_K8S_CONTAINER", "main"),
        description="Kubernetes container",
    )
    resources: K8sResourceRequirements | None = Field(
        default=None,
        description="Kubernetes resource limits and requests for the container",
    )
    job_ttl: int = Field(
        default_factory=lambda: int(
            os.getenv("FLUID_TASK_CONSUMER_K8S_JOB_TTL", "300")
        ),
        description="Time to live for k8s Job after completion",
    )
    sleep: float = Field(
        default_factory=lambda: float(
            os.getenv("FLUID_TASK_CONSUMER_K8S_SLEEP", "2.0")
        ),
        description="Amount to async sleep while waiting for completion of k8s Job",
    )
    detached: bool = Field(
        default=False,
        description=(
            "Run the Job detached: the consumer does not wait for it, the Job "
            "survives a restart or a redeploy of the consumer, and any consumer "
            "records its outcome once it finishes"
        ),
    )


class Task(NamedTuple, Generic[TP]):
    """A Task configuration.

    This is not created directly, but rather through the use
    of the [@task][fluid.scheduler.task] decorator.

    Executes any time it is invoked
    """

    name: str
    """Task name - unique identifier"""
    executor: TaskExecutor
    """Task executor function"""
    params_model: Annotated[type[TP], Doc("Pydantic model for task parameters")]
    logger: logging.Logger
    """Task logger"""
    cpu_executor: TaskExecutor | None = None
    """Function of a cpu bound task, run by the process executing it.

    A cpu bound task has the subprocess runner as its `executor` and the
    function it was declared with here, so the process which executes the task
    can call it directly instead of spawning another one for it.
    """
    module: str = ""
    """Task python module"""
    short_description: str = ""
    """Short task description - one line"""
    description: str = ""
    """Task description - obtained from the executor docstring if not provided"""
    schedule: Scheduler | None = None
    """Task schedule - None means the task is not scheduled"""
    randomize: RandomizeType | None = None
    """Randomize function for task schedule"""
    max_concurrency: int = 0
    """how many tasks can be run concurrently - 0 means no limit"""
    timeout_seconds: int = 60
    """Task timeout in seconds - how long the task can run before being aborted"""
    priority: TaskPriority = TaskPriority.medium
    """Task priority - high, medium, low"""
    k8s_config: K8sConfig | None = None
    """Kubernetes configuration for tasks run on Kubernetes cluster."""
    tags: frozenset[str] = frozenset()
    """Task tags - used for categorization and filtering of tasks"""
    retry: RetryPolicy | None = None
    """Retry policy for general execution failures."""
    rate_limit_retry: RetryPolicy | None = None
    """Retry policy when the executor raises `RateLimitError`."""
    env: dict[str, str] = {}
    """Extra environment variables injected into the subprocess or k8s job."""

    @property
    def cpu_bound(self) -> bool:
        """True if the task is CPU bound"""
        return self.cpu_executor is not None

    def run_executor(self, *, in_process: bool = False) -> TaskExecutor:
        """The function which runs the task.

        A cpu bound task is executed by the `exec` command of the task manager
        client, which runs it to completion in its own process. `in_process`
        is true there, and the function the task was declared with is called
        directly. Anywhere else `executor` is called, and for a cpu bound task
        that is the runner which spawns the `exec` command.
        """
        if in_process and self.cpu_executor is not None:
            return self.cpu_executor
        return self.executor

    @property
    def detached(self) -> bool:
        """True if the task is declared detached via
        [K8sConfig.detached][fluid.scheduler.K8sConfig.detached]"""
        return self.k8s_config is not None and self.k8s_config.detached

    @property
    def runs_detached(self) -> bool:
        """True if runs of this task are executed detached.

        A detached task runs detached only on a kubernetes job, which is when
        the consumer runs inside a cluster. Anywhere else it runs in a
        subprocess and the consumer waits for it, as for any cpu bound task.
        """
        return (
            self.detached
            and run_on_k8s_job is not None
            and self.executor is run_on_k8s_job
        )

    def get_k8s_config(self) -> K8sConfig:
        """Get Kubernetes configuration for this task"""
        return self.k8s_config or K8sConfig()

    def info(self, **params: Any) -> TaskInfo:
        """Return task info object"""
        params.update(
            name=self.name,
            short_description=self.short_description,
            description=self.description,
            module=self.module,
            priority=self.priority,
            cpu_bound=self.cpu_bound,
            max_concurrency=self.max_concurrency,
            schedule=str(self.schedule) if self.schedule else None,
            tags=self.tags,
            timeout_seconds=self.timeout_seconds,
            k8s_config=self.k8s_config,
            retry=self.retry.info() if self.retry else None,
            rate_limit_retry=(
                self.rate_limit_retry.info() if self.rate_limit_retry else None
            ),
            env=self.env,
        )
        return TaskInfo(**compact_dict(params))


class TaskRun(BaseModel, Generic[TP, TD], arbitrary_types_allowed=True):
    """A TaskRun contains all the data generated by a Task run

    This model is never initialized directly, it is created by the TaskManager
    """

    id: str = Field(description="Unique task run id")
    task: Task = Field(description="Task to be executed")
    priority: TaskPriority = Field(description="Task priority")
    params: TP = Field(description="Task parameters")
    state: TaskState = Field(default=TaskState.init, description="Task state")
    task_manager: TaskManager = Field(exclude=True, repr=False)
    queued: datetime | None = None
    start: datetime | None = None
    end: datetime | None = None
    execute_after: datetime | None = Field(
        default=None,
        description="Do not execute before this UTC timestamp. Set by retry logic.",
    )
    rate_limit_attempt: int = Field(
        default=0,
        description="Number of rate-limit retries already consumed.",
    )
    retry_attempt: int = Field(
        default=0,
        description="Number of failure retries already consumed.",
    )
    from_run_id: str = Field(
        default="",
        description=(
            "ID of the task run that queued this one, empty when the run was "
            "not queued from another task run."
        ),
    )
    root_run_id: str = Field(
        default="",
        description=(
            "ID of the first task run in the chain, shared by every run queued "
            "from it, directly or indirectly. Empty for a run that starts a chain."
        ),
    )

    def abort(self, reason: str = "") -> None:
        """Abort the task run by raising
        [TaskAbortedError][fluid.scheduler.errors.TaskAbortedError].
        """
        raise TaskAbortedError(reason) from None

    @field_serializer("task")
    def _serialize_task(self, task: Task, _info: Any) -> str:
        return task.name

    @property
    def logger(self) -> logging.Logger:
        return self.task.logger

    @property
    def in_queue(self) -> timedelta | None:
        if self.queued and self.start:
            return self.start - self.queued
        return None

    @property
    def duration(self) -> timedelta | None:
        if self.start and self.end:
            return self.end - self.start
        return None

    @property
    def duration_ms(self) -> float | None:
        duration = self.duration
        if duration is not None:
            return round(1000 * duration.total_seconds(), 2)
        return None

    @property
    def total(self) -> timedelta | None:
        if self.queued and self.end:
            return self.end - self.queued
        return None

    @property
    def name(self) -> str:
        return self.task.name

    @property
    def name_id(self) -> str:
        return f"{self.task.name}.{self.id}"

    @property
    def is_done(self) -> bool:
        return self.state.is_done

    @property
    def is_failure(self) -> bool:
        return self.state.is_failure

    @property
    def deps(self) -> TD:
        """Dependencies of the [TaskManager][fluid.scheduler.TaskManager]
        running this task.

        Annotate the second type parameter to type them, for example
        `TaskRun[MyParams, MyDeps]`. It defaults to `Any`, therefore
        `TaskRun` and `TaskRun[MyParams]` keep working unchanged.
        """
        return cast(TD, self.task_manager.deps)

    def set_state(
        self,
        state: TaskState,
        state_time: datetime | None = None,
    ) -> None:
        """Set the state of the task run, with proper handling of timestamps
        and state transitions.

        This method is called by the task consumer and should not be called directly
        by the task executor.
        """
        if self.state == state:
            return
        state_time = as_utc(state_time)
        match (self.state, state):
            case (TaskState.init, TaskState.queued):
                self.queued = state_time
                self.state = state
                self._dispatch()
            case (TaskState.init, _):
                self.set_state(TaskState.queued, state_time)
                self.set_state(state, state_time)
            case (TaskState.queued, TaskState.running):
                self.start = state_time
                self.state = state
                self._dispatch()
            case (
                TaskState.queued,
                TaskState.success
                | TaskState.aborted
                | TaskState.rate_limited
                | TaskState.failure,
            ):
                self.set_state(TaskState.running, state_time)
                self.set_state(state, state_time)
            case (
                TaskState.running,
                TaskState.success
                | TaskState.aborted
                | TaskState.rate_limited
                | TaskState.failure
                | TaskState.interrupted,
            ):
                self.end = state_time
                self.state = state
                self._dispatch()
            case _:
                raise TaskRunError(f"invalid state transition {self.state} -> {state}")

    async def queue(
        self,
        task: Annotated[
            str | Task,
            Doc(
                "The task or task name,"
                " if a task name it must be registered with the task manager."
            ),
        ],
        *,
        run_id: Annotated[
            str,
            Doc("Unique ID for the task run. If not provided a new UUID is generated."),
        ] = "",
        priority: Annotated[
            TaskPriority | None, Doc("Override the default task priority if provided")
        ] = None,
        **params: Annotated[
            Any,
            Doc(
                "The optional parameters for the task run. "
                "They must match the task params model"
            ),
        ],
    ) -> TaskRun:
        """Queue another task from within this task run.

        The new run records this run in
        [from_run_id][fluid.scheduler.TaskRun.from_run_id] and inherits its
        [root_run_id][fluid.scheduler.TaskRun.root_run_id], so a chain of tasks
        queued this way can be traced back to the run that started it.

        This returns as soon as the run is on the queue, it does not wait for it
        to execute.
        """
        return await self.task_manager.queue(
            task,
            run_id=run_id,
            priority=priority,
            from_task_run=self,
            **params,
        )

    def lock(self, timeout: float | None = None, name: str | None = None) -> Lock:
        """Get a lock for this task run"""
        lock_name = f"tasks:{self.name}"
        if name:
            lock_name = f"{lock_name}:{name}"
        return self.task_manager.broker.lock(lock_name, timeout=timeout)

    def queue_dump_json(self) -> bytes:
        """Serialize the task run for the task queue

        Params are dumped with secret values revealed so they survive the
        round-trip through the queue - all other dumps keep secrets masked.
        """
        data = self.model_dump(mode="json", exclude={"params"})
        data["params"] = params_dump(self.params)
        return to_json(data)

    async def _execute(self, *, in_process: bool = False) -> None:
        try:
            self.set_state(TaskState.running)
            async with asyncio.timeout(self.task.timeout_seconds):
                executor = self.task.run_executor(in_process=in_process)
                await executor(self)  # type: ignore [arg-type]
        except TaskAbortedError:
            self.set_state(TaskState.aborted)
            raise
        except Exception:
            self.set_state(TaskState.failure)
            raise
        else:
            self.set_state(TaskState.success)

    def _maybe_rate_limit_retry(self, current_runs: int) -> Self | None:
        if current_runs < self.task.max_concurrency:
            return None
        if policy := self.task.rate_limit_retry:
            if (
                policy.max_attempts is None
                or self.rate_limit_attempt < policy.max_attempts
            ):
                attempt = self.rate_limit_attempt + 1
                delay = policy.delay(attempt)
                self.logger.info(
                    "%s - rate limited - retry %d/%s in %.1fs",
                    self.id,
                    attempt,
                    policy.max_attempts or "∞",
                    delay,
                )
                return self.model_copy(
                    update=dict(
                        execute_after=utcnow() + timedelta(seconds=delay),
                        rate_limit_attempt=attempt,
                    )
                )
        self.set_state(TaskState.rate_limited)
        return None

    def _maybe_failure_retry(self, exc: Exception) -> Self | None:
        if policy := self.task.retry:
            if policy.matches(exc) and (
                policy.max_attempts is None or self.retry_attempt < policy.max_attempts
            ):
                attempt = self.retry_attempt + 1
                delay = policy.delay(attempt)
                self.logger.warning(
                    "%s - failure - retry %d/%s in %.1fs",
                    self.id,
                    attempt,
                    policy.max_attempts or "∞",
                    delay,
                )
                return self.model_copy(
                    update=dict(
                        execute_after=utcnow() + timedelta(seconds=delay),
                        retry_attempt=attempt,
                        state=TaskState.init,
                        queued=None,
                        start=None,
                        end=None,
                    )
                )
        return None

    def _dispatch(self) -> None:
        self.task_manager.dispatcher.dispatch(self.model_copy())  # type: ignore [arg-type]


@dataclass
class TaskRunWaiter:
    task_manager: TaskManager
    uid: str = field(default_factory=create_uid)
    _runs: dict[str, TaskRun] = field(default_factory=dict)

    def event(self, state: TaskState) -> str:
        return f"{state}.{self.uid}"

    def __enter__(self) -> TaskRunWaiter:
        for state in FINISHED_STATES:
            self.task_manager.dispatcher.register_handler(self.event(state), self)
        return self

    def __exit__(self, exc_type: Any, exc_value: Any, traceback: Any) -> None:
        for state in FINISHED_STATES:
            self.task_manager.dispatcher.unregister_handler(self.event(state))

    def __call__(self, task_run: TaskRun) -> None:
        self._runs[task_run.id] = task_run

    async def wait(self, task_run: TaskRun, *, timeout: int | None = None) -> TaskRun:
        timeout = timeout or task_run.task.timeout_seconds
        async with asyncio.timeout(timeout):
            while True:
                if tr := self._runs.get(task_run.id):
                    if tr.is_done:
                        return tr
                await asyncio.sleep(0.01)


@overload
def task(
    executor: Annotated[TaskExecutor, Doc("The executor function for the task")],
) -> Task: ...


@overload
def task(
    *,
    name: Annotated[
        str | None,
        Doc(
            (
                "The name of the task. If None, the name will be derived "
                "from the executor function"
            )
        ),
    ] = None,
    schedule: Annotated[
        Scheduler | None,
        Doc("The schedule for the tas. If None, the task will not be scheduled"),
    ] = None,
    short_description: Annotated[
        str | None,
        Doc(
            (
                "A short description of the task. "
                "If not provided it will be extracted from the task function docstring "
                "first line"
            )
        ),
    ] = None,
    description: Annotated[
        str | None,
        Doc(
            (
                "A detailed description of the task. "
                "If not provided it will be extracted from the task function docstring"
            )
        ),
    ] = None,
    randomize: Annotated[
        RandomizeType | None,
        Doc("Randomization settings for the task"),
    ] = None,
    max_concurrency: Annotated[
        int | None,
        Doc(("The maximum number of concurrent executions of the task")),
    ] = None,
    priority: Annotated[
        TaskPriority | None,
        Doc("The priority of the task such as high, medium, low"),
    ] = None,
    cpu_bound: Annotated[
        bool | None,
        Doc("Whether the task is CPU bound"),
    ] = None,
    k8s_config: Annotated[
        K8sConfig | None,
        Doc("Kubernetes configuration - None means use the default configuration"),
    ] = None,
    timeout_seconds: Annotated[
        int | None,
        Doc("Task timeout in seconds - how long the task can run before being aborted"),
    ] = None,
    tags: Annotated[
        Sequence[str] | None,
        Doc("Task tags - used for categorization and filtering of tasks"),
    ] = None,
    retry: Annotated[
        RetryPolicy | None,
        Doc("Retry policy for execution failures"),
    ] = None,
    rate_limit_retry: Annotated[
        RetryPolicy | None,
        Doc("Retry policy when the task is rate limited by max_concurrency"),
    ] = None,
    env: Annotated[
        dict[str, str] | None,
        Doc("Extra environment variables injected into the subprocess or k8s job"),
    ] = None,
) -> TaskConstructor: ...


# implementation of the task decorator
def task(
    executor: Annotated[
        TaskExecutor | None,
        Doc("The executor function for the task"),
    ] = None,
    *,
    name: Annotated[
        str | None,
        Doc(
            (
                "The name of the task. If None, the name will be derived "
                "from the executor function"
            )
        ),
    ] = None,
    schedule: Annotated[
        Scheduler | None,
        Doc("The schedule for the tas. If None, the task will not be scheduled"),
    ] = None,
    short_description: Annotated[
        str | None,
        Doc(
            (
                "A short description of the task. "
                "If not provided it will be extracted from the task function docstring "
                "first line"
            )
        ),
    ] = None,
    description: Annotated[
        str | None,
        Doc(
            (
                "A detailed description of the task. "
                "If not provided it will be extracted from the task function docstring"
            )
        ),
    ] = None,
    randomize: Annotated[
        RandomizeType | None,
        Doc("Randomization settings for the task"),
    ] = None,
    max_concurrency: Annotated[
        int | None,
        Doc(("The maximum number of concurrent executions of the task")),
    ] = None,
    priority: Annotated[
        TaskPriority | None,
        Doc("The priority of the task such as high, medium, low"),
    ] = None,
    cpu_bound: Annotated[
        bool | None,
        Doc("Whether the task is CPU bound"),
    ] = None,
    k8s_config: Annotated[
        K8sConfig | None,
        Doc("Kubernetes configuration - None means use the default configuration"),
    ] = None,
    timeout_seconds: Annotated[
        int | None,
        Doc("Task timeout in seconds - how long the task can run before being aborted"),
    ] = None,
    tags: Annotated[
        Sequence[str] | None,
        Doc("Task tags - used for categorization and filtering of tasks"),
    ] = None,
    retry: Annotated[
        RetryPolicy | None,
        Doc("Retry policy for execution failures"),
    ] = None,
    rate_limit_retry: Annotated[
        RetryPolicy | None,
        Doc("Retry policy when the task is rate limited by max_concurrency"),
    ] = None,
    env: Annotated[
        dict[str, str] | None,
        Doc("Extra environment variables injected into the subprocess or k8s job"),
    ] = None,
) -> Task | TaskConstructor:
    """Decorator to create a [Task][fluid.scheduler.Task] from a function
    and optional parameters.

    This decorator can be used in two ways:

    - As a simple decorator of the executor function
    - As a function with keyword arguments for greater control
        over the task configuration
    """
    kwargs = compact_dict(
        name=name,
        schedule=schedule,
        short_description=short_description,
        description=description,
        randomize=randomize,
        max_concurrency=max_concurrency,
        priority=priority,
        cpu_bound=cpu_bound,
        k8s_config=k8s_config,
        timeout_seconds=timeout_seconds,
        tags=frozenset(tags) if tags is not None else None,
        retry=retry,
        rate_limit_retry=rate_limit_retry,
        env=env,
    )
    if kwargs and executor:
        raise TaskDecoratorError("cannot use positional parameters")
    elif kwargs:
        return TaskConstructor(**kwargs)
    elif not executor:
        raise TaskDecoratorError("this is a decorator cannot be invoked in this way")
    else:
        return TaskConstructor()(executor)


class TaskConstructor:
    def __init__(self, *, cpu_bound: bool | None = None, **kwargs: Any) -> None:
        self.cpu_bound = cpu_bound or False
        self.kwargs = kwargs

    def __call__(self, executor: TaskExecutor) -> Task:
        if self.cpu_bound:
            return self.cpu_bound_task(executor)
        else:
            return self.create_task(executor)

    def create_task(
        self,
        executor: TaskExecutor,
        defaults: dict[str, Any] | None = None,
    ) -> Task:
        kwargs: dict[str, Any] = self.kwargs_defaults(executor)
        if defaults:
            kwargs.update(defaults)
        kwargs.update(compact_dict(self.kwargs))
        name = kwargs["name"]
        module = kwargs.get("module") or settings.APP_NAME
        kwargs.update(
            executor=executor,
            logger=logging.getLogger(f"{module}.{name}"),
        )
        return Task(**kwargs)

    def cpu_bound_task(self, executor: TaskExecutor) -> Task:
        """Build a cpu bound task, keeping the function it was declared with.

        Which of the two runs is decided when the task run is executed rather
        than here, so the same task object works in a consumer, which spawns a
        process for it, and in that process, which runs it.
        """
        defaults = self.kwargs_defaults(executor) | dict(cpu_executor=executor)
        return self.create_task(run_cpu_bound, defaults)

    def kwargs_defaults(self, executor: TaskExecutor) -> dict[str, Any]:
        module = inspect.getmodule(executor)
        description = trim_docstring(inspect.getdoc(executor) or "")
        short_description = description.split("\n")[0].strip()
        return dict(
            name=get_name(executor),
            module=module.__name__ if module else "",
            description=description,
            short_description=short_description,
            params_model=self.get_params_model(executor),
            executor=executor,
        )

    def get_params_model(self, executor: TaskExecutor) -> type[BaseModel]:
        signature = inspect.signature(executor)
        for p in signature.parameters.values():
            annotation = resolve_type_alias(p.annotation)
            if is_subclass(annotation, TaskRun):
                params_model = annotation.model_fields["params"]
                a = params_model.annotation
                return a if is_subclass(a, BaseModel) else EmptyParams
        return EmptyParams


def get_name(o: Any) -> str:
    if hasattr(o, "__name__"):
        return str(o.__name__)
    elif hasattr(o, "__class__"):
        return str(o.__class__.__name__)
    else:
        return str(o)


def is_subclass(cls: Any, parent: type) -> bool:
    try:
        return issubclass(cls, parent)
    except TypeError:
        return False


def resolve_type_alias(annotation: Any) -> Any:
    """Resolve a type alias to the type it stands for.

    An application aliasing the task run to bind its dependencies, as in
    ``type AppTaskRun[P] = TaskRun[P, AppDeps]``, annotates its tasks with the
    alias. An alias is not a class, so it has to be resolved before the
    annotation can be inspected, otherwise the parameters model is lost.
    """
    if isinstance(annotation, TypeAliasType):
        return annotation.__value__
    origin = get_origin(annotation)
    if isinstance(origin, TypeAliasType):
        return origin.__value__[get_args(annotation)]
    return annotation


run_cpu_bound = run_in_subprocess
if (
    os.getenv("KUBERNETES_SERVICE_HOST") and run_on_k8s_job is not None
):  # pragma: no cover
    run_cpu_bound = run_on_k8s_job
