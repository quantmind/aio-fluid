from __future__ import annotations

import json
import time
from abc import ABC, abstractmethod
from functools import cached_property
from typing import TYPE_CHECKING, Any, Iterable
from uuid import uuid4

from pydantic import BaseModel, Field, ValidationError
from redis.asyncio import Redis
from redis.asyncio.lock import Lock
from typing_extensions import Annotated, Doc
from yarl import URL

from fluid import settings
from fluid.utils.redis import FluidRedis

from .errors import TaskDecodeError, TaskParamsError, UnknownTaskError
from .models import TP, Task, TaskInfo, TaskInfoUpdate, TaskPriority, TaskRun

if TYPE_CHECKING:  # pragma: no cover
    from .consumer import TaskManager


_brokers: dict[str, type[TaskBroker]] = {}


def broker_url_from_env() -> URL:
    return URL(settings.BROKER_URL)


class TaskManagerStatus(BaseModel):
    kind: str = Field(description="Type of task manager")
    status: dict = Field(description="Task manager workers status")


class TaskManagersStatus(BaseModel):
    workers: list[TaskManagerStatus] = Field(description="Task manager workers status")
    queues: dict[str, int] = Field(
        description="Task queue lengths by priority",
        default_factory=dict,
    )


class TaskRegistry(dict[str, Task[TP]]):
    """A registry of tasks"""

    def periodic(self) -> Iterable[Task]:
        """Iterate over periodic tasks"""
        for task in self.values():
            yield task


class TaskBroker(ABC):
    """Abstract base class for task brokers

    A TaskBroker is responsible for queuing tasks & storing task information"""

    def __init__(self, url: URL) -> None:
        self.url: Annotated[URL, Doc("Broker URL")] = url
        self.registry: Annotated[TaskRegistry, Doc("Task registry")] = TaskRegistry()

    @property
    @abstractmethod
    def task_queue_names(self) -> tuple[str, ...]:
        """Names of the task queues"""

    @abstractmethod
    async def queue_task(self, task_run: Annotated[TaskRun, Doc("Task run")]) -> None:
        """Queue a task run

        This method is called by the [TaskManager][fluid.scheduler.TaskManager] when
        a task run is ready to be executed.
        The broker is responsible for adding the task run to the appropriate
        queue based on its priority.
        """

    @abstractmethod
    async def get_task_run(self, task_manager: TaskManager) -> TaskRun | None:
        """Get a Task run from the task queue"""

    @abstractmethod
    async def queue_length(self) -> dict[str, int]:
        """Length of task queues"""

    @abstractmethod
    async def clear_queue(self, *priorities: TaskPriority) -> dict[str, int]:
        """Clear task queues, returns number of removed items per priority"""

    @abstractmethod
    async def set_manager_status(self, manager_id: str, data: dict, ttl: int) -> None:
        """Store the status of a running task manager"""

    @abstractmethod
    async def get_all_manager_statuses(self) -> TaskManagersStatus:
        """Get statuses of all running task managers"""

    @abstractmethod
    async def get_tasks_info(self, *task_names: str) -> list[TaskInfo]:
        """List of TaskInfo objects"""

    @abstractmethod
    async def update_task(self, task: Task, params: dict[str, Any]) -> TaskInfo:
        """Update a task dynamic parameters"""

    @abstractmethod
    async def add_task_run(self, task_run: TaskRun) -> None:
        """Add a task run to the broker"""

    @abstractmethod
    async def remove_task_run(self, task_run: TaskRun) -> None:
        """Remove a task run from the broker"""

    @abstractmethod
    async def current_task_runs(self, task_name: str) -> int:
        """The number of current task runs for a given task_name"""

    @abstractmethod
    async def set_task_aborted(self, run_id: str, reason: str) -> None:
        """Signal that a task run was aborted, storing the reason"""

    @abstractmethod
    async def get_task_aborted(self, run_id: str) -> str | None:
        """Return the abort reason for a task run, or None if not aborted"""

    @abstractmethod
    async def set_task_params(self, run_id: str, data: str, ttl: int) -> None:
        """Store the JSON params of a task run executed in another process

        They are read by
        [pop_task_params][fluid.scheduler.TaskBroker.pop_task_params] and
        expire after `ttl` seconds when never read.
        """

    @abstractmethod
    async def pop_task_params(self, run_id: str) -> str | None:
        """Return and remove the stored JSON params of a task run, if any"""

    @abstractmethod
    async def add_detached_run(self, run_id: str, data: str) -> None:
        """Store a detached task run, as JSON, until a consumer records its end"""

    @abstractmethod
    async def get_detached_runs(self) -> dict[str, str]:
        """Return the JSON of every detached task run, by run id"""

    @abstractmethod
    async def claim_detached_run(self, run_id: str) -> bool:
        """Remove a detached task run, returning True only to the one caller
        which removed it, so a single consumer records the end of a run"""

    @abstractmethod
    async def set_task_result(self, run_id: str, data: str, ttl: int) -> None:
        """Store the JSON result of a detached task run, written by the
        process which executed it. It expires after `ttl` seconds."""

    @abstractmethod
    async def get_task_result(self, run_id: str) -> str | None:
        """Return the stored JSON result of a detached task run, if any"""

    @abstractmethod
    async def remove_task_result(self, run_id: str) -> None:
        """Remove the stored result of a detached task run"""

    @abstractmethod
    async def close(self) -> None:
        """Close the broker on shutdown"""

    @abstractmethod
    def lock(self, name: str, timeout: float | None = None) -> Lock:
        """Create a lock"""

    def new_uuid(self) -> str:
        return uuid4().hex

    async def filter_tasks(
        self,
        scheduled: bool | None = None,
        enabled: bool | None = None,
    ) -> list[Task]:
        task_info = await self.get_tasks_info()
        task_map = {info.name: info for info in task_info}
        tasks = []
        for task in self.registry.values():
            if scheduled is not None and bool(task.schedule) is not scheduled:
                continue
            if enabled is not None and task_map[task.name].enabled is not enabled:
                continue
            tasks.append(task)
        return tasks

    def task_from_registry(self, task: str | Task) -> Task:
        if isinstance(task, Task):
            self.register_task(task)
            return task
        else:
            if task_ := self.registry.get(task):
                return task_
            raise UnknownTaskError(task)

    def register_task(self, task: Task) -> None:
        self.registry[task.name] = task

    async def enable_task(self, task: str | Task, enable: bool = True) -> TaskInfo:
        """Enable or disable a registered task"""
        task_ = self.task_from_registry(task)
        return await self.update_task(task_, dict(enabled=enable))

    @classmethod
    def from_url(cls, url: str = "") -> TaskBroker:
        p = URL(url or broker_url_from_env())
        if factory := _brokers.get(p.scheme):
            return factory(p)
        raise RuntimeError(f"Invalid broker {p}")

    @classmethod
    def register_broker(cls, name: str, factory: type[TaskBroker]) -> None:
        _brokers[name] = factory


class RedisTaskBroker(TaskBroker):
    """A simple task broker based on redis lists"""

    def __init__(
        self,
        url: URL,
        redis_cli: Redis[bytes] | None = None,
    ) -> None:
        super().__init__(url)
        self.redis_cli: Annotated[
            Redis[bytes],
            Doc("Redis client"),
        ] = (
            redis_cli
            or FluidRedis.create(
                str(self.url.with_query({})),
                name=self.name,
            ).redis_cli
        )

    @property
    def name(self) -> str:
        return self.url.query.get("name", "redis-task-broker")

    @cached_property
    def task_queue_names(self) -> tuple[str, ...]:
        priorities = self.url.query.get("queues")
        if priorities is None:
            return tuple(self.task_queue_name(p) for p in TaskPriority)
        elif priorities:
            return tuple(
                self.task_queue_name(TaskPriority[p]) for p in priorities.split(",")
            )
        else:
            return ()

    @property
    def prefix(self) -> str:
        """Prefix for the keys - use {...} for redis hash tags"""
        return "{%s}" % self.name

    def task_hash_name(self, name: str) -> str:
        """name of the key containing the task info"""
        return f"{self.prefix}-tasks-{name}"

    def task_runs_key(self, task_name: str) -> str:
        """Name of the sorted set tracking the in-flight runs of a task.

        The members are the run ids and the scores the times, in seconds since
        the epoch, after which the runs are considered orphaned, for instance
        by a task manager that died before the run completed.
        """
        return f"{self.prefix}-task-runs-{task_name}"

    def task_queue_name(self, priority: TaskPriority) -> str:
        return f"{self.prefix}-queue-{priority}"

    async def clear(self) -> int:
        pipe = self.redis_cli.pipeline()
        async for key in self.redis_cli.scan_iter(f"{self.prefix}-*"):
            pipe.delete(key)
        r = await pipe.execute()
        return len(r)

    async def get_tasks_info(self, *task_names: str) -> list[TaskInfo]:
        pipe = self.redis_cli.pipeline()
        names = task_names or self.registry
        requested_task_names = []
        for name in names:
            if name in self.registry:
                requested_task_names.append(name)
                pipe.hgetall(self.task_hash_name(name))
        tasks_info = await pipe.execute()
        return [
            self._decode_task(self.registry[name], task_info)
            for name, task_info in zip(requested_task_names, tasks_info, strict=False)
        ]

    async def update_task(self, task: Task, params: dict[str, Any]) -> TaskInfo:
        pipe = self.redis_cli.pipeline()
        info = json.loads(TaskInfoUpdate(**params).model_dump_json(exclude_unset=True))
        update = {name: json.dumps(value) for name, value in info.items()}
        key = self.task_hash_name(task.name)
        pipe.hset(key, mapping=update)
        pipe.hgetall(key)
        _, data = await pipe.execute()
        return self._decode_task(task, data)

    async def queue_length(self) -> dict[str, int]:
        if self.task_queue_names:
            pipe = self.redis_cli.pipeline()
            for name in self.task_queue_names:
                pipe.llen(name)
            result = await pipe.execute()
            return dict(zip(TaskPriority, result, strict=False))
        return {}

    async def clear_queue(self, *priorities: TaskPriority) -> dict[str, int]:
        targets = priorities or tuple(TaskPriority)
        pipe = self.redis_cli.pipeline()
        for p in targets:
            pipe.llen(self.task_queue_name(p))
        lengths = await pipe.execute()
        pipe = self.redis_cli.pipeline()
        for p in targets:
            pipe.delete(self.task_queue_name(p))
        await pipe.execute()
        return {str(p): n for p, n in zip(targets, lengths, strict=False)}

    def manager_status_key(self, manager_id: str) -> str:
        return f"{self.prefix}-manager-{manager_id}"

    async def set_manager_status(self, manager_id: str, data: dict, ttl: int) -> None:
        await self.redis_cli.set(
            self.manager_status_key(manager_id), json.dumps(data), ex=ttl
        )

    async def get_all_manager_statuses(self) -> TaskManagersStatus:
        queues = await self.queue_length()
        keys = [
            key async for key in self.redis_cli.scan_iter(self.manager_status_key("*"))
        ]
        if not keys:
            return TaskManagersStatus(workers=[], queues=queues)
        values = await self.redis_cli.mget(*keys)
        return TaskManagersStatus(
            workers=[
                TaskManagerStatus(**json.loads(v)) for v in values if v is not None
            ],
            queues=queues,
        )

    async def add_task_run(self, task_run: TaskRun) -> None:
        """Add a task run to the broker.

        The run is added to the sorted set of the in-flight runs of its task,
        with an expiry slightly greater than the task's `timeout_seconds`, so
        that runs orphaned by a crashed task manager stop being counted. The
        tolerance scales with the timeout (capped at 10s, floored at 1s) so
        short tasks are reclaimed faster. The set expires with its latest run,
        so nothing is left behind once a task stops running.
        """
        timeout_seconds = task_run.task.timeout_seconds
        ttl = timeout_seconds + min(10, max(1, int(0.5 * timeout_seconds)))
        key = self.task_runs_key(task_run.name)
        pipe = self.redis_cli.pipeline()
        pipe.zadd(key, {task_run.id: time.time() + ttl})
        pipe.expire(key, ttl)
        await pipe.execute()

    async def remove_task_run(self, task_run: TaskRun) -> None:
        """Remove a task run from the broker"""
        await self.redis_cli.zrem(self.task_runs_key(task_run.name), task_run.id)

    async def current_task_runs(self, task_name: str) -> int:
        """The number of in-flight runs of a task, dropping the expired ones"""
        key = self.task_runs_key(task_name)
        pipe = self.redis_cli.pipeline()
        pipe.zremrangebyscore(key, "-inf", time.time())
        pipe.zcard(key)
        _, count = await pipe.execute()
        return count

    def task_aborted_key(self, run_id: str) -> str:
        return f"{self.prefix}-aborted-{run_id}"

    async def set_task_aborted(self, run_id: str, reason: str) -> None:
        await self.redis_cli.set(self.task_aborted_key(run_id), reason, ex=60)

    async def get_task_aborted(self, run_id: str) -> str | None:
        value = await self.redis_cli.get(self.task_aborted_key(run_id))
        return value.decode() if value else None

    def task_params_key(self, run_id: str) -> str:
        return f"{self.prefix}-params-{run_id}"

    async def set_task_params(self, run_id: str, data: str, ttl: int) -> None:
        await self.redis_cli.set(self.task_params_key(run_id), data, ex=ttl)

    async def pop_task_params(self, run_id: str) -> str | None:
        value = await self.redis_cli.getdel(self.task_params_key(run_id))
        return value.decode() if value else None

    @property
    def detached_runs_key(self) -> str:
        """Name of the hash of the detached task runs, by run id"""
        return f"{self.prefix}-detached-runs"

    async def add_detached_run(self, run_id: str, data: str) -> None:
        await self.redis_cli.hset(self.detached_runs_key, run_id, data)

    async def get_detached_runs(self) -> dict[str, str]:
        data = await self.redis_cli.hgetall(self.detached_runs_key)
        return {key.decode(): value.decode() for key, value in data.items()}

    async def claim_detached_run(self, run_id: str) -> bool:
        return await self.redis_cli.hdel(self.detached_runs_key, run_id) == 1

    def task_result_key(self, run_id: str) -> str:
        return f"{self.prefix}-result-{run_id}"

    async def set_task_result(self, run_id: str, data: str, ttl: int) -> None:
        await self.redis_cli.set(self.task_result_key(run_id), data, ex=ttl)

    async def get_task_result(self, run_id: str) -> str | None:
        value = await self.redis_cli.get(self.task_result_key(run_id))
        return value.decode() if value else None

    async def remove_task_result(self, run_id: str) -> None:
        await self.redis_cli.delete(self.task_result_key(run_id))

    async def close(self) -> None:
        """Close the broker on shutdown"""
        await FluidRedis(redis_cli=self.redis_cli).close()

    async def get_task_run(self, task_manager: TaskManager) -> TaskRun | None:
        if self.task_queue_names:
            if redis_data := await self.redis_cli.brpop(
                self.task_queue_names,
                timeout=1,
            ):
                return self._decode_task_run(task_manager, redis_data[1])
        return None

    def _decode_task_run(
        self, task_manager: TaskManager, payload: str | bytes
    ) -> TaskRun:
        # json and pydantic validation errors are ValueErrors, a missing key a
        # KeyError and a value of the wrong shape a TypeError
        try:
            data = json.loads(payload)
            task = self.task_from_registry(data["task"])
            params_data = data["params"]
            try:
                params = task.params_model(**params_data)
            except ValidationError as exc:
                # create the params without validation so the task run can
                # be constructed and marked as failed by the consumer
                data.update(
                    task=task,
                    params=task.params_model.model_construct(**params_data),
                    task_manager=task_manager,
                )
                raise TaskParamsError(
                    TaskRun(**data),
                    f"invalid params for task '{task.name}': {exc}",
                ) from exc
            data.update(
                task=task,
                params=params,
                task_manager=task_manager,
            )
            return TaskRun(**data)
        except (ValueError, KeyError, TypeError) as exc:
            raise TaskDecodeError(payload, exc) from exc

    async def queue_task(self, task_run: TaskRun) -> None:
        await self.redis_cli.lpush(
            self.task_queue_name(task_run.priority),
            task_run.queue_dump_json(),
        )

    def lock(self, name: str, timeout: float | None = None) -> Lock:
        return self.redis_cli.lock(name, timeout=timeout)

    def _decode_task(self, task: Task, data: dict[bytes, Any]) -> TaskInfo:
        info = {name.decode(): json.loads(value) for name, value in data.items()}
        return task.info(**info)


TaskBroker.register_broker("redis", RedisTaskBroker)
TaskBroker.register_broker("rediss", RedisTaskBroker)
