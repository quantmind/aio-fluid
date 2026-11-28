from __future__ import annotations

import asyncio
import os
import sys
from contextlib import asynccontextmanager
from typing import AsyncIterator, Collection

import pytest

from examples import tasks
from fluid.scheduler import (
    DetachedBackend,
    JobOutcome,
    JobStatus,
    TaskManager,
    TaskScheduler,
    TaskState,
    task,
)
from fluid.scheduler.db import TaskDbPlugin, TaskRunHistory
from fluid.scheduler.errors import TaskDecoratorError, TaskError
from fluid.scheduler.models import TaskRun
from tests.scheduler.tasks import redis_broker

pytestmark = pytest.mark.asyncio(loop_scope="module")

# a cpu bound task which runs detached on the fake cluster
detached_cpu = tasks.cpu_bound._replace(name="detached_cpu", detached="fake")


class FakeCluster(DetachedBackend):
    """A backend whose "job", when `run_jobs` is set, executes the task run
    the way the `exec` command does in a container, in a task manager of its
    own and in this process."""

    name = "fake"

    def __init__(self, *, run_jobs: bool = True, fail_launch: bool = False) -> None:
        self.run_jobs = run_jobs
        self.fail_launch = fail_launch
        self.jobs: dict[str, JobOutcome] | None = {}
        self.commands: list[list[str]] = []
        self._jobs: set[asyncio.Task] = set()

    async def start(
        self, task_run: TaskRun, command: list[str], env: dict[str, str]
    ) -> str:
        if self.fail_launch:
            raise RuntimeError("cannot create job")
        job_id = f"job-{task_run.id[:7]}"
        self.commands.append(command)
        if self.jobs is not None:
            self.jobs[job_id] = JobOutcome(JobStatus.active)
        if self.run_jobs:
            job = asyncio.create_task(self._pod(task_run.name, task_run.id))
            self._jobs.add(job)
            job.add_done_callback(self._jobs.discard)
        return job_id

    async def outcomes(self, job_ids: Collection[str]) -> dict[str, JobOutcome]:
        if self.jobs is None:
            raise RuntimeError("cluster api unavailable")
        return {job: self.jobs[job] for job in job_ids if job in self.jobs}

    async def _pod(self, name: str, run_id: str) -> None:
        pod = TaskManager()
        pod.register_task(detached_cpu._replace(name=name))
        try:
            await pod._execute_and_exit(
                name, run_id=run_id, params_from_broker=True, detached=True
            )
        except Exception:
            pass


class LocalProcessBackend(DetachedBackend):
    """A backend starting the command it is given as a local process, the
    way a container platform would start it from the consumer image"""

    name = "local"

    def __init__(self) -> None:
        self.processes: dict[str, asyncio.subprocess.Process] = {}

    async def start(
        self, task_run: TaskRun, command: list[str], env: dict[str, str]
    ) -> str:
        process = await asyncio.create_subprocess_exec(
            *command, env={**os.environ, **env}
        )
        job_id = str(process.pid)
        self.processes[job_id] = process
        return job_id

    async def outcomes(self, job_ids: Collection[str]) -> dict[str, JobOutcome]:
        outcomes = {}
        for job_id in job_ids:
            if process := self.processes.get(job_id):
                match process.returncode:
                    case None:
                        outcomes[job_id] = JobOutcome(JobStatus.active)
                    case 0:
                        outcomes[job_id] = JobOutcome(JobStatus.succeeded)
                    case code:
                        outcomes[job_id] = JobOutcome(JobStatus.failed, f"exit {code}")
        return outcomes


def detached_consumer(
    db_plugin: TaskDbPlugin, *backends: DetachedBackend
) -> TaskScheduler:
    tm = tasks.task_scheduler(
        plugins=[db_plugin],
        max_concurrent_tasks=1,
        schedule_tasks=False,
        stopping_grace_period=1,
        detached_poll_millis=50,
    )
    tm.register_task(detached_cpu)
    for backend in backends:
        tm.register_detached_backend(backend)
    return tm


@asynccontextmanager
async def running(tm: TaskScheduler) -> AsyncIterator[TaskScheduler]:
    await tm.startup()
    try:
        yield tm
    finally:
        await tm.shutdown()


async def wait_for_state(
    db_plugin: TaskDbPlugin, run_id: str, *states: TaskState, timeout: float = 5
) -> TaskRunHistory:
    async with asyncio.timeout(timeout):
        while True:
            try:
                run = await db_plugin.get_run(run_id)
            except Exception:
                run = None
            if run is not None and run.state in states:
                return run
            await asyncio.sleep(0.05)


@pytest.fixture(autouse=True)
async def clear_broker() -> None:
    await redis_broker(tasks.task_scheduler()).clear()


async def test_detached_success(db_plugin: TaskDbPlugin) -> None:
    cluster = FakeCluster()
    async with running(detached_consumer(db_plugin, cluster)) as tm:
        task_run = await tm.queue("detached_cpu", sleep=0)
        run = await wait_for_state(db_plugin, task_run.id, TaskState.success)
        assert run.end is not None
        assert await tm.broker.get_detached_runs() == {}
        assert await tm.broker.get_task_result(task_run.id) is None
        assert await tm.broker.current_task_runs("detached_cpu") == 0
        info = await tm.broker.get_tasks_info("detached_cpu")
        assert info[0].last_run_state == TaskState.success


async def test_detached_failure_in_job(db_plugin: TaskDbPlugin) -> None:
    cluster = FakeCluster()
    async with running(detached_consumer(db_plugin, cluster)) as tm:
        task_run = await tm.queue("detached_cpu", sleep=0, error=True)
        await wait_for_state(db_plugin, task_run.id, TaskState.failure)
        assert await tm.broker.get_detached_runs() == {}


async def test_detached_aborted_in_job(db_plugin: TaskDbPlugin) -> None:
    cluster = FakeCluster()
    async with running(detached_consumer(db_plugin, cluster)) as tm:
        task_run = await tm.queue("detached_cpu", sleep=0, abort=True)
        await wait_for_state(db_plugin, task_run.id, TaskState.aborted)


async def test_detached_does_not_hold_a_worker(db_plugin: TaskDbPlugin) -> None:
    """With one worker, a second task runs while the detached job is active"""
    cluster = FakeCluster(run_jobs=False)
    async with running(detached_consumer(db_plugin, cluster)) as tm:
        detached = await tm.queue("detached_cpu", sleep=0)
        await wait_for_state(db_plugin, detached.id, TaskState.running)
        other = await tm.queue("dummy", sleep=0)
        await wait_for_state(db_plugin, other.id, TaskState.success)
        run = await db_plugin.get_run(detached.id)
        assert run.state == TaskState.running
        assert detached.id in await tm.broker.get_detached_runs()


async def test_detached_survives_consumer_restart(db_plugin: TaskDbPlugin) -> None:
    """The consumer which launched the job stops, the job keeps running and a
    new consumer records its end"""
    cluster = FakeCluster(run_jobs=False)
    async with running(detached_consumer(db_plugin, cluster)) as tm:
        task_run = await tm.queue("detached_cpu", sleep=0)
        await wait_for_state(db_plugin, task_run.id, TaskState.running)
    # no interrupted state, the run is still detached
    assert (await db_plugin.get_run(task_run.id)).state == TaskState.running
    assert task_run.id in await tm.broker.get_detached_runs()
    # the job finishes while no consumer is running
    await cluster._pod("detached_cpu", task_run.id)
    async with running(detached_consumer(db_plugin, cluster)) as tm2:
        await wait_for_state(db_plugin, task_run.id, TaskState.success)
        assert await tm2.broker.get_detached_runs() == {}


async def test_detached_job_failed_without_result(db_plugin: TaskDbPlugin) -> None:
    """The pod died before storing a result, e.g. OOMKilled"""
    cluster = FakeCluster(run_jobs=False)
    async with running(detached_consumer(db_plugin, cluster)) as tm:
        task_run = await tm.queue("detached_cpu", sleep=0)
        await wait_for_state(db_plugin, task_run.id, TaskState.running)
        assert cluster.jobs is not None
        for key in cluster.jobs:
            cluster.jobs[key] = JobOutcome(JobStatus.failed, "OOMKilled")
        await wait_for_state(db_plugin, task_run.id, TaskState.failure)
        assert await tm.broker.pop_task_params(task_run.id) is None


async def test_detached_job_lost(db_plugin: TaskDbPlugin) -> None:
    cluster = FakeCluster(run_jobs=False)
    async with running(detached_consumer(db_plugin, cluster)) as tm:
        task_run = await tm.queue("detached_cpu", sleep=0)
        await wait_for_state(db_plugin, task_run.id, TaskState.running)
        assert cluster.jobs is not None
        cluster.jobs.clear()
        await wait_for_state(db_plugin, task_run.id, TaskState.failure)


async def test_detached_jobs_unreadable(db_plugin: TaskDbPlugin) -> None:
    """When the jobs cannot be read the run is left alone, not failed"""
    cluster = FakeCluster(run_jobs=False)
    cluster.jobs = None
    async with running(detached_consumer(db_plugin, cluster)) as tm:
        task_run = await tm.queue("detached_cpu", sleep=0)
        await wait_for_state(db_plugin, task_run.id, TaskState.running)
        await asyncio.sleep(0.3)
        assert (await db_plugin.get_run(task_run.id)).state == TaskState.running
        # the result alone is enough to record the end
        await cluster._pod("detached_cpu", task_run.id)
        await wait_for_state(db_plugin, task_run.id, TaskState.success)


async def test_detached_launch_failure(db_plugin: TaskDbPlugin) -> None:
    cluster = FakeCluster(fail_launch=True)
    async with running(detached_consumer(db_plugin, cluster)) as tm:
        task_run = await tm.queue("detached_cpu", sleep=0)
        await wait_for_state(db_plugin, task_run.id, TaskState.failure)
        assert await tm.broker.get_detached_runs() == {}
        assert await tm.broker.current_task_runs("detached_cpu") == 0


async def test_queue_and_wait_refuses_detached(db_plugin: TaskDbPlugin) -> None:
    tm = detached_consumer(db_plugin, FakeCluster())
    with pytest.raises(TaskError, match="detached"):
        await tm.queue_and_wait("detached_cpu")
    assert sum((await tm.broker.queue_length()).values()) == 0


async def test_claim_detached_run_is_exclusive() -> None:
    broker = redis_broker(tasks.task_scheduler())
    await broker.add_detached_run("run1", "{}")
    claims = await asyncio.gather(
        broker.claim_detached_run("run1"), broker.claim_detached_run("run1")
    )
    assert sorted(claims) == [False, True]


async def test_detached_command(db_plugin: TaskDbPlugin) -> None:
    """The job is given the consumer command line with exec --detached"""
    cluster = FakeCluster()
    async with running(detached_consumer(db_plugin, cluster)) as tm:
        task_run = await tm.queue("detached_cpu", sleep=0)
        await wait_for_state(db_plugin, task_run.id, TaskState.success)
    (command,) = cluster.commands
    assert command == [
        sys.executable,
        "-m",
        "examples.simple_cli",
        "exec",
        "detached_cpu",
        "--log",
        "--run-id",
        task_run.id,
        "--params-from-broker",
        "--detached",
    ]


async def test_detached_on_local_process(db_plugin: TaskDbPlugin) -> None:
    """End to end: the backend runs the command it is given, the exec command
    stores the result and a consumer records it"""
    backend = LocalProcessBackend()
    tm = detached_consumer(db_plugin, backend)
    tm.register_task(tasks.cpu_bound._replace(detached="local"))
    async with running(tm):
        task_run = await tm.queue("cpu_bound", sleep=0)
        run = await wait_for_state(
            db_plugin, task_run.id, TaskState.success, timeout=20
        )
        assert run.end is not None
        assert await tm.broker.get_detached_runs() == {}
        assert await tm.broker.get_task_result(task_run.id) is None


async def test_detached_routes_by_backend(db_plugin: TaskDbPlugin) -> None:
    """Two backends in one consumer, each task runs on its own"""
    fake, other = FakeCluster(), FakeCluster()
    other.name = "other"
    tm = detached_consumer(db_plugin, fake, other)
    tm.register_task(detached_cpu._replace(name="other_cpu", detached="other"))
    async with running(tm):
        r1 = await tm.queue("detached_cpu", sleep=0)
        r2 = await tm.queue("other_cpu", sleep=0)
        await wait_for_state(db_plugin, r1.id, TaskState.success)
        await wait_for_state(db_plugin, r2.id, TaskState.success)
    assert [c[c.index("exec") + 1] for c in fake.commands] == ["detached_cpu"]
    assert [c[c.index("exec") + 1] for c in other.commands] == ["other_cpu"]


async def test_detached_without_backend_runs_attached(
    db_plugin: TaskDbPlugin,
) -> None:
    """A consumer without the backend runs the task in a subprocess, and the
    subprocess stores no result"""
    tm = detached_consumer(db_plugin)
    tm.register_task(tasks.cpu_bound._replace(detached="nowhere"))
    async with running(tm):
        task_run = await tm.queue("cpu_bound", sleep=0)
        await wait_for_state(db_plugin, task_run.id, TaskState.success, timeout=20)
        assert await tm.broker.get_detached_runs() == {}
        assert await tm.broker.get_task_result(task_run.id) is None


async def test_detached_unknown_backend_left_in_broker(
    db_plugin: TaskDbPlugin,
) -> None:
    """A consumer without the backend leaves the run to one which has it"""
    cluster = FakeCluster(run_jobs=False)
    async with running(detached_consumer(db_plugin, cluster)) as tm:
        task_run = await tm.queue("detached_cpu", sleep=0)
        await wait_for_state(db_plugin, task_run.id, TaskState.running)
    async with running(detached_consumer(db_plugin)) as tm2:
        await asyncio.sleep(0.3)
        assert task_run.id in await tm2.broker.get_detached_runs()
        assert (await db_plugin.get_run(task_run.id)).state == TaskState.running
        # a stored result is recorded without the backend
        await cluster._pod("detached_cpu", task_run.id)
        await wait_for_state(db_plugin, task_run.id, TaskState.success)


async def test_detached_requires_cpu_bound() -> None:
    with pytest.raises(TaskDecoratorError, match="cpu bound"):

        @task(detached="fake")
        async def not_cpu(ctx: TaskRun) -> None:
            pass


async def test_detached_backend_requires_name(db_plugin: TaskDbPlugin) -> None:
    backend = FakeCluster()
    backend.name = ""
    with pytest.raises(TaskError, match="name"):
        detached_consumer(db_plugin, backend)


async def test_detached_task_info() -> None:
    assert detached_cpu.info().detached == "fake"
    assert tasks.cpu_bound.info().detached == ""
