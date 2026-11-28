from __future__ import annotations

import asyncio
from contextlib import asynccontextmanager
from typing import AsyncIterator, Iterable

import pytest

from examples import tasks
from fluid.scheduler import K8sConfig, TaskManager, TaskScheduler, TaskState
from fluid.scheduler.common import JobOutcome, JobStatus
from fluid.scheduler.db import TaskDbPlugin, TaskRunHistory
from fluid.scheduler.errors import TaskError
from fluid.scheduler.k8s_job import run_on_k8s_job
from fluid.scheduler.models import TaskRun
from tests.scheduler.tasks import redis_broker

pytestmark = pytest.mark.asyncio(loop_scope="module")

# a cpu bound task which runs detached, as it would inside a cluster
detached_cpu = tasks.cpu_bound._replace(
    name="detached_cpu",
    executor=run_on_k8s_job,
    k8s_config=K8sConfig(namespace="workers", detached=True),
)


class FakeCluster:
    """Stands in for kubernetes: the launcher creates a "job" which, when
    `run_jobs` is set, executes the task run the way the `exec` command does
    in a job pod, in a task manager of its own."""

    def __init__(self, *, run_jobs: bool = True, fail_launch: bool = False) -> None:
        self.run_jobs = run_jobs
        self.fail_launch = fail_launch
        self.outcomes: dict[tuple[str, str], JobOutcome] | None = {}
        self.launched: list[str] = []
        self._jobs: set[asyncio.Task] = set()

    async def launch(self, task_run: TaskRun) -> tuple[str, str]:
        if self.fail_launch:
            raise RuntimeError("cannot create job")
        job_name = f"job-{task_run.id[:7]}"
        self.launched.append(task_run.id)
        await task_run.task_manager.broker.set_task_params(
            task_run.id, task_run.params.model_dump_json(), ttl=60
        )
        if self.outcomes is not None:
            self.outcomes[("workers", job_name)] = JobOutcome(JobStatus.active)
        if self.run_jobs:
            job = asyncio.create_task(self._pod(task_run.id))
            self._jobs.add(job)
            job.add_done_callback(self._jobs.discard)
        return "workers", job_name

    async def job_outcomes(
        self, namespaces: Iterable[str]
    ) -> dict[tuple[str, str], JobOutcome]:
        if self.outcomes is None:
            raise RuntimeError("kubernetes api unavailable")
        return self.outcomes

    async def _pod(self, run_id: str) -> None:
        pod = TaskManager()
        pod.register_task(detached_cpu)
        try:
            await pod._execute_and_exit(
                "detached_cpu", run_id=run_id, params_from_broker=True
            )
        except Exception:
            pass


def detached_consumer(db_plugin: TaskDbPlugin, cluster: FakeCluster) -> TaskScheduler:
    tm = tasks.task_scheduler(
        plugins=[db_plugin],
        max_concurrent_tasks=1,
        schedule_tasks=False,
        stopping_grace_period=1,
        detached_poll_millis=50,
    )
    tm.register_task(detached_cpu)
    tm.detached_runs.launcher = cluster.launch
    tm.detached_runs.job_outcomes = cluster.job_outcomes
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
    await cluster._pod(task_run.id)
    async with running(detached_consumer(db_plugin, cluster)) as tm2:
        await wait_for_state(db_plugin, task_run.id, TaskState.success)
        assert await tm2.broker.get_detached_runs() == {}


async def test_detached_job_failed_without_result(db_plugin: TaskDbPlugin) -> None:
    """The pod died before storing a result, e.g. OOMKilled"""
    cluster = FakeCluster(run_jobs=False)
    async with running(detached_consumer(db_plugin, cluster)) as tm:
        task_run = await tm.queue("detached_cpu", sleep=0)
        await wait_for_state(db_plugin, task_run.id, TaskState.running)
        for key in cluster.outcomes or {}:
            cluster.outcomes[key] = JobOutcome(JobStatus.failed, "OOMKilled")  # type: ignore[index]
        await wait_for_state(db_plugin, task_run.id, TaskState.failure)
        assert await tm.broker.pop_task_params(task_run.id) is None


async def test_detached_job_lost(db_plugin: TaskDbPlugin) -> None:
    cluster = FakeCluster(run_jobs=False)
    async with running(detached_consumer(db_plugin, cluster)) as tm:
        task_run = await tm.queue("detached_cpu", sleep=0)
        await wait_for_state(db_plugin, task_run.id, TaskState.running)
        assert cluster.outcomes is not None
        cluster.outcomes.clear()
        await wait_for_state(db_plugin, task_run.id, TaskState.failure)


async def test_detached_jobs_unreadable(db_plugin: TaskDbPlugin) -> None:
    """When the jobs cannot be read the run is left alone, not failed"""
    cluster = FakeCluster(run_jobs=False)
    cluster.outcomes = None
    async with running(detached_consumer(db_plugin, cluster)) as tm:
        task_run = await tm.queue("detached_cpu", sleep=0)
        await wait_for_state(db_plugin, task_run.id, TaskState.running)
        await asyncio.sleep(0.3)
        assert (await db_plugin.get_run(task_run.id)).state == TaskState.running
        # the result alone is enough to record the end
        await cluster._pod(task_run.id)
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


async def test_detached_runs_attached_outside_cluster() -> None:
    """Declared detached, but not on a kubernetes job: it waits as usual"""
    task = tasks.cpu_bound._replace(k8s_config=K8sConfig(detached=True))
    assert task.detached
    assert not task.runs_detached
    assert detached_cpu.runs_detached
