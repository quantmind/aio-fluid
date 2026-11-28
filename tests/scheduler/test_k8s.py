"""Tests for fluid.scheduler.k8s_job — all K8s API calls are mocked."""

from __future__ import annotations

import asyncio
import json
from contextlib import asynccontextmanager
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import pytest
from kubernetes_asyncio import client
from pydantic import BaseModel, SecretStr

from fluid.scheduler.common import JobOutcome, JobStatus
from fluid.scheduler.errors import TaskAbortedError, TaskRunError
from fluid.scheduler.k8s_job import (
    JOB_SELECTOR,
    MANAGED_BY,
    MANAGED_BY_LABEL,
    RUN_ID_LABEL,
    K8sJobBackend,
    get_job_name,
    job_outcome,
    run_on_k8s_job,
)
from fluid.scheduler.models import K8sConfig, K8sResourceRequirements

pytestmark = pytest.mark.asyncio(loop_scope="function")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


class NoParams(BaseModel):
    pass


class SecretParams(BaseModel):
    token: SecretStr


def make_ctx(
    name: str = "heavy_calc",
    run_id: str = "abc1234xyz",
    k8s_config: K8sConfig | None = None,
    container_name: str = "main",
    command: list[str] | None = None,
    env: list | None = None,
    image: str = "myapp:latest",
    params: BaseModel | None = None,
    timeout_seconds: int = 60,
) -> MagicMock:
    ctx = MagicMock()
    ctx.name = name
    ctx.id = run_id
    ctx.params = params if params is not None else NoParams()
    ctx.task.timeout_seconds = timeout_seconds

    cfg = k8s_config or K8sConfig(
        namespace="workers",
        deployment="fluid-task",
        container=container_name,
        sleep=0,  # no sleep in tests
    )
    ctx.task.get_k8s_config.return_value = cfg
    ctx.task.k8s_config = None

    container = MagicMock()
    container.name = container_name
    container.command = (
        command if command is not None else ["python", "-m", "myapp", "serve"]
    )
    container.env = env if env is not None else []
    container.image = image

    deployment = MagicMock()
    deployment.spec.template.spec.containers = [container]

    ctx._container = container
    ctx._deployment = deployment
    ctx._cfg = cfg
    ctx.task_manager.broker.get_task_aborted = AsyncMock(return_value=None)
    ctx.task_manager.broker.set_task_params = AsyncMock()
    ctx.task_manager.broker.pop_task_params = AsyncMock(return_value=None)
    return ctx


def make_k8s_mocks(ctx: MagicMock, *, succeeded: int = 1, failed: int | None = None):
    """Return a context manager that patches all K8s API calls."""
    deployment = ctx._deployment

    job_status = MagicMock()
    job_status.status.succeeded = succeeded
    job_status.status.failed = failed

    mock_v1 = AsyncMock()
    mock_v1.read_namespaced_deployment.return_value = deployment

    mock_batch = AsyncMock()
    mock_batch.create_namespaced_job.return_value = MagicMock(status="created")
    mock_batch.read_namespaced_job_status.return_value = job_status

    @asynccontextmanager
    async def fake_api_client():
        yield MagicMock()

    patches = [
        patch("fluid.scheduler.k8s_job.config.load_incluster_config"),
        patch("fluid.scheduler.k8s_job.ApiClient", side_effect=fake_api_client),
        patch("fluid.scheduler.k8s_job.client.AppsV1Api", return_value=mock_v1),
        patch("fluid.scheduler.k8s_job.client.BatchV1Api", return_value=mock_batch),
    ]
    return patches, mock_v1, mock_batch


# ---------------------------------------------------------------------------
# get_job_name
# ---------------------------------------------------------------------------


async def test_get_job_name_format() -> None:
    ctx = MagicMock()
    ctx.name = "heavy_calculation"
    ctx.id = "abc1234xyz"
    name = get_job_name(ctx)
    # should be slugified and contain task name + short id
    assert name.startswith("task-heavy-calculation-")
    assert "abc1234" in name


async def test_get_job_name_max_length() -> None:
    ctx = MagicMock()
    ctx.name = "a-very-long-task-name-that-exceeds-normal-limits-for-kubernetes"
    ctx.id = "z" * 40
    assert len(get_job_name(ctx)) <= 63


async def test_get_job_name_no_trailing_dash() -> None:
    ctx = MagicMock()
    # "task-" plus 57 characters puts the dash before the id at position 63
    ctx.name = "a" * 57
    ctx.id = "abc1234xyz"
    name = get_job_name(ctx)
    assert name == "task-" + "a" * 57


# ---------------------------------------------------------------------------
# run_on_k8s_job — happy path
# ---------------------------------------------------------------------------


async def test_run_on_k8s_job_success() -> None:
    ctx = make_ctx()
    patches, mock_v1, mock_batch = make_k8s_mocks(ctx, succeeded=1)

    with patches[0], patches[1], patches[2], patches[3]:
        await run_on_k8s_job(ctx)

    cfg = ctx._cfg
    mock_v1.read_namespaced_deployment.assert_awaited_once_with(
        cfg.deployment, cfg.namespace
    )
    mock_batch.create_namespaced_job.assert_awaited_once()
    mock_batch.read_namespaced_job_status.assert_awaited()
    mock_batch.delete_namespaced_job.assert_not_awaited()


async def test_cancelled_run_deletes_job() -> None:
    ctx = make_ctx()
    patches, _, mock_batch = make_k8s_mocks(ctx, succeeded=0)

    with patches[0], patches[1], patches[2], patches[3]:
        run = asyncio.create_task(run_on_k8s_job(ctx))
        while not mock_batch.read_namespaced_job_status.await_count:
            await asyncio.sleep(0)
        run.cancel()
        with pytest.raises(asyncio.CancelledError):
            await run

    mock_batch.delete_namespaced_job.assert_awaited_once_with(
        name=get_job_name(ctx),
        namespace=ctx._cfg.namespace,
        propagation_policy="Background",
    )


async def test_job_args_contain_task_name_and_run_id() -> None:
    ctx = make_ctx(name="my_task", run_id="run-99")
    patches, _, mock_batch = make_k8s_mocks(ctx, succeeded=1)

    with patches[0], patches[1], patches[2], patches[3]:
        await run_on_k8s_job(ctx)

    call_kwargs = mock_batch.create_namespaced_job.call_args
    job = call_kwargs.args[1]  # second positional arg is the V1Job
    container = job.spec.template.spec.containers[0]
    assert "my_task" in container.args
    assert "run-99" in container.args
    assert "exec" in container.args


async def test_serve_suffix_stripped_from_command() -> None:
    ctx = make_ctx(command=["python", "-m", "myapp", "serve"])
    patches, _, mock_batch = make_k8s_mocks(ctx, succeeded=1)

    with patches[0], patches[1], patches[2], patches[3]:
        await run_on_k8s_job(ctx)

    call_kwargs = mock_batch.create_namespaced_job.call_args
    job = call_kwargs.args[1]
    container = job.spec.template.spec.containers[0]
    assert "serve" not in container.command


async def test_serve_options_stripped_from_command() -> None:
    """`serve` takes its own options, they must not leak into the job command"""
    ctx = make_ctx(command=["python", "-m", "myapp", "serve", "-p", "8080", "--reload"])
    patches, _, mock_batch = make_k8s_mocks(ctx, succeeded=1)

    with patches[0], patches[1], patches[2], patches[3]:
        await run_on_k8s_job(ctx)

    call_kwargs = mock_batch.create_namespaced_job.call_args
    job = call_kwargs.args[1]
    container = job.spec.template.spec.containers[0]
    assert container.command == ["python", "-m", "myapp"]


async def test_params_stored_in_broker_not_in_job_args() -> None:
    """The job spec is readable by anyone with access to the namespace, so
    params travel through the broker, secrets revealed for re-validation"""
    ctx = make_ctx(params=SecretParams(token=SecretStr("s3cret")))
    patches, _, mock_batch = make_k8s_mocks(ctx, succeeded=1)

    with patches[0], patches[1], patches[2], patches[3]:
        await run_on_k8s_job(ctx)

    job = mock_batch.create_namespaced_job.call_args.args[1]
    container = job.spec.template.spec.containers[0]
    assert "--params" not in container.args
    assert "--params-from-broker" in container.args
    assert not any("s3cret" in arg for arg in container.args)
    broker = ctx.task_manager.broker
    run_id, data = broker.set_task_params.call_args.args
    assert run_id == ctx.id
    assert json.loads(data) == {"token": "s3cret"}
    broker.pop_task_params.assert_awaited_once_with(ctx.id)


async def test_params_removed_when_job_fails() -> None:
    ctx = make_ctx()
    patches, _, _ = make_k8s_mocks(ctx, succeeded=0, failed=1)

    with patches[0], patches[1], patches[2], patches[3]:
        with pytest.raises(TaskRunError):
            await run_on_k8s_job(ctx)

    ctx.task_manager.broker.pop_task_params.assert_awaited_once_with(ctx.id)


async def test_command_without_serve_unchanged() -> None:
    ctx = make_ctx(command=["python", "-m", "myapp"])
    patches, _, mock_batch = make_k8s_mocks(ctx, succeeded=1)

    with patches[0], patches[1], patches[2], patches[3]:
        await run_on_k8s_job(ctx)

    call_kwargs = mock_batch.create_namespaced_job.call_args
    job = call_kwargs.args[1]
    container = job.spec.template.spec.containers[0]
    assert container.command == ["python", "-m", "myapp"]


async def test_job_deadline_is_the_task_timeout() -> None:
    """K8s bounds the Job with the same timeout the consumer applies to the run.

    Without it a Job outlives the consumer which stopped watching it, so a
    redeployed or crashed consumer leaves work running in the cluster forever.
    """
    ctx = make_ctx(timeout_seconds=300)
    patches, _, mock_batch = make_k8s_mocks(ctx, succeeded=1)

    with patches[0], patches[1], patches[2], patches[3]:
        await run_on_k8s_job(ctx)

    job = mock_batch.create_namespaced_job.call_args.args[1]
    assert job.spec.active_deadline_seconds == 300


async def test_cpu_env_added_to_job_env() -> None:
    ctx = make_ctx(env=[])
    patches, _, mock_batch = make_k8s_mocks(ctx, succeeded=1)

    with patches[0], patches[1], patches[2], patches[3]:
        await run_on_k8s_job(ctx)

    call_kwargs = mock_batch.create_namespaced_job.call_args
    job = call_kwargs.args[1]
    container = job.spec.template.spec.containers[0]
    env_names = [e.name for e in container.env]
    assert "TASK_MANAGER_SPAWN" in env_names


async def test_task_env_added_to_job_env() -> None:
    ctx = make_ctx(env=[])
    ctx.task.env = {"MY_TASK_VAR": "42"}
    patches, _, mock_batch = make_k8s_mocks(ctx, succeeded=1)

    with patches[0], patches[1], patches[2], patches[3]:
        await run_on_k8s_job(ctx)

    job = mock_batch.create_namespaced_job.call_args.args[1]
    container = job.spec.template.spec.containers[0]
    env = {e.name: e.value for e in container.env}
    assert env["MY_TASK_VAR"] == "42"
    assert env["TASK_MANAGER_SPAWN"] == "true"


async def test_probes_removed_from_job_container() -> None:
    ctx = make_ctx()
    patches, _, mock_batch = make_k8s_mocks(ctx, succeeded=1)

    with patches[0], patches[1], patches[2], patches[3]:
        await run_on_k8s_job(ctx)

    job = mock_batch.create_namespaced_job.call_args.args[1]
    container = job.spec.template.spec.containers[0]
    assert container.liveness_probe is None
    assert container.readiness_probe is None
    assert container.startup_probe is None


# ---------------------------------------------------------------------------
# run_on_k8s_job — error cases
# ---------------------------------------------------------------------------


async def test_container_not_found_raises() -> None:
    ctx = make_ctx(container_name="main")
    # Put a container with a different name in the deployment
    other_container = MagicMock()
    other_container.name = "sidecar"
    ctx._deployment.spec.template.spec.containers = [other_container]

    patches, _, _ = make_k8s_mocks(ctx, succeeded=1)

    with patches[0], patches[1], patches[2], patches[3]:
        with pytest.raises(TaskRunError, match="Container main not found"):
            await run_on_k8s_job(ctx)


async def test_job_failure_raises() -> None:
    ctx = make_ctx()
    patches, _, mock_batch = make_k8s_mocks(ctx, succeeded=0, failed=3)

    with patches[0], patches[1], patches[2], patches[3]:
        with pytest.raises(TaskRunError, match="K8s task failed"):
            await run_on_k8s_job(ctx)


async def test_job_succeeded_with_abort_flag_raises() -> None:
    """K8s job succeeded but abort flag is set — must raise TaskAbortedError."""
    ctx = make_ctx()
    ctx.task_manager.broker.get_task_aborted = AsyncMock(
        return_value="requested by user"
    )
    patches, _, _ = make_k8s_mocks(ctx, succeeded=1)

    with patches[0], patches[1], patches[2], patches[3]:
        with pytest.raises(TaskAbortedError, match="requested by user"):
            await run_on_k8s_job(ctx)


async def test_job_succeeded_without_abort_flag_completes() -> None:
    ctx = make_ctx()
    ctx.task_manager.broker.get_task_aborted = AsyncMock(return_value=None)
    patches, _, _ = make_k8s_mocks(ctx, succeeded=1)

    with patches[0], patches[1], patches[2], patches[3]:
        await run_on_k8s_job(ctx)


async def test_job_polls_until_succeeded() -> None:
    """Job status is pending on first poll, succeeded on second."""
    ctx = make_ctx()
    patches, _, mock_batch = make_k8s_mocks(ctx, succeeded=1)

    pending = MagicMock()
    pending.status.succeeded = 0
    pending.status.failed = None

    done = MagicMock()
    done.status.succeeded = 1
    done.status.failed = None

    mock_batch.read_namespaced_job_status.side_effect = [pending, done]

    with patches[0], patches[1], patches[2], patches[3]:
        await run_on_k8s_job(ctx)

    assert mock_batch.read_namespaced_job_status.await_count == 2


# ---------------------------------------------------------------------------
# K8sConfig
# ---------------------------------------------------------------------------


async def test_resources_applied_to_container() -> None:
    resources = K8sResourceRequirements(
        limits={"cpu": "2", "memory": "4Gi"},
        requests={"cpu": "1", "memory": "2Gi"},
    )
    cfg = K8sConfig(
        namespace="workers",
        deployment="fluid-task",
        container="main",
        sleep=0,
        resources=resources,
    )
    ctx = make_ctx(k8s_config=cfg)
    patches, _, mock_batch = make_k8s_mocks(ctx, succeeded=1)

    with patches[0], patches[1], patches[2], patches[3]:
        await run_on_k8s_job(ctx)

    call_kwargs = mock_batch.create_namespaced_job.call_args
    job = call_kwargs.args[1]
    container = job.spec.template.spec.containers[0]
    assert container.resources is not None


async def test_resources_not_set_leaves_container_resources_unchanged() -> None:
    ctx = make_ctx()  # no resources in K8sConfig
    original_resources = ctx._container.resources
    patches, _, mock_batch = make_k8s_mocks(ctx, succeeded=1)

    with patches[0], patches[1], patches[2], patches[3]:
        await run_on_k8s_job(ctx)

    call_kwargs = mock_batch.create_namespaced_job.call_args
    job = call_kwargs.args[1]
    container = job.spec.template.spec.containers[0]
    assert container.resources == original_resources


async def test_k8s_config_defaults() -> None:
    cfg = K8sConfig()
    assert cfg.namespace == "default"
    assert cfg.deployment == "fluid-task"
    assert cfg.container == "main"
    assert cfg.job_ttl == 300


async def test_k8s_config_from_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("FLUID_TASK_CONSUMER_K8S_NAMESPACE", "prod")
    monkeypatch.setenv("FLUID_TASK_CONSUMER_K8S_DEPLOYMENT", "my-consumer")
    monkeypatch.setenv("FLUID_TASK_CONSUMER_K8S_CONTAINER", "worker")
    monkeypatch.setenv("FLUID_TASK_CONSUMER_K8S_JOB_TTL", "600")

    cfg = K8sConfig()
    assert cfg.namespace == "prod"
    assert cfg.deployment == "my-consumer"
    assert cfg.container == "worker"
    assert cfg.job_ttl == 600


# ---------------------------------------------------------------------------
# Circular import guard
# ---------------------------------------------------------------------------


async def test_run_cpu_bound_is_run_on_k8s_job() -> None:
    """When kubernetes_asyncio is installed, run_cpu_bound must be run_on_k8s_job.

    A circular import between k8s_job and models causes run_on_k8s_job to be
    silently set to None (via the try/except ImportError in models.py), which
    means run_cpu_bound stays as run_in_subprocess even inside a k8s cluster.
    """
    pytest.importorskip("kubernetes_asyncio")
    from fluid.scheduler.k8s_job import run_on_k8s_job as k8s_run
    from fluid.scheduler.models import run_on_k8s_job

    assert k8s_run is run_on_k8s_job


# ---------------------------------------------------------------------------
# detached jobs
# ---------------------------------------------------------------------------


async def test_k8s_backend_launch() -> None:
    """The job is created and labelled, not waited for, and the params stay
    in the broker for the job pod to read"""
    ctx = make_ctx()
    ctx.task.env = {}
    patches, _, mock_batch = make_k8s_mocks(ctx)

    with patches[0], patches[1], patches[2], patches[3]:
        job_id = await K8sJobBackend().launch(ctx)

    job = mock_batch.create_namespaced_job.call_args.args[1]
    assert job_id == f"workers/{job.metadata.name}"
    assert job.metadata.labels == {MANAGED_BY_LABEL: MANAGED_BY, RUN_ID_LABEL: ctx.id}
    assert job.spec.template.spec.containers[0].args[-1] == "--detached"
    mock_batch.read_namespaced_job_status.assert_not_awaited()
    ctx.task_manager.broker.set_task_params.assert_awaited_once()
    ctx.task_manager.broker.pop_task_params.assert_not_awaited()


async def test_k8s_backend_launch_failure_removes_params() -> None:
    ctx = make_ctx()
    ctx.task.env = {}
    patches, _, mock_batch = make_k8s_mocks(ctx)
    mock_batch.create_namespaced_job.side_effect = client.ApiException(status=403)

    with patches[0], patches[1], patches[2], patches[3]:
        with pytest.raises(client.ApiException):
            await K8sJobBackend().launch(ctx)

    ctx.task_manager.broker.pop_task_params.assert_awaited_once()


async def test_k8s_backend_outcomes() -> None:
    """Jobs are listed once per namespace and only the ones asked for are
    returned"""
    ctx = make_ctx()
    patches, _, mock_batch = make_k8s_mocks(ctx)

    def job(name: str, **status: Any) -> client.V1Job:
        return client.V1Job(
            metadata=client.V1ObjectMeta(name=name),
            status=client.V1JobStatus(**status),
        )

    listed = {
        "workers": [job("a", succeeded=1), job("b"), job("other")],
        "batch": [job("c", failed=1)],
    }

    async def list_jobs(namespace: str, label_selector: str) -> client.V1JobList:
        assert label_selector == JOB_SELECTOR
        return client.V1JobList(items=listed[namespace])

    mock_batch.list_namespaced_job.side_effect = list_jobs
    with patches[0], patches[1], patches[2], patches[3]:
        outcomes = await K8sJobBackend().outcomes(
            ["workers/a", "workers/b", "batch/c", "workers/gone"]
        )

    assert outcomes == {
        "workers/a": JobOutcome(JobStatus.succeeded),
        "workers/b": JobOutcome(JobStatus.active),
        "batch/c": JobOutcome(JobStatus.failed),
    }
    assert mock_batch.list_namespaced_job.await_count == 2


async def test_job_outcome() -> None:
    def job(**status: Any) -> client.V1Job:
        return client.V1Job(status=client.V1JobStatus(**status))

    assert job_outcome(job()) == JobOutcome(JobStatus.active)
    assert job_outcome(job(succeeded=1)) == JobOutcome(JobStatus.succeeded)
    failed = job(
        failed=1,
        conditions=[
            client.V1JobCondition(
                type="Failed",
                status="True",
                reason="DeadlineExceeded",
                message="too long",
            )
        ],
    )
    assert job_outcome(failed) == JobOutcome(
        JobStatus.failed, "DeadlineExceeded: too long"
    )
