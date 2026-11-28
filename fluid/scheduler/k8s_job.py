from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING, Any, Collection

from kubernetes_asyncio import client, config
from kubernetes_asyncio.client.api_client import ApiClient
from slugify import slugify

from .backends import DetachedBackend
from .common import JobOutcome, JobStatus, cpu_env
from .cpubound import exec_args, remove_params, store_params, strip_serve
from .errors import TaskAbortedError, TaskRunError

if TYPE_CHECKING:
    from .models import K8sConfig, TaskRun


MANAGED_BY_LABEL = "app.kubernetes.io/managed-by"
MANAGED_BY = "aio-fluid"
RUN_ID_LABEL = "aio-fluid/run-id"
JOB_SELECTOR = f"{MANAGED_BY_LABEL}={MANAGED_BY}"
"""Label selector matching every job created for a task run"""


def get_job_name(ctx: TaskRun) -> str:
    short_task_id = ctx.id[:7]
    job_name = slugify(f"task-{ctx.name}-{short_task_id}")[:63].rstrip("-")
    return job_name


async def run_on_k8s_job(ctx: TaskRun) -> None:
    """Run a task on a k8s job

    This is available when running inside a Kubernetes cluster.
    Only task consumer/scheduler with command line client can use this
    """
    job_name = get_job_name(ctx)
    # load k8s config from within the cluster
    config.load_incluster_config()
    k8s_config = ctx.task.get_k8s_config()
    async with ApiClient() as api:
        job = await k8s_job(ctx, api, k8s_config)
        batch = client.BatchV1Api(api)
        await store_params(ctx)
        try:
            response = await batch.create_namespaced_job(k8s_config.namespace, job)
            ctx.logger.info(f"Job created. status={response.status}")
            while True:
                job_status = await batch.read_namespaced_job_status(
                    name=job_name,
                    namespace=k8s_config.namespace,
                )
                if job_status.status.succeeded:
                    ctx.logger.info(f"status={job_status.status}")
                    broker = ctx.task_manager.broker
                    if reason := await broker.get_task_aborted(ctx.id):
                        raise TaskAbortedError(reason)
                    break
                if job_status.status.failed is not None:
                    raise TaskRunError(f"K8s task failed status {job_status.status}")
                await asyncio.sleep(k8s_config.sleep)
        except asyncio.CancelledError:
            try:
                await batch.delete_namespaced_job(
                    name=job_name,
                    namespace=k8s_config.namespace,
                    propagation_policy="Background",
                )
                ctx.logger.info("Job %s deleted, task run cancelled", job_name)
            except client.ApiException as exc:
                ctx.logger.warning("Job %s not deleted: %s", job_name, exc.reason)
            raise
        finally:
            await remove_params(ctx)


class K8sJobBackend(DetachedBackend):
    """Run detached task runs on kubernetes jobs.

    The job is built from the task consumer deployment, as for an attached
    cpu bound task, and its id is `<namespace>/<job name>`. It is registered
    under the name `k8s` by a consumer running inside a cluster.
    """

    name = "k8s"

    async def start(
        self, task_run: TaskRun, command: list[str], env: dict[str, str]
    ) -> str:
        # the command and the env come from the deployment the job is built
        # from, where the entry point of the consumer is known
        config.load_incluster_config()
        k8s_config = task_run.task.get_k8s_config()
        async with ApiClient() as api:
            job = await k8s_job(task_run, api, k8s_config, detached=True)
            await client.BatchV1Api(api).create_namespaced_job(
                k8s_config.namespace, job
            )
        return job_id(k8s_config.namespace, job.metadata.name)

    async def outcomes(self, job_ids: Collection[str]) -> dict[str, JobOutcome]:
        """The outcome of the jobs, listed once per namespace.

        A job missing from the result does not exist, for instance because it
        was removed once its `ttlSecondsAfterFinished` expired.
        """
        wanted = set(job_ids)
        namespaces = {job.partition("/")[0] for job in wanted}
        config.load_incluster_config()
        outcomes: dict[str, JobOutcome] = {}
        async with ApiClient() as api:
            batch = client.BatchV1Api(api)
            for namespace in namespaces:
                jobs = await batch.list_namespaced_job(
                    namespace, label_selector=JOB_SELECTOR
                )
                for job in jobs.items:
                    key = job_id(namespace, job.metadata.name)
                    if key in wanted:
                        outcomes[key] = job_outcome(job)
        return outcomes


def job_id(namespace: str, name: str) -> str:
    """Id of a kubernetes job of a detached task run"""
    return f"{namespace}/{name}"


def job_outcome(job: Any) -> JobOutcome:
    """The outcome of a k8s job, from its status"""
    status = job.status
    if status.succeeded:
        return JobOutcome(JobStatus.succeeded)
    if status.failed:
        reasons = [
            ": ".join(filter(None, (condition.reason, condition.message)))
            for condition in status.conditions or ()
            if condition.type == "Failed"
        ]
        return JobOutcome(JobStatus.failed, "; ".join(filter(None, reasons)))
    return JobOutcome(JobStatus.active)


async def k8s_job(
    ctx: TaskRun,
    api: ApiClient,
    k8s_config: K8sConfig,
    *,
    detached: bool = False,
) -> client.V1Job:
    """Build the k8s job of a task run from the task consumer deployment"""
    v1 = client.AppsV1Api(api)
    # get the targeted deployment from the targeted namespace
    tasks = await v1.read_namespaced_deployment(
        k8s_config.deployment,
        k8s_config.namespace,
    )
    pod_template = k8s_job_pod_template(
        ctx, tasks.spec.template, k8s_config, detached=detached
    )
    return client.V1Job(
        metadata=client.V1ObjectMeta(
            name=get_job_name(ctx),
            labels={MANAGED_BY_LABEL: MANAGED_BY, RUN_ID_LABEL: ctx.id},
        ),
        spec=client.V1JobSpec(
            ttl_seconds_after_finished=k8s_config.job_ttl,
            active_deadline_seconds=ctx.task.timeout_seconds,
            backoff_limit=0,
            template=pod_template,
        ),
    )


def k8s_job_pod_template(
    ctx: TaskRun,
    pod_template: client.V1PodTemplateSpec,
    k8s_config: K8sConfig,
    *,
    detached: bool = False,
) -> client.V1PodTemplateSpec:
    """Modify the pod template for the k8s job."""
    # pod spec for the job is based on the deployment's pod spec,
    # but with a different command and args
    pod_spec = pod_template.spec
    # get the targeted container from the pod spec
    container = next(
        (c for c in pod_spec.containers if c.name == k8s_config.container),
        None,
    )
    if container is None:
        raise TaskRunError(f"Container {k8s_config.container} not found")
    container.command = strip_serve(container.command or [])
    container.args = exec_args(ctx, detached=detached)
    # resources
    if resources := k8s_config.resources:
        container.resources = client.V1ResourceRequirements(**resources)
    # env vars for the task context
    env = list(container.env or [])
    for name, value in cpu_env().items():
        env.append(client.V1EnvVar(name=name, value=value))
    for name, value in ctx.task.env.items():
        env.append(client.V1EnvVar(name=name, value=value))
    container.env = env
    container.liveness_probe = None  # type: ignore[assignment]
    container.readiness_probe = None  # type: ignore[assignment]
    container.startup_probe = None  # type: ignore[assignment]
    pod_spec.containers = [container]
    pod_spec.restart_policy = "Never"
    return pod_template
