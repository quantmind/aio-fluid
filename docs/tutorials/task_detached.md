# Detached Tasks

A [CPU bound task](tasks.md#cpu-bound-tasks) normally runs in a subprocess, or in a [Kubernetes Job](task_k8s.md), and the consumer worker which picked it up waits for it to finish.
A **detached** task runs on a container started for that run alone, and the consumer does not wait for it: the worker is free to consume the next task run as soon as the container is started.

Detached runs suit long jobs, minutes or hours, which should not hold a consumer worker and must survive a restart or a redeploy of the consumers.

## How it works

A task is declared detached by naming the backend which runs it:

```python
from fluid.scheduler import task, TaskRun

@task(cpu_bound=True, detached="k8s", timeout_seconds=3600)
async def train_model(ctx: TaskRun) -> None:
    ...
```

A run of the task goes through these steps:

1. A consumer picks the run from the queue, stores its params in the broker and asks the [DetachedBackend][fluid.scheduler.DetachedBackend] named by the task to start a job for it.
2. The run is stored in the broker together with the id of the job, and the consumer moves on.
3. The job executes the `exec` command of the task manager client with `--detached`, which runs the task to completion and stores its result in the broker.
4. Every consumer periodically checks the detached runs. The first to find a stored result records the end of the run, dispatching the usual events and applying the [retry policy](task_retry.md) on failure.
5. When a job dies before storing a result, for instance killed for running out of memory, the backend reports the job as failed or gone and the run fails.

Nothing about a detached run lives in the memory of the consumer which launched it.
The interval between two checks is set by `FLUID_DETACHED_POLL_MILLIS` (10 seconds by default), and a stored result waits for a consumer for `FLUID_DETACHED_RESULT_TTL` seconds (7 days by default), see [Settings](../reference/settings.md).

A detached task must be CPU bound, and [TaskConsumer.queue_and_wait][fluid.scheduler.TaskConsumer.queue_and_wait] refuses it, since the end of the run may be recorded by another process.

## Running locally

A consumer without the backend named by the task runs it attached, in a subprocess, as any CPU bound task, and logs a warning once.
The same code therefore runs on a laptop, where no backend is registered, and in production, where the backend starts a container.

## The Kubernetes backend

The `k8s` backend is registered automatically when the consumer runs inside a Kubernetes cluster with the `k8s` extra installed.
The job is built from the consumer deployment exactly as for an attached [Kubernetes Job](task_k8s.md), configured by [K8sConfig][fluid.scheduler.K8sConfig], and its id is `<namespace>/<job name>`.
Since the job outlives the consumer, set `K8sConfig.job_ttl` long enough for a consumer to read the job status after it ends.

## Writing a backend

Any platform able to start a container from the consumer image can run detached tasks.
A backend subclasses [DetachedBackend][fluid.scheduler.DetachedBackend], gives itself a `name` and implements two methods:

- [start][fluid.scheduler.DetachedBackend.start] starts the job and returns an id identifying it. It receives the command which executes the run, the command line of the consumer with `serve` replaced by `exec`, and the environment variables to add to the container. It must not wait for the job.
- [outcomes][fluid.scheduler.DetachedBackend.outcomes] returns the [JobOutcome][fluid.scheduler.JobOutcome] of the jobs it is given, by id. A job missing from the result is taken to no longer exist. An exception leaves the runs alone until the next check.

The backend never touches the broker: the params and the result are handled for it.
It is registered with [TaskConsumer.register_detached_backend][fluid.scheduler.TaskConsumer.register_detached_backend], on every consumer which may record the end of a run.

This example runs detached tasks on a platform with an HTTP API which starts a container from an image and reports its state:

```python
--8<-- "./examples/docs/task_detached.py"
```

The container must reach the same broker as the consumers, and the image entry point must be a [TaskManagerCLI][fluid.scheduler.cli.TaskManagerCLI], see [Setup for CPU bound tasks](task_app.md#setup-for-cpu-bound-tasks).
