# Tutorials

Step-by-step guides for using Aio Fluid in your backend applications. See the [home page](../index.md) for installation instructions.

## Workers

[Workers](workers.md) are the foundational building block — async components with start/stop lifecycle management. Start here if you are new to the library.

## Task Queue

- [Tasks](tasks.md) — define tasks with the `@task` decorator, set priorities, scheduling, concurrency limits, and CPU-bound execution.
- [Task Managers](task_managers.md), when to use a TaskManager, a TaskConsumer or a TaskScheduler, and what each one does in a FastAPI app.
- [Task Queue App](task_app.md) — wire tasks into a full producer/consumer application with FastAPI and Redis.
- [Task Broker](task_broker.md) — implement a custom broker to replace the default Redis backend.
- [Task Dependencies](task_deps.md) — share a database manager, an HTTP client or any other resource across task runs.
- [Extending the FastAPI App](task_fastapi.md), add your own routes to the task manager app and inject the same dependencies into them.
- [Task Retries](task_retry.md) — automatically retry tasks on failure or when rate-limited by concurrency.
- [K8s Jobs](task_k8s.md) — dispatch CPU-bound tasks as Kubernetes Jobs instead of local subprocesses.
- [Detached Tasks](task_detached.md), run CPU-bound tasks on a container of their own without the consumer waiting for them, on Kubernetes or any platform with a backend.
- [Run a Command Line Tool](task_command.md), call `gzip`, `pg_dump` or any other program from a task without blocking the event loop.

## Database

[Async Database](db.md) — CRUD operations and migrations for Postgres using SQLAlchemy and asyncpg.

## Utilities

[Event Dispatchers](dispatchers.md) — decouple event sources from handlers for flexible async pipelines.
