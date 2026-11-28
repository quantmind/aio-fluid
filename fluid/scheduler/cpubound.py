"""Execution of cpu bound tasks in a separate process.

A cpu bound task does not run in the consumer process, it is executed by the
`exec` command of the task manager command line client. The command is derived
from the one which started the consumer, the same way a kubernetes job derives
its command from the task consumer deployment, so a task behaves the same
locally and in a cluster.
"""

from __future__ import annotations

import os
import sys
from typing import TYPE_CHECKING, Any, Sequence

from pydantic_core import to_json

from fluid.utils import kernel

from .common import cpu_env, params_dump
from .errors import TaskAbortedError, TaskRunError

if TYPE_CHECKING:  # pragma: no cover
    from .models import TaskRun


class RemoteLog:
    """Stream the output of the task process back to the consumer."""

    def __init__(self, out: Any) -> None:
        self.out = out
        self._decoder = kernel.Utf8Decoder()

    def __call__(self, data: bytes) -> None:
        self.out.write(self._decoder.decode(data))


SERVE_COMMAND = "serve"
PARAMS_TTL_TOLERANCE = 300
"""Seconds the stored params outlive the task timeout, covering the time a
process or a kubernetes job pod takes to start"""


def strip_serve(command: Sequence[str]) -> list[str]:
    """Strip the `serve` command from a task manager command line.

    What remains is the entry point itself, ready for the `exec` command to be
    appended to it. `serve` takes options of its own (`--host`, `--port`,
    `--reload`), and they belong to `serve` rather than to the entry point, so
    everything from `serve` onwards is dropped.
    """
    entry_point = list(command)
    if SERVE_COMMAND in entry_point:
        return entry_point[: entry_point.index(SERVE_COMMAND)]
    return entry_point


def exec_args(ctx: TaskRun, *, detached: bool = False) -> list[str]:
    """Build the `exec` arguments which run a single task run to completion.

    The params are not part of the arguments, which any user on the host (or
    anyone who can read the kubernetes job) can see. They are stored in the
    broker by [store_params][fluid.scheduler.cpubound.store_params] and read
    back by the process executing the task.

    A detached run adds `--detached`, so the process executing it stores its
    result in the broker for a consumer to record.
    """
    args = ["exec", ctx.name, "--log", "--run-id", ctx.id, "--params-from-broker"]
    if detached:
        args.append("--detached")
    return args


async def store_params(ctx: TaskRun) -> None:
    """Store the params of a task run for the process executing it.

    Params are serialised with secret values revealed because the process
    executing the task re-validates them.
    """
    await ctx.task_manager.broker.set_task_params(
        ctx.id,
        to_json(params_dump(ctx.params)).decode(),
        ttl=ctx.task.timeout_seconds + PARAMS_TTL_TOLERANCE,
    )


async def remove_params(ctx: TaskRun) -> None:
    """Remove the stored params of a task run the process did not read"""
    await ctx.task_manager.broker.pop_task_params(ctx.id)


def cpu_bound_command(ctx: TaskRun, *, detached: bool = False) -> list[str]:
    """Build the command which executes a cpu bound task.

    It is the command which started this process, with the `serve` command
    removed and the `exec` command appended, therefore the entry point must be
    a task manager command line client.
    """
    return [*strip_serve(sys.orig_argv), *exec_args(ctx, detached=detached)]


def cpu_bound_env(ctx: TaskRun) -> dict[str, str]:
    """Environment variables a cpu bound task is executed with, on top of the
    ones of the process or container executing it"""
    return {**cpu_env(), **ctx.task.env}


async def run_in_subprocess(ctx: TaskRun) -> None:
    """Execute a cpu bound task in a subprocess."""
    env = dict(os.environ)
    env.update(cpu_bound_env(ctx))
    executable, *args = cpu_bound_command(ctx)
    await store_params(ctx)
    try:
        result = await kernel.run(
            executable,
            *args,
            result_callback=RemoteLog(sys.stdout),
            error_callback=RemoteLog(sys.stderr),
            env=env,
            stream_output=True,
            stream_error=True,
        )
    finally:
        await remove_params(ctx)
    if reason := await ctx.task_manager.broker.get_task_aborted(ctx.id):
        raise TaskAbortedError(reason)
    if result:
        raise TaskRunError(result)
