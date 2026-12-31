import json
import logging

import pytest
from pythonjsonlogger.json import JsonFormatter

from fluid.scheduler import TaskLogger, TaskRun, TaskScheduler, task

pytestmark = pytest.mark.asyncio(loop_scope="module")


@task
async def log_something(ctx: TaskRun) -> None:
    """A task which logs with and without extras"""
    ctx.logger.info("plain")
    ctx.logger.info("with extra", extra=dict(symbol="BTC"))
    ctx.logger.info("override", extra=dict(task_run_id="other"))


async def test_task_logger_run_id(caplog: pytest.LogCaptureFixture) -> None:
    task_manager = TaskScheduler()
    task_manager.register_task(log_something)
    task_run = task_manager.create_task_run(log_something, run_id="abc")
    assert isinstance(task_run.logger, TaskLogger)
    with caplog.at_level(logging.INFO, logger=log_something.logger.name):
        await log_something.executor(task_run)
    records = {
        r.getMessage(): r for r in caplog.records if r.name == log_something.logger.name
    }
    assert set(records) == {"plain", "with extra", "override"}
    assert {r.__dict__["task_run_id"] for r in records.values()} == {"abc"}
    assert records["with extra"].__dict__["symbol"] == "BTC"
    # the record points to the task, not to the adapter
    assert records["plain"].funcName == "log_something"


async def test_task_logger_json(caplog: pytest.LogCaptureFixture) -> None:
    logger = TaskLogger(log_something.logger, "abc")
    with caplog.at_level(logging.INFO, logger=logger.name):
        logger.info("hi", extra=dict(symbol="BTC"))
    data = json.loads(JsonFormatter().format(caplog.records[-1]))
    assert data["task_run_id"] == "abc"
    assert data["symbol"] == "BTC"
