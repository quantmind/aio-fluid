from __future__ import annotations

import logging
from typing import Any, MutableMapping

from typing_extensions import Annotated, Doc


class TaskLogger(logging.LoggerAdapter[logging.Logger]):
    """Logger of a single task run.

    It adds the id of the task run, as `task_run_id`, to the extras of every
    log record. Any other `extra` passed to a log call is kept alongside it.
    """

    def __init__(
        self,
        logger: Annotated[logging.Logger, Doc("The logger of the task")],
        run_id: Annotated[str, Doc("The id of the task run")],
    ) -> None:
        super().__init__(logger, {"task_run_id": run_id})

    def process(
        self, msg: Any, kwargs: MutableMapping[str, Any]
    ) -> tuple[Any, MutableMapping[str, Any]]:
        # LoggerAdapter discards the extra of the log call, and its merge_extra
        # option requires python 3.13
        kwargs["extra"] = {**(kwargs.get("extra") or {}), **(self.extra or {})}
        return msg, kwargs
