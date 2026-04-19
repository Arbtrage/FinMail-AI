"""Structured logging helper for pipeline tasks."""

from __future__ import annotations

import logging
import sys
from typing import Any


def get_logger(name: str) -> logging.Logger:
    log = logging.getLogger(name)
    if not log.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(
            logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
        )
        log.addHandler(handler)
        log.setLevel(logging.INFO)
    return log


def log_task_result(logger: logging.Logger, task_id: str, payload: dict[str, Any]) -> None:
    logger.info("task=%s result=%s", task_id, payload)
