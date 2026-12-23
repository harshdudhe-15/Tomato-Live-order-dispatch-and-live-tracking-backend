from __future__ import annotations

import logging
import sys
from contextvars import ContextVar
from typing import Any

from pythonjsonlogger import json as jsonlogger

request_id_var: ContextVar[str | None] = ContextVar("request_id", default=None)
order_id_var: ContextVar[str | None] = ContextVar("order_id", default=None)
rider_id_var: ContextVar[str | None] = ContextVar("rider_id", default=None)
offer_id_var: ContextVar[str | None] = ContextVar("offer_id", default=None)
task_id_var: ContextVar[str | None] = ContextVar("task_id", default=None)

SENSITIVE_KEYS = {
    "password",
    "password_hash",
    "authorization",
    "token",
    "jwt",
    "secret",
    "api_key",
    "gemini_api_key",
    "x-signature",
    "signature",
}


class ContextRedactingFilter(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        if not hasattr(record, "request_id") or record.request_id is None:
            record.request_id = request_id_var.get()
        if not hasattr(record, "order_id") or record.order_id is None:
            record.order_id = order_id_var.get()
        if not hasattr(record, "rider_id") or record.rider_id is None:
            record.rider_id = rider_id_var.get()
        if not hasattr(record, "offer_id") or record.offer_id is None:
            record.offer_id = offer_id_var.get()
        if not hasattr(record, "task_id") or record.task_id is None:
            record.task_id = task_id_var.get()
        return True


class RedactingJsonFormatter(jsonlogger.JsonFormatter):
    def process_log_record(self, log_record: dict[str, Any]) -> dict[str, Any]:
        for key in list(log_record.keys()):
            if key.lower() in SENSITIVE_KEYS:
                log_record[key] = "[REDACTED]"
        return super().process_log_record(log_record)


def configure_logging(level: str = "INFO") -> None:
    root = logging.getLogger()
    root.setLevel(getattr(logging, level.upper(), logging.INFO))
    handler = logging.StreamHandler(sys.stdout)
    formatter = RedactingJsonFormatter(
        "%(asctime)s %(levelname)s %(name)s %(message)s %(request_id)s %(order_id)s %(rider_id)s %(offer_id)s %(task_id)s"
    )
    handler.setFormatter(formatter)
    handler.addFilter(ContextRedactingFilter())
    root.handlers.clear()
    root.addHandler(handler)

    # Quiet noisy third-party loggers
    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
    logging.getLogger("sqlalchemy.engine").setLevel(logging.WARNING)


def get_logger(name: str) -> logging.Logger:
    return logging.getLogger(name)
