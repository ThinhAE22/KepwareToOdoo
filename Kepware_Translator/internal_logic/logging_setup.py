"""Logging wiring — structlog routed through Python's stdlib logging so a
single log call fans out to a console handler (all levels, colored) and a
rotating file handler (WARNING+ only, plain text).

Uvicorn and other library log records flow through the same handlers because
we attach them to the root logger.
"""

import logging
import logging.handlers
from pathlib import Path

import structlog

from internal_logic.config import AppConfig


def setup_logging(config: AppConfig, base_dir: Path) -> Path:
    """Configure structlog + stdlib logging for the middleware.

    Returns the resolved log file path so the caller can log it for ops visibility.
    """
    shared_processors = [
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.stdlib.add_log_level,
    ]

    structlog.configure(
        processors=shared_processors + [
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
    )

    console_formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared_processors,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            structlog.dev.ConsoleRenderer(),
        ],
    )
    file_formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared_processors,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            structlog.dev.ConsoleRenderer(colors=False),
        ],
    )

    console_handler = logging.StreamHandler()
    console_handler.setFormatter(console_formatter)

    log_path = (base_dir / config.log_file_path).resolve()
    log_path.parent.mkdir(parents=True, exist_ok=True)
    file_handler = logging.handlers.RotatingFileHandler(
        log_path,
        maxBytes=config.log_file_max_mb * 1024 * 1024,
        backupCount=config.log_file_backups,
        encoding="utf-8",
    )
    file_handler.setLevel(logging.WARNING)
    file_handler.setFormatter(file_formatter)

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(console_handler)
    root.addHandler(file_handler)
    root.setLevel(logging.DEBUG)

    return log_path
