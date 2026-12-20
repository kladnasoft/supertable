# route: supertable.config.defaults
import copy
import logging
from dataclasses import dataclass

import colorlog

from supertable.config.settings import settings
from supertable.utils.diagnostic_redaction import redact_text


class _RedactingColoredFormatter(colorlog.ColoredFormatter):
    def format(self, record):
        safe = copy.copy(record)
        safe.msg = redact_text(record.getMessage())
        safe.args = ()
        if safe.exc_info:
            safe.exc_text = None
        return super().format(safe)

    def formatException(self, exc_info):
        return redact_text(super().formatException(exc_info))


# ---------- colored logging ----------
handler = colorlog.StreamHandler()
handler.setFormatter(_RedactingColoredFormatter(
    '%(log_color)s%(asctime)s - %(levelname)-8s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S',
    log_colors={'DEBUG': 'cyan','INFO': 'green','WARNING': 'yellow','ERROR': 'red','CRITICAL': 'red,bg_white'},
    style='%'
))
logging.basicConfig(level=logging.INFO, handlers=[handler])
logger = logging.getLogger(__name__)

# Quiet noisy third-party HTTP client loggers.  At DEBUG these emit one line
# per request (connection setup + every HEAD/GET/PUT), which drowns out
# SuperTable's own logs; the Azure SDK logs every request and response, with
# all their headers, already at INFO.  WARNING keeps genuine connection
# problems visible.
for _noisy_logger in ("urllib3", "botocore", "boto3", "s3transfer", "boto", "azure"):
    logging.getLogger(_noisy_logger).setLevel(logging.WARNING)

_VALID_LOG_LEVELS = frozenset({"DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"})

@dataclass(slots=True)
class Default:
    MAX_MEMORY_CHUNK_SIZE: int = 16 * 1024 * 1024
    MAX_OVERLAPPING_FILES: int = 100
    MAX_TOMBSTONE_ROWS: int = 1_000_000
    DEFAULT_TIMEOUT_SEC: int = 60
    DEFAULT_LOCK_DURATION_SEC: int = 30
    LOG_LEVEL: str = "INFO"
    IS_SHOW_TIMING: bool = True
    STORAGE_TYPE: str = "LOCAL"

    def update_default(self, **kwargs):
        for k, v in kwargs.items():
            if hasattr(self, k):
                setattr(self, k, v)
                if k == "LOG_LEVEL":
                    self._update_log_level()

    def _update_log_level(self):
        logging.getLogger().setLevel(self.LOG_LEVEL)
        logger.debug(f"Log level changed to {self.LOG_LEVEL}")


def load_defaults_from_env(env_file: str | None = None, prefer_system: bool = True) -> Default:
    log_level = settings.SUPERTABLE_LOG_LEVEL
    if log_level not in _VALID_LOG_LEVELS:
        logger.warning(f"Invalid LOG_LEVEL={log_level!r}. Falling back to INFO.")
        log_level = "INFO"
    logging.getLogger().setLevel(log_level)

    return Default(
        MAX_MEMORY_CHUNK_SIZE=settings.MAX_MEMORY_CHUNK_SIZE,
        MAX_OVERLAPPING_FILES=settings.MAX_OVERLAPPING_FILES,
        MAX_TOMBSTONE_ROWS=settings.MAX_TOMBSTONE_ROWS,
        DEFAULT_TIMEOUT_SEC=settings.DEFAULT_TIMEOUT_SEC,
        DEFAULT_LOCK_DURATION_SEC=settings.DEFAULT_LOCK_DURATION_SEC,
        LOG_LEVEL=log_level,
        IS_SHOW_TIMING=settings.IS_SHOW_TIMING,
        STORAGE_TYPE=settings.STORAGE_TYPE,
    )

# module-level default (backward compatibility)
default = load_defaults_from_env(prefer_system=True)
