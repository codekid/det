"""Which names a run may receive as a secret, and how their values stay hidden."""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from typing import Any

from det.logging import register_secret_value

# DET's own settings. Passed on as a "secret", one could point a run at the user's real data.
# A test keeps this in step with the source.
_SETTINGS = frozenset(
    """
    DET_ALLOW_FULL_VALIDATE
    DET_ANALYTICS_DUCKDB
    DET_APPROVED_BY
    DET_BQ_CONNECTION
    DET_BQ_DATASET
    DET_BQ_DATASET_PREFIX
    DET_BQ_LOCATION
    DET_BRONZE_SCHEMA
    DET_BRONZE_SOURCE
    DET_CATCHUP_BQ_RELATION
    DET_CATCHUP_MANIFEST_PATH
    DET_DAG_IDS
    DET_DATASET_LOCK_WAIT_SEC
    DET_DBT_TARGET
    DET_DISCOVER_EXAMPLES
    DET_GCP_PROJECT
    DET_HIVE_TIME_FORMAT
    DET_LOCK
    DET_LOG_FORMAT
    DET_LOG_LEVEL
    DET_OPS_DUCKDB
    DET_PIPELINE_OVERRIDES
    DET_POSTGRES_DSN
    DET_PROJECT_ROOT
    DET_REQUIRE_APPROVAL
    DET_RUN_RECEIPTS
    DET_SECRETS_BACKEND
    DET_SECRETS_FILE
    DET_SECRETS_TTL_SEC
""".split()
)
_SETTING_PREFIXES = (
    "DET_AIRFLOW_",
    "DET_APPROVAL_",
    "DET_CUBE_",
    "DET_DUCKDB_S3_",
    "DET_ICEBERG_",
    "DET_LAKE_",
    "DET_LOCK_",
    # Not DET's: these change how Python, dbt, or the program loader behaves.
    "PYTHON",
    "DBT_",
    "LD_",
    "DYLD_",
)

# Shorter than DET's usual minimum, for text known to be a secret.
_MIN_LEN = 4
_USUAL_MIN_LEN = 8
_SECRET_FIELD = re.compile(r"pass|pwd|secret|token|key|auth|cred|pin", re.IGNORECASE)


def is_setting(name: str) -> bool:
    return name in _SETTINGS or name.startswith(_SETTING_PREFIXES)


def hide_value(value: str) -> None:
    """Mask *value* wherever this process scrubs text: whole, by line, and by JSON field."""
    _hide(value, _MIN_LEN)
    try:
        data = json.loads(value)
    except ValueError:
        return
    for text, min_len in _strings(data, _MIN_LEN):
        _hide(text, min_len)


def _hide(text: str, min_len: int) -> None:
    for part in (text, *text.splitlines()):  # logs are scrubbed one line at a time
        register_secret_value(part, min_len=min_len)
        # As it looks inside a JSON log line.
        register_secret_value(json.dumps(part)[1:-1], min_len=min_len)


def _strings(data: Any, min_len: int) -> Iterator[tuple[str, int]]:
    """Each text in *data*, and how short it may be and still get masked.

    Fields such as ``{"scheme": "http"}`` keep DET's usual minimum: masking a common word
    would make the log unreadable.
    """
    if isinstance(data, str):
        yield data, min_len
    elif isinstance(data, list):
        for item in data:
            yield from _strings(item, min_len)
    elif isinstance(data, dict):
        for key, item in data.items():
            yield from _strings(item, _MIN_LEN if _SECRET_FIELD.search(key) else _USUAL_MIN_LEN)
