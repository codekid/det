"""Which names a run may receive as a secret, and how their values stay hidden."""

from __future__ import annotations

import json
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

_MIN_LEN = 4


def is_setting(name: str) -> bool:
    return name in _SETTINGS or name.startswith(_SETTING_PREFIXES)


def hide_value(value: str) -> None:
    """Mask *value* wherever this process scrubs text: whole, by line, and by JSON field."""
    # Shorter than DET's usual minimum, because this is known to be a secret.
    register_secret_value(value, min_len=_MIN_LEN)
    register_secret_value(json.dumps(value)[1:-1], min_len=_MIN_LEN)
    _hide_lines(value)
    try:
        data = json.loads(value)
    except ValueError:
        return
    for text in _strings(data):
        _hide_lines(text)


def _hide_lines(text: str) -> None:
    for line in text.splitlines():  # logs are scrubbed one line at a time
        register_secret_value(line)
        register_secret_value(json.dumps(line)[1:-1])  # as it looks inside a JSON log line


def _strings(data: Any) -> Iterator[str]:
    if isinstance(data, str):
        yield data
    elif isinstance(data, dict | list):
        for item in data.values() if isinstance(data, dict) else data:
            yield from _strings(item)
