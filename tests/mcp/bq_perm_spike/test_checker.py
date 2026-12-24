"""Unit tests for the BQ permission checker (mocked — no live GCP calls)."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

from google.api_core.exceptions import Forbidden, NotFound
from google.iam.v1 import iam_policy_pb2

from . import checker as _checker
from .checker import (
    _DATASET_WRITE_PERMS,
    _PROJECT_PERMS,
    check_dataset_permissions,
    check_project_permissions,
)

PROJECT = "test-project"
DATASET = "sbx_test"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _rm_resp(granted: list[str]):
    resp = iam_policy_pb2.TestIamPermissionsResponse()
    resp.permissions.extend(granted)
    return resp


def _bq_client(granted: list[str] | None = None, get_dataset_exc=None):
    cls = MagicMock()
    if get_dataset_exc:
        cls.return_value.get_dataset.side_effect = get_dataset_exc
    else:
        cls.return_value.get_dataset.return_value = MagicMock()
    if granted is not None:
        cls.return_value.test_iam_permissions.return_value = {"permissions": granted}
    return cls


# ---------------------------------------------------------------------------
# Project-level (Resource Manager testIamPermissions)
# ---------------------------------------------------------------------------


def test_project_all_granted():
    with patch(f"{_checker.__name__}.resourcemanager_v3.ProjectsClient") as Cls:
        Cls.return_value.test_iam_permissions.return_value = _rm_resp(list(_PROJECT_PERMS))
        result = check_project_permissions(PROJECT)
    assert result.ok and result.missing == []


def test_project_missing_jobs_create():
    granted = [p for p in _PROJECT_PERMS if p != "bigquery.jobs.create"]
    with patch(f"{_checker.__name__}.resourcemanager_v3.ProjectsClient") as Cls:
        Cls.return_value.test_iam_permissions.return_value = _rm_resp(granted)
        result = check_project_permissions(PROJECT)
    assert "bigquery.jobs.create" in result.missing
    assert "bigquery.datasets.create" not in result.missing


def test_project_missing_datasets_create():
    granted = [p for p in _PROJECT_PERMS if p != "bigquery.datasets.create"]
    with patch(f"{_checker.__name__}.resourcemanager_v3.ProjectsClient") as Cls:
        Cls.return_value.test_iam_permissions.return_value = _rm_resp(granted)
        result = check_project_permissions(PROJECT)
    assert "bigquery.datasets.create" in result.missing


def test_project_testiam_itself_forbidden():
    """Caller can't call testIamPermissions — all project perms treated as missing."""
    with patch(f"{_checker.__name__}.resourcemanager_v3.ProjectsClient") as Cls:
        Cls.return_value.test_iam_permissions.side_effect = Forbidden("denied")
        result = check_project_permissions(PROJECT)
    assert set(result.missing) == set(_PROJECT_PERMS)
    assert result.errors
    assert "bq_api_disabled" not in result.errors[0]


def test_project_resource_manager_api_disabled():
    """Resource Manager API disabled → bq_api_disabled in errors, missing stays empty."""
    err_msg = (
        "403 Cloud Resource Manager API has not been used ... "
        '[reason: "SERVICE_DISABLED" domain: "googleapis.com"]'
    )
    with patch(f"{_checker.__name__}.resourcemanager_v3.ProjectsClient") as Cls:
        Cls.return_value.test_iam_permissions.side_effect = Forbidden(err_msg)
        result = check_project_permissions(PROJECT)
    assert result.missing == []
    assert any("bq_api_disabled" in e for e in result.errors)


# ---------------------------------------------------------------------------
# Dataset-level (BQ client testIamPermissions)
# ---------------------------------------------------------------------------


def test_dataset_all_granted():
    with patch(f"{_checker.__name__}.bigquery.Client", _bq_client(granted=_DATASET_WRITE_PERMS)):
        result = check_dataset_permissions(PROJECT, DATASET)
    assert result.ok


def test_dataset_missing_tables_create():
    granted = [p for p in _DATASET_WRITE_PERMS if p != "bigquery.tables.create"]
    with patch(f"{_checker.__name__}.bigquery.Client", _bq_client(granted=granted)):
        result = check_dataset_permissions(PROJECT, DATASET)
    assert "bigquery.tables.create" in result.missing
    assert not result.errors


def test_dataset_testiam_forbidden():
    with patch(f"{_checker.__name__}.bigquery.Client") as Cls:
        Cls.return_value.get_dataset.return_value = MagicMock()
        Cls.return_value.test_iam_permissions.side_effect = Forbidden("denied")
        result = check_dataset_permissions(PROJECT, DATASET)
    assert set(result.missing) == set(_DATASET_WRITE_PERMS)
    assert result.errors


def test_dataset_missing_returns_bq_dataset_missing():
    with patch(f"{_checker.__name__}.bigquery.Client", _bq_client(get_dataset_exc=NotFound("x"))):
        result = check_dataset_permissions(PROJECT, DATASET)
    assert result.missing == []
    assert any("bq_dataset_missing" in e for e in result.errors)


def test_dataset_ref_uses_correct_project():
    with (
        patch(f"{_checker.__name__}.bigquery.Client", _bq_client(granted=_DATASET_WRITE_PERMS)),
        patch(f"{_checker.__name__}.bigquery.DatasetReference") as Ref,
    ):
        check_dataset_permissions(PROJECT, DATASET)
    Ref.assert_called_once_with(PROJECT, DATASET)
