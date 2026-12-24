"""Unit tests for the BQ permission checker (mocked — no live GCP calls)."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

from google.api_core.exceptions import Forbidden, NotFound
from google.iam.v1 import iam_policy_pb2

from . import checker as _checker
from .checker import (
    _DATASET_WRITE_PERMS,
    _PROJECT_PERMS,
    _is_api_disabled,
    check_all,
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
# _is_api_disabled: SERVICE_DISABLED keyword only
# ---------------------------------------------------------------------------


def test_is_api_disabled_service_disabled_keyword():
    assert _is_api_disabled(Forbidden('403 ... [reason: "SERVICE_DISABLED"]'))


def test_is_api_disabled_domain_name_alone_does_not_match():
    # A 403 that mentions the domain but not SERVICE_DISABLED is a permission
    # error, not a disabled API — should NOT be classified as bq_api_disabled.
    assert not _is_api_disabled(
        Forbidden("403 Permission denied on cloudresourcemanager.googleapis.com")
    )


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
    """403 without SERVICE_DISABLED → all project perms treated as missing."""
    with patch(f"{_checker.__name__}.resourcemanager_v3.ProjectsClient") as Cls:
        Cls.return_value.test_iam_permissions.side_effect = Forbidden("denied")
        result = check_project_permissions(PROJECT)
    assert set(result.missing) == set(_PROJECT_PERMS)
    assert result.errors
    assert "bq_api_disabled" not in result.errors[0]


def test_project_resource_manager_api_disabled():
    """SERVICE_DISABLED → bq_api_disabled in errors; missing stays empty."""
    err_msg = '403 Cloud Resource Manager API ... [reason: "SERVICE_DISABLED"]'
    with patch(f"{_checker.__name__}.resourcemanager_v3.ProjectsClient") as Cls:
        Cls.return_value.test_iam_permissions.side_effect = Forbidden(err_msg)
        result = check_project_permissions(PROJECT)
    assert result.missing == []
    assert any("bq_api_disabled" in e for e in result.errors)


def test_project_rm_domain_403_not_classified_as_disabled():
    """A 403 mentioning the RM domain but not SERVICE_DISABLED is a perm error."""
    err_msg = "403 Permission denied on cloudresourcemanager.googleapis.com"
    with patch(f"{_checker.__name__}.resourcemanager_v3.ProjectsClient") as Cls:
        Cls.return_value.test_iam_permissions.side_effect = Forbidden(err_msg)
        result = check_project_permissions(PROJECT)
    assert set(result.missing) == set(_PROJECT_PERMS)
    assert not any("bq_api_disabled" in e for e in result.errors)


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


def test_dataset_get_dataset_forbidden_returns_bq_write_denied():
    with patch(f"{_checker.__name__}.bigquery.Client", _bq_client(get_dataset_exc=Forbidden("x"))):
        result = check_dataset_permissions(PROJECT, DATASET)
    assert result.missing == []
    assert any("bq_write_denied" in e for e in result.errors)


def test_dataset_ref_uses_correct_project():
    with (
        patch(f"{_checker.__name__}.bigquery.Client", _bq_client(granted=_DATASET_WRITE_PERMS)),
        patch(f"{_checker.__name__}.bigquery.DatasetReference") as Ref,
    ):
        check_dataset_permissions(PROJECT, DATASET)
    Ref.assert_called_once_with(PROJECT, DATASET)


# ---------------------------------------------------------------------------
# check_all routing
# ---------------------------------------------------------------------------


def test_check_all_project_only_skips_dataset():
    with (
        patch(f"{_checker.__name__}.resourcemanager_v3.ProjectsClient") as RM,
        patch(f"{_checker.__name__}.bigquery.Client") as BQ,
    ):
        RM.return_value.test_iam_permissions.return_value = _rm_resp(list(_PROJECT_PERMS))
        results = check_all(PROJECT, dataset_id=None)
    assert len(results) == 1
    BQ.assert_not_called()


def test_check_all_with_dataset_calls_both():
    with (
        patch(f"{_checker.__name__}.resourcemanager_v3.ProjectsClient") as RM,
        patch(f"{_checker.__name__}.bigquery.Client", _bq_client(granted=_DATASET_WRITE_PERMS)),
    ):
        RM.return_value.test_iam_permissions.return_value = _rm_resp(list(_PROJECT_PERMS))
        results = check_all(PROJECT, dataset_id=DATASET)
    assert len(results) == 2


def test_check_all_empty_string_dataset_runs_dataset_check():
    """dataset_id='' is a caller bug — it should be caught, not silently skipped."""
    with (
        patch(f"{_checker.__name__}.resourcemanager_v3.ProjectsClient") as RM,
        patch(f"{_checker.__name__}.bigquery.Client", _bq_client(get_dataset_exc=NotFound("x"))),
    ):
        RM.return_value.test_iam_permissions.return_value = _rm_resp(list(_PROJECT_PERMS))
        results = check_all(PROJECT, dataset_id="")
    # Both checks ran; dataset result has bq_dataset_missing
    assert len(results) == 2
    assert any("bq_dataset_missing" in e for e in results[1].errors)
