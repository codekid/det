"""BigQuery permission checker — spike for issue #141.

Decides the approach: ``testIamPermissions`` up front vs. parsing 403s.

Three permission buckets Scout needs:

  bq_create_denied  –  ``bigquery.datasets.create`` on the project
  bq_write_denied   –  ``bigquery.tables.create`` / ``bigquery.tables.updateData``
                        on the dataset (checked via dataset-level testIamPermissions)
  bq_jobs_denied    –  ``bigquery.jobs.create`` on the project

BigQuery's ``projects.testIamPermissions`` is exposed through the Cloud Resource
Manager; the BQ client's ``test_iam_permissions`` only covers tables.
"""

from __future__ import annotations

from dataclasses import dataclass, field

from google.api_core.exceptions import ClientError, Forbidden, PermissionDenied
from google.cloud import bigquery, resourcemanager_v3

# Permissions that map to the three Scout error codes.
_PROJECT_PERMS = {
    "bigquery.datasets.create": "bq_create_denied",
    "bigquery.jobs.create": "bq_jobs_denied",
}
_DATASET_WRITE_PERMS = [
    "bigquery.tables.create",
    "bigquery.tables.updateData",
]


@dataclass
class PermCheckResult:
    project: str
    dataset_id: str | None
    missing: list[str] = field(default_factory=list)
    errors: list[str] = field(default_factory=list)

    @property
    def ok(self) -> bool:
        return not self.missing and not self.errors


_SERVICE_DISABLED = "SERVICE_DISABLED"


def _is_api_disabled(exc: ClientError) -> bool:
    """True when the error is a googleapis.com SERVICE_DISABLED (403 body)."""
    msg = str(exc)
    return "SERVICE_DISABLED" in msg or "cloudresourcemanager.googleapis.com" in msg


def check_project_permissions(project: str) -> PermCheckResult:
    """Use Resource Manager ``testIamPermissions`` to probe project-level perms.

    Returns immediately — no mutation, no quota cost.

    Raises ``PermCheckResult.errors`` with code ``bq_api_disabled`` when the
    Cloud Resource Manager API is not enabled on the project. Enable it at:
    https://console.cloud.google.com/apis/library/cloudresourcemanager.googleapis.com
    """
    result = PermCheckResult(project=project, dataset_id=None)
    wanted = list(_PROJECT_PERMS)
    try:
        rm = resourcemanager_v3.ProjectsClient()
        resp = rm.test_iam_permissions(
            resource=f"projects/{project}",
            permissions=wanted,
        )
        granted = set(resp.permissions)
        result.missing = [p for p in wanted if p not in granted]
    except (Forbidden, PermissionDenied) as exc:
        if _is_api_disabled(exc):
            # Resource Manager API not enabled — can't probe; flag for the user.
            result.errors.append(
                "bq_api_disabled: Cloud Resource Manager API is not enabled on "
                f"project {project}. Enable it at "
                "https://console.cloud.google.com/apis/library/cloudresourcemanager.googleapis.com"
            )
        else:
            # Caller lacks permission to call testIamPermissions itself.
            result.missing = wanted
            result.errors.append(f"testIamPermissions denied: {exc}")
    except ClientError as exc:
        result.errors.append(f"unexpected error: {exc}")
    return result


def check_dataset_permissions(project: str, dataset_id: str) -> PermCheckResult:
    """Use BQ ``datasets.testIamPermissions`` to probe dataset write perms.

    Returns ``bq_dataset_missing`` in ``errors`` when the dataset does not yet
    exist. BQ's testIamPermissions returns an empty permission list (not 404)
    for a missing dataset, so we do an explicit existence check first.
    """
    from google.api_core.exceptions import NotFound  # noqa: PLC0415

    result = PermCheckResult(project=project, dataset_id=dataset_id)
    client = bigquery.Client(project=project)
    dataset_ref = bigquery.DatasetReference(project, dataset_id)
    try:
        client.get_dataset(dataset_ref)
    except NotFound:
        result.errors.append(f"bq_dataset_missing: dataset {project}.{dataset_id} does not exist")
        return result
    except (Forbidden, PermissionDenied) as exc:
        result.errors.append(f"get_dataset denied: {exc}")
        return result
    try:
        resp = client.test_iam_permissions(dataset_ref, _DATASET_WRITE_PERMS)
        granted = set(resp.get("permissions", []))
        result.missing = [p for p in _DATASET_WRITE_PERMS if p not in granted]
    except (Forbidden, PermissionDenied) as exc:
        result.missing = _DATASET_WRITE_PERMS
        result.errors.append(f"testIamPermissions denied: {exc}")
    except ClientError as exc:
        result.errors.append(f"unexpected error: {exc}")
    return result


def check_all(project: str, dataset_id: str | None = None) -> list[PermCheckResult]:
    results = [check_project_permissions(project)]
    if dataset_id:
        results.append(check_dataset_permissions(project, dataset_id))
    return results
