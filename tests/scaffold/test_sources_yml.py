"""Merging one bronze table into ``sources.yml``, which all providers share."""

from __future__ import annotations

from pathlib import Path

import pytest
import yaml

from det.scaffold.dbt_yaml import _merge_sources_table

AFTER = "models:\n  - name: issues_v1\n"


def _merge(path: Path, provider: str, table: str, mark: str = "a", **options: bool) -> list[str]:
    actions: list = []
    _merge_sources_table(
        path,
        source_name=f"bronze_{provider}",
        provider=provider,
        table=table,
        required=[],
        columns_struct=f"{{{mark}: 'VARCHAR'}}",
        force=options.get("force", False),
        dry_run=options.get("dry_run", False),
        actions=actions,
    )
    return [f"{one.action}: {one.detail}" for one in actions]


def _tables(path: Path) -> dict[str, dict[str, str]]:
    doc = yaml.safe_load(path.read_text())
    return {s["name"]: {t["name"]: str(t) for t in s["tables"]} for s in doc["sources"]}


@pytest.fixture
def shared(tmp_path: Path) -> Path:
    path = tmp_path / "sources.yml"
    for provider in ("github", "gitlab", "jira"):
        _merge(path, provider, "issues_v1")
    path.write_text(path.read_text() + AFTER)
    return path


@pytest.mark.parametrize("provider", ["github", "gitlab", "jira"])
def test_force_replaces_only_the_providers_own_table(shared: Path, provider: str) -> None:
    before = _tables(shared)
    assert _merge(shared, provider, "issues_v1", "changed", force=True) == ["write: replace table"]
    after = _tables(shared)
    own = after.pop(f"bronze_{provider}")
    assert "changed" in own["issues_v1"] and f"/{provider}/issues_v1" in own["issues_v1"]
    del before[f"bronze_{provider}"]
    assert after == before
    assert shared.read_text().endswith(AFTER)


@pytest.mark.parametrize("provider", ["asana", "gitlab", "zendesk"])
def test_a_name_another_provider_has_is_added(tmp_path: Path, provider: str) -> None:
    path = tmp_path / "sources.yml"
    _merge(path, "github", "issues_v1")
    _merge(path, provider, "projects_v1")
    path.write_text(path.read_text() + AFTER)
    github = _tables(path)["bronze_github"]
    assert _merge(path, provider, "issues_v1") == ["write: add table"]
    after = _tables(path)
    assert after["bronze_github"] == github
    assert list(after[f"bronze_{provider}"]) == ["projects_v1", "issues_v1"]
    assert path.read_text().endswith(AFTER)
    assert _merge(path, provider, "issues_v1") == ["skip: table issues_v1 exists"]


def test_a_dry_run_says_the_same_and_writes_nothing(shared: Path) -> None:
    before = shared.read_bytes()
    said = _merge(shared, "gitlab", "issues_v1", force=True, dry_run=True)
    said += _merge(shared, "gitlab", "projects_v1", dry_run=True)
    assert said == ["would_patch: replace table", "would_patch: add table"]
    assert shared.read_bytes() == before


def test_template_code_and_comments_of_others_stay(shared: Path) -> None:
    code = "{% if target.name == 'x' %}\n{% endif %}\n"
    jira = "  - name: bronze_jira"
    shared.write_text(code + shared.read_text().replace(jira, f"  # ours\n{jira}"))
    _merge(shared, "github", "issues_v1", "changed", force=True)
    text = shared.read_text()
    assert text.startswith(code) and f"  # ours\n{jira}" in text


def test_a_table_named_like_a_source_is_not_that_source(tmp_path: Path) -> None:
    path = tmp_path / "sources.yml"
    _merge(path, "acme", "bronze_gitlab")
    assert _merge(path, "gitlab", "issues_v1") == ["write: add source bronze_gitlab"]
    acme = _tables(path)["bronze_acme"]
    assert _merge(path, "gitlab", "issues_v1") == ["skip: table issues_v1 exists"]
    assert _merge(path, "gitlab", "issues_v1", "changed", force=True) == ["write: replace table"]
    after = _tables(path)
    assert after["bronze_acme"] == acme and "changed" in after["bronze_gitlab"]["issues_v1"]
