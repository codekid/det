"""Without the ``iceberg`` extra, det-mcp tools must not mistake unreadable bronze for none."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

from det.mcp.inspect import diff_partitions
from det.mcp.onboarding import onboarding_status

SRC = str(Path(__file__).resolve().parents[2] / "src")


@pytest.fixture
def iceberg_project(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    # Drop cached submodules too, or "from pyiceberg.x import" still works.
    for name in list(sys.modules):
        if name.split(".")[0] in ("pyiceberg", "pyarrow"):
            monkeypatch.delitem(sys.modules, name)
    for module in ("pyiceberg", "pyarrow"):
        monkeypatch.setitem(sys.modules, module, None)
    pipe = tmp_path / "configs" / "pipelines" / "acme" / "widgets.yaml"
    pipe.parent.mkdir(parents=True)
    pipe.write_text(
        "name: acme.widgets\n"
        "source: {type: acme.widgets}\n"
        "schema: schemas/acme/widgets/widgets.schema.yaml\n"
        "destination: {type: iceberg, path: .}\n"
        "wire_version: 1\n",
        encoding="utf-8",
    )
    schema = tmp_path / "schemas" / "acme" / "widgets" / "widgets.schema.yaml"
    schema.parent.mkdir(parents=True)
    schema.write_text("type: object\nproperties:\n  id: {type: integer}\n", encoding="utf-8")
    return tmp_path


def test_diff_partitions_requires_postgres_driver(
    iceberg_project: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pipe = iceberg_project / "configs" / "pipelines" / "acme" / "widgets.yaml"
    text = pipe.read_text(encoding="utf-8")
    pipe.write_text(
        text.replace("{type: iceberg, path: .}", "{type: postgres, connection_env: PG_DSN}"),
        encoding="utf-8",
    )
    monkeypatch.setitem(sys.modules, "psycopg", None)
    with pytest.raises(ImportError, match=r"det-elt\[postgres\]"):
        diff_partitions("acme.widgets", root=iceberg_project)


def test_diff_partitions_fails_with_install_hint(iceberg_project: Path) -> None:
    with pytest.raises(ImportError, match=r"det-elt\[iceberg\]"):
        diff_partitions("acme.widgets", root=iceberg_project)


def test_onboarding_status_reports_unknown_not_empty(iceberg_project: Path) -> None:
    status = onboarding_status("acme.widgets", root=iceberg_project)
    steps = {s["id"]: s for s in status["steps"]}
    for step in (steps["raw"], steps["bronze"]):
        assert step["status"] == "unknown"
        assert "det-elt[iceberg]" in step["detail"]
        assert "det load" not in step["next"] and "det extract" not in step["next"]
    assert "no bronze runs" not in status["checklist"]
    assert not status["complete"]


@pytest.mark.parametrize("module", ["biglake_register", "iceberg_register"])
def test_register_previews_read_version_hint(module: str, tmp_path: Path) -> None:
    meta = tmp_path / "lake" / "bronze" / "acme" / "widgets_v1" / "metadata"
    meta.mkdir(parents=True)
    (meta / "version-hint.text").write_text("00001-abc", encoding="utf-8")
    script = f"""
import sys
sys.modules["pyiceberg"] = sys.modules["pyarrow"] = None
from pathlib import Path
from det.runtime.{module} import _metadata_uri_for_table
from det.runtime.lake import open_lake
root = Path({str(tmp_path)!r})
lake = open_lake(str(root / "lake"), root, lake_mode="local")
print(_metadata_uri_for_table(lake / "bronze" / "acme" / "widgets_v1"))
"""
    out = subprocess.run(
        [sys.executable, "-c", script],
        env={**os.environ, "PYTHONPATH": SRC, "DET_LAKE_MODE": "local"},
        capture_output=True,
        text=True,
        timeout=60,
        check=True,
    )
    assert out.stdout.strip().endswith("/metadata/00001-abc.metadata.json")
