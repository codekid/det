"""Whole numbers keep their value in DuckDB, however large (#205)."""

from __future__ import annotations

import shutil
from pathlib import Path

import pytest

duckdb = pytest.importorskip("duckdb")
dbt = pytest.importorskip("dbt.cli.main")

MACROS = Path(__file__).resolve().parents[2] / "dbt" / "macros"
BIG = 2**31  # one more than a 32-bit column holds


def test_large_whole_numbers_are_kept(tmp_path: Path) -> None:
    shutil.copytree(MACROS, tmp_path / "macros")
    (tmp_path / "models").mkdir()
    (tmp_path / "dbt_project.yml").write_text(
        "name: big_numbers\nversion: '1.0.0'\nconfig-version: 2\nprofile: big_numbers\n"
    )
    db = tmp_path / "big.duckdb"
    (tmp_path / "profiles.yml").write_text(
        f"big_numbers:\n  target: duckdb\n  outputs:\n    duckdb: {{type: duckdb, path: '{db}'}}\n"
    )
    (tmp_path / "models/big.sql").write_text(
        "{{ config(materialized='table') }}\n"
        "select {{ det_as_integer('id') }} as id,\n"
        "{{ det_json_path_integer('owner', '$.id') }} as owner_id\n"
        f"""from (select {BIG} as id, '{{"id": {BIG}}}'::json as owner)\n"""
    )
    where = ["--project-dir", str(tmp_path), "--profiles-dir", str(tmp_path)]
    assert dbt.dbtRunner().invoke(["run", *where]).success
    with duckdb.connect(str(db)) as con:
        assert con.execute("select * from big").fetchall() == [(BIG, BIG)]
