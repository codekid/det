from __future__ import annotations

from pathlib import Path

import pytest

from det.ingestion.iceberg_catalog_factory import lake_ref_uri
from det.runtime.lake import open_lake


@pytest.mark.parametrize("name", ["plain", "DET Scout", "café", "a%20b", "a;b"])
def test_pyiceberg_writes_to_the_same_folder(tmp_path: Path, name: str) -> None:
    pyarrow_io = pytest.importorskip("pyiceberg.io.pyarrow")
    folder = (tmp_path / name).resolve()
    uri = lake_ref_uri(open_lake(str(folder), tmp_path))
    assert pyarrow_io.PyArrowFileIO.parse_location(uri)[2] == str(folder)


@pytest.mark.parametrize("name", ["a#b", "a?b"])
def test_reserved_characters_do_not_cut_the_path_short(tmp_path: Path, name: str) -> None:
    pyarrow_io = pytest.importorskip("pyiceberg.io.pyarrow")
    uri = lake_ref_uri(open_lake(str(tmp_path / name / "lake"), tmp_path))
    assert pyarrow_io.PyArrowFileIO.parse_location(uri)[2].endswith("/lake")
