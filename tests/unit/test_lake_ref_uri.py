from __future__ import annotations

from pathlib import Path

import pytest

from det.ingestion.iceberg_catalog_factory import lake_ref_uri
from det.runtime.lake import open_lake


@pytest.mark.parametrize(
    "name", ["plain", "DET Scout", "café", "a;b", "a%20b", "a#b", "a%23b", "a?b", "a%3Fb"]
)
def test_pyiceberg_writes_to_the_same_folder(tmp_path: Path, name: str) -> None:
    pyarrow_io = pytest.importorskip("pyiceberg.io.pyarrow")
    folder = (tmp_path / name / "lake").resolve()
    uri = lake_ref_uri(open_lake(str(folder), tmp_path))
    assert pyarrow_io.PyArrowFileIO.parse_location(uri)[2] == str(folder)
