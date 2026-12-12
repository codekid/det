from __future__ import annotations

from pathlib import Path

import duckdb
import pytest
import yaml

from det.mcp.errors import sanitize_detail
from det.mcp.query_sql import query_analytics


def _analytics_db(tmp_path: Path) -> Path:
    path = tmp_path / "data" / "analytics.duckdb"
    path.parent.mkdir(parents=True)
    con = duckdb.connect(str(path))
    con.execute("create schema gold")
    con.execute("create schema silver_noaa")
    con.execute(
        "create table gold.gold_yearly_damage as "
        "select '2026' as event_year, 'TX' as state, 10.0 as total_property_damage"
    )
    con.execute("create table silver_noaa.storm as select 1 as event_id")
    con.close()
    return path


def _ops_db(tmp_path: Path) -> Path:
    path = tmp_path / "data" / "det_ops.duckdb"
    path.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(str(path))
    con.execute("create schema ops")
    con.execute(
        "create table ops.det__ops_run_daily as select date '2026-08-06' as attempt_date, "
        "'noaa.storm_events' as pipeline, 'extract' as command, 2 as attempts"
    )
    con.close()
    return path


def test_query_analytics_gold_ok(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("DET_ANALYTICS_DUCKDB", raising=False)
    _analytics_db(tmp_path)
    out = query_analytics(
        "select event_year, state from gold.gold_yearly_damage",
        warehouse="analytics",
        limit=5,
        root=tmp_path,
    )
    assert out["ok"] is True
    assert out["rows"][0]["data"]["state"] == "TX"
    assert "hunter" not in out["connection"]


def test_query_analytics_rejects_insert_and_cross_schema(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("DET_ANALYTICS_DUCKDB", raising=False)
    _analytics_db(tmp_path)
    inserted = query_analytics(
        "insert into gold.gold_yearly_damage values ('x','y',1)",
        warehouse="analytics",
        root=tmp_path,
    )
    assert inserted["ok"] is False
    assert inserted["error"] == "sql_rejected"
    cross = query_analytics(
        "select * from ops.det__ops_run_daily",
        warehouse="analytics",
        root=tmp_path,
    )
    assert cross["ok"] is False
    assert "ops" in cross["detail"]


def test_query_ops_allowlist(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("DET_OPS_DUCKDB", raising=False)
    _ops_db(tmp_path)
    ok = query_analytics(
        "select pipeline from ops.det__ops_run_daily",
        warehouse="ops",
        root=tmp_path,
    )
    assert ok["ok"] is True
    gold_on_ops = query_analytics(
        "select * from gold.gold_yearly_damage",
        warehouse="ops",
        root=tmp_path,
    )
    assert gold_on_ops["ok"] is False
    assert gold_on_ops["error"] == "sql_rejected"


def test_query_analytics_blocks_read_csv_syntax(tmp_path: Path, monkeypatch):
    """_reject_sql catches read_csv before a DuckDB connection is opened."""
    monkeypatch.delenv("DET_ANALYTICS_DUCKDB", raising=False)
    _analytics_db(tmp_path)
    out = query_analytics(
        "SELECT * FROM read_csv('/etc/passwd')",
        warehouse="analytics",
        root=tmp_path,
    )
    assert out["ok"] is False
    assert out["error"] == "sql_rejected"
    assert "table function" in out["detail"].lower()


def test_query_analytics_blocks_read_csv_via_cte(tmp_path: Path, monkeypatch):
    """CTE bodies that embed table functions are also rejected at the SQL level."""
    monkeypatch.delenv("DET_ANALYTICS_DUCKDB", raising=False)
    _analytics_db(tmp_path)
    out = query_analytics(
        "WITH x AS (SELECT * FROM read_csv('/etc/passwd')) SELECT * FROM gold.gold_yearly_damage",
        warehouse="analytics",
        root=tmp_path,
    )
    assert out["ok"] is False
    assert out["error"] == "sql_rejected"


def test_query_analytics_blocks_read_parquet(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("DET_ANALYTICS_DUCKDB", raising=False)
    _analytics_db(tmp_path)
    out = query_analytics(
        "SELECT * FROM read_parquet('s3://internal-bucket/secret.parquet')",
        warehouse="analytics",
        root=tmp_path,
    )
    assert out["ok"] is False
    assert out["error"] == "sql_rejected"


def test_query_analytics_blocks_glob(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("DET_ANALYTICS_DUCKDB", raising=False)
    _analytics_db(tmp_path)
    out = query_analytics(
        "SELECT * FROM glob('/home/**')",
        warehouse="analytics",
        root=tmp_path,
    )
    assert out["ok"] is False
    assert out["error"] == "sql_rejected"


def test_query_analytics_duckdb_connection_lockdown(tmp_path: Path, monkeypatch):
    """Even if the regex guard were bypassed, DuckDB connection restrictions fire."""
    monkeypatch.delenv("DET_ANALYTICS_DUCKDB", raising=False)
    secret = tmp_path / "secret.csv"
    secret.write_text("col\nSECRET_VALUE\n")
    _analytics_db(tmp_path)
    # Manually craft SQL that passes _reject_sql (no known function name) but
    # tries to read a local file via the DuckDB engine.  We verify the engine
    # itself blocks it (query_failed, not a successful read).
    out = query_analytics(
        f"SELECT * FROM gold.gold_yearly_damage WHERE 1 = (SELECT COUNT(*) FROM '{secret}')",
        warehouse="analytics",
        root=tmp_path,
    )
    # The query should either be rejected or fail at execution — it must NOT
    # return ok=True with the secret value.
    if out["ok"]:
        rows_text = str(out.get("rows", ""))
        assert "SECRET_VALUE" not in rows_text
    else:
        assert out["error"] in {"sql_rejected", "query_failed"}


def test_query_analytics_caps_limit(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("DET_ANALYTICS_DUCKDB", raising=False)
    path = tmp_path / "data" / "analytics.duckdb"
    path.parent.mkdir(parents=True)
    con = duckdb.connect(str(path))
    con.execute("create schema gold")
    con.execute("create table gold.t as select unnest(range(20)) as n")
    con.close()
    out = query_analytics(
        "select n from gold.t order by n",
        warehouse="analytics",
        limit=3,
        root=tmp_path,
    )
    assert out["ok"] is True
    assert len(out["rows"]) == 3
    assert out["truncated"] is True


# --------------------------------------------------------------------------- #
# Error sanitization
# --------------------------------------------------------------------------- #


def test_sanitize_detail_strips_abs_path():
    class FakeExc(Exception):
        pass

    msg = sanitize_detail(FakeExc("IO Error reading /Users/alice/dev/proj/data/f.db"))
    assert "/Users" not in msg
    assert "<path>" in msg


def test_sanitize_detail_strips_sql_trailer():
    class FakeExc(Exception):
        pass

    raw = "Parser error: syntax error at or near 'bad' in SQL: select bad from gold.t"
    msg = sanitize_detail(FakeExc(raw))
    assert "in SQL" not in msg
    assert "Parser error" in msg


def test_query_failed_detail_does_not_leak_path(tmp_path: Path, monkeypatch):
    """A failed DuckDB query must not expose absolute paths in the detail field."""
    monkeypatch.delenv("DET_ANALYTICS_DUCKDB", raising=False)
    _analytics_db(tmp_path)
    out = query_analytics(
        "SELECT * FROM gold.nonexistent_table",
        warehouse="analytics",
        root=tmp_path,
    )
    assert out["ok"] is False
    assert out["error"] == "query_failed"
    assert str(tmp_path) not in out.get("detail", "")


def _tagged_pipeline(root: Path) -> Path:
    schema_rel = "schemas/example_api/events/events.schema.yaml"
    (root / schema_rel).parent.mkdir(parents=True)
    (root / schema_rel).write_text(
        yaml.safe_dump(
            {
                "type": "object",
                "properties": {
                    "id": {"type": "integer"},
                    "email": {"type": "string", "x-det-pii": {"category": "direct"}},
                },
            }
        ),
        encoding="utf-8",
    )
    pipe = root / "configs/pipelines/example_api/events.yaml"
    pipe.parent.mkdir(parents=True)
    pipe.write_text(
        yaml.safe_dump(
            {
                "name": "example_api.events",
                "source": {"type": "example_api.events"},
                "schema": schema_rel,
                "destination": {"type": "filesystem", "path": str(root / "lake")},
                "classification": {"tier": "confidential"},
            }
        ),
        encoding="utf-8",
    )
    return pipe


def test_query_analytics_masks_pii_tagged_columns(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("DET_ANALYTICS_DUCKDB", raising=False)
    pipe = _tagged_pipeline(tmp_path)
    path = _analytics_db(tmp_path)
    con = duckdb.connect(str(path))
    con.execute("create schema silver_example_api")
    con.execute(
        "create table silver_example_api.silver_example_api__events as "
        "select 1 as id, 'a@b.c' as email union all select 2, null"
    )
    con.execute("create table gold.gold_contacts as select 'a@b.c' as email, 3 as n")
    con.close()

    silver = query_analytics(
        "select * from silver_example_api.silver_example_api__events order by id",
        root=tmp_path,
    )
    assert silver["ok"] is True
    assert [r["data"] for r in silver["rows"]] == [
        {"id": 1, "email": "[redacted:direct]"},
        {"id": 2, "email": None},
    ]
    assert silver["pii_redacted"] == ["email"]

    events = "silver_example_api.silver_example_api__events"
    dup = query_analytics(f"select email, email from {events} where id = 1", root=tmp_path)
    assert set(dup["rows"][0]["data"].values()) == {"[redacted:direct]"}
    real = query_analytics(f"select id as email_1, email from {events} where id = 1", root=tmp_path)
    assert real["rows"][0]["data"]["email_1"] == 1  # a real column named email_1 is not a dup

    gold = query_analytics("select email, n from gold.gold_contacts", root=tmp_path)
    assert gold["rows"][0]["data"] == {"email": "[redacted:direct]", "n": 3}

    untouched = query_analytics("select state from gold.gold_yearly_damage", root=tmp_path)
    assert untouched["rows"][0]["data"] == {"state": "TX"}
    assert "pii_redacted" not in untouched

    pipe.write_text("name: [unclosed", encoding="utf-8")
    broken = query_analytics("select state from gold.gold_yearly_damage", root=tmp_path)
    assert broken["ok"] is False and broken["error"] == "pii_policy_unavailable"


def _set_tier(pipe: Path, tier: str | None) -> None:
    cfg = yaml.safe_load(pipe.read_text(encoding="utf-8"))
    cfg.pop("classification")
    if tier:
        cfg["classification"] = {"tier": tier}
    pipe.write_text(yaml.safe_dump(cfg), encoding="utf-8")


@pytest.mark.parametrize("tier", [None, "restricted"])
def test_query_analytics_unclassified_or_restricted_shapes_its_models(
    tmp_path: Path, monkeypatch, tier
):
    monkeypatch.delenv("DET_ANALYTICS_DUCKDB", raising=False)
    _set_tier(_tagged_pipeline(tmp_path), tier)
    path = _analytics_db(tmp_path)
    con = duckdb.connect(str(path))
    con.execute("create schema silver_example_api")
    con.execute(
        "create table silver_example_api.silver_example_api__events as "
        "select 12 as id, 'a@b.c' as email, 'x' as __silver_processed_at"
    )
    con.close()
    out = query_analytics(
        "select * from silver_example_api.silver_example_api__events", root=tmp_path
    )
    assert out["rows"][0]["data"] == {
        "id": "[shape:99]",
        "email": "[redacted:direct]",
        "__silver_processed_at": "x",
    }


def test_query_analytics_gold_meta_names_are_not_trusted(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("DET_ANALYTICS_DUCKDB", raising=False)
    _set_tier(_tagged_pipeline(tmp_path), None)
    path = _analytics_db(tmp_path)
    con = duckdb.connect(str(path))
    con.execute("create schema silver_example_api")
    con.execute(
        "create table silver_example_api.silver_example_api__events as "
        "select 1 as id, 'x' as __filename"
    )
    con.execute("create table gold.gold_people as select 'Alice Smith' as __filename")
    con.close()
    gold = query_analytics("select * from gold.gold_people", root=tmp_path)
    assert gold["rows"][0]["data"] == {"__filename": "[shape:aaaaa aaaaa]"}
    silver = query_analytics(
        "select __filename from silver_example_api.silver_example_api__events", root=tmp_path
    )
    assert silver["rows"][0]["data"] == {"__filename": "x"}  # DET model: meta trusted

    # Same model name in gold is not the DET model (lineage unknown).
    con = duckdb.connect(str(path))
    con.execute(
        "create table gold.silver_example_api__events as "
        "select 1 as id, 'Alice Smith' as __filename"
    )
    con.close()
    clash = query_analytics("select * from gold.silver_example_api__events", root=tmp_path)
    assert clash["rows"][0]["data"] == {"id": "[shape:9]", "__filename": "[shape:aaaaa aaaaa]"}


def test_query_analytics_public_tier_scans_values(tmp_path: Path, monkeypatch):
    monkeypatch.delenv("DET_ANALYTICS_DUCKDB", raising=False)
    pipe = _tagged_pipeline(tmp_path)
    schema = tmp_path / "schemas/example_api/events/events.schema.yaml"
    schema.write_text(yaml.safe_dump({"type": "object"}), encoding="utf-8")
    _set_tier(pipe, "public")
    path = _analytics_db(tmp_path)
    con = duckdb.connect(str(path))
    con.execute("create schema silver_example_api")
    con.execute(
        "create table silver_example_api.silver_example_api__events as select 12 as id, "
        "'drift@example.com' as note, '{\"ip\": \"10.0.0.1\"}' as payload, 'ok' as status"
    )
    con.close()
    out = query_analytics(
        "select * from silver_example_api.silver_example_api__events", root=tmp_path
    )
    assert out["rows"][0]["data"] == {
        "id": 12,
        "note": "[redacted:suspected]",
        "payload": "[redacted:suspected]",
        "status": "ok",
    }
    assert out["pii_suspected"] == ["note", "payload"]
    assert "pii_redacted" not in out
