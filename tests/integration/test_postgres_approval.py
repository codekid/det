"""Live Postgres approval store. Skipped unless DET_APPROVAL_PG_DSN or DET_LOCK_PG_DSN is set."""

from __future__ import annotations

import os
from datetime import UTC, datetime

import pytest

from det.runtime.approval import (
    ApprovalError,
    claim_approval,
    consume_approval,
    create_approval,
    load_approval,
    prune_write_argv,
    release_approval,
)
from det.runtime.settings import DetSettings, use_settings

_DSN = (
    os.environ.get("DET_APPROVAL_PG_DSN") or os.environ.get("DET_LOCK_PG_DSN") or ""
).strip()

pytestmark = [
    pytest.mark.postgres,
    pytest.mark.skipif(not _DSN, reason="DET_APPROVAL_PG_DSN / DET_LOCK_PG_DSN not set"),
]

NOW = datetime(2026, 8, 18, 12, 0, tzinfo=UTC)


def test_postgres_create_claim_consume_release(tmp_path, monkeypatch):
    monkeypatch.setenv("DET_APPROVAL_BACKEND", "postgres")
    monkeypatch.setenv("DET_APPROVAL_PG_DSN", _DSN)
    monkeypatch.setenv("DET_APPROVAL_PG_SCHEMA", "det_approval_test")
    monkeypatch.setenv("DET_APPROVAL_PG_TABLE", "approvals_ut")
    settings = DetSettings.from_env(project_root=tmp_path)
    argv = prune_write_argv("example_api.events", "2026-08-01")
    with use_settings(settings):
        rec = create_approval(
            tmp_path, command="prune", argv=argv, approved_by="pg-tester", now=NOW
        )
        claimed = claim_approval(
            tmp_path, "prune", argv, rec["id"], require=True, now=NOW
        )
        assert claimed is not None and claimed["status"] == "claimed"
        released = release_approval(tmp_path, rec["id"], released_by="ops", now=NOW)
        assert released["status"] == "unused"
        claimed2 = claim_approval(
            tmp_path, "prune", argv, rec["id"], require=True, now=NOW
        )
        assert claimed2 is not None
        consumed = consume_approval(tmp_path, rec["id"], now=NOW)
        assert consumed["status"] == "consumed"
    psycopg = pytest.importorskip("psycopg")
    with psycopg.connect(_DSN) as conn:
        conn.execute("DROP TABLE IF EXISTS det_approval_test.approvals_ut")


def _drop_role(conn, role: str) -> None:
    if conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (role,)).fetchone():
        conn.execute(f"DROP OWNED BY {role}")
        conn.execute(f"DROP ROLE {role}")


def _create_legacy_table(conn, schema: str, table: str) -> None:
    """Pre-source-column table with one legacy row."""
    conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
    conn.execute(f"DROP TABLE IF EXISTS {schema}.{table}")
    conn.execute(
        f"CREATE TABLE {schema}.{table} (id TEXT PRIMARY KEY, status TEXT NOT NULL,"
        " command TEXT NOT NULL, argv JSONB NOT NULL, plan_digest TEXT NOT NULL,"
        " approved_by TEXT NOT NULL, created_at TIMESTAMPTZ NOT NULL,"
        " expires_at TIMESTAMPTZ NOT NULL, claimed_at TIMESTAMPTZ, claimed_by TEXT,"
        " consumed_at TIMESTAMPTZ, heartbeat_at TIMESTAMPTZ,"
        " heartbeat_interval_sec INTEGER, runner_kind TEXT, runner_ref TEXT,"
        " released_at TIMESTAMPTZ, released_by TEXT, released_from_claim JSONB)"
    )
    conn.execute(
        f"INSERT INTO {schema}.{table} VALUES ('apr_legacy', 'unused', 'prune',"
        " '[]', 'sha256:x', 'old', now(), now() + interval '1 hour',"
        " NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)"
    )


def test_postgres_source_column_added_and_defaulted(tmp_path, monkeypatch):
    psycopg = pytest.importorskip("psycopg")
    schema, table = "det_approval_test", "approvals_src"
    try:
        with psycopg.connect(_DSN) as conn:
            conn.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
            conn.execute(f"DROP TABLE IF EXISTS {schema}.{table}")
            _create_legacy_table(conn, schema, table)
        monkeypatch.setenv("DET_APPROVAL_BACKEND", "postgres")
        monkeypatch.setenv("DET_APPROVAL_PG_DSN", _DSN)
        monkeypatch.setenv("DET_APPROVAL_PG_SCHEMA", schema)
        monkeypatch.setenv("DET_APPROVAL_PG_TABLE", table)
        settings = DetSettings.from_env(project_root=tmp_path)
        argv = prune_write_argv("example_api.events", "2026-08-01")
        with use_settings(settings):
            rec = create_approval(
                tmp_path, command="prune", argv=argv, approved_by="kade@scout", source="scout"
            )
            assert load_approval(tmp_path, rec["id"])["source"] == "scout"
            assert load_approval(tmp_path, "apr_legacy")["source"] == "cli"
    finally:
        with psycopg.connect(_DSN) as conn:
            conn.execute(f"DROP TABLE IF EXISTS {schema}.{table}")


def test_postgres_store_usable_by_dml_only_role(tmp_path, monkeypatch):
    psycopg = pytest.importorskip("psycopg")
    make_conninfo = pytest.importorskip("psycopg.conninfo").make_conninfo

    schema, table, role = "det_approval_test", "approvals_owned", "det_approval_app"
    monkeypatch.setenv("DET_APPROVAL_BACKEND", "postgres")
    monkeypatch.setenv("DET_APPROVAL_PG_SCHEMA", schema)
    monkeypatch.setenv("DET_APPROVAL_PG_TABLE", table)
    argv = prune_write_argv("example_api.events", "2026-08-01")
    try:
        with psycopg.connect(_DSN, autocommit=True) as conn:
            conn.execute(f"DROP TABLE IF EXISTS {schema}.{table}")
            _drop_role(conn, role)
            # No CREATE on the database or schema: only USAGE + table DML.
            conn.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'app'")
        monkeypatch.setenv("DET_APPROVAL_PG_DSN", _DSN)
        with use_settings(DetSettings.from_env(project_root=tmp_path)):
            create_approval(tmp_path, command="prune", argv=argv, approved_by="owner")
        with psycopg.connect(_DSN, autocommit=True) as conn:
            conn.execute(f"GRANT USAGE ON SCHEMA {schema} TO {role}")
            conn.execute(f"GRANT SELECT, INSERT, UPDATE ON {schema}.{table} TO {role}")
        monkeypatch.setenv("DET_APPROVAL_PG_DSN", make_conninfo(_DSN, user=role, password="app"))
        with use_settings(DetSettings.from_env(project_root=tmp_path)):
            rec = create_approval(tmp_path, command="prune", argv=argv, approved_by="app")
            claimed = claim_approval(tmp_path, "prune", argv, rec["id"], require=True)
            assert claimed is not None and claimed["source"] == "cli"
            assert consume_approval(tmp_path, rec["id"])["status"] == "consumed"
    finally:
        with psycopg.connect(_DSN, autocommit=True) as conn:
            conn.execute(f"DROP TABLE IF EXISTS {schema}.{table}")
            _drop_role(conn, role)


def test_postgres_legacy_table_non_owner_gets_upgrade_hint(tmp_path, monkeypatch):
    psycopg = pytest.importorskip("psycopg")
    make_conninfo = pytest.importorskip("psycopg.conninfo").make_conninfo

    schema, table, role = "det_approval_test", "approvals_legacy", "det_approval_app"
    monkeypatch.setenv("DET_APPROVAL_BACKEND", "postgres")
    monkeypatch.setenv("DET_APPROVAL_PG_SCHEMA", schema)
    monkeypatch.setenv("DET_APPROVAL_PG_TABLE", table)
    monkeypatch.setenv("DET_APPROVAL_PG_DSN", make_conninfo(_DSN, user=role, password="app"))
    argv = prune_write_argv("example_api.events", "2026-08-01")
    try:
        with psycopg.connect(_DSN, autocommit=True) as conn:
            _drop_role(conn, role)
            _create_legacy_table(conn, schema, table)
            conn.execute(f"CREATE INDEX {table}_status_idx ON {schema}.{table} (status)")
            conn.execute(f"CREATE ROLE {role} LOGIN PASSWORD 'app'")
            conn.execute(f"GRANT USAGE ON SCHEMA {schema} TO {role}")
            conn.execute(f"GRANT SELECT, INSERT, UPDATE ON {schema}.{table} TO {role}")
        with use_settings(DetSettings.from_env(project_root=tmp_path)):
            with pytest.raises(ApprovalError) as exc:
                create_approval(tmp_path, command="prune", argv=argv, approved_by="app")
        assert exc.value.code == "approval_store_upgrade_required"
        assert "ADD COLUMN IF NOT EXISTS source TEXT" in str(exc.value)
    finally:
        with psycopg.connect(_DSN, autocommit=True) as conn:
            conn.execute(f"DROP TABLE IF EXISTS {schema}.{table}")
            _drop_role(conn, role)
