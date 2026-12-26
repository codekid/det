"""Capped read-only DuckDB SQL over analytics (gold/silver) or ops."""

from __future__ import annotations

import re
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

from det.mcp.context import project_root
from det.mcp.errors import sanitize_detail
from det.mcp.inspect import clamp_sample_limit
from det.mcp.pii import analytics_pii_columns, mask, query_pii_columns
from det.optional_deps import require_duckdb
from det.runtime.explain import sql_error
from det.runtime.lake import relpath as lake_relpath
from det.runtime.warehouse_paths import analytics_duckdb_path, ops_duckdb_path
from det.scaffold.pii_columns import column_category
from det.validation.pii import SUSPECTED

Warehouse = Literal["analytics", "ops"]

_FORBIDDEN = re.compile(
    r"\b("
    r"insert\s+into|update\s+\w+|delete\s+from|merge\s+into|"
    r"truncate\s+table|drop\s+|create\s+|alter\s+|"
    r"attach\s+|detach\s+|copy\s+|pragma\s+|load\s+|"
    r"install\s+|export\s+|import\s+|vacuum\b|checkpoint\b|"
    r"grant\s+|revoke\s+|execute\s+"
    r")",
    re.IGNORECASE,
)

# Table functions that can read arbitrary local files or make network requests.
# These are matched in the SQL body as a secondary guard; the primary guard is
# the DuckDB connection-level disabled_filesystems / enable_external_access.
_TABLE_FUNCTIONS = re.compile(
    r"\b("
    # File readers
    r"read_csv|read_csv_auto|read_parquet|read_text|read_json|read_json_auto|"
    r"read_ndjson|read_ndjson_auto|read_blob|"
    # Legacy aliases
    r"parquet_scan|csv_scan|"
    # Iceberg / Delta lake table functions
    r"iceberg_scan|iceberg_metadata|iceberg_snapshots|delta_scan|read_delta|"
    # Filesystem introspection
    r"glob|"
    # Cross-DB connectors
    r"postgres_scan|postgres_query|mysql_scan|sqlite_scan|sqlite_attach"
    r")\s*\(",
    re.IGNORECASE,
)
_HIDDEN_ERROR = "[hidden: may quote source data. Use list_runs]"
_FROM_JOIN = re.compile(
    r"\b(?:from|join)\s+(?:only\s+)?(?P<ident>\"[^\"]+\"|[A-Za-z_][\w]*)"
    r"(?:\s*\.\s*(?:\"[^\"]+\"|[A-Za-z_][\w]*))?",
    re.IGNORECASE,
)
_QUALIFIED = re.compile(
    r"(?:\"[^\"]+\"|[A-Za-z_][\w]*)\s*\.\s*(?:\"[^\"]+\"|[A-Za-z_][\w]*)"
)


def _root(root: Path | None = None) -> Path:
    return root.resolve() if root is not None else project_root()


def warehouse_path(warehouse: Warehouse, root: Path) -> Path:
    if warehouse == "ops":
        return ops_duckdb_path(root)
    return analytics_duckdb_path(root)


def _strip_ident(token: str) -> str:
    token = token.strip()
    if len(token) >= 2 and token[0] == '"' and token[-1] == '"':
        return token[1:-1].replace('""', '"')
    return token


def _schema_allowed(schema: str, warehouse: Warehouse) -> bool:
    if warehouse == "ops":
        return schema == "ops"
    return schema == "gold" or schema.startswith("silver_")


def _extract_tables(sql: str) -> set[str]:
    """``schema.table`` references, lowercased (DuckDB matches identifiers case-insensitively)."""
    out: set[str] = set()
    for m in _QUALIFIED.finditer(sql):
        schema, table = m.group(0).split(".", 1)
        out.add(f"{_strip_ident(schema)}.{_strip_ident(table)}".lower())
    return out


def _extract_schemas(sql: str) -> set[str]:
    schemas: set[str] = set()
    for match in _FROM_JOIN.finditer(sql):
        ident = match.group("ident")
        tail = sql[match.end() :]
        dotted = re.match(r"\s*\.\s*(?:\"[^\"]+\"|[A-Za-z_][\w]*)", tail)
        if dotted:
            schemas.add(_strip_ident(ident))
    for match in _QUALIFIED.finditer(sql):
        left = match.group(0).split(".", 1)[0]
        schemas.add(_strip_ident(left))
    return schemas


def _reject_sql(sql: str) -> str | None:
    stripped = sql.strip()
    if not stripped:
        return "empty SQL"
    if ";" in stripped.rstrip(";"):
        return "multiple statements are not allowed"
    body = stripped.rstrip(";").strip()
    head = re.split(r"\s+", body, maxsplit=1)[0].lower()
    if head not in {"select", "with"}:
        return "only SELECT / WITH statements are allowed"
    if _FORBIDDEN.search(body):
        return "statement contains a forbidden keyword"
    if _TABLE_FUNCTIONS.search(body):
        return (
            "table functions are not allowed "
            "(read_csv, read_parquet, glob, iceberg_scan, …); "
            "query schema.table relations instead"
        )
    return None


def _jsonable(value: Any) -> Any:
    if value is None or isinstance(value, (bool, int, float, str)):
        return value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, bytes):
        return value.hex()
    return str(value)


def _quoted(name: str, quote: str = '"') -> str:
    return quote + name.replace(quote, quote * 2) + quote


def _copy_ops_tables(con: Any, sql: str) -> None:
    """Replace the attached ops database with a copy of the tables *sql* names.

    The copy has no error messages, which can quote source data in tables that an older DET
    built. Masking the result instead would miss aliases and whole-row expressions.
    """
    rows = con.execute(
        "select database_name, table_name, list(column_name) from duckdb_columns() "
        "where schema_name = 'ops' and not internal group by all"
    ).fetchall()
    [(catalog,)] = con.execute(
        "select database_name from duckdb_databases() where not internal and path is not null"
    ).fetchall()
    con.execute("create schema memory.ops")
    for database, table, columns in rows:
        if database != catalog or table.lower() not in sql.lower():
            continue
        replace = ""
        if any(c.lower() == "error_message" for c in columns):
            hidden = f"case when error_message is not null then '{_HIDDEN_ERROR}' end"
            replace = f" replace ({hidden} as error_message)"
        source = f"{_quoted(catalog)}.ops.{_quoted(table)}"
        con.execute(f"create table memory.ops.{_quoted(table)} as select *{replace} from {source}")
    con.execute(f"detach {_quoted(catalog)}")


def query_analytics(
    sql: str,
    *,
    warehouse: Warehouse = "analytics",
    limit: int | None = None,
    root: Path | None = None,
) -> dict[str, Any]:
    """Run a capped read-only SELECT against analytics or ops DuckDB."""
    base = _root(root)
    capped = clamp_sample_limit(limit)
    db_path = warehouse_path(warehouse, base)
    note = (
        "Certified gold/ops metrics should use cube_load. "
        "This tool is a capped SELECT escape hatch for row detail."
    )
    out: dict[str, Any] = {
        "warehouse": warehouse,
        "limit": capped,
        "connection": lake_relpath(db_path, base),
        "note": note,
    }
    reason = _reject_sql(sql)
    if reason:
        return {**out, "ok": False, "error": "sql_rejected", "detail": reason, "rows": []}

    body = sql.strip().rstrip(";").strip()
    schemas = _extract_schemas(body)
    if not schemas:
        return {
            **out,
            "ok": False,
            "error": "sql_rejected",
            "detail": "qualify tables as schema.table (gold / silver_* / ops)",
            "rows": [],
        }
    bad = sorted(s for s in schemas if not _schema_allowed(s, warehouse))
    if bad:
        allowed = "ops" if warehouse == "ops" else "gold, silver_*"
        return {
            **out,
            "ok": False,
            "error": "sql_rejected",
            "detail": f"schema(s) not allowed for warehouse={warehouse}: {bad}; allowed: {allowed}",
            "rows": [],
        }

    if not db_path.is_file():
        return {
            **out,
            "ok": False,
            "error": "duckdb_missing",
            "detail": f"DuckDB file not found for warehouse={warehouse}",
            "rows": [],
        }

    pii_cols: dict[str, str] = {}
    trust_meta = True
    if warehouse == "analytics":
        try:
            policy = analytics_pii_columns(base)
            tables = _extract_tables(body)
            pii_cols = query_pii_columns(tables, policy)
            # Hand-written gold may store anything under DET meta names.
            trust_meta = bool(tables) and tables <= set(policy)
        except Exception as exc:  # noqa: BLE001 - unreadable PII policy must not unmask
            return {
                **out,
                "ok": False,
                "error": "pii_policy_unavailable",
                "detail": f"could not load x-det-pii tags from pipelines: {sanitize_detail(exc)}",
                "rows": [],
            }

    wrapped = f"select * from ({body}) as _det_q limit {capped + 1}"
    duckdb = require_duckdb()
    con = duckdb.connect() if warehouse == "ops" else duckdb.connect(str(db_path), read_only=True)
    try:
        if warehouse == "ops":
            con.execute(f"attach {_quoted(str(db_path), "'")} (read_only)")
        # Lock down the connection before running user SQL.
        # These settings block read_csv/glob/HTTP even if the regex guard above
        # is bypassed (e.g. via a crafted CTE or an unknown table function).
        # All three settings are available in DuckDB ≥ 1.0; the project requires ≥ 1.5.1.
        con.execute("SET enable_external_access = false")
        con.execute("SET disabled_filesystems = 'LocalFileSystem'")
        con.execute("SET lock_configuration = true")
        if warehouse == "ops":
            _copy_ops_tables(con, body)
        result = con.execute(wrapped)
        cols = [d[0] for d in result.description]
        fetched = result.fetchall()
        # The wrapper dedups duplicate names (email, email_1); classify by the
        # query's own column names, matched by position.
        source_cols = (
            [r[0] for r in con.execute(f"describe {body}").fetchall()] if pii_cols else cols
        )
    except Exception as exc:
        return {
            **out,
            "ok": False,
            "error": "query_failed",
            "detail": sql_error(str(exc), wrapped),
            "rows": [],
        }
    finally:
        con.close()

    if len(source_cols) != len(cols):
        return {
            **out,
            "ok": False,
            "error": "pii_policy_unavailable",
            "detail": "could not map result columns to source names for PII masking",
            "rows": [],
        }
    truncated = len(fetched) > capped
    cats = {
        c: column_category(src, pii_cols, trust_meta=trust_meta)
        for c, src in zip(cols, source_cols, strict=True)
    }
    masked = sorted(c for c, cat in cats.items() if cat and cat != SUSPECTED)
    rows = [
        {
            "index": i,
            "data": {
                col: mask(_jsonable(val), cat) if (cat := cats[col]) else _jsonable(val)
                for col, val in zip(cols, row, strict=True)
            },
        }
        for i, row in enumerate(fetched[:capped])
    ]
    hit = f"[redacted:{SUSPECTED}]"
    suspected = sorted({c for r in rows for c, v in r["data"].items() if v == hit})
    return {
        **out,
        "ok": True,
        "schemas": sorted(schemas),
        "truncated": truncated,
        "rows": rows,
        "errors": [],
        **({"pii_redacted": masked} if masked else {}),
        **({"pii_suspected": suspected} if suspected else {}),
    }
