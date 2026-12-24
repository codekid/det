"""Manual runner for the BQ permission spike.

Usage:
    uv run python -m tests.mcp.bq_perm_spike.run <project> [<dataset_id>]

Example:
    uv run python -m tests.mcp.bq_perm_spike.run project-f36f47cc-5808-4feb-814
    uv run python -m tests.mcp.bq_perm_spike.run project-f36f47cc-5808-4feb-814 sbx_scout_test
"""

from __future__ import annotations

import sys

from .checker import check_all


def main() -> None:
    if len(sys.argv) < 2:
        print(__doc__)
        sys.exit(1)
    project = sys.argv[1]
    dataset_id = sys.argv[2] if len(sys.argv) > 2 else None
    results = check_all(project, dataset_id)
    all_ok = True
    for r in results:
        scope = f"{r.project}/{r.dataset_id}" if r.dataset_id else r.project
        if r.ok:
            print(f"[ok]      {scope}")
        else:
            all_ok = False
            for m in r.missing:
                print(f"[missing] {scope}  {m}")
            for e in r.errors:
                print(f"[error]   {scope}  {e}")
    sys.exit(0 if all_ok else 1)


if __name__ == "__main__":
    main()
