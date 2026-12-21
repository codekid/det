"""Scaffold a project-local source plugin (+ optional pipeline YAML / schema)."""

from __future__ import annotations

import string
import sys
from dataclasses import dataclass, field
from pathlib import Path
from textwrap import dedent
from typing import Any

from det.logging import get_logger
from det.runtime.discovery import (
    _project_module_name,
    in_tree_reserved_source_map,
    project_sources_dir,
)
from det.runtime.ids import (
    default_schema_path,
    fs_dataset_parts,
    parse_canonical_id,
    validate_canonical_id,
)
from det.runtime.registry import _SOURCE_REGISTRY, _root_key
from det.scaffold.dbt import ScaffoldAction
from det.scaffold.init_pipeline import (
    TIERS,
    InitPipelineResult,
    init_pipeline,
    render_pipeline_yaml,
)

logger = get_logger(__name__)


@dataclass
class InitSourceResult:
    name: str
    plugin_path: Path
    actions: list[ScaffoldAction] = field(default_factory=list)
    pipeline: InitPipelineResult | None = None
    plugin_text: str = ""
    pipeline_text: str | None = None


_PLUGIN_TEMPLATE = '''\
"""Project-local DET source plugin: {name}.

Edit extract_to_raw / records_from_raw for your API. Defaults use fixture_records
so `det run` works offline until you wire HTTP.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

from det.runtime.lake import LakeRef
from det.sources.base import Interval, SourceRow
from det.sources.http_json import dig, nest_under_path, write_json_page


class {class_name}:
    """Scaffolded source — replace fixture_records with a real fetch when ready."""

    name = "{name}"

    def defaults(self) -> dict[str, Any]:
        return {{
            "record_path": "data.records",
            # Public by default (no credential lookup). Set auth_env to an env name
            # when the API needs a bearer token.
            "auth_env": None,
            "fixture_records": [{{"id": 1, "payload": "hello from {name}"}}],
        }}

    def extract_to_raw(
        self,
        *,
        config: dict[str, Any],
        interval: Interval,
        data_dir: Path | LakeRef,
    ) -> list[dict[str, Any]]:
        pages_dir = data_dir / "pages"
        pages_dir.mkdir(parents=True, exist_ok=True)
        record_path = config.get("record_path") or "data.records"
        fixtures = config.get("fixture_records")
        if fixtures is None:
            raise ValueError(
                f"{{self.name}}: set source.overrides.fixture_records "
                "or implement HTTP fetch"
            )
        return [
            write_json_page(
                pages_dir=pages_dir,
                data_dir=data_dir,
                page_num=1,
                body=nest_under_path(list(fixtures), record_path=record_path),
                origin="fixture_records",
            )
        ]

    def records_from_raw(
        self,
        *,
        config: dict[str, Any],
        raw_dir: Path | LakeRef,
        manifest: dict[str, Any],
    ) -> Iterator[SourceRow]:
        record_path = config.get("record_path") or "data.records"
        for art in manifest.get("artifacts") or []:
            path = raw_dir / art["path"]
            payload = json.loads(path.read_text(encoding="utf-8"))
            rows = dig(payload, record_path)
            if rows is None and isinstance(payload, list):
                rows = payload
            if not isinstance(rows, list):
                raise ValueError(f"No record list at {{record_path!r}} in {{path}}")
            for row in rows:
                if isinstance(row, dict):
                    yield SourceRow(data=dict(row), filename=Path(art["path"]).name)
'''


_REST_PLUGIN_TEMPLATE = '''\
"""Project-local DET source plugin: {name}.

Configured in configs/pipelines (source.overrides); see det.sources.rest.REST_KNOBS.
"""

from __future__ import annotations

from det.sources.rest import RestApiSource


class {class_name}(RestApiSource):
    name = "{name}"
'''


def rest_overrides(
    *,
    base_url: str,
    path: str,
    auth_env: str | None,
    record_path: str | None = None,
    paginator: str | None = None,
    params: dict[str, str] | None = None,
) -> dict[str, Any]:
    """Pipeline ``source.overrides`` for a ``RestApiSource`` plugin (validated)."""
    from det.sources.rest import PAGINATOR_TYPES, rest_request  # noqa: PLC0415

    overrides: dict[str, Any] = {"base_url": base_url.rstrip("/"), "path": path}
    if params:
        overrides["params"] = dict(params)
    overrides["record_path"] = record_path or None
    if paginator and paginator != "auto" and paginator not in PAGINATOR_TYPES:
        raise ValueError(
            f"unknown paginator {paginator!r}; expected auto or one of {sorted(PAGINATOR_TYPES)}"
        )
    overrides["paginator"] = paginator or "auto"
    # Key always present: null declares a public API, a name selects the secret.
    overrides["auth_env"] = auth_env or None
    rest_request({**overrides, "path_params": _placeholder_params(path)})
    return overrides


def _placeholder_params(path: str) -> dict[str, str]:
    return {f: "x" for _, f, _, _ in string.Formatter().parse(path) if f}


def _class_name(provider: str, source: str) -> str:
    def part(text: str) -> str:
        return "".join(p.title() for p in text.replace("-", "_").split("_") if p)

    return f"{part(provider)}{part(source)}Source"


def init_source(
    *,
    name: str,
    project_root: Path,
    force: bool = False,
    dry_run: bool = False,
    skip_pipeline: bool = False,
    skip_dbt: bool = False,
    destination_type: str = "iceberg",
    lake_path: str | None = None,
    connection: str | None = None,
    rest: dict[str, Any] | None = None,
    tier: str | None = None,
) -> InitSourceResult:
    """
    Write ``sources/<provider>/<source>.py`` and optionally pipeline YAML + schema.

    ``rest`` (from ``rest_overrides``) writes a ``RestApiSource`` stub and puts the
    knobs in the pipeline's ``source.overrides``. After the plugin file exists,
    discovery picks it up under ``project_root``.
    """
    if rest is not None and skip_pipeline:
        raise ValueError("a rest source keeps its config in pipeline YAML; drop skip_pipeline")
    name = validate_canonical_id(name)
    if tier is not None and tier not in TIERS:
        raise ValueError(f"tier must be one of {list(TIERS)}, got {tier!r}")
    root = project_root.resolve()
    provider, source = parse_canonical_id(name)
    plugin_path = project_sources_dir(root) / provider / f"{source}.py"
    actions: list[ScaffoldAction] = []

    tree = in_tree_reserved_source_map()
    if name in tree:
        raise ValueError(
            f"source id {name!r} collides with in-tree plugin {tree[name]}; "
            "choose another provider.source name"
        )

    template = _REST_PLUGIN_TEMPLATE if rest is not None else _PLUGIN_TEMPLATE
    body = dedent(template.format(name=name, class_name=_class_name(provider, source)))
    exists = plugin_path.exists()
    if exists and not force:
        actions.append(ScaffoldAction(path=plugin_path, action="skip", detail="plugin exists"))
    elif dry_run:
        actions.append(
            ScaffoldAction(
                path=plugin_path,
                action="would_write",
                detail="overwrite" if exists else "create",
            )
        )
    else:
        sources_root = project_sources_dir(root)
        sources_root.mkdir(parents=True, exist_ok=True)
        gitkeep = sources_root / ".gitkeep"
        if not gitkeep.exists():
            gitkeep.write_text("", encoding="utf-8")
        plugin_path.parent.mkdir(parents=True, exist_ok=True)
        plugin_path.write_text(body, encoding="utf-8")
        actions.append(
            ScaffoldAction(
                path=plugin_path,
                action="write",
                detail="overwrite" if exists else "create",
            )
        )
        logger.info("init-source wrote plugin", path=str(plugin_path), name=name)
        # Drop a previously imported project module so force-overwrite reloads.

        sys.modules.pop(_project_module_name(name), None)
        _SOURCE_REGISTRY.pop((name, _root_key(root)), None)

    pipeline_result = None
    if not skip_pipeline:
        if dry_run and not plugin_path.exists():
            parts = fs_dataset_parts(name)
            planned = [
                (
                    root.joinpath("configs", "pipelines", *parts[:-1], f"{parts[-1]}.yaml"),
                    "pipeline",
                ),
                (root / default_schema_path(name), "schema stub"),
            ]
            if not skip_dbt:
                planned.append((root / "dbt" / "models" / "silver", "scaffold-dbt models"))
            for path, kind in planned:
                state = "exists, skip" if path.is_file() and not force else "create"
                actions.append(
                    ScaffoldAction(path=path, action="would_write", detail=f"{kind}, {state}")
                )
        else:
            pipeline_result = init_pipeline(
                name=name,
                source_type=name,
                project_root=root,
                force=force,
                dry_run=dry_run,
                skip_dbt=skip_dbt,
                destination_type=destination_type,
                lake_path=lake_path,
                connection=connection,
                source_overrides=rest,
                tier=tier,
            )
            actions.extend(pipeline_result.actions)

    return InitSourceResult(
        name=name,
        plugin_path=plugin_path,
        actions=actions,
        pipeline=pipeline_result,
        plugin_text=body,
        pipeline_text=None
        if skip_pipeline
        else render_pipeline_yaml(
            name,
            destination_type=destination_type,
            connection=connection,
            source_overrides=rest,
            tier=tier,
        ),
    )
