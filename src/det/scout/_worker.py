"""The process behind ``det.scout.run``: one job, reported as JSON lines on stdout.

The job is a ``plan``, ``pull``, ``inspect``, ``preview``, ``sample`` or ``fields``. All but a plan
first ask for the source's credential, and get one JSON line back on stdin. The last two only use
it to hide it, and don't ask if the source has code of its own.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
import signal
import sys
import threading
from collections import Counter
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager, nullcontext
from importlib.resources import files
from pathlib import Path
from queue import SimpleQueue
from typing import Any
from urllib.parse import urljoin

import requests
from requests import Session

from det._mcp_stdio import reserve_stdout_for_protocol
from det.errors import DetConfigError
from det.ingestion.det_backend import iceberg_target
from det.ingestion.iceberg_catalog_factory import lake_ref_uri
from det.ingestion.iceberg_writer import load_iceberg_table
from det.logging import configure_logging, get_logger
from det.plugins import load_plugins
from det.runtime.config import load_pipeline_config, resolve_path
from det.runtime.config.pipeline import PipelineConfig
from det.runtime.discovery import project_sources_dir
from det.runtime.explain import clean
from det.runtime.manifest import read_manifest
from det.runtime.pipelines import resolve_pipeline_ref
from det.runtime.registry import get_source, register_source
from det.runtime.settings import DetSettings
from det.scaffold.dbt import dbt_model_slug
from det.scaffold.onboard import run_onboard
from det.scout._fields import describe
from det.scout._leaks import hide, leaks, personal
from det.scout._look import inspect, preview
from det.scout._sample import sample
from det.scout.explain import dbt_log_size, explain
from det.scout.marks import Marks, load_marks
from det.scout.plan import config_digest, host_url, url_host
from det.scout.samples import run_name
from det.scout.secret_names import hide_value
from det.sources.base import Interval, merge_source_config
from det.sources.http import HttpError
from det.sources.http_json import source_credential_names, stop_at_page_cap
from det.sources.rest import RestApiSource, rest_request
from det.validation.jsonschema_validator import load_json_schema
from det.validation.pii import pii_paths

logger = get_logger(__name__)


def _listen(answers: SimpleQueue[bytes], folder: str | None) -> None:
    """Read the credential, then end this run when stdin closes: the server has died.

    *folder* was made for this run, and may hold a page.

    Runs from the start, because loading a plugin can hang.
    """
    while line := sys.stdin.buffer.readline():
        answers.put(line)
    for _ in range(20 if folder else 0):  # again if a file was added meanwhile
        shutil.rmtree(str(folder), ignore_errors=True)
        if not os.path.exists(str(folder)):
            break
    os.killpg(os.getpgrp(), signal.SIGKILL)


def _plain_rest(source: object) -> bool:
    """A ``RestApiSource`` that only sets options, so ``base_url`` says where it goes."""
    kind = type(source)
    if not issubclass(kind, RestApiSource):
        return False
    own = kind.__mro__[: kind.__mro__.index(RestApiSource)]
    names = {name for cls in own for name in vars(cls) if not name.startswith("__")}
    return names <= {"name", "defaults"} and not any("__init__" in vars(cls) for cls in own)


def _stay_on_website(host: str) -> None:
    """Contact no website but *host*, the one the person agreed to.

    For this whole process, because DET and dlt make their own sessions. A website is a host,
    port and scheme, but http may become https: what ``requests`` goes by to drop a key.
    """
    base, target, send = host_url(host), Session.get_redirect_target, Session.send

    def same_website(self: Session, resp: requests.Response) -> str | None:
        to = target(self, resp)
        if to and self.should_strip_auth(base, urljoin(resp.url, to)):
            raise HttpError(
                "the website redirects to another one, and Scout doesn't follow it",
                code="http_other_host",
                details={"status": resp.status_code},
            )
        return to

    def send_there(
        self: Session, request: requests.PreparedRequest, **kwargs: Any
    ) -> requests.Response:
        if self.should_strip_auth(base, request.url or ""):  # such as a next-page link
            raise HttpError(
                "the API's answer leads to another website, and Scout only contacts the one that "
                "was agreed to",
                code="http_other_host",
            )
        return send(self, request, **kwargs)

    Session.get_redirect_target = same_website
    Session.send = send_there


def _use_settings_only(config: PipelineConfig, pipeline: str) -> None:
    """Stand in for the source's plugin, so that its file is never loaded.

    The server has checked that the file only holds a name, but it could change after that.
    """
    if config.source.type != pipeline:
        raise DetConfigError(
            f"The pipeline's source type must be {pipeline}, its own name.",
            code="scout_source_type",
        )
    register_source(pipeline, type("SettingsOnly", (RestApiSource,), {"name": pipeline}))


def _plan(
    config: PipelineConfig, root: Path, *, contacts: bool = True
) -> tuple[PipelineConfig, dict[str, Any]]:
    """What a person must know before this pipeline runs, and the config that does just that.

    Unless it *contacts* a website, the address may still be incomplete.
    """
    load_plugins()
    source = get_source(config.source.type, project_root=root)
    options = merge_source_config(source.defaults(), config.source.overrides)
    plan: dict[str, Any] = {
        "credentials": source_credential_names(options, source_name=config.source.type),
        # A plugin that names no key may not use one, though DET has default names to try.
        "needs_key": "auth_env" in options or _plain_rest(source),
        "host": None,
        "max_pages": None,
        "dated": True,
        "bounded": True,
        "setup": _setup(options, root, _plain_rest(source)),
    }
    if _plain_rest(source) and contacts:
        plan["host"] = url_host(rest_request(options)[0])
        plan["max_pages"] = options.get("max_pages")
        dates = options.get("interval_params") or {}
        plan["dated"], plan["bounded"] = bool(dates), bool(dates.get("end"))
    # The plugin is asked for its defaults again during the run, when it could answer
    # differently. Overrides win over those.
    pinned = config.source.model_copy(update={"overrides": options})
    return config.model_copy(update={"source": pinned}), plan


def _setup(options: Mapping[str, Any], root: Path, plain: bool) -> str:
    """Changes when the API could answer something else, but not with how much is asked for."""
    asked = {key: value for key, value in options.items() if key != "max_pages"}
    folder = project_sources_dir(root)
    code = {}
    if not plain:  # it may use code from the other files
        code = {str(p.relative_to(folder)): p.read_text() for p in folder.rglob("*.py")}
    said = json.dumps([asked, code], sort_keys=True, default=str)
    return hashlib.sha256(said.encode()).hexdigest()


@contextmanager
def _noting_totals() -> Iterator[list[str]]:
    """How many records the API says there are, once per page. The raw pages don't hold it."""
    from dlt.common import jsonpath  # noqa: PLC0415
    from dlt.sources.helpers.rest_client.paginators import RangePaginator  # noqa: PLC0415

    noted: list[str] = []
    update = RangePaginator.update_state

    def update_and_note(self: Any, response: Any, data: list[Any] | None = None) -> None:
        update(self, response, data)
        if self.total_path and (found := jsonpath.find_values(self.total_path, response.json())):
            noted.append(str(found[0]))

    RangePaginator.update_state = update_and_note
    try:
        yield noted
    finally:
        RangePaginator.update_state = update


def _full_pages(config: PipelineConfig, root: Path, raw_dir: Any, totals: Sequence[str]) -> bool:
    """False if the pages may have gone past some records, or stopped before the last.

    Records are skipped by the page size, so it goes past some if the API gives fewer on a page than
    it was asked for. Settings made by hand can start later or stop earlier.
    """
    paging = config.source.overrides.get("paginator")
    if not isinstance(paging, dict):
        return True
    if any(paging.get(name) is not None for name in ("maximum_offset", "maximum_page")):
        return False
    if paging.get("offset") or paging.get("page") not in (None, paging.get("base_page", 0)):
        return False
    if paging.get("type") != "offset":
        return True
    source = get_source(config.source.type, project_root=root)
    manifest: dict[str, Any] = dict(read_manifest(raw_dir))
    rows = source.records_from_raw(
        config=config.source.overrides, raw_dir=raw_dir, manifest=manifest
    )
    held = Counter(row.filename for row in rows)
    if totals:
        return str(held.total()) == totals[-1]
    # Without a total, a short page may be the end or not. An empty one is, and isn't in held.
    return all(number == paging.get("limit") for number in held.values())


def _with_options(config: PipelineConfig, options: Mapping[str, Any]) -> PipelineConfig:
    """*config* with other source options, for this job only."""
    source = config.source
    changed = source.model_copy(update={"overrides": {**source.overrides, **options}})
    return config.model_copy(update={"source": changed})


def _refuse_changes(now: Mapping[str, Any], before: Mapping[str, Any]) -> None:
    if any(now[key] != before[key] for key in now):
        raise _changed()


def _changed() -> DetConfigError:
    return DetConfigError(
        "The source's setup changed since the plan was made. Try again.",
        code="scout_plan_changed",
    )


def _refuse_other_targets(config: PipelineConfig, root: Path) -> None:
    """Keep what the run writes in the sandbox and the workspace."""
    if config.destination.type not in ("filesystem", "iceberg"):  # these write to the lake
        raise DetConfigError(
            f"Scout only loads into its own sandbox, not {config.destination.type}. "
            "Set the pipeline's destination type to filesystem.",
            code="scout_target_not_sandbox",
        )
    if config.destination.type == "iceberg":
        _refuse_moved_table(config, root)
    schemas = (root / "schemas").resolve()
    if not resolve_path(root, config.schema_path).resolve().is_relative_to(schemas):
        raise DetConfigError(
            "The pipeline's schema must be in the workspace's schemas folder.",
            code="scout_schema_path",
        )


def _refuse_moved_table(config: PipelineConfig, root: Path) -> None:
    """Refuse table settings that put files elsewhere, in the pipeline or a table it made."""

    def moves_files(properties: Mapping[str, str]) -> list[str]:
        return [
            key
            for key in properties
            if key.startswith("write.") and (key.endswith("path") or "location" in key)
        ]

    if keys := moves_files(config.destination.iceberg_table_properties):
        raise DetConfigError(
            f"Remove {keys[0]} from the pipeline's table_properties. Scout only writes tables "
            "in its own sandbox.",
            code="scout_target_not_sandbox",
        )
    target = iceberg_target(config, root)
    table = load_iceberg_table(**target)
    if table is None:
        return
    home = lake_ref_uri(target["table_location"]).rstrip("/")
    if table.metadata.location.rstrip("/") != home or moves_files(table.metadata.properties):
        raise DetConfigError(
            "The sandbox's existing table keeps its files somewhere else. Reset the sandbox, "
            "then pull again.",
            code="scout_target_not_sandbox",
        )


def _personal(
    config: PipelineConfig, root: Path, job: Mapping[str, Any], setup: str, marks: Marks
) -> set[tuple[str, str]]:
    """Also of samples made with other settings: they hold real people just the same."""
    samples = [
        {"folder": one["folder"], "same": one["setup"] == setup, "plain": job["settings_only"]}
        for one in job["samples"]
    ]
    return personal(config, root, samples=samples, marks=marks)


def _schema(pipeline: str, root: Path) -> dict[str, Any] | None:
    """The pipeline's schema, if there is a usable one."""
    try:
        config = load_pipeline_config(resolve_pipeline_ref(pipeline, project_root=root).path)
        return load_json_schema(resolve_path(root, config.schema_path))
    except Exception:  # noqa: BLE001 - only helps to explain another error
        return None


def main() -> None:
    channel = reserve_stdout_for_protocol()
    configure_logging("INFO", log_format="json", stream=sys.stderr)

    def send(**event: object) -> None:
        channel.write(json.dumps(event) + "\n")

    root, job = Path.cwd(), json.loads(sys.argv[1])
    log_start = dbt_log_size(root)
    if job["task"] == "pull":
        (root / "dbt/target/run_results.json").unlink(missing_ok=True)  # an earlier run's
    answers: SimpleQueue[bytes] = SimpleQueue()
    threading.Thread(target=_listen, args=(answers, job.get("tmp")), daemon=True).start()
    try:
        for name in job.get("secrets", ()):
            hide_value(os.environ[name])
        digest = config_digest(root, job["pipeline"])
        pipeline = resolve_pipeline_ref(job["pipeline"], project_root=root).path
        config = _with_options(load_pipeline_config(pipeline), job.get("options") or {})
        _refuse_other_targets(config, root)
        if job.get("settings_only"):
            _use_settings_only(config, job["pipeline"])
        reads = job["task"] in ("sample", "fields", "leaks")
        config, plan = _plan(config, root, contacts=not reads)
        # Taken again: what was just loaded must be what the digest describes.
        _refuse_changes({"digest": config_digest(root, job["pipeline"])}, {"digest": digest})
        if job["task"] == "plan":
            send(plan=plan | {"config_digest": digest})
            return
        marks = load_marks(root, job["pipeline"])
        if reads:
            # Other settings could look for the records in another place.
            if job["settings_only"]:  # no code here that could take the key
                send(credential=plan["credentials"])
                for value in json.loads(answers.get()).values():
                    hide_value(value)  # an API may repeat the key it was sent, also as a name
            same = [one for one in job["samples"] if one["setup"] == plan["setup"]]
            found: dict[str, Any] = {}
            if job["task"] == "fields":
                if same:
                    found = describe(config, root, samples=same, marks=marks)
                send(texts=plan["credentials"])
                given = json.loads(answers.get())
                values = _personal(config, root, job, plan["setup"], marks)
                fields = [field["path"] for field in found.get("fields", ())]
                names = [*given["names"], *fields]
                found |= hide(values, given["texts"], given["request"], names)
            elif job["task"] == "leaks":
                send(texts=plan["credentials"])
                given = json.loads(answers.get())
                values = _personal(config, root, job, plan["setup"], marks)
                found = {
                    "leaks": leaks(values, given["files"], given["explained"], given["request"])
                }
            elif same:
                what = {key: job[key] for key in ("show", "only", "limit")}
                found = sample(config, root, samples=same, marks=marks, **what)
            send(
                result=found
                | {
                    "credentials": plan["credentials"],
                    "other_settings": len(job["samples"]) - len(same),
                }
            )
            return
        # A plugin's options can also come from places the digest doesn't cover.
        approved = {"config_digest": digest, "host": plan["host"], "max_pages": plan["max_pages"]}
        if job.get("setup"):  # it also decides which samples are combined
            approved["setup"] = plan["setup"]
        _refuse_changes(approved, job)
        if plan["host"]:
            _stay_on_website(plan["host"])
        send(credential=plan["credentials"])
        credential = json.loads(answers.get())
        for value in credential.values():
            hide_value(value)
        os.environ.update(credential)
        if job["task"] in ("inspect", "preview"):
            interval = Interval(start=job["interval_start"], end=job["interval_end"])
            inspecting = job["task"] == "inspect"
            send(
                result=inspect(config, interval)
                if inspecting
                else preview(config, root, interval, marks)
            )
            return

        def on_step(number: int, total: int, name: str, detail: str) -> None:
            if name == "load":  # dbt needs no keys, and its SQL could read them
                for key in (*credential, *job["secrets"]):
                    os.environ.pop(key, None)
                # Pulling can take long. Checked now, before DET adds dbt models of its own.
                if config_digest(root, job["pipeline"]) != digest:
                    changed = _changed()
                    send(error=str(changed), code=changed.code, details={})
                    raise SystemExit  # the caller only logs an Exception
            send(step=(number, total, name, clean(detail)))

        with stop_at_page_cap() if job.get("sample") else nullcontext(), _noting_totals() as totals:
            done = run_onboard(
                config,  # the one just checked, even if the file changes meanwhile
                project_root=root,
                settings=DetSettings.from_env(root),
                interval_start=job["interval_start"],
                interval_end=job["interval_end"],
                pii=job["pii"],
                # Not the project's copy, which could be edited to name another database.
                dbt_profiles_dir=Path(str(files("det.scout") / "project/dbt")),
                on_step=on_step,
                earlier=job.get("earlier"),
                marks=marks,
                free_text=True,
            )
    except Exception as exc:  # noqa: BLE001 - every failure goes back to the server
        logger.exception("scout run failed")
        send(**explain(exc, root, schema=_schema(job["pipeline"], root), dbt_log_start=log_start))
    else:
        send(
            result={
                "rows": done.load.rows,
                "total_rows": done.total_rows,
                "run": run_name(done.extract.raw_dir.name),
                "pages": done.extract.artifacts,  # RestApiSource saves each page as one
                "full_pages": _full_pages(config, root, done.extract.raw_dir, totals),
                "tables": [f"{layer}_{dbt_model_slug(config.name)}" for layer in ("stg", "silver")],
                "personal": len(pii_paths(_schema(job["pipeline"], root) or {})),
                "schema_drafted": done.schema_drafted,
                "scaffolded": done.scaffolded,
            }
        )


if __name__ == "__main__":
    main()
