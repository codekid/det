"""Public exception hierarchy for embedders.

Catch ``DetError`` for operational failures. Library code does not call
``configure_logging`` on import — configure at the process edge (CLI already
does) or BYO structlog. See ``docs/api.md``.
"""

from __future__ import annotations

from typing import Any

_HTTP_STATUS_CODES = {401: "auth_rejected", 403: "auth_rejected", 429: "rate_limited"}


class DetError(Exception):
    """Base for DET operational failures.

    ``code`` is a stable machine-readable id (e.g. ``naming_collision``) and
    ``details`` holds structured context; both are optional. Use ``error_code``
    to read a code from any exception, including wrapped causes.
    """

    code: str | None = None

    def __init__(
        self, *args: Any, code: str | None = None, details: dict[str, Any] | None = None
    ) -> None:
        super().__init__(*args)
        if code is not None:
            self.code = code
        self.details: dict[str, Any] = dict(details or {})


class DetConfigError(DetError):
    """Invalid settings, pipeline YAML, overrides, or secret store config."""


class DetPluginError(DetError):
    """Source / mapper / ingestion plugin failed (discovery or runtime)."""

    def __init__(self, message: str, *, plugin: str | None = None) -> None:
        super().__init__(message)
        self.plugin = plugin


class DetContractError(DetError):
    """Schema / coerce / wire contract failure."""


class DetConflictError(DetError):
    """Concurrent writer, existing raw extract, or other conflict."""


class DetNotFoundError(DetError):
    """Missing pipeline, raw partition, plugin id, or lake object."""


def plugin_error(exc: BaseException, *, plugin: str, action: str) -> DetPluginError:
    """Build ``DetPluginError`` for a plugin failure (use with ``raise … from exc``)."""
    return DetPluginError(
        f"{action} failed for plugin {plugin!r}: {exc}",
        plugin=plugin,
    )


def reraise_as_plugin(
    exc: BaseException,
    *,
    plugin: str,
    action: str,
) -> Any:
    """``raise`` helper: re-raise ``DetError`` unchanged; else wrap as plugin error."""
    if isinstance(exc, DetError):
        raise exc
    raise plugin_error(exc, plugin=plugin, action=action) from exc


def _causes(exc: BaseException | None) -> list[BaseException]:
    seen: list[BaseException] = []
    while exc is not None and not any(exc is s for s in seen):
        seen.append(exc)
        exc = exc.__cause__
    return seen


def _own_code(exc: BaseException) -> str | None:
    code = getattr(exc, "code", None)
    if isinstance(code, str) and code:
        return code
    status = getattr(getattr(exc, "response", None), "status_code", None)
    return _HTTP_STATUS_CODES.get(status) if isinstance(status, int) else None


def error_code(exc: BaseException) -> str | None:
    """First stable error code on *exc* or its cause chain (HTTP 401/403/429 included)."""
    for e in _causes(exc):
        if code := _own_code(e):
            return code
    return None


def error_details(exc: BaseException) -> dict[str, Any]:
    """``details`` of the exception that supplied ``error_code`` (empty if none)."""
    for e in _causes(exc):
        if _own_code(e):
            details = getattr(e, "details", None)
            return dict(details) if isinstance(details, dict) else {}
    return {}
