"""Iceberg metadata naming that needs no pyiceberg (usable without the iceberg extra)."""

from __future__ import annotations

META_SUFFIX = ".metadata.json"


def resolve_metadata_location(table_location: str, hint: str) -> str:
    """Map a version-hint value to a metadata file URI PyIceberg FileIO can open."""
    text = hint.strip()
    if not text:
        raise ValueError("empty Iceberg version hint")
    if "://" in text or text.startswith("/"):
        return text
    loc = table_location.rstrip("/")
    name = text if text.endswith(META_SUFFIX) else f"{text}{META_SUFFIX}"
    return f"{loc}/metadata/{name}"
