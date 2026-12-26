"""Error text that is safe to put in an MCP response.

``sanitize_detail`` shortens a message and removes paths and SQL, but keeps the rest. Use
``safe_error`` for anything a plugin, a library, or a query over source data raised: those
messages can quote the data.
"""

from __future__ import annotations

from det.runtime.explain import safe_error
from det.runtime.masking import sanitize_detail

__all__ = ["safe_error", "sanitize_detail"]
