"""What a report says about a source that couldn't be finished."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime

from det.scout.looks import Progress


@dataclass(frozen=True)
class Partial:
    reason: str  # why it can't be finished, in the words of the person or the AI
    missing: tuple[str, ...]  # steps that aren't done, other than getting a sample
    so_far: Progress  # from Scout's own records
    own_code: bool

    @property
    def failed_on(self) -> str | None:
        """The day of the problem here, like the report's own date. The journal has it in UTC."""
        if self.so_far.problem is None:
            return None
        return datetime.fromisoformat(self.so_far.problem.at).astimezone().date().isoformat()
