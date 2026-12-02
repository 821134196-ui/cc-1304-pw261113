"""Core value objects, lifecycle statuses and ownership tags.

The executor runs several *groups* of iterative tasks.  Every round of every
group is tagged with a :class:`GroupRound` owner (group id + round number +
unique run id).  Background I/O tickets and the files they touch always carry
that tag, which is what makes late receipts safe to reconcile.
"""
from __future__ import annotations

import hashlib
import re
import threading
import uuid
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any


# ---------------------------------------------------------------------------
# Lifecycle statuses
# ---------------------------------------------------------------------------

class GroupStatus:
    RUNNING = "running"
    CONVERGED = "converged"        # feedback loop reached its convergence predicate
    MAX_ROUNDS = "max_rounds"      # ran out of rounds without converging
    CANCELED = "canceled"          # cooperative / external cancellation
    TIMEOUT = "timeout"            # per-group external deadline fired
    FAILED = "failed"              # node failure or user callback error


class StopReason(str, Enum):
    CANCEL = "cancel"
    TIMEOUT = "timeout"
    SHUTDOWN = "shutdown"


# ---------------------------------------------------------------------------
# Errors
# ---------------------------------------------------------------------------

class DeliveryError(Exception):
    """Base class for all executor errors."""


class AllocationDenied(DeliveryError):
    """A shared-buffer slot request was refused.

    Raised when the executor/group is stopping or the buffer has been closed;
    ``acquire`` never blocks forever against a stopping run.
    """


class OwnershipError(DeliveryError):
    """A receipt/callback tried to touch a path outside its owner's scope."""


class GroupStopped(DeliveryError):
    """Raised inside user callbacks that cooperate with cancellation."""


class NodeFailure(DeliveryError):
    """One node of a round fan-out failed."""

    def __init__(self, node_index: int, error: BaseException):
        self.node_index = node_index
        self.error = error
        super().__init__(f"node {node_index} failed: {error!r}")


class NodeBatchError(DeliveryError):
    """At least one node in a round failed; carries every failure."""

    def __init__(self, failures: list[NodeFailure]):
        self.failures = failures
        details = "; ".join(f"node {f.node_index}: {f.error!r}" for f in failures)
        super().__init__(f"{len(failures)} node(s) failed -> {details}")


# ---------------------------------------------------------------------------
# Ownership tags and path scoping
# ---------------------------------------------------------------------------

_SAFE_SEGMENT_RE = re.compile(r"[^A-Za-z0-9_.-]")


def safe_segment(name: str) -> str:
    """Turn a group/kind id into a single safe path segment.

    Dots are stripped from the ends so ids like ``..`` or ``a/../../b`` can
    never escape the per-group directory.  Empty results get a stable hash.
    """
    cleaned = _SAFE_SEGMENT_RE.sub("_", str(name))
    cleaned = cleaned.strip(".")
    if not cleaned:
        cleaned = "g-" + hashlib.sha1(str(name).encode("utf-8")).hexdigest()[:12]
    return cleaned[:80] or "group"


@dataclass(frozen=True)
class GroupRound:
    """Immutable ownership tag for one round of one group run."""

    group: str
    round: int
    run_id: str

    @classmethod
    def new(cls, group: str, round_: int) -> "GroupRound":
        return cls(group=group, round=round_, run_id=uuid.uuid4().hex)

    @property
    def scope_rel(self) -> str:
        """Relative directory ``<safe-group>/r<round>``."""
        return f"{safe_segment(self.group)}/r{self.round}"

    def scope_dir(self, root: str | Path) -> Path:
        return Path(root) / safe_segment(self.group) / f"r{self.round}"


# ---------------------------------------------------------------------------
# User-facing round contract
# ---------------------------------------------------------------------------

@dataclass(frozen=True)
class RoundDecision:
    """Result of reducing one round's node values along the feedback edge."""

    value: Any
    converged: bool = False


@dataclass
class RoundContext:
    """Passed to ``reduce_fn``; ``feedback`` is the previous round's value."""

    group_id: str
    round: int
    run_id: str
    feedback: Any
    cancel_event: threading.Event

    @property
    def owner(self) -> GroupRound:
        return GroupRound(self.group_id, self.round, self.run_id)

    def raise_if_stopped(self) -> None:
        if self.cancel_event.is_set():
            raise GroupStopped(f"group {self.group_id} round {self.round} is stopped")


# ---------------------------------------------------------------------------
# Reports
# ---------------------------------------------------------------------------

@dataclass
class GroupReport:
    """Mutable per-group result snapshot; receipt counters keep updating after
    the group's feedback loop has ended (late receipts)."""

    group_id: str
    run_id: str
    status: str = GroupStatus.RUNNING
    final_value: Any = None
    rounds_run: int = 0
    rounds_committed: int = 0
    error: str | None = None
    stop_reason: str | None = None
    leases_granted: int = 0
    leases_released: int = 0
    files_written: int = 0
    files_delivered: int = 0
    files_cleaned: int = 0
    delivered_paths: list[str] = field(default_factory=list)
    cleaned_paths: list[str] = field(default_factory=list)
    started_at: float = 0.0
    duration_s: float | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "group_id": self.group_id,
            "run_id": self.run_id,
            "status": self.status,
            "final_value": self.final_value,
            "rounds_run": self.rounds_run,
            "rounds_committed": self.rounds_committed,
            "error": self.error,
            "stop_reason": self.stop_reason,
            "leases_granted": self.leases_granted,
            "leases_released": self.leases_released,
            "files_written": self.files_written,
            "files_delivered": self.files_delivered,
            "files_cleaned": self.files_cleaned,
            "delivered_paths": list(self.delivered_paths),
            "cleaned_paths": list(self.cleaned_paths),
            "duration_s": self.duration_s,
        }
