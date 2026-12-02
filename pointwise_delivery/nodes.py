"""Node fan-out for one round.

A round fans out to ``node_count`` nodes.  Each node receives a
:class:`NodeTask` carrying the feedback value from the previous round and the
group's cancellation event (for cooperative interruption).  The default runner
executes nodes on a thread pool and collects every outcome -- completion order
is therefore observable/controllable via the node functions themselves, and a
partial node failure is reported as a batch without losing the other
results.
"""
from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from typing import Any, Callable, Protocol

from .model import GroupRound


@dataclass(frozen=True)
class NodeTask:
    group_id: str
    round: int
    node_index: int
    run_id: str
    feedback: Any
    cancel_event: threading.Event

    @property
    def owner(self) -> GroupRound:
        return GroupRound(self.group_id, self.round, self.run_id)

    def raise_if_stopped(self) -> None:
        if self.cancel_event.is_set():
            from .model import GroupStopped

            raise GroupStopped(
                f"node {self.node_index} of group {self.group_id} round {self.round} stopped"
            )


@dataclass(frozen=True)
class NodeOutcome:
    node_index: int
    ok: bool
    value: Any = None
    error: BaseException | None = None


NodeFn = Callable[[NodeTask], Any]


class NodeRunner(Protocol):
    def run(self, tasks: list[NodeTask], fn: NodeFn) -> list[NodeOutcome]: ...

    def shutdown(self, wait: bool = True) -> None: ...


class ThreadPoolNodeRunner:
    """Run all node tasks concurrently and return aligned outcomes.

    All futures are awaited before returning, so a slow/failed node cannot be
    missed; ordering of *execution completion* is determined by the node
    functions (tests use gates to script it).
    """

    def __init__(self, max_workers: int | None = None):
        self._pool = ThreadPoolExecutor(
            max_workers=max_workers, thread_name_prefix="pointwise-node"
        )

    def run(self, tasks: list[NodeTask], fn: NodeFn) -> list[NodeOutcome]:
        if not tasks:
            return []
        pairs = [(task, self._pool.submit(fn, task)) for task in tasks]
        outcomes: list[NodeOutcome] = []
        for task, future in pairs:
            try:
                value = future.result()
            except Exception as exc:  # node failure is a reported outcome
                outcomes.append(
                    NodeOutcome(node_index=task.node_index, ok=False, error=exc)
                )
            else:
                outcomes.append(
                    NodeOutcome(node_index=task.node_index, ok=True, value=value)
                )
        return outcomes

    def shutdown(self, wait: bool = True) -> None:
        self._pool.shutdown(wait=wait)
