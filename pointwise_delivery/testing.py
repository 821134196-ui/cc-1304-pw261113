"""Deterministic test harness: scripted completion order + scripted disk I/O.

The production executor runs real threads.  These helpers let tests decide the
*order* in which node calls finish and in which order background I/O receipts
arrive, while still exercising the real locking, thread and callback paths:

* :class:`Gate` / :class:`ControlledNodeScript` -- per ``(group, round, node)``
  gates with scripted values or exceptions.
* :class:`RoundGate` -- blocks a ``reduce_fn`` until released (or until the
  group's cancellation event fires, so timeout/cancel paths unwind
  cooperatively).
* :class:`ScriptedDiskIO` -- creates the temp file at submit time (the value is
  "landing on disk") but never completes the receipt until the test calls
  :meth:`ScriptedDiskIO.deliver`, in whatever order the scenario needs.
"""
from __future__ import annotations

import threading
import time
import uuid
from pathlib import Path
from typing import Any, Callable

from .io_backend import WriteReceipt, WriteTicket, ticket_path
from .model import GroupStopped


def wait_until(
    predicate: Callable[[], bool],
    timeout: float = 8.0,
    interval: float = 0.01,
    message: str = "condition not reached before timeout",
) -> bool:
    """Poll ``predicate`` until truthy; raise ``AssertionError`` on timeout."""
    deadline = time.monotonic() + timeout
    while True:
        if predicate():
            return True
        if time.monotonic() >= deadline:
            raise AssertionError(message)
        time.sleep(interval)


class Gate:
    """A one-shot controllable barrier for one node/round callback."""

    def __init__(self, name: str):
        self.name = name
        self.entered = threading.Event()
        self.release = threading.Event()
        # Set by the blocked callback just before it returns/raises, so tests
        # can observe the actual completion order (not just release order).
        self.finished = threading.Event()
        self._lock = threading.Lock()
        self._value: Any = None
        self._error: BaseException | None = None

    def succeed(self, value: Any = None) -> "Gate":
        with self._lock:
            self._value = value
            self._error = None
        return self

    def fail(self, error: BaseException | str) -> "Gate":
        if isinstance(error, str):
            error = RuntimeError(error)
        with self._lock:
            self._error = error
            self._value = None
        return self

    def open(self) -> None:
        self.release.set()

    def resolve_and_open(self, *, value: Any = None, error: BaseException | str | None = None) -> None:
        if error is not None:
            self.fail(error)
        else:
            self.succeed(value)
        self.open()

    def wait_entered(self, timeout: float = 5.0) -> "Gate":
        if not self.entered.wait(timeout):
            raise AssertionError(f"gate {self.name!r} was never entered")
        return self

    def wait_for_release(
        self, cancel_event: threading.Event | None = None, timeout: float = 20.0
    ) -> Any:
        deadline = time.monotonic() + timeout
        try:
            while not self.release.is_set():
                if cancel_event is not None and cancel_event.is_set():
                    raise GroupStopped(f"gate {self.name!r} interrupted by cancellation")
                if self.release.wait(0.02):
                    break
                if time.monotonic() > deadline:
                    raise TimeoutError(f"gate {self.name!r} not released within {timeout}s")
            with self._lock:
                if self._error is not None:
                    raise self._error
                return self._value
        finally:
            self.finished.set()

    def __call__(self, task: Any = None) -> Any:
        self.entered.set()
        cancel_event = getattr(task, "cancel_event", None)
        return self.wait_for_release(cancel_event)


class ControlledNodeScript:
    """Dispatches ``node_fn`` calls to per-node gates; unknown nodes use
    ``default`` (or return the feedback value)."""

    def __init__(self, default: Callable[[Any], Any] | None = None):
        self._gates: dict[tuple[str, int, int], Gate] = {}
        self._lock = threading.Lock()
        self.default = default

    def gate(self, group: str, round_: int, node: int) -> Gate:
        key = (group, round_, node)
        with self._lock:
            gate = self._gates.get(key)
            if gate is None:
                gate = Gate(f"{group}/r{round_}/n{node}")
                self._gates[key] = gate
            return gate

    def node_fn(self, task: Any) -> Any:
        gate = self._gates.get((task.group_id, task.round, task.node_index))
        if gate is not None:
            return gate(task)
        if self.default is not None:
            return self.default(task)
        return task.feedback


class RoundGate:
    """Blocking point inside a ``reduce_fn``; cancellation-aware."""

    def __init__(self, name: str):
        self.gate = Gate(name)

    @property
    def entered(self) -> threading.Event:
        return self.gate.entered

    def wait_entered(self, timeout: float = 5.0) -> "RoundGate":
        self.gate.wait_entered(timeout)
        return self

    def release(self) -> None:
        self.gate.open()

    def block(self, ctx: Any, values: list[Any] | None = None) -> Any:
        self.gate.entered.set()
        return self.gate.wait_for_release(ctx.cancel_event)


class ScriptedDiskIO:
    """I/O backend whose receipts are delivered by the test in scripted order.

    The temp file is created (with the payload) at :meth:`write_temp` time so
    filesystem assertions can see values *still landing*; the receipt future
    stays pending until :meth:`deliver`.
    """

    def __init__(self, root: str | Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self._pending: dict[str, WriteTicket] = {}
        self._lock = threading.Lock()
        self.delivered_ids: list[str] = []
        self.failed_ids: list[str] = []

    def write_temp(self, owner: Any, kind: str, data: bytes) -> WriteTicket:
        ticket_id = uuid.uuid4().hex
        path = ticket_path(self.root, owner, ticket_id, kind)
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_bytes(bytes(data))
        ticket = WriteTicket(ticket_id, owner, kind, path)
        with self._lock:
            self._pending[ticket_id] = ticket
        return ticket

    # -- test controls -----------------------------------------------------

    def pending(self) -> list[WriteTicket]:
        with self._lock:
            return list(self._pending.values())

    def pending_for(self, group: str | None = None, round_: int | None = None) -> list[WriteTicket]:
        result = self.pending()
        if group is not None:
            result = [t for t in result if t.owner.group == group]
        if round_ is not None:
            result = [t for t in result if t.owner.round == round_]
        return result

    def pending_ids(self) -> list[str]:
        with self._lock:
            return list(self._pending.keys())

    def deliver(
        self,
        ticket: WriteTicket | str,
        *,
        error: BaseException | str | None = None,
    ) -> WriteTicket:
        ticket_id = ticket.ticket_id if isinstance(ticket, WriteTicket) else ticket
        with self._lock:
            current = self._pending.pop(ticket_id, None)
        if current is None:
            raise KeyError(f"no pending ticket {ticket_id}")
        if error is not None:
            if isinstance(error, str):
                error = RuntimeError(error)
            current._fail(error)
            self.failed_ids.append(ticket_id)
        else:
            size = current.path.stat().st_size if current.path.exists() else 0
            current._complete(
                WriteReceipt(
                    ticket_id=current.ticket_id,
                    owner=current.owner,
                    kind=current.kind,
                    path=current.path,
                    bytes_written=size,
                )
            )
            self.delivered_ids.append(ticket_id)
        return current

    def deliver_in_order(self, tickets: list[WriteTicket]) -> None:
        """Deliver exactly the given tickets in the given order."""
        for ticket in tickets:
            self.deliver(ticket)

    def deliver_all(self, *, reverse: bool = False) -> list[WriteTicket]:
        tickets = self.pending()
        if reverse:
            tickets.reverse()
        for ticket in tickets:
            self.deliver(ticket)
        return tickets

    def shutdown(self, wait: bool = True) -> None:
        # No background threads; pending receipts remain under test control.
        return None


# ---------------------------------------------------------------------------
# Filesystem inspection helpers
# ---------------------------------------------------------------------------

def all_files(root: str | Path) -> list[Path]:
    root = Path(root)
    if not root.exists():
        return []
    return sorted(p for p in root.rglob("*") if p.is_file())


def relative_files(root: str | Path) -> list[str]:
    root = Path(root)
    return sorted(str(p.relative_to(root)) for p in all_files(root))


def tmp_files(root: str | Path) -> list[str]:
    return [p for p in relative_files(root) if p.endswith(".tmp")]


def val_files(root: str | Path) -> list[str]:
    return [p for p in relative_files(root) if p.endswith(".val")]
