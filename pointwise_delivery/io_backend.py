"""Background disk I/O with ownership-tagged temp values and receipts.

A write is submitted through a :class:`BackgroundIO` backend and returns a
:class:`WriteTicket` carrying the :class:`~pointwise_delivery.model.GroupRound`
owner and a unique path inside
``<root>/<safe-group>/r<round>/<ticket>.<kind>.tmp``.  When the background
write finishes the ticket's future completes and the executor's receipt
callback reconciles the file:

* for a live/succeeded round the ``.tmp`` is atomically published as ``.val``
  (pointwise delivery of that temp value);
* for an aborted/stopped round the exact tagged file is deleted -- never a
  directory glob, never another group's or round's path.

The :class:`ScriptedDiskIO` backend in :mod:`pointwise_delivery.testing` lets
tests complete receipts in any chosen order.
"""
from __future__ import annotations

import os
import threading
import uuid
from concurrent.futures import Future, ThreadPoolExecutor
from dataclasses import dataclass
from pathlib import Path
from typing import Callable, Protocol

from .model import GroupRound, safe_segment


@dataclass(frozen=True)
class WriteReceipt:
    ticket_id: str
    owner: GroupRound
    kind: str
    path: Path
    bytes_written: int


class WriteTicket:
    """Handle to one background temp-value write and its completion receipt."""

    def __init__(self, ticket_id: str, owner: GroupRound, kind: str, path: Path):
        self.ticket_id = ticket_id
        self.owner = owner
        self.kind = kind
        self.path = Path(path)
        self._future: Future[WriteReceipt] = Future()

    @property
    def done(self) -> bool:
        return self._future.done()

    def result(self, timeout: float | None = None) -> WriteReceipt:
        return self._future.result(timeout)

    def exception(self, timeout: float | None = None) -> BaseException | None:
        return self._future.exception(timeout)

    def add_done_callback(self, callback: Callable[["WriteTicket"], None]) -> None:
        def _adapter(_future: Future[WriteReceipt]) -> None:
            callback(self)

        self._future.add_done_callback(_adapter)

    # Backend completion hooks ------------------------------------------------

    def _complete(self, receipt: WriteReceipt) -> None:
        if not self._future.done():
            self._future.set_result(receipt)

    def _fail(self, error: BaseException) -> None:
        if not self._future.done():
            self._future.set_exception(error)

    def __repr__(self) -> str:
        return f"<WriteTicket {self.ticket_id[:8]} {self.owner.scope_rel} {self.kind}>"


def ticket_path(root: str | Path, owner: GroupRound, ticket_id: str, kind: str) -> Path:
    """Exact temp path for a ticket; unique ticket id prevents path reuse."""
    return owner.scope_dir(root) / f"{ticket_id}.{safe_segment(kind)}.tmp"


class BackgroundIO(Protocol):
    root: Path

    def write_temp(self, owner: GroupRound, kind: str, data: bytes) -> WriteTicket: ...

    def shutdown(self, wait: bool = True) -> None: ...


class ThreadedDiskIO:
    """Real filesystem backend: writes run on a small thread pool so the
    feedback loop never blocks on disk."""

    def __init__(self, root: str | Path, workers: int = 1, fsync: bool = True):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)
        self._fsync = fsync
        self._closed = False
        self._close_lock = threading.Lock()
        self._pool = ThreadPoolExecutor(
            max_workers=max(1, workers), thread_name_prefix="pointwise-io"
        )

    def write_temp(self, owner: GroupRound, kind: str, data: bytes) -> WriteTicket:
        ticket_id = uuid.uuid4().hex
        path = ticket_path(self.root, owner, ticket_id, kind)
        path.parent.mkdir(parents=True, exist_ok=True)
        ticket = WriteTicket(ticket_id, owner, kind, path)
        self._pool.submit(self._write_job, ticket, path, bytes(data))
        return ticket

    def _write_job(self, ticket: WriteTicket, path: Path, data: bytes) -> None:
        try:
            with open(path, "wb") as handle:
                handle.write(data)
                handle.flush()
                if self._fsync:
                    os.fsync(handle.fileno())
            ticket._complete(
                WriteReceipt(
                    ticket_id=ticket.ticket_id,
                    owner=ticket.owner,
                    kind=ticket.kind,
                    path=path,
                    bytes_written=len(data),
                )
            )
        except Exception as exc:  # surface to the receipt callback
            try:
                if path.exists():
                    path.unlink()
            except OSError:
                pass
            ticket._fail(exc)

    def shutdown(self, wait: bool = True) -> None:
        with self._close_lock:
            if self._closed:
                return
            self._closed = True
        self._pool.shutdown(wait=wait)
