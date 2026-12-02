"""Feedback-edge executor with shared finite buffer and background I/O.

Architecture
------------

* :class:`Executor` owns one :class:`~pointwise_delivery.buffer.BoundedBuffer`
  (finite slots shared by every group) and one
  :class:`~pointwise_delivery.io_backend.BackgroundIO` backend.
* Each :class:`GroupSpec` is run on its own daemon thread running the
  feedback loop::

      feedback = initial
      for round in 1..max_rounds:
          check cancellation / deadline
          lease = buffer.acquire(owner=(group, round, run_id), cancel_event=...)
          outcomes = node_runner.run(fan-out nodes)      # partial failures captured
          spawn background temp writes for successful node values
          decision = reduce(ctx, values) -> value, converged
          spawn background temp write for the round value
          feedback = decision.value
          if converged: done(CONVERGED)

* The buffer lease is released in a ``finally`` as soon as the round's compute
  is done -- background writes are independent and may still be in flight.
* Every receipt is reconciled under the executor lock by
  :meth:`Executor._on_write_receipt`: the round runtime is either alive
  (publish ``.tmp`` -> ``.val``) or aborted (delete the ticket's exact tagged
  path, after verifying it stays inside ``<group>/r<round>/``).

Hard guarantees exercised by the tests:

1. After a group is stopped (cancel/timeout/failure) its loop never acquires
   a lease for the next round -- the top-of-loop check plus the interruptible
   ``acquire`` make this structural.
2. A late receipt for an aborted round deletes only that ticket's file in
   that exact group/round scope; sibling groups and earlier/later rounds are
   never touched.
3. One group's early convergence, timeout or node failure does not stop any
   other group; the shared buffer slots it held are always returned.
"""
from __future__ import annotations

import json
import logging
import os
import threading
import time
import uuid
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Callable

from .buffer import BoundedBuffer, BufferLease
from .io_backend import BackgroundIO, ThreadedDiskIO, WriteTicket
from .nodes import NodeRunner, ThreadPoolNodeRunner, NodeTask
from .model import (
    AllocationDenied,
    GroupReport,
    GroupRound,
    GroupStatus,
    GroupStopped,
    NodeBatchError,
    NodeFailure,
    OwnershipError,
    RoundContext,
    RoundDecision,
    StopReason,
    safe_segment,
)

log = logging.getLogger("pointwise_delivery")


class RoundStatus:
    ACTIVE = "active"
    ABORTED = "aborted"
    SUCCEEDED = "succeeded"


@dataclass
class GroupSpec:
    """Declaration of one iterative group."""

    group_id: str
    node_fn: Callable[[NodeTask], Any]
    reduce_fn: Callable[[RoundContext, list[Any]], RoundDecision]
    initial: Any = None
    max_rounds: int = 10
    node_count: int = 1
    buffer_slots: int = 1
    timeout: float | None = None
    persist_node_values: bool = True
    persist_round_value: bool = True

    def __post_init__(self) -> None:
        if not self.group_id or not str(self.group_id).strip():
            raise ValueError("group_id must be a non-empty string")
        if self.max_rounds < 1:
            raise ValueError("max_rounds must be >= 1")
        if self.node_count < 1:
            raise ValueError("node_count must be >= 1")
        if self.buffer_slots < 1:
            raise ValueError("buffer_slots must be >= 1")
        if self.timeout is not None and self.timeout <= 0:
            raise ValueError("timeout must be positive or None")


@dataclass
class RoundRuntime:
    owner: GroupRound
    status: str = RoundStatus.ACTIVE
    abort_reason: str | None = None
    value: Any = None
    ticket_ids: list[str] = field(default_factory=list)
    cleaned_paths: list[str] = field(default_factory=list)
    delivered_paths: list[str] = field(default_factory=list)

    def mark_succeeded(self) -> None:
        self.status = RoundStatus.SUCCEEDED

    def mark_aborted(self, reason: str) -> None:
        self.status = RoundStatus.ABORTED
        self.abort_reason = reason


@dataclass
class TicketRecord:
    ticket: WriteTicket
    owner: GroupRound
    path: Path
    kind: str
    round_state: RoundRuntime
    handled: bool = False
    disposition: str | None = None  # "publish" | "cleanup"
    artifact_path: Path | None = None


class GroupHandle:
    """External control surface for a running group."""

    def __init__(self, spec: GroupSpec):
        self.spec = spec
        self.group_id = spec.group_id
        self.run_id = uuid.uuid4().hex
        self.cancel_event = threading.Event()
        self.done = threading.Event()
        self.report = GroupReport(
            group_id=spec.group_id, run_id=self.run_id, status=GroupStatus.RUNNING
        )
        self._reason: StopReason | None = None
        self._reason_lock = threading.Lock()
        self._timer: threading.Timer | None = None
        self._thread: threading.Thread | None = None

    # -- control -----------------------------------------------------------

    def cancel(self, reason: StopReason = StopReason.CANCEL) -> bool:
        """Request cooperative stop.  Idempotent; first reason wins."""
        with self._reason_lock:
            if self.cancel_event.is_set():
                return False
            self._reason = reason
        self.cancel_event.set()
        if self._timer is not None:
            self._timer.cancel()
        return True

    @property
    def stop_reason(self) -> StopReason | None:
        with self._reason_lock:
            return self._reason

    @property
    def finished(self) -> bool:
        return self.done.is_set()

    def wait(self, timeout: float | None = None) -> GroupReport:
        """Wait for the feedback loop to finish and return its live report."""
        self.done.wait(timeout)
        return self.report

    def _start_watchdog(self) -> None:
        if self.spec.timeout is not None:
            self._timer = threading.Timer(self.spec.timeout, self._fire_timeout)
            self._timer.daemon = True
            self._timer.name = f"pd-timeout-{self.group_id}"
            self._timer.start()

    def _fire_timeout(self) -> None:
        log.info("group %s external timeout fired", self.group_id)
        self.cancel(StopReason.TIMEOUT)


class Executor:
    """Runs multiple :class:`GroupSpec` groups against shared resources."""

    def __init__(
        self,
        workdir: str | Path,
        *,
        buffer_capacity: int = 4,
        io: BackgroundIO | None = None,
        node_runner: NodeRunner | None = None,
        io_workers: int = 1,
        node_workers: int | None = None,
        name: str = "pointwise-executor",
    ):
        self.name = name
        self.workdir = Path(workdir)
        self.workdir.mkdir(parents=True, exist_ok=True)

        self.buffer = BoundedBuffer(buffer_capacity, name=f"{name}-buffer")
        self.io: BackgroundIO = (
            io if io is not None else ThreadedDiskIO(self.workdir, workers=io_workers)
        )
        self._io_owned = io is None
        self.node_runner: NodeRunner = (
            node_runner
            if node_runner is not None
            else ThreadPoolNodeRunner(max_workers=node_workers)
        )
        self._nodes_owned = node_runner is None

        # Single lock serializes round-state transitions and receipt
        # reconciliation so a receipt can never publish an aborted round.
        self._lock = threading.RLock()
        self._handles: dict[str, GroupHandle] = {}
        self._runtimes: dict[str, RoundRuntime] = {}
        self._tickets: dict[str, TicketRecord] = {}
        self._threads: list[threading.Thread] = []
        self._stopped = threading.Event()
        self._closed = False
        self._shutdown_done = False

    # -- lifecycle ---------------------------------------------------------

    def submit(self, spec: GroupSpec) -> GroupHandle:
        with self._lock:
            if self._closed:
                raise DeliveryError("executor has been shut down; cannot submit groups")
            if spec.group_id in self._handles:
                raise DeliveryError(f"group {spec.group_id!r} already submitted to this executor")
            handle = GroupHandle(spec)
            self._handles[spec.group_id] = handle
            thread = threading.Thread(
                target=self._run_group,
                args=(handle,),
                name=f"pd-group-{spec.group_id}",
                daemon=True,
            )
            handle._thread = thread
            self._threads.append(thread)
        handle._start_watchdog()
        thread.start()
        return handle

    def run_all(
        self, specs: list[GroupSpec], wait_timeout: float | None = None
    ) -> dict[str, GroupReport]:
        handles = [self.submit(spec) for spec in specs]
        return self.wait_all(timeout=wait_timeout, handles=handles)

    def wait_all(
        self,
        timeout: float | None = None,
        handles: list[GroupHandle] | None = None,
    ) -> dict[str, GroupReport]:
        targets = handles if handles is not None else list(self._handles.values())
        deadline = None if timeout is None else time.monotonic() + timeout
        for handle in targets:
            remaining = None
            if deadline is not None:
                remaining = max(0.0, deadline - time.monotonic())
            handle.done.wait(remaining)
        return {h.group_id: h.report for h in targets}

    def stop(self, reason: StopReason = StopReason.SHUTDOWN) -> None:
        """Stop every group and permanently forbid new buffer allocations."""
        self._stopped.set()
        self.buffer.close()  # structural guard: no next-round grants after stop
        with self._lock:
            handles = list(self._handles.values())
        for handle in handles:
            handle.cancel(reason)

    def shutdown(self, wait: bool = True) -> None:
        """Stop groups, join group threads and drain/close I/O and nodes."""
        with self._lock:
            if self._shutdown_done:
                return
            self._shutdown_done = True
            self._closed = True
        self.stop()
        if wait:
            for thread in self._threads:
                thread.join(timeout=30.0)
                if thread.is_alive():
                    log.warning("group thread %s did not exit within 30s", thread.name)
        self.node_runner.shutdown(wait=wait)
        self.io.shutdown(wait=wait)

    def __enter__(self) -> "Executor":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.shutdown(wait=True)

    # -- inspection --------------------------------------------------------

    def handle(self, group_id: str) -> GroupHandle:
        with self._lock:
            return self._handles[group_id]

    def round_runtime(self, group_id: str, round_: int) -> RoundRuntime | None:
        with self._lock:
            runtime = self._runtimes.get(group_id)
            return runtime and runtime.rounds.get(round_)  # type: ignore[attr-defined]

    def pending_tickets(self, group_id: str | None = None) -> list[TicketRecord]:
        with self._lock:
            records = list(self._tickets.values())
        if group_id is not None:
            records = [r for r in records if r.owner.group == group_id]
        return [r for r in records if not r.handled]

    # -- group feedback loop ----------------------------------------------

    def _run_group(self, handle: GroupHandle) -> None:
        spec = handle.spec
        report = handle.report
        report.started_at = time.monotonic()
        runtime = _GroupRuntime()
        with self._lock:
            self._runtimes[spec.group_id] = runtime

        terminal = GroupStatus.FAILED
        terminal_error: str | None = None
        lease: BufferLease | None = None

        try:
            feedback: Any = spec.initial
            for round_ in range(1, spec.max_rounds + 1):
                # Gate 1: never start a next round once this group is stopped.
                if handle.cancel_event.is_set():
                    terminal = self._status_for_reason(handle.stop_reason)
                    terminal_error = (
                        f"stopped before allocating round {round_} resources"
                    )
                    break

                ctx = RoundContext(
                    group_id=spec.group_id,
                    round=round_,
                    run_id=handle.run_id,
                    feedback=feedback,
                    cancel_event=handle.cancel_event,
                )
                rs = RoundRuntime(owner=ctx.owner)
                runtime.rounds[round_] = rs
                report.rounds_run = round_

                # Gate 2: the finite shared buffer.  acquire itself refuses
                # grants while the cancel event / closed latch is set.
                try:
                    lease = self.buffer.acquire(
                        rs.owner,
                        slots=spec.buffer_slots,
                        cancel_event=handle.cancel_event,
                    )
                except AllocationDenied as exc:
                    rs.mark_aborted(f"allocation denied: {exc}")
                    self._abort_round(rs)
                    terminal = self._status_for_reason(handle.stop_reason)
                    terminal_error = str(exc)
                    break

                report.leases_granted += 1
                rs.lease = lease

                try:
                    tasks = [
                        NodeTask(
                            group_id=spec.group_id,
                            round=round_,
                            node_index=i,
                            run_id=handle.run_id,
                            feedback=feedback,
                            cancel_event=handle.cancel_event,
                        )
                        for i in range(max(1, spec.node_count))
                    ]

                    # Fan out; partial node failures are collected, not raised
                    # by the runner.
                    outcomes = self.node_runner.run(tasks, spec.node_fn)

                    failures: list[NodeFailure] = []
                    values_by_index: dict[int, Any] = {}
                    for outcome in outcomes:
                        if outcome.ok:
                            values_by_index[outcome.node_index] = outcome.value
                            # Spill each successful node's temp value to the
                            # background I/O layer immediately after collection;
                            # the receipt may arrive much later.
                            if spec.persist_node_values:
                                self._spawn_write(
                                    rs,
                                    f"node-{outcome.node_index}",
                                    _encode_value(outcome.value),
                                )
                        else:
                            failures.append(
                                NodeFailure(
                                    outcome.node_index,
                                    outcome.error or RuntimeError("node failed"),
                                )
                            )

                    if failures:
                        # Cancellation observed inside a blocked node is a stop,
                        # not a partial node failure (the gate cooperates with
                        # the same cancel event).
                        if handle.cancel_event.is_set():
                            raise GroupStopped(
                                f"group {spec.group_id} stopped during node fan-out "
                                f"in round {round_}"
                            )
                        raise NodeBatchError(failures)

                    values = [values_by_index[i] for i in range(len(tasks))]
                    decision = spec.reduce_fn(ctx, values)
                    if not isinstance(decision, RoundDecision):
                        raise TypeError(
                            f"reduce_fn for {spec.group_id!r} must return RoundDecision, "
                            f"got {type(decision).__name__}"
                        )

                    rs.value = decision.value
                    if spec.persist_round_value:
                        self._spawn_write(
                            rs, "round", _encode_value(decision.value)
                        )

                    # Feedback edge: this round's value becomes next round's input.
                    feedback = decision.value
                    report.rounds_committed = round_

                    if decision.converged:
                        report.final_value = decision.value
                        rs.mark_succeeded()
                        terminal = GroupStatus.CONVERGED
                        break

                    if round_ >= spec.max_rounds:
                        report.final_value = decision.value
                        rs.mark_succeeded()
                        terminal = GroupStatus.MAX_ROUNDS
                        break

                except GroupStopped as exc:
                    # Cooperative cancellation observed inside user code.
                    rs.mark_aborted(f"cooperative stop: {exc}")
                    self._abort_round(rs)
                    terminal = self._status_for_reason(handle.stop_reason)
                    terminal_error = str(exc)
                    break
                except NodeBatchError as exc:
                    rs.mark_aborted(f"node failure: {exc}")
                    self._abort_round(rs)
                    terminal = GroupStatus.FAILED
                    terminal_error = "; ".join(
                        f"node {f.node_index}: {f.error!r}" for f in exc.failures
                    )
                    report.error = terminal_error
                    break
                except Exception as exc:  # user callback / reduction bug
                    rs.mark_aborted(f"callback error: {exc!r}")
                    self._abort_round(rs)
                    terminal = GroupStatus.FAILED
                    terminal_error = repr(exc)
                    report.error = terminal_error
                    log.exception(
                        "group %s round %d failed", spec.group_id, round_
                    )
                    break
                finally:
                    # Buffer slot is returned as soon as round compute ends;
                    # pending I/O receipts do not hold buffer resources.
                    if lease is not None:
                        if lease.release():
                            report.leases_released += 1
                        lease = None
        except Exception as exc:  # last-resort: never let a group thread die silently
            terminal = GroupStatus.FAILED
            terminal_error = f"worker crash: {exc!r}"
            report.error = terminal_error
            log.exception("group %s worker crashed", spec.group_id)
        finally:
            if lease is not None and lease.release():
                report.leases_released += 1
            if handle._timer is not None:
                handle._timer.cancel()
            report.status = terminal
            report.stop_reason = (
                handle.stop_reason.value if handle.stop_reason is not None else None
            )
            report.error = report.error or terminal_error
            report.duration_s = time.monotonic() - report.started_at
            runtime.terminal = terminal
            handle.done.set()

    @staticmethod
    def _status_for_reason(reason: StopReason | None) -> str:
        if reason == StopReason.TIMEOUT:
            return GroupStatus.TIMEOUT
        if reason == StopReason.SHUTDOWN:
            return GroupStatus.CANCELED
        return GroupStatus.CANCELED

    # -- background I/O + ownership-scoped reconciliation ---------------

    def _spawn_write(
        self, rs: RoundRuntime, kind: str, data: bytes
    ) -> WriteTicket:
        ticket = self.io.write_temp(rs.owner, kind, data)
        record = TicketRecord(
            ticket=ticket,
            owner=rs.owner,
            path=ticket.path,
            kind=kind,
            round_state=rs,
        )
        with self._lock:
            self._tickets[ticket.ticket_id] = record
            rs.ticket_ids.append(ticket.ticket_id)
            handle = self._handles.get(rs.owner.group)
            if handle is not None:
                handle.report.files_written += 1
        ticket.add_done_callback(self._on_write_receipt)
        return ticket

    def _on_write_receipt(self, ticket: WriteTicket) -> None:
        """Reconcile one completed background write.

        Runs on the I/O thread (or the test thread for ScriptedDiskIO).  The
        whole decision plus the filesystem mutation happens under ``_lock`` so
        it is atomic with respect to :meth:`_abort_round`.
        """
        try:
            ticket.result()
            write_error: BaseException | None = None
        except Exception as exc:  # the write itself failed
            write_error = exc

        with self._lock:
            record = self._tickets.get(ticket.ticket_id)
            if record is None or record.handled:
                return
            record.handled = True
            rs = record.round_state
            handle = self._handles.get(ticket.owner.group)
            report = handle.report if handle is not None else None
            aborted = rs.status == RoundStatus.ABORTED

            if aborted or write_error is not None:
                # Late receipt for a stopped/failed round (or a failed write):
                # reclaim THIS ticket's exact tagged file, and nothing else.
                try:
                    self._delete_owned(record.path, record.owner)
                except OwnershipError as exc:
                    log.error("refused unsafe cleanup: %s", exc)
                record.disposition = "cleanup"
                rs.cleaned_paths.append(str(record.path))
                if report is not None:
                    report.files_cleaned += 1
                    report.cleaned_paths.append(str(record.path))
            else:
                # Live/succeeded round: publish the temp value atomically.
                try:
                    final_path = self._publish_temp(record.path)
                except OSError as exc:
                    log.exception("publish failed for %s", ticket.ticket_id)
                    record.disposition = "cleanup"
                    if report is not None:
                        report.files_cleaned += 1
                        report.cleaned_paths.append(str(record.path))
                    rs.cleaned_paths.append(str(record.path))
                else:
                    record.disposition = "publish"
                    record.artifact_path = final_path
                    rs.delivered_paths.append(str(final_path))
                    if report is not None:
                        report.files_delivered += 1
                        report.delivered_paths.append(str(final_path))

    def _abort_round(self, rs: RoundRuntime) -> None:
        """Mark a round aborted and reclaim any receipt already settled.

        Tickets whose receipts are still pending are left to
        :meth:`_on_write_receipt`; when their late receipt arrives they see
        ``ABORTED`` and clean their own tagged file.  Records whose receipt
        already published a ``.val`` while the round looked alive are reclaimed
        here, still scoped to this round's directory.
        """
        with self._lock:
            if rs.status == RoundStatus.ABORTED:
                return
            rs.status = RoundStatus.ABORTED
            handle = self._handles.get(rs.owner.group)
            report = handle.report if handle is not None else None

            for ticket_id in list(rs.ticket_ids):
                record = self._tickets.get(ticket_id)
                if record is None or not record.handled:
                    continue  # pending: the receipt callback will clean up
                if record.disposition == "publish":
                    artifact = record.artifact_path or record.path.with_suffix(".val")
                    try:
                        self._delete_owned(artifact, record.owner)
                    except OwnershipError as exc:
                        log.error("refused unsafe abort cleanup: %s", exc)
                    record.disposition = "cleanup"
                    if report is not None:
                        if str(artifact) in report.delivered_paths:
                            report.delivered_paths.remove(str(artifact))
                        report.files_delivered = max(0, report.files_delivered - 1)
                        report.files_cleaned += 1
                        report.cleaned_paths.append(str(artifact))
                    if str(artifact) in rs.delivered_paths:
                        rs.delivered_paths.remove(str(artifact))
                    rs.cleaned_paths.append(str(artifact))
                elif record.disposition == "cleanup":
                    # Already removed by the receipt callback.
                    continue

    # -- scoped filesystem helpers ---------------------------------------

    def _scope_dir(self, owner: GroupRound) -> Path:
        return self.workdir / safe_segment(owner.group) / f"r{owner.round}"

    def _delete_owned(self, path: Path, owner: GroupRound) -> None:
        """Delete ``path`` only if it resolves inside ``owner``'s round scope."""
        scope = self._scope_dir(owner)
        target = Path(path)
        try:
            resolved = target.resolve(strict=False)
            scope_resolved = scope.resolve(strict=False)
        except OSError:
            resolved = target.absolute()
            scope_resolved = scope.absolute()
        if resolved != scope_resolved and scope_resolved not in resolved.parents:
            raise OwnershipError(
                f"refusing to delete {resolved}: outside owner scope {scope_resolved} "
                f"(owner={owner.scope_rel})"
            )
        try:
            if resolved.is_symlink() or resolved.is_file():
                resolved.unlink()
        except FileNotFoundError:
            pass

    @staticmethod
    def _publish_temp(tmp_path: Path) -> Path:
        final_path = tmp_path.with_suffix(".val")
        os.replace(tmp_path, final_path)
        return final_path


class _GroupRuntime:
    def __init__(self) -> None:
        self.rounds: dict[int, RoundRuntime] = {}
        self.terminal: str | None = None


def _encode_value(value: Any) -> bytes:
    """JSON-encode a round value; fall back to ``repr`` for exotic objects."""
    return json.dumps(value, default=repr, sort_keys=True, ensure_ascii=False).encode(
        "utf-8"
    )


def execute_groups(
    workdir: str | Path,
    specs: list[GroupSpec],
    *,
    buffer_capacity: int = 4,
    wait_timeout: float | None = None,
    io: BackgroundIO | None = None,
    node_runner: NodeRunner | None = None,
) -> tuple[dict[str, GroupReport], Executor]:
    """Convenience: submit all groups, wait for them, return reports + executor.

    The executor is **not** shut down so callers can still deliver late I/O
    receipts and inspect ownership state; use ``with Executor(...)`` or call
    :meth:`Executor.shutdown` when done.
    """
    executor = Executor(
        workdir,
        buffer_capacity=buffer_capacity,
        io=io,
        node_runner=node_runner,
    )
    reports = executor.run_all(specs, wait_timeout=wait_timeout)
    return reports, executor
