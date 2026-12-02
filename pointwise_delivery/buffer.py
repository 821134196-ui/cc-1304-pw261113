"""Finite shared buffer: a bounded, ownership-tracked slot pool.

Multiple groups (and their rounds) acquire slots from one
:class:`BoundedBuffer`.  Acquisition is blocking under back-pressure but is
always interruptible by the owner's cancellation event and by
:meth:`BoundedBuffer.close` -- once the executor is stopping, **no next-round
allocation is ever granted**, even if slots are free.

Every grant is recorded in an append-only :attr:`BoundedBuffer.ledger` with
its :class:`~pointwise_delivery.model.GroupRound` owner, so tests can prove
which group/round held which resource and that a stopped group never received
a grant for a later round.
"""
from __future__ import annotations

import threading
import time
from dataclasses import dataclass, field
from typing import Optional

from .model import AllocationDenied, GroupRound


@dataclass(frozen=True)
class Grant:
    """One buffer allocation, tagged with its owner."""

    grant_id: int
    owner: GroupRound
    slots: int
    acquired_monotonic: float


class BufferLease:
    """A held buffer lease.  ``release`` is idempotent and returns the slots
    to the pool exactly once."""

    __slots__ = ("_buffer", "grant", "_released", "_lock")

    def __init__(self, buffer: "BoundedBuffer", grant: Grant):
        self._buffer = buffer
        self.grant = grant
        self._released = False
        self._lock = threading.Lock()

    @property
    def owner(self) -> GroupRound:
        return self.grant.owner

    @property
    def released(self) -> bool:
        with self._lock:
            return self._released

    def release(self) -> bool:
        """Return the leased slots.  Returns True iff this call released."""
        with self._lock:
            if self._released:
                return False
            self._released = True
        return self._buffer._return_slots(self.grant)

    def __enter__(self) -> "BufferLease":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.release()

    def __repr__(self) -> str:
        state = "released" if self.released else "held"
        return f"<BufferLease {self.grant.grant_id} {self.grant.owner.scope_rel} {state}>"


class BoundedBuffer:
    """A counting semaphore with owner tags, a ledger and a closed latch."""

    def __init__(self, capacity: int, name: str = "shared-buffer"):
        if not isinstance(capacity, int) or capacity < 1:
            raise ValueError("capacity must be a positive int")
        self.name = name
        self._capacity = capacity
        self._used = 0
        self._next_grant_id = 1
        self._closed = False
        self._waiters = 0
        self._cond = threading.Condition(threading.Lock())
        self.ledger: list[Grant] = []
        self._active: dict[int, BufferLease] = {}

    # -- introspection -----------------------------------------------------

    @property
    def capacity(self) -> int:
        return self._capacity

    @property
    def used(self) -> int:
        with self._cond:
            return self._used

    @property
    def waiting(self) -> int:
        with self._cond:
            return self._waiters

    @property
    def closed(self) -> bool:
        with self._cond:
            return self._closed

    def outstanding_leases(self) -> list[BufferLease]:
        with self._cond:
            return list(self._active.values())

    def grants_for(self, group: str) -> list[Grant]:
        with self._cond:
            return [g for g in self.ledger if g.owner.group == group]

    def used_by(self, group: str) -> int:
        with self._cond:
            return sum(
                lease.grant.slots
                for lease in self._active.values()
                if lease.owner.group == group
            )

    # -- allocation -------------------------------------------------------

    def acquire(
        self,
        owner: GroupRound,
        slots: int = 1,
        cancel_event: Optional[threading.Event] = None,
        timeout: Optional[float] = None,
        poll_interval: float = 0.02,
    ) -> BufferLease:
        """Allocate ``slots`` for ``owner``.

        Raises :class:`AllocationDenied` immediately if the buffer is closed
        or ``cancel_event`` is already set; while waiting, the stop signals
        are re-checked on every poll tick so a cancellation wakes the waiter
        promptly.  A finite ``timeout`` (seconds) raises
        :class:`AllocationDenied` when no slot becomes available in time.
        """
        if slots < 1:
            raise ValueError("slots must be >= 1")
        if slots > self._capacity:
            raise AllocationDenied(
                f"{owner.scope_rel}: requested {slots} slots but capacity is {self._capacity}"
            )

        deadline = None if timeout is None else time.monotonic() + timeout
        with self._cond:
            self._waiters += 1
            try:
                while True:
                    if self._closed:
                        raise AllocationDenied(
                            f"buffer {self.name!r} closed: no allocation for {owner.scope_rel}"
                        )
                    if cancel_event is not None and cancel_event.is_set():
                        raise AllocationDenied(
                            f"owner {owner.scope_rel} stopped: next-round allocation forbidden"
                        )
                    if self._used + slots <= self._capacity:
                        grant = Grant(
                            grant_id=self._next_grant_id,
                            owner=owner,
                            slots=slots,
                            acquired_monotonic=time.monotonic(),
                        )
                        self._next_grant_id += 1
                        self._used += slots
                        lease = BufferLease(self, grant)
                        self._active[grant.grant_id] = lease
                        self.ledger.append(grant)
                        self._cond.notify_all()
                        return lease

                    if deadline is not None:
                        remaining = deadline - time.monotonic()
                        if remaining <= 0:
                            raise AllocationDenied(
                                f"timed out waiting for {slots} slot(s) for {owner.scope_rel}"
                            )
                        self._cond.wait(min(poll_interval, remaining))
                    else:
                        self._cond.wait(poll_interval)
            finally:
                self._waiters -= 1
                self._cond.notify_all()

    def close(self) -> None:
        """Permanently refuse every future allocation and wake all waiters."""
        with self._cond:
            self._closed = True
            self._cond.notify_all()

    # -- return ------------------------------------------------------------

    def _return_slots(self, grant: Grant) -> bool:
        with self._cond:
            if grant.grant_id not in self._active:
                # Already returned (should not happen because release is
                # idempotent per lease, but stay defensive).
                return False
            self._active.pop(grant.grant_id, None)
            self._used -= grant.slots
            if self._used < 0:  # pragma: no cover - invariant guard
                self._used = 0
            self._cond.notify_all()
            return True
