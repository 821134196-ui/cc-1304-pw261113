"""Tests for the finite shared buffer: accounting, back-pressure, and the
hard rule that a stopping/closed run can never receive a new allocation."""
from __future__ import annotations

import threading
import unittest

from pointwise_delivery.buffer import BoundedBuffer
from pointwise_delivery.model import AllocationDenied, GroupRound


def owner(group: str, round_: int, run: str = "run-1") -> GroupRound:
    return GroupRound(group=group, round=round_, run_id=run)


class BoundedBufferTests(unittest.TestCase):
    def test_capacity_and_idempotent_release(self) -> None:
        buf = BoundedBuffer(capacity=3)
        lease = buf.acquire(owner("g", 1), slots=2)
        self.assertEqual(buf.used, 2)
        self.assertEqual(buf.capacity, 3)
        self.assertFalse(lease.released)
        self.assertTrue(lease.release())
        self.assertFalse(lease.release(), "second release must be a no-op")
        self.assertEqual(buf.used, 0)

        with buf.acquire(owner("g", 2), slots=3) as lease2:
            self.assertEqual(buf.used, 3)
            self.assertEqual(lease2.owner.round, 2)
        self.assertEqual(buf.used, 0)

    def test_oversized_request_is_denied(self) -> None:
        buf = BoundedBuffer(capacity=2)
        with self.assertRaises(AllocationDenied):
            buf.acquire(owner("g", 1), slots=3)

    def test_acquire_blocks_then_grants_after_release(self) -> None:
        buf = BoundedBuffer(capacity=1)
        held = buf.acquire(owner("holder", 1))
        result: dict[str, object] = {}

        def waiter() -> None:
            try:
                lease = buf.acquire(owner("waiter", 1), timeout=5.0)
            except Exception as exc:  # pragma: no cover - asserted below
                result["error"] = exc
            else:
                result["lease"] = lease

        thread = threading.Thread(target=waiter)
        thread.start()
        self._wait_for(lambda: buf.waiting == 1)
        self.assertEqual(buf.used, 1)
        self.assertEqual(buf.used_by("waiter"), 0)

        held.release()
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive())
        self.assertNotIn("error", result)
        lease = result["lease"]
        assert isinstance(lease, object)
        self.assertEqual(buf.used_by("waiter"), 1)
        lease.release()
        self.assertEqual(buf.used, 0)

    def test_canceled_owner_is_refused_even_with_free_slots(self) -> None:
        buf = BoundedBuffer(capacity=4)
        cancel = threading.Event()
        cancel.set()
        with self.assertRaises(AllocationDenied):
            buf.acquire(owner("stopped-group", 3), cancel_event=cancel)
        # No ledger entry may exist for the refused next round.
        self.assertEqual(buf.grants_for("stopped-group"), [])

    def test_cancel_wakes_a_blocked_waiter(self) -> None:
        buf = BoundedBuffer(capacity=1)
        held = buf.acquire(owner("holder", 1))
        cancel = threading.Event()
        errors: list[BaseException] = []

        def waiter() -> None:
            try:
                buf.acquire(owner("late-group", 2), cancel_event=cancel, timeout=10)
            except AllocationDenied as exc:
                errors.append(exc)

        thread = threading.Thread(target=waiter)
        thread.start()
        self._wait_for(lambda: buf.waiting == 1)
        cancel.set()
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(len(errors), 1)
        self.assertIn("stopped", str(errors[0]))
        # The holder's slot is unaffected and still owned.
        self.assertEqual(buf.used, 1)
        held.release()

    def test_close_refuses_all_future_allocations(self) -> None:
        buf = BoundedBuffer(capacity=2)
        buf.close()
        self.assertTrue(buf.closed)
        with self.assertRaises(AllocationDenied):
            buf.acquire(owner("any", 1))

    def test_close_wakes_blocked_waiters(self) -> None:
        buf = BoundedBuffer(capacity=1)
        held = buf.acquire(owner("holder", 1))
        errors: list[BaseException] = []

        def waiter() -> None:
            try:
                buf.acquire(owner("waiter", 1))
            except AllocationDenied as exc:
                errors.append(exc)

        thread = threading.Thread(target=waiter)
        thread.start()
        self._wait_for(lambda: buf.waiting == 1)
        buf.close()
        thread.join(timeout=5)
        self.assertFalse(thread.is_alive())
        self.assertEqual(len(errors), 1)
        held.release()

    def test_ledger_is_owner_tagged_and_complete(self) -> None:
        buf = BoundedBuffer(capacity=3)
        l1 = buf.acquire(owner("alpha", 1), slots=1)
        l2 = buf.acquire(owner("beta", 1), slots=1)
        l3 = buf.acquire(owner("alpha", 2), slots=1)
        l1.release()
        l2.release()
        l3.release()

        alpha_grants = buf.grants_for("alpha")
        self.assertEqual([(g.owner.round, g.slots) for g in alpha_grants], [(1, 1), (2, 1)])
        self.assertEqual([g.owner.group for g in buf.ledger], ["alpha", "beta", "alpha"])
        self.assertEqual(buf.outstanding_leases(), [])
        self.assertEqual(buf.used, 0)

    @staticmethod
    def _wait_for(predicate, timeout: float = 5.0) -> None:
        deadline = threading.Event()
        import time

        end = time.monotonic() + timeout
        while time.monotonic() < end:
            if predicate():
                return
            time.sleep(0.01)
        raise AssertionError("condition not reached")


if __name__ == "__main__":
    unittest.main()
