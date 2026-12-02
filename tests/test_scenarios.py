"""Controllable-order scenario tests.

Three required demonstrations, each with scripted node completion order and
scripted I/O receipt order:

1. ``test_early_convergence_...``  -- one group converges early; its next round
   is never allocated; a sibling keeps running; late receipts publish values
   in the order the test chooses.
2. ``test_external_timeout_...``  -- a real per-group deadline fires while a
   round's temp values are still landing; late receipts clean ONLY that
   group/round's tagged files (earlier rounds, sibling groups and unrelated
   decoys survive).
3. ``test_partial_node_failure_...`` -- one node of a 3-node fan-out crashes
   after the successful nodes have produced temp values; the failed round's
   late receipts reclaim exactly its files; healthy groups (and even a group
   submitted afterwards) finish with correct final values.

Plus a direct ownership-scope guard test and executor lifecycle tests.
"""
from __future__ import annotations

import json
import tempfile
import unittest
from pathlib import Path

from pointwise_delivery import (
    Executor,
    GroupSpec,
    GroupStatus,
    OwnershipError,
    StopReason,
)
from pointwise_delivery.model import GroupRound, RoundDecision
from pointwise_delivery.testing import (
    ControlledNodeScript,
    Gate,
    RoundGate,
    ScriptedDiskIO,
    relative_files,
    wait_until,
)


def iterative_reduce(converge_round: int):
    """Feedback reducer: the single node value becomes next round's feedback;
    convergence is declared at ``converge_round``."""

    def reduce_fn(ctx, values):
        return RoundDecision(value=values[0], converged=ctx.round >= converge_round)

    return reduce_fn


class Harness:
    """Temp workdir + scripted I/O + scripted node gates + live Executor."""

    def __init__(self, capacity: int = 2):
        self._tmp = tempfile.TemporaryDirectory(prefix="pd-scn-")
        self.root = Path(self._tmp.name) / "data"
        self.io = ScriptedDiskIO(self.root)
        self.script = ControlledNodeScript(default=self._default_node)
        self.executor = Executor(
            self.root, buffer_capacity=capacity, io=self.io, name="scn"
        )

    @staticmethod
    def _default_node(task):
        # Deterministic feedback iteration: value = previous + 2.
        return (task.feedback or 0) + 2

    def spec(self, group_id, reduce_fn, *, node_count=1, max_rounds=10,
              timeout=None, buffer_slots=1, **kwargs) -> GroupSpec:
        return GroupSpec(
            group_id=group_id,
            node_fn=self.script.node_fn,
            reduce_fn=reduce_fn,
            initial=0,
            node_count=node_count,
            max_rounds=max_rounds,
            timeout=timeout,
            buffer_slots=buffer_slots,
            **kwargs,
        )

    def close(self) -> None:
        self.executor.shutdown(wait=True)
        self._tmp.cleanup()


class EarlyExitScenarioTests(unittest.TestCase):
    def setUp(self) -> None:
        self.h = Harness(capacity=2)
        self.addCleanup(self.h.close)

    def test_early_convergence_scripts_order_and_sibling_completes(self) -> None:
        h = self.h

        # Early group, round 2: two gated nodes with scripted values 40/60.
        e2_node0 = h.script.gate("early", 2, 0).succeed(40)
        e2_node1 = h.script.gate("early", 2, 1).succeed(60)

        def early_reduce(ctx, values):
            total = sum(values)
            if ctx.round == 2:
                return RoundDecision(value=total, converged=total >= 100)
            return RoundDecision(value=total, converged=False)

        early = h.spec("early", early_reduce, node_count=2, max_rounds=8)
        steady = h.spec("steady", iterative_reduce(3), max_rounds=5)

        # Steady's r1/r2 nodes are gated so the test controls interleaving.
        s1 = h.script.gate("steady", 1, 0)
        s2 = h.script.gate("steady", 2, 0)

        h.executor.submit(early)
        h.executor.submit(steady)

        # Both groups reach gated rounds while holding one slot each.
        e2_node0.wait_entered()
        e2_node1.wait_entered()
        s1.wait_entered()
        wait_until(lambda: h.executor.buffer.used == 2, message="both slots occupied")
        self.assertEqual(h.executor.buffer.waiting, 0)

        # Ordering step A: steady r1 completes first (value 2), moves to r2.
        s1.resolve_and_open(value=2)
        self.assertTrue(s1.finished.wait(5))
        s2.wait_entered()
        wait_until(lambda: h.executor.buffer.used == 2, message="steady reacquired slot")

        # Ordering step B: early r2 node 1 finishes before node 0.
        e2_node1.open()
        self.assertTrue(e2_node1.finished.wait(5))
        self.assertFalse(
            e2_node0.finished.wait(0.15), "node 0 must still be blocked"
        )
        e2_node0.open()
        self.assertTrue(e2_node0.finished.wait(5))

        early_report = h.executor.handle("early").wait(timeout=10)
        self.assertEqual(early_report.status, GroupStatus.CONVERGED)
        self.assertEqual(early_report.final_value, 100)
        self.assertEqual(early_report.rounds_run, 2)
        self.assertEqual(early_report.rounds_committed, 2)

        # Steady is still parked at its r2 gate; release it -> r2=4, r3=6.
        s2.resolve_and_open(value=4)
        steady_report = h.executor.handle("steady").wait(timeout=10)
        self.assertEqual(steady_report.status, GroupStatus.CONVERGED)
        self.assertEqual(steady_report.final_value, 6)
        self.assertEqual(steady_report.rounds_run, 3)

        # ---- Resource ownership: ledger proves which rounds got slots ----
        buf = h.executor.buffer
        self.assertEqual(buf.used, 0)
        self.assertEqual(buf.outstanding_leases(), [])
        self.assertEqual(
            [g.owner.round for g in buf.grants_for("early")],
            [1, 2],
            "early convergence must forbid a round-3 allocation",
        )
        self.assertEqual(
            [g.owner.round for g in buf.grants_for("steady")], [1, 2, 3]
        )
        self.assertEqual(early_report.leases_granted, 2)
        self.assertEqual(early_report.leases_released, 2)
        self.assertEqual(steady_report.leases_granted, 3)
        self.assertEqual(steady_report.leases_released, 3)

        # ---- Controlled receipt order for the converged round's temps ----
        early_r2 = h.io.pending_for("early", 2)
        self.assertEqual([t.kind for t in early_r2], ["node-0", "node-1", "round"])
        # Deliver aggregate receipt first, then node-1, then node-0.
        ordered = [early_r2[2], early_r2[1], early_r2[0]]
        for ticket in ordered:
            h.io.deliver(ticket)
        self.assertEqual(
            h.io.delivered_ids[-3:], [t.ticket_id for t in ordered],
            "receipts must be processed in the scripted order",
        )

        r2_dir = h.root / "early" / "r2"
        self.assertEqual(list(r2_dir.glob("*.tmp")), [])
        published = {p.name for p in r2_dir.glob("*.val")}
        self.assertEqual(len(published), 3)
        round_artifact = next(p for p in r2_dir.glob("*.round.val"))
        self.assertEqual(json.loads(round_artifact.read_text()), 100)
        node_values = {
            json.loads(p.read_text())
            for p in r2_dir.glob("*.node-*.val")
        }
        self.assertEqual(node_values, {40, 60})

        # Settle every remaining receipt (early r1 + all steady rounds).
        h.io.deliver_all()
        all_files = relative_files(h.root)
        self.assertEqual(len(all_files), 12, "6 early tickets + 6 steady tickets")
        self.assertTrue(all(f.endswith(".val") for f in all_files))
        self.assertEqual(h.io.pending(), [])

        # Receipt accounting and ownership scoping on the live reports.
        self.assertEqual(early_report.files_written, 6)
        self.assertEqual(early_report.files_delivered, 6)
        self.assertEqual(early_report.files_cleaned, 0)
        self.assertEqual(steady_report.files_delivered, 6)
        self.assertTrue(
            all("/early/" in p or p.startswith(str(h.root / "early"))
                for p in early_report.delivered_paths)
        )
        self.assertTrue(
            all("steady" in p for p in steady_report.delivered_paths)
        )

        # The feedback value of steady's final round is persisted too.
        steady_round_vals = list((h.root / "steady").rglob("*.round.val"))
        self.assertTrue(any(json.loads(p.read_text()) == 6 for p in steady_round_vals))


class ExternalTimeoutScenarioTests(unittest.TestCase):
    def setUp(self) -> None:
        self.h = Harness(capacity=2)
        self.addCleanup(self.h.close)

    def test_timeout_late_receipts_clean_only_own_group_round(self) -> None:
        h = self.h

        t_node0 = h.script.gate("timeout-g", 2, 0)
        t_node1 = h.script.gate("timeout-g", 2, 1)
        reduce_gate = RoundGate("timeout-g/r2/reduce")

        def timeout_reduce(ctx, values):
            if ctx.round == 2:
                # Parks until the external deadline cancels the group; the
                # gate cooperates via ctx.cancel_event.
                reduce_gate.block(ctx, values)
            return RoundDecision(value=sum(values), converged=False)

        timeout_spec = h.spec(
            "timeout-g", timeout_reduce, node_count=2, max_rounds=5, timeout=0.8
        )
        worker_spec = h.spec("worker", iterative_reduce(3), max_rounds=5)

        h.executor.submit(timeout_spec)
        h.executor.submit(worker_spec)

        # Script the r2 node completion order: node 1 (20) then node 0 (10).
        t_node0.wait_entered()
        t_node1.wait_entered()
        t_node1.resolve_and_open(value=20)
        self.assertTrue(t_node1.finished.wait(5))
        t_node0.resolve_and_open(value=10)
        self.assertTrue(t_node0.finished.wait(5))
        reduce_gate.wait_entered()

        # The sibling runs to completion on its own fast feedback loop while
        # timeout-g is parked in its r2 reduce gate; wait for it so its ticket
        # set is stable before snapshotting protected artifacts.
        worker_report = h.executor.handle("worker").wait(timeout=10)
        self.assertEqual(worker_report.status, GroupStatus.CONVERGED)
        self.assertEqual(worker_report.final_value, 6)
        worker_tickets = h.io.pending_for("worker")
        self.assertEqual(len(worker_tickets), 6)  # 3 rounds * (node + round)

        # Identify protected artifacts BEFORE the timeout unwinds anything.
        earlier_round_tickets = h.io.pending_for("timeout-g", 1)
        self.assertEqual(len(earlier_round_tickets), 3)  # 2 node values + round

        # Unrelated files that a naive directory-wide cleanup would delete.
        decoy_r2 = h.root / "timeout-g" / "r2" / "unowned-decoy.bin"
        decoy_r2.parent.mkdir(parents=True, exist_ok=True)
        decoy_r2.write_text("i am not a ticket")
        decoy_worker = h.root / "worker" / "r1" / "foreign-decoy.bin"
        decoy_worker.parent.mkdir(parents=True, exist_ok=True)
        decoy_worker.write_text("keep me")

        # The real external deadline fires (0.8s watchdog) and unwinds r2.
        timeout_report = h.executor.handle("timeout-g").wait(timeout=10)
        self.assertEqual(timeout_report.status, GroupStatus.TIMEOUT)
        self.assertEqual(timeout_report.stop_reason, StopReason.TIMEOUT.value)
        self.assertEqual(timeout_report.rounds_run, 2)
        self.assertEqual(timeout_report.rounds_committed, 1)
        self.assertIsNone(timeout_report.final_value)

        # No next-round allocation after the timeout; slots all returned.
        buf = h.executor.buffer
        self.assertEqual(buf.used, 0)
        self.assertEqual(
            [g.owner.round for g in buf.grants_for("timeout-g")], [1, 2]
        )
        self.assertEqual(
            timeout_report.leases_granted, timeout_report.leases_released, 2
        )

        # Late receipts for the aborted r2 arrive in reverse spawn order.
        r2_tickets = h.io.pending_for("timeout-g", 2)
        self.assertEqual(len(r2_tickets), 2)
        self.assertEqual([t.kind for t in r2_tickets], ["node-0", "node-1"])
        self.assertTrue(all(t.path.exists() for t in r2_tickets))

        before = set(relative_files(h.root))
        h.io.deliver(r2_tickets[1])  # node-1 receipt first
        self.assertFalse(r2_tickets[1].path.exists())
        self.assertTrue(
            r2_tickets[0].path.exists(), "other late temp waits for its own receipt"
        )
        h.io.deliver(r2_tickets[0])  # node-0 receipt
        after = set(relative_files(h.root))

        removed = before - after
        added = after - before
        expected_removed = {str(t.path.relative_to(h.root)) for t in r2_tickets}
        self.assertEqual(
            removed, expected_removed,
            "late receipts may remove exactly their own tagged files",
        )
        self.assertEqual(added, set(), "cleanup must not create/rename anything")

        # Accounting records the scoped cleanup.
        self.assertEqual(timeout_report.files_cleaned, 2)
        self.assertEqual(
            set(timeout_report.cleaned_paths), {str(t.path) for t in r2_tickets}
        )
        self.assertEqual(timeout_report.files_delivered, 0)

        # Everything outside timeout-g/r2 is untouched.
        self.assertTrue(all(t.path.exists() for t in earlier_round_tickets))
        self.assertTrue(all(t.path.exists() for t in worker_tickets))
        self.assertTrue(decoy_r2.exists())
        self.assertTrue(decoy_worker.exists())

        # Settle the protected receipts: committed rounds publish values.
        h.io.deliver_all()
        self.assertEqual(h.io.pending(), [])
        self.assertTrue(
            all(t.path.with_suffix(".val").exists() for t in earlier_round_tickets)
        )
        self.assertTrue(
            all(t.path.with_suffix(".val").exists() for t in worker_tickets)
        )
        self.assertTrue(decoy_r2.exists() and decoy_worker.exists())
        # The aborted round must never produce published values.
        self.assertEqual(list((h.root / "timeout-g" / "r2").glob("*.val")), [])
        # No ticket temp files remain anywhere (only the .bin decoys).
        self.assertEqual(
            [f for f in relative_files(h.root) if f.endswith(".tmp")], []
        )
        # The surviving sibling's final value is unaffected.
        self.assertEqual(worker_report.final_value, 6)
        worker_round_vals = list((h.root / "worker").rglob("*.round.val"))
        self.assertTrue(
            any(json.loads(p.read_text()) == 6 for p in worker_round_vals)
        )


class PartialNodeFailureScenarioTests(unittest.TestCase):
    def setUp(self) -> None:
        self.h = Harness(capacity=2)
        self.addCleanup(self.h.close)

    def test_partial_node_failure_scopes_cleanup_and_other_groups_run(self) -> None:
        h = self.h

        # 3-node fan-out in fragile's round 1; completion order is scripted.
        f_node0 = h.script.gate("fragile", 1, 0).succeed(100)
        f_node1 = h.script.gate("fragile", 1, 1)  # will fail
        f_node2 = h.script.gate("fragile", 1, 2).succeed(200)
        healthy_r1 = h.script.gate("healthy", 1, 0)

        fragile = h.spec(
            "fragile",
            lambda ctx, values: RoundDecision(sum(values), converged=False),
            node_count=3,
            max_rounds=4,
        )
        healthy = h.spec("healthy", iterative_reduce(2), max_rounds=4)

        h.executor.submit(fragile)
        h.executor.submit(healthy)

        f_node0.wait_entered()
        f_node1.wait_entered()
        f_node2.wait_entered()
        healthy_r1.wait_entered()
        wait_until(lambda: h.executor.buffer.used == 2, message="both rounds in flight")

        # Scripted order: node-2 succeeds first, node-0 second, node-1 crashes
        # last.  Successful nodes have already produced pending temp writes by
        # the time the batch error is raised (writes are spawned per outcome).
        f_node2.open()
        self.assertTrue(f_node2.finished.wait(5))
        self.assertFalse(f_node0.finished.wait(0.15))
        f_node0.open()
        self.assertTrue(f_node0.finished.wait(5))
        f_node1.resolve_and_open(error=RuntimeError("node-1 lost the shard"))
        self.assertTrue(f_node1.finished.wait(5))

        fragile_report = h.executor.handle("fragile").wait(timeout=10)
        self.assertEqual(fragile_report.status, GroupStatus.FAILED)
        self.assertIn("node 1", fragile_report.error or "")
        self.assertIn("node-1 lost the shard", fragile_report.error or "")
        self.assertIsNone(fragile_report.final_value)
        self.assertEqual(
            [g.owner.round for g in h.executor.buffer.grants_for("fragile")], [1],
            "failed group must not allocate round 2",
        )
        self.assertEqual(
            fragile_report.leases_granted, fragile_report.leases_released, 1
        )

        # The healthy sibling was parked at its r1 gate the whole time;
        # release it and let its feedback loop finish with value 4.
        healthy_r1.resolve_and_open(value=2)
        healthy_report = h.executor.handle("healthy").wait(timeout=10)
        self.assertEqual(healthy_report.status, GroupStatus.CONVERGED)
        self.assertEqual(healthy_report.final_value, 4)
        self.assertEqual(
            [g.owner.round for g in h.executor.buffer.grants_for("healthy")],
            [1, 2],
        )

        # Late receipts for the two successful nodes of the failed round.
        failed_round_tickets = h.io.pending_for("fragile", 1)
        self.assertEqual(
            [t.kind for t in failed_round_tickets], ["node-0", "node-2"]
        )
        before = set(relative_files(h.root))
        h.io.deliver(failed_round_tickets[1])  # node-2 receipt first
        h.io.deliver(failed_round_tickets[0])  # node-0 receipt second
        after = set(relative_files(h.root))
        expected = {str(t.path.relative_to(h.root)) for t in failed_round_tickets}
        self.assertEqual(before - after, expected)
        self.assertEqual(after - before, set())
        self.assertEqual(fragile_report.files_cleaned, 2)
        self.assertEqual(
            set(fragile_report.cleaned_paths), {str(t.path) for t in failed_round_tickets}
        )

        # The executor is still healthy: a brand-new group submitted after the
        # failure runs to completion and gets its own resources.
        late = h.spec("late-comer", iterative_reduce(1), max_rounds=3)
        late_report = h.executor.submit(late).wait(timeout=10)
        self.assertEqual(late_report.status, GroupStatus.CONVERGED)
        self.assertEqual(late_report.final_value, 2)

        h.io.deliver_all()
        self.assertEqual(h.io.pending(), [])

        # Failed group left no files behind; surviving groups published values.
        fragile_files = relative_files(h.root / "fragile")
        self.assertEqual(fragile_files, [])
        healthy_vals = list((h.root / "healthy").rglob("*.round.val"))
        self.assertTrue(any(json.loads(p.read_text()) == 4 for p in healthy_vals))
        late_vals = list((h.root / "late-comer").rglob("*.round.val"))
        self.assertTrue(any(json.loads(p.read_text()) == 2 for p in late_vals))
        self.assertEqual(h.executor.buffer.used, 0)


class OwnershipScopeGuardTests(unittest.TestCase):
    def test_delete_owned_only_inside_round_scope(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pd-scope-") as tmp:
            root = Path(tmp) / "data"
            io = ScriptedDiskIO(root)
            executor = Executor(root, buffer_capacity=1, io=io)
            try:
                owner = GroupRound(group="g", round=1, run_id="run-x")
                inside = owner.scope_dir(root) / "ticket.node-0.tmp"
                inside.parent.mkdir(parents=True, exist_ok=True)
                inside.write_bytes(b"temp")
                executor._delete_owned(inside, owner)
                self.assertFalse(inside.exists())

                outside = root / "g" / "r2" / "should-not-touch.tmp"
                outside.parent.mkdir(parents=True, exist_ok=True)
                outside.write_bytes(b"other round")
                with self.assertRaises(OwnershipError):
                    executor._delete_owned(outside, owner)
                self.assertTrue(outside.exists(), "guard must refuse cross-round deletion")

                escape = root.parent / "escape.tmp"
                escape.write_bytes(b"outside workdir")
                try:
                    with self.assertRaises(OwnershipError):
                        executor._delete_owned(escape, owner)
                    self.assertTrue(escape.exists())
                finally:
                    escape.unlink(missing_ok=True)
            finally:
                executor.shutdown()

    def test_group_ids_cannot_form_path_segments(self) -> None:
        from pointwise_delivery.model import safe_segment

        for evil in ["../../etc/passwd", "a/b", "..", ".", "x/../../y"]:
            segment = safe_segment(evil)
            self.assertNotIn("/", segment)
            self.assertNotEqual(segment, "..")
            self.assertNotEqual(segment, ".")


class ExecutorLifecycleTests(unittest.TestCase):
    def test_duplicate_submit_and_post_shutdown_submit_rejected(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pd-life-") as tmp:
            root = Path(tmp) / "data"
            with Executor(root, buffer_capacity=1) as executor:
                spec = GroupSpec(
                    "g",
                    lambda task: 1,
                    lambda ctx, vals: RoundDecision(vals[0], True),
                    max_rounds=1,
                )
                handle = executor.submit(spec)
                self.assertEqual(handle.wait(timeout=10).status, GroupStatus.CONVERGED)
                with self.assertRaises(Exception):
                    executor.submit(spec)
            with self.assertRaises(Exception):
                executor.submit(spec)

    def test_stop_denies_later_allocation_for_all_groups(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pd-stop-") as tmp:
            root = Path(tmp) / "data"
            executor = Executor(root, buffer_capacity=1)
            try:
                gate = Gate("forever")
                spec = GroupSpec(
                    "parked",
                    gate,
                    lambda ctx, vals: RoundDecision(vals[0], False),
                    max_rounds=10,
                )
                handle = executor.submit(spec)
                gate.wait_entered(timeout=5)
                self.assertEqual(executor.buffer.used, 1)
                executor.stop()
                # The gate is cancellation-aware; stop unwinds the parked node.
                report = handle.wait(timeout=10)
                self.assertEqual(report.status, GroupStatus.CANCELED)
                # Buffer is closed: a direct next-round allocation is refused.
                with self.assertRaises(Exception):
                    executor.buffer.acquire(
                        GroupRound("parked", 2, handle.run_id),
                        cancel_event=handle.cancel_event,
                    )
            finally:
                executor.shutdown()


if __name__ == "__main__":
    unittest.main(verbosity=2)
