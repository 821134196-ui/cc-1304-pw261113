"""Integration tests against the real threaded disk backend and real threads.

The scripted harness tests ordering determinism; these tests prove the same
ownership invariants hold with genuine background writes, atomic renames and
late receipts drained by ``Executor.shutdown``.
"""
from __future__ import annotations

import json
import tempfile
import time
import unittest
from pathlib import Path

from pointwise_delivery import (
    Executor,
    GroupSpec,
    GroupStatus,
    ThreadedDiskIO,
)
from pointwise_delivery.model import RoundDecision
from pointwise_delivery.testing import relative_files


class RealDiskIOIntegrationTests(unittest.TestCase):
    def test_real_background_io_publishes_values_and_reclaims_failed_round(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pd-real-") as tmp:
            root = Path(tmp) / "data"
            with Executor(
                root,
                buffer_capacity=4,
                io=ThreadedDiskIO(root, workers=2),
                name="real",
            ) as executor:

                def ok_node(task):
                    time.sleep(0.02)
                    return (task.feedback or 0) + 1

                def ok_reduce(ctx, values):
                    return RoundDecision(value=values[0], converged=ctx.round >= 3)

                ok_spec = GroupSpec(
                    "real-ok", ok_node, ok_reduce,
                    initial=0, node_count=2, max_rounds=5,
                )

                def bad_node(task):
                    time.sleep(0.02)
                    if task.round == 1 and task.node_index == 1:
                        raise RuntimeError("real node crash")
                    return 7

                bad_spec = GroupSpec(
                    "real-bad",
                    bad_node,
                    lambda ctx, values: RoundDecision(sum(values), converged=False),
                    node_count=2,
                    max_rounds=3,
                )

                reports = executor.run_all([ok_spec, bad_spec], wait_timeout=20)

                self.assertEqual(reports["real-ok"].status, GroupStatus.CONVERGED)
                self.assertEqual(reports["real-ok"].final_value, 3)
                self.assertEqual(reports["real-bad"].status, GroupStatus.FAILED)
                self.assertIn("real node crash", reports["real-bad"].error or "")

                # Groups are done but background receipts may still be in flight;
                # the context exit shuts the I/O pool down (draining writes and
                # their receipt callbacks) and closes node pools.
            files = relative_files(root)

            # No temp files survive: converged rounds published, failed round
            # temps were reclaimed by their late receipts.
            self.assertFalse(
                any(f.endswith(".tmp") for f in files), f"leftover temps: {files}"
            )

            ok_files = [f for f in files if f.startswith("real-ok/")]
            self.assertTrue(any(f.endswith(".round.val") for f in ok_files))
            round_values = {
                json.loads((root / p).read_text())
                for p in ok_files
                if p.endswith(".round.val")
            }
            self.assertEqual(round_values, {1, 2, 3})

            # The failed group's entire round-1 scope is empty of files.
            bad_files = [f for f in files if f.startswith("real-bad/")]
            self.assertEqual(bad_files, [])

            # Buffer fully returned after both groups.
            self.assertEqual(executor.buffer.used, 0)

    def test_threaded_io_receipt_carries_owner_and_bytes(self) -> None:
        with tempfile.TemporaryDirectory(prefix="pd-io-") as tmp:
            root = Path(tmp)
            io = ThreadedDiskIO(root, workers=1)
            try:
                from pointwise_delivery.model import GroupRound

                owner = GroupRound("io-g", 7, "run-xyz")
                ticket = io.write_temp(owner, "probe", b"hello-disk")
                receipt = ticket.result(timeout=5)
                self.assertEqual(receipt.bytes_written, 10)
                self.assertEqual(receipt.owner, owner)
                self.assertTrue(ticket.path.exists())
                self.assertEqual(ticket.path.read_bytes(), b"hello-disk")
                self.assertEqual(ticket.path.parent, owner.scope_dir(root))
            finally:
                io.shutdown(wait=True)


if __name__ == "__main__":
    unittest.main(verbosity=2)
