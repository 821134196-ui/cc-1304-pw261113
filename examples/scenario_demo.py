#!/usr/bin/env python3
"""Runnable demonstration of pointwise_delivery.

Runs the three required scenarios with fully scripted completion order:

  1. early convergence  -- one group converges at round 2 of 8; the executor
     never allocates its round 3; a sibling group shares the finite buffer and
     finishes with its final value.
  2. external timeout   -- a real 0.8s deadline stops a group while its round-2
     temp values are still in background I/O; late receipts then delete only
     that group/round's tagged files (earlier rounds, siblings and decoys live).
  3. partial node failure -- one of three nodes crashes in scripted order; the
     failed round's late receipts reclaim exactly its own temp files while
     healthy groups (including one submitted afterwards) finish correctly.

Run:  python3 examples/scenario_demo.py
(The script only uses the standard library plus the local package.)
"""
from __future__ import annotations

import json
import sys
import tempfile
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from pointwise_delivery import Executor, GroupSpec, GroupStatus, StopReason  # noqa: E402
from pointwise_delivery.model import RoundDecision  # noqa: E402
from pointwise_delivery.testing import (  # noqa: E402
    ControlledNodeScript,
    RoundGate,
    ScriptedDiskIO,
    relative_files,
    wait_until,
)


def log(step: str, message: str = "") -> None:
    print(f"  [{time.monotonic() - START:6.3f}s] {step:<28} {message}")


def section(title: str) -> None:
    print("\n" + "=" * 78)
    print(title)
    print("=" * 78)


def iterative_reduce(converge_round: int):
    def reduce_fn(ctx, values):
        return RoundDecision(value=values[0], converged=ctx.round >= converge_round)

    return reduce_fn


def show_tree(root: Path) -> None:
    print("    file tree under", root)
    for rel in relative_files(root):
        print(f"      {rel}")


def scenario_early_exit(base: Path) -> None:
    section("SCENARIO 1 — early convergence + shared finite buffer (capacity=2)")
    root = base / "early"
    io = ScriptedDiskIO(root)
    script = ControlledNodeScript(default=lambda t: (t.feedback or 0) + 2)
    ex = Executor(root, buffer_capacity=2, io=io, name="demo-early")
    try:
        # Alpha converges at round 2 once its two gated nodes report 40+60.
        a_n0 = script.gate("alpha", 2, 0).succeed(40)
        a_n1 = script.gate("alpha", 2, 1).succeed(60)

        def alpha_reduce(ctx, values):
            total = sum(values)
            if ctx.round == 2:
                return RoundDecision(value=total, converged=total >= 100)
            return RoundDecision(value=total, converged=False)

        alpha = GroupSpec("alpha", script.node_fn, alpha_reduce, initial=0,
                          node_count=2, max_rounds=8)
        delta = GroupSpec("delta", script.node_fn, iterative_reduce(3),
                          initial=0, max_rounds=5)
        d_r1 = script.gate("delta", 1, 0)
        d_r2 = script.gate("delta", 2, 0)

        ex.submit(alpha)
        ex.submit(delta)
        log("submit", "alpha (max 8 rounds) + delta (converge at r3)")

        a_n0.wait_entered(); a_n1.wait_entered(); d_r1.wait_entered()
        wait_until(lambda: ex.buffer.used == 2)
        log("buffer", f"used={ex.buffer.used}/{ex.buffer.capacity} — both rounds hold slots")

        d_r1.resolve_and_open(value=2)
        d_r1.finished.wait(5)
        d_r2.wait_entered()
        log("order", "delta r1 completed (value 2); delta moved to r2 gate")

        a_n1.open(); a_n1.finished.wait(5)
        log("order", "alpha r2 node-1 finished (60); node-0 still blocked")
        a_n0.open(); a_n0.finished.wait(5)
        log("order", "alpha r2 node-0 finished (40) -> reduce sum=100 -> converged")

        ra = ex.handle("alpha").wait(10)
        log("alpha result", f"status={ra.status} final={ra.final_value} "
                           f"rounds_run={ra.rounds_run} leases {ra.leases_granted}<-{ra.leases_released}")
        alpha_rounds = [g.owner.round for g in ex.buffer.grants_for("alpha")]
        log("ownership", f"alpha buffer grants by round: {alpha_rounds} (no round 3!)")

        d_r2.resolve_and_open(value=4)
        rd = ex.handle("delta").wait(10)
        log("delta result", f"status={rd.status} final={rd.final_value} "
                           f"rounds_run={rd.rounds_run}")
        delta_rounds = [g.owner.round for g in ex.buffer.grants_for("delta")]
        log("ownership", f"delta buffer grants by round: {delta_rounds}; "
                         f"buffer used={ex.buffer.used}")

        # Deliver alpha's round-2 receipts in a deliberately chosen order:
        # aggregate first, then node-1, then node-0.
        r2 = io.pending_for("alpha", 2)
        for ticket in [r2[2], r2[1], r2[0]]:
            io.deliver(ticket)
            kind = ticket.kind
            settled = ticket.path.with_suffix(".val")
            log("late receipt", f"alpha/r2 {kind}: receipt -> published "
                                 f"{settled.name} exists={settled.exists()}")

        io.deliver_all()
        show_tree(root)
        log("final", f"alpha delivered={ra.files_delivered} cleaned={ra.files_cleaned}; "
                     f"delta delivered={rd.files_delivered}")
    finally:
        ex.shutdown()


def scenario_timeout(base: Path) -> None:
    section("SCENARIO 2 — external timeout; late receipts scoped to own round")
    root = base / "timeout"
    io = ScriptedDiskIO(root)
    script = ControlledNodeScript(default=lambda t: (t.feedback or 0) + 2)
    ex = Executor(root, buffer_capacity=2, io=io, name="demo-timeout")
    try:
        t_n0 = script.gate("timeout-g", 2, 0)
        t_n1 = script.gate("timeout-g", 2, 1)
        reduce_gate = RoundGate("timeout-g/r2/reduce")

        def timeout_reduce(ctx, values):
            if ctx.round == 2:
                reduce_gate.block(ctx, values)  # parks until deadline/cancel
            return RoundDecision(value=sum(values), converged=False)

        timed = GroupSpec("timeout-g", script.node_fn, timeout_reduce, initial=0,
                          node_count=2, max_rounds=5, timeout=0.8)
        worker = GroupSpec("worker", script.node_fn, iterative_reduce(3),
                           initial=0, max_rounds=5)
        ex.submit(timed)
        ex.submit(worker)
        log("submit", "timeout-g deadline=0.8s; worker sibling runs free")

        t_n0.wait_entered(); t_n1.wait_entered()
        t_n1.resolve_and_open(value=20); t_n1.finished.wait(5)
        t_n0.resolve_and_open(value=10); t_n0.finished.wait(5)
        reduce_gate.wait_entered()
        log("order", "r2 nodes finished in order node-1(20)->node-0(10); "
                     "reduce parked with 2 temp writes pending")

        rw = ex.handle("worker").wait(10)
        log("worker result", f"before timeout fires: status={rw.status} final={rw.final_value}")
        earlier = io.pending_for("timeout-g", 1)
        worker_tickets = io.pending_for("worker")
        log("protected", f"timeout-g/r1 has {len(earlier)} pending tickets; "
                         f"worker has {len(worker_tickets)} pending tickets")

        decoy_r2 = root / "timeout-g" / "r2" / "unowned-decoy.bin"
        decoy_r2.parent.mkdir(parents=True, exist_ok=True)
        decoy_r2.write_text("not a ticket")
        decoy_w = root / "worker" / "r1" / "foreign-decoy.bin"
        decoy_w.parent.mkdir(parents=True, exist_ok=True)
        decoy_w.write_text("keep")

        rt = ex.handle("timeout-g").wait(10)
        log("timeout fired", f"status={rt.status} reason={rt.stop_reason} "
                             f"rounds_run={rt.rounds_run} committed={rt.rounds_committed} "
                             f"final={rt.final_value}")
        log("ownership", f"timeout-g grants by round: "
                         f"{[g.owner.round for g in ex.buffer.grants_for('timeout-g')]} "
                         f"(no r3 after stop); buffer used={ex.buffer.used}")

        r2 = io.pending_for("timeout-g", 2)
        before = set(relative_files(root))
        io.deliver(r2[1])  # node-1 late receipt first
        io.deliver(r2[0])  # node-0 late receipt second
        after = set(relative_files(root))
        removed = sorted(before - after)
        log("late receipts", f"removed exactly: {removed}")
        log("cleanup accounting", f"report.files_cleaned={rt.files_cleaned} "
                                  f"paths={[Path(p).name for p in rt.cleaned_paths]}")

        io.deliver_all()  # settle protected r1 + worker receipts -> publish
        show_tree(root)
        log("isolation", f"decoy r2 exists={decoy_r2.exists()}, decoy worker exists={decoy_w.exists()}; "
                         f"worker final={rw.final_value}; timeout-g/r2 .val files="
                         f"{len(list((root / 'timeout-g' / 'r2').glob('*.val')))}")
    finally:
        ex.shutdown()


def scenario_node_failure(base: Path) -> None:
    section("SCENARIO 3 — partial node failure; ownership of cleanup and values")
    root = base / "failure"
    io = ScriptedDiskIO(root)
    script = ControlledNodeScript(default=lambda t: (t.feedback or 0) + 2)
    ex = Executor(root, buffer_capacity=2, io=io, name="demo-failure")
    try:
        f_n0 = script.gate("fragile", 1, 0).succeed(100)
        f_n1 = script.gate("fragile", 1, 1)
        f_n2 = script.gate("fragile", 1, 2).succeed(200)
        healthy_r1 = script.gate("healthy", 1, 0)

        fragile = GroupSpec("fragile", script.node_fn,
                            lambda ctx, v: RoundDecision(sum(v), False),
                            initial=0, node_count=3, max_rounds=4)
        healthy = GroupSpec("healthy", script.node_fn, iterative_reduce(2),
                            initial=0, max_rounds=4)
        ex.submit(fragile)
        ex.submit(healthy)

        f_n0.wait_entered(); f_n1.wait_entered(); f_n2.wait_entered(); healthy_r1.wait_entered()
        wait_until(lambda: ex.buffer.used == 2)
        log("fan-out", "fragile 3 nodes + healthy r1 all in flight; buffer 2/2")

        f_n2.open(); f_n2.finished.wait(5)
        log("order", "fragile node-2 completed OK (200)")
        f_n0.open(); f_n0.finished.wait(5)
        log("order", "fragile node-0 completed OK (100)")
        f_n1.resolve_and_open(error=RuntimeError("node-1 lost the shard"))
        f_n1.finished.wait(5)
        log("order", "fragile node-1 FAILED -> round aborted")

        rf = ex.handle("fragile").wait(10)
        log("fragile result", f"status={rf.status} error={rf.error} final={rf.final_value}")
        log("ownership", f"fragile grants by round: "
                         f"{[g.owner.round for g in ex.buffer.grants_for('fragile')]}; "
                         f"leases released {rf.leases_released}/{rf.leases_granted}")

        healthy_r1.resolve_and_open(value=2)
        rh = ex.handle("healthy").wait(10)
        log("healthy result", f"sibling continued: status={rh.status} final={rh.final_value} "
                               f"(r1=2 gate, r2 feedback 2 -> node 4 -> converge)")

        late = GroupSpec("late-comer", script.node_fn, iterative_reduce(1),
                         initial=0, max_rounds=3)
        rl = ex.submit(late).wait(10)
        log("executor alive", f"group submitted after failure: late-comer status={rl.status} "
                               f"final={rl.final_value}")

        tickets = io.pending_for("fragile", 1)
        log("pending temps", f"successful nodes left {len(tickets)} temp writes: "
                             f"{[t.kind for t in tickets]}")
        before = set(relative_files(root))
        io.deliver(tickets[1])  # node-2 receipt
        io.deliver(tickets[0])  # node-0 receipt
        after = set(relative_files(root))
        log("late receipts", f"removed exactly: {sorted(before - after)}")
        log("cleanup accounting", f"fragile.files_cleaned={rf.files_cleaned}")

        io.deliver_all()
        show_tree(root)
        log("final", f"fragile files now: {relative_files(root / 'fragile')}; "
                     f"healthy final={rh.final_value}; late-comer final={rl.final_value}; "
                     f"buffer used={ex.buffer.used}")
    finally:
        ex.shutdown()


def main() -> int:
    global START
    START = time.monotonic()
    base = Path(tempfile.mkdtemp(prefix="pointwise-delivery-demo-"))
    print("pointwise_delivery scenario demo")
    print("work root:", base)
    scenario_early_exit(base)
    scenario_timeout(base)
    scenario_node_failure(base)

    section("SUMMARY — invariants demonstrated")
    print("""
  * Every group runs its own feedback loop on a real thread; groups share one
    BoundedBuffer (capacity enforced, ledger tagged by group/round/run).
  * Stop (convergence is success; cancel/timeout/failure are stops) is followed
    by ZERO next-round allocations: the loop checks the cancel event and
    buffer.acquire refuses stopped owners / closed buffers.
  * Background writes are ownership-tagged (<root>/<group>/r<round>/<ticket>.<kind>.tmp).
    A late receipt for an aborted round unlinks only that ticket's exact path
    after a scope check; committed rounds publish .tmp -> .val atomically.
  * Early exit / external timeout / partial node failure isolate to the group;
    siblings and later submissions finish with their correct final values and
    every buffer lease is returned exactly once.
""")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
