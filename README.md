# pointwise-delivery

带**反馈边**的迭代任务执行器：多个任务组（group）在各自的线程上运行
「第 r 轮输出 → 第 r+1 轮输入」的反馈循环，所有组共用一个**有限缓冲**
（带属主台账的信号量槽位池），每轮的临时值通过**后台 I/O** 落盘并以回执
（receipt）驱动后续的发布/清理。

核心安全语义（由测试逐条锁定）：

1. **停止后禁止分配下一轮资源**——组在每轮开头检查取消事件；`BoundedBuffer.acquire`
   同时检查组级 `cancel_event` 与缓冲的 `closed` 闩锁。取消/超时/失败的组在台账中
   绝不会出现下一轮的 grant；`Executor.stop()` 会永久关闭缓冲并拒绝一切新分配。
2. **迟到回执只清理本组对应轮次的文件**——每个写票据都携带不可变属主
   `GroupRound(group, round, run_id)`，文件路径固定在
   `<workdir>/<safe-group>/r<round>/<ticket-id>.<kind>.tmp`。回执到达时，若该轮已
   中止，则只 `unlink` 该票据的**精确路径**，并先做目录作用域校验
   （解析后必须位于本组本轮目录内）；绝不按前缀/目录通配删除，绝不触碰其他组、
   其他轮或无主诱饵文件。若该轮仍存活，则原子地把 `.tmp` 发布为 `.val`。
3. **故障隔离**——一个组提前收敛、被外部超时停止或遭遇部分节点故障，都只终结
   该组；其他组（甚至故障后新提交的组）照常跑完，且该组持有的每个缓冲租约都在
   `finally` 中恰好释放一次。

## 目录结构

```
pointwise_delivery/
  model.py        # GroupRound 属主标签、状态机、GroupReport、异常、路径段净化
  buffer.py       # BoundedBuffer / BufferLease / Grant：有限共享缓冲 + 台账
  io_backend.py   # WriteTicket/WriteReceipt、BackgroundIO 协议、ThreadedDiskIO
  nodes.py        # NodeTask/NodeOutcome、ThreadPoolNodeRunner（节点扇出与部分失败）
  executor.py     # GroupSpec/GroupHandle/Executor：反馈循环、分配闸门、回执裁决
  testing.py      # 确定性测试替身：Gate/ControlledNodeScript/RoundGate/ScriptedDiskIO
tests/
  test_buffer.py        # 缓冲记账、背压、取消/关闭拒绝分配、台账属主
  test_scenarios.py     # 三个规定场景 + 作用域守卫 + 生命周期（7 个测试）
  test_real_io.py       # 真实线程 + 真实磁盘的端到端集成测试
examples/
  scenario_demo.py      # 可运行的三场景受控顺序演示（打印资源归属与最终值）
```

## 运行

```bash
# 标准库 unittest（无需安装任何依赖）
python3 -m unittest discover -s tests -p "test_*.py" -v

# 或 pytest
pytest tests/ -v

# 观看三场景完整编排（约 1 秒，含真实 0.8s 超时）
python3 examples/scenario_demo.py
```

测试共 17 个；场景测试可重复运行且不依赖真实睡眠同步（唯一的真实计时是
超时场景里 0.8s 的 `threading.Timer` 看门狗，已重复 20 次稳定通过）。

## 快速用法

```python
from pointwise_delivery import Executor, GroupSpec, GroupStatus
from pointwise_delivery.model import RoundDecision

def node(task):
    # task.feedback 是上一轮的聚合值（反馈边）；task.cancel_event 可协作取消
    return (task.feedback or 0) + 2

def reduce_(ctx, values):
    value = values[0]                 # 本轮聚合，成为下一轮 feedback
    return RoundDecision(value=value, converged=ctx.round >= 3)

with Executor("/tmp/pd-work", buffer_capacity=4) as ex:
    spec = GroupSpec("iteration-g", node, reduce_,
                     initial=0, max_rounds=10, node_count=1, timeout=5.0)
    report = ex.run_all([spec], wait_timeout=30)["iteration-g"]
    print(report.status, report.final_value)   # converged 6
    # 后台 I/O 在 with 退出时 drain；也可用注入的 ScriptedDiskIO 手动驱动回执
```

注入确定性 I/O 与节点门（测试/编排用）：

```python
from pointwise_delivery.testing import ControlledNodeScript, ScriptedDiskIO

io = ScriptedDiskIO("/tmp/pd-work")          # 提交即建 .tmp，回执由测试 deliver
script = ControlledNodeScript(default=lambda t: (t.feedback or 0) + 2)
gate = script.gate("g", 2, 0)                # 按 (group, round, node) 控序
gate.succeed(40)
ex = Executor("/tmp/pd-work", buffer_capacity=2, io=io)
spec = GroupSpec("g", script.node_fn, reduce_, node_count=2, max_rounds=8)
ex.submit(spec)
gate.wait_entered()                          # 等节点进入
gate.open()                                  # 按脚本顺序放行
...
io.deliver(io.pending_for("g", 2)[2])        # 按任意顺序发迟到回执
```

## 三个演示场景如何对应要求

| 要求 | 测试 | 受控顺序手段 | 断言的资源归属 / 最终值 |
| --- | --- | --- | --- |
| 提前退出 | `test_early_convergence_scripts_order_and_sibling_completes` | 两个组在容量 2 的缓冲上同时停在门控轮；先放 sibling r1、再按 node-1→node-0 放 alpha r2；回执按 aggregate→node-1→node-0 投递 | alpha 第 2 轮收敛值 100，台账只有 r1/r2 grant（无 r3）；sibling 跑到 r3 得 6；12 个临时值全部发布为 `.val`，租约 2/2、3/3 平衡 |
| 外部超时 | `test_timeout_late_receipts_clean_only_own_group_round` | 真实 `timeout=0.8` 看门狗；r2 reduce 门等待 `cancel_event`；r2 两张票据在超时后按反向顺序 `deliver` | 状态 `timeout`、final=None、台账仅 [1,2]；前后文件集 diff 证明**仅**删除 `timeout-g/r2` 的两个票据文件；同组 r1 的 3 个票据、worker 的 6 个票据、两个 `.bin` 诱饵全部存活；之后受保护回执正常发布，worker 终值 6 |
| 部分节点故障 | `test_partial_node_failure_scopes_cleanup_and_other_groups_run` | 3 节点按 node-2 成功→node-0 成功→node-1 抛错 的顺序完成；healthy r1 门全程阻塞，故障后才放行；故障轮两张成功节点票据随后按序收回执 | fragile `failed`（错误含 node 1）、台账仅 [1]、r1 目录最终无文件；healthy 终值 4；故障后新提交的 late-comer 终值 2；缓冲归零 |
| 归属守卫 | `test_delete_owned_only_inside_round_scope` / `test_group_ids_cannot_form_path_segments` | 直接构造越界路径与恶意 group id | 作用域外删除抛 `OwnershipViolation` 且文件保留；`../../etc` 等 id 被净化为单段路径 |

## 关键实现约定

- **缓冲是计算期资源**：轮次租约在轮次计算结束的 `finally` 中释放，不等待后台
  I/O 回执——这样被取消的组不会因迟到写而占着槽位，其他组立即可用有限缓冲。
- **回执裁决与中止标记在同一把锁内完成**：`_on_write_receipt` 与 `_abort_round`
  串行化轮次状态迁移和文件动作，消除「回执刚发布 `.val`、轮次随即中止」的竞态；
  已发布后又被中止的记录会由 `_abort_round` 在同一作用域内回收。
- **路径安全**：group/kind 经 `safe_segment` 净化（`/`、`..` 等无法形成跨目录
  路径段）；删除前 `resolve()` 并校验前缀；票据 id 为 uuid，杜绝路径复用导致的
  误删。
- **协作式取消**：用户节点/reduce 回调收到 `cancel_event`；测试门与
  `RoundGate` 同时等待放行事件与取消事件。Python 无法强杀线程，这是标准且
  确定性的取消方式。
- **可替换后端**：`BackgroundIO` 与 `NodeRunner` 都是协议；生产用线程池实现，
  测试用 `ScriptedDiskIO` 和门控节点脚本获得精确完成顺序。
