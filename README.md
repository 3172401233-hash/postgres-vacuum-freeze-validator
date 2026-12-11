# PostgreSQL Vacuum Freeze Validator

`postgres-vacuum-freeze-validator` 是一个仅依赖 Python 标准库的确定性参考验证器，用来复现并验证 PostgreSQL 自动 vacuum、XID 冻结、旧快照保留、主备切换围栏、连接池快照刷新、备库反馈收敛和资源上限之间的安全协议。

它不是 PostgreSQL 服务端补丁，而是把题面中的数据库不变量落成可执行模型：构造三类不同旧快照和主备切换事故，先用无围栏旧策略复现数据丢失/水位不一致，再用统一水位协调器执行安全冻结、可见性感知回收和故障收敛。

## 一分钟运行

```bash
# 编译、19 个 unittest、完整验收并写 artifacts 报告
./run_checks.sh

# 只跑测试
python3 -m unittest discover -s tests -v

# 完整验收（矩阵 + 真实线程基准 + JSON 报告）
python3 validate.py \
  --seed 20261212 \
  --json artifacts/pg-vacuum-freeze-report.json \
  --result artifacts/result.json

# 快速验收（跳过额外矩阵和线程基准）
python3 validate.py --quick --no-benchmark --no-write

# 包模块入口
python3 -m postgres_vacuum_freeze_validator --quick --no-benchmark --no-write
```

当前环境为 Python 3.14、16 核、仅标准库。`./run_checks.sh` 已稳定通过：19 个测试全部 OK，17 项验收检查全部 PASS，退出码为 0。

## 事故模型

剧本在 `ORD-9001` 上构造一条六版本链，XID 跨越 32 位回卷边界：

| 持有方 | 快照/反馈水位 | 必须读到的版本 |
| --- | ---: | --- |
| 长事务 `snap-long-txn` | epoch 0 旧 XID | revision 2 `paid` |
| 已断连会话 `snap-disconnected-session` | 更晚但仍很旧的 epoch 0 XID | revision 3 `shipped` |
| 延迟备库 `replica-west` 反馈 | 继续落后的 epoch 0 XID | revision 4 `completed` |
| 连接池缓存快照 `snap-pool-cached` | 旧主 term 1 token | 切换后必须被围栏拒绝 |
| 新主刷新快照 | epoch 1 回卷后 XID | revision 6 `archived-after-wrap` |

同一世界还包含 48 行批量版本链和独立数据库 `billing.invoices`，用于验证批量回收和未受影响数据库的正常读写。

旧策略会：

- 不在主备切换时设置 term/timeline 围栏，允许旧主继续写；
- 让连接池把旧 term 一致性快照直接应用到新主；
- 用裸 `uint32` XID 最小值判断最老事务，跨 epoch 后得到错误顺序；
- 忽略延迟备库反馈和断连会话宽限租约；
- 不做逐版本 MVCC 可见性检查就回收死元组；
- 把去掉 epoch 的冻结水位写回，产生回卷年龄误判和复制分叉风险。

因此朴素对照会产生 `OLD_SNAPSHOT_VERSION_REMOVED`、`LAGGING_REPLICA_LOST_VERSION`、`STALE_SNAPSHOT_APPLIED_TO_NEW_PRIMARY`、`STALE_PRIMARY_WRITE_ACCEPTED`、`EARLIEST_VISIBLE_XID_DISAGREEMENT`、`UNSAFE_FREEZE_BEYOND_SNAPSHOT_HORIZON`、`XID_WRAP_PROTECTION_BREACH`、`DELAYED_FEEDBACK_WATERMARK_IGNORED` 和 `REPLICATION_FORK_RISK` 等证据。

## 安全收敛协议

### 1. Epoch-aware XID 水位

每个 XID 都保存 `(epoch, raw_uint32)`，并提供单调 `full = epoch * 2^32 + raw` 坐标。所有最老事务、会话、备库反馈、冻结水位和回卷年龄都按完整坐标比较；裸 32 位值只用于展示 PostgreSQL XID 外形。

协调器计算单一 `CanonicalWatermark`：

- `retention_xmin = min(所有有效快照 xmin, 所有新鲜备库反馈 xmin)`；
- `freeze_limit = retention_xmin - freeze_min_age`；
- `reclaim_horizon = retention_xmin`；
- `wrap_age = current_xid.full - datfrozenxid.full`；
- 冻结水位只允许单调前进，且不得越过快照安全边界；
- 报告包含来源 ID、解释文本和 SHA-256 水位指纹。

在默认加速剧本中，首次收敛水位为 1050 ms：旧长事务水位同时成为最老事务和旧主转备库后的反馈水位；冻结后数据库冻结年龄从 326003 降到 246003，低于 `freeze_max_age=260000`，新主保持可写。

### 2. 快照和连接池围栏

主库提升时递增 cluster term 和 timeline，将旧主标记为 `fenced_old_primary` 并拒绝其写请求。连接池缓存的快照 token 必须同时满足：

- 呈现的 primary/term 等于当前集群围栏；
- 快照记录绑定当前 primary/term；
- 快照仍处于 active/renewed/disconnected-grace 保留集合。

旧 token 返回 `STALE_FENCE_TOKEN`，连接池清除缓存、丢弃旧连接状态并创建新快照；新快照通过 `SNAPSHOT_ADMITTED` 后读取最新版本。安全剧本中旧主写和旧池快照各被拦截一次，随后新主写成功。

### 3. 冻结与回收双保险

`WatermarkCoordinator.run_vacuum()` 不直接按队列删除：

1. 只冻结已提交、原始 XID 早于 `freeze_limit` 的元组；冻结把 `xmin` 替换为 `FrozenTransactionId`，同时保留 `original_xmin` 供审计。
2. 对每个已提交删除的死版本调用 `tuple_version_visible()`，按插入提交状态、删除提交状态、快照 `xmax`、active/own XID 和 epoch 坐标判断。
3. 只要任意有效快照仍可见该版本，就保留并记录 `preserved_versions`；没有任何合法快照可见时才标记安全回收并从死元组队列移除。
4. 每个 relation/database 的冻结水位都通过 `WatermarkRegistry.advance()` 做单调和安全上界检查。

第一阶段安全 vacuum 冻结 `tuple-9001-v1/v2`，回收无人需要的 `v1/v5` 和批量旧版本，但保留长事务需要的 `v2`、断连会话需要的 `v3`、延迟备库需要的 `v4`。等备库追平、长事务提交、断连租约到期后，第二阶段才回收 `v2/v3/v4` 并把冻结水位推进到回卷边界附近。

### 4. 备库反馈和恢复

反馈记录带心跳时间、LSN、延迟字节/时间、关联快照和有界历史环。仍在心跳租约内的 `current/lagging/caught_up` 反馈都是保留根；落后本身不会被当作删除许可。`node-c` 在 3600 ms 追平并上报新水位后，旧 `snap-lag-replica` 才关闭；其独立副本存储重放安全 vacuum 后仍能在追平前读到 revision 4，追平后读到 revision 6。

故障恢复时间定义为从 `1200 ms` 切换事件到第一次安全水位发布 `2250 ms`，即 `1050 ms`，小于 5000 ms。两个额外随机种子矩阵的恢复时间同样为 1050 ms，且零安全违规。

### 5. 内存真实上限

四类要求的结构都使用 `MemoryBudget` 同时限制条目数和 canonical JSON 序列化字节数，超限抛出 `BudgetExceededError`：

| 结构 | 默认条目上限 | 默认字节上限 | 默认剧本最终/峰值 |
| --- | ---: | ---: | --- |
| `snapshot_registry` | 4096 | 16 MiB | 6 条；2559 bytes |
| `freeze_watermarks` | 1024 | 4 MiB | 4 条；2128 bytes，含转换历史 |
| `dead_tuple_queue` | 4096 | 8 MiB | 最终 0 条；峰值 101 条 / 29148 bytes |
| `replica_feedback` | 256 | 1 MiB | 2 条；847 bytes，含历史 |

快照注册表在条目满时只驱逐已关闭/已围栏记录；活动快照不会被静默丢弃。死元组队列按 `candidate_id` upsert，重复扫描不会无限堆积。单元测试会用极小上限真实触发条目和字节超限。

## SLO 验证

`performance.evaluate_slo()` 使用固定种子的确定性事务服务时间模型，避免共享主机调度噪声导致验收不可复现。默认 2000 请求、32 并发的当前结果：

- 吞吐比约 `0.9223`，门禁 `>= 0.75`；
- P99 开销比约 `1.0897`，门禁 `<= 1.20`；
- 两者均通过。

`run_measured_benchmark()` 还会在 8 线程真实进程内执行 800 次基线 MVCC 读和 800 次受协调器保护的读，要求 1600 次全部成功、0 失败；报告记录实际 RPS/P99，但正式门禁以固定种子模型和 unittest 为准。

未受影响的 `billing.invoices` 在事故期间执行 90 次并发读和 20 次写入，并回读全部新写入；`run_unaffected_workload()` 返回 `success=true`。新主在恢复后接受 `ORDER-NEW-9001` 写入，水位 `write_available=true`，没有永久只读状态。

## Python API

```python
from postgres_vacuum_freeze_validator import (
    ValidatorConfig,
    run_acceptance,
    run_naive_incident,
    run_safe_incident,
)

report = run_acceptance(seed=20261212, quick=True, include_measured_benchmark=False)
assert report["success"]
assert all(check["passed"] for check in report["checks"])

safe = run_safe_incident(seed=20261212)
assert safe["success"]
assert safe["recovery_ms"] <= 5000
assert safe["memory"]["within_budget"]

naive = run_naive_incident(seed=20261212)
assert "OLD_SNAPSHOT_VERSION_REMOVED" in naive["codes"]
```

## 目录

```text
postgres_vacuum_freeze_validator/
  config.py        # 阈值、内存上限、SLO 门禁配置
  models.py        # Xid/纪元、提交日志、快照、版本、反馈、水位、错误和 JSON
  bounded.py       # MemoryBudget、BoundedRecordStore、BoundedDeadTupleQueue
  visibility.py    # MVCC 可见性、版本链读取和最小 XID
  coordinator.py   # 集群围栏、连接池准入、水位收敛、安全 vacuum、内存报告
  scenario.py      # 事故世界、朴素对照、安全剧本、矩阵和未受影响负载
  performance.py   # 固定种子 SLO 模型和真实线程基准
  acceptance.py    # 17 项门禁聚合、JSON/result 报告、CLI
  __main__.py
tests/
  test_xid_and_budgets.py
  test_visibility_and_scenario.py
  test_acceptance_cli_performance.py
  test_concurrency.py
run_checks.sh
validate.py
run_validator.py
pyproject.toml
artifacts/
  pg-vacuum-freeze-report.json
  result.json
  run-checks.log
```

## 需求映射

| 题面要求 | 实现证据 | 回归测试 |
| --- | --- | --- |
| 已提交数据对所有合法快照正确 | 逐版本 MVCC 判定和四快照读取断言 | `test_safe_incident_preserves_snapshots_and_converges` |
| 冻结/回收不能删除仍可读取的版本 | `run_vacuum()` 的 `visible_to` 保护和阶段一保留集合 | `test_safe_incident...`、`test_three_old_snapshots...` |
| 旧连接不能把失效快照带到新主 | term/primary 围栏、`STALE_FENCE_TOKEN`、清池刷新 | CLI 验收 `stale_pool_snapshot_rejected...` |
| 最老事务、备库反馈、回卷保护同一水位 | `compute_watermark()` 单一 retention/freeze/wrap 计算和指纹 | `test_coordinator_watermark...`、验收水位检查 |
| 不发生 XID 回卷误判 | `(epoch, raw)` 完整坐标、跨边界时钟和单调水位 | `XidWrapTests`、`test_watermark_registry...` |
| 不发生复制分叉 | 安全运行拒绝旧主写且无 accepted divergent writes；矩阵复跑 | `test_safe_incident...`、`test_matrix_seeds...` |
| 不永久禁止写入 | 首次收敛后 `write_available=true`，新主写成功 | 验收 `new_primary_never_permanently_blocks_writes` |
| 恢复不超过 5 秒 | 模型恢复 1050 ms，矩阵最大 1050 ms | `test_matrix_seeds...`、CLI 报告门禁 |
| 吞吐不低于基线 75% | 确定性模型比值约 0.922 | `test_deterministic_slo_meets_exact_task_gates` |
| P99 增加不超过 20% | 确定性模型比值约 1.09 | 同上 |
| 四类内存有真实上限 | 条目+字节双预算，超限异常和峰值报告 | `MemoryBudgetTests`、`test_concurrent...` |
| 未受影响数据库正常读写 | `billing` 90 读、20 写及回读全部成功 | 安全剧本断言和验收 `unaffected_database...` |
| 朴素事故必须可复现 | 旧策略产生全部关键故障码 | `test_naive_policy_reproduces_all_critical_faults` |

## 模型边界与生产落地对应

本仓库验证的是协议和水位算法，不启动真实 PostgreSQL 进程，也不修改 PostgreSQL 源码。映射到生产集群时，对应机制应为：

- 在 vacuum 前通过 `GetOldestXmin()` 汇总本地 backend xmin、`pg_stat_activity` 空闲事务、复制槽、`pg_stat_replication.feedback_xmin` 和 prepared transaction；
- 开启并正确配置 `hot_standby_feedback`，同时监控反馈心跳和复制槽保留；
- 用 PostgreSQL timeline/`pg_control` 状态、复制槽和外部编排 term/fence token 阻止旧主或旧连接写入/GC；
- 连接池在切换事件后清空事务快照缓存，依赖新主重新建立快照；跨集群快照导入必须校验导出点、timeline、提交状态和保留水位；
- vacuum freeze 只推进到所有合法快照和反馈允许的 cutoff，并在删除前执行与本模型等价的可见性检查；
- 对快照注册表、反馈记录、死元组队列和水位历史设置条目/字节预算与背压；
- 用真实集群混沌演练替换本仓库的确定性时间模型，测量 5 秒恢复、吞吐和 P99。
