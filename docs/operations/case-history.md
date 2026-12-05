# Case 结果历史归档

归档由 Controller 执行，适用于已完成并通过资源安全结算的 Model B 版本。冷表和热表位于同一个 MySQL 数据库。冷表保留原 Attempt、Unit、Case 序号与结果值，保留现有主键语义和两个复合外键。旧 Case 数据无需回填时间。

## 数据依赖

| 类别与真实表 | 权威写入和主要读取 | WP3 处置及依赖 |
| --- | --- | --- |
| A 当前执行：`jobs`、`job_batches`、`manifests`、`execution_units`、`environment_runs`、`execution_attempts`、`environment_resources` | Planner、Scheduler、T7、T8、T9、资源结算及聚合更新，调度、控制、Job API 和 Ops 读取 | 保留原地。版本是带环境及序号的 Unit，当前 Attempt、资源占用、前驱门禁、计划处置及历史控制共享这些身份 |
| B 当前结果：`case_executions`、`execution_reports` | T8 写入最终报告、结果幂等体及 Case 投影，控制结算和 Job API 读取，计划停止也会闭合未运行 Case | 保留原地。Case 当前状态仍用于版本策略和聚合，也是历史表的外键目标。报告正文和摘要仍决定重复、冲突、迟到写入 |
| C 不可变历史：`case_result_history`、`archived_case_result_history` | T8 写入热侧，T8 的当次投影在同一事务读取；只读 Case 历史接口合并冷热 | 归档复制原有四列后原子删除热侧副本。版本迁移完成后 T8 依据原回执和 Attempt 状态判断重报。冷侧禁改，默认无限期保留 |
| D 风险与安全：`job_stops`、`execution_safety_evidence`、`controlled_resource_operations`、`resource_safety_settlements`、`resource_leases`、`version_gate_decisions` | T9/T11、T10、资源侧门禁及受控资源结算写入，控制同步、恢复、续期、调度和聚合读取 | 保留原地。资源风险从授权、Linux 证据、资源结算、Token 和实际绑定推导；未授权、隔离、HANDOFF、历史 UNCERTAIN 和 OBSERVE_ONLY 按原契约处理 |
| E 幂等和身份：`executor_nodes`、`executor_bindings`、`executor_registrations`、`execution_receipts`、`execution_start_grants` | 注册、会话、T6/T7 写入，T8/T10 重报与历史会话核对、旧 Attempt 和 Launch 验证读取 | 保留原地。轮询和迟到请求仍需比对原会话、Volume、Epoch、Launch、Receipt 及历史凭据 |
| F 派生诊断：Prometheus 样本、Ops 投影、Job 读投影 | 读取权威表后构建，有界采样、分页或按请求计算 | 可丢弃重建；没有生产历史聚合表或数据修复系统 |
| G 投递：`outbox_events` | T4/T5 产生待投递记录，Dispatcher 更新 Claim、观察和发布状态，T6–T10 核对消息归属及摘要 | 保留原地。PUBLISHED 仍参与重复投递、历史核对及迟到请求；Ops 的 `outbox` 按 Unit 当前 Attempt 投影 |

## 资格、原子性和恢复

候选按已存在的资源结算主键扫描。归档采用 MySQL 当前 UTC 时间及 `resource_safety_settlements.settled_at` 计算保留期。每个固定高水位窗口结束后从头扫描，允许被锁住或后来过期的候选再次参与。按 Job 主键使用 `FOR UPDATE SKIP LOCKED`，持锁后复核：

- Job、EnvironmentRun、当前 Version Unit 均为 COMPLETED，当前 Attempt 为 FINISHED。
- T8 正式报告、原 Launch、带持久证据的 Linux 进程组退出、已清理受控操作、匹配原资源和 fencing token 的持久资源结算均存在。Model B 的 Linux 回执是 RESOURCE_PENDING，资源安全结论来自独立的结算表。
- 当前环境没有资源绑定，同环境所有其他获批 Attempt 都有资源结算和 Linux 证据。当前 EXECUTE 消息为 PUBLISHED。原 Job 聚合仍须通过全 Job 的安全和派发收敛检查。
- 当前每批只移动一个 Attempt，最多 500 行。按复合主键选择前缀，写冷侧并校验影响行数，按完整身份及内容匹配删除热侧，再更新持久游标。全部在同一个 READ COMMITTED 事务提交。
- 冷表主键冲突区分相同副本与内容冲突，均保留既有行并停在当前游标。两侧同时存在同一身份需要运维调查，正常未知提交重试依据原子游标及热侧实际存在性。归档无强制重放或删除入口。

归档只写 Case 历史冷热表和单行检查点。T4–T11、资源租约、停机、恢复及版本移交仍由原有事务负责。T8 重报先检查原回执。首次写入受 Attempt 状态门禁限制。归档读取历史时忽略物理迁移细节。

## 查询和运维

已有 Job 读取令牌授权 `GET /v1/jobs/{job}/units/{unit}/attempts/{attempt}/cases?after=-1&limit=50`。页上限 200，`next_after` 为最后返回的 Case 序号。只返回已接受 Case 历史，`archived` 表示该语句快照中的物理位置。冷热各按复合主键取至 `limit+1`，同一快照合并。越权归属或不存在返回 404，存在但尚无结果返回空数组。已经存在的不可变结果可跨页继续读取；首次 T8 仍在提交的情况下，跨请求分页没有固定全局快照。Ops Attempt 的 `case_history_archived` 表示有至少一行进入冷侧，大 Attempt 可能一部分仍热。原 Job、Unit、Attempt 和当前 Outbox 的 API 语义保持。

| 运行项 | 默认及上限 |
| --- | --- |
| `TASKMESH_CASE_HISTORY_ARCHIVE` | 默认 0。指定 Controller 实例设为 1 后启用，重启设回 0 即停止 |
| `TASKMESH_CASE_HISTORY_RETENTION_DAYS` | 默认 30，允许 1–3650 天，按安全结算时间计算 |
| 运行预算 | 每进程一个槽、独立池 1/1、每轮 2 秒、扫描最多 32 个结算主键。正常轮间 100ms，扫描完成或另一个实例占用检查点时等待 10 秒，错误等待 5 秒 |
| 连接预算 | 双 Controller、API、观察池和 Exporter 原预算 47。指定一个归档实例时 48，同时启用两个时 49。Generation、验证驱动和管理连接另留 |
| 清除及磁盘 | 无永久清除配置。热表释放的页可由 InnoDB 复用。同实例冷表、新索引和 binlog 会占额外空间；不自动回收原热表表空间或减少备份总体积 |

监控包括 `case_history_archive` 的批次计数、耗时、失败及重试，`case_history_rows` 累计搬移行数，`case_history_candidates` 已扫描及复核延后，以及 `taskmesh_work` 中工作槽、最近成功时刻、当前窗口待复核候选和最老年龄。窗口样本最多 32 个结算主键，无法表示精确全库可归档积压。表大小可离线检查 `information_schema.TABLES` 和 MySQL 数据文件。抓取指标时不扫描历史表。

先应用 021 迁移再启动新版 API 和 Controller。迁移只创建新表和初始化单行，重复执行保留原游标。开始搬移后以停止归档并保留两表作为回退办法；停用 worker 后现有只读入口仍可查询冷表。删除冷表前必须安排经授权的数据恢复和身份对账。

