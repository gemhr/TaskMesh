# 生命周期与恢复

所有中心条件写在 MySQL 主库完成。重复事件按业务键返回原结论，状态不可倒退。过期阈值由后续验证校准。

| 对象 | 状态、合法转移和责任 |
| --- | --- |
| Job | API 建立 `ACCEPTED`。Planner 发布快照后进入 `GENERATING`。Aggregator 根据已提交计划及首个派发推进 `ACTIVE`（允许仍有生成批次），永久规划或必需批次失败触发 `FAILING`，由 Aggregator 按下述终态门禁推进 `FAILED`。正常完成、最终执行失败和用户取消分别聚合为 `COMPLETED`、`FAILED`、`CANCELLED`。用户取消收敛阶段为 `CANCELLING`。终态保留测试汇总，生成超时由批次恢复 |
| JobBatch | Planner 经 `PENDING → CLAIMED → DONE`。超时代次递增后重新 `CLAIMED`，临时失败退回 `PENDING` 并退避。必需批次永久失败时由 Planner 在 T11 标记 `FAILED`，其余未提交批次改为 `ABORTED`。用户取消后未提交批次进入 `CANCELLED`。仅 `DONE` 代表生成与进度同事务提交 |
| EnvironmentRun | Planner 建 `PLANNED`，计划齐备且 Scheduler 获资源后 `ACTIVE`。风险出现由 Recovery 转 `BLOCKED`，证据齐备且允许继续可恢复 `ACTIVE`。最后版本或停止意图后进入 `RELEASING`，仅 T10 安全释放后进入 `COMPLETED / FAILED / CANCELLED`。未占用且从未获执行授权的计划在相关范围处置后可直接 `SKIPPED` 或 `CANCELLED`。已执行环境按前驱结论及策略聚合，策略停止原因单独记录 |
| ExecutionUnit | Planner 创建 `PLANNED`，前驱、计划齐备及执行条件满足时由 Scheduler 创建 attempt 并转 `DISPATCHED`。Aggregator 根据实际启动事实转 `RUNNING`，结果/证据收敛后进入 `COMPLETED / FAILED / CANCELLED`。可重试的 attempt 结束后，经 Recovery 裁决，由 Scheduler 原子关联新 attempt 并回到 `DISPATCHED`。未获授权且从未执行的单元可进入 `SKIPPED`，原因包含 Job 失败停止或同环境前驱策略停止。已派发未授权时先撤销 attempt。若单元已有授权过的历史尝试且停止后放弃重试，按既有结果收敛为 `FAILED` 或保留已确定的终态。用户取消沿原 `CANCELLED` 路径 |
| ExecutionAttempt | Scheduler 创建 `ASSIGNED`，Aggregator 登记已持久接收后 `RECEIVED`，Scheduler 授权后 `AUTHORIZED`，Aggregator 按 Adapter 启动证据推进 `RUNNING`。最终报告可补齐运行事实。合法完成为 `FINISHED`，基础设施失败为 `FAILED`。未授权可由 Recovery 直接 `REVOKED`。授权后若失联或取消，由 Recovery 持久停止意图并进入 `RECONCILING`，或保留执行态并记录意图，证据齐备后恢复原有效阶段或进入 `FAILED / CANCELLED`。终态禁止重新授予启动权。FINISHED 记录执行结论，复用资源仍走 T10 |
| EnvironmentResource | 占用 `AVAILABLE → OCCUPIED → RELEASING → AVAILABLE`。异常可由 Recovery 从 OCCUPIED 或 RELEASING 转 `QUARANTINED`，待有效证据后进入 RELEASING，若同一占用仍合法且无争用风险，可经核对恢复 OCCUPIED。另有健康 `HEALTHY / UNHEALTHY / UNKNOWN`，由 Recovery 从适配器检查或失联事实更新。只有 AVAILABLE 且 HEALTHY 可分配 |
| OutboxEvent | 创建 `PENDING`，发布 Worker 认领 `CLAIMED`，匹配代次且确认有效转 `PUBLISHED`。失败退避回 PENDING，认领超时可被接管。明确撤销时终结为 `VOID`。PUBLISHED 仅是发布事实，恢复可按 T6 为合法未授权命令重开投递 |
| Executor Journal | Receiver 首次提交 `STORED` 后 ACK，持久登记后 `REGISTERED`。Execution Manager 持久保存授权后 `AUTHORIZED`，单向领用本地启动权后 `LAUNCH_INTENT`，适配器确认后 `RUNNING`，结果与证据待传为 `REPORT_PENDING`，中心确认后 `DONE`。过期/撤销收件经中心确认进 `VOID`。启动不明进入 `UNCERTAIN` 并停止自动启动，核对可恢复 RUNNING 或提交停止证据。取消时已授权条目须经本地启动门处理 |
| CaseExecution | PLANNED，经当前 attempt 的幂等结果更新至 `RECORDED`（PASS、FAIL 或 SKIPPED），或在已授权尝试终结时对缺失结果标记 `INCOMPLETE`。从未获授权且被跳过的单元，其 Case 置为 `NOT_RUN` 并记录原因，无业务测试结论。结果按 attempt 保留。重试时按新 attempt 投影。有效 FAIL 可与 FINISHED 同时成立 |

## 计划关闭与终态门禁

- **Generation Complete**：Manifest 已发布，所有预期范围均由 `DONE` 批次成功生成。**Planning Closed**：所有预期范围由 `DONE / FAILED / ABORTED / CANCELLED` 批次处置，且后续不再生成。若 T2 前永久规划失败或用户取消，分别以 T11 或 T9 持久关闭的原请求范围作为覆盖依据。
- **Execution Settled**：已生成的单元及 EnvironmentRun 均已按各自规则终结，未授权的命令已失效，曾获授权的工作已完成停止或隔离核对。涉及物理资源的工作须走完 T10 安全结束，确认停止并清理，或取得满足原门槛的资源侧隔离及环境可用证据。无物理资源时仍需核实旧启动权已封闭且执行已停止，或已被可靠隔离。
- Aggregator 以 `Generation Complete + Execution Settled` 且无应使 Job 失败的最终执行结论时判定 `COMPLETED`，适用于策略允许的版本跳过及业务测试 FAIL。以 `Planning Closed + Execution Settled` 加持久永久失败或既有执行失败结论判定 `FAILED`。取消以相同关闭及收敛门禁判定 `CANCELLED`，原因由先提交的 Job 级停止事实决定。汇总缓存可异步刷新，终态提交前须以主库事实复核计划范围、子项和收敛条件。
- 仅有持久 `QUARANTINED` 时，资源继续冻结，相关 EnvironmentRun 保持 `BLOCKED` 或释放中，Job 保持 `FAILING / CANCELLING` 或原执行阶段并展示原因。Recovery 按占用、token 和 launch_id 持续对账，直到取得 T10 安全证据。结果裁决可先终结，停止和释放责任继续保留。

## 失败停止与版本后缀

1. 暂时性依赖故障或认领超时可按原范围重试。确定不可恢复，或既定重试策略已耗尽并裁决为永久失败时，Planner 通过 T11 持久记录规划或批次失败、原因和 Job 级停止事实。Planner 关闭剩余批次。Scheduler 关闭未派发单元及其已生成 Case。Recovery 撤销未授权 attempt、使未决 Outbox 失效，并持久请求已授权工作停止。已完成结果及终态保留，授权工作经既有核对和 T10 收敛。Aggregator 使用上述失败门禁。
2. 同一环境的当前版本最终终结且 Manifest 策略禁止继续时，Scheduler 经 T10 持久记录停止决策、前驱和原因。后续无授权版本置为 `SKIPPED`，Case 置为 `NOT_RUN`。未派发的后缀无需创建 attempt、命令或测试结果。已有未授权尝试时，Recovery 先条件撤销并关闭未决 Outbox。EnvironmentRun 按前驱执行结论和安全释放规则终结。测试 FAIL 是否停止由 Manifest 决定，停止默认仅影响该环境。Job 级失败停止或明确 Job 级停止策略才影响其覆盖范围。

## 三种所有权

- JobBatch / Outbox 的拥有者是 Controller 工作实例。以数据库时间、短 Lease 和递增认领代次控制写入。过期可接管。
- 物理占用的拥有者是 EnvironmentRun 或独立 ExecutionUnit。锁定单一物理资源行，分配时递增 Fencing Token。Lease 过期转隔离，保留旧占用。续期、结果与清理核对须匹配对应占用与 token。
- 实际启动归当前 attempt，绑定 executor_id、executor_session_epoch、资源 token 与 launch_id。中心开始授权是可幂等查询的持久记录。当前会话变化不会自动转移已经发出的启动权。

## 启动窗口与安全释放

Executor 在本地用每资源的启动/停止互斥门串行化 Adapter 调用。无资源任务以 launch_id 为门。持久领用启动意图后，在门内核对会话、attempt、token 和授权仍有效，并检查持久停止标记。核对与启动之间仍可能暂停或断网。物理环境的安全依赖下面的释放条件。

1. **停止并清理路径**。先持久化撤销或停止意图。原启动权持有方在同一门内持久关闭该 launch_id 的启动入口，在此前已受理的启动调用全部结清或查明后确认进程及必要子进程停止，再验证环境清理。队列中的启动调用也必须经过此门。证据记录资源、占用、token、涉及的 launch_id、会话、核验来源及清理结论。仅在终止旧 Executor 及其访问能力等足以排除延迟启动时，才可用等价人工核验替代原门证据。
2. **资源侧隔离路径**。可信设备代理持久拒绝旧启动权和访问，包括延迟启动，并验证环境恢复到可用基线。设备只支持对资源 token 隔离时，轮换 token 前不能以该能力关闭同一占用期内的旧 attempt。跨版本依赖启动门或可隔离到 launch_id 的机制。
3. Recovery 对证据及当前占用做 T10 校验，处理过的证据可重试。缺证据继续 QUARANTINED。心跳恢复、Lease 过期、MQ 超时和取消送达仅触发核对。对无法强制隔离的硬件，保守边界是冻结资源直至能证明启动权封闭且环境安全。SQLite 丢盘也须重新建立该证明。

正常完成同样提交停止与清理证据。版本间仅在前驱结果已关闭、旧启动门已封闭且清理满足下一版本要求时推进，保持原资源占用。失败时按计划选择原单元重试、继续下一版本或安全结束。Mock Adapter 可持久跟踪 launch_id、进程树、门关闭和清理，并模拟延迟启动障碍。人工确认留审计，使用同一证据门槛。

## 崩溃对账

| 窗口 | 责任与恢复 |
| --- | --- |
| Journal 已提交、ACK 未发送 | Broker 可重投，Receiver 校验同 ID 同信封后 ACK，Journal 单条记录继续 |
| ACK 已发送、中心未登记 | 本地扫描 STORED 重试登记。中心超时可重新投递同一仍合法的未授权命令。登记成功后可由核对恢复授权步骤 |
| ACK 后进程退出、卷仍在 | 新会话停用旧会话的新动作，扫描旧卷并通过核对提交事实。未授权旧 attempt 可撤销并重新派发新 attempt。已授权旧 attempt 只允许核对、停止或补报，启动权不自动转移 |
| ACK 后卷丢失 | 新卷以新身份注册。Recovery 从中心判断是否曾授权。未授权可条件撤销并新建 attempt。已授权须用 launch_id 查询进程/设备，核验旧启动权关闭与清理，否则保持隔离 |
| 启动调用前后崩溃 | 持久启动意图之后发生不确定性时用 launch_id 对账。确认运行则观察或停止，无法排除已启动或未来延迟启动则阻塞。新 attempt 需要封闭旧权 |
| Journal 永久丢失结果 | Recovery 按 T8 对当前已授权 attempt 裁决基础设施失败，保留已接受结果及回执，缺失 Case 标为 `INCOMPLETE`。结果关闭后继续核对停止和清理证据 |
| 结果提交但响应丢失 | Reporter 重用批次键和摘要。中心先检查已接受记录，匹配返回原凭据，即使原尝试后来已经终结。新提交的迟到结果只审计、禁止覆盖 |

卷应由单进程独占挂载，SQLite WAL 与数据库文件同处持久卷，用 `synchronous=FULL`，写连接逐个设置同步策略。目标文件系统和掉电耐久性需实测。Journal 不可写时停止消费并保持未 ACK。重启时恢复 WAL，保留去重条目直至中心确认最终态且超过允许重投窗口。无中心 ConsumerInbox。链路提供至少一次投递，启动与物理使用的安全依赖授权、核对和实际隔离证据。[SQLite WAL](https://www.sqlite.org/wal.html)
