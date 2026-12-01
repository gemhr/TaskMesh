# 领域模型

```mermaid
erDiagram
  JOB ||--o| MANIFEST : freezes
  MANIFEST ||--o{ MANIFEST_ITEM : contains
  JOB ||--o{ JOB_BATCH : owns
  JOB ||--o{ ENVIRONMENT_RUN : plans
  JOB ||--o{ EXECUTION_UNIT : plans
  ENVIRONMENT_RUN o|--o{ EXECUTION_UNIT : sequences
  EXECUTION_UNIT ||--o{ CASE_EXECUTION : tracks
  MANIFEST_ITEM ||--o{ CASE_EXECUTION : specifies
  EXECUTION_UNIT ||--o{ EXECUTION_ATTEMPT : tries
  EXECUTOR_NODE ||--o{ EXECUTION_ATTEMPT : receives
  ENVIRONMENT_RESOURCE o|--o{ EXECUTION_ATTEMPT : uses
  ENVIRONMENT_RESOURCE o|--o| ENVIRONMENT_RUN : occupies
  EXECUTION_ATTEMPT ||--|| OUTBOX_EVENT : dispatches
  JOB ||--o{ TASK_EVENT : audits
```

## 标识、约束和数据所有权

| 实体 | 关键约束与事实 |
| --- | --- |
| Job | `job_id`，唯一 `(caller_scope, request_key)`。保存规范化请求摘要、来源、优先级、原 Job/重跑范围及持久停止事实（用户取消或永久失败，含原因和来源）。同键同摘要返回原记录，异摘要冲突 |
| Manifest、ManifestItem | 每 Job 一个已发布快照，条目唯一 `(manifest_id,item_key)`，有固定顺序、用例、资产版本/摘要、参数、依赖和资源能力。条目 ID 区分同一 Case 的不同参数或重复位置 |
| JobBatch | 唯一 `(job_id,batch_no)`，持久范围与状态、认领代次及失败或终止原因。批次边界沿固定快照的唯一计划键划分 |
| EnvironmentRun | 唯一 `(job_id,environment_plan_key)`，保存当前版本位置、连续占用关联及前驱策略停止决策（前驱、后缀边界、原因），资源跨 Job 复用 |
| ExecutionUnit | 单表执行单元。全局 `execution_unit_id`，唯一 `(job_id,unit_plan_key)`。`VERSION` 行即 VersionRun，必须有同 Job 的 EnvironmentRun 及唯一 `(environment_run_id,version_ordinal)`。`INDEPENDENT` 无环境父级及版本序号，可有资源要求。用外键和类型约束保证形状 |
| CaseExecution | 唯一 `(execution_unit_id,manifest_item_id)`，保存当前有效结果投影。独立单元按需要生成用例记录。尝试结果历史唯一 `(attempt_id,case_execution_id)`，终结后的已接受用例结果为不可变事实。`NOT_RUN` 表示因计划处置跳过且未获授权，`INCOMPLETE` 表示已授权 attempt 缺失结果 |
| ExecutionAttempt | 单一外键 `execution_unit_id`，唯一 `(execution_unit_id,attempt_no)`。单元保存唯一当前 attempt 指针，复合外键保证同单元。绑定 Executor ID、Session Epoch、可选资源 ID 与 Fencing Token、稳定 launch ID。历史保留 |
| EnvironmentResource / ResourceLease | 资源行上的 ResourceLease 保存当前占用、期限及单调 token。版本占用归 EnvironmentRun，独立任务占用归 ExecutionUnit。两种占用均用明确的互斥外键字段。占用期与健康分列 |
| ExecutorNode | 稳定 Executor ID 与可达资源及能力。Session Epoch 单调递增，另记进程实例、Journal 卷身份和会话期限 |
| OutboxEvent | `message_id` 全局唯一，首期执行命令唯一 `(attempt_id,command_kind)`。保存不可变信封及发布状态 |
| TaskEvent | 追加审计，记录关键状态变更、人工证据和拒绝迟到结果。资源事件可携带资源 ID 并省略 Job。状态查询和恢复读取当前业务行 |

业务状态以 MySQL 为准，RabbitMQ 保存待交付命令，SQLite 保存本地收件、启动和待回传事实。模块写入责任见 [总体架构](overview.md)，事务见 [事务与消息](transactions-and-messaging.md)。

## 快照与执行约束

Manifest 引用须能在承诺的重跑窗口内按版本或摘要取回原内容。可变来源先复制必要执行资料至受 TaskMesh 管理的不可变持久位置并验证摘要，再以事务发布引用。复制失败保留可重试规划，无法固化时明确失败。大快照可按固定源版本分块暂存，发布前校验完整性，Planner 只读取已发布快照。分页使用固定唯一计划键及确定的半开区间，版本和用例行从同一稳定计划生成。每批覆盖完整单元及其用例，EnvironmentRun 父记录在 T2 初始化，EnvironmentRun 保存所需批次映射或直接引用覆盖全部版本的单批次，Scheduler 仅在所有相关批次均为 DONE 时开放首版本。

必需批次永久失败后，以固定批次范围及状态表达已生成、失败和已关闭范围。未生成计数按快照范围及已提交计数推导。T2 前无法固化的请求保存关闭范围及原因，未知数量保持未知。已生成但跳过的版本和 Case 记录未执行原因。详见 [计划关闭与终态门禁](lifecycle-and-recovery.md#计划关闭与终态门禁)。

夜间 CI 以环境占用、版本下发、用例记结果。人工、专项、指定版本或外部触发共用 Job 入口，以范围、来源、优先级、依赖、资源要求表达。独立任务省略 EnvironmentRun，按同一事务与消息协议执行。同一环境版本按序推进，整个期间保留同一占用及 token，包括允许继续的版本间清理。

- 重投沿用 attempt 和 message ID。执行重试需旧尝试终结且启动风险已裁决，创建新 attempt 与 message ID。新尝试开始前清空当前结果投影或按当前 attempt 指针查询。
- 测试重跑创建新 Job 并引用原快照和失败结果。按依赖闭包重建前置条件，无法证明单 Case 可独立重跑时按原单元重跑。
- 有效测试 FAIL 属于业务结果，由 Manifest 决定继续策略。执行基础设施中断独立记录，未完成用例显式标记。
