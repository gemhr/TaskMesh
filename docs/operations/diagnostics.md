# 运维诊断

API 在配置独立的 32 字节以上 `TASKMESH_OPS_READ_TOKEN` 后启用 `GET /v1/ops/:kind`。请求使用 Bearer 凭据。运维读凭据、Job 读凭据和 Job Stop 凭据各自独立。API 复用原 8/4 主池，诊断请求另有两个并发槽，超额返回 429。单个请求的数据库预算为 700 毫秒。连接池及查询异常映射为 503。运维 API 在保留现有监听与授权边界的部署中启用。

| 查询 | 参数 | 权威数据和用途 |
| --- | --- | --- |
| `jobs` | `status` 固定 Job 状态 | 状态、是否已有停止事实以及生成完成时间。结合现有 Job progress 查询区分生成、执行和安全停留。当前没有全局最近推进时间。 |
| `environments` | `id` 为 Job ID | 批次、环境状态、当前版本、当前调度资格时间和匹配资源快照。AVAILABLE 与 Session 存活须同时满足。捕获时的资源匹配不会授予资源。 |
| `units` | `id` 为 Job ID | Unit 状态、环境/版本关联与当前 Attempt 指针。 |
| `outbox` | `id` 为 Job ID | 当前 Attempt 的投递状态、重复认领代次、重试计数、租约、下次尝试与可投递时间。原始信封不返回。 |
| `session` | `id` 为 Executor ID | 当前 epoch、租约有效性、退役和注册事实。中心只保存当前租约，无法从该字段区分最后一次写入来自注册或心跳。 |
| `executor-attempts` | `id` 为 Executor ID | 当前及历史 Attempt、T8/T10、持久化发布状态、待核实的历史风险和 Case 历史是否已有冷侧记录。 |
| `attempt` | `id` 为 Attempt ID | 单个 Attempt 的权威状态、身份、启动记录、当前会话、业务结果和安全事实。 |
| `resource` | `id` 为资源 ID | 归属 Job/环境/Attempt、租约、健康、是否隔离以及 T8/T10 和资源结算。 |

列表默认 50、最大 100。使用响应的 `next_after` 获取后续页，无下一页时为 null。Jobs 和 Executor Attempts 按主键，Job 内环境按环境计划键，Unit 和 Outbox 按计划键。默认游标 -1 保留计划键 0。列表读取当前数据，读取期间状态变化可能改变筛选结果，对象不存在返回 404。错误参数返回 400。权限失败返回 401。

## 安全和日志

T8 已接受、T10 已接受、已执行安全结算分别显示。租约存活和 fencing 世代状态只用于排查。安全证据缺失时交给原恢复流程，Job Stop 仍走既有 T9 权限、请求 ID 和事务。运维读入口只包含 GET。没有资源改写或历史风险清除入口。日志保留异常链的首个请求失败、心跳或续期恢复、最终会话或执行取消以及当前合法历史观察，按已有业务身份关联。凭据、认证请求头、数据库密码、Broker 密码、信封正文和原始私有认证字段不返回或记录。

中心不能查询远端 SQLite 的 Reporter 确认记录。先在 Executor 指标查看 `t8_backlog`、`t10_backlog`、`journal_uncertain` 和 `journal_observe_only`，结合样本新鲜度。对已经中心接受、仍疑似未本地确认的 Attempt，在目标 Executor 内通过本地只读 Journal 或其结构化日志核实。遇到数据库权限和网络故障时按权威快照时间判断，避免把缺样本解释为零积压。

## 排查顺序

1. 先在 Grafana 确认异常来自 Broker、API/Controller、租约或 Reporter。
2. 用结构化日志中的 Job、Attempt、Executor 或资源 ID 查询当前权威事实。
3. Broker 恢复后检查 Outbox Confirm 和持久发布状态。DB 恢复后重新检查 Session、epoch、资源绑定和剩余安全资格。
4. 对缺安全证据的资源保持冻结。有合法的停止或结算请求时走现有正式入口，随后对账 T8、T10 和最终资源状态。

可通过 `scripts/verify-stage11-wp1.ps1 -Phase Operations -Monitoring Off -Evidence stage11-wp2` 复现真实查询及 EXPLAIN。独立采集容量验证脚本 `scripts/verify-stage11-wp2-scrape.ps1` 只抓取隔离的合成端点，使用历史真实 Executor 指标样本的结构。

`outbox` 按 Unit 当前 Attempt 投影，历史投递信息可按 Attempt 核对。Case 结果的分页契约见 [Case 结果历史归档](case-history.md)。
