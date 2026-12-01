# 通信契约草案

## HTTP REST

Gin 暴露 `/v1`。主体由鉴权上下文解析，服务端确定 caller_scope，授权检查覆盖 Job、资源和结果。写入成功表示所述意图已持久化。查询游标按稳定唯一键分页。

| 请求 | 输入与响应 |
| --- | --- |
| POST /v1/jobs | 幂等请求键、来源、选择范围、参数、优先级。202 返回 job_id 和查询位置，同键同摘要返回已受理 Job |
| GET /v1/jobs/{id} | 返回 Job 状态、取消意图、测试汇总、失败停止原因和安全核对阻塞原因 |
| GET /v1/jobs/{id}/progress | 返回批次、单元、收件、授权、运行及终态计数。附聚合时间 |
| GET /v1/jobs/{id}/results | 游标分页，支持单元、结论与可选 attempt 筛选。默认当前有效尝试，历史按 attempt 查询 |
| POST /v1/jobs/{id}/cancel | 可带原因，202 返回持久取消版本。重复返回原意图，已完成且没有取消意图时返回冲突 |
| POST /v1/jobs/{id}/reruns | 新请求键、失败结果选择。202 返回关联原 Job 的新 Job，规划阶段计算依赖闭包 |
| GET /v1/resources | 分页获取能力、健康、占用、token 及隔离原因 |
| POST /v1/resources/{id}/release-confirmations | 操作员主体、证据 ID、当前 token、旧启动权关闭及清理依据。202 返回证据已受理，Recovery 裁决后才释放 |

错误含 400 参数无效，401 未认证，403 无权，404 不存在，409 幂等键内容冲突、取消终态冲突或占用过期，429 背压，503 依赖暂不可用。超时后使用同业务键重试。

## gRPC

调用身份与 Executor ID 绑定。除注册外请求携带 executor_id 与 session_epoch，尝试相关调用携带 execution_unit_id、attempt_id 与需要时的资源 ID/token。服务端在事务中验证。普通调用只接受当前会话。当前会话可经受控核对上报同一稳定节点历史会话的既成事实，须附原 epoch、launch_id 与证据，原授权最多用于停止或核对。心跳与结果以提交后响应为准。

| 方法 | 请求与响应 |
| --- | --- |
| RegisterExecutor | 稳定 ID、启动实例随机 ID、Journal 卷 ID、能力、可达资源。相同实例和卷以当前会话凭据或原注册请求重试，返回同 epoch。不同实例在原会话活跃时冲突。旧会话过期、主动注销或经授权隔离后允许新实例注册，epoch 单调递增。退役后拒绝，不复用已退役 ID |
| Heartbeat | 当前会话、节点状态、活动 attempt 摘要及已观察控制版本。刷新可达性，回传控制版本及需要核对的尝试。资源续期需要匹配占用、token 与当前活动证据 |
| RecordReceipt | message_id、Journal 信封摘要。匹配同一持久收件即返回已登记，明确失效返回可终止 |
| AuthorizeStart | 已登记 attempt、启动条件。同步返回稳定 launch_id、授权身份及期限，重复返回原有效授权。授权过期进入恢复，不凭超时释放 |
| ReportExecution | attempt_id、report_seq、批次摘要、进度、用例结果及可选终结清单。提交后返回接受凭据或缺失序号。永久丢失裁决后，已接受的同键同摘要报告返回原凭据，新报告返回 FAILED_PRECONDITION |
| GetExecutionControl | 当前及待核对 attempt，按控制版本取持久取消/停止意图、授权视图。重连必须对账，旧操作意图以中心事实为准 |
| ReconcileExecution | 提交 launch_id、本地/外部状态与原会话，返回观察、停止、补报或废弃等动作。重复核对有效，恢复通道无旧启动授权 |
| ReportStopEvidence | 证据 ID、受影响启动权、停止、清理或隔离事实。返回已持久接收及裁决状态，同键异内容冲突 |

错误用 INVALID_ARGUMENT、UNAUTHENTICATED、PERMISSION_DENIED、NOT_FOUND、ALREADY_EXISTS（同键异内容或活跃身份冲突）、FAILED_PRECONDITION（过期会话、撤销、状态不符）、RESOURCE_EXHAUSTED、UNAVAILABLE；传输超时重试原键。节点网络重连期间同一进程可恢复当前会话，过期后新注册必须对账。控制请求无须依赖 RabbitMQ。

## RabbitMQ

- 持久 direct exchange `taskmesh.execution.v1`。Routing Key 为规范化稳定 executor_id，队列 `taskmesh.executor.<executor_id>.commands.v1`，唯一绑定由部署或授权的拓扑管理流程建立。Broker 消费凭据约束到该节点队列。首期每个 ID 单活消费，可用 quorum 队列的单活消费者并配合中心会话校验。重复实例注册被拒后不得消费。过期实例断开消费者，无法保证及时断开时，接收超时由中心对账，中心持续拒绝旧会话授权。
- Envelope 含 `protocol_version`、`command_kind`、`message_id`、`execution_unit_id`、`attempt_id`、`executor_id`、`executor_session_epoch`、可选成对的 `resource_id` 和 `resource_fencing_token`、不可变 `manifest_id` 及计划引用/摘要。AMQP MessageId 同 envelope，消息持久化。一条执行命令在 T4 生成并持久固定 ID，所有投递重试字节语义不变。
- 离线停止新派发，短时积压留稳定队列。过期收件触发同 ID 重投或撤销旧 attempt，再按安全条件新建。旧 epoch 的排队命令经中心确认失效后终结。退役冻结注册与派发，先对账未授权、运行、Outbox 与 Journal，安全处置后排空或受控封存旧消息，再删除队列和绑定。
- 按就绪条数/字节设队列上限，使用 `reject-publish` 保留已有积压，按 T6 退避并以节点级背压减少新认领。Env/Case 无独立队列。生产模拟用三副本 quorum，本地单成员仅验证流程。死信队列持久，生产验证 quorum 至少一次死信转发配置，转发异常保留告警并由中心对账。发布、ACK 及受控重放见 [事务与可靠消息](transactions-and-messaging.md)。

[RabbitMQ Quorum Queues](https://www.rabbitmq.com/docs/quorum-queues)
