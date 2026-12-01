# 事务与可靠消息

以 MySQL 主库提交为中心业务边界。锁顺序由实现统一为 Job → Batch（若需）→ EnvironmentRun → ExecutionUnit → ExecutorNode → EnvironmentResource → ExecutionAttempt → Outbox，缺席对象跳过。T3、T4 和 T7 开始授权持 Job 共享锁核对停止事实至提交，T2、T9 和 T11 持 Job 排他锁；汇总和计划计算放在短写事务之外。避免反序锁定，死锁时有限重试整笔事务。外部 IO 一律在数据库事务外。

| 事务 / Owner | 原子操作与并发控制 | 幂等与失败恢复 |
| --- | --- | --- |
| T1 Job 受理 / API | 插入 Job 及请求摘要，重跑记录引用原快照与范围 | 唯一 caller_scope、request_key。异摘要冲突。丢回应可重复调用 |
| T2 快照发布 / Planner | 锁 Job 检查停止事实，发布已完整固化的 Manifest，初始化 EnvironmentRun、确定范围的 JobBatch 与状态 | 每 Job 唯一快照，每范围稳定编号。未提交则重试，暂存资料可复用 |
| T3 批量生成 / Planner | 持 Job 共享锁校验未停止，锁 Batch 核对当前代次和有效期限，用批量 SQL 写单元与 Case，标记 DONE 同事务提交 | 固定范围与业务唯一键。认领使用短事务及 SKIP LOCKED。中途崩溃回滚后重认领，DONE 重试返回已有进度 |
| T4 分配与赋权 / Scheduler | 持 Job 共享锁检查未停止。在 EnvironmentRun 锁内检查计划齐备、无适用后缀停止及目标正是当前可执行版本。首版本在计划齐备后可由 T4 直接分配，后续版本须由 T10 放行；同版本重试须满足既有恢复条件。锁目标资源行，检查安全占用和在线会话，必要时分配并递增 token，更新当前 attempt、单元状态和 Outbox | 当前 attempt 条件与唯一约束防并发双发。失败无部分占用。模型 A 已具合法绑定时在 T3 内调用同一写入，否则单独 T4 |
| T5 认领 / Dispatcher 或 Relay | 索引扫描到期 PENDING 或过期 CLAIMED，FOR UPDATE SKIP LOCKED，写 owner、DB 时间 Lease、递增代次并提交 | 单一认领规则。发送在事务外。死进程留下的认领到期后接管 |
| T6 发布结果 / 发布 Worker 或 Recovery | Worker 按 owner、代次、有效期及 CLAIMED 条件回写 PUBLISHED 或退避。Recovery 对当前仍合法且无适用停止事实、未授权且收件超时的命令按条件重开投递，或撤销并使未决 Outbox 失效 | 重开复用 message_id。晚回写零行。已确认而回写失败时重发，消费去重 |
| T7 接收与开始 / Aggregator、Scheduler | 接收登记独立提交，校验信封、当前 attempt 和目标会话。开始事务持 Job 共享锁复核未停止，锁 EnvironmentRun 核对目标仍是当前可执行版本且无适用后缀停止，并校验持久接收、会话、当前指针与资源占用/token，写 AUTHORIZED 与稳定 launch_id | 仅在未停止且授权仍有效时，重试返回同一可启动凭据。提交丢回应时查询。已撤销或旧会话不能获得可启动凭据 |
| T8 结果 / Aggregator，永久丢失裁决 / Recovery | 锁 Job、单元、必要的会话/资源与 attempt，先核验已接受批次键及摘要，再校验新写入权限、当前 attempt/token。原子写批次凭据、Case 历史/投影、运行或结果状态 | 唯一 attempt 与 report_seq。最终报告声明最后序号及执行结论，收齐后终结。乱序可先收存或返回缺口，禁止终态倒退。历史会话只能通过受控核对补报匹配的既成事实 |
| T9 取消 / API | 在 Job 排他锁下持久标记取消版本和时间，追加事件。仅在尚无 Job 级停止事实时建立取消路径，若快照尚未发布则同时关闭原请求范围。Scheduler 及 Planner 的后续事务见此即拒绝启动或生成 | 重复取消返回现有意图。异步撤销未授权尝试并关闭未发命令，执行中由心跳/核对取停止意图 |
| T10 后续版本与释放 / Scheduler、Recovery | 锁同一占用，检查冻结的完整证据是否覆盖当前及仍可能启动的尝试，核对 token 与当前指针，再确认安全推进、释放或隔离。持 Job 共享锁后锁 EnvironmentRun，在当前版本终结且重试决策已经确定后，以最终结论及 Manifest 策略先持久裁决。禁止继续时记录后缀停止及原因，即使释放证据尚不足也可提交停止决定。允许继续且证据齐备时保留占用、放行下一版本再由 T4 赋权 | 证据 ID 和占用条件防旧证据越权。无证据保持阻塞，失败后重试。释放与推进择一，Job 级停止禁止推进 |
| T11 永久规划/生成失败 / Planner | 锁 Job 排他，核对首个 Job 级停止事实。批次失败时再锁 Batch，核对认领代次、有效期及未完成状态，同事务标记 `FAILED` 并持久记录 Job 失败停止及原因。T2 前失败时原子关闭原请求范围并记录停止原因 | 条件写保证 DONE 不回退，首次提交的 Job 级停止事实决定失败或取消路径，重复裁决返回原事实。提交后由各责任方扫描续办 |

### 停止决策与分段处置

T9/T11 与 T3、T4、T7 以同一 Job 行序列化。先提交的生成批次或派发保留其历史，失败停止提交后不得再生成、派发或发放可启动凭据，含 T7 重试。已授权的工作走停止与证据路径。失败事实优先于异步清扫生效。Aggregator 提交 Job 终态时也持同一 Job 排他锁，按当前停止事实复核终态门禁。若终态先提交，T9/T11 不得建立新的停止事实，已有事实的幂等查询仍可返回。

Planner 按 Job 停止事实分批条件关闭剩余 PENDING/CLAIMED 批次，使旧认领失效。Scheduler 按 Job 或 EnvironmentRun 停止事实关闭未派发单元，并同事务标记 Case 为 NOT_RUN。Recovery 对已派发未授权单元按当前指针和未授权条件撤销 attempt，关闭未决 Outbox，再按单元历史关闭计划及对应 Case。已授权工作持久记录停止意图，按既有结果与安全规则推进。各处置按现有状态和持久停止原因幂等重扫，已接受结果不回退。Aggregator 依据主库范围和子项事实复核终态，异步清扫未完成时继续等待。

T10 的后缀停止与放行使用同一 EnvironmentRun 行锁和当前版本条件，只能决策一次。T4/T7 用同一锁检查放行与停止事实，禁止预派发后缀。无须等待释放证据即可关闭后缀，物理释放仍由 T10 校验证据。

### T8 永久结果丢失

Recovery 在确认当前已授权 attempt 有缺失结果，且依据卷损毁、适配器或可用数据源核对能证明结果不可重放后，按 T8 锁序与正常上报互斥。超时或暂时失联只触发核对。事务校验当前 attempt、授权身份及尚未关闭结果，原子记录丢失裁决和原因、保留已接受结果与回执、将缺失 Case 置为 INCOMPLETE，并以基础设施失败关闭 attempt。正常完成仍须收齐声明序号，永久丢失裁决无需补造序号。若并发正常上报已收齐并终结，裁决无效。若裁决先提交，后续仅已接受的同键同摘要报告返回原凭据，新结果拒绝并审计，旧 attempt 无权变更当前结果投影。单元按既有重试或失败策略推进，重试仍需关闭旧启动权且符合 T4，T10 释放门槛及 Recovery 对账职责继续适用。

所有快速发布提示均在 T3/T4 提交之后发出。预读、快速提示和有界 Channel 只优化延迟，数据库持久范围负责恢复。批次独立生成，不设共享推进游标。批量 SQL 和有界 Worker Pool 对大任务背压，独立限制批量连接和并发，给调度、响应查询、结果、取消、心跳预留连接预算，避免 Handler 持数据库连接等待队列。[MySQL 8.4 锁定读](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking-reads.html)

## 发布端

- 每个 Controller 维护长寿命发布 Connection，由单一恢复循环按退避重连。固定 Worker 各独占 Confirm Channel。关闭或协议异常淘汰对应 Channel，Connection 断开时废弃整代 Channel。重建后注册通知并确认配置，再接新认领。
- 每 Channel 维护有界在途窗口，发布前记录 `(connection_generation, channel_generation, publish_seq) → (message_id, claim_generation)`。Return 用 message_id 映射当前 Channel 内唯一在途发布。代际隔离迟到通知。窗口满暂停认领或发送，缓冲、发布和确认均受时限约束。
- `mandatory` 发布成功要求 positive confirm 且有证据排除相应 Return。Broker 对不可路由的 mandatory 发布先发送 Return，再确认。应用必须按帧顺序归约 Return 与 Confirm。Stage1 做真实基础设施及基础 Confirm、Return、持久化冒烟。Stage3 验证完整异步确认、在途窗口、连接换代和客户端恢复，并验证所选客户端组合：若所选版本能证明 Return 已同步入缓冲且无丢弃，再由同一 Worker 收到 Confirm 后先排空 Return 并归约。若版本有独立异步通知队列，则接入有序帧分发能力后再启用成功回写。仅靠两个通知通道的 select、固定等待或空读均不能证明顺序。无法证明的发布结果归未知。
- Return 记不可路由并核对绑定/退役，Nack 退避，断连或超时视未知并换 Channel。正向确认后中心回写失败或 Lease 接管均可重发同一 ID。旧认领即使完成网络调用也不能覆盖新代次。已撤销命令即使到达，中心拒绝其开始授权。

[RabbitMQ 发布确认](https://www.rabbitmq.com/docs/confirms) · [amqp091-go 通知顺序限制](https://github.com/rabbitmq/amqp091-go)

## 消费端

手动逐条 ACK，Prefetch 受 Journal 写入能力限制，与实际执行并发分别控制。先提交 SQLite 再 ACK。重复命令读同 ID 与信封摘要，只有一致才按既有收件处理。SQLite 暂不可写则暂停并让未确认交付在断连后重投，避免即时循环 Nack。格式/版本不支持、身份不匹配或同 ID 内容不符进入持久死信/审计，中心对仍有效 attempt 做对账，不直接启动。明确失效的旧会话命令可持久标记后 ACK。消费者若发现命令目标 epoch 更新，应停止消费并关闭 Channel，使未确认交付回队列。其余无法确认的命令可存入 Journal 等中心核对。死信重放经中心核验合法性并走 T5/T6，原命令复用 ID，业务重试另建 attempt。
