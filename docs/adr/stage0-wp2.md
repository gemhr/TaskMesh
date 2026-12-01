# Stage0 WP2 架构决策

以下六项由总控确认，本文记录理由、候选方案及实施后果。

| ADR | 决策与理由 | 候选方案及实施后果 |
| --- | --- | --- |
| ADR-001 模块化控制平面与分布式执行平面 | 三部署单元，Gin REST、Controller 模块、Executor 节点。MySQL 持权威状态，gRPC 负责执行控制，RabbitMQ 负责定向投递，SQLite 保留本地事实 | 单进程部署难隔离硬件执行，多微服务增加跨服务事务与运维。保留 Controller 多实例和独立执行节点，规模实测后再评估拆分 |
| ADR-002 任务与执行粒度分离 | 夜间按环境占用、按版本下发、按用例记录。版本和独立任务同表执行单元，Attempt 单一外键 | 逐 Case 派发会放大命令数量并打散版本依赖，独立任务套完整层级增加记录和调度成本。单元类型约束明确各自形状 |
| ADR-003 RabbitMQ 定向队列 | 稳定节点一队列，执行命令绑定会话；生产模拟复制队列，本地单节点。发布 Worker 独占 Channel | 公共竞争队列适用于未选节点的任务，会破坏已绑定环境的定向交付。固定 Channel 简化序号、在途窗口和代际恢复 |
| ADR-004 事务发件箱与持久接收 | 业务与 Outbox 同提交，快速发布与 Relay 共认领，Journal 提交后 ACK，中心对账 | 直接双写留下无法确定的失败窗口；执行完才 ACK 会长期占用 broker 未确认交付。当前方案接受重投，必须去重、核对并单独获取启动许可 |
| ADR-005 安全释放 | 控制认领、物理占用、实际启动分别控制。token 单调增长，租约过期隔离，充分证据后释放 | 仅按 Lease 或 Redis 锁释放不能约束旧进程。缺乏强隔离时以可用性换独占正确性，允许 Mock 或等价人工证据 |
| ADR-006 不可变快照与批次恢复 | 版本/摘要与可重放资料固化，Keyset Pagination 与确定性批次，生成和批次进度原子提交 | 活资产分页可能漂移，共享游标可能跨越未提交范围。保存快照和批次进度，占用的容量由 WP3 估算 |

具体规则见 [总体架构](../architecture/overview.md)、[领域模型](../architecture/domain-model.md)、[生命周期与恢复](../architecture/lifecycle-and-recovery.md)、[事务与可靠消息](../architecture/transactions-and-messaging.md)、[通信契约](../architecture/communication-contracts.md) 和 [架构验收](../architecture/architecture-validation.md)。
