# TaskMesh Stage0 冻结基线

2026-12-01（北京时间） · Stage0 Gate 为 **PASS_WITH_RISKS**。

## 业务范围与架构

TaskMesh 为基带验证提供任务受理、计划生成、可靠下发、资源调度和结果恢复。约 300 人使用约 3,000 套测试环境。夜间每环境三个版本串行、环境间并行，每环境通常耗时 6–8 小时；白天约 5,000 次人工请求，执行比例待测。DAAS 提供资产，测试工具经适配器接入。本地使用 Mock，核心可独立运行。

冻结 API、Controller、Executor 三部署单元。采用 Go/Gin、gRPC/Protobuf、MySQL 8.4 LTS/InnoDB、database/sql + sqlc、RabbitMQ/amqp091-go、SQLite WAL/FULL 和 Docker Compose。MySQL 保存中心权威状态，RabbitMQ 每稳定 Executor 一条定向队列，Executor 不直连 MySQL。VersionRun 与独立任务共用 ExecutionUnit，Manifest 不可变并支持确定性批次恢复。 [总体架构](overview.md) · [领域模型](domain-model.md) · [架构决策](../adr/stage0-wp2.md) · [技术选型](../adr/stage0-wp3-technology.md)

## 负载与可靠性

| 模型 | 冻结口径 |
| --- | --- |
| A | 105,000 独立执行单元及对应可靠消息。10,000 条/秒是持久生成及有效发布确认的设计参考，受理、生成、确认、Journal 收件、执行完成分别统计 |
| B | 1 Job、3,000 环境、9,000 版本、900,000 CaseExecution；按环境占用、按版本发命令、按 Case 记结果 |
| C | 约 5,000 人工请求/日叠加夜间 CI、紧急任务、重跑及异常恢复。执行比例、资源能力分布和峰值窗口为规划假设 |

Transactional Outbox 与业务事实同提交，快速发布与补偿共用认领。有效 Confirm 须排除 Return，重投复用消息 ID。Journal 提交后 ACK，实际启动经 T7。租约失效先隔离，T10 取得旧启动权封闭和停止清理或可信隔离证据后才可复用。T11 持久记录永久失败停止，Job 按计划关闭与执行收敛判定终态；前驱停止可关闭本环境后缀。T8 永久结果丢失保留已接受结果及回执，缺失记 INCOMPLETE，安全释放规则继续生效。 [事务与消息](transactions-and-messaging.md) · [生命周期](lifecycle-and-recovery.md) · [验收场景](architecture-validation.md) · [负载模型](../capacity/workload-models.md)

## 拓扑与待验证事项

本地 Compose 采用单 MySQL、单成员 RabbitMQ 和独立 SQLite 卷。API/Controller/Executor 的日常、故障、A、B 场景分别为 1/1/1、1/2/3、1/2/8、1/2/6，性能场景分开运行。模拟生产从 2 API、3 Controller、MySQL 主副各一、跨三个故障域的 3 节点 RabbitMQ 三副本 quorum、约 30 Executor 起步。规格、吞吐、SLO、RPO/RTO 均为候选；主副切换需单独演练。 [容量计算](../capacity/capacity-planning.md) · [部署拓扑](../capacity/deployment-topology.md) · [性能目标](../capacity/performance-targets.md)

待验证项目包括 Docker Engine、代码生成及驱动组合、主库锁与存储增长、Confirm/Return 通知归并、真实吞吐、复制与切换，以及真实设备的安全取证能力。缺少安全证据时物理环境保持隔离，隔离持续时间无固定恢复承诺。

## 后续路线

Stage1 建工程基础与串行基线；Stage2 完成确定性批量生成；Stage3 实现完整异步确认、窗口、连接换代与恢复；Stage4 实现 Outbox 及多实例补偿，验证 A 的持久生成与发布；Stage5 资源调度；Stage6 Executor、Journal 和 gRPC，完成 A 的完整链路及单环境三版本纵切；Stage7 生命周期、隔离与恢复；Stage8 MySQL 和历史数据治理；Stage9 观测、性能及故障注入；Stage10 在独立闭环验收后评估 AgentCore 集成。Python 与 Go 串行对照后，逐步测批量 SQL、有界并发、异步确认和 Outbox 多实例。 [性能实验方案](../performance/benchmark-plan.md)

| Stage1 建议工作包 | 验收边界 |
| --- | --- |
| WP1 工程与工具链 | 建立最小 Go 工程及复现命令，确认 Engine、Compose、protoc、sqlc 并锁定实际依赖版本 |
| WP2 基础设施与冒烟 | 运行真实 MySQL、RabbitMQ、SQLite 持久卷，验证基础 Confirm、Return、重启持久性 |
| WP3 串行基线 | Python/Go 以一致数据、事务及同步确认条件复现实验，记录覆盖和缺失的端点、可靠性语义及环境配置 |
