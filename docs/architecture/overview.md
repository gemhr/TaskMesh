# TaskMesh 总体架构

Stage0 WP2 设计基线。TaskMesh 负责受理、调度、定向交付、结果收敛及物理环境独占。CI 和外部系统通过 REST 触发。DAAS 提供用例和信令资产，TaskMesh 固化重放所需内容。Executor 通过适配器访问测试进程及设备。

## 逻辑组件

```mermaid
flowchart LR
  U[CI / 用户 / 外部系统] -->|REST| A[Gin API]
  A -->|受理、读取、取消意图| DB[(MySQL)]
  subgraph C[taskmesh-controller]
    P[Job Planner]
    S[Scheduler]
    D[Dispatcher]
    R[Outbox Relay]
    F[Recovery Controller]
    G[gRPC Server]
    X[Result Aggregator]
    G --> X
    G --> S
    G --> F
    S -.提交后提示.-> D
    P -.提交后提示.-> D
  end
  P --> DB
  S --> DB
  D --> DB
  R --> DB
  F --> DB
  X --> DB
  D --> MQ[(RabbitMQ)]
  R --> MQ
  subgraph E[taskmesh-executor]
    CR[Command Receiver] --> J[(SQLite Journal)]
    J --> EM[Execution Manager]
    EM --> EA[Execution Adapter]
    EM --> J
    J --> RR[Result Reporter]
    H[Heartbeat Manager]
  end
  MQ --> CR
  EM --> G
  RR --> G
  H --> G
  EA --> DEV[测试进程与设备]
```

| 部署单元 / 模块 | 写入责任与协作 |
| --- | --- |
| API / Gin | 同步持久受理 Job、取消意图、重跑请求、人工释放证据，分页查询。人工证据由 Recovery Controller 裁决 |
| Controller / Job Planner | 固化 Manifest、初始化并认领 JobBatch、提交生成记录，持久记录永久规划或生成失败。模型 A 已合法绑定时调用同一调度写入逻辑 |
| Controller / Scheduler | 选择匹配资源和在线节点，拥有分配、当前 Attempt 建立及开始授权。依照 Aggregator 判定的结果及 Recovery 的安全裁决推进版本，记录策略停止并关闭未派发计划 |
| Controller / Dispatcher、Outbox Relay | 快速路径与扫描补偿，统一更新 Outbox 发布事实 |
| Controller / Recovery Controller | 对账、隔离、撤销未授权尝试、裁决结果永久丢失、核对停止和清理证据及安全释放。与 Scheduler 共用 T10 写入规则 |
| Controller / Result Aggregator | 持久接收登记、运行事实、结果、执行终态与 Job 汇总。Job 取消意图由 API 写入，汇总终态由 Aggregator 写入 |
| Controller / gRPC Server | 校验调用身份，维护 ExecutorNode 会话与心跳，将业务请求交给对应模块 |
| Executor / Command Receiver、Local Execution Journal | 定向消费、持久收件、手动 ACK，Journal 保存本地状态 |
| Executor / Execution Manager、Execution Adapter | 登记、申请授权、持久启动意图、查询或停止进程、清理并保存证据 |
| Executor / Heartbeat Manager、Result Reporter | 同步调用注册与心跳，异步重试控制对账、结果及证据回传 |

REST 同步返回已提交的受理或读快照。生成、派发、执行、聚合与释放异步进行。gRPC 同步返回请求提交结果或控制快照，Executor 可重试。Controller 无内存主节点，多个实例由 MySQL 主库、行锁、代次和条件写协调。候选匹配可预读，权威决策在事务中重查。Outbox 快速提示丢失可扫描补偿。

## 部署关系

```mermaid
flowchart TB
  Client --> API[taskmesh-api 多实例]
  API --> M[(MySQL 权威主库)]
  subgraph CP[控制平面]
    C1[taskmesh-controller 实例 1]
    C2[taskmesh-controller 实例 N]
  end
  C1 --> M
  C2 --> M
  C1 --> Q[(RabbitMQ 集群)]
  C2 --> Q
  Q --> E1[taskmesh-executor 实例 A]
  Q --> E2[taskmesh-executor 实例 B]
  E1 -->|gRPC| CP
  E2 -->|gRPC| CP
  E1 --- V1[(独立 SQLite 卷 A)]
  E2 --- V2[(独立 SQLite 卷 B)]
```

Go 服务使用 Gin、gRPC / Protobuf，中心持久层用 MySQL 8.4 LTS / InnoDB、`database/sql` + `sqlc`，RabbitMQ 使用 `amqp091-go`。Executor 无中心数据库连接。生产模拟使用跨故障域的三节点 RabbitMQ 与三副本 quorum 命令队列，失去多数派时由 Outbox 吸收发布积压。MySQL 决策读写走主库，切换须隔离旧主，具体恢复目标留 WP3。Docker Compose 本地可用单节点 RabbitMQ 与单成员 quorum 队列，验证逻辑与重启，跨宿主复制及多数派故障留生产模拟。各 Executor 使用独立 SQLite 持久卷。Redis、Kafka、Kubernetes 暂缓。可观测组件按阶段接入，补丁版本和兼容组合由 Stage1 验证。[RabbitMQ Quorum Queues](https://www.rabbitmq.com/docs/quorum-queues)

## 负载与系统边界

| 模型 | 设计口径 |
| --- | --- |
| A | 105000 条独立执行记录，首轮各有一条可靠命令。原平台约 9.5 秒为参考，TaskMesh 实测待实施 |
| B | 1 Job、3000 EnvironmentRun、9000 VersionRun、900000 CaseExecution。每环境串行三个版本，初次执行最多 9000 条版本命令 |
| C | 夜间积压叠加人工、紧急、异常、取消、重跑。紧急任务优先选择匹配的可用资源，首期无强制抢占。调度、结果、取消和心跳保留独立于批生成的连接与执行预算 |

TaskMesh 核心流程独立运行。未来 AgentCore 通过标准接口消费带事件 ID 和版本的测试故障事件、提交带幂等键的重跑请求。AgentEvalOps 评估分析和决策质量。事件交付方式及跨项目实现留后续阶段。
