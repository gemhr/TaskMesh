# 架构验收

## 业务不变量

1. 同一逻辑提交至多一个 Job，批次生成与进度同提交。冻结快照的分页重放无缺口。
2. 同一物理资源至多一个中心占用。相邻执行不得共用未封闭的旧启动权。无停止、清理或可信隔离证据就保持隔离。
3. 当前 attempt 才能获得授权。投递重复不增加 attempt，旧会话不能取得新启动授权，旧结果不能覆盖当前投影。
4. 正向确认须排除 Return。Journal 提交先于 ACK。授权、实际启动和结果提交单独可观测。
5. 排队取消阻止新授权，已授权执行经停止与清理收敛。测试 FAIL 作为业务结果，可按新 Job 重跑。

## 核心时序

### 夜间 CI、资源竞争与串行版本

```mermaid
sequenceDiagram
  participant U as CI
  participant A as API
  participant P as Planner
  participant C as Controller A
  participant D as Controller B
  participant M as MySQL
  participant E as Executor
  U->>A: 提交夜间 CI
  A->>M: T1 受理
  A-->>U: 202 与 Job ID
  P->>M: T2 固化快照和范围
  P->>M: T3 各批次提交计划
  par 竞争同一资源
    C->>M: T4 锁资源并校验
  and
    D->>M: T4 锁同一资源
  end
  M-->>C: 示例获胜，建立首个 attempt 和 Outbox
  M-->>D: 资源已占用，重新选择
  loop 最多三个获准版本按序
    C-->>E: 经定向 MQ 交付当前版本
    E->>C: T7 收件与授权
    E->>C: T8 结果与停止清理证据
    C->>M: T10 验证旧启动权封闭
    alt 还有版本且允许继续
      C->>M: 保持占用，推进后 T4 赋权
    else 完成或策略停止
      C->>M: 若有后缀则持久停止并关闭后缀
      C->>M: 证据齐备后释放并汇总 Job
    end
  end
```

### 独立任务、快速发布与补偿

```mermaid
sequenceDiagram
  participant P as Planner
  participant W as Dispatcher
  participant R as Relay
  participant M as MySQL
  participant Q as RabbitMQ
  P->>M: T2 确定范围
  loop 生成 105000 独立单元
    P->>M: T3 生成及进度，同事务或后续 T4 建 Outbox
  end
  P-->>W: 提交后快速提示
  W->>M: T5 认领
  W->>Q: 定向持久发布
  alt 可路由且确认
    Q-->>W: Confirm
    W->>M: T6 条件回写
  else 断链、Return 或中心回写失败
    R->>M: 到期后以 T5 新代次接管
    R->>Q: 重投同一 message_id
    R->>M: T6 按新代次回写
  end
```

### 持久接收、崩溃、取消与释放

```mermaid
sequenceDiagram
  participant Q as RabbitMQ
  participant E as Executor
  participant J as SQLite
  participant C as Controller
  participant H as Adapter
  participant U as 用户
  Q->>E: 定向命令
  E->>J: 收件事务提交
  E-->>Q: ACK
  E->>C: T7 两次提交，登记后申请授权
  E->>J: 持久启动意图
  E->>H: 在启动门内核查并启动
  alt 崩溃或启动结果未知
    C->>C: 保留占用并隔离，核对授权和 launch_id
    E->>H: 重启后核对进程，禁止盲目启动
  else 用户取消
    U->>C: 通过 API 提交 T9
    E->>C: 心跳或查询获得持久停止意图
  else 正常结束
    E->>J: 持久化结果和待上报事实
  end
  E->>H: 封闭旧启动入口，核验停止与清理
  E->>C: 重试 T8 与证据上报
  alt 有效证据
    C->>C: T10 推进或释放
  else 证据不足
    C->>C: 保持隔离等待核验
  end
```

### 测试失败与业务重跑

```mermaid
sequenceDiagram
  participant E as Executor
  participant C as Aggregator
  participant U as 调用方
  participant A as API
  participant P as Planner
  E->>C: T8 提交有效 Case FAIL 与正常执行结论
  C->>C: 记录测试失败，按原计划决定是否继续
  U->>A: 指定失败结果与新请求键
  A->>A: T1 新建 Job 并关联原结果
  A-->>U: 返回新 Job ID
  P->>P: 基于原快照计算依赖闭包，T2 固化范围
```

## 故障矩阵

以下是后续验证契约，注入点与断言应分别记录。

| 故障点 | 恢复动作 | 不变量与后续断言 |
| --- | --- | --- |
| T3 批次生成中崩溃 | 回滚并等代次接管 | 在提交前后终止 Planner，核对行数、唯一键、DONE 和快照一致 |
| 两 Controller 同时认领 | SKIP LOCKED 与代次校验 | 并发争用和过期接管，验证旧写零行 |
| 两 Controller 同抢环境 | 锁同一资源行后重查 | 并发 T4 验证仅一当前占用和有效派发 |
| RabbitMQ 不可用或队列拒绝 | Outbox 保留并退避 | 停 broker 或填满队列，恢复后同 ID 送达，原队列不静默丢弃 |
| 消息不可路由 | Return 覆盖 positive confirm，恢复绑定后补发 | 解除绑定并打乱应用通知消费顺序，禁止误标 PUBLISHED |
| Confirm 后 DB 回写失败 | Lease 到期，复用 ID 重发 | 注入 T6 失败，允许重复发布，Journal 仅一条 |
| Executor 重复收到 | 按消息 ID 与摘要去重 | 重复投递，核对单收件及单次启动权领用 |
| Journal 提交但未 ACK | Broker 重投并读既有记录 | 提交后断开，确认去重与可恢复 ACK |
| ACK 后崩溃 | 同盘扫描，重试登记或跨会话核对 | 分别在登记前后结束进程，禁止遗留静默执行 |
| ACK 后卷丢失 | 依据中心授权和外部证据裁决 | 分别测试已授权与未授权，前者缺证据时隔离，后者撤销可重派 |
| 旧会话收到迟到命令 | 校验后终结，禁止授权 | 新旧实例交错消费，断言旧 epoch 无启动许可 |
| 旧 attempt 迟到结果 | 保留审计，先识别已接受回执 | 在新 attempt 后上报旧结果，断言当前投影不变 |
| Lease 过期而进程在运行 | 隔离并持续对账 | Mock 保持进程活跃，断言新任务无法获得资源 |
| 进程停止但未清理 | 保持隔离或释放中 | 注入清理失败，禁止版本推进和新占用 |
| 用户取消运行中任务 | 持久意图，取得停止/清理证据后收敛 | 丢失一次控制响应并重连，验证意图仍有效且等待实物证据 |
| Case FAIL 且基础设施正常 | 正常汇总并支持新 Job 重跑 | 验证 FINISHED 与 FAIL 共存，重跑遵守依赖闭包 |
| 授权后启动前暂停，或启动调用崩溃 | 封闭门或可信隔离，否则核对并阻塞 | 在核查和调用之间暂停旧进程，验证无证据不重分配，迟到启动不可污染新占用 |
| T8 提交后响应丢失 | 原批次键和摘要重试 | 结果和计数只更新一次，回传原凭据 |
| S1 · 夜间必需批次永久失败 | 部分环境已执行或已授权时提交 T11，交错其他 Controller 的 T3、T4、T7，重启恢复分段处置。收敛后交错 Aggregator 终态提交与迟到取消 | 停止提交后无新生成、派发及启动授权。失败和关闭范围可查，未派发计划及未授权尝试收敛，已完成结果保留。安全处置完成后 Job 可进入 FAILED，迟到取消不能改变失败路径或终态。缺少证据时资源保持隔离，Job 展示阻塞 |
| S2 · 首版本终结且策略禁止继续 | 先验证计划齐备时 T4/T7 可派发并授权首版本，随后交错 T10 与下一版本 T4/T7，检查同环境后缀和另一健康环境 | 后缀 SKIPPED、Case NOT_RUN，无后续命令和虚构 attempt 或结果。安全释放后 EnvironmentRun 和 Job 按结论收敛，其他环境继续 |
| S3 · Journal 丢失且缺失结果无法重放 | 在中心接收部分结果后丢卷，核对不可重放并经 T8 裁决，重报已接受与未接受批次 | 已接受结果及原回执保留，缺失 Case INCOMPLETE，attempt 基础设施失败。新迟到结果和旧 attempt 无法覆盖投影。无 T10 证据时禁止释放 |

Stage1 验证真实基础设施与基础 Confirm、Return、消息持久化。Stage3 验证完整异步确认、在途窗口、连接换代及客户端恢复。MySQL 短时不可达场景留执行纵切或故障注入阶段。

## 负载验收方向

- A 保留 105000 个独立单元和对应命令，统计受理、生成、有效 Confirm、Journal 收件与执行终结。
- B 固定 3000 环境、9000 版本、900000 用例，验证环境之间并行和同环境三版本串行。可压缩执行时间，保留任务数量和可比的测试失败分布。
- C 叠加人工、紧急、取消、重跑和依赖故障，验证大批量生成时控制请求仍有保留容量，环境异常后不误释放。容量参数及阈值交 WP3。
