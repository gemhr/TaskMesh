# Stage4 事务 Outbox 与完整链路容量

## 投递与恢复契约

T1–T4 生成稳定的 Unit、Attempt 和 Outbox，已提交的模型 A 批次在 Job 为 GENERATING 或 ACTIVE 且未停止、Attempt 和目标会话仍有效时可投递。T5 按派生到期索引扫描，按固定父行顺序加锁并用 SKIP LOCKED 复核，提交 Owner、数据库时间 Lease 和递增 Generation。发布前复核租约余量，并将原始信封与持久 Unit、Attempt、节点、会话、Manifest 和计划位置绑定比对。MQ 操作在事务外。 [事务规范](../architecture/transactions-and-messaging.md) · [通信契约](../architecture/communication-contracts.md)

Dispatcher 使用 Stage3 PublishPool。NOT_ACCEPTED 表示组件未接纳，NOT_SENT 表示已接纳但未发送，ROUTED 需要有效 ACK 且无 Return。UNROUTABLE 是退回，NACK 是否定确认，UNKNOWN 可能已入队。T6 在主库锁定同样的父行及 Outbox，按资格和所有权裁决。合法 ROUTED 写 PUBLISHED，失败回 PENDING 并递增重试次数，旧代次或失格命令仅保留可记录的历史观察。观察唯一键为消息 ID 与认领代次，原始值发生冲突时拒绝覆盖。COMMIT 响应未知时重读主库并比较 Owner、Outcome、Reason、ReturnCode 和原裁决。未证实结果有限重试，必要时交到期接管。

重试保持原 MessageID 和 Attempt。NOT_ACCEPTED/NOT_SENT、NACK、UNKNOWN、UNROUTABLE 的基础退避分别为 1、5、30、60 秒；指数上限为 30 分钟，后半段随机抖动。无效信封保留原命令、观察及人工处置用的最大重试时间。生成、接纳、收据及回写共用有界额度，持久结算或明确移交后释放。停止扫尾需在上游结束之后发起空扫描，并等待本地额度归零。正常容量以主库目标 PUBLISHED 对账判定完成。

真实进程 F3 已证明在有效确认后、回写前崩溃会产生同 ID、同正文的重复投递。真实 F4 已截获 T6 COMMIT 成功响应并验证主库重读。本阶段提供至少一次投递。Executor 后续以稳定 ID 幂等持久收件，对同 ID 不同正文拒绝或隔离，在 Journal 提交成功后再 ACK。T7 继续独立校验当前尝试、会话与停止事实，执行及结果回传有独立证据。

## 容量结果

| 105,000 条，16 Job / 16 Executor | 完整墙时 | 唯一持久 PUBLISHED/s |
| --- | ---: | ---: |
| 历史 WP3 三轮 | 17.938 / 17.008 / 18.019 s | 5,853.4 / 6,173.5 / 5,827.2 |
| 最终 WP4 独立轮 | 17.140 s | 6,126.0 |

完整计时从首个正式 T1 前到所有目标 PUBLISHED 的主库对账；生成与投递重叠，拓扑、节点、fixture 和计时后验证消费独立。最终轮 105,000 条有效 ROUTED、唯一 PUBLISHED 和实际消费均通过全量对账，队列清空。模拟 Executor 的验证消费不写 Journal。模型 A 的本轮证据覆盖平台级 16 Job，每队列 6,562 或 6,563 条，单 Job 联合实时消费者的十万级容量未测。历史三轮中位 5,853.4/s；10,000/s 仍为待验证设计目标。

容量建议显式采用生成 W4/Batch500/chunk250/池 4，Dispatcher 专用池 2、Claim Batch 250/攒批 2 ms、额度 512、Settlement Batch 128/等待 5 ms，Lease 30 s/发前余量 8 s，发布池 1 Connection/1 Channel/W256。默认构造器保留 256/64。测试使用固定 MySQL 8.4.13/InnoDB（REPEATABLE-READ、redo flush 1、binlog 1、sync 1）、RabbitMQ 4.4.1 单成员 quorum，保留确认、持久化和队列保护。

```powershell
./scripts/benchmark-stage4-wp3.ps1 -Phase Capacity -RunPattern '^TestWP3Capacity$/^capacity$'
./scripts/benchmark-stage4-wp3.ps1 -Phase Recovery -Race
```

尚待验证真实 Broker NACK、长期断网、失格记录大规模扫描与清扫、观察保留、精确 I/O 等待、其他事务的提交响应未知，以及多节点 Broker 接管。
