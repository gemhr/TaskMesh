# Stage5 WP3｜T1 至 Executor 持久收件容量

真实 MySQL 8.4.13、RabbitMQ 4.4.1 和 16 个独立 SQLite 文件。每轮使用 16 个正式 Job、Manifest、稳定 ExecutorID、绑定卷身份、单活 quorum 队列及独立 Consumer 生命周期。16 个 Executor 应用实例在同一 Windows 实验进程内运行。每个实例有自己的连接、Channel、单 Writer 和 SQLite 连接。每条十万级队列分片有 6,562 或 6,563 条正式命令，持久队列的 10,000 条限制保留。

| 样本 | 目标及唯一持久收件 | 主链路秒 | 唯一及实际 Delivery/s | 独立 Broker 排空核验秒 |
|---|---:|---:|---:|---:|
| E0 小规模 | 1,000 | 0.629 | 1,589.7 | 1.053 |
| E1 万级 | 10,000 | 2.183 | 4,580.9 | 0.955 |
| E2 首轮 | 105,000 | 19.623 | 5,350.9 | 1.423 |
| E3 复验一 | 105,000 | 19.084 | 5,501.9 | 1.813 |
| E3 复验二 | 105,000 | 20.454 | 5,133.5 | 1.052 |

主计时从首个正式 T1 前开始，到生成完成、Dispatcher 结束且主库 PUBLISHED 数量和全部 Consumer ACK 调用计数达到预期。上游生成和投递重叠，Executor 收件也可与 T6 重叠。每个 Consumer 已提前接订阅，Journal 初始化、拓扑、最终订阅排空、独立 Broker ready/unacked 指标及逐条正文核验分开计时。Consumer ACK 没有 Broker 逐条回执，正式有效性以三侧记录最终对账确认。

三轮全量通过 224 DONE Batch、105,000 Unit、业务 Attempt、当前指针、Outbox、合法 ROUTED/PUBLISHED、唯一 Journal STORED、实际 Delivery 和逐条 ACK。SQLite SHA-256、正式身份及原字节一致。无缺失、额外、冲突、非预期重投或残留。正式历史 Stage4 T1–T6 独立轮为 6,126.0 条/s；本轮新增了实际 Consumer、WAL/FULL 提交、ACK 和对账完成边界，中位 5,350.9 条/s。该数值是收件链路吞吐。T7、实际执行及 T8 属于后续阶段。

推荐沿用生成 W4、Batch 500、SQL chunk 250；Dispatcher 额度 512、Claim 250/2 ms、Settlement 128/5 ms、池 2、租约 30 秒、发送余量 8 秒；Publisher 1 Connection/1 Channel/W256；每 Executor Prefetch 128、Batch 64/2 ms、SQLite 单连接、单 Writer、逐条 ACK，排空上限 8 秒。完整 SQLite 持久设置保留 WAL/FULL 和自动检查点。

十万级三轮 MySQL 和 Broker 均出现额定 CPU 附近的样本，端到端上限受共享资源与并发事务周转共同影响。滚动资源样本、每分片时序、SQL、批次、延迟和磁盘快照见本地原始数据。10,000 条/s 为长期设计参考。

复现入口为 `pwsh -NoProfile -File scripts/benchmark-stage5-wp3.ps1 -Phase Capacity`，加 `-Repeat` 运行两轮十万级复验。原始证据保存在 Git 忽略的 `.ai/stage5-wp3`。
