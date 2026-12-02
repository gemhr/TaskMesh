# Stage5 WP2｜RabbitMQ 持久消费容量

隔离的 RabbitMQ 4.4.1 与本地真实 SQLite。每轮单 Executor、单 Connection、单 Channel、单 Writer、Manual ACK。消息由正式 PublishPool 预先写入单活 Quorum Queue。使用正式 Stage4 Envelope，队列 10,000 条上限保留。计时从 Consumer 启动到所有逐条 ACK 调用返回，包含建连、订阅、校验、Journal 提交。预发布、Journal 初始化、退出后的 Broker ready/unacked 查询及原始正文对账在计时外。

| 样本 | 总输入 / 唯一 | Prefetch / Batch | 首轮唯一/s | 复验唯一/s | 复验输入/s | 复验收件 P99 / 提交后 ACK P99 |
|---|---:|---:|---:|---:|---:|---:|
| 千级 | 1000 / 1000 | 128 / 64 | 7,916.4 | 14,028.1 | 14,028.1 | 3.6 / 1.0 ms |
| 万级基线 | 10000 / 10000 | 128 / 64 | 19,182.2 | 17,937.6 | 17,937.6 | 5.1 / 1.4 ms |
| 较大窗口 | 10000 / 10000 | 256 / 128 | 30,575.5 | 14,386.2 | 14,386.2 | 10.4 / 2.6 ms |
| 10% 重复 | 10000 / 9000 | 128 / 64 | 17,294.6 | 14,670.8 | 16,300.9 | 5.2 / 1.5 ms |
| 50% 重复 | 10000 / 5000 | 128 / 64 | 10,929.6 | 3,268.2 | 6,536.4 | 5.3 / 1.6 ms |

最大攒批等待统一为 2 ms。每轮实际 Delivery 与 ACK 调用等于总输入，唯一 Journal 条数等于唯一输入。消费关闭排空后，Broker ready/unacked 均为 0。完整正文、目标、epoch、Manifest、Unit、Attempt 和 plan_key 可从保存的原始信封恢复，基准逐字节独立核对。

建议 WP3 先用 **Prefetch 128、Batch 64、等待 2 ms、SQLite 单连接和单 Writer**。Prefetch 256 / Batch 128 减少提交，但两轮吞吐对照反转，复验尾延迟也较高。压力数据以实际主机为准，不能替代后续完整链路容量。复现用 `pwsh -NoProfile -File scripts/benchmark-stage5-wp2.ps1`，原始数据位于 Git 忽略的 `.ai/stage5-wp2`。
