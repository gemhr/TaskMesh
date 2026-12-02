# Stage3 WP1 单 Channel RabbitMQ 发布基线

本轮测量正式命令的发布与有效确认。Stage1 的 [历史串行基线](stage1-serial-baseline.md)包含数据库和 MQ，仍按原口径保留。Stage2 最终封存版本的数据库生成和本轮 MQ 发布分别计量。

## 实验口径

Windows 宿主 Go 1.27.4、amqp091-go v1.17.0。Docker Desktop 4.86.0、Engine 29.7.2、Compose 5.3.1，固定镜像 RabbitMQ 4.4.1，实查容器 1 vCPU / 1 GiB。每轮一个发布 Channel，验证 Channel 在计时后消费。使用现有持久 direct Exchange `taskmesh.execution.v1`、16 条持久单成员 quorum 定向队列、稳定 Executor ID 路由，单活消费者，长度上限 10,000 条 / 128 MiB，`reject-publish`。容量轮开始时队列为空，计时期间无消费者，无消息 TTL。

Fixture 直接序列化 Stage2 的 `generation.Envelope`，含稳定 `message_id`（`execute-<attempt_id>`）、Unit、Attempt、目标会话、Manifest ID/摘要、plan_key 和协议版本。每档万级使用相同字节内容和路由，正文 276–291 B，中位约 288 B。正式同步与异步都使用持久消息、mandatory、Publisher Confirm。峰值队列 ready 为 625 条/队列，计时后逐条手动 ACK。

主计时从第一次发布调用前到最后一条收据结算。连接、声明、准备 fixture、Channel 清理、消费对账与导出在计时外。单条确认延迟从进入发送调用到结算，异步另记 Submit 等待；实验端等待复用收据槽包含在整体墙时。单位吞吐使用 ROUTED 数除以墙时。以下延迟为成功收据 P50/P95/P99，重复组表分别记录每轮。

## 实测

| 路径 / 窗口 | 条数 | 秒 | 有效确认/s | 确认延迟 ms | 峰值在途 |
| --- | ---: | ---: | ---: | --- | ---: |
| 异步 16 | 33 | 0.020 | 1,639.4 | 2.59 / 16.51 / 17.54 | 16 |
| 异步 64 | 1,000 | 0.068 | 14,703.8 | 3.11 / 19.12 / 20.63 | 64 |
| 异步 1 | 10,000 | 14.580 | 685.9 | 1.06 / 1.71 / 2.60 | 1 |
| 异步 16 | 10,000 | 1.616 | 6,187.5 | 1.77 / 2.73 / 7.12 | 16 |
| 异步 32 | 10,000 | 0.808 | 12,380.0 | 2.36 / 3.14 / 3.68 | 32 |
| 异步 64 | 10,000 | 0.546 | 18,304.3 | 3.11 / 3.97 / 17.28 | 64 |
| 异步 128 | 10,000 | 0.395 | 25,328.8 | 4.66 / 6.18 / 17.38 | 128 |
| 异步 256 | 10,000 | 0.344 | 29,070.0 | 7.70 / 16.79 / 21.37 | 256 |

| 万级重复轮 | 秒 | 有效确认/s | 确认延迟 ms | 峰值在途 |
| --- | ---: | ---: | --- | ---: |
| 同步 1 | 14.352 | 696.8 | 1.05 / 1.65 / 2.63 | 1 |
| 同步 2 | 14.612 | 684.3 | 1.09 / 1.91 / 4.48 | 1 |
| 同步 3 | 14.481 | 690.5 | 1.05 / 1.69 / 2.66 | 1 |
| 异步 128-1 | 0.393 | 25,424.8 | 4.64 / 6.24 / 18.17 | 128 |
| 异步 128-2 | 0.393 | 25,439.5 | 4.65 / 5.77 / 18.53 | 128 |
| 异步 128-3 | 0.649 | 15,407.7 | 4.68 / 21.54 / 82.83 | 128 |

同步与异步 128 每组各三轮，吞吐中位 690.5 / 25,424.8 条/s，本机 MQ 子链路约 36.8 倍。异步尾延迟存在明显轮间波动。窗口 128 作为下一阶段起点，256 保留作后续容量对照。第三轮 P99 约 82.8 ms，因此当前样本不足以承诺固定尾延迟。

14 轮共 121,033 条。每轮发布调用、有效确认、Broker ACK、实际消费和唯一 ID 数相等，NACK、Return、Unknown、未发送、重复、缺失、额外以及内容或路由差异均为 0。每条核对消息属性、正文和真实路由，ACK 后队列回到空。异常分支另有 33 条真实多生产者混合路由，含 11 条 Return 312，同时观察到 ACK，全部判为不可路由。

同步重复组发布工具观测 RSS 最大约 23.5 MiB、进程累计 CPU 采样下界 0.84–1.66 s。异步组约 24.2 MiB、0.75–0.83 s。工具采样约 100 ms，范围包含计时后的验证消费。Broker 轮后采样内存为 130.6–325.8 MiB，原始 CPU 样本照录，发布窗口内精确 CPU/RSS 峰值为 NOT_MEASURED。

## 发布语义与实现

`NewAsyncPublisher` 创建专用 Confirm Channel，底层连接使用已有 `broker.Dial`，调用方拥有连接。一个 Owner 负责发送、通知归并、终态结算与关闭。调用方经无缓冲入口提交请求，窗口满时不接受新请求，调用方的 Context 可中断等待。每个已受理请求有容量 1 的收据，即使调用方离开也能结算。内部 pending、ID 映射、两个通知缓冲及客户端确认账本均受窗口约束，单 Channel 最多 512。调用方提供稳定 MessageID、Exchange、RoutingKey 和不可变正式消息体；生产命令 ID 即正式 Envelope 的 message_id。发送始终使用 mandatory、持久消息和 application/json。

- 新 Channel 从序号 1 开始；发送前绑定进程内代际、序号和 MessageID。冻结客户端 v1.17.0 在发送路径递增计数，失败可回退本地序号，但网络结果仍归 UNKNOWN，整个会话停止，不复用序号。SDK 将 multiple 展开为有序 Confirm。
- RabbitMQ 对不可路由的 mandatory 发布在对应 Confirm 之前发送 Return。v1.17.0 同一帧读取循环同步把 Return 交给监听缓冲，再处理 Confirm。两缓冲各为窗口大小，同一未结算消息最多占用每个缓冲的一格。释放前必先排空 Return，客户端 5 s 满缓冲丢弃分支在该约束下不会触发。Return 以有界唯一在途 ID 匹配，ACK 伴随 Return 结算 UNROUTABLE；只有有效 ACK 且无 Return 才 ROUTED。
- 提交失败且尚未受理时未发送；Owner 还会在写前拒绝取消、停止及重复在途 ID，收据为 NOT_SENT、序号 0。结算完成后允许同 ID 重投，上层仍需保证业务幂等。NACK 单独结算。发送异常、超时、代际关闭、会话取消、序号或 Return ID 异常保守结算 UNKNOWN，所有在途收据各完成一次。组件不重发。
- Submit 的 Context 约束接纳；会话 Context、确认时间及 Close 控制在途生命周期。正常 Close 停止接纳，排空并关闭专用 Channel。若调用方先超时，Owner 继续按会话规则结算。v1.17.0 的 PublishWithContext 不会打断已进入的写调用，WP1 通过已有 Dial 的套接字写期限限制发送 I/O。异常后更换 Channel 或连接由上层负责。

[锁定客户端源码](https://github.com/rabbitmq/amqp091-go/blob/v1.17.0/channel.go) · [确认排序实现](https://github.com/rabbitmq/amqp091-go/blob/v1.17.0/confirms.go) · [RabbitMQ 发布确认](https://www.rabbitmq.com/docs/confirms)

## 复现

在仓库根目录运行 `./scripts/benchmark-stage3-wp1.ps1`。正式原始证据为 `.ai/stage3-wp1/tm-stage3-wp1-8574624f/`，包含每轮 JSON、fixture 和程序指纹、新旧窗口、工程测试、资源及命令。独立项目结束后清理临时容器和卷。Publisher Confirm 对应 broker 发布端点，验证消费者对账属于实验。Executor Journal 和执行状态尚未纳入本链路。
