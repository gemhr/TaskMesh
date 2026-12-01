# 本地与模拟生产部署

所有预算为起点。WP1 记录 Windows 11、i5-14600KF（14 核/20 逻辑处理器）、31.85 GiB RAM、D 盘剩余约 335.5 GiB；Docker Engine 当时不可达，本次未复测。Stage1 复查 WSL2、Docker Engine 与虚拟磁盘位置、实际可用空间、镜像和卷持久性。

## 本地真实验证

Docker Compose 使用单 MySQL、单节点 RabbitMQ（单成员 quorum）、真 HTTP/gRPC/AMQP 与每 Executor 独立 SQLite 卷，执行适配器用 Mock。可在宿主直接运行 Go 进程，记录 Docker 与宿主的网络桥接、CPU/RAM、卷和时钟差异。本地建议 WSL2 上限 12 逻辑线程、18 GiB，约留 14 GiB 给 Windows、IDE 和工具。若部分 Go 进程在宿主运行，在同一整机预算计入。性能轮为独占场景，各轮复用或独立管理卷，A/B 分别预留 61/72 GiB 服务卷，镜像、构建缓存和虚拟盘增长空间另计，按实际存放盘复核。

| 本地场景 | API / Controller / Executor | MySQL、RabbitMQ CPU / RAM | Go 服务合计 CPU / RAM | SSD 预算 |
| --- | --- | --- | --- | --- |
| 日常功能 | 1 / 1 / 1 | 2 / 2 GiB、1 / 1 GiB | 2 / 1.4 GiB | MySQL 10、MQ 5、Journal 1 GiB |
| 竞争与故障恢复 | 1 / 2 / 3 | 2 / 3 GiB、2 / 2 GiB | 4 / 3 GiB | 20、8、每 Executor 1 GiB |
| A 十万级 | 1 / 2 / 8 虚拟 | 4 / 6 GiB、3 / 3 GiB | 4.5 / 4 GiB | 30、15、每 Executor 2 GiB |
| B 百万级夜间模拟 | 1 / 2 / 6 虚拟 | 5 / 7 GiB、2 / 2 GiB | 4.5 / 5 GiB | 50、10、每 Executor 2 GiB |

日常和竞争场景的每 API、Controller、Executor 示例为 0.5 vCPU/0.25 GiB、1 vCPU/0.75 GiB、0.5 vCPU/0.4 GiB，日常闲置可共享。A/B 用合计预算按吞吐分配供给，A 初始 API 0.5、Controller 共 2、Executor 共 2 vCPU，B 初始 API 0.5、Controller 共 2、Executor 共 2 vCPU。性能轮保留至少约 4 GiB 给 WSL 页缓存和运行时，按 VM 内压力收缩池。观测先取日志、pprof、DB 和 broker 指标。轻量 Prometheus/Grafana 可额外给 1 vCPU、1 GiB、5 GiB，性能轮必要时外置并记录。容量均为场景配额或卷预算，资源用量由实测验收。

B 保留 3000 个环境的独占资源 ID、每环境三个串行版本、900000 Case，运行 6–8 h 可按固定种子缩为 6–8 min（约 60 倍）并保留相对运行时间及明确同步波。每个虚拟 Executor 管多个 Mock 环境，不为每环境创建进程。保持真实控制时钟、因果依赖、T10 证据、故障注入顺序和 gRPC 批次条件。普通压缩轮保留端到端并发，若本地资源不足，限制逻辑槽并报告真实完成窗口。生产结果分布单测，可重放 31–42/s 与 5000/s 等输入，避免把压缩后峰值直接外推。安全/恢复场景使用原定时器或显式记录测试定时差异。

## 模拟生产

下列为 TaskMesh 模拟生产候选配置。额度结合 [容量计算](capacity-planning.md)，CPU 与磁盘吞吐需用真实实现校准。普通量级与 A 专项峰值分别验证。

| 服务 | 副本与每副本 vCPU / RAM | 存储 | 网络与扩容 |
| --- | --- | --- | --- |
| API | 2 × 2 vCPU / 2 GiB | 20 GiB SSD（系统日志） | 1 Gbps，按 API p95、CPU 加 1 实例 |
| Controller | 3 × 4 vCPU / 8 GiB | 40 GiB SSD | 1 Gbps 起，模型 A 峰值观察 NIC、连接池及主库，加 1 实例前核对主库余量 |
| MySQL | 1 Primary + 1 Replica，均 8 vCPU / 32 GiB | 各 250 GiB 高耐久 SSD/NVMe，独立备份池起步 200 GiB | 生产模拟 10 Gbps 端口或同等共享链路，按流量实测。优先扩主机与 I/O，历史读独立扩 |
| RabbitMQ | 3 × 4 vCPU / 8 GiB，关键队列三副本 | 各 100 GiB SSD/NVMe，专用卷 | 1 Gbps 起，8 KiB 极端分布/故障流量可选 10 Gbps，扩节点后分配队列 leader、验证副本和多数派 |
| Executor | 约 30 × 4 vCPU / 4 GiB（远程适配器） | 20 GiB SSD 含独立 2 GiB Journal 卷 | 1 Gbps 节点或等效共享网络，按站点设备可达和执行槽扩节点 |
| 不可变资产与历史 | 独立持久介质 | 资产起步 250 GiB（30 日预算），长期按引用期增长；历史首期按约 500 GiB/年度未压缩数据再加备份余量，独立冷热预算 | 以快照获取、归档及恢复读写校准，禁止到期破坏引用 |

RabbitMQ 三节点分布跨三个故障域，任两成员可形成多数派并选举，选举期间有短暂停；失去多数派则对应队列不能正常发布确认和交付，Outbox 等待补偿。API/Controller 分散故障域，MySQL 主副跨域并验证复制延迟、旧主隔离和备份恢复。主从拓扑需要单独的提升与客户端切换流程，首期模拟人工演练，异步复制存在数据缺口。Executor 按站点与真实设备可达性部署，切换仍需要 T10 安全证据。单宿主 Compose 仅覆盖进程级恢复与真实协议，跨域隔离、复制可用性、主库切换均在独立实验验证。[RabbitMQ Quorum 队列](https://www.rabbitmq.com/docs/quorum-queues)
