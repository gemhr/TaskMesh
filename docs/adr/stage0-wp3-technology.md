# Stage0 WP3 技术选型补充

沿用 [ADR-001 至 ADR-006](stage0-wp2.md)。本记录说明实现取舍及兼容性锁定方式。

| 选型 | 适用点与替代取舍 |
| --- | --- |
| Go | 适合定向发布、限并发与长驻执行。Python 保留为串行对照；核心 Go 性能收益需可重复归因 |
| Gin | 服务 Job HTTP 受理、鉴权中间件及查询。标准库可作为轻量候选，当前沿用已定路由层；热点在提交与依赖延迟，按端点验证 |
| MySQL 8.4 LTS / InnoDB | 用单库事务、行锁和 SKIP LOCKED 保持控制状态一致。PostgreSQL 也能满足关键原语，缺少切换依据。条件更新的权威在主库，Redis 锁无法替代同事务持久事实 |
| database/sql + sqlc | 池预算和按事务显式绑定，保持批量 SQL、认领及锁语义可审阅。ORM 的逐行行为和隐藏查询增加纳入峰值模型的难度；手写映射可行，生成器减少重复并须验证批量接口 |
| RabbitMQ / amqp091-go | 面向 A 的可控窗口、B 的稳定节点定向命令及 C 的补偿。Kafka 更适合长期回放及订阅，命令节点绑定增加协调；单纯 DB 投递会将远端消费负载转给 MySQL。客户端的独立通知流需要有序成功判定 |
| gRPC / Protobuf | 心跳、授权、批量结果和还原旧事实，版本化契约和明确错误类型。纯 HTTP/JSON 可行，内部采用已定二进制契约和 RPC 超时语义 |
| SQLite | 单节点事务收件、WAL/FULL 和离线待报。裸文件需自建同步、索引与恢复。中心 Inbox 增加中心写放大，当前由本地 Journal 与中心状态对账 |
| Docker Compose | 本地复现实例与持久卷，支持独立 Go 进程对照。Kubernetes 在未确认运维和跨域编排需求时不引入 |

Stage1 检查并锁定 Go 受支持系列与模块版本、MySQL 8.4 补丁和镜像摘要、受支持 RabbitMQ 版本与持久队列策略、amqp091-go 与 Go 兼容性、protoc 与 Go/gRPC 生成器、sqlc 与 MySQL 方言及生成代码、SQLite 驱动和 WAL/FULL 在本地卷上的行为、Compose 与 Docker Engine。记录生成及构建是否可复现、目标操作系统与 CGO 需求、授权角色与真实服务冒烟。完整异步确认、窗口、代际和客户端恢复是 Stage3 工作。各补丁和组合尚未安装或验证。

先用结构化日志、Go Benchmark、pprof 与已有中间件指标验证关键路径；纵切后按需接入 Prometheus/Grafana，跨进程归因时加 OpenTelemetry。Redis、Kafka 和 Kubernetes 按实际瓶颈或需求复审。

[MySQL 8.4 锁定读](https://dev.mysql.com/doc/refman/8.4/en/innodb-locking-reads.html) · [Go database/sql 连接管理](https://go.dev/doc/database/manage-connections) · [amqp091-go](https://github.com/rabbitmq/amqp091-go) · [SQLite WAL](https://www.sqlite.org/wal.html)
