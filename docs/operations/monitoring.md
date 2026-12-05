# TaskMesh 监控部署

监控使用独立 HTTP 监听和 Prometheus Pull。API、Controller 和 Executor 在 `TASKMESH_METRICS_ADDR` 为空时关闭监听和应用计量。裸部署可设为 `127.0.0.1:9100`，跨主机部署使用运维私网地址。默认 Compose 只启动业务组件。叠加监控配置后，三个指标端口只在 Compose 网络可达。Prometheus 和 Grafana 管理入口分别发布到本机 9091、3000。

## 启动

继续按项目现有方式设置 MySQL 和 RabbitMQ 连接参数。通过部署环境提供两项独立凭据 `TASKMESH_MYSQL_EXPORTER_PASSWORD` 和 `TASKMESH_GRAFANA_ADMIN_PASSWORD`。提供 `TASKMESH_METRICS_DB_USER` 和 `TASKMESH_METRICS_DB_PASSWORD` 时，Controller 的权威采样使用指定账户。建议用独立只读账号，仅对三个业务表授予 SELECT。多个 Controller 共享同一个采样账号时，账户连接上限应覆盖采样副本数。

```powershell
docker compose -f compose.yaml -f compose.monitoring.yaml --profile monitoring up -d --wait mysql rabbitmq
./scripts/migrate.ps1
```

在上述数据库中，经已授权 DBA 会话部署以下账户。示例密码位置由部署机在本地替换。Exporter 只采集全局状态与变量，无业务库授予权限，连接数上限 1。

```sql
CREATE USER 'taskmesh_metrics'@'%' IDENTIFIED BY '<部署密码>' WITH MAX_USER_CONNECTIONS 1;
CREATE USER 'taskmesh_observer'@'%' IDENTIFIED BY '<独立采样密码>' WITH MAX_USER_CONNECTIONS 1;
GRANT SELECT ON taskmesh.outbox_events TO 'taskmesh_observer'@'%';
GRANT SELECT ON taskmesh.environment_runs TO 'taskmesh_observer'@'%';
GRANT SELECT ON taskmesh.environment_resources TO 'taskmesh_observer'@'%';
```

```powershell
docker compose -f compose.yaml -f compose.monitoring.yaml --profile monitoring up -d --build
```

Prometheus 默认 15 秒采一次，单次最多 5 秒。各实例在 `targets.json` 声明，使用 `TASKMESH_METRICS_TARGETS_FILE` 覆盖。控制与执行节点只选稳定的基础设施目标地址，任务、资源、启动令牌、Executor 业务身份留在权威库或结构化日志。监控端每目标限 6,000 个样本，应用监听最多两个并发抓取请求。未知路由只进入 `unmatched`。

监控镜像为 Prometheus 3.16.0、Grafana 12.4.3、MySQL Exporter 0.21.0，Compose 使用固定摘要。RabbitMQ 继续用原镜像并在监控叠加文件启用自带 Prometheus 插件。默认抓取 Broker 聚合指标。Grafana 数据源和 Dashboard 由配置文件自动加载。Prometheus 数据保留 7 天或 2 GB，以先到边界为准，WAL 与 Head 仍需额外空间。Grafana 与 Prometheus 使用独立持久卷。用相同 Compose 参数执行 `stop prometheus grafana mysql-exporter` 可停止监控组件，卷继续保留。业务载荷无需监控组件确认。

## 如何解释指标

| 指标 | 语义与聚合 |
| --- | --- |
| `taskmesh_requests_total` 与 `taskmesh_request_duration_seconds` | HTTP 路由模板或 gRPC 固定操作。按服务端、客户端分开。每个请求尝试单列成功、准入拒绝、等候超时、权威资格拒绝、数据库不可用或其他失败。应用只能在客户端观察网络级失败。多实例先对 Bucket 求和后计算分位数。 |
| `taskmesh_admission_slots` 与 `taskmesh_inflight_requests` | 实际通道长度与容量，或正在处理的请求数。租约等待和执行槽分列。 |
| `taskmesh_db_pool_*` | 各连接池的 DBStats。四项当前量为 Gauge，等待次数、时长与三种关闭原因是 Counter。Dispatcher 重建连接池时该池计数重置。 |
| `taskmesh_events_total` | 固定 operation 和 outcome。生成单元、已认领消息、Broker 回执、已持久发布、收件、ACK、已确认 T8/T10 各自计数。请求重试和 Broker 回执从未替代唯一业务完成事实。 |
| `taskmesh_operation_duration_seconds` | Scheduler 扫描、候选、采样、发布认领和生成批次的持续时间。另有资源分配时距最近调度资格时间的水位。退避会刷新 `next_schedule_at`，该水位不等同于用户请求从提交到首次执行的累计等待。 |
| `taskmesh_sample_value` | 只从最近成功的权威快照导出。MySQL 同一库的多个 Controller 取最大值避免相加，Executor SQLite Journal 则按实际实例汇总。 |
| `taskmesh_sample_ok`、`taskmesh_sample_fresh` | 最近一次尝试是否成功，以及上一成功快照是否仍在三个采样周期内。首次成功前没有业务快照，失败不会把积压置零。 |
| `go_*` 与 `process_*` | 独立 Linux 进程及 Go 运行时指标。容量驱动与 Controller 同进程时，进程指标也含模拟客户端。 |

后台 MySQL 采样使用最多一个额外连接，只读事务、15 秒周期、整轮 150 毫秒超时。Controller 主池为 8/8，租约 8/8，Dispatcher 2/2，业务连接预算 18。API 主池保持 8/4。双 Controller、API 和开启采样、Exporter 后，最大预算为 47，Generation 及管理连接另计。SQLite 复用已有一个连接，15 秒周期、150 毫秒超时，避免额外写连接。采样采用行数上限，MySQL Outbox 达 200,001 表示至少该数，SQLite 与个别资源状态达到 20,001 表示截断。采样 SQL 不读取 CaseExecution 或 CaseResultHistory 历史。

Outbox 初始事件使用无时间含义的 1970 哨兵。面板分开显示待结算量、有有效可投递时间的最早逾期及哨兵数。安全上报的可计时子集使用真实 Linux 进程观察时间，`NEVER_STARTED` 缺观察时间的记录单列。T8 年龄来自本地执行结束时间。两类积压都按持久未确认记录统计。告警根据积压持续时长识别卡住情况。

## 告警与验证

规则采用一组实验阈值，配置位于 `configs/monitoring/alerts.yml`。请求异常比率要求窗口内至少 40 个请求。数据库快照类告警要求最近快照仍新鲜。Controller 不可用告警适用于已配置而抓取失败的目标，目标从文件中被移除会导致告警消失。现阶段通过 Prometheus 的规则页和 API 观察状态。通知渠道由使用方另外接入。监控组件不持有资源安全裁决或变更权限。

```powershell
docker compose -f compose.yaml -f compose.monitoring.yaml --profile monitoring exec -T prometheus promtool check config /etc/prometheus/prometheus.yml
./scripts/verify-stage11-wp1.ps1 -Phase Capacity -Resources 3000 -Monitoring Off
./scripts/verify-stage11-wp1.ps1 -Phase Capacity -Resources 3000 -Monitoring On
./scripts/verify-stage11-wp1.ps1 -Phase ModelA -Monitoring On
```

隔离验证脚本把输出写到本地 `.ai/stage11-wp1`，使用随机项目、端口及凭据。其清理仅处理本轮 Compose 资源。验证结果由本阶段报告记录。
