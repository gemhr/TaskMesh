# TaskMesh

TaskMesh Stage1 WP2 提供 API、Controller 和 Executor 三个独立入口，以及本地 MySQL、RabbitMQ、SQLite Journal 和 Controller gRPC 连通性探测。

## Windows 开发和代码生成

使用 PowerShell 7。模块最低版本为 Go 1.26.0，项目建议工具链为 Go 1.27.4。`GOTOOLCHAIN=auto` 会在需要时下载工具链。

```powershell
./scripts/install-tools.ps1
./scripts/generate.ps1
go mod verify
New-Item -ItemType Directory -Force bin | Out-Null
go build -o bin/ ./cmd/...
go test ./...
go vet ./...
go test -race ./...
```

竞态检测需要启用 CGO 并安装兼容的 C 编译器。项目生成脚本使用仓库 `.tools/` 内的 protoc、Go 插件和 sqlc。Proto 定义位于 `proto/`，生成代码位于 `gen/`。sqlc 读取 `sqlc.yaml`、`migrations/mysql/` 和 `sql/mysql/`。

## Compose 本地环境

复制凭据示例到仓库根目录的 `.env`，用自己生成的不同本地密码替换三项占位符。默认端口绑定到宿主回环地址。端口可通过 `TASKMESH_API_PORT`、`TASKMESH_MYSQL_PORT`、`TASKMESH_AMQP_PORT`、`TASKMESH_RABBITMQ_UI_PORT`、`TASKMESH_GRPC_PORT` 覆盖。

```powershell
Copy-Item configs/.env.example .env
# 编辑 .env 后执行
docker compose config --quiet
docker compose build
docker compose up -d --wait --wait-timeout 150 mysql rabbitmq
./scripts/migrate.ps1
docker compose up -d --wait
Invoke-RestMethod http://127.0.0.1:8080/healthz
Invoke-RestMethod http://127.0.0.1:8080/readyz
docker compose logs api controller executor
docker compose down
```

迁移脚本按文件名执行挂载的 SQL。当前迁移可重复执行，只建立 `wp2_smoke_record` 冒烟表。MySQL、RabbitMQ 和 SQLite 分别使用项目内的命名卷。日常 `down` 保留数据。SQLite 卷只供单个 Executor 进程独占使用，启动后以 UID/GID 65532 读写。更改数据库或 Broker 的初始密码前应预先处理既有卷中的账户。

## 宿主独立进程

可将 Compose 中的 MySQL / RabbitMQ 启动后，在各 PowerShell 进程直接运行 `bin/taskmesh-*.exe`，用 Ctrl+C 停止。通用日志、HTTP 和超时配置见 [configs/taskmesh.env.example](configs/taskmesh.env.example)。

- API 可独立提供 HTTP。设置 `TASKMESH_MYSQL_ADDR` 后启用数据库检查，需同时设置 `TASKMESH_MYSQL_USER`、`TASKMESH_MYSQL_PASSWORD`、`TASKMESH_MYSQL_DATABASE`。连接池可配 `TASKMESH_MYSQL_MAX_OPEN`（8）、`TASKMESH_MYSQL_MAX_IDLE`（4）、`TASKMESH_MYSQL_LIFETIME`（5m）、`TASKMESH_MYSQL_TIMEOUT`（3s）。
- Controller 需要上述 MySQL 配置，以及 `TASKMESH_AMQP_ADDR`、`TASKMESH_AMQP_USER`、`TASKMESH_AMQP_PASSWORD`。检查连接后开始提供 gRPC，默认监听 `127.0.0.1:9090`，可用 `TASKMESH_GRPC_ADDR` 覆盖。
- Executor 用 `TASKMESH_JOURNAL_PATH` 指定 SQLite 文件（默认 `data/journal.sqlite`），验证 WAL/FULL 并通过带超时的 RPC 查询 `TASKMESH_CONTROLLER_TARGET`（默认 `127.0.0.1:9090`），成功后记录 `service_started`。

API 的 `/healthz` 表示进程存活。Compose 中 `/readyz` 实际 Ping MySQL，返回 `scope: http+mysql`，依赖不可用时返回 503。独立 HTTP 模式返回 `scope: http`。Controller 启动检查 MySQL 和 RabbitMQ，Executor 启动检查 Journal 和 Controller。gRPC Identify 仅回答 Controller 进程身份。本地 gRPC 使用明文，适用于受控开发网络。

## 真实基础设施冒烟

```powershell
./scripts/smoke-wp2.ps1
```

脚本生成隔离项目名、凭据和回环端口，运行迁移和真实的 MySQL、RabbitMQ、SQLite、gRPC 验证。脚本结束时删除本次项目的容器、网络和数据卷，日志保留在 `.ai/wp2-check/<项目名>/smoke.log`。首次拉取固定镜像和 Go 模块可能耗时。容器访问默认 Go 代理不稳定时，可用 `docker compose --profile smoke build --build-arg GOPROXY=<可达代理>` 构建，Go 校验仍会执行。已有最新的三个 WP2 服务镜像和冒烟镜像时，可传 `-SkipBuild`。普通 `go test ./...` 只运行无需基础设施的测试。

供后续串行实验复用的入口是 `internal/platform/mysql` 和 sqlc 生成包、`internal/platform/broker` 的单 Channel 同步发布，以及 Compose 的真实中间件。发布端使用有界等待，一个 Channel 最多一条在途发布。只有收到 Broker ACK 且排除 Return 才报告路由成功。确认超时和异常关闭归未知，该 Publisher 需淘汰。Consumer ACK 只代表 Broker 消费确认。单成员 quorum 和容器正常重启覆盖本地持久化语义。

## 固定版本

| 组件 | 版本 |
| --- | --- |
| Go / Gin | Go 1.27.4，模块最低 1.26.0；Gin v1.12.0 |
| 生成工具 | protoc 34.1、protoc-gen-go v1.36.12、protoc-gen-go-grpc v1.6.2、sqlc v1.31.1 |
| MySQL / RabbitMQ 客户端 | go-sql-driver/mysql v1.11.0、amqp091-go v1.17.0 |
| gRPC / Protobuf | grpc-go v1.85.0、protobuf-go v1.36.12 |
| SQLite | modernc.org/sqlite v1.63.0，Windows 和 Linux 共享无 CGO 构建方式 |
| MySQL 镜像 | `mysql:8.4.13.1@sha256:8c233bad33d520a7aae1c1e619c3a9775f4a1ba2d463d692fada04ec7f40be00` |
| RabbitMQ 镜像 | `rabbitmq:4.4.1-management@sha256:1c70aa901955dff9c3c86975cf77a9498a6e3448336a2e049dde888b44f9b977` |

版本依据见 [Go 发布历史](https://go.dev/doc/devel/release)、[Gin 发布记录](https://github.com/gin-gonic/gin/releases)、[Protobuf 34.1](https://github.com/protocolbuffers/protobuf/releases/tag/v34.1)、[sqlc 安装文档](https://docs.sqlc.dev/en/latest/overview/install.html)、[SQLite 驱动](https://pkg.go.dev/modernc.org/sqlite@v1.63.0)、[MySQL 8.4 发布说明](https://dev.mysql.com/doc/relnotes/mysql/8.4/en/)和 [RabbitMQ 维护周期](https://www.rabbitmq.com/release-information)。

## Stage1 WP3 串行性能实验

两个生产者均在 Windows 宿主运行，通过回环端口访问同一个隔离 Compose 项目中的真实 MySQL 和 RabbitMQ。完整入口建独立卷、执行迁移、依次生成输入和运行 Python/Go、逐轮校验数据，并清理本次项目的容器、网络和卷。

```powershell
python -m venv .ai/wp3-venv
$benchmarkPython = '.\.ai\wp3-venv\Scripts\python.exe'
& $benchmarkPython -m pip install -r benchmarks/serial/requirements.txt
./scripts/generate.ps1
./scripts/benchmark-wp3.ps1
```

独立短复验可运行 `./scripts/benchmark-wp3.ps1 -Verification`。它使用同一隔离入口和对账流程，运行 Python、Go 各 100 条预热及各 1,000 条复验。

加入 `-Pilot` 只运行两组 100 条，适合检查依赖和数据完整性。完整模式每种语言另运行 3 轮 1,000 条、3 轮 10,000 条。Docker 需要已有 Compose 指定摘要的中间件镜像。命令只启动 MySQL 和 RabbitMQ，使用 `scripts/migrate.ps1` 初始化表。

在已经通过外层脚本隔离、迁移并建立空队列的实验环境中，可单独生成输入和执行生产者。两个生产者需要分别对空实验表和空队列运行。下列命令使用外层流程提供的环境变量。

```powershell
& $benchmarkPython benchmarks/serial/fixture.py 1000 .ai/wp3/input.jsonl
go build -o .ai/wp3/taskmesh-benchmark.exe ./cmd/taskmesh-benchmark
& $benchmarkPython benchmarks/serial/producer.py .ai/wp3/input.jsonl .ai/wp3/python.json
# 重置本轮创建的实验数据，再运行 Go
& ./.ai/wp3/taskmesh-benchmark.exe .ai/wp3/input.jsonl .ai/wp3/go.json
```

正式验收使用完整入口的共同校验。它逐表核对记录、逐队列消费并逐条 ACK、比对消息 ID、消息体和路由。每轮生成 `producer.json`、`verification.json`、`resources.json` 和 `round.json`。目录及 Compose 日志在 `.ai/wp3/`。汇总命令如下。

```powershell
& $benchmarkPython benchmarks/serial/summarize.py .ai/wp3/<本轮项目目录>
```

[实验契约及实测结果](docs/performance/stage1-serial-baseline.md)

## 合成信号 CI

应用 MySQL 023 后，API 和 MCP 使用同一 TASKMESH_CI_DEPLOYMENT。独立运维凭证 TASKMESH_CI_OPERATOR 和 TASKMESH_CI_OPERATOR_TOKEN 启用 POST /v1/ci-admission。提交 Job、Environment、Paused 和唯一 Operation，仅阻止该 CI 环境后续准入，恢复用新 Operation。停止和资源释放沿用原控制链。

仅在受控 Linux Executor 部署受信 scripts/ci_signal.py 和按 SHA-256 命名的 JSON 文件。ci-signal 使用版本名加 @ 和小写摘要，参数依次为摘要和清单顺序的 Case。支持 rx 或 tx 的 gain、offset，以及 0 至 99 的样本。每批最多 600 条，GET /v1/jobs/{id}/signal?offset=0 以 Next 为下一偏移，零表示结束。signal.v1 按部署、批次、版本、特性、错误和症状聚类，成员变化更新 Revision。未知结果计入 Unknown。

MCP 独立主体的 Sources 按 Deployment、Job、Tenant、Space、User、Expires、Revoked 授予 get_ci_evidence，撤销需重启服务使配置生效。单独核准 Submit 与 Resources。发布人员核对隔离产物来源、固定程序、原批次与审批记录。在空的离线发布目录运行 taskmesh-signal-import release.json，从标准输入传入原始规范 JSON 字节。元数据包含 Deployment、Job、Cluster、Revision、Original、Build、Resource、Case、Artifact，固定路径 artifacts/signal.json。合并输出到受控资产映射，保留旧映射，排空并确认执行器新会话就绪后才把核准元数据加入对应来源的 Release。不得在执行器切换期间放行。遇到 NEEDS_RECONCILE 保持隔离并按原会话核对，不手工改写状态。
