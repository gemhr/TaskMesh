# TaskMesh MCP 运行契约

TaskMesh MCP 是独立进程，通过 Streamable HTTP 暴露 `/mcp`。使用官方 Go SDK v1.6.1。连接方用 `initialize` 协商，包括 Python v1 客户端的 2025-11-25。原 TaskMesh API、Controller 和 Executor 可独立运行。MCP 只通过 HTTP 调用 API。

| 工具 | 输入 | 权限及下游 |
| --- | --- | --- |
| `submit_job` | `operation_id`、`resource_id`、`capability`、`version`，可选 `cases` 和 `priority` | Submit 授权，指定单个白名单资源，HIGH 另需 High 授权。调用 `POST /v1/shared-jobs` |
| `get_job_status` | `job_id`、`submission_operation_id` | 本主体原提交。调用 `GET /v1/jobs/{job}` |
| `get_case_results` | 同上，加 `unit_id`、`attempt_id`，可选 `after` 和 `limit` | 本主体原提交。沿用冷热 Case History，默认 50，最大 100 |
| `stop_job` | `job_id`、`submission_operation_id`、`operation_id`、`reason` | 本主体原提交及 Stop 授权。调用正式 T9 |

工具发现暴露 JSON Schema。结果为包含 `state`、可选 `data` 和 `retry_same_operation` 的结构化对象。INVALID、FORBIDDEN、NOT_FOUND、CONFLICT、OVERLOADED、UNAVAILABLE、UNKNOWN 为工具错误。ACCEPTED 是正式受理，阶段性业务事实从任务查询消化。Tool Operation ID 用于稳定行为身份，协议请求 ID 仅用于响应关联。UNKNOWN 的恢复需重放原 Operation ID 及原始参数。停止受理后仍由原安全结算释放资源。

`X-TaskMesh-Client` 是独立服务凭据，Bearer 是操作员签发的主体授权，两者均不可从 Tool 参数提供。授权文件每条记录包含 `Subject`、`Token`、`Resources`、`Submit`、`High`、`Stop`、`Expires`。主体 ID 必须稳定且不得重新分配给另一主体。移除授权并重启各实例可吊销，日期使用 RFC3339。下游 API 凭据独立配置并由受信任服务持有。所有权检查用主体和提交 Operation ID 派生 SHA-256，在 TaskMesh 原业务幂等索引内核对原 Job ID。普通旧 Job 不进入此授权范围。AgentCore 后续审批应绑定主体、工具、资源、优先级、目标 Job、完整参数和持久 Operation ID。当前写入身份能力由操作员配置。

Windows 与 Linux 均可 `go build ./cmd/taskmesh-mcp`。环境变量包括 `TASKMESH_MCP_ADDR`、`TASKMESH_MCP_HOST`、`TASKMESH_MCP_ORIGIN`、`TASKMESH_MCP_API`、`TASKMESH_MCP_CLIENT_TOKEN`、`TASKMESH_MCP_GRANTS_FILE` 及原 API 读、提交、停止凭据。默认绑定回环 8090。Compose 通过 `docker compose -f compose.yaml -f compose.mcp.yaml up -d mcp` 启动，`TASKMESH_MCP_GRANTS_SOURCE` 指向只读授权文件，容器账号须有读取权限。远程部署使用 TLS 终止代理和可信网络，显式配置期望 Host，允许的 Origin 必须精确配置。HTTPS 上游镜像须提供 CA 信任链。独立客户端示例见 `scripts/stage12-mcp-client.py`。

`GET /healthz` 是进程存活检查。使用 `TASKMESH_METRICS_ADDR` 暴露独立指标，限制部署网络访问。MCP 并发 16，写槽 2，输入上限 64 KiB，下游响应上限 256 KiB，下游超时 7 秒。客户端断开或 MCP 停机不调用 T9。兼容 Model C 的部署顺序仍是数据库迁移 022、升级全部 T4 Controller、启用共享入口。

模拟企业发布信息可登记服务名 TaskMesh、维护方测试平台、Streamable HTTP 地址、四项工具、双凭据申请和工单联系入口。该记录仅用于说明服务如何发布。

## AgentCore Workspace 接入

运维将 `/mcp` 地址写入 AgentCore 的可信目标允许列表，在本地 MCP 配置中设定 `taskmesh_version`、独立发现凭据、执行授权及工具本地名称。设置 `workspace_managed: true`，在 Workspace 的 Runtime 页测试连接并启用获准工具。初始可用 `max_in_flight: 2` 贴合 TaskMesh 读槽。

对使用 TaskMesh 的 AgentCore 部署设置 `LOCAL_AGENT_WORKSPACE_CHAT_DURABLE_LOOP=1` 和 `LOCAL_AGENT_WORKSPACE_CHAT_SKILLS=taskmesh`。用户在普通聊天中提供已知获准资源、能力、版本及所需测试范围，审核并批准提交。后续按 Job ID 查询同一任务，用例结果查询同时使用实际 Unit 和 Attempt 标识。停止使用原审批流程。TaskMesh 调度与执行独立运行，停止接纳与资源安全结算分别观察。

DeepSeek 联测使用 AgentCore 既有的 `LOCAL_AGENT_ORDINARY_ESTIMATED_REQUEST_ADMISSION=1` 配置。它对符合条件的普通运行采用受限估算准入，运行仍按 Provider 实际用量结算。

