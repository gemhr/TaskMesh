# Model C 共享资源调度

## 提交与调度资格

在 API 上设置独立的 `TASKMESH_SHARED_SUBMIT_TOKEN` 后，`POST /v1/shared-jobs` 接受受信任的任务提交。访问需要 Bearer token 和一个 `Idempotency-Key`。权限覆盖此入口允许的 HIGH 优先级及资源列表。请求最多 128 KiB、64 个环境，每次最多两个并发生成请求。

请求结构如下。

```json
{
  "environments": [
    {
      "resource_type": "controlled-sql",
      "capability": "night",
      "source": "MANUAL",
      "priority": "HIGH",
      "resource_ids": [42, 49],
      "versions": ["rev-1"],
      "cases": ["smoke"]
    }
  ]
}
```

MANUAL 使用单版本和 1–16 个不重复的正整数资源 ID。一个 ID 表示指定，多 ID 表示有限候选。CI 最多三个版本，允许省略候选列表以沿用类型和能力匹配。两种来源优先级默认 NORMAL，可明确设为 LOW 或 HIGH。一个 Job 内环境的版本数须一致。请求内的版本和 Case 为现有 Manifest 引用。

成功返回 HTTP 202 和 `job_id`，此时生成已完成。相同 key 和请求体复用同一身份，内容不同返回 409。超时或 503 后按原 key 重试，最多等待前一次批次租约 10 秒。T1、T2、T3 继续使用原受理、初始化、生成和计划完成事务，随后依赖原 Scheduler、Outbox、T7/T8/T10。待调度取消通过已有 T9 入口。Model A 独立任务始终走其原有路径。

## 资格、排序和安全

迁移 022 为 EnvironmentRun 保留原来源，并增加可空基础优先级、候选 JSON、首次等待、旧记录策略接入时间、最后一次调度及结果。T2 创建计划，T3 完成批次时在同一事务发布首次等待时间和可调度时间。T2 的未来资格时间仅作内部门闩，Batch 从未完成时不属于等待队列。首次等待时间在退避、重启和 HANDOFF 下保持。分配时刻以 `resource_leases.allocated_at` 为准。既有历史优先级和首次等待保持 NULL，调度参与时默认 NORMAL；第一次退避单独记录接入时间，供后续 Aging 使用。

首次分配每轮分别从未知、LOW、NORMAL、HIGH 四个索引范围抽取最多 16 条到期记录，其排序键为 `(next_schedule_at,id)`。工作窗口按有效优先级递减、稳定等待时间递增、EnvironmentRun ID 递增比较。每满 30 分钟提升一级，封顶 HIGH。未知策略时间先按既有 ID 参与，接入后使用明确持久时间。双 Controller 保证原子所有权。不同窗口、锁竞争和独立退避可能使全局次序偏离单个窗口内的 FIFO。

每个候选列表最多 16 个主键探查，匹配实际类型、能力、注册、epoch、健康及可用状态。兼容性匹配沿用已有资源类型与能力索引。不可调度项会以 750–1,250 ms 抖动退避，同一轮其他项可继续。防饥饿要求资源最终反复合法可用，且任务仍具备资格并获得参与窗口的机会。永久不可用或仍在退避的资源请求可能持续等待。

T4 在 Job 和 EnvironmentRun 的原有锁序重新核对资格、停止状态、首版本状态、候选集合和原 fencing 规则。提交原子写入资源、租约、Attempt 和 Outbox。条件变化使建议失效，不改动旧所有权。HANDOFF 继续只使用前驱安全结算指向的原持有资源。HIGH 没有自动取消或抢占行为。旧 Attempt 的 AccessResource 资格由原 token、epoch 和 Launch 校验决定。

## 部署顺序

先应用 022，再升级所有会在同一数据库执行 T4 的 Controller。确认旧版 Scheduler 已退出后，再启用共享提交令牌或由正式 Generation 受理有限资源列表。旧版 T4 无法识别新列表。回退到旧二进制前，关闭共享提交，并先通过正常调度或 T9 处置仍可能进入首分配的有限列表计划。归档和原有读入口仍按各自配置运行。

## 运维与指标

原 Ops 授权下，可查询 `/v1/ops/scheduler-waiting` 查看 PLANNED 计划，或 `/v1/ops/environments?id=<job>` 区分生成中、资源等待、退避、取消、分配与 HANDOFF。默认 50、最大 100，原有槽位和超时继续生效。候选诊断显示只读快照的状态、健康和兼容性。精确锁竞争和资源可分配性以 T4 为准。

Scheduler 复用 Controller 主池。Prometheus 使用有限来源、优先级、结果和原因枚举，包含分配、等待 Histogram、T4、扫描、退避、Aging 和候选快照。候选样本覆盖每轮最多 64 条到期记录，最老等待年龄也只代表这个窗口。Grafana 复用既有 TaskMesh 面板。

