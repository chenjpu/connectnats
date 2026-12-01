# NATS micro（`$SRV`）适配器设计草案

> 状态：设计草案，未实现。属于 1.0.0 之后的可选能力，不属于 v1 线协议。
> 关联：[`decisions.md`](decisions.md) Q8、[`protocol.md`](protocol.md) §13、[`v1.0-release-checklist.md`](v1.0-release-checklist.md)。
> 前提：1.0.0 冻结 v1 之后才开工；选项默认关闭，关闭时零订阅、零行为变化。

## 1. 目标与非目标

目标：

- 让 `nats.go/micro` 生态的发现工具（`nats micro ls|info|stats`、NATS 管理界面、自建监控）看到由 `connectnats.Mount` 挂载的服务。
- 复用 `Mount` 的注册表与现有 `Metrics`，不引入第二套计数器。
- 新增订阅足迹可数、可解释，且与并发无关。

非目标：

- 不接管 `$SRV` 的请求处理模型。适配器只应答 `PING`、`INFO`、`STATS` 三个只读发现 verb。
- 不实现 NATS Server 的 `/varz`、`/connz`，不导出 OTel 指标。Q8 已确认规范口径是 `nats.go/micro` 的 JSON 协议。
- 不改变 v1 数据面 `<prefix>.<service>.<method>`，不改变 `Connect-Protocol-Version`，不重新打开已冻结的规范。
- 不做反向发现：不消费 `$SRV` 上其他服务的应答。

## 2. 协议基线

以仓库依赖的 `nats.go v1.56.0` 的 `micro` 包为准。

### 2.1 控制 subject

每个服务对每个 verb 注册三条**普通订阅**（不是 queue group）：

| verb | 全局 | 按名 | 按实例 |
|---|---|---|---|
| `PING` | `$SRV.PING` | `$SRV.PING.<name>` | `$SRV.PING.<name>.<id>` |
| `INFO` | `$SRV.INFO` | `$SRV.INFO.<name>` | `$SRV.INFO.<name>.<id>` |
| `STATS` | `$SRV.STATS` | `$SRV.STATS.<name>` | `$SRV.STATS.<name>.<id>` |

`nats.go/micro` 因此每服务 9 条订阅。请求方在 `Reply` 上等待应答，服务端用 `msg.Respond(payload)` 回一条 JSON。

### 2.2 应答类型

`type` 字段区分三种应答：

| `type` | 来源 |
|---|---|
| `io.nats.micro.v1.ping_response` | `Ping` |
| `io.nats.micro.v1.info_response` | `Info` |
| `io.nats.micro.v1.stats_response` | `Stats` |

公共身份字段（内嵌 `ServiceIdentity`，JSON 扁平化）：

| 字段 | 类型 | 说明 |
|---|---|---|
| `name` | string | 服务名 |
| `id` | string | 实例 ID |
| `version` | string | 服务版本，必填 |
| `metadata` | object | string → string；无值时输出 `null` |

`info_response` 额外有 `description` 与 `endpoints[]`（`name`、`subject`、`queue_group`、`metadata`）。

`stats_response` 额外有 `started` 与 `endpoints[]`（`name`、`subject`、`queue_group`、`num_requests`、`num_errors`、`last_error`、`processing_time`、`average_processing_time`）。两个 duration 是 Go `time.Duration`，JSON 为整数纳秒；`started` 是 RFC 3339 UTC。

字段不带 `omitempty`（`EndpointStats.Data` 除外），因此 `metadata` 无值时输出 `null`；`endpoints` 在 `nats.go/micro` 里用空切片初始化，无值时输出 `[]`。适配器必须逐字匹配，否则 `nats` CLI 的解析会失败。

## 3. 订阅模型

### 3.1 选择：每 `Service` 一条 `$SRV.>` 通配订阅

`Mount` 返回的每个 `Service` 在启用适配器时新增**一条** `$SRV.>` 订阅，按 token 分派：

```
$SRV.<verb>                    → 对本 Service 下所有服务应答
$SRV.<verb>.<name>             → 仅当 <name> 属于本 Service 时应答
$SRV.<verb>.<name>.<id>        → 仅当 name 与 id 都匹配时应答
其他 token 数                   → 忽略
```

`verb` 只接受 `PING`、`INFO`、`STATS`，大小写敏感。

代价：每个 `Service` 的订阅足迹从 `2 × 服务数 + 1`（请求池 + 每服务数据订阅 + 每服务取消订阅）变为 `2 × 服务数 + 2`。仍然与并发无关。

### 3.2 被否掉的方案

| 方案 | 足迹 | 问题 |
|---|---|---|
| 完全照搬 `nats.go/micro`：每服务 9 条 | `9 × 服务数` | 足迹随服务数放大 9 倍，破坏 `SubscriptionCount` 的「每服务一条」叙述 |
| 每服务 3 条：`$SRV.<verb>`、`$SRV.<verb>.<name>`、`$SRV.<verb>.<name>.>` | `3 × 服务数` | 折中，但仍随服务数增长；三个 verb 之间还有重复逻辑 |
| 每 `Service` 一条 `$SRV.>` | `+1` | 会收到同一账号内其他程序的 `$SRV` 流量，需要按 name 过滤；见 3.3 |

### 3.3 `$SRV.>` 的边界

- 只匹配首 token 为 `$SRV` 的 subject，不碰 `$SYS.>`、`$JS.>`。
- 同一账号内若还有别的程序运行 `nats.go/micro`，本订阅会收到它们按 name 的请求。适配器用「name 必须等于本 `Service` 的某个服务名」过滤，不认识的 name 直接忽略，因此不会重复应答。
- 反过来，同一服务名同时由 `nats.go/micro` 和本适配器发布时，两者都会应答 `$SRV.PING.<name>`，请求方可能看到两条应答。**部署前提：同一账号内不要用同一服务名同时运行两套实现。**
- 该前提与 Q3 的「一个应用一套账号」一致；不满足时退回 3.2 的每服务方案。

## 4. 身份与数据来源

| 字段 | 来源 |
|---|---|
| `name` | `Mount` 的 service token（`splitProcedure` 的第一段） |
| `id` | `Service` 的实例 token（现有 NUID，22 字符以上） |
| `version` | 选项提供；未提供则 `Mount` 返回配置错误 |
| `metadata` | 选项提供，按服务可覆盖 |
| `description` | 选项提供，按服务可覆盖 |
| `endpoints[].name` | procedure 的 method 段（去掉 service 前缀后的剩余部分） |
| `endpoints[].subject` | `subjectForProcedure(subjectPrefix, procedure)`，与数据面完全一致 |
| `endpoints[].queue_group` | `queueGroupFor(opts.queueGroup, service)`；禁用 queue group 时为空 |
| `started` | `Service` 创建时刻，UTC |
| `num_requests` | 该 procedure 服务端 `StreamEnded` 次数 |
| `num_errors` | 其中终止错误计入错误口径的次数，见 §5 |
| `last_error` | 最近一次计入错误的终止错误字符串，截断到 1 KiB |
| `processing_time` | 该 procedure 的 `StreamMetrics.Duration` 累计 |
| `average_processing_time` | `processing_time / num_requests`，整数纳秒 |

约束：启用适配器时，服务名必须是一个 NATS token，不含 `.`、`*`、`>`、空白。否则 `$SRV.PING.<name>` 无法无歧义地拆分；`Mount` 直接返回 `InvalidArgument`，不做转义。

## 5. 计数口径

- **一条流 = 一次请求**。一元与流式在 `Metrics` 上都是一次 `StreamStarted` 加一次 `StreamEnded`，因此四类流型共用同一口径。
- **只统计服务端**：`StreamMetrics.Server == true` 才计数，客户端侧的回调丢弃。
- **控制请求不计入**：`PING`/`INFO`/`STATS` 不经过数据面，也不产生 `StreamStarted`，因此不会污染 `num_requests`。这与 `nats.go/micro` 只把用户 endpoint 放进 `endpoints[]` 一致。
- **`num_requests`**：每次 `StreamEnded` 加一，成功失败都算。
- **`num_errors`**：`num_requests` 的子集。终止错误的 code 不属于 `Canceled`、`DeadlineExceeded`、`Unavailable`、`DataLoss` 时计入。前两者由调用方发起，后两者由传输层产生，都不是 endpoint 的业务错误；`Internal` 无法区分「handler 主动返回」与「本地协议违规」，按业务错误计入，并在文档中写明这个近似。
- **`processing_time`**：`StreamMetrics.Duration`，从服务端接受调用到 `StreamEnded`。它包含排队与传输时间，不是纯 handler CPU 时间；这与 `nats.go/micro` 的「handler 前后取时间」有差异，需要在 README 或 doc comment 中说明。
- **并发安全**：计数器按 procedure 存于 `Mount` 时固定的 map，写侧用 `atomic.Int64` 或单把 mutex；键集合有界（等于注册方法数），不构成高基数指标。
- **无 `Metrics` 时也要能工作**：适配器启用时由 `Mount` 安装内部记录器；若用户同时设置 `WithMetrics`，内部记录器先更新计数再转发给用户回调，保证 `StreamStarted`/`StreamEnded` 仍恰好一次。实现上是「组合」而不是「替换」，这一点必须在 `WithMicroDiscovery` 的 doc comment 里写清。

## 6. 生命周期与失败处理

- 适配器订阅在数据面订阅之后创建；任一订阅失败，按 `Mount` 现有回滚路径退掉已创建的全部订阅。
- `Shutdown` 的排空顺序：先停控制订阅，再等数据面 handler 退出。控制应答不持有调用状态，无需额外等待。
- `msg.Reply` 为空：忽略，不向任意 subject 发布。
- 未知 `verb`、未知 name、未知 id、token 数不符：忽略，不应答。因为 `$SRV.>` 已经匹配到消息，请求方不会得到 NATS 的 503 no responders，而是按自己的 timeout 失败；这样做是为了不替同一账号里真正拥有该名字的实例回答「不存在」。
- JSON 序列化失败：理论上不会发生（全部是字符串与整数）；若发生，记日志并忽略该请求，不 panic。
- `SubscriptionCount()` 在启用适配器时 +1；`Close`/`Shutdown` 后仍为 0。相关测试的期望值需要同步。

## 7. 权限与部署

- 服务端需要 `subscribe: $SRV.>`。
- 应答走 `msg.Respond`，目标是请求方给的 `Reply`，不需要额外的 publish 授权；若 ACL 使用 `allow_responses`，普通请求/应答模型已经覆盖。
- 调用方（`nats` CLI 或监控）需要 `publish: $SRV.PING|INFO|STATS[.>]` 与自己的收件箱权限，由使用方自行配置。
- 不建议把 `$SRV.>` 开放给数据面客户端；适配器是服务端能力。

## 8. 代码落点与提交拆分

预计新增：

- `micro.go`：`WithMicroDiscovery` 选项、`MicroConfig`/`MicroServiceInfo` 类型与校验。
- `micro_server.go`：`$SRV.>` 订阅、token 分派、三种应答的编码、内部计数记录器。
- `micro_test.go`：进程内 NATS 的端到端用例。
- `connectnats.go`、`server.go`：选项字段、`Mount` 创建/回滚订阅、`SubscriptionCount` 计入。
- 文档：README 一行、`decisions.md` Q8 指向本文、包 doc comment。

按 ≤600 行拆分：先「选项 + 订阅 + PING/INFO」一步，再「STATS + 计数 + Metrics 组合」一步，最后「测试与文档」一步。

## 9. 验收草案

| # | 检查项 | 测试 |
|---|---|---|
| 1 | 三种 subject 形态都能应答，`type` 与字段名逐字匹配 `nats.go/micro` | `TestMicroPing`、`TestMicroInfo`、`TestMicroStats` |
| 2 | `endpoints[]` 的 name/subject/queue_group 与 `Mount` 注册表一致 | `TestMicroInfoEndpoints` |
| 3 | 一元与流式都按「一条流 = 一次请求」计数，控制请求不计入 | `TestMicroStatsCountsStreams` |
| 4 | 错误口径：取消/超时不计，业务错误计入，`last_error` 截断 | `TestMicroStatsErrors` |
| 5 | 未启用时订阅数不变；启用时恰好 +1；`Shutdown` 后为 0 | `TestMicroDisabledAddsNoSubscriptions`、`TestMicroShutdownRemovesSubscriptions` |
| 6 | 陌生 name/id 不应答，不向任意 `Reply` 发布 | `TestMicroIgnoresForeignNames` |
| 7 | 用户 `Metrics` 与内部计数同时生效，`StreamStarted`/`StreamEnded` 不重复 | `TestMicroComposesMetrics` |
| 8 | 服务名含 `.` 时 `Mount` 拒绝 | `TestMicroRejectsDottedServiceName` |
| 9 | 适配器不改变 v1 线协议：`Connect-Protocol-Version` 仍为 `1` | 复用现有 wire 用例 |

## 10. 待确认

1. **发布范围**：启用适配器时发布全部 `Mount` 服务，还是按服务逐个 opt-in？草案倾向前者，另提供按服务覆盖 version/metadata。
2. **流式统计口径**：一条流算一次请求、`processing_time` 用 `StreamMetrics.Duration`，是否可接受？还是只统计一元、流式留空？
3. **`$SRV.>` 权限写法**：写进部署前提时，是否要求部署方显式确认「同一账号只有 connectnats 应答 `$SRV`」？
4. **服务名与 version 来源**：version 是否必须有默认值（如模块版本），还是强制显式配置？
5. **错误口径的近似**：`Internal` 计入业务错误是否可接受；若不可接受，需要在 handler 出口单独打标记，代价是改动数据面。
