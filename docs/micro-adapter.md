# NATS micro（`$SRV`）适配器设计草案

> 状态：设计已确认（2026-12-02），按 §8 分三步实现；预览期已实现，随 1.0.0 发布，默认关闭。属于 1.0.0 的 opt-in 能力，不改变 v1 线协议。
> 关联：[`decisions.md`](decisions.md) Q8、[`protocol.md`](protocol.md) §13、[`v1.0-release-checklist.md`](v1.0-release-checklist.md)。
> 前提：选项默认关闭，关闭时零订阅、零行为变化；显式启用后才新增 `$SRV.>` 订阅与 NATS `subscribe` 权限。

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

字段不带 `omitempty`（`EndpointStats.Data` 除外）。但「字段本身」不等于「线上字节」：`nats.go/micro` 在装配时做了两处归一化。对本地 `nats-server` 实测（`nats.go v1.56.0`，无 metadata、一个 endpoint）得到：

```text
$SRV.PING  {"name":"probe","id":"...","version":"1.2.3","metadata":{},"type":"io.nats.micro.v1.ping_response"}
$SRV.INFO  {...,"metadata":{},"type":"io.nats.micro.v1.info_response","description":"","endpoints":[{"name":"default","subject":"probe.echo","queue_group":"q","metadata":null}]}
$SRV.STATS {...,"metadata":{},"type":"io.nats.micro.v1.stats_response","started":"2026-12-02T00:35:30.1878521Z","endpoints":[{"name":"default","subject":"probe.echo","queue_group":"q","num_requests":0,"num_errors":0,"last_error":"","processing_time":0,"average_processing_time":0}]}
```

由此确认三条，适配器必须逐字复现：

- 服务级 `metadata` 输出 `{}`：`micro.AddService` 把 nil 归一为空 map，`serviceIdentity` 再克隆。
- endpoint 级 `metadata` 输出 `null`：endpoint 没有同样的归一化。
- `endpoints` 输出 `[]` 而不是 `null`；`started` 是 RFC 3339 UTC，纳秒小数按 Go 规则裁剪。

字段顺序由结构体内嵌决定（`ServiceIdentity` 先于 `type` 与各 verb 的额外字段），复用 `github.com/nats-io/nats.go/micro` 的响应类型即可保持一致，不要手写同形 struct。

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
| `id` | 每次 `Mount` 单独生成的 26 字符随机串（`crypto/rand.Text()`），与路由用的实例 token 不同源；monitor 读到的 id 不能用来拼 inbox（ADR-036） |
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

约束：`$SRV.<verb>.<name>` 必须能无歧义拆分，所以 `<name>` 必须是一个 NATS token。protobuf 的 service token 是 `package.Service`（含 `.`），不能直接发布，因此默认按点换横线推导：

```text
publication name = service token, 每个 "." 换成 "-"
```

| procedure | 发布名 |
|---|---|
| `/acme.files.v1.FileService/Put` | `acme-files-v1-FileService` |
| `/acme.jobs.v1.JobService/Enqueue` | `acme-jobs-v1-JobService` |
| `/ping/Ping` | `ping` |

- 生成的代码不需要任何配置即可被 `nats micro ls` 看到；名字保留 package 路径，去掉点只为满足单 token 约束。
- 想缩短标签或去掉 package 前缀时，用 `MicroConfig.Services[token].Name` 覆写，例如 `Name: "files"`。
- 覆写名同样必须是一个 token；含 `.`、`*`、`>` 或空白时 `Mount` 返回 `InvalidArgument`。
- 推导或覆写后重名（例如 `a.b.Svc` 与 `a-b.Svc` 都得到 `a-b-Svc`）时 `Mount` 返回 `InvalidArgument`，错误信息给出碰撞的名字。一个 `$SRV.PING.<name>` 只能有一个应答，否则监控会把两个实现当成同一服务的两条记录。
- 发布名只影响发现：endpoint subject 仍由原 procedure 计算，`endpoints[].name` 仍是方法名，数据面不受影响。

### 4.3.1 命名建议

**默认值就是推荐形式，不用配置**。推导规则等价于：

```text
name = strings.ReplaceAll(serviceToken, ".", "-")
```

理由：

- **保留 package 路径**。重名很常见：`acme.users.v1.UserService` 与 `admin.users.v1.UserService` 只留末段都是 `UserService`，`Mount` 会直接拒绝。既然迟早要加前缀，不如默认带上。
- **分隔符用 `-`**。NATS token 除 `.` 外允许 `-`、`_`、字母数字；`-` 与 `nats micro` 生态、K8s 命名一致，在 URL、终端和监控页里都不需要转义。不要用 `/`、`:`、空格——它们不是单 token，`Mount` 会拒绝。
- **大小写保持 proto 原样**。subject 大小写敏感，`PingService` 与 `pingservice` 是两个名字；改成全小写会让同一服务在不同实现、不同工具里对不上号。
- **只在必要时缩短**。名字会出现在每一条 `$SRV.*.<name>` subject 与监控页每一行里；超过约 64 字符再考虑覆写。覆写后仍需账号内唯一，并且数据面继续用完整 procedure。

反例：

| 不要 | 原因 |
|---|---|
| `acme.files.v1.FileService` | 含 `.`，`$SRV.PING.<name>` 无法无歧义拆分 |
| `acme/files/v1/FileService` | 含 `/`，不是单 token |
| `files` | 多模块同名时撞名，且丢失来源信息 |
| `File Service` | 含空格 |

验证方式：`Mount` 成功后跑 `nats micro ls`，名字应出现在列表里；`nats micro info <name>` 的 endpoint subject 应与数据面一致。页面空白时按 §11 的顺序排查，不要先改名字。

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
- 应答是 `msg.Respond`，即向请求方给的 `Reply` 收件箱发布一条消息，因此还需要 `publish: _INBOX.>`（或账号开启 `allow_responses`）。只给 `subscribe: $SRV.>` 时 `Mount` 会成功，但 `$SRV.PING` 永远收不到应答，监控页就是空的；这条失败路径由 `acl_test.go` 的 `TestACLMicroDiscoveryPermissions` 覆盖。
- 调用方（`nats` CLI 或监控）需要 `publish: $SRV.PING|INFO|STATS[.>]` 与自己的收件箱权限，由使用方自行配置。
- `$SRV` 是账号内 subject：监控连接与服务不在同一 account 时互相看不见，leaf/export-import 收窄也会造成同样现象。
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
| 8 | 服务名含 `.` 时按点换横线推导；推导或覆写后重名 `Mount` 拒绝 | `TestMicroDerivesDashedServiceName`、`TestMicroRejectsDuplicatePublishedName`、`TestMicroRejectsInvalidConfig` |
| 9 | 适配器不改变 v1 线协议：`Connect-Protocol-Version` 仍为 `1` | 复用现有 wire 用例 |

## 10. 已确认取舍（2026-12-02）

原草案的五个待确认项按下述结论冻结。依据是 `nats.go v1.56.0` 源码、§2.2 的实测 JSON，以及 1.0 已冻结的 `Metrics` 契约。

1. **发布范围：默认发布全部 `Mount` 服务。** `WithMicroDiscovery` 作用于整个 `Mount`；`MicroConfig.Services` 只按服务名覆盖 `name` / `version` / `description` / `metadata`，不能挑选发布集合。理由：`Mount` 的注册表创建后固定，逐服务 opt-in 会让「哪些名字出现在 `$SRV`」依赖调用顺序。覆盖表里出现未注册的服务名时，`Mount` 返回 `InvalidArgument`，避免拼写错误被静默忽略。`name` 的默认值是 service token 按点换横线（§4.3），覆写只是可选的缩短或消歧手段。

2. **流式统计：一条流 = 一次请求，`processing_time` 取 `StreamMetrics.Duration`。** 四类流型在 `Metrics` 上都是 `StreamStarted` → `StreamEnded` 一对，控制请求不经过数据面，因此口径一致。`Duration` 从服务端接受调用到 `StreamEnded`，包含排队与传输，不是纯 handler CPU 时间；该差异写进 `WithMicroDiscovery` 的 doc comment。不采用「只统计一元」：那会让 `INFO` 的 endpoint 集合与 `STATS` 的统计集合不一致。

3. **`$SRV.>` 权限：服务端需要 `subscribe: $SRV.>` 与应答发布权限（`publish: _INBOX.>`，或 `allow_responses`）。** 应答是普通 publish，只给订阅权限时 `Mount` 成功但监控永远收不到应答；这一点 2026-12-02 的 ACL 用例已修正并覆盖（`TestACLMicroDiscoveryPermissions`）。部署前提：同一账号只应有一个 connectnats 适配器应答给定服务名。若同账号另有 `nats.go/micro` 服务使用同名，请求方会收到多条应答；这是运维前提，协议层无法消除。

4. **`version` 必填，无默认值。** 模块版本在编译期不可靠（测试、`go run`、裁剪构建下可能为空或 `(devel)`），默认值会把错误身份发布给发现工具。`MicroConfig.Version` 为空时 `Mount` 返回 `InvalidArgument`；按服务覆盖时留空表示继承全局值。不强制 SemVer 正则，但 doc comment 声明 `nats micro` 工具链期望 SemVer。

5. **`Internal` 计入 `num_errors`，接受这一近似。** 传输层无法区分 handler 主动返回的 `Internal` 与本地协议违规；前者是业务错误，后者是传输故障。为避免侵入数据面（在 handler 出口打标记要改 `connect.Server` 路径），按业务错误统计，并在 doc comment 写明：`num_errors` 的准确定义是「终止码不属于 Canceled / DeadlineExceeded / Unavailable / DataLoss 的 `StreamEnded` 次数」，不是严格的 handler 错误数。

## 11. 监控页看不到服务时

按下面的顺序排查，每一步都能独立排除一类原因。用**服务所在账号**的凭据执行。

1. **`nats micro ls --server <url>` 有没有输出？**
   - 没有输出，但服务日志显示 `Mount` 成功 → 检查是否传了 `WithMicroDiscovery`。适配器默认关闭，`NewTransport` 上的同名选项会被忽略。
   - 有输出但名字不是预期的 → 看 §4.3 的推导规则；名字带点或与另一个服务撞名时 `Mount` 会直接失败，不会静默改名。
2. **`nats req '$SRV.PING' '' --server <url>` 能不能收到 JSON？**
   - 能 → NATS 侧正常，问题在监控页那条连接的账号或权限。
   - 不能，且 `nats micro ls` 也没有输出 → 服务端应答发布被 ACL 拒绝，检查 `publish: _INBOX.>` 或 `allow_responses`（§7）。
3. **监控连接与服务在同一 account 吗？** `$SRV` 不跨账号；leaf/export-import 收窄也会让两边互相看不见。
4. **监控方有 `publish: $SRV.>` 吗？** 没有时请求发不出去，页面同样是空的。
5. **服务名与同账号的 `nats.go/micro` 服务重名吗？** 重名时两边都会应答，页面可能显示两条 id 不同、endpoint 集合不同的记录。给其中一边设置 `MicroServiceInfo.Name` 区分。

排查顺序的理由：`Mount` 对「版本为空、覆写名非法、发布名重名」都会返回 `InvalidArgument`，不会带着坏配置静默运行；因此页面空白时，配置是否开启、ACL、账号边界这三类的概率远高于名字本身。
