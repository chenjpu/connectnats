# 生产部署清单

本文是 `connectnats` 上生产前的可执行检查表。它不重复协议细节，只把「配错会怎样、怎么在部署时发现」写清楚；线格式见 [protocol.md](protocol.md)，权限矩阵的推导见 [design.md](design.md) §12.2，取消的可信边界见 [protocol.md](protocol.md) §13.3。

所有阈值与默认值对应 1.0.0（协议 v1）。发布数字仍只代表本机 loopback，不是跨机器承诺。

## 1. 最小可行清单

| 项 | 默认 | 上生产前必须确认 |
|---|---|---|
| 账号 | — | 一个应用一套 NATS 账号；调用方与服务端可以是不同用户，但不能与无关应用共享可写前缀 |
| subject 前缀 | `connect.rpc` | 同一账号内多个应用不共用前缀；改前缀时两侧同时改 |
| queue group | `connectnats` | 同一服务的所有副本用同一个值；不同服务/不同部署不共用 |
| inbox 前缀 | `_INBOX` | 客户端与服务端两侧一致；不一致时通常表现为 `DeadlineExceeded`，也可能在握手阶段被客户端以 `Internal` 拒绝（客户端用同一前缀校验 `ready` 的 `reqInbox`） |
| 发布权限 | — | `Mount` 只能发现订阅被拒；发布被拒表现为 `DeadlineExceeded`，必须跑真实调用验收 |
| `max_payload` | 1 MiB | 要收大于 1 MiB 的消息时先调大服务端；本库的 4 MiB 接收上限不会突破它 |
| `max_subscriptions` | 不限 | 至少覆盖 `2S+1`（`S` 为每个实例挂载的服务数；启用 `$SRV` 为 `2S+2`） |
| deadline | — | 一元调用必须带 deadline；流式依赖 keepalive（默认 30s/90s）。要把这条变成硬约束，开 `WithUnaryDeadlineRequired()`，缺失 deadline 的调用直接 `InvalidArgument` |
| handler 契约 | — | handler 必须尊重 ctx 并最终返回；不返回会永久占用 1 个并发名额，库无法回收 |
| keepalive 对称 | 30s / 90s | 两侧同时开启；构造时校验 `timeout ≥ 2×interval`（ADR-034）；进程挂起超过 timeout 会断流 |
| 调用上界 | 关闭 | **调用方不可信时必须两项都开**：默认没有时间上界，1024 个并发名额被占满后所有新调用返回 `ResourceExhausted`，而只发 `ping` 的对端不会触发 keepalive 超时。`WithMaxCallDuration(d)` 把服务端 handler ctx 收紧到 `min(客户端 deadline, d)`（一元与帧式同样套用，一元没带 `Connect-Timeout-Ms` 也套用）；`WithStreamIdleTimeout(d)` 回收「对端只保活、不推进」的帧式流。`d` 应明显大于正常帧间隔与调用时长。两者仅服务端生效，默认关闭 |
| 并发预算 | 1024 | `WithMaxConcurrentCalls` 由一元与帧式共用，按最慢调用估，不要按 QPS 估 |
| 内存上界 | 约 16 GiB（默认上界） | `WithMaxConcurrentCalls × min(WithWindow × 有效接收上限, WithStreamMaxBytes)` 只是上界，不是常态；`Mount` 在 ≥1 GiB 时打 `connectnats: default memory budget is large`，并发不限时改打 `connectnats: receive budget is unbounded because the call limit is unlimited`。内存敏感部署显式收窄并发或设置 `WithStreamMaxBytes` |
| procedure 来源 | — | 不得把不可信输入直接当 procedure 名；缓存上限 4096，超限后退化为每次拼接（ADR-033） |
| 指标回调 | — | 仍不建议 panic：panic 会被恢复、记 ERROR（含回调名与栈）并计数，调用继续；唯一例外是客户端构造期的 `StreamStarted`，会先清理再原样抛出 |
| 入站数值上限 | `2^31-1` / `9223372036854` | 本实现拒绝 `Connect-Window > 2147483647` 与 `Connect-Timeout-Ms > 9223372036854`（约 292 年）；`open`/一元请求返回 `InvalidArgument`，`ready` 返回 `Internal`。这是实现安全上限，不是调优项；自研对端不要发送超过此范围的值 |
| 重试 | 不自动重试 | 有副作用的调用必须带业务幂等键；`StreamID` 不能当幂等键 |
| 退出 | — | 先 `Service.Shutdown(ctx)`，再关闭自己持有的 `*nats.Conn` |
| 日志 | 关闭 | 开启 `WithLogger` 后确认不输出凭据；不要在生产开 nats.go 的协议级 trace |

### 1.1 五类硬规则的验收动作

上表里五项「配错不会报错、只会挂起或占满」的规则，逐条对应一个上线前动作：

> 这五类是 §1 部署清单里「违反后静默挂起或占满」的子集。README「硬限制（用前必读）」另列结构性边界——keepalive 余量（`timeout ≥ 2×interval`）、`WithMaxConcurrentCalls` 由一元与帧式共用、`Shutdown(ctx)` 到期携带残留条目、忽略 ctx 的 handler 无法回收；它们同样有验收动作（见 §7、§8），只是失败方式通常是「明确报错或可观测的残留计数」，不属于本表这一类。

| 硬规则 | 违反后的症状 | 上线前怎么验 |
|---|---|---|
| 一元必须带 deadline | 响应丢失时 `Receive` 永久阻塞，服务端 handler 一直占名额 | 静态检查所有一元调用点都从 `context.WithTimeout` 派生；需要硬约束时开 `WithUnaryDeadlineRequired()`，并用一条无 deadline 的调用确认返回 `InvalidArgument` |
| keepalive 必须双侧对称 | 单侧 `WithKeepalive(0, 0)` 时，静默健康流在 timeout 后被杀 | 两侧配置由同一份部署模板生成；`WithKeepalive(30s, 31s)` 应被构造拒绝（校验 `timeout ≥ 2×interval`） |
| procedure 不得来自不可信输入 | 缓存被外部路径刷到上限（4096）后不再缓存，调用退化为每次拼接 | 调用点只接受生成的常量 procedure；不要把 HTTP 路径、消息字段直接传入 |
| handler 必须尊重 ctx 并返回 | 每个不返回的 handler 永久占 1 个并发名额，累计到上限后整服务拒绝新调用 | 代码评审确认 handler 监听 `ctx.Done()`；`Shutdown(ctx)` 超时日志里的残留计数应在预算内为 0 |
| 指标回调不得 panic | 旧行为是服务端 panic 终止进程；现在服务端与客户端回调的 panic 会被恢复、记 ERROR 并计数，调用继续；构造期 `StreamStarted` 仍会清理后原样抛出 | 回调内仍不做可能 panic 的断言/空指针解引用；用一条测试调用覆盖 panic 路径，确认进程存活且日志出现 `connectnats: panic in callback` |

## 2. 账号与 ACL

### 2.1 宽松矩阵（先照抄，再考虑收窄）

| 主体 | publish | subscribe |
|---|---|---|
| 客户端 | `<prefix>.>`、`<inboxPrefix>.>` | `<inboxPrefix>.>` |
| 服务端 | `<inboxPrefix>.>` | `<prefix>.>`、`<inboxPrefix>.>` |

两侧都需要 inbox 空间的**双向**权限。只给「客户端 subscribe、服务端 publish」会在流式调用的第二帧起失败：客户端的 `close-send`/`credit`/`cancel` 要发往服务端分配的 `reqInbox`。

一元的权限更少：请求走 `<prefix>.<service>.<method>`，响应走客户端自己的 respInbox，不需要客户端向 `<inboxPrefix>.>` 发布。但同一个 `Transport` 通常也承载流式调用，按完整矩阵配置更省事。

### 2.2 收窄矩阵

当部署能保证 inbox 恰好 4 个非空 token（`<inboxPrefix>.<owner>.<stream>.{req,resp}`）时，可以按方向与 token 收窄：

| 主体 | publish | subscribe |
|---|---|---|
| 客户端 | `<prefix>.<service>.>`、`<inboxPrefix>.*.*.req` | `<inboxPrefix>.*.*.resp` |
| 服务端 | `<inboxPrefix>.*.*.resp` | `<prefix>.<service>.>`、`<inboxPrefix>.*.*.req` |

`<prefix>.<service>.>` 同时覆盖方法 subject 与 `_cancel.>` 子树。若 `inboxPrefix` 自身含 `.`，或允许自研客户端生成更深的 subject，必须退回 2.1 的宽松规则，否则合法帧会被 ACL 拒绝。

`acl_test.go` 的 `TestACLNarrowPermissionsCarryEveryStreamType` 用这份收窄矩阵跑通四种流型；`TestACLPermissionGaps` 钉住两类失败模式。`leaf_test.go` 的 `TestLeafNodeCarriesACLPermissions` 在同一收窄矩阵上叠加真实 hub/leaf 链路，四流型与取消跨 leaf 完成且两端连接零权限告警。

### 2.3 `allow_responses`

`allow_responses` 只对本端收到的请求授予「回给该 Reply」的权限，默认**每个请求 1 条响应**。

- 一元调用：1 条响应，默认值够用。
- 服务端流/双向流：服务端要发多条响应，必须调大 `max`，或直接显式授予 `publish: <inboxPrefix>.*.*.resp`。
- 客户端：流式的后续帧不是对 `open` 的响应，`allow_responses` 覆盖不到，必须显式授予 `publish: <inboxPrefix>.*.*.req`。

### 2.4 失败模式

| 被拒的权限 | 表现 | 发现时机 |
|---|---|---|
| 客户端响应池订阅 | `NewTransport` 返回 `PermissionDenied` | 启动时 |
| 服务端方法 / `_cancel` / 请求池订阅 | `Mount` 返回 `PermissionDenied` | 启动时 |
| `$SRV.>` 订阅 | `Mount` 返回 `PermissionDenied` | 启动时 |
| 服务端响应发布 | `Mount` 成功；调用等到 deadline，报 `DeadlineExceeded`；服务端连接同时报权限错误 | 第一次真实调用 |
| `$SRV` 应答发布 | `Mount` 成功；`$SRV.PING` 无应答 | 第一次 `nats micro ls` |
| 客户端请求发布 | 调用等到 deadline，报 `DeadlineExceeded` | 第一次真实调用 |

因此**启动成功不等于权限正确**。上线后必须从每个网络分段各跑一次一元与一次流式调用。

### 2.5 取消边界

取消 subject 是 `<prefix>.<service>._cancel.<streamID>`，`streamID` 从请求的 `Reply` 推导，不携带调用者身份。`streamID` 本身是 128 位随机串（ADR-036），猜不到；但这不构成边界——能看到 `Reply` 的旁观者已经拿到了它。服务端验 service token，它只是作用域、不是凭据。

能取消的前提是「看得到请求 + 能写目标服务的 `_cancel.>`」。生产上靠账号与 ACL 约束：

- 一个应用一套账号，调用方 `subscribe` 只到自己的 inbox；
- 不要把 `<prefix>.>` 的发布权限给无关应用；
- 接受残余风险：同应用内被攻陷的客户端可以伪造取消，也能直接发请求。

细节、实测与未采纳的将来选项见 [protocol.md](protocol.md) §13.3 与 [decisions.md](decisions.md)「Q3 补充：取消的可信边界」。

## 3. subject 前缀与 queue group

- **前缀隔离**：所有 RPC subject 是 `<prefix>.<service>.<method>`。默认 `connect.rpc`；多应用共用一个账号时，每个应用用独立前缀（如 `acme.rpc`、`jobs.rpc`），否则 ACL 的 `<prefix>.>` 会天然互相开放。
- **方法名保留**：方法名不得以 `_cancel/` 开头，`Mount` 以 `InvalidArgument` 拒绝；名字恰好是 `_cancel` 仍合法。
- **queue group 按服务加后缀**：实际队列组是 `<WithQueueGroup>-<service>`。因此同一服务的所有副本必须配置相同的 `WithQueueGroup`；不同服务即使 subject 子树重叠也不会互相抢消息。
- **不同部署不共用队列组**：蓝绿发布、灰度或两个独立环境如果共享账号，用不同的 group 值，否则两个版本会均分流量，而不是按你的发布策略分流。
- **`_cancel` 与 `$SRV` 不参与 queue group**：每个实例都要看到取消；每个实例都要独立应答发现请求。订阅足迹因此随实例数增长，但不随并发增长。

## 4. inbox（`_INBOX`）

- 客户端池订阅是 `<inboxPrefix>.<transportToken>.*.resp`；服务端池订阅是 `<inboxPrefix>.<instanceToken>.*.req`，每实例一条、与并发无关。
- `WithInboxPrefix` 必须在客户端与服务端两侧一致（默认 `_INBOX`）。服务端用这个前缀校验请求的 `Reply`；客户端也用同一前缀校验 `ready` 返回的 `reqInbox`。不一致时：服务端拒收请求且错误发不回不合法前缀，调用方通常看到 `DeadlineExceeded`；若服务端接受了握手，客户端会在收到 `ready` 后以 `Internal` 终止。若部署改写了 inbox 根，两侧同时改，并按 2.2 重新核对 ACL。
- 收窄 ACL 的 `*.*.req` / `*.*.resp` 假设前缀不含点、且 subject 恰好 4 个 token；改前缀或自研客户端前先核对。
- NATS 的 `allow_responses` 不能替代服务端生成的请求 inbox：它只覆盖「回复收到的请求」，而服务端请求池是服务端自己订阅的 subject。

## 5. 尺寸与订阅预算

两个上限不是同一个旋钮，先撞到的通常是 NATS 服务端那个：

| 上限 | 默认 | 由谁决定 | 超出时 |
|---|---|---|---|
| `max_payload` | 1 MiB | NATS 服务端 | 发送方在发布前被 nats.go 拒绝，`ResourceExhausted` |
| `WithReadMaxBytes` | 4 MiB | 本库 | 解压后超过即 `ResourceExhausted` |

- **有效接收上限 = `min(WithReadMaxBytes, conn.MaxPayload())`**。要收 4 MiB 必须先调大服务端 `max_payload`；`NewTransport`/`Mount` 检测到倒挂且配置了 logger 时打一条 WARN，但不失败。
- **header 计入 `max_payload`**：nats.go 按 `len(payload)+len(headers)` 预检。大 metadata 会提前触发上限。
- **每流未消费上界** = `min(WithWindow × 有效接收上限, WithStreamMaxBytes)`。默认窗口 16，`WithStreamMaxBytes` 关闭；服务端总量上界约为 `WithMaxConcurrentCalls × 每流上界`，默认 1024 时这是上界而非常态。
- **内存敏感部署**显式收窄 `WithMaxConcurrentCalls` 或设置 `WithStreamMaxBytes`，不要依赖默认值。

按目标预算反算并发上限（`WithStreamMaxBytes` 关闭、`window=16`）：

| 流式 payload 预算 | 有效上限 1 MiB（NATS 默认） | 有效上限 4 MiB |
|---|---|---|
| 1 GiB | `WithMaxConcurrentCalls` ≤ 64 | ≤ 16 |
| 4 GiB | ≤ 256 | ≤ 64 |
| 16 GiB | ≤ 1024（默认） | ≤ 256 |

算法：`maxConcurrent ≤ 预算 / (window × 有效上限)`。一元每调用占一条消息（≤ 有效上限），与帧式共用同一个信号量。表里不含响应池的瞬时缓冲（`max(WithReadBuffer, 256)` 条）和 nats.go 每订阅 64 MB pending。默认值改动会直接打破 `TestByteEnvelopeSentinel`，届时必须同步重算本表。
- **订阅足迹**：每个 `Service` 实例 `2S+1`（`S` 个方法 subject + `S` 个 `_cancel.>` + 1 个请求池），启用 `$SRV` 为 `2S+2`；每个 `Transport` 恒为 1。把连接级 `max_subscriptions` 配到至少这个数；客户端与服务端共用一条连接时按两者之和配置。
- **v1 不分块**：超过 `max_payload` 的消息直接失败，没有 chunk 回退。

`Service.SubscriptionCount()` 与 `Transport.SubscriptionCount()` 可用于启动自检；`Close`/`Shutdown` 后应为 0。

### 5.1 吞吐调优：窗口与合批

实测口径与原始表格见 [design.md](design.md) §8.5；本节只给部署动作。默认窗口 16 不变，库不提供自动窗口或自动调优选项。

- **窗口是接收侧配置，按方向生效**：客户端 `WithWindow` 决定服务端→客户端（响应）方向的未消费条数，服务端 `WithWindow` 决定客户端→服务端（请求）方向。只调大发送侧没有用，要调的是接收侧。
- **默认 16 是通用折中**：它避开了窗口 1「每条消息等一次 credit 往返」的悬崖，同时压住默认最坏内存上界。进程内 NATS、1000 条消息/流实测（linux/amd64）：窗口 1 约 20–21k msgs/s，16 约 192–201k，64 约 320–333k，不限（显式 `WithStreamMaxBytes(64<<20)`）约 615–632k。单流稳态上限约为 `window / credit 往返延迟`（量级估计），高 RTT 链路受影响明显。
- **什么时候调大**：服务端流或大量响应先按默认值上线；若 profile 显示发送端阻塞在 credit 往返、且接收端消费得过来，把**接收侧**调到 `WithWindow(64)`。调到 64 后必须重算预算：`每流上界 = min(64 × 有效接收上限, WithStreamMaxBytes)`；关闭 `WithStreamMaxBytes` 时最坏上界是默认的 4 倍，应按 §5 的表缩小 `WithMaxConcurrentCalls`，或显式设置 `WithStreamMaxBytes`。
- **`WithWindow(0)`（不限）只用于可信内网或基准**：必须同时设置 `WithStreamMaxBytes`，否则构造失败；慢消费者溢出按 `DataLoss` 暴露，`WithReadBuffer` 决定每流队列容量（默认 1024）与共享池队列下限 256。不要把不限窗口当成通用吞吐开关。
- **低延迟小消息不要盲目调大**：窗口越大，慢消费者或突发流量时允许的未消费缓冲峰值越高；先确认接收速度跟得上。
- **应用层合批优先于调窗口**：每个 `Send` 就是一条独立消息边界，参与序号、credit、压缩、`sendMaxBytes`、`MessageStats` 与逐消息错误处理，库不会在内部透明合并多次 `Send`。需要高吞吐时把多个业务项放进一条 protobuf 消息（`repeated` 字段或批量请求），或定义批量一元方法：消息数少 N 倍，帧头、credit、解析与每消息分配也同步少 N 倍，这是比调窗口更大的杠杆，批量语义由业务显式约定。

## 6. `$SRV` 发现（可选）

`WithMicroDiscovery` 默认关闭，关闭时零订阅、零行为变化。启用时每个 `Service` 增加一条 `$SRV.>` 纯订阅（不参与 queue group），并读取 `Metrics` 的 `StreamEnded` 生成 `num_requests`/`num_errors`。

- 服务端需要 `subscribe: $SRV.>`，以及能向请求方 `Reply` 发布：通常是 `publish: _INBOX.>`，或账号开启 `allow_responses`。只给订阅时 `Mount` 成功，但 `$SRV.PING` 永远无应答。
- 同一账号内，同一个发布名只应有一个 connectnats 适配器应答；否则监控方会收到多条应答。若另有 `nats.go/micro` 服务使用同名，也是同样的运维前提。
- `MicroConfig.Version` 必填；发布名重名、覆写名非法、版本为空都会让 `Mount` 以 `InvalidArgument` 失败。
- 它不改变 v1 线协议，也不替代 NATS 自身的鉴权、TLS 与账号体系。完整说明见 [micro-adapter.md](micro-adapter.md) §7。

## 7. 连接、重连与所有权

- 库**不关闭**传入的 `*nats.Conn`；连接所有权归调用方。`Transport.Close`/`Shutdown` 只退订并结束在飞调用。
- **没有调用方身份**：`Connect-Req-*` 等身份 header 是普通 header，能发布到方法 subject 的客户端都能伪造；不要在 handler 里用它做授权。可信边界是 NATS 账号/ACL 与连接属性。取消同样不绑定调用者身份（§2.5）。
- **容量按连接共享**：一个 `Transport` 只有一条 `*nats.Conn`、一条响应池订阅和一个 demux 协程。某条流的消费端不读只会让该流队列溢出并以 `DataLoss` 结束（`TestTransportPoolOverflowIsIsolated`）；但共享响应池自身被 nats.go 丢弃消息（`Dropped` 增长）时，同一 `Transport` 上的全部在飞帧流与一元调用会一起以 `DataLoss` 结束（`TestTransportPoolDropEndsEveryInflightCall`），池保持打开，新调用仍可服务。需要隔离池级丢弃影响时按业务拆分连接与 `Transport`（`TestTransportPoolDropIsIsolatedToTransport`）。服务端请求池只承载帧流，丢弃时只结束该 `Service` 的在飞帧流，不经请求池的一元调用与独立 `Service`/连接不受影响（`TestServicePoolDropEndsEveryInflightFrameStream`、`TestServicePoolDropIsIsolatedToService`）。单连接吞吐也受 nats.go 的读协程限制，不能靠增加并发突破。
- **按进程共享一个 `Transport`**：`Transport` 是并发安全的（见 `transport.go` 的包注释），一个进程通常只需要一个实例承载全部客户端调用，不要每个 worker 或每次请求新建。2026-12-14 用 `example/loadgen -conns` 在同一服务端上对比 100 并发压 1 / 10 / 100 条连接：6 509 / 5 079 / 6 666 rps，Ping p50 5.19 / 6.75 / 6.73 ms——三档差异落在到远端集群的路径波动范围内，**共享连接不会让 rps 变高**；它的收益是少 N−1 套 nats.go 收发协程与调度开销（profile 里客户端 86% 的 CPU 花在 runtime 调度上），以及少 N−1 条 broker 连接，并且一条连接实测能承载 100 条并发流、0 错误。代价就是上一条的隔离性——需要按业务隔离丢包与背压时再拆连接，不要默认按并发拆。数据与口径见 [decisions.md](decisions.md) ADR-073。
- **`Transport.Close()` 可能无限等待**：它等待全部在飞流释放，没有超时；对端或 handler 不结束时调用会一直阻塞。进程退出、滚动升级等有预算的场景用 `Transport.Shutdown(ctx)`。
- **指标回调同步执行**：回调由处理该流的 goroutine 直接调用，`StreamEnded` 还在清理路径上；慢回调会拖住该流收尾。不要在回调里做阻塞 I/O。
- TLS、账号、NKey/JWT、凭据轮换全部由 NATS 连接层负责，传输层不重复鉴权。
- 建议显式配置 nats.go 的连接参数，而不是依赖默认值：
  - `nats.MaxReconnects`（`-1` 为无限）、`nats.ReconnectWait`；
  - `nats.ReconnectBufSize`：断线期间发布缓冲的上界，溢出后发布会失败并以 `Unavailable` 结束；
  - `nats.Timeout`、`nats.PingInterval`/`MaxPingsOut`。
- **重连语义**：nats.go 自动重连并恢复同一条池订阅；服务端不需要重建池。
  - 断线期间的消息可能丢失；跨重连的流若序号缺口，以 `DataLoss` 结束。
  - 服务端实例与流的订阅一并消失（进程重启）时，旧流在 keepalive 超时内以 `Unavailable` 结束，不会挂起。
  - 只有 broker 重启、两端进程与流状态都在且没有序号缺口时，旧流可以继续（同机重启已由 `TestInflightStreamSurvivesBothSidesReconnect` 覆盖）；对端消失的旧流不续传。
  - 重连完成后，新的一元调用与流式调用正常。
  - 连接永久关闭（池订阅关闭）时，`Service` 以 `Unavailable` 中止全部在飞调用：帧式流与一元调用都会取消 handler ctx，并停止接收新调用；短时断连/重连中不触发该路径，仍由 keepalive、deadline、`WithMaxCallDuration` 与 `Service.Shutdown` 兜底（ADR-092）。
  - 指标 `ReconnectFailure` 只在「终止码为 `Unavailable` 且流释放时连接仍在重连」时为真，用于区分重连失败与普通业务不可用。
- **keepalive 必须双侧对称**：`WithKeepalive(0, 0)` 关闭保活后，静默死亡的 peer 只能靠调用 ctx 或 NATS 连接关闭发现；若只有一侧关闭，静默期间另一侧会在 `timeout`（默认 90 s）后把**健康流**判死。协议没有保活能力位，运行期无法检测这种不对称，只能靠部署约定。
- **`timeout` 至少是 `interval` 的 2 倍**：构造时校验 `timeout ≥ 2×interval`（ADR-034），`WithKeepalive(30s, 31s)` 直接返回错误。默认 30/90 已有 3 倍余量；进程/VM 挂起超过 timeout 的流恢复后需要重建，服务端按设计不发 end。
- `WithKeepalive(0, 0)` 只适合有外部 liveness 保障的环境；一般不要在生产关闭。
- **credit 丢失的补偿依赖保活**：`window > 0` 时每个 `ping` 都重述累计 `Connect-Consumed`，这是独立 credit 帧在网络上丢失后的主要补带路径；关闭保活后只能等下一次业务帧。窗口不会因一条 credit 帧丢失而永久卡死，但补偿延迟等于下一个 `ping`（默认 30 s）或下一帧的间隔。
- **调用时长与空闲进展默认没有上界**：keepalive 只约束「多久没收到任意帧」，不约束调用总时长，也不区分「对端在 ping」与「业务在推进」。需要硬上界时开 `WithMaxCallDuration(d)`（服务端把 handler ctx 收紧到 `min(客户端 deadline, d)`；一元调用即使没带 `Connect-Timeout-Ms` 也同样套用）或 `WithStreamIdleTimeout(d)`（d 内没有任何进展即发 `deadline_exceeded`；进展含任一方向的数据帧与**让发送窗口前进的** credit，重复同一累计值的 credit 不算，`ping` 不算）。两者默认关闭且只影响服务端；`d` 必须明显大于正常帧间隔，否则繁忙但停顿的流会被误杀。无限窗口（`WithWindow(0)`）下没有 credit 可观察：客户端既不消费也不发帧时该上界不会触发，应改用 `WithStreamMaxBytes` 的丢弃计数发现。对端若伪造超过本侧已发送数的 `Connect-Consumed`，流会按 `DataLoss` 终止，无法用它刷新 idle 或撑开发送窗口；剩余盲区是「确认收到但不处理」的合法 credit（协议无法验证它是否真的消费），这类对抗性调用方仍要配 `WithMaxCallDuration`。**调用方不可信时这两项不是可选项**：默认配置下没有时间上界，1024 个并发名额被占满后所有新调用返回 `ResourceExhausted`，而只发 `ping` 的对端不会触发 keepalive 超时。

## 8. deadline 与幂等

- **一元调用必须带 deadline**。单消息一元没有可往返的帧：响应丢失时 `Receive` 只会等响应或 ctx，没有 deadline 就永久阻塞。v1 不加看门狗，因为它无法区分「慢」与「丢」；若要把「必须带 deadline」变成硬约束，开 `WithUnaryDeadlineRequired()`（ADR-035）：缺失 deadline 的调用在客户端入口被拒，返回 `InvalidArgument`，默认关闭。
- **handler 必须尊重 ctx 并最终返回**。库无法终止 goroutine，强删路由会让后续 `Send` 串到复用同一 streamID 的新调用，并让 goroutine 数失去上界；不返回的 handler 会一直占 1 个并发名额，直到进程退出。`WithMaxCallDuration` / `WithStreamIdleTimeout`（默认关闭）能让**遵守 ctx** 的 handler 在超时后从 `Receive`/`Send` 返回并释放名额，但对完全忽略 ctx 的 handler 仍无解。
- 流式调用有 keepalive 兜底（默认 30s/90s），但业务仍应设置整体 deadline，避免慢消费者无限占用并发槽。
- 传输层不自动重试，也不提供「可安全重试」标志。是否重试由调用方或拦截器按 `connect.Code` 与 `Spec.IdempotencyLevel` 决定。
- 有副作用的调用必须携带业务幂等键。`StreamID` 只用于日志关联，跨重试不稳定。
- `Unavailable`/`Canceled`/`DataLoss` 都可能是「handler 已提交、响应丢失」；`DataLoss` 只表示消息缺失，不能推断「服务端未执行」。六阶段表见 [README](../README.md#结果不确定性与重试)。

### 8.1 异常终止与标准用法（note）

客户端/服务端进程崩溃、被 `kill`、网络分区或 NATS server 重启时，库只能回收自己观察到的资源：连接永久关闭时客户端 `Transport` 与服务端 `Service` 会自动收尾（ADR-092），帧式静默由 keepalive（默认 30s/90s）兜底。协议 v1 的一元调用没有每调用通道和保活，因此生产按以下标准用法避免把「对端已死」变成无界占用：

- 客户端一元调用必须带 deadline，生产开启 `WithUnaryDeadlineRequired()`；直接使用 `Transport.NewClientStream` 时在放弃或读完后 `Close`（生成方法/`CallUnary` 自带 `Close`）。
- 服务端 `Mount` 配置 `WithMaxCallDuration(d)`（取业务合法最长调用时长）；handler 必须尊重 ctx 并及时返回，不在 handler 中做无超时阻塞 I/O。只服务帧式流时也至少配置 `WithStreamIdleTimeout(d)`。
- 帧式调用保持 `WithKeepalive` 默认开启且双侧对称，不把 `WithKeepalive(0, 0)` 当作性能优化。
- NATS 连接显式配置 `MaxReconnects`/`ReconnectWait`/`ReconnectBufSize`/`PingInterval`/`MaxPingsOut`；监听 `ClosedHandler` 或由 supervisor 发现永久关闭后，调用 `Service.Shutdown(ctx)` / `Transport.Shutdown(ctx)` 并重建连接与对象；正常退出先 `Shutdown` 再 `conn.Close()`。
- 监控 `StreamStarted` 与 `StreamEnded` 差值、`ReconnectFailure`、`Shutdown` 的 `msgShutdownResidue` 日志、`SubscriptionCount` 与 handler 执行时长。
- **残余边界**：`WithMaxCallDuration`/handler ctx 只能通知取消，不能强杀 goroutine；handler 忽略 ctx 或永久阻塞时，资源仍到 handler 返回或进程重启才回收，`WithMaxCallDuration` 不是强杀保证。绑定在永久关闭的 `*nats.Conn` 上的 `Service`/`Transport` 也不会自行重建。
- **启动提示**：`WithMaxCallDuration` 与 `WithStreamIdleTimeout` 均未设置时，配置了 `WithLogger` 的 `Mount` 会记录 `connectnats: calls have no service-side duration bound` WARN（ADR-093）；它只是提醒，不会拒绝启动，也不会改变默认值。

## 9. 滚动升级与退出

`Service.Shutdown(ctx)` 的顺序是：退订方法与请求池（新调用得到 503 → `Unavailable`）→ 对活跃流发 `end` + `Unavailable` 并取消 handler ctx → flush → 等待 handler 返回；ctx 到期则提前返回 ctx 错误，并记录仍残留的注册表条目数。这是**立即中止，不是排空**：它不会先让在飞请求做完；要优雅排空，先在编排层摘流量再调用。返回**不等于**干净退出：不返回的 handler 仍占名额，直到进程结束。并发或重复调用共享同一次完成。

推荐的发布顺序：

1. 先启动新副本，确认 `Mount` 成功、`Service.SubscriptionCount()` 符合预期，并已完成一次真实调用。
2. 给旧副本一个小于编排器 grace period 的 `Shutdown` 预算（例如 grace 30s，预算 20s）。
3. `Service.Shutdown(ctx)` 返回后，再关闭自己持有的 `*nats.Conn`；需要时用 `conn.Drain()` 收尾其他订阅。
4. 旧副本退出时，在途调用收到 `end` + `Unavailable`；客户端重试到同一 queue group 的其他副本即可成功，不需要等待连接级信号或重连。
5. 客户端进程退出用 `Transport.Shutdown(ctx)`（有预算）或 `Close()`（无限等）；它会发布 best-effort 取消，让对端 handler 尽快停止。

没有 gRPC 式 GOAWAY：NATS 没有共享连接与流序，`Unavailable` 就是唯一的重试信号。蓝绿/灰度务必用不同的 queue group，否则新版本会直接分走一半流量。

## 10. 日志与敏感信息

- `WithLogger` 默认关闭。开启后记录协议违规、handler panic 与 `Shutdown` 超时残留：协议记录含 `stream`、`procedure`、`subject`（open subject）、`code`、`error`；panic 记录含 panic 值与堆栈；超时记录（`msgShutdownResidue`）含 `streams`、`unary_calls`、`cancel_routes` 三个计数，是超时瞬间的近似快照，可能跨越一次并发释放。
- 自定义 `slog.Handler` 的 panic 在日志边界由 `logWarn`/`logError` 恢复并丢弃该条记录（ADR-095）：日志写入失败不会终止进程，也不会跳过调用清理；此时对端仍收到固定的 `Internal` 错误。慢 handler 的阻塞仍属于日志实现自身责任，库不另起异步队列。
- 预期结果（取消、deadline、对端断开）不记录，避免正常流量刷日志。
- `ClientInfo.ServerURL` 使用 `ConnectedUrlRedacted()`，密码已脱敏；`PeerAddr` 留空是有意为之，NATS 不暴露发布者地址。
- 库不会记录连接凭据、JWT、NKey seed，也不会把 inbox 内的实例 token 当作身份。但**不要**把凭据、完整 creds 文件内容或带密码的连接 URI 打进自己的日志。
- nats.go 的 `Trace`/`Debug` 会打印协议级收发内容；生产不要开启，除非已确认输出不含凭据。
- 业务 handler 的错误信息会随 `end` 回传（受大小降级规则约束）。不要把 token、密码或内部地址放进错误 message；完整错误留在服务端日志即可。

## 11. 上线后验收

按网络分段（同机、同可用区、跨可用区，若存在网关则经过网关）各做一次：

1. 一元调用：带 deadline，确认 `CodeOK`，记录 RTT。
2. 服务端流：确认能收到多条响应并正常结束，验证 `allow_responses` 的 `max` 或显式响应发布权限。
3. 双向流：确认两个方向都能发，`CloseSend` 后仍能收完剩余响应。
4. 取消：调用方 cancel 后，服务端 `StreamEnded` 在合理时间内出现，code 为 `Canceled`。
5. 拒绝路径：故意去掉一条发布权限，确认现象是 `DeadlineExceeded` 而不是静默成功。
6. 观察 `Transport.Metrics()` / `Service.Metrics()`：`Subscriptions` 与预期一致，`ReconnectFailure`、`DroppedMessages`、`ProtocolErrors` 没有异常增长。

## 12. 尚未验证

以下不是配置项，而是当前测试覆盖不到的环境；不要把本文当作这些场景的承诺：

- 跨机器 route / leaf 拓扑、真实部署下的 ACL 与集群/leaf 组合，以及 NATS 间网络分区（同机三节点 route 集群由 `cluster_pool_test.go` 在 `CONNECTNATS_CLUSTER_URL` 下覆盖并已在本机 WSL2 实跑；同机 hub/leaf 与收窄 ACL 的组合由 `leaf_test.go` 的 `TestLeafNodeCarriesACLPermissions` 覆盖）；
- 网络分区、跨机器 RTT、网关对 `_cancel.>` 的限流；
- 真实 24 小时流量与跨机器长稳（本仓库只有本机 loopback 基准与可选的夜间 soak）；
- 不同版本客户端与服务端混跑（v1 明确不承诺跨版本互通）；
- 慢消费者把一条流的写阻塞住时的尾延迟：本机已定量（ADR-055/056，400 ms 写超时下该流 reader 在 200 ms 窗口内完成 0/200 帧），真实网络与网关下未测。

环境具备后，先按 [development-plan.md](development-plan.md) 的 P16-H/P16-R 补齐故障用例，再更新本文。

### 12.1 `C6` 锁窗口的现场取证

线上若出现「单条流的 `Receive`/`Close`/指标回调停顿，且与某个慢消费者相关」，按 ADR-055 的触发留一条证据，步骤：

1. 抓两次 goroutine 全栈，间隔 30 秒：`kill -QUIT <pid>`（Go 会把所有栈打到 stderr），或 `curl 'http://127.0.0.1:<addr>/debug/pprof/goroutine?debug=1'`（仅当进程启用了 `net/http/pprof`）。
2. 找阻塞方：同一条流上 `serverStream.sendLocked` → `publishLocked` → `PublishMsg` → `net.(*conn).Write` 或 `syscall.Write`。Go 的 dump 不直接标出锁持有者，靠这条调用链判断是它握着 `mu` 在写。
3. 找等锁方：同一时刻的 `handleInbound` → `late` 停在 `sync.runtime_SemacquireMutex`，或 `Close`、指标快照停在同一处。
4. 顺手看后果：reader 停住后该流队列会填满，`Dropped()` 增长、调用以 `DataLoss` 结束；两条栈加这一条就是完整故事。
5. 本地复核机制（不改变结论，只确认现象）：`go test -tags c6proto -run TestWriterPrototypeUnblocksReader -v .`，见 ADR-056。

拿到第 2、3 步的栈就满足 ADR-055 的第一个条件。第二个条件已有机制数据，但真正的写协程实现还要一轮批次：`awaitCredit` 目前用 `sync.Cond` 等待，写协程阻塞在里面时终止帧排不进队列，得先把它改成可取消等待，`Close` 才能在写卡住时照样收尾。
