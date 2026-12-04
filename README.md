# connectnats

`connectnats` 是 [connect-go v2](https://connectrpc.com) 的 NATS 传输实现。它把每个 RPC 映射成一条由两个 NATS subject 组成的会话，使 connect 的生成代码、拦截器和 handler 可以直接跑在 NATS 之上，而不需要 `net/http`。

> **状态：预览版（preview，`v0.9.0` 未打 tag）**
>
> 线协议只有一个版本 `Connect-Protocol-Version: 1`：一元调用是「一条请求、一条响应」的单消息形态，流式调用使用帧（`open`/`ready`/`msg`/`end` 等）。1.0.0 冻结第一版规范；不兼容变更留到 v2.x，1.x 不维护双版本、不做能力协商、不提供兼容矩阵。协议 v1 已冻结，但 **API 与默认值仍在收集社区反馈，预览期内可能调整**。
>
> 已完成 M0–M8 与 1.0 收敛：wire 层（帧、header/元数据、subject、end-stream、压缩协商、序号/窗口/credit）、单消息一元、服务端与客户端传输、四种流型、流控与保活、运维与安全（`Shutdown`、`Close`、并发上限、size 与 header 预算、subject 防注入、`ServerInfo`/`ClientInfo`、日志与指标）、客户端响应池与服务端请求池（订阅足迹与并发无关）、与 `connectinprocess` 的契约测试，以及发布基准。发布门禁见 [`docs/v1.0-release-checklist.md`](docs/v1.0-release-checklist.md)。
>
> **2026-12-03 状态**：仓库在 `github.com/chenjpu/connectnats`；最近一次推送 `a14259f` 的 `ci` 全绿（build / `-race` test / lint / vuln）。`nightly` 的 `cluster` job 有通过记录：单机 3 个容器节点，有 route，`max_subscriptions=64` 的跨节点低订阅上限验收通过（不是跨机器）。`soak` job 跑满 1 小时通过（`CONNECTNATS_SOAK_DURATION=1h`，`-race`；此前一次失败是判据噪声，不是泄漏）。run 编号与时间以 Actions 页为准。尚未打 tag，也未创建 Release；route/leaf 拓扑、网络分区与跨机器 WAN 未验证。
>
> **反馈**：预览期内的问题与建议请开 issue，附 Go 版本、`nats-server -v` 与最小复现步骤；能直接用 `example/` 复现的优先处理。

## 为什么

connect-go v2 已经把 handler 与传输分离：

- 客户端通过 `connect.Transport.NewClientStream` 获取 `connect.ClientStream`；
- 服务端由传输层枚举 `connect.Server.Specs()` 安装路由，并在收到调用时执行 `connect.Server.Call`。

这意味着第三方可以新增传输而不改生成代码。NATS 是云原生场景里常见的事件/消息总线，具备 subject 路由、queue group 负载均衡、请求/响应和集群能力，很适合用来承载 RPC。本项目要解决的是 NATS 与 connect 流语义之间的差距：没有请求方向结束信号、没有端到端流控、at-most-once、单条消息默认受 `max_payload` 限制（服务端默认 1 MiB，可调）。

设计准则只有一条：**以 connect 自身的语义为基准**。协议里凡 connect 已经定义的（流生命周期、三组 header、错误模型、codec 与压缩协商、end-stream message），一律复用其语义与词汇；connect 没有的（`ready`、credit 窗口、序号、`cancel`、`ping`），才补充，并逐条说明「NATS 缺什么」。

## 设计要点

- **一元是一条请求、一条响应**：请求发布到方法 subject（参与 queue group），响应发布到请求方给定的 `respInbox`。没有 `open`/`ready`，也没有每调用的 `reqInbox`，happy path 2 条消息、1 个 RTT。
- **流式每 RPC 两个 subject**：`reqInbox`（C→S）与 `respInbox`（S→C），每个方向只有一个发布者，天然有序且流粘性稳定。两侧都池化订阅：客户端一条 `*.<stream>.resp`，服务端一条 `*.<route>.req`，订阅足迹与并发无关。
- **open 走 procedure subject**：`<prefix>.<service>.<method>`，queue group 只在“选择实例”时生效。
- **流式自建帧协议**：`open / ready / headers / msg / close-send / end / cancel / credit / ping`。
- **流式显式 `ready` 握手**：服务端注册好请求路由，并在 `ready` 中返回自己分配的 `reqInbox`，客户端才向该 subject 发后续数据，消除 NATS 的“无订阅即丢弃”竞态；`open` 是 `ready` 之前唯一允许发布的帧。
- **终止即 connect 的 end-stream message**：流式的 `end` 与一元的错误响应共用 `{"error": …, "metadata": …}`，状态码与 trailer 一次到达。
- **双向 credit 窗口**：端到端背压；窗口被违反时由 NATS 的慢消费者检测兜底并暴露为 `DataLoss`。
- **两种形态、四种流型**：一元走单消息，服务端流/客户端流/双向流走帧；bidi 自 v0.2 起不再标记 experimental。
- **诚实的语义**：core NATS 是 at-most-once，序号缺口会映射为 `DataLoss`，不做静默重试。
- **拦截器就是观测点**：库不引入 OpenTelemetry 依赖，追踪与指标由 `otelconnect` 挂在 `connect.NewClient` / `connect.NewServer` 上，`CallInfo` 已带好 `traceparent` 的往返通道与 `ServerInfo`/`ClientInfo`。接线方式与三个默认行为见 [`docs/observability.md`](docs/observability.md)。

完整设计见 [docs/design.md](docs/design.md)，线协议规范见 [docs/protocol.md](docs/protocol.md)。

## 单消息一元

一元调用不是帧：客户端把一条消息发布到 `<prefix>.<service>.<method>`，服务端把一条响应发布到请求方给出的 `respInbox`。请求与响应都不带 `Connect-Frame`，版本 header 为 `1`；成功响应带 `Connect-Res-*` 与 `Connect-Trailer-*`，错误响应用 `Connect-Error-Code` / `Connect-Error-Message`，正文仍是 connect 的 end-stream message，因此 `details` 与 `debug` 不丢失。

判别是结构性的：没有 `Connect-Frame` 即单消息一元；声明为 `unary` 的帧式 `open` 以 `Unimplemented` 拒绝，流式方法收到单消息请求同样拒绝。两者不互相降级。

取消走服务级 subject `<prefix>.<service>._cancel.<streamID>`：客户端从自己的响应 inbox 派生 key，服务端每个服务一条常数订阅（不参与 queue group，未持有该调用的副本只做一次 map 查表后丢弃）。流式调用保留 `reqInbox` 上的 `cancel` 帧。

相对 v0.2 的帧式一元（历史数据，仅用于理解收益；来源 [`docs/decisions.md`](docs/decisions.md)「Q3 实测结论」）：

| | v0.2 帧式一元 | v1 单消息一元 |
|---|---|---|
| 每调用消息数 | 5.00 | 2.00 |
| 顺序延迟 | ≈126µs | ≈96µs |
| 饱和吞吐（96–384 goroutine） | 基准 | 2.0–2.3× |

以上是本机 CPU/loopback 成本，不是跨机器、跨网络或跨版本的性能承诺。

运维前提与边界：

- 调用方需有 `publish: <prefix>.<service>._cancel.>` 权限；方法名不得以 `_cancel/` 开头（`Mount` 以 `InvalidArgument` 拒绝），名字恰好是 `_cancel` 仍合法。
- **取消不绑定调用者身份**。有效边界是 NATS 账号与 ACL（一个应用一套账号，调用方 `subscribe` 仅限自己的 inbox），细节与残余风险见 [`docs/decisions.md`](docs/decisions.md)「Q3 补充：取消的可信边界」。
- **未验证**。route/leaf 拓扑、网络分区、跨机器 RTT，以及网关是否限流 `_cancel.>` 均未测。

## API

```go
import (
    "connectrpc.com/connect/v2"
    "github.com/chenjpu/connectnats"
    "github.com/nats-io/nats.go"
)

// 客户端
conn, err := nats.Connect(nats.DefaultURL)
transport, err := connectnats.NewTransport(conn)
defer transport.Close() // 结束在飞调用并释放订阅；不关闭 conn
client := pingv1connect.NewPingServiceClient(connect.NewClient(transport))

// 服务端
server := connect.NewServer()
pingv1connect.RegisterPingServiceHandler(server, pingServer{})
service, err := connectnats.Mount(conn, server, connectnats.WithQueueGroup("ping"))
defer service.Shutdown(ctx)
```

可用选项：

```go
WithSubjectPrefix("connect.rpc")
WithInboxPrefix("_INBOX")
WithQueueGroup("connect")
WithCodecs(...)
WithCompressors(...)
WithSendCodec("proto")
WithSendCompression("identity")
WithCompressMinBytes(1024)
WithReadMaxBytes(4 << 20)
WithSendMaxBytes(0)
WithHeaderMaxBytes(64 << 10) // 0 = 关闭
WithStreamMaxBytes(0)        // 0 = 关闭；WithWindow(0) 时必须显式设置
WithWindow(16)
WithReadBuffer(1024)     // 仅当 WithWindow(0) 时生效
WithKeepalive(30*time.Second, 90*time.Second)
WithMaxConcurrentCalls(1024) // 服务端与客户端通用；0 = 不限
WithSendStallTimeout(0) // 0 = 关闭
WithLogger(nil)         // nil = 不输出日志
WithMetrics(Metrics{})  // 零值 = 不回调
WithMicroDiscovery(MicroConfig{Version: "1.0.0"}) // NATS micro ($SRV) 发现，默认关闭
```

`WithMicroDiscovery` 让 `nats micro ls|info|stats` 等工具看到 `Mount` 挂载的服务：每个 `Service` 新增一条 `$SRV.>` 订阅，按 `nats.go/micro` 的 JSON 协议应答 `PING`、`INFO`、`STATS`。它不改变 v1 线协议；统计复用 `WithMetrics` 的 `StreamEnded`（一条流 = 一次请求，只统计服务端），与用户回调组合而不是替换。服务端需要 `subscribe: $SRV.>` 与应答发布权限（`publish: _INBOX.>` 或 `allow_responses`），`version` 必须显式配置。发布名默认是 service token 按点换横线（`acme.files.v1.FileService` → `acme-files-v1-FileService`），生成代码无需额外配置；需要缩短或消歧时用 `MicroConfig.Services[token].Name` 覆写。详见 [`docs/micro-adapter.md`](docs/micro-adapter.md)。

[`example_test.go`](example_test.go) 中的 `ExampleNewTransport`、`ExampleMount` 与 `ExampleWithMetrics` 展示客户端、服务端与指标接线，`go test` 会编译它们（示例假定 `nats.DefaultURL` 上有可用的 NATS）。

需要一个可直接运行、覆盖四种 RPC 形状的端到端示例（含 `.proto`、生成代码与 `server`/`client` 两个命令）时，见 [`example/`](example/README.md)。

`Mount` 在调用时快照 `connect.Server.Specs()` 并安装路由，因此 `Register` 必须发生在 `Mount` 之前；`Mount` 之后新增的方法不会被路由，调用会落到 unknown handler（`Unimplemented`）。这与 `connecthttp` 里「先注册后启动 mux」的顺序一致，但更容易被忽略，因为 NATS 没有显式的 `Serve`。

## 与 connect-http 的差异

`connectnats` 与 `connecthttp` 共用 connect 的流契约、拦截器和同一份 `protoc-gen-connect-go` 生成代码，但不是同一条线协议：HTTP 客户端不能直连 NATS 挂载的服务，反之亦然。

| 维度 | connecthttp | connectnats |
|---|---|---|
| 互操作 | Connect / gRPC / gRPC-Web 客户端 | 只有 connectnats 客户端；跨网关需翻译 subject 与 `Connect-Req-*` / `Connect-Res-*` 前缀 |
| 负载均衡 | 连接粘性，或在前面挂 per-request LB | 一元逐次经 queue group；流一旦 `open` 就粘在接单实例 |
| 背压 | HTTP/2 字节窗口 | 自建 credit 窗口，v1 按消息条数（默认 16） |
| 可靠性 | 连接错误可重试 | core NATS at-most-once；序号缺口报 `DataLoss`，传输层不重试 |
| Connect GET | 支持幂等 GET | 不支持，全部经 `open` 建立 |
| 并发闸门 | 无内置上限 | `WithMaxConcurrentCalls` 默认 1024，超限立即 `ResourceExhausted`，不排队 |
| 无订阅者 | 连接拒绝 / HTTP 5xx | nats-server 的 `Status: 503` 映射为 `Unavailable` |
| `CallInfo.Protocol` | `connect` / `grpc` / `grpcweb` | `nats`（`connectnats.ProtocolName`） |
| `CallInfo.PeerAddr` | 对端地址 | 空字符串；NATS 没有 HTTP 连接的对端概念 |
| `CallInfo.TransportInfo` | `connecthttp.*` | `*connectnats.ClientInfo` / `*connectnats.ServerInfo` |
| metadata 形状 | 裸 HTTP header | 请求 `Connect-Req-*`、响应 `Connect-Res-*`、trailer `Connect-Trailer-*` |
| 一元响应基数 | 客户端发现 0/多条 → `Unimplemented` | 0 条由服务端报 `Unimplemented`；多条时首条已发布，第二条 `Send` 返回 `io.EOF` |

按 `CallInfo.Protocol`、`PeerAddr` 或 `TransportInfo` 分支的拦截器、指标和追踪必须显式处理上表的后三行，不能假设 HTTP 传输的字段形状。两端的共同契约仍然是：`Send` 成功不代表对端已处理；`Receive` 读到 `io.EOF` 才释放资源；失败统一以 `*connect.Error` 暴露。

## 仓库结构

```
connectnats-go/
├── connectnats.go      # Option、默认值与校验
├── transport.go        # connect.Transport 实现：一元走单消息，流式走帧
├── unary.go            # 单消息一元的 header 与错误常量
├── unary_client.go     # 单消息一元客户端：请求/响应各一条消息
├── unary_server.go     # 单消息一元服务端：校验、取消、Shutdown
├── client_stream.go    # 流式客户端：open、reader、Send/Receive/Close
├── message.go          # 收发消息的编解码与压缩（客户端/服务端共用）
├── server.go           # Mount、Service、Shutdown
├── server_dispatch.go  # 单消息/帧分派、open 校验、并发信号量
├── server_stream.go    # 流式服务端：ready、Receive/Send、finalize
├── wire.go             # 帧编解码与校验
├── header.go           # header 常量、canonicalize、错误构造
├── metadata.go         # 用户 metadata ↔ Connect-Req-/Connect-Res-
├── subject.go          # procedure ↔ subject 映射与 inbox 校验
├── status.go           # end-stream message（error + metadata）
├── compression.go      # 编码协商
├── flow.go             # 序号与窗口/credit 的纯逻辑
├── keepalive.go        # 共享保活循环：最小堆 + 单 ticker，每 Transport/Service 一个
├── stall.go            # WithSendStallTimeout：等待 credit 的超时状态
├── log.go              # WithLogger：协议异常/panic 的日志记录
├── metrics.go          # WithMetrics：成对起止、终止码、credit 阻塞与一元阶段
├── micro.go            # WithMicroDiscovery：$SRV 发现选项、身份与 endpoint 计划
├── micro_server.go     # $SRV.> 订阅、PING/INFO/STATS 应答与内部计数
├── errors.go           # 错误映射与 scrub
├── observability.go    # CallInfo 辅助：ServerInfo / ClientInfo
├── doc.go
├── stream_test.go      # 流式服务端/客户端的集成测试
├── unary_test.go       # 单消息一元：往返、错误、取消、Shutdown、指标
├── singlemessage_test.go # 手写单消息的测试驱动（rawUnaryCall）
├── bidi_test.go        # 双向流集成测试
├── flow_test.go        # 窗口/credit、超窗、慢消费者、丢帧检测
├── stall_test.go       # WithSendStallTimeout 的客户端/服务端停滞与多流隔离
├── keepalive_test.go   # 共享保活循环与 activityClock 的单元测试
├── keepalive_integration_test.go # 双侧保活超时
├── deadline_test.go    # deadline 发 end 与 Close/取消传播
├── reconnect_test.go   # NATS 重启：单侧消失时 Unavailable，双侧重连时流可继续
├── fault_test.go       # ready 前服务端消失、业务提交后实例失联
├── soak_test.go        # 夜间长稳（CONNECTNATS_SOAK_DURATION 开启）
├── shutdown_test.go    # Shutdown 排空：等在途 handler、并发调用、滚动重启重试
├── size_test.go        # WithReadMaxBytes/WithSendMaxBytes、header 预算与 max_payload 预检
├── security_test.go    # subject 注入防护：通配符 / 系统 subject / 错误前缀不建订阅
├── observability_test.go # ServerInfo/ClientInfo 字段、脱敏与查找语义
├── log_test.go         # WithLogger 的协议异常、丢帧与 panic 记录
├── metrics_test.go     # WithMetrics 的起止配对、终止码、一元阶段与 credit 阻塞
├── micro_test.go       # $SRV 应答、计数、错误口径与订阅足迹
├── conformance_test.go # 与 connectinprocess 对跑的行为一致性用例
├── example_test.go     # NewTransport / Mount / WithMetrics 的可编译示例
├── example/            # 可运行示例：.proto + server/client 两个命令（见 example/README.md）
├── transport_bench_test.go # 发布基线：unary、bidi ping-pong、服务端流吞吐
├── cluster_test.go     # 双实例 queue group：unary 分摊、bidi 粘性
├── cluster_pool_test.go # 跨节点池化验收：5000 一元、低订阅上限、订阅足迹
├── cluster_bench_test.go # 集群端点探针与同节点/跨节点基准
├── compression_test.go # 编码协商、控制帧明文与 compressMinBytes 两侧阈值
├── internal/natstest/  # 进程内 NATS 测试辅助与监听泄漏检查
├── internal/testgate/  # 测试结束后的堆 / 文件描述符检查
├── CHANGELOG.md        # 版本变更与已知限制
└── docs/
    ├── design.md             # 总体设计（含双向流）
    ├── protocol.md           # 线协议规范（规范性）
    ├── development-plan.md   # 里程碑与详细开发清单
    └── decisions.md          # 设计决策记录
```

M0–M8 已落地，1.0.0 的发版收尾项见 [docs/development-plan.md](docs/development-plan.md) §19。

## 已知限制与非目标（1.0）

- **at-most-once**：core NATS 不重传，序号缺口报 `DataLoss`；需要可靠投递时用 JetStream 或应用层确认，不做断点续传。
- **单条消息 ≤ `max_payload`**：超出映射为 `ResourceExhausted`，v1 不做分块（chunk）。`end` 超限时先丢 `details`，再去 `metadata` 与 `message`、保留原 `code`；完整错误只留在服务端日志。
- **一元是单消息形态**：handler 不 `Send` 时服务端报 `Unimplemented`；`Send` 第二条会被丢弃并返回 `io.EOF`，客户端看到的是第一条成功响应。connecthttp 在客户端发现多条响应时才报 `Unimplemented`，单消息形态无法回写这个判定。
- 不做传输层自动重试；是否重试由调用方按 `connect.Code` 与 `Spec.IdempotencyLevel` 决定。
- 不实现 NATS micro 的服务注册与端点模型（`micro.AddService`）；只提供默认关闭的 `$SRV` 发现与统计适配器（`WithMicroDiscovery`），不替代 NATS 自身的鉴权、TLS、账号体系。
- 若账号 ACL 使用 `allow_responses`，默认每个请求只允许 1 个响应；服务端流/双向流需放宽 `max`。流式调用的请求 inbox 由服务端分配，客户端还需要显式 `publish: <inboxPrefix>.>`（或收窄到 `*.req` 子树），因为后续帧不再是对 `open` 的响应。一元调用不需要这两项。

### 硬限制（用前必读）

下面几条不是默认值，而是 v1 的结构性边界。违反时库不兜底，失败方式往往不是报错，而是**挂起**或**容量被占满**：

| 硬限制 | 违反后的表现 | 为什么库内解决不了 |
|---|---|---|
| **一元调用必须带 deadline** | 响应丢失时 `Receive` 永久阻塞（`TestUnaryWithoutDeadlineBlocks`）；服务端 handler 也一直占用名额 | 一元没有可往返的帧，无法区分「慢」与「丢」；加看门狗等于把隐藏超时强加给已正确设置 deadline 的调用方 |
| **handler 必须尊重 ctx 并最终返回** | 每个不返回的 handler 永久占用 1 个并发名额 + 1 条路由；累计到 `WithMaxConcurrentCalls`（默认 1024）后该服务拒绝所有新调用 | Go 无法终止 goroutine；强删路由会让后续 `Send` 串到复用同一 ID 的新调用，并让 goroutine 数失去上界（见 [docs/pool-registry-audit.md](docs/pool-registry-audit.md) §4.7） |
| **keepalive 必须双侧对称开启** | 一侧 `WithKeepalive(0, 0)` 且调用静默时，另一侧会在 90 s 后把一条健康流判死；进程/VM 挂起超过 timeout 同理 | 协议没有保活能力位，运行期无法知道对端是否开启，只能靠部署约定 |
| **keepalive 的 `timeout` 不要贴近 `interval`** | 构造时校验 `timeout ≥ 2×interval`（ADR-034）；`WithKeepalive(30s, 31s)` 直接返回错误，默认 30/90 有 3× 余量 | 数字合法不等于余量合理；库无法知道部署侧的调度抖动有多大，只能拒绝明显不够的配置 |
| **procedure 名不得直接来自不可信输入** | `Transport.subjects` 按名字缓存，上限 4096（ADR-033）：超限后不再缓存、退化为每次拼接，已有条目继续命中 | 缓存键由本地调用方提供，库无法区分「业务方法名」与「外部路径」 |
| **`WithMaxConcurrentCalls` 由一元与帧式共用** | 慢的一元调用会挤占流式的名额，反之亦然；两类调用不会各自独立超卖 | 一个信号量覆盖两类调用，拆开会让总 goroutine/内存上界翻倍 |
| **`Shutdown(ctx)` 到期会带着残留条目返回** | 返回值是 ctx 错误，不返回的 handler 仍占名额；到期时把残留的流、一元调用与取消路由数记成一条 error 日志，进程退出前不会自动清理 | 与 handler 契约同源：库不能杀 goroutine，只能观测（ADR-032） |
| **指标回调不得 panic** | 服务端：NATS 回调 goroutine 没有 recover，panic 直接终止进程。客户端：`attach` 之后 `StreamStarted` panic 会先释放路由与名额并补 `StreamEnded`，再把 panic 原样抛给调用方，`Close()` 不会因此阻塞 | 用户 hook 的错误不被库吞掉；服务端选择 fail-fast，客户端选择清理后 re-panic |

90 s 是**帧静默**的上界，不是调用总时长：只要两侧保活开启，业务长时间不发数据也不会被误杀（[docs/pool-registry-audit.md](docs/pool-registry-audit.md) §4.6）。一元没有保活，所以第 1 条没有等价兜底。

### 尺寸与内存预算（1.0 默认值）

两个上限不是同一个旋钮，默认部署里先撞到的是服务端那个：

| 上限 | 默认值 | 由谁决定 | 超出时 |
|---|---|---|---|
| `max_payload` | 1 MiB | NATS 服务端配置 | 发送方在发布前被 nats.go 拒绝，`ResourceExhausted` |
| `WithReadMaxBytes` | 4 MiB | 本库 | 解压后超过即 `ResourceExhausted` |

因此**有效接收上限 = `min(WithReadMaxBytes, conn.MaxPayload())`**。默认组合（4 MiB / 1 MiB）的实际上限是 1 MiB；要收 4 MiB 的消息，必须先调大服务端的 `max_payload`。`NewTransport`/`Mount` 在 `WithReadMaxBytes` 大于 `conn.MaxPayload()` 且设置了 `WithLogger` 时打一条 WARN，但不失败——服务端设置可能正要调整，静默截断比一行日志更意外。

每流未消费字节上界 = `min(WithWindow × 有效接收上限, WithStreamMaxBytes)`；`WithStreamMaxBytes` 默认 0，表示只受窗口约束。默认窗口 16，因此每流约 16 MiB（服务端仍是默认 `max_payload` 时）；把 `max_payload` 提到 4 MiB 后是 64 MiB。服务端总量上界 ≈ `WithMaxConcurrentCalls × 每流上界`，默认 1024 时这个数字很大，是**上界而不是常态**：实际占用由发送与消费速率决定。内存敏感部署应显式收窄 `WithMaxConcurrentCalls` 或设置 `WithStreamMaxBytes`，不要依赖默认值。

## 结果不确定性与重试

core NATS 是 at-most-once，传输层无法判断业务是否已执行。调用方只能按「客户端可观察的结果」推断：

| 阶段 | 客户端可观察 | 业务是否可能已执行 | 建议 |
|---|---|---|---|
| 请求未派发（入参/配置错误、无订阅） | `InvalidArgument`/`Unavailable` | 否 | 可按幂等性重试 |
| 已发布请求但未收到响应（流式为 `open` 未等到 `ready`，一元为请求已发出） | `Unavailable`/超时 | 可能 | 仅幂等操作可重试 |
| 服务端已接收、handler 未执行 | 客户端不可区分 | 否 | 不假设 |
| handler 执行中 | 客户端不可区分 | 部分 | 不假设 |
| **业务已提交、响应丢失** | `Unavailable`/`Canceled`/`DataLoss` | **是** | 用业务幂等键去重 |
| 客户端主动取消/断连 | `Canceled`/`Unavailable` | 可能 | 同上一行 |

规则：

1. 传输层不自动重试，也不提供「可安全重试」标志；没有协议信号能证明业务未执行。
2. 有副作用的调用必须携带业务幂等键（请求 ID / 去重键）。`StreamID` 只用于日志关联，跨重试不稳定。
3. `DataLoss` 表示消息缺失，不能推断「服务端未执行」。
4. 是否重试由调用方或拦截器根据 `connect.Code` 与 `Spec.IdempotencyLevel` 决定。
5. 一元调用必须带 deadline。帧形态的流有保活可以判定服务端消失，单消息形态没有可往返的帧：响应一旦丢失，`Receive` 只会等响应或 ctx，没有 deadline 就永久阻塞（`TestUnaryWithoutDeadlineBlocks`）。这不是缺陷，是 at-most-once 传输的边界，`v1` 不加看门狗——它无法区分「慢」与「丢」，还会把隐藏超时强加给已经设置 deadline 的调用方。

## 本地开发

本仓库与 `connect-go` 默认按模块依赖编译：

```
require (
    connectrpc.com/connect/v2 v2.0.0
    github.com/nats-io/nats.go v1.56.0
)
```

若要与本地 `connect-go` 联调，可临时追加：

```
replace connectrpc.com/connect/v2 => ../connect-go
```

提交前移除 `replace`。

提交前门禁（顺序与 Windows 细节见 [docs/dev-environment.md](docs/dev-environment.md)）：

```
gofmt -l .
go vet ./...
golangci-lint run ./...
go test ./...
```

CI 另外跑 `go test -race -count=1 -timeout=20m ./...`。`-race` 需要 cgo：Windows 本机没有可用的 gcc 时跑不了，用 WSL 执行（命令见 `dev-environment.md` §5），不要在提交信息里把「本机 `go test` 通过」当作 `-race` 证据。

## 文档

| 文档 | 内容 |
|---|---|
| [docs/design.md](docs/design.md) | 总体架构、客户端/服务端、双向流、流控、错误、安全 |
| [docs/protocol.md](docs/protocol.md) | 唯一的 v1 线协议：单消息一元、流式帧、header、状态载荷、序号与 credit |
| [docs/development-plan.md](docs/development-plan.md) | M0–M8 里程碑、任务 ID、验收标准、测试矩阵、CI 门禁 |
| [docs/decisions.md](docs/decisions.md) | 关键取舍与备选方案 |
| [docs/v0.2-gap-analysis.md](docs/v0.2-gap-analysis.md) | v0.2 差异分析、协议状态表与 P0 实施计划 |
| [docs/v1.0-release-checklist.md](docs/v1.0-release-checklist.md) | 发布门禁清单（当前处于预览期，未打 tag） |
| [docs/micro-adapter.md](docs/micro-adapter.md) | `$SRV` 发现适配器（1.0.0，opt-in，默认关闭）的设计与取舍 |
| [docs/observability.md](docs/observability.md) | 用 `otelconnect` 接入 OpenTelemetry：接线、默认行为、NATS 专有属性与开销 |
| [docs/stream-lifecycle.md](docs/stream-lifecycle.md) | 四种流型的终止原因、对端通知、清理与注册表不变量，以及已声明缺口 |
| [docs/production-deployment.md](docs/production-deployment.md) | 生产部署清单：账号与 ACL、前缀与队列组、inbox、尺寸与订阅预算、重连、滚动升级、日志与验收 |
| [docs/dev-environment.md](docs/dev-environment.md) | 本机工具链、提交前门禁、Windows 坑与 WSL `-race` 路径 |
| [CHANGELOG.md](CHANGELOG.md) | 版本变更与 `v0.9.0` 预览说明 |

## 许可证

Apache License 2.0，见 [LICENSE](LICENSE)。
