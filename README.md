# connectnats

`connectnats` 是 [connect-go v2](https://connectrpc.com) 的 NATS 传输实现。它把每个 RPC 映射成一条由两个 NATS subject 组成的会话，使 connect 的生成代码、拦截器和 handler 可以直接跑在 NATS 之上，而不需要 `net/http`。

> **状态：v0.2 待发布（协议 v2，与 v0.1 不互通）**
>
> 已完成 M0–M8 与 v0.2 收敛：wire 层（帧、header/元数据、subject、end-stream、压缩协商、序号/窗口/credit）、服务端与客户端传输、一元/服务端流/客户端流/双向流、流控与保活、运维与安全（`Shutdown`、`Close`、并发上限、size 与 header 预算、subject 防注入、`ServerInfo`/`ClientInfo`、日志与指标）、客户端响应池与服务端请求池（订阅足迹与并发无关）、与 `connectinprocess` 的契约测试，以及发布基准。发布门禁见 [`docs/v0.2-release-checklist.md`](docs/v0.2-release-checklist.md)。
>
> **2026-12-02 裁决**：CI/nightly 与发版动作搁置（仓库无 remote，`-race` 本地不可用）。当前门禁以本地 `gofmt`/`go vet`/`go test`/`golangci-lint` 为准；`v0.2.0` 尚未打 tag。route/leaf 拓扑与网络分区未验证。

## 为什么

connect-go v2 已经把 handler 与传输分离：

- 客户端通过 `connect.Transport.NewClientStream` 获取 `connect.ClientStream`；
- 服务端由传输层枚举 `connect.Server.Specs()` 安装路由，并在收到调用时执行 `connect.Server.Call`。

这意味着第三方可以新增传输而不改生成代码。NATS 是云原生场景里常见的事件/消息总线，具备 subject 路由、queue group 负载均衡、请求/响应和集群能力，很适合用来承载 RPC。本项目要解决的是 NATS 与 connect 流语义之间的差距：没有请求方向结束信号、没有端到端流控、at-most-once、单条消息上限 1MB。

设计准则只有一条：**以 connect 自身的语义为基准**。协议里凡 connect 已经定义的（流生命周期、三组 header、错误模型、codec 与压缩协商、end-stream message），一律复用其语义与词汇；connect 没有的（`ready`、credit 窗口、序号、`cancel`、`ping`），才补充，并逐条说明「NATS 缺什么」。

## 设计要点

- **每个 RPC 两个 subject**：`reqInbox`（C→S）与 `respInbox`（S→C），每个方向只有一个发布者，天然有序且流粘性稳定。两侧都池化订阅：客户端一条 `*.<stream>.resp`，服务端一条 `*.<route>.req`，订阅足迹与并发无关。
- **open 走 procedure subject**：`<prefix>.<service>.<method>`，queue group 只在“选择实例”时生效。
- **自建帧协议**：`open / ready / headers / msg / close-send / end / cancel / credit / ping`。
- **显式 `ready` 握手**：服务端注册好请求路由，并在 `ready` 中返回自己分配的 `reqInbox`，客户端才向该 subject 发后续数据，消除 NATS 的“无订阅即丢弃”竞态；`open` 是 `ready` 之前唯一允许发布的帧。
- **终止即 connect 的 end-stream message**：`end` 的 payload 是 `{"error": …, "metadata": …}`，状态码与 trailer 一次到达，不再有 `Connect-Code` / `Connect-Trailer-*`。
- **双向 credit 窗口**：端到端背压；窗口被违反时由 NATS 的慢消费者检测兜底并暴露为 `DataLoss`。
- **一元、服务端流、客户端流、双向流**共用同一套机制；bidi 自 v0.1 起提供，标记 experimental。
- **诚实的语义**：core NATS 是 at-most-once，序号缺口会映射为 `DataLoss`，不做静默重试。

完整设计见 [docs/design.md](docs/design.md)，线协议规范见 [docs/protocol.md](docs/protocol.md)。

## API

```go
import (
    "connectrpc.com/connect/v2"
    "connectrpc.com/connectnats"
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
```

[`example_test.go`](example_test.go) 中的 `ExampleNewTransport`、`ExampleMount` 与 `ExampleWithMetrics` 展示客户端、服务端与指标接线，`go test` 会编译它们（示例假定 `nats.DefaultURL` 上有可用的 NATS）。

需要一个可直接运行、覆盖四种 RPC 形状的端到端示例（含 `.proto`、生成代码与 `server`/`client` 两个命令）时，见 [`example/`](example/README.md)。

## 仓库结构

```
connectnats-go/
├── connectnats.go      # Option、默认值与校验
├── transport.go        # connect.Transport 实现
├── client_stream.go    # 客户端流：open、reader、Send/Receive/Close
├── message.go          # 收发消息的编解码与压缩（客户端/服务端共用）
├── server.go           # Mount、Service、Shutdown
├── server_dispatch.go  # open 校验、并发信号量、按服务路由
├── server_stream.go    # 服务端流：ready、Receive/Send、finalize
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
├── metrics.go          # WithMetrics：成对起止、终止码与 credit 阻塞回调
├── errors.go           # 错误映射与 scrub
├── observability.go    # CallInfo 辅助：ServerInfo / ClientInfo
├── doc.go
├── stream_test.go      # 服务端流 / 客户端流的集成测试
├── bidi_test.go        # 双向流集成测试（experimental）
├── flow_test.go        # 窗口/credit、超窗、慢消费者、丢帧检测
├── stall_test.go       # WithSendStallTimeout 的客户端/服务端停滞
├── keepalive_test.go   # 共享保活循环与 activityClock 的单元测试
├── keepalive_integration_test.go # 双侧保活超时
├── deadline_test.go    # deadline 发 end 与 Close/取消传播
├── reconnect_test.go   # NATS 重启后流以 Unavailable 终止
├── fault_test.go       # ready 前服务端消失、业务提交后实例失联
├── soak_test.go        # 夜间长稳（CONNECTNATS_SOAK_DURATION 开启）
├── shutdown_test.go    # Shutdown 排空：等在途 handler、并发调用、滚动重启重试
├── size_test.go        # WithReadMaxBytes/WithSendMaxBytes、header 预算与 max_payload 预检
├── security_test.go    # subject 注入防护：通配符 / 系统 subject / 错误前缀不建订阅
├── observability_test.go # ServerInfo/ClientInfo 字段、脱敏与查找语义
├── log_test.go         # WithLogger 的协议异常、丢帧与 panic 记录
├── metrics_test.go     # WithMetrics 的起止配对、终止码与 credit 阻塞
├── conformance_test.go # 与 connectinprocess 对跑的行为一致性用例
├── example_test.go     # NewTransport / Mount / WithMetrics 的可编译示例
├── example/            # 可运行示例：.proto + server/client 两个命令（见 example/README.md）
├── transport_bench_test.go # 发布基线：unary、bidi ping-pong、服务端流吞吐
├── cluster_test.go     # 双实例 queue group：unary 分摊、bidi 粘性
├── compression_test.go # 编码协商、控制帧明文与 compressMinBytes 两侧阈值
├── internal/natstest/  # 进程内 NATS 测试辅助
├── CHANGELOG.md        # 版本变更与 v0.1.0 已知限制
└── docs/
    ├── design.md             # 总体设计（含双向流）
    ├── protocol.md           # 线协议规范（规范性）
    ├── development-plan.md   # 里程碑与详细开发清单
    └── decisions.md          # 设计决策记录
```

M0–M8 已落地。剩余或后续工作见 [docs/development-plan.md](docs/development-plan.md)。

## 已知限制与非目标（v1）

- **at-most-once**：core NATS 不重传，序号缺口报 `DataLoss`；需要可靠投递时用 JetStream 或应用层确认，不做断点续传。
- **单条消息 ≤ `max_payload`**：超出映射为 `ResourceExhausted`，v1 不做分块（chunk）。
- **bidi 为 experimental**：可端到端使用，但语义可能在 v1.0.0 前调整。
- 不做传输层自动重试；是否重试由调用方按 `connect.Code` 与 `Spec.IdempotencyLevel` 决定。
- 不实现 NATS micro 服务发现协议；不替代 NATS 自身的鉴权、TLS、账号体系。
- 若账号 ACL 使用 `allow_responses`，默认每个请求只允许 1 个响应；服务端流/双向流需放宽 `max`。v2 的请求 inbox 由服务端分配，客户端还需要显式 `publish: <inboxPrefix>.>`（或收窄到 `*.req` 子树），因为后续帧不再是对 `open` 的响应。

## 结果不确定性与重试

core NATS 是 at-most-once，传输层无法判断业务是否已执行。调用方只能按「客户端可观察的结果」推断：

| 阶段 | 客户端可观察 | 业务是否可能已执行 | 建议 |
|---|---|---|---|
| 请求未派发（入参/配置错误、无订阅） | `InvalidArgument`/`Unavailable` | 否 | 可按幂等性重试 |
| 已发布 `open` 但未收到 `ready` | `Unavailable`/超时 | 可能 | 仅幂等操作可重试 |
| 服务端已接收、handler 未执行 | 客户端不可区分 | 否 | 不假设 |
| handler 执行中 | 客户端不可区分 | 部分 | 不假设 |
| **业务已提交、响应丢失** | `Unavailable`/`Canceled`/`DataLoss` | **是** | 用业务幂等键去重 |
| 客户端主动取消/断连 | `Canceled`/`Unavailable` | 可能 | 同上一行 |

规则：

1. 传输层不自动重试，也不提供「可安全重试」标志；没有协议信号能证明业务未执行。
2. 有副作用的调用必须携带业务幂等键（请求 ID / 去重键）。`StreamID` 只用于日志关联，跨重试不稳定。
3. `DataLoss` 表示消息缺失，不能推断「服务端未执行」。
4. 是否重试由调用方或拦截器根据 `connect.Code` 与 `Spec.IdempotencyLevel` 决定。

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

提交前移除 `replace`（M8-T6）。

## 文档

| 文档 | 内容 |
|---|---|
| [docs/design.md](docs/design.md) | 总体架构、客户端/服务端、双向流、流控、错误、安全 |
| [docs/protocol.md](docs/protocol.md) | subject、帧、header、状态载荷、序号与 credit 的规范 |
| [docs/development-plan.md](docs/development-plan.md) | M0–M8 里程碑、任务 ID、验收标准、测试矩阵、CI 门禁 |
| [docs/decisions.md](docs/decisions.md) | 关键取舍与备选方案 |
| [docs/v0.2-gap-analysis.md](docs/v0.2-gap-analysis.md) | v0.2 差异分析、协议状态表与 P0 实施计划 |
| [CHANGELOG.md](CHANGELOG.md) | 版本变更与 v0.1.0 已知限制 |

## 许可证

Apache License 2.0，见 [LICENSE](LICENSE)。
