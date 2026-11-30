# connectnats

`connectnats` 是 [connect-go v2](https://connectrpc.com) 的 NATS 传输实现。它把每个 RPC 映射成一条由两个 NATS subject 组成的会话，使 connect 的生成代码、拦截器和 handler 可以直接跑在 NATS 之上，而不需要 `net/http`。

> **状态：实现中（协议 Draft v0.2）**
>
> 已完成 M0（工程基线）、M1（wire 层：帧编解码、header 与元数据映射、subject 映射、end-stream message、压缩协商、序号/窗口/credit 的纯逻辑，含 fuzz 与基准）、M2（服务端骨架：`Mount`、按服务的 queue group 订阅、`open` 校验与派发、一元流的 `ServerStream`、并发信号量、panic 隔离、优雅退出）、M3（客户端传输层：`Transport`/`NewClientStream`、后台 reader、`ready` 握手与出站排队、503 状态消息、`opening` 取消宽限期，一元 RPC 端到端可用）、M4（服务端流与客户端流：多消息收发、`close-send`、两侧基数校验、提前错误、trailer 经 `end.metadata` 往返、N=1/1000 集成测试）、M5（双向流，experimental：并发 `Send`/`Receive`、10k 交错 echo、`CloseSend` 后继续接收、服务端先发/客户端先发、0/0 流、终止顺序与 `finalize` 单次）与 M6（流控与故障语义：窗口/credit 双侧限流、超窗与慢消费者判 `DataLoss`、每 Transport/Service 至多一个 goroutine 的共享 keepalive 循环、双侧超时判定、deadline 发 `end`、`Close` 取消传播、NATS 重启后以 `Unavailable` 终止）。M7 起见 [docs/development-plan.md](docs/development-plan.md)。

## 为什么

connect-go v2 已经把 handler 与传输分离：

- 客户端通过 `connect.Transport.NewClientStream` 获取 `connect.ClientStream`；
- 服务端由传输层枚举 `connect.Server.Specs()` 安装路由，并在收到调用时执行 `connect.Server.Call`。

这意味着第三方可以新增传输而不改生成代码。NATS 是云原生场景里常见的事件/消息总线，具备 subject 路由、queue group 负载均衡、请求/响应和集群能力，很适合用来承载 RPC。本项目要解决的是 NATS 与 connect 流语义之间的差距：没有请求方向结束信号、没有端到端流控、at-most-once、单条消息上限 1MB。

设计准则只有一条：**以 connect 自身的语义为基准**。协议里凡 connect 已经定义的（流生命周期、三组 header、错误模型、codec 与压缩协商、end-stream message），一律复用其语义与词汇；connect 没有的（`ready`、credit 窗口、序号、`cancel`、`ping`），才补充，并逐条说明「NATS 缺什么」。

## 设计要点

- **每个 RPC 两个 subject**：`reqInbox`（C→S）与 `respInbox`（S→C），每个方向只有一个发布者，天然有序且流粘性稳定。
- **open 走 procedure subject**：`<prefix>.<service>.<method>`，queue group 只在“选择实例”时生效。
- **自建帧协议**：`open / ready / headers / msg / close-send / end / cancel / credit / ping`。
- **显式 `ready` 握手**：服务端订阅好 `reqInbox` 后客户端才发后续数据，消除 NATS 的“无订阅即丢弃”竞态；`open` 是 `ready` 之前唯一允许发布的帧。
- **终止即 connect 的 end-stream message**：`end` 的 payload 是 `{"error": …, "metadata": …}`，状态码与 trailer 一次到达，不再有 `Connect-Code` / `Connect-Trailer-*`。
- **双向 credit 窗口**：端到端背压；窗口被违反时由 NATS 的慢消费者检测兜底并暴露为 `DataLoss`。
- **一元、服务端流、客户端流、双向流**共用同一套机制；bidi 在 v1 中提供，标记 experimental。
- **诚实的语义**：core NATS 是 at-most-once，序号缺口会映射为 `DataLoss`，不做静默重试。

完整设计见 [docs/design.md](docs/design.md)，线协议规范见 [docs/protocol.md](docs/protocol.md)。

## 目标 API（草案）

```go
import (
    "connectrpc.com/connect/v2"
    "connectrpc.com/connectnats"
    "github.com/nats-io/nats.go"
)

// 客户端
conn, err := nats.Connect(nats.DefaultURL)
transport, err := connectnats.NewTransport(conn)
client := pingv1connect.NewPingServiceClient(connect.NewClient(transport))

// 服务端
server := connect.NewServer()
pingv1connect.RegisterPingServiceHandler(server, pingServer{})
service, err := connectnats.Mount(conn, server, connectnats.WithQueueGroup("ping"))
defer service.Shutdown(ctx)
```

可用选项（草案）：

```go
WithSubjectPrefix("connect.rpc")
WithInboxPrefix("_INBOX")
WithQueueGroup("connect")
WithCodecs(...)
WithCompressors(...)
WithSendCodec("proto")
WithSendCompression("identity")
WithCompressMinBytes(1024)
WithReadMaxBytes(0)
WithSendMaxBytes(0)
WithHeaderMaxBytes(64 << 10) // 0 = 关闭
WithWindow(16)
WithReadBuffer(1024)     // 仅当 WithWindow(0) 时生效
WithKeepalive(30*time.Second, 90*time.Second)
WithMaxConcurrentCalls(1024)
WithSendStallTimeout(0) // 0 = 关闭
WithLogger(nil)         // nil = 不输出日志
WithMetrics(Metrics{})  // 零值 = 不回调
```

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
├── shutdown_test.go    # Shutdown 排空：等在途 handler、并发调用、滚动重启重试
├── size_test.go        # WithReadMaxBytes/WithSendMaxBytes、header 预算与 max_payload 预检
├── security_test.go    # subject 注入防护：通配符 / 系统 subject / 错误前缀不建订阅
├── observability_test.go # ServerInfo/ClientInfo 字段、脱敏与查找语义
├── log_test.go         # WithLogger 的协议异常、丢帧与 panic 记录
├── metrics_test.go     # WithMetrics 的起止配对、终止码与 credit 阻塞
├── conformance_test.go # 与 connectinprocess 对跑的行为一致性用例
├── transport_bench_test.go # 发布基线：unary、bidi ping-pong、服务端流吞吐
├── cluster_test.go     # 双实例 queue group：unary 分摊、bidi 粘性
├── compression_test.go # 编码协商、控制帧明文与 compressMinBytes 两侧阈值
├── internal/natstest/  # 进程内 NATS 测试辅助
└── docs/
    ├── design.md             # 总体设计（含双向流）
    ├── protocol.md           # 线协议规范（规范性）
    ├── development-plan.md   # 里程碑与详细开发清单
    └── decisions.md          # 设计决策记录
```

M6 已落地：`keepalive.go` 的共享保活循环、窗口/credit 双侧限流与故障语义。后续里程碑见 [docs/development-plan.md](docs/development-plan.md)（M7 运维与安全、M8 契约测试与发布）。

## 非目标（v1）

- at-least-once、断点续传（JetStream 作为扩展）。
- 超过 NATS `max_payload` 的单条消息（chunk 作为扩展）。
- NATS micro 服务发现协议（可作为后续可选能力）。
- 替代 NATS 自身的鉴权、TLS、账号体系。

## 本地开发

本仓库与 `connect-go` 是同级目录，设计阶段结束后在 `go.mod` 中加入：

```
require (
    connectrpc.com/connect/v2 v2.x.y
    github.com/nats-io/nats.go v1.56.0
)

replace connectrpc.com/connect/v2 => ../connect-go
```

发布前移除 `replace`。

## 文档

| 文档 | 内容 |
|---|---|
| [docs/design.md](docs/design.md) | 总体架构、客户端/服务端、双向流、流控、错误、安全 |
| [docs/protocol.md](docs/protocol.md) | subject、帧、header、状态载荷、序号与 credit 的规范 |
| [docs/development-plan.md](docs/development-plan.md) | M0–M8 里程碑、任务 ID、验收标准、测试矩阵、CI 门禁 |
| [docs/decisions.md](docs/decisions.md) | 关键取舍与备选方案 |

## 许可证

Apache License 2.0，见 [LICENSE](LICENSE)。
