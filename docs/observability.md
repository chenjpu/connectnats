# 可观测性（OpenTelemetry）

> 状态：1.0.0 能力（2026-12-10 随 1.0.0 发布）。库本身不依赖 OpenTelemetry；接线在应用侧，规范实现是 [`connectrpc.com/otelconnect`](https://github.com/connectrpc/otelconnect) v0.12.0。
> 关联：[`example/otel`](../example/otel)、[`decisions.md`](decisions.md)「收包 header 零拷贝」（同轮分配优化）、[`v1.0-release-checklist.md`](v1.0-release-checklist.md)。

## 1. 目标与非目标

目标：

- 一条 RPC 在调用方与服务端各产生一个 span，且默认就能连成一条 trace。
- 用 OTel 标准的 RPC 语义约定（semconv 1.43）命名 span 与指标，不发明第二套模型。
- 把 NATS 特有的事实（method subject、queue group、stream id）作为附加属性补上，而不是伪装成 HTTP 语义。

非目标：

- 库内不引入 OTel 依赖，也不提供 `WithTracing` 这类选项：拦截器是 connect 的一等公民，接在 `connect.NewClient` / `connect.NewServer` 上即可。
- 不产生 broker 侧 span。NATS 服务端不参与 tracing，链路止于 RPC 边界。
- 不替代库自己的 `Metrics`（重连、丢弃、在飞调用）。两套计数器的关系见 §8。
- 不做采样决策，交给 SDK 的 `WithSampler`。

## 2. 接入

服务端：

```go
interceptor, err := otelconnect.NewServerInterceptor(
	otelconnect.WithTracerProvider(tp),
	otelconnect.WithPropagator(propagation.TraceContext{}),
	// 关键：不传它，服务端 span 会另起一条 trace（见 §4.1）。
	otelconnect.WithTrustRemote(),
)
if err != nil {
	return err
}
server := connect.NewServer(interceptor)
pingv1connect.RegisterPingServiceHandler(server, svc)
service, err := connectnats.Mount(conn, server)
```

客户端：

```go
interceptor, err := otelconnect.NewClientInterceptor(
	otelconnect.WithTracerProvider(tp),
	otelconnect.WithPropagator(propagation.TraceContext{}),
)
if err != nil {
	return err
}
client := pingv1connect.NewPingServiceClient(
	connect.NewClient(transport, interceptor),
)
```

两端的传递走 `CallInfo.RequestHeader()`：客户端拦截器写入 `traceparent`，我们把它编码成 `Connect-Req-Traceparent` 头送上 subject；服务端解码回 `CallInfo.RequestHeader()`，拦截器再从中提取。`baggage` 同理。

## 3. 会看到什么

| 项 | 取值 |
|---|---|
| span 名 | procedure 去掉前导 `/`，如 `connectnats.example.ping.v1.PingService/Ping` |
| span kind | 客户端 `client`，服务端 `server` |
| `rpc.system.name` | `nats`（库的 `ProtocolName`，不是 semconv 枚举值，见 §4.3） |
| `rpc.method` | 完整 procedure |
| `rpc.response.status_code` | 成功为 `OK`，失败为 connect 错误码的大写形式，如 `DEADLINE_EXCEEDED` |
| 指标 | `rpc.client.call.duration`、`rpc.server.call.duration`，单位秒，直方图 |

指标桶用 semconv 建议值（5ms 起，最大 10s），可用 `otelconnect.WithDurationHistogramOptions(...)` 覆盖。四种 RPC 形状都走同一条路径，流式的 span 在流结束时收尾，不是每条消息一个 span。

## 4. 三个必须知道的默认行为

### 4.1 默认是 link，不是父子

otelconnect v2 默认**不信任**远端 span：服务端 span 会 `WithNewRoot()` 另起一条 trace，并通过 `trace.Link` 连回调用方。结果是同一个 RPC 在追踪界面上是两条 trace，只是彼此有 link。这不是 NATS 特有的，HTTP 传输同样如此。

两种选择：

- 信任调用方（内网、同一套追踪体系）：服务端加 `otelconnect.WithTrustRemote()`，一条 trace 贯穿。
- 不信任（跨信任域、担心 trace 注入）：保留默认，用 link 表达"谁触发了我"。**不要**只在客户端注入而不说明，否则运维会以为链路断了。

`example/otel` 的两个测试分别钉住了这两种行为。

### 4.2 客户端流的 client span 等 ctx 取消才结束

otelconnect 只在三种情况下结束 client span：`Receive` 返回错误、`Close()`、ctx 结束。而生成的 `CloseAndReceive()` 只做一次成功的 `Receive`，既不 `Close` 也不读到 `io.EOF`，所以**客户端流**（本例的 `Sum`）的 client span 会一直开着，直到调用方 cancel。

这是上游行为：用 connect 的 HTTP 传输跑同一段代码，结果完全一样。当前规避方式：

- 给每个客户端流调用一个可取消的 ctx，调用结束后 `cancel()`（span 时长会包含到 cancel 为止的时间）；
- 或者不依赖客户端流的 client span，只看 server span。

双向流只要读到 `io.EOF`（或显式 `Close`）就会正常收尾；服务端流读到 `io.EOF` 同理。这一点与库的资源释放规则一致：读到 EOF 才释放流。

### 4.3 `rpc.system.name` 是 `nats`，且没有 peer address

`CallInfo.Protocol` 是库的 `ProtocolName`，otelconnect 原样透传，所以属性值是 `nats`，不在 semconv 的固定枚举里。希望落到已知集合时，服务端与客户端都加：

```go
otelconnect.WithRPCSystem(otelconnect.ConnectRPCSystem), // rpc.system.name = connectrpc
```

同理，我们不填 `CallInfo.PeerAddr`：NATS 的对端是 broker 而不是 RPC 调用者，填 broker 地址会被读成"服务地址"，属于误导。需要定位时用 §5 的 NATS 属性。

## 5. NATS 专有属性

`CallInfo.TransportInfo` 里是库自己的类型，服务端是 `*connectnats.ServerInfo`，客户端是 `*connectnats.ClientInfo`。拦截器顺序是**先列出的在外层**，所以补属性的拦截器要排在 otelconnect 之后，此时 span 已经存在：

```go
func natsSpanAttributes(next connect.ServerFunc) connect.ServerFunc {
	return func(ctx context.Context, spec connect.Spec, stream connect.ServerStream) error {
		if info, ok := connect.CallInfoForServerContext(ctx); ok {
			if transport, ok := info.TransportInfo.(*connectnats.ServerInfo); ok {
				trace.SpanFromContext(ctx).SetAttributes(
					attribute.String("nats.subject", transport.Subject),
					attribute.String("nats.stream_id", transport.StreamID),
					attribute.String("nats.queue_group", transport.QueueGroup),
				)
			}
		}
		return next(ctx, spec, stream)
	}
}

server := connect.NewServer(otelInterceptor, natsSpanAttributes)
```

可用的字段：

| 侧 | 字段 | 说明 |
|---|---|---|
| 服务端 `ServerInfo` | `Subject` | 方法 subject，如 `connect.rpc.acme.ping.v1.PingService.Ping` |
| | `QueueGroup` | 实际接收本次调用的 queue group |
| | `StreamID` | 本次调用的流标识（一元调用由响应 inbox 推导） |
| | `RequestSubject` / `ResponseSubject` | 请求与响应的 inbox；一元调用没有 `RequestSubject` |
| 客户端 `ClientInfo` | `ServerURL` | 打开流时连接的 NATS 地址，密码已脱敏；重连后可能已过时 |
| | `RequestSubject` / `ResponseSubject` | 同上 |

注意 `StreamID` 是"本次调用的标识"，不是安全凭据；不要在 span 属性里放 token、密码、消息体。

客户端的字段并非都在打开时填好：一元调用一次性填完，流式调用的 `RequestSubject` 要等 `ready` 到达后才由读循环 goroutine 写入（同时改写同一 `CallInfo` 的 `Codec` 与 `ResponseEncoding`）。打开过程中读到的是空值，此时并发读取会与该写入构成数据竞争；等调用建立后或结束再读。

## 6. 开销

单机 loopback，服务端与客户端同进程、broker 与本机同机，每次一元调用 400 次取 8 轮最小值：

| 配置 | 单次 |
|---|---|
| 不装拦截器 | 93.4 µs |
| 装拦截器，全局 no-op provider | 95.0 µs（+1.6） |
| 装拦截器，SDK provider（span + 指标，导出到空 exporter） | 97.3 µs（+3.9） |

口径同其他基准：这是本机 loopback 的增量，**不是跨机器延迟承诺**；绝对耗时由 broker 往返主导，配置越轻差别越小。OTel 的成本是每次调用固定的几微秒（span 创建、属性组装、指标记录），与消息大小基本无关。

## 7. 验证方式

```bash
cd example
go run ./otel        # 需要 NATS_URL，默认 nats://127.0.0.1:4222
go test ./otel/...   # 进程内 NATS，不需要外部进程
```

`example/otel` 的两个测试分别验证「信任远端后 trace 连成一条」「默认 link 不连成一条」，并断言 `nats.subject` 与两个 RPC 指标真的被记录。改动接线方式时先跑它们。

## 8. 与库自带 `Metrics` 的分工

| 想知道 | 看哪里 |
|---|---|
| 一次 RPC 的耗时、错误码、调用链 | OTel span / `rpc.*.call.duration` |
| 在飞流数量、重连次数、丢弃、取消来源 | `Service.Metrics()` / `Transport.Metrics()`（库自带的计数器） |
| 测试里「开了流没关」 | `connectnats.NewStreamTracker` 的 `AssertNoLeaks` / `WaitNoLeaks` |
| broker 的吞吐、慢消费者、route 状态 | NATS 自身的 `/varz`、`/connz`、`nats server report` |

测试期断言不必自己拼：`metrics, tracker := connectnats.NewStreamTracker(connectnats.Metrics{})`，把 `metrics` 同时传给 `NewTransport` 与 `Mount`，调用结束后 `tracker.WaitNoLeaks(t, 2*time.Second)`。之所以要轮询，是因为 `StreamEnded` 可能由清理 goroutine 触发，`Close` 返回与回调之间没有顺序保证；`AssertNoLeaks` 只适合确定已经同步结束的场合。它不 import `testing`、只依赖 `sync/atomic`，不进生产路径（ADR-050）。

客户端响应池的 `sub.Dropped` 与服务端请求池使用同一计数规则：计数增长时把在飞调用以 `DataLoss` 结束，池本身不关闭（`TestTransportRunPoolAbortsCallsOnNewDropOnce`、`TestTransportPoolDropKeepsAcceptingCalls`）。客户端该规则覆盖共享同一 `Transport` 的全部在飞帧流与一元调用，且不影响其他 `Transport`/连接（`TestTransportPoolDropEndsEveryInflightCall`、`TestTransportPoolDropIsIsolatedToTransport`）；服务端请求池只承载帧流，`abortStreams` 只结束该 `Service` 的在飞帧流，不触及不经请求池的一元调用，也不影响独立 `Service`/连接（`TestServicePoolDropEndsEveryInflightFrameStream`、`TestServicePoolDropIsIsolatedToService`）；服务端 `runPool` 读取 `Dropped` 后调用 `abortStreams` 的接线由 `TestServiceRunPoolAbortsCallsOnNewDrop` 用 fake 计数驱动覆盖。因此「我的调用被本地丢弃」表现为调用的终止错误 `DataLoss`，会出现在 `StreamEnded` 与调用方，不再只能从 `DeadlineExceeded` 反推。两个限制仍然成立：两端都只在池里还有消息到达时才读取计数——安静的池不轮询，丢弃后再无消息的调用会等到自己的 deadline；`Dropped()` 是 nats.go 的连接级累计值，无法归因到具体流。
