# 端到端示例

这个目录是可运行的 `connectnats-go` 示例，结构参考 connect-go 的
[`internal/example`](https://github.com/connectrpc/connect-go/tree/main/internal/example)：
一个 `server/` 命令、一个 `client/` 命令，以及共享的服务定义。

`example/` 是**独立模块**（自带 `go.mod`，用 `replace github.com/chenjpu/connectnats => ../` 指回仓库根）。这样库的 `go.mod` 不必携带只有示例才用的 OpenTelemetry 与 `otelconnect`；代价是下面的命令都要先进入这个目录：

```bash
cd example
```

`PingService` 覆盖四种 RPC 形状：

| RPC | 形状 | 演示点 |
|---|---|---|
| `Ping` | 一元 | `connect.NewClient(transport)` 与生成代码直接接线 |
| `Sum` | 客户端流 | `Receive` 以 `io.EOF` 表示请求方向结束 |
| `CountUp` | 服务端流 | 服务端边发边返回，客户端读到 `io.EOF` |
| `CumSum` | 双向流 | 两个方向同时进行；`CloseSend` 只结束请求方向 |

```text
example/
├── generate.go                       # go:generate：protoc + 两个插件
├── ping/v1/ping.proto                # 服务定义
├── ping/v1/ping.pb.go                # protoc-gen-go 生成（已提交）
├── ping/v1/pingv1connect/            # protoc-gen-connect-go 生成（已提交）
├── server/main.go                    # Mount + 四种 handler + 优雅退出
├── server/main_test.go               # 进程内 NATS，四种 RPC 全跑真实线协议
├── client/main.go                    # NewTransport + 四种调用
├── loadgen/main.go                   # 并发压测：连接数可配、四方法轮转、分位数
├── otel/main.go                      # otelconnect 接线，打印 span
└── otel/main_test.go                 # 钉住「信任远端连成一条 trace」与「默认 link」
```

## 前置条件

一个可用的 NATS 服务器（core NATS 即可，不需要 JetStream）：

```bash
nats-server
# 或
docker run --rm -p 4222:4222 nats:2
```

默认连接 `nats://127.0.0.1:4222`；改用 `NATS_URL` 指向其他地址：

```bash
NATS_URL=nats://10.0.0.5:4222 go run ./client
```

## 运行

两个终端，先起服务端：

```bash
go run ./server
```

```text
2026/12/02 10:00:00 serving connectnats.example.ping.v1.PingService on nats://127.0.0.1:4222 with 4 NATS subscriptions
```

服务端已开启 `WithMicroDiscovery`，因此同一个进程会出现在 NATS micro 的发现列表里：

```bash
nats micro ls --server nats://127.0.0.1:4222
```

```text
╭──────────────────────────────────────────┬─────────┬────────────────────────┬─────────────╮
│ Name                                     │ Version │ ID                     │ Description │
├──────────────────────────────────────────┼─────────┼────────────────────────┼─────────────┤
│ connectnats-example-ping-v1-PingService  │ 1.0.0   │ ...                    │             │
╰──────────────────────────────────────────┴─────────┴────────────────────────┴─────────────╯
```

名字由 procedure 的 service token 按点换横线得到，不需要额外配置；想缩短时用 `MicroConfig.Services[token].Name` 覆写。`nats micro info <name>` 里的 endpoint subject 与数据面完全一致。监控页看不到时按 [`docs/micro-adapter.md`](../docs/micro-adapter.md) §11 排查（最常见的是 ACL 没放通应答发布或账号不同）。

再跑客户端：

```bash
go run ./client
```

```text
calling /connectnats.example.ping.v1.PingService/Ping
Ping: number=42 text="hello"
calling /connectnats.example.ping.v1.PingService/CountUp
CountUp: 1
CountUp: 2
CountUp: 3
calling /connectnats.example.ping.v1.PingService/Sum
Sum: 6
calling /connectnats.example.ping.v1.PingService/CumSum
CumSum: sent 1, running total 1
CumSum: sent 2, running total 3
CumSum: sent 3, running total 6
```

服务端收到 `Ctrl+C`（或 `SIGTERM`）后调用 `Service.Shutdown`：停止接收新调用、把在飞调用以 `Unavailable` 结束、移除订阅，但不关闭 `*nats.Conn`。客户端退出时 `Transport.Close` 结束在飞调用并释放响应订阅，同样不动连接本身。

服务端用 `nats.MaxReconnects(-1)` 无限重连，并把异步错误写进日志。nats.go 的默认预算（60 次、每次间隔 2 秒）会在约两分钟的中断后把连接永久关闭：服务订阅、取消子树与请求 inbox 池随之消失，而进程仍在等信号、看起来还活着。真正不可重试的关闭会触发 `ClosedHandler`，示例以非零码退出，而不是静默地不再服务。`client/` 的四个调用共用一条 30 秒 deadline，一元的响应丢失不会让 `Receive` 永久阻塞。

订阅足迹与并发无关：服务端固定为「每个服务一条 queue-group 订阅 + 一条取消子树的普通订阅 + 一条请求 inbox 池」，这里就是 3；开启 micro 发现再多一条 `$SRV.>`，共 4。客户端固定为一条响应 inbox 池。可以用 `Service.SubscriptionCount()` 在运行时核对。

## 压测

`loadgen/` 对着已在运行的服务端做并发压测：按 `Ping → Sum → CountUp → CumSum` 轮转，分档并发、每档先预热，报告每方法的 rps、p50/p99/p99.9、max 与错误数。它不启动也不部署任何东西。

```bash
go run ./loadgen -url nats://127.0.0.1:4222 -duration 3m
# 需要账号时按 -creds > -user/-pass > -token 取一个；也可以用 NATS_URL/NATS_USER/NATS_PASS
```

- `-concurrency 10,50,100`：每档的并发调用数；`-duration` 平均分给各档，预热另算。
- `-conns N`：这些并发共享的连接数。省略或 `0` 表示每个 worker 一条连接、各自一个 `Transport`，与[发布清单](../docs/v1.0-release-checklist.md) §2.1 的口径一致；设为 `1` 就是「整个进程一个 `Transport`」，即生产部署建议的形状（[`docs/production-deployment.md`](../docs/production-deployment.md) §7）。
- `-pprof 127.0.0.1:6061`：额外暴露 `net/http/pprof` 供抓 CPU/堆 profile，默认关闭。
- 输出里的 URL 已脱敏（去掉 userinfo，带不带 `nats://` 都一样）；吞吐与错误数是精确值，延迟分位数来自每方法 1/16 采样。
- 错误率超过 `-max-error-percent`（默认 0.1%）时进程以非零码退出，可直接串进脚本。错误率 =（调用错误 + 异步 NATS 错误）/ 调用数，两者都只统计测量阶段：预热之后一起清零。

## 生成代码

`.pb.go` 与 `ping.connect.go` 已提交，克隆后无需生成即可运行。修改 `.proto` 后重新生成：

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
go install connectrpc.com/connect/v2/cmd/protoc-gen-connect-go@v2.1.0
go generate ./...
```

需要 `protoc`（生成文件记录为 v6.33.5）、`protoc-gen-go` 与 `protoc-gen-connect-go` 都在 `PATH` 上。版本要与 `ping.pb.go` 头部的注释一致，否则重新生成会产生与语义无关的 diff。生成命令在
[`generate.go`](generate.go)，采用 `paths=source_relative`，输出位置与 `.proto` 目录对应。

v2.1.0 生成的客户端流包装没有 `Close`：`PingServiceSumClientStream` 只有 `SendHeaders`/`Send`/`CloseAndReceive`，而 `CloseAndReceive` 在 `CloseSend` 失败时直接返回，`Send` 失败或业务提前返回时调用方也无从释放。示例的应对是给每次调用一个 deadline（`client/` 30 秒、`loadgen` 的 `-timeout`），流最迟到 ctx 结束由 transport 回收；包装类型补 `Close` 要等生成器版本更新，手改生成文件会在下次 `go generate` 时被覆盖。

## 测试

```bash
go test ./...
```

`server/main_test.go` 用 `internal/natstest` 起一个进程内 NATS，把示例的 handler 与客户端直接对跑，四种 RPC 都走真实的 subject、握手与流控，不需要外部进程或网络。

## OpenTelemetry

`otel/` 把同一份 `PingService` 接上 [`otelconnect`](https://github.com/connectrpc/otelconnect)，跑一次一元与一次服务端流，把结束的 span 打印到 stdout：

```bash
go run ./otel
```

```text
10:22:41.317 client connectnats.example.ping.v1.PingService/Ping trace=… span=… parent=-
10:22:41.318 server connectnats.example.ping.v1.PingService/Ping trace=… span=… parent=…
```

服务端加了 `WithTrustRemote()`，所以两端共享同一条 trace、server span 的 parent 是 client span；服务端 span 还带 `nats.subject`、`nats.queue_group`、`nats.stream_id`（来自 `ServerInfo`，由排在 `otelconnect` 之后的拦截器补上）。`otel/main_test.go` 同时钉住反面：不传 `WithTrustRemote()` 时 v2 默认会另起一条 trace、只留一个 link 回调用方。接线细节、客户端流 span 的上游限制与开销数字见 [`docs/observability.md`](../docs/observability.md)。

## 与 connect-go 示例的差异

- **独立的 Go module，但有自己的门禁**：与 connect-go 一样用嵌套 module（`go.mod` + `replace` 指回仓库根），区别是它不会因此腐烂——CI 的 `examples` job 与 `trustlab` 的 `examples-checks` 门禁都会 build/vet/`test -race`/lint 这个目录，并拿 `connectnats-vet` 再查一遍。库的 `go.mod` 因此不携带只有示例才用的 `otelconnect` 与 OTel SDK；只 import 库的消费者，`go.sum` 里没有 `opentelemetry` 条目。
- **服务定义在示例内**：connect-go 复用 `internal/gen` 里的测试服务；这里把 `.proto` 放在 `example/ping/v1`，便于读者看到「从 proto 到可运行命令」的完整链路。
- **NATS 代替 HTTP**：客户端用 `connectnats.NewTransport(conn)`，服务端用 `connectnats.Mount(conn, server, ...)`；拦截器、生成代码与 `connect.Client`/`connect.Server` 的用法与 HTTP 完全一致。
