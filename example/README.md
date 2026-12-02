# 端到端示例

这个目录是可运行的 `connectnats-go` 示例，结构参考 connect-go 的
[`internal/example`](https://github.com/connectrpc/connect-go/tree/main/internal/example)：
一个 `server/` 命令、一个 `client/` 命令，以及共享的服务定义。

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
└── client/main.go                    # NewTransport + 四种调用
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
NATS_URL=nats://10.0.0.5:4222 go run ./example/client
```

## 运行

两个终端，先起服务端：

```bash
go run ./example/server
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
go run ./example/client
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

订阅足迹与并发无关：服务端固定为「每个服务一条 queue-group 订阅 + 一条取消子树的普通订阅 + 一条请求 inbox 池」，这里就是 3；开启 micro 发现再多一条 `$SRV.>`，共 4。客户端固定为一条响应 inbox 池。可以用 `Service.SubscriptionCount()` 在运行时核对。

## 生成代码

`.pb.go` 与 `ping.connect.go` 已提交，克隆后无需生成即可运行。修改 `.proto` 后重新生成：

```bash
go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
go install connectrpc.com/connect/v2/cmd/protoc-gen-connect-go@v2.0.0
go generate ./example
```

需要 `protoc`（生成文件记录为 v6.33.5）、`protoc-gen-go` 与 `protoc-gen-connect-go` 都在 `PATH` 上。版本要与 `ping.pb.go` 头部的注释一致，否则重新生成会产生与语义无关的 diff。生成命令在
[`generate.go`](generate.go)，采用 `paths=source_relative`，输出位置与 `.proto` 目录对应。

## 测试

```bash
go test ./example/...
```

`server/main_test.go` 用 `internal/natstest` 起一个进程内 NATS，把示例的 handler 与客户端直接对跑，四种 RPC 都走真实的 subject、握手与流控，不需要外部进程或网络。

## 与 connect-go 示例的差异

- **同一个 Go module**：connect-go 的示例是独立 module（`internal/example/go.mod` + `replace`）。这里放在主 module 内，好处是 `go build ./...`、`go vet ./...`、`go test ./...` 与 CI 会持续编译并执行示例，不会随 API 变化悄悄腐烂；代价是示例依赖（protobuf 生成的代码）计入主 module 的构建图，而它本来也已是直接依赖。
- **服务定义在示例内**：connect-go 复用 `internal/gen` 里的测试服务；这里把 `.proto` 放在 `example/ping/v1`，便于读者看到「从 proto 到可运行命令」的完整链路。
- **NATS 代替 HTTP**：客户端用 `connectnats.NewTransport(conn)`，服务端用 `connectnats.Mount(conn, server, ...)`；拦截器、生成代码与 `connect.Client`/`connect.Server` 的用法与 HTTP 完全一致。
