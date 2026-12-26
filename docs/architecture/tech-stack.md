# 技术栈与架构约定

> 状态：2026-12-26 参考 ForgeAgent 工程规范迁移并对齐 connectnats v1.1.0 现状。变更需走 PR 并同步更新本文件；线与 API 约束以 [`docs/protocol.md`](../protocol.md) 与 [`docs/decisions.md`](../decisions.md) 为准。
> 相关：[协作流程](../process/workflow.md) · [设计决策规范](../decisions/README.md) · [AGENTS.md](../../AGENTS.md)

## 1. 总体架构

```
generated client (connect.Client)
  │ ClientStream
  ▼
connectnats.Transport ── 响应 inbox 池（每 Transport 一条通配订阅）
  │  unary: procedure subject 上的一条请求 ──────────────────┐
  │  stream: open(procedure subject) → ready(reqInbox) → 帧   │
  ▼                                                           ▼
                       NATS（core，at-most-once）
  ▲                                                           │
  │  unary: respInbox 上的一条响应 ←──────────────────────────┘
  │  stream: 帧在每 RPC 的 reqInbox / respInbox 上往返
  │
connectnats.Service（每 service 一条 queue-group 订阅 + 一条 _cancel.> + 请求 inbox 池）
  │ ServerStream
  ▼
generated server (connect.Server) ── 可选 $SRV.PING/INFO/STATS（WithMicroDiscovery）
```

原则：

- **单一传输层，不改 connect core**：生成代码、拦截器与 handler 只依赖 connect-go v2；本库实现 `connect.Transport` 与 `Mount`/`Service`，不修改 core（ADR-009、ADR-010）。
- **线协议 v1 冻结**：唯一版本 `Connect-Protocol-Version: 1`；一元是「一条请求、一条响应」的单消息，流式使用自建帧协议与显式 `ready`/credit/keepalive/end-stream 语义；1.x 只做兼容变更（ADR-043）。
- **在协议层显式建模 NATS 的差距**：core NATS 是 at-most-once、无半关闭、无端到端流控、subject 无订阅者时静默丢弃、单条消息受 `max_payload` 限制；库用 `ready`、`close-send`、credit 窗口、序号缺口 `DataLoss`、`end` 帧与 `Unavailable` 映射来暴露这些边界，而不是掩盖（见 [`docs/design.md`](../design.md) §2）。
- **订阅足迹与并发无关**：一元与帧式都不做 per-call 订阅；客户端响应 inbox 池与服务端请求 inbox 池化（ADR-001、ADR-003、ADR-013、ADR-028、ADR-029）。
- **资源必须有上界且可观测**：并发名额、窗口、字节预算、keepalive、`Shutdown` 残留都有明确边界；默认 opt-in 日志/指标/micro 发现，不改变热路径行为。
- **模块切分隔离重依赖**：根模块只带库与测试依赖；`tools/` 独立模块承载 `connectnats-vet`；`example/` 独立模块承载 OpenTelemetry 等示例依赖（ADR-051、ADR-052、ADR-065）。

## 2. Go 技术栈

| 项 | 选型 | 说明 |
|---|---|---|
| 语言 | Go，`go` 行 `1.27.0`（根与 `example/`）、`1.26.0`（`tools/`）；`toolchain go1.27.5` | 模块 `github.com/chenjpu/connectnats`；开发/CI/证据固定 1.27.5，标准库漏洞修复通过 `toolchain`、文档与 `govulncheck` 落实（ADR-087、ADR-088） |
| RPC 框架 | `connectrpc.com/connect/v2 v2.2.0` | 复用 connect 的生成代码、拦截器、`ClientStream`/`ServerStream` 契约、错误与 end-stream message |
| NATS 客户端 | `github.com/nats-io/nats.go v1.56.0` | 连接由调用方创建与关闭；库不接管 `*nats.Conn` 生命周期（ADR-015） |
| NATS 测试 server | `github.com/nats-io/nats-server/v2 v2.15.4` | 仅测试依赖；`internal/natstest` 在进程内启动随机 loopback 端口 server |
| 线协议与消息 | 自建 v1 帧协议 + `google.golang.org/protobuf v1.36.12` / `connectproto` / `connectgzip` | 一元单消息、流式帧；`end` 载荷用 connect end-stream JSON（ADR-006、ADR-017）；`Connect-Req/Res-<Key>` 元数据映射带 canonicalize（ADR-018） |
| 日志 | 标准库 `log/slog`，opt-in | `WithLogger(nil)` 默认不输出；仅协议异常、handler panic、关停残留与构造期告警；`slog.Handler` panic 在库边界隔离（ADR-095） |
| 指标/追踪 | `WithMetrics(Metrics{})` 回调、`StreamTracker`；`otelconnect` 在 `example/otel` | 运行期回调 panic 隔离并留痕；客户端构造期 `StreamStarted` panic 先清理再重抛；`StreamMetrics.PublishFailures` 为 1.1.0 新增（ADR-038、ADR-085、ADR-086、ADR-091、ADR-095） |
| 服务发现（可选） | NATS micro `$SRV.PING/INFO/STATS`（`WithMicroDiscovery`） | 默认关闭；只做发现与统计适配器（`io.nats.micro.v1`），不改变 v1 线协议，不替代 `micro.AddService`；见 [`micro-adapter.md`](../micro-adapter.md) |
| 静态检查 | `golangci-lint v2.15.0`、`go vet`、`connectnats-vet`（`go vet -vettool`） | `.golangci.yml` 开启 `dupl` 100、`gocyclo` 15、`funlen` 100/60、`nolintlint`（要求理由与具体 linter）、`gci`/`gofmt`；`connectnats-vet` 检查流关闭、一元 deadline ctx、handler ctx（ADR-051、ADR-057、ADR-077） |
| 漏洞检查 | `govulncheck`（Go 1.27.5） | CI `vuln` job 扫描根、`tools/`、`example/` 三个模块 |
| 测试 | 标准库 `testing`、`go.uber.org/goleak v1.3.0`、`internal/natstest`、`internal/testgate` | `TestMain` 检查 goroutine、进程内 server、堆（32 MiB）与（Linux）fd（+16）泄漏；`-race` 在 Linux/WSL 验收；`TestBenchmarkBudgets` 在 linux/amd64 断言分配预算 |
| 示例/压测 | `example/` 嵌套模块：`ping` 生成代码、server/client、loadgen、otel | `go:generate` 用 protoc 生成 `ping.pb.go` 与 connect 桩（已提交）；示例不进入库的依赖图 |

### 2.1 线协议与 API 约定

- **subject 空间**：默认 subject 前缀 `connect.rpc`、inbox 前缀 `_INBOX`、queue group `connectnats`；procedure 为服务/方法 token 映射到点分 subject。`Transport.subjects` 缓存 procedure 名，上限 4096（ADR-033）。
- **一元**：请求发到 procedure subject，响应发到调用方 `respInbox`；没有 `open`/`ready`、无 per-call 请求 inbox、无 credit/keepalive；服务端保证恰好一条响应，基数违规映射 `Unimplemented`。
- **帧式流**：`open` 走 procedure subject（参与 queue group），`ready` 返回 `reqInbox` 与窗口，之后 `msg`/`headers`/`close-send`/`credit`/`cancel`/`ping`/`end` 走每 RPC 专属双向 subject；两侧各一个后台 reader，共享 keepalive 循环（ADR-001、ADR-002、ADR-012）；流亲和性由 subject 静态保证。
- **流控**：credit 以消息条数计（ADR-004），可挂载到任意出站帧并从任意入站帧解析（ADR-005、ADR-026）；`window == 0` 不发 credit，此时必须显式设置 `WithStreamMaxBytes`（ADR-024）；credit 只在发布成功后记账（ADR-037）；`recvFlow`/`sendFlow` 收拢方向记账（ADR-048）。
- **选项与默认值**：1.x 冻结 Go API 与默认值（ADR-043、ADR-044）：`WithWindow(16)`、`WithReadBuffer(1024)`、`WithReadMaxBytes(4 MiB)`、`WithHeaderMaxBytes(64 KiB)`、`WithCompressMinBytes(1024)`、`WithKeepalive(30s, 90s)`、`WithMaxConcurrentCalls(1024)` 等。`0` 值含义逐项不同，见 `README.md` 的「`0` 值语义」；入站窗口与超时有实现上限（`Connect-Window` ≤ 2147483647、`Connect-Timeout-Ms` ≤ 9223372036854）。
- **错误映射**：对外只返回 `*connect.Error`；普通 error 经 `scrubHandlerError` 映射为 `Unknown` 且不带原文，handler panic 为固定 `Internal` / `"panic in server"`；无订阅者或 `503` 状态消息 → `Unavailable`；序号缺口/慢消费者丢帧 → `DataLoss`；超并发/尺寸 → `ResourceExhausted`；`Service.Shutdown`/`Transport.Close` 立即中止 → `Unavailable`/`Canceled`（ADR-042）。
- **硬限制**：一元必须带 deadline（可用 `WithUnaryDeadlineRequired` 强制，ADR-035）；handler 必须尊重 ctx 并返回；keepalive 必须双侧对称；`WithMaxConcurrentCalls` 由一元与帧式共用；`Shutdown` 到期不杀 goroutine，只返回 ctx 错误并记录残留；指标回调、codec/compressor panic 的清理边界有测试钉住。完整清单见 `README.md`「硬限制」与 [`production-deployment.md`](../production-deployment.md) §1.1。

### 2.2 代码布局

```
*.go                              单包 connectnats（根模块）：wire/flow/keepalive/message/errors/log/metrics/
                                  micro、client_stream/unary_client、transport、server*/unary_server 与测试
internal/natstest/                进程内 NATS server、loopback 代理、泄漏登记
internal/testgate/                测试结束堆/fd 基线检查
tools/                            嵌套模块 connectnats-vet（go vet -vettool）
example/                          嵌套模块：ping（protobuf + connect 桩）、server、client、loadgen、otel
docs/                             design、protocol、stream-lifecycle、state-invariants、production-deployment、
                                  dev-environment、decisions.md、decisions/、process/、architecture/
skills/connectnats/SKILL.md       仓库工作技能
Taskfile.yml / Makefile           本地统一命令入口
.github/                          CI、nightly、Dependabot、Issue/PR 模板
```

## 3. 流状态与生命周期约定

- [`docs/stream-lifecycle.md`](../stream-lifecycle.md) 定义四种流型 × 本地终止原因（`deadline`/`cancel`/`connection_close`/`service_shutdown`/`transport_close`）的 code、对端通知与清理顺序；[`docs/state-invariants.md`](../state-invariants.md) 定义 `clientStream`/`serverStream` 在 `mu` 下的 CI-1..CI-11、SI-1..SI-6 等式与蕴含，以及刻意不成立的 D-1/D-2。
- **锁边界**：流状态字段只由各自 `mu` 保护；采样只在持锁时取快照、断言在锁外；`routes`/`cancelRoutes` 是普通 map + 锁（`routesMu`、ADR-068），`poolRoutes` 仍是 `sync.Map`；不要引入锁内网络 I/O，改动按 `lock_scope_test.go` 核查。
- **清理与计数**：`StreamStarted` 与 `StreamEnded` 一一对应；`cleanup` 幂等且释放路由、keepalive 条目、订阅与并发名额；`serverStream.run()` 无条件 `defer s.cleanup()`（ADR-095）。`Shutdown` 残留通过日志与 `StreamMetrics` 可观测。
- **并发与保活**：每流最多 1 个 reader + 1 个 handler goroutine；保活由共享堆循环承担，延迟的 ping 不记已发（ADR-012、ADR-040）；发送阻塞有 `WithSendStallTimeout` 可配，默认无限等待窗口但可被 ctx 打断。
- **新增状态字段**：先问它与已有字段的关系能否写成等式或蕴含；能写则加 ID/断言与测试，写不了在 `state-invariants.md` 的「刻意不成立」说明理由，不允许两者都没有。

## 4. 可观测性、micro 与证据

- 日志、指标、micro 发现全部 opt-in；不为默认路径增加日志或分配。`WithMetrics` 回调在 hook 边界 `recoverCallback` 隔离并计数，`StreamMetrics` 字段与 `StreamStarted`/`StreamEnded` 配对是 `StreamTracker` 的基础（ADR-050）。
- `WithMicroDiscovery(MicroConfig{Version: ...})` 每个 `Service` 增加一条 `$SRV.>` 订阅，复用 `StreamEnded` 统计生成 `STATS`，与用户回调组合而不是替换；ACL 与排查见 [`micro-adapter.md`](../micro-adapter.md)，指标字段见 [`observability.md`](../observability.md)。
- 发布证据由作者本地 `trustlab` 生成、按需提供，不随仓库分发；证据锚定提交哈希（ADR-049），证据目录与门禁口径见 `docs/v1.0-release-checklist.md` 与 [`docs/README.md`](../README.md) 约定。

## 5. 质量门禁与验证边界

- 本地统一入口 `Taskfile.yml`（go-task v3）与等价 `Makefile`：`task check` / `make check` = `fmt-check` + `docs` + `budgets` + `vet` + `lint` + `test`；`task race` / `task tools` / `task examples` 单独运行；`govulncheck` 与 `vettool` 命令按 CI 与 `README.md` 执行。CI 仍是权威门禁（六个 job）与 nightly（`cluster`/`wan`/`soak`）。
- **文档一致性**：`TestDocumentationConsistency` 要求 `docs/decisions.md` 中 ADR 编号唯一连续递增、头部状态范围匹配最后标题、全仓库 `.go`/`.md` 的 `ADR-NNN` 引用有定义、README 与 `docs/` 的相对链接存在、`CHANGELOG.md` 版本唯一严格递减且日期不倒挂。
- **分配预算**：`TestBenchmarkBudgets` 在 linux/amd64 断言 `BenchmarkParseFrame`（1 alloc / 48 B）、`BenchmarkUnary`（50 / 4920 B）、`BenchmarkUnaryDeadline`（65 / 5976 B）、`BenchmarkBidiPingPong`（34 / 2170 B）；`-race` 与其他平台自跳过，`ns/op` 只记录日志。收益型改动应同步收窄预算（ADR-094）。
- **已验证范围**：默认套件用进程内 NATS；nightly 用同机三节点 Docker 集群（`max_subscriptions: 64`）、进程内 leaf 节点与环回延迟/断链代理；`wan_test.go` 的延迟/分区用例由 `CONNECTNATS_WAN` 门控。**未验证**：route/leaf 跨主机、真实跨机器 WAN RTT、NATS 服务器间网络分区、gateway 与 `_cancel.>` 网关限流（ADR-071、`README.md` 与 `docs/v1.0-release-checklist.md`）。这些限制必须如实保留在文档与 PR 验证说明中。
